(ns datahike.test.gc-incremental-test
  "The shadow incremental collector against the full durable walk.

   A seeded random history of transactions, branches, merges, branch
   deletions, pins and releases, with shadow rounds in between. After every
   round:
   - the capture is coherent;
   - the shadow live set equals the existing walker's reachable set for the
     same roots and retention;
   - no candidate is reachable.
   At the end, a real `gc-storage!` with the same retention must leave exactly
   the shadow live set in the store."
  (:require [clojure.set :as set]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.gc :as gc]
            [datahike.gc-roots :as roots]
            [datahike.gc.incremental :as inc]
            [datahike.migrate.fs :as fs]
            [datahike.versioning :as v]
            [konserve.core :as k]
            [superv.async :refer [<??]])
  (:import [java.util Date]))

(def ^:private schema
  [{:db/ident :k :db/valueType :db.type/long :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :v :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
   {:db/ident :blob :db/valueType :db.type/store-ref :db/cardinality :db.cardinality/one}])

(defn- cfg [path keep-history?]
  {:store {:backend :file :path path
           :id #uuid "9c000000-0000-0000-0000-0000000000a1"}
   :writer {:backend :self :writer-ownership :exclusive}
   :keep-history? keep-history?
   :schema-flexibility :write
   :index :datahike.index/persistent-set})

(defn- reference-live
  "The existing walker's reachable set for the shadow capture's roots."
  [db cap retention]
  (let [store (:store db)
        config (:config db)
        walk @#'gc/reachable-in-branch
        as-date (fn [c] (cond (= :forever c) (Date. 0)
                              (nil? c) (Date. Long/MAX_VALUE)
                              :else c))
        cutoff (fn [b] (as-date (get-in retention [:branches b] (:default retention))))
        walked (concat
                (for [b (:branches cap)]
                  (walk store b (cutoff b) config (atom {}) {:sync? true :require-head? true}))
                (for [rk (keys (:records cap))]
                  (walk store rk (as-date (:default retention)) config (atom {}) {:sync? true})))]
    (-> (apply set/union (map :reachable walked))
        (set/union (apply set/union (map :store-refs walked)))
        (set/union inc/mutable-keys))))

(defn- run-history [seed keep-history? retention-kind]
  (let [path (fs/temp-store-path! "dh-gc-incremental")
        c (cfg path keep-history?)
        _ (d/delete-database c)
        _ (d/create-database c)
        conn (d/connect c)
        _ (d/transact conn schema)
        rnd (java.util.Random. seed)
        pick (fn [coll] (when (seq coll) (nth (vec coll) (.nextInt rnd (count coll)))))
        conns (atom {:db conn})
        pins (atom #{})
        state (inc/new-state)
        mid (atom nil)
        retention (fn []
                    (case retention-kind
                      :forever {:default :forever}
                      :none {:default nil}
                      :mid {:default @mid :branches {:db :forever}}))
        failures (atom [])]
    (try
      (dotimes [step 60]
        (when (= step 25) (reset! mid (Date.)))
        (let [op (.nextInt rnd 10)
              [b bconn] (pick @conns)]
          (case op
            (0 1 2 3)
            (let [blob (java.util.UUID. 0 (.nextInt rnd 1000))]
              (k/assoc (:store @bconn) blob {:bytes step} {:sync? true})
              (d/transact bconn (vec (for [_ (range (inc (.nextInt rnd 40)))]
                                       {:k (.nextInt rnd 200) :v step :blob blob}))))
            4 (let [nb (keyword (str "b" step))]
                (v/branch! bconn b nb)
                (swap! conns assoc nb (d/connect (assoc c :branch nb))))
            5 (when-let [[ob _] (pick (dissoc @conns b))]
                (v/merge! bconn #{ob} [{:k (.nextInt rnd 200) :v -1}]))
            6 (when (and (not= b :db) (> (count @conns) 1))
                (v/delete-branch! bconn b)
                (d/release bconn)
                (swap! conns dissoc b))
            7 (swap! pins conj (<?? (roots/pin! @bconn {:ttl-ms nil} {:sync? false})))
            8 (when-let [id (pick @pins)]
                (<?? (roots/release! @bconn id {:sync? false}))
                (swap! pins disj id))
            9 (let [db @conn
                    store (:store db)
                    r (inc/round! state store (:config db) (retention))
                    cap (inc/capture store)]
                (if-not (:capture r)
                  (swap! failures conj [:incoherent step])
                  (let [lv (:live r)
                        shadow (set/union (:nodes lv) (:other lv))
                        ref (reference-live db cap (retention))]
                    (when-not (= shadow ref)
                      (swap! failures conj [:live-differs step
                                            {:shadow-only (take 5 (set/difference shadow ref))
                                             :reference-only (take 5 (set/difference ref shadow))}]))
                    (when-let [bad (seq (set/intersection (:candidates r) ref))]
                      (swap! failures conj [:candidate-reachable step (take 5 bad)]))))))))
      ;; Finally: a real collection with the same retention leaves exactly the
      ;; shadow live set (exclusive writer, no floor).
      (when (not= :mid retention-kind)
        (let [db @conn
              store (:store db)
              r (inc/round! state store (:config db) (retention))
              lv (:live r)
              remove-before (if (= :forever retention-kind) (Date. 0) (Date. Long/MAX_VALUE))]
          (<?? (gc/gc-storage! db remove-before {:min-age-ms 0}))
          (let [left (into #{} (map :key) (k/keys store {:sync? true}))
                shadow (set/union (:nodes lv) (:other lv))]
            (when-not (= left (set/intersection shadow left))
              (swap! failures conj [:swept-store-has-unretained
                                    (take 5 (set/difference left shadow))]))
            (when-let [lost (seq (set/difference (:nodes lv) left))]
              (swap! failures conj [:swept-retained-node (take 5 lost)])))))
      @failures
      (finally
        (doseq [[_ cn] @conns] (d/release cn))
        (d/delete-database c)))))

(deftest shadow-collector-matches-full-walk
  (doseq [seed [1 2 3]
          keep-history? [true false]
          retention-kind [:forever :none :mid]]
    (testing (str "seed " seed " keep-history " keep-history? " retention " retention-kind)
      (is (= [] (run-history seed keep-history? retention-kind))))))
