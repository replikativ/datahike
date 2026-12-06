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
            [superv.async :refer [<?? S]])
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
        rint (fn [n] (long (.nextInt rnd (int n))))
        pick (fn [coll] (when (seq coll) (nth (vec coll) (rint (count coll)))))
        conns (atom {:db conn})
        pins (atom #{})
        state (inc/new-state)
        mid (atom nil)
        retention (fn []
                    (case retention-kind
                      :forever {:default :forever}
                      :none {:default nil}
                      :mid {:default @mid :branches {:db :forever}}))
        failures (atom [])
        stats (atom {})
        tally! (fn [k n] (swap! stats update k (fnil + 0) n))]
    (try
      (dotimes [step 60]
        (when (= step 25) (reset! mid (Date.)))
        (let [op (rint 10)
              [b bconn] (pick @conns)]
          (tally! op 1)
          (case op
            (0 1 2 3)
            (let [blob (java.util.UUID. 0 (rint 1000))]
              (k/assoc (:store @bconn) blob {:bytes step} {:sync? true})
              (d/transact bconn (vec (for [_ (range (inc (rint 40)))]
                                       {:k (rint 200) :v step :blob blob}))))
            4 (let [nb (keyword (str "b" step))]
                (v/branch! bconn b nb)
                (swap! conns assoc nb (d/connect (assoc c :branch nb))))
            5 (when-let [[ob _] (pick (dissoc @conns b))]
                (v/merge! bconn #{ob} [{:k (rint 200) :v -1}]))
            6 (when (and (not= b :db) (> (count @conns) 1))
                (v/delete-branch! bconn b)
                (d/release bconn)
                (swap! conns dissoc b))
            7 (swap! pins conj (<?? S (roots/pin! @bconn {:ttl-ms nil} {:sync? false})))
            8 (when-let [id (pick @pins)]
                (<?? S (roots/release! @bconn id {:sync? false}))
                (swap! pins disj id))
            9 (let [db @conn
                    store (:store db)
                    r (inc/round! state store (:config db) (retention) {:store-refs? true})
                    cap (inc/capture store)]
                (if-not (:capture r)
                  (swap! failures conj [:incoherent step])
                  (let [lv (:live r)
                        _ (tally! :rounds 1)
                        _ (tally! :candidates (count (:candidates r)))
                        _ (tally! :live-nodes (count (:nodes lv)))
                        shadow (set/union (:nodes lv) (:other lv))
                        ref (reference-live db cap (retention))]
                    (when-not (= shadow ref)
                      (swap! failures conj [:live-differs step
                                            {:shadow-only (take 5 (set/difference shadow ref))
                                             :reference-only (take 5 (set/difference ref shadow))}]))
                    (when-let [bad (seq (set/intersection (:candidates r) ref))]
                      (swap! failures conj [:candidate-reachable step (take 5 bad)]))
                    ;; root by root, so one root cannot borrow another's closure
                    (doseq [b (:branches cap)
                            :let [one (assoc cap :branches #{b} :records {})
                                  sh (inc/live state store (:config db) one (retention) {:store-refs? true})
                                  rf (reference-live db one (retention))]
                            :when (not= (set/union (:nodes sh) (:other sh)) rf)]
                      (swap! failures conj [:branch-live-differs step b]))
                    (doseq [rk (keys (:records cap))
                            :let [one (assoc cap :branches #{} :records (select-keys (:records cap) [rk]))
                                  sh (inc/live state store (:config db) one (retention) {:store-refs? true})
                                  rf (reference-live db one (retention))]
                            :when (not= (set/union (:nodes sh) (:other sh)) rf)]
                      (swap! failures conj [:root-live-differs step rk]))))))))
      ;; Finally: a real collection with the same retention leaves exactly the
      ;; shadow live set (exclusive writer, no floor).
      (when (not= :mid retention-kind)
        (let [db @conn
              store (:store db)
              r (inc/round! state store (:config db) (retention) {:store-refs? true})
              lv (:live r)
              remove-before (if (= :forever retention-kind) (Date. 0) (Date. Long/MAX_VALUE))]
          (let [before (into #{} (map :key) (k/keys store {:sync? true}))]
            (tally! :swept (count (<?? S (gc/gc-storage! db remove-before {:min-age-ms 0}))))
            (let [left (into #{} (map :key) (k/keys store {:sync? true}))
                  lost (set/difference (set/intersection before (set/union (:nodes lv) (:other lv))) left)]
              (when (seq lost)
                (swap! failures conj [:swept-retained-key (take 5 lost)]))))
          (let [left (into #{} (map :key) (k/keys store {:sync? true}))
                shadow (set/union (:nodes lv) (:other lv))]
            (when-not (= left (set/intersection shadow left))
              (swap! failures conj [:swept-store-has-unretained
                                    (take 5 (set/difference left shadow))]))
            (when-let [lost (seq (set/difference (:nodes lv) left))]
              (swap! failures conj [:swept-retained-node (take 5 lost)])))))
      {:failures @failures :stats @stats}
      (finally
        (doseq [[_ cn] @conns] (d/release cn))
        (d/delete-database c)))))

(deftest shadow-collector-matches-full-walk
  (doseq [seed [1 2 3]
          keep-history? [true false]
          retention-kind [:forever :none :mid]]
    (testing (str "seed " seed " keep-history " keep-history? " retention " retention-kind)
      (is (= [] (:failures (run-history seed keep-history? retention-kind)))))))

(defn- counting-reads
  "Runs `f`, counting `k/get` calls by key. Returns `[result {key n}]`."
  [f]
  (let [orig k/get
        reads (atom {})]
    (with-redefs [k/get (fn [& args]
                          (swap! reads update (second args) (fnil inc 0))
                          (apply orig args))]
      [(f) @reads])))

(deftest a-round-reads-only-what-changed
  (let [path (fs/temp-store-path! "dh-gc-incremental-reads")
        c (cfg path true)
        _ (d/delete-database c)
        _ (d/create-database c)
        conn (d/connect c)]
    (try
      (d/transact conn schema)
      ;; many store-ref datoms: a store-ref scan would read their AEVT leaves
      (dotimes [i 20]
        (d/transact conn (vec (for [j (range 50)]
                                {:k (+ (* 50 i) j) :v i
                                 :blob (java.util.UUID. 0 (+ (* 50 i) j))}))))
      (let [state (inc/new-state)
            store (:store @conn)
            config (:config @conn)
            retention {:default :forever}
            [_ first-reads] (counting-reads #(inc/round! state store config retention))
            nodes-1 (:nodes @state)
            [r2 second-reads] (counting-reads #(inc/round! state store config retention))
            ;; the capture's own reads: :branches, the head, the registry
            capture-keys #{:branches :db roots/registry-key}]
        (testing "the first round reads the whole graph once"
          (is (< 20 (count nodes-1)))
          (is (every? #(<= % 2) (vals (apply dissoc first-reads capture-keys)))
              "no node or record is read more than twice in one round"))
        (testing "an unchanged store costs only the capture"
          (is (= capture-keys (set (keys second-reads))))
          (is (= #{} (:candidates r2))))
        (let [old-keys (set/difference (into #{} (map :key) (k/keys store {:sync? true}))
                                       capture-keys)
              _ (d/transact conn [{:k 5 :v 99}])
              [r3 third-reads] (counting-reads #(inc/round! state store config retention))
              new-nodes (set/difference (set (keys (:nodes @state))) (set (keys nodes-1)))
              read-nodes (set/intersection (set (keys third-reads)) (set (keys (:nodes @state))))]
          (testing "one commit later, only the new path is read"
            ;; the previous head's record, now a parent, is read once by its
            ;; commit id; nothing else that existed before is read again.
            ;; Reads served by the index's storage cache are invisible here,
            ;; so this does not detect a store-ref slice over warm leaves.
            (is (empty? (set/difference (set/intersection (set (keys third-reads)) old-keys)
                                        (set (keep #(get-in % [:meta :datahike/commit-id])
                                                   (vals (:records (:live r2))))))))
            (is (seq new-nodes))
            (is (= new-nodes read-nodes))
            (is (< (count new-nodes) 20)))
          (testing "keep-history retains the replaced nodes"
            (is (= #{} (:candidates r3))))
          (let [[r4 _] (counting-reads #(inc/round! state store config {:default nil}))]
            (testing "dropping history makes the replaced path a candidate"
              (is (seq (:candidates r4)))
              (is (empty? (set/intersection (:candidates r4) (:nodes (:live r4)))))))))
      (finally
        (d/release conn)
        (d/delete-database c)))))

(defn- fresh-conn [label]
  (let [c (cfg (fs/temp-store-path! label) true)]
    (d/delete-database c)
    (d/create-database c)
    [c (d/connect c)]))

(deftest incomplete-input-is-refused
  (let [[c conn] (fresh-conn "dh-gc-incremental-refuse")]
    (try
      (d/transact conn schema)
      (let [store (:store @conn)]
        (let [id (<?? S (roots/pin! @conn {:ttl-ms nil} {:sync? false}))]
          (k/dissoc store (roots/record-key id) {:sync? true})
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"record unreadable"
                                (inc/capture store))))
        (k/assoc store :db nil {:sync? true})
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"head unreadable"
                              (inc/capture store)))
        (k/assoc store :branches nil {:sync? true})
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"no branches"
                              (inc/capture store))))
      (finally (d/release conn) (d/delete-database c)))))

(deftest literal-keys-and-copied-records
  (let [[c conn] (fresh-conn "dh-gc-incremental-literal")]
    (try
      (d/transact conn schema)
      (dotimes [i 5] (d/transact conn (vec (for [j (range 50)] {:k (+ (* 50 i) j) :v i}))))
      (let [state (inc/new-state)
            store (:store @conn)
            config (:config @conn)
            retention {:default nil}
            r1 (inc/round! state store config retention)
            nodes (:nodes (:live r1))
            head (k/get store :db nil {:sync? true})
            ;; a root record copied from the head, with one more literal key:
            ;; same commit id, different contents
            blob (java.util.UUID/randomUUID)
            _ (k/assoc store blob {:bytes 1} {:sync? true})]
        (<?? S (roots/root! @conn {:kind :checkpoint
                                   :record (-> (apply dissoc head
                                                    (mapcat (fn [f] [(keyword (str f "-key")) (keyword (str f "-root"))])
                                                            ["eavt" "aevt" "avet" "temporal-eavt" "temporal-aevt" "temporal-avet"]))
                                             (assoc :datahike.gc/keys (conj (vec nodes) blob)))}
                            {:sync? false}))
        (let [r2 (inc/round! state store config retention)]
          (testing "a copied record's extra key is not hidden by a cache"
            (is (contains? (:other (:live r2)) blob)))
          ;; the trees move on; their old nodes stay retained as literal keys
          (dotimes [i 5] (d/transact conn (vec (for [j (range 50)] {:k (+ (* 50 i) j) :v (+ 10 i)}))))
          (let [r3 (inc/round! state store config retention)]
            (testing "a node retained only as a literal key is not a candidate"
              (is (seq (set/difference nodes (:nodes (:live r3))))
                  "some listed node left every tree")
              (is (empty? (set/intersection (:candidates r3) nodes)))))))
      (finally (d/release conn) (d/delete-database c)))))
