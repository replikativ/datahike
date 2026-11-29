(ns datahike.test.online-gc-repro-test
  "Regression repros for three online-GC defects found in the storage study.

   Each deftest asserts the CORRECT behaviour and fails on main:

   1. `:fuse-index-roots? true` + online GC (`:crypto-hash? false`): the
      freelist hands a recycled address to an index ROOT, root fusion leaves the
      root out of the write, the stale node stored at that address stays on
      disk, and the GC mark prefers it over the inline root. The sweep then
      deletes the live tree.
   2. `:crypto-hash? true` + online GC: online GC deletes the nodes a commit
      replaced while retained commit records still name them. Old commits are
      unreadable and a history-keeping `gc-storage!` throws.
   3. `:crypto-hash? false` + online GC: the same nodes are recycled instead,
      so reading an old commit returns datoms from a different tree."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.gc :as gc]
            [datahike.index.audit :as audit]
            [datahike.index.interface :as idx]
            [datahike.migrate.fs :as fs]
            [datahike.versioning :as v]
            [konserve.core :as k]
            [superv.async :refer [<?? S]])
  (:import [java.util Date]
           [org.replikativ.persistent_sorted_set Branch Leaf]))

(def ^:private n-entities 200)

(def ^:private schema
  [{:db/ident :e/id :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :e/n :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one}])

(defn- cfg [label overrides]
  (merge {:store {:backend :file
                  :path (fs/temp-store-path! (str "online-gc-repro-" label))
                  :id (random-uuid)}
          :schema-flexibility :write
          :keep-history? true
          :index :datahike.index/persistent-set
          ;; Small nodes, so a few hundred datoms make multi-level trees and
          ;; every commit frees (and online GC recycles) interior nodes.
          :index-config {:branching-factor 8}
          :online-gc {:enabled? true :grace-period-ms 0}}
         overrides))

(defn- seed! [conn]
  (d/transact conn schema)
  (d/transact conn (mapv (fn [i] {:e/id i :e/n i}) (range n-entities))))

(defn- update! [conn round]
  ;; Deterministic card-one updates spread over the whole id range.
  (d/transact conn (mapv (fn [j] {:e/id (mod (+ (* round 37) (* j 13)) n-entities)
                                  :e/n (+ 10000 (* round 100) j)})
                         (range 10))))

(defn- datom-tuples
  "Read straight off the index (not d/q, whose result cache answers a repeated
   query over the same commit from memory)."
  [db]
  (mapv (juxt :e :a :v :tx) (d/datoms db :eavt)))

(defn- attempt [f]
  (try {:value (f)}
       (catch Throwable e {:error (ex-message e) :data (dissoc (ex-data e) :store)})))

;; ---------------------------------------------------------------------------
;; 1. fuse + online GC: the mark walks a stale node at a fused root's address

(def ^:private families [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet])

(defn- raw-closure
  "Oracle: the addresses a cold read of this tree needs, starting from the
   inline root when the record carries one."
  [store root-address inline]
  (loop [pending [[root-address inline]] result #{}]
    (if-let [[address inline] (peek pending)]
      (if (contains? result address)
        (recur (pop pending) result)
        (let [node (or inline (k/get store address nil {:sync? true}))]
          (when-not (or (instance? Branch node) (instance? Leaf node))
            (throw (ex-info "Oracle encountered a missing node" {:address address})))
          (recur (into (pop pending)
                       (when (instance? Branch node)
                         (map #(vector % nil) (.addresses ^Branch node))))
                 (conj result address))))
      result)))

(defn- head-family-marks [store branch]
  (let [record (k/get store branch nil {:sync? true})]
    (into {}
          (map (fn [family]
                 (let [inline (get record (keyword (str (name family) "-root")))
                       index (cond-> (idx/with-storage :datahike.index/persistent-set
                                       (get record (keyword (str (name family) "-key")))
                                       (:storage store))
                               inline (idx/-seed-root! inline))
                       root (audit/-merkle-root index)
                       on-disk (k/get store root nil {:sync? true})]
                   [family {:oracle (count (raw-closure store root inline))
                            :marked (count (idx/-mark index))
                            ;; The bug's precondition: a fused root is never
                            ;; written as its own object, yet SOME object sits
                            ;; at its address — a node stored there before the
                            ;; freelist handed the address to this root.
                            :object-at-fused-root-address? (and (some? inline) (some? on-disk))}])))
          families)))

(deftest fused-roots-with-online-gc-survive-gc-storage
  (let [cfg (cfg "fuse" {:crypto-hash? false :fuse-index-roots? true})]
    (d/create-database cfg)
    (try
      (let [conn (d/connect cfg) released? (atom false)]
        (try
          (seed! conn)
          (doseq [round (range 20)] (update! conn round))
          (let [expected (datom-tuples @conn)
                marks (head-family-marks (:store @conn) :db)]
            (testing "the GC mark of every fused head tree covers what a cold read needs"
              (doseq [[family {:keys [oracle marked] :as m}] marks]
                (is (= oracle marked)
                    (str family " marked " marked " addresses, a cold read needs " oracle
                         " " (pr-str m)))))
            (<?? S (gc/gc-storage! @conn (Date.) {:min-age-ms 0}))
            (d/release conn)
            (reset! released? true)
            (let [reopened (attempt #(let [c (d/connect cfg)]
                                       (try (datom-tuples @c) (finally (d/release c)))))]
              (testing "the database reopens with every datom after gc-storage!"
                (is (nil? (:error reopened)) (pr-str reopened))
                (is (= expected (:value reopened))))))
          (finally (when-not @released? (d/release conn)))))
      (finally (d/delete-database cfg)))))

;; ---------------------------------------------------------------------------
;; 2./3. online GC under keep-history: retained commits must stay intact

(defn- retained-history-run
  "Seed, remember the seed commit and its datoms, make a handful of updates
   with online GC on, then read the seed commit back."
  [cfg]
  (d/create-database cfg)
  (let [conn (d/connect cfg)]
    (seed! conn)
    (let [seed-cid (v/commit-id @conn)
          seed-datoms (datom-tuples @conn)]
      (doseq [round (range 10)] (update! conn round))
      {:conn conn
       :seed-datoms seed-datoms
       :seed-read (attempt #(datom-tuples (v/commit-as-db conn seed-cid)))})))

(deftest crypto-hash-online-gc-keeps-retained-history
  (let [cfg (cfg "crypto" {:crypto-hash? true})]
    (try
      (let [{:keys [conn seed-datoms seed-read]} (retained-history-run cfg)]
        (try
          (testing "an older commit is still readable after online GC ran"
            (is (nil? (:error seed-read)) (pr-str seed-read))
            (is (= seed-datoms (:value seed-read))))
          (testing "gc-storage! keeping all history does not fail"
            (let [r (attempt #(<?? S (gc/gc-storage! @conn (Date. 0) {:min-age-ms 0})))]
              (is (nil? (:error r)) (pr-str r))))
          (finally (d/release conn))))
      (finally (d/delete-database cfg)))))

(deftest recycled-addresses-keep-retained-history
  ;; Both settings, because what retains the old trees is the commit graph
  ;; (on by default), not :keep-history?.
  (doseq [keep-history? [true false]]
    (testing (str ":keep-history? " keep-history?)
      (let [cfg (cfg "recycle" {:crypto-hash? false :keep-history? keep-history?})]
        (try
          (let [{:keys [conn seed-datoms seed-read]} (retained-history-run cfg)]
            (try
              (testing "an older commit reads back exactly the datoms it had"
                (is (nil? (:error seed-read)) (pr-str seed-read))
                (let [got (:value seed-read)]
                  (is (= seed-datoms got)
                      (str "seed commit had " (count seed-datoms) " datoms, read back "
                           (count got) ", " (count (remove (set seed-datoms) got))
                           " of them not in the seed commit"))))
              (finally (d/release conn))))
          (finally (d/delete-database cfg)))))))
