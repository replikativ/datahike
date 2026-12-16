(ns transaction-compatibility
  "Run via bash dev/transaction_compatibility.sh. Each phase owns a fresh JVM."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.java.shell :as sh]
            [datahike.api :as d]))
(def directory (System/getenv "CHECKDIR"))

(defn check! [v context] (when-not v (throw (ex-info "Stored state mismatch" context))))

(defn cfg [path i]
  {:store {:backend :file :id (java.util.UUID/nameUUIDFromBytes (.getBytes (str "test-" i)))
           :path (str directory "/" path "-" i)}
   :index-config (cond-> {:branching-factor 8} (bit-test i 3) (assoc :diff-buf-size 4))
   :store-cache-size 1 :schema-flexibility :write
   :allow-index-backfill? true
   :attribute-refs? (bit-test i 1) :keep-history? (odd? i) :fuse-index-roots? (bit-test i 2)})

(def schema
  (mapv #(merge {:db/cardinality :db.cardinality/one} %)
        [{:db/ident :u :db/valueType :db.type/string :db/unique :db.unique/identity}
         {:db/ident :rank :db/valueType :db.type/long}
         {:db/ident :score :db/valueType :db.type/long :db/index true}
         {:db/ident :tag :db/valueType :db.type/long :db/index true :db/cardinality :db.cardinality/many}
         {:db/ident :link :db/valueType :db.type/ref}
         {:db/ident :child :db/valueType :db.type/ref :db/isComponent true}]))

(defn facts [rows] (mapv (juxt :e :a :v :tx :added) rows))

(defn snapshot [db]
  {:basis (select-keys db [:max-eid :max-tx :op-count :hash :schema :ident-ref-map])
   :indexes (into {} (for [k [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet]
                           :let [tree (get db k)] :when tree] [k (facts (seq tree))]))})

(defn write! [c n ops]
  (let [parent (get-in @c [:meta :datahike/commit-id])
        r (d/transact c {:tx-data ops :tx-meta {:db/txInstant (java.util.Date. (+ 2000000000000 n))}})]
    ;; Default commit IDs include wall time. Check their identity within
    ;; each run and compare every other field across independent runs.
    (let [id (get-in r [:tx-meta :db/commitId])]
      (check! (and (uuid? id) (not= parent id)
                   (= id (get-in r [:db-after :meta :datahike/commit-id])
                      (get-in @c [:meta :datahike/commit-id]))
                   (= #{parent} (get-in r [:db-after :meta :datahike/parents])))
              {:phase :commit :tx n :parent parent :head id}))
    [(facts (:tx-data r)) (:tempids r) (dissoc (:tx-meta r) :db/commitId)]))

(defn asserted-hash [db]
  (transduce (comp (filter :added) (map hash)) + 0 (d/datoms (d/history db) :eavt)))

(defn purge! [c reports]
  (let [before @c
        r (conj reports
                (write! c 21 [[:db/purge 11003 :rank 500]])
                (write! c 22 [[:db.history.purge/before (java.util.Date. 2000000000006)]]))
        after @c
        ;; The baseline retained the hash of purged historical assertions.
        ;; Recompute just the two purge transactions' delta from the facts,
        ;; including their new transaction metadata. Check the candidate's
        ;; actual hash on the live DB and again after reopening.
        expected (+ (:hash before) (- (asserted-hash after) (asserted-hash before)))]
    (when-not (= "base" (first *command-line-args*))
      (check! (= expected (:hash after)) {:phase :purge-hash :expected expected :actual (:hash after)}))
    [r expected]))

(defn mutate! [c]
  (let [attr (fn [a] (if (get-in @c [:config :attribute-refs?]) (get-in @c [:ident-ref-map a]) a))
        score (attr :score)
        r [(write! c 3 [{:u "k1" :score 700} [:db/add 10002 :tag 99]])
           (write! c 4 [[:db/add 10002 :score 999] [:db/add 10002 :score 2]])
           (write! c 5 [[:db/add -1 :score 701] [:db/add -1 :u "k1"]])
           (write! c 6 [[:db/add 10003 :child 10004] [:db/add 10005 :link 10004]])
           (write! c 7 [[:db/retractEntity 10003] [:db.fn/retractAttribute 10002 :tag]])
           (write! c 8 (mapv #(vector :db/retract (+ 10000 %) :tag %) (range 8 48)))
           (write! c 9 [[:db.fn/cas 10001 score 701 702]
                        {:db/ident :ranked :db.entity/attrs [:u :rank]}])
           (write! c 10 [{:db/id 10002 :db/ensure :ranked} [:db/add 10002 :rank 200]])
           (write! c 11 [[:db/add :rank :db/index true]])
           (write! c 12 [[:db/retract :rank :db/index true]])
           (write! c 13 [[:db/add :rank :db/unique :db.unique/value]])
           (write! c 14 [[:db/add :rank :db/noHistory true]])
           (write! c 15 [[:db/retract :rank :db/noHistory true]])
           ;; Install separately so the reference revision has tuple boundaries.
           (write! c 16 [{:db/ident :p :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                         {:db/ident :q :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                         {:db/ident :pq :db/valueType :db.type/tuple :db/tupleAttrs [:p :q]
                          :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}])
           (write! c 17 [{:db/id 11001 :p 7 :q 8} {:db/id 11002 :p 10 :q 11}])
           (write! c 18 [[:db/add [:pq [7 8]] :q 12]])]
        [r expected-hash]
        (if (get-in @c [:config :keep-history?])
          (purge! c
                  (conj r (write! c 19 [[:db/add :db/current-tx :db.valid/from (java.util.Date. 1000)]
                                        [:db/add 11003 :rank 500]])
                        (write! c 20 [[:db/add (:max-tx @c) :db.valid/to (java.util.Date. 2000)]
                                      [:db/add 11003 :rank 501]])))
          [r (:hash @c)])
        head (get-in @c [:meta :datahike/commit-id])
        before (snapshot @c)
        missing (try (write! c 29 [{:db/id 10002 :db/ensure :ranked} [:db.fn/retractAttribute 10002 :rank]]) nil
                     (catch Exception e (:error (ex-data e))))
        denied (try (write! c 30 [[:db/add 10002 :score 777] [:db.fn/cas 10001 score 0 703]]) nil
                    (catch Exception e (:error (ex-data e))))]
    (check! (= missing :transact/ensure) {:missing missing})
    (check! (= denied :transact/cas) {:rejected denied})
    (check! (= head (get-in @c [:meta :datahike/commit-id])) {:phase :rejected-head})
    (check! (= before (snapshot @c)) {:phase :denied})
    (check! (= 702 (:v (first (d/datoms @c :eavt 10001 score)))) {:phase :score})
    (check! (= [[7 12]] (mapv :v (d/datoms @c :eavt 11001 (attr :pq)))) {:phase :tuple})
    (when (get-in @c [:config :keep-history?])
      (let [tx (- (:max-tx @c) 3)]
        (check! (= [(java.util.Date. 1000)] (mapv :v (d/datoms @c :eavt tx (attr :db.valid/from))))
                {:phase :valid-from})
        (check! (= [(java.util.Date. 2000)] (mapv :v (d/datoms @c :eavt tx (attr :db.valid/to))))
                {:phase :valid-to}))
      (check! (= #{501} (set (map :v (d/datoms (d/history @c) :eavt 11003 (attr :rank)))))
              {:phase :purge})
      (check! (empty? (d/datoms (d/history @c) :eavt 10001 score 700)) {:phase :cutoff}))
    [r denied (assoc-in before [:basis :hash] expected-hash)]))

(defn compare! [i phase actual]
  (let [f (io/file directory (str i "-" phase ".edn"))]
    (if (or (= "base" (first *command-line-args*))
            (and (= "rollback" (first *command-line-args*)) (= "after-rollback" phase)))
      (spit f (pr-str actual))
      (check! (= actual (edn/read-string (slurp f))) {:phase phase :config i}))))

(defn use-db! [i name f]
  (let [c (d/connect (cfg name i))]
    (try (f c) (finally (d/release c true)))))

(defn execute! [phase i]
  (case phase
    "base" (do
             (d/create-database (cfg "base" i))
             (use-db! i "base" (fn [c]
                                 (write! c 1 schema)
                                 (write! c 2 (mapv #(hash-map :db/id (+ 10000 %) :u (str "k" %) :score % :rank % :tag [%]) (range 1 65)))))
             (check! (zero? (:exit (sh/sh "cp" "-a" (get-in (cfg "base" i) [:store :path])
                                          (get-in (cfg "trial" i) [:store :path])))) {:phase :copy})
             (let [[report live] (use-db! i "base" #(vector (mutate! %) (snapshot @%)))]
               (use-db! i "base" #(check! (= live (snapshot @%)) {:phase :base-reopen :config i}))
               (compare! i "report" report)
               (compare! i "durable" (last report))))
    "trial" (do
              (use-db! i "trial" #(compare! i "report" (mutate! %)))
              (use-db! i "trial" #(compare! i "durable" (snapshot @%))))
    "rollback" (do (use-db! i "trial" #(do (compare! i "durable" (snapshot @%))
                                           (write! % 31 [[:db/add 10001 :score 703]])))
                   (use-db! i "trial" #(compare! i "after-rollback" (snapshot @%))))
    "forward" (use-db! i "trial"
                       (fn [c]
                         (compare! i "after-rollback" (snapshot @c))
                         (let [score (if (bit-test i 1) (get-in @c [:ident-ref-map :score]) :score)]
                           (check! (= 703 (:v (first (d/datoms @c :eavt 10001 score))))
                                   {:phase :rollback-write :config i})))))
  (println :ok phase i) (flush))

(try
  (check! (seq directory) {:phase :missing-directory})
  (doseq [i (range 16)] (execute! (first *command-line-args*) i))
  (System/exit 0)
  (catch Throwable e (.printStackTrace e) (System/exit 1)))
