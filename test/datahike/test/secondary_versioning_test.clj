(ns datahike.test.secondary-versioning-test
  "Integration tests for secondary indices with branching, merging, and GC."
  (:require [datahike.test.scratch :as scratch]
            [clojure.core.async :as async]
            [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.versioning :as dv]
            [datahike.index.secondary :as sec]
            [datahike.index.entity-set :as es]
            [datahike.index.secondary.scriptum]
            [datahike.migrate.fs :as fs]
            [konserve.core :as k]
            [superv.async :refer [<?? S]]))

(clojure.test/use-fixtures :each scratch/fixture)

(defn- delivered [value]
  (let [ch (async/promise-chan)]
    (async/put! ch value)
    ch))

(defrecord HistoricalBranchPreparation [index]
  sec/IPreparedSecondaryGeneration
  (-sec-generation-index [_] index)
  (-sec-release [_ _] (delivered true)))

(defrecord HistoricalBranchRecorder [attrs values]
  sec/ISecondaryIndex
  (-search [_ _ _] nil)
  (-estimate [_ _] 0)
  (-can-order? [_ _ _] false)
  (-slice-ordered [_ _ _ _ _ _] nil)
  (-indexed-attrs [_] attrs)
  (-transact [this {:keys [datom added?]}]
    (let [value [(:e datom) (:v datom)]]
      (assoc this :values ((if added? conj disj) values value))))

  sec/IDurableSecondaryIndex
  (-sec-generation-key-map [_]
    {:type :test/historical-branch-recorder
     :format-version 1
     :storage-owner :external
     :values values})
  (-sec-prepare [this _]
    (delivered (->HistoricalBranchPreparation this)))
  (-sec-restore [this _ key-map]
    (assoc this :values (:values key-map))))

(defonce _register-historical-branch-recorder
  (sec/register-index-type!
   :test/historical-branch-recorder
   {:create
    (fn [config _db]
      (->HistoricalBranchRecorder (set (:attrs config)) #{}))
    :storage-owner :external
    :validate-generation identity
    :mark-generation (fn [_ _] #{})
    :external-root (fn [_] {:secondary-type :test/historical-branch-recorder})}))

(defn- await-ready [conn idx-ident]
  (let [deadline (+ (System/currentTimeMillis) 5000)]
    (loop []
      (let [status (get-in (d/db conn) [:schema idx-ident :db.secondary/status])]
        (cond
          (= :ready status) status
          (< (System/currentTimeMillis) deadline) (do (Thread/sleep 10) (recur))
          :else status)))))

(deftest force-branch-removes-new-registry-entry-after-definitive-failure
  (testing "a failed values write does not leave a branch name with no head"
    (let [cfg {:store {:backend :memory :id (random-uuid)}
               :writer {:backend :self :writer-ownership :exclusive}
               :keep-history? false
               :schema-flexibility :write}
          _ (d/create-database cfg)
          conn (d/connect cfg)]
      (try
        (let [failure (ex-info "injected value batch failure"
                               {:type :test/value-batch-failure})]
          (with-redefs [k/multi-assoc (fn [& _] (throw failure))]
            (is (thrown-with-msg? clojure.lang.ExceptionInfo
                                  #"injected value batch failure"
                                  (dv/force-branch! @conn :never-published #{:main}))))
          (is (not (contains? (dv/branches conn) :never-published))
              "the provisional GC root is removed on a definitive abort")
          (is (nil? (k/get (:store @conn) [:branch :never-published] nil {:sync? true}))))
        (finally
          (d/release conn)
          (d/delete-database cfg))))))

;; ---------------------------------------------------------------------------
;; Scriptum + branching + merge (end-to-end)

(deftest test-branch-from-historical-secondary-state
  (testing "branching a commit forks that commit's index, not the connection head"
    (let [cfg {:store {:backend :memory :id (random-uuid)}
               :writer {:backend :self :writer-ownership :exclusive}
               :keep-history? false
               :schema-flexibility :write}
          _ (d/create-database cfg)
          conn (d/connect cfg)]
      (try
        (d/transact conn [{:db/ident :person/name
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}
                          {:person/name "Alice"}
                          {:person/name "Bob"}])
        (d/transact conn [{:db/ident :idx/historical
                           :db.secondary/type :test/historical-branch-recorder
                           :db.secondary/attrs [:person/name]}])
        (is (= :ready (await-ready conn :idx/historical)))
        (let [store (:store @conn)
              historical-cid (dv/commit-id @conn)
              historical-key-map (get-in (k/get store [:commit historical-cid] nil {:sync? true})
                                         [:secondary-index-keys :idx/historical])]
          (d/transact conn [{:person/name "Charlie"}])
          (let [head-key-map (get-in (k/get store [:branch :main] nil {:sync? true})
                                     [:secondary-index-keys :idx/historical])]
            (is (not= historical-key-map head-key-map)
                "the test must distinguish the historical index from the live head")
            (dv/branch! conn historical-cid :historical)
            (is (= historical-key-map
                   (get-in (k/get store [:branch :historical] nil {:sync? true})
                           [:secondary-index-keys :idx/historical]))
                "historical branch uses the key-map stored on its source commit")))
        (finally
          (d/release conn)
          (d/delete-database cfg))))))

(deftest test-scriptum-branch-and-merge
  (testing "secondary index survives branch, diverge, and merge"
    (let [cfg {:store {:backend :file
                       :id (java.util.UUID/randomUUID)
                       :path (str (scratch/path) "/datahike-scriptum-gc-" (random-uuid))}
               :writer {:backend :self :writer-ownership :exclusive}
               :keep-history? false
               :schema-flexibility :write}
          scriptum-path (fs/temp-dir! "scriptum-ver-test-")
          _ (d/create-database cfg)
          conn (d/connect cfg)]
      (try
        ;; Schema + data
        (d/transact conn [{:db/ident :person/name
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :person/bio
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
        (d/transact conn [{:person/name "Alice" :person/bio "Machine learning researcher"}
                          {:person/name "Bob" :person/bio "Database engineer"}])

        ;; Add fulltext secondary index
        (d/transact conn [{:db/ident :idx/fulltext
                           :db.secondary/type :scriptum
                           :db.secondary/attrs [:person/name :person/bio]
                           :db.secondary/config {:path scriptum-path}}])
        (Thread/sleep 1500)

        ;; Step 1: Verify fulltext works on main
        (let [ft (get-in (d/db conn) [:secondary-indices :idx/fulltext])
              results (sec/-search ft {:query "machine" :field :value} nil)]
          (is (= 1 (es/entity-bitset-cardinality results))
              "Main should find 1 'machine' result (Alice)"))

        ;; Step 2: Branch
        (dv/branch! conn :main :feature)
        (let [feat-conn (d/connect (assoc cfg :branch :feature))]
          (try
            (Thread/sleep 1500)

            ;; Feature branch should inherit parent's fulltext index
            (let [ft (get-in (d/db feat-conn) [:secondary-indices :idx/fulltext])]
              (is (some? ft) "Feature branch should have fulltext index")
              (when ft
                (let [results (sec/-search ft {:query "machine" :field :value} nil)]
                  (is (= 1 (es/entity-bitset-cardinality results))
                      "Feature should inherit Alice from main"))))

            ;; Step 3: Add data on feature branch
            (d/transact feat-conn [{:person/name "Charlie" :person/bio "Machine learning engineer"}])
            (let [ft (get-in (d/db feat-conn) [:secondary-indices :idx/fulltext])]
              (when ft
                (let [results (sec/-search ft {:query "machine" :field :value} nil)]
                  (is (= 2 (es/entity-bitset-cardinality results))
                      "Feature should find Alice + Charlie for 'machine'"))))

            ;; Both immutable generation roots are live at once. A full sweep
            ;; must walk every registered Datahike branch and then Scriptum's
            ;; exact snapshot manifests, not just whichever adapter view the
            ;; main connection currently holds.
            (is (set? (<?? S (d/gc-storage conn (java.util.Date.)
                                           {:min-age-ms 0}))))
            (let [main-ft (get-in (d/db conn) [:secondary-indices :idx/fulltext])
                  feature-ft (get-in (d/db feat-conn)
                                     [:secondary-indices :idx/fulltext])]
              (is (= 1 (es/entity-bitset-cardinality
                        (sec/-search main-ft {:query "machine" :field :value} nil)))
                  "GC preserves main's exact older generation")
              (is (= 2 (es/entity-bitset-cardinality
                        (sec/-search feature-ft {:query "machine" :field :value} nil)))
                  "GC preserves feature's divergent generation"))

            ;; Step 4: Merge feature into main
            (dv/merge! conn #{:feature}
                       [{:person/name "Charlie" :person/bio "Machine learning engineer"}]
                       nil)
            (let [ft (get-in (d/db conn) [:secondary-indices :idx/fulltext])
                  results (sec/-search ft {:query "machine" :field :value} nil)]
              (is (= 2 (es/entity-bitset-cardinality results))
                  "Main after merge should find Alice + Charlie"))

            ;; Verify merge commit has multiple parents
            (let [parents (get-in (d/db conn) [:meta :datahike/parents])]
              (is (>= (count parents) 2)
                  "Merge commit should have at least 2 parents"))

            (finally
              (d/release feat-conn))))
        (finally
          (d/release conn)
          (d/delete-database cfg))))))

;; ---------------------------------------------------------------------------
;; Writer-routed merge test

(deftest test-merge-through-writer
  (testing "merge! routes through writer and creates multi-parent commit"
    (let [cfg {:store {:backend :memory :id (java.util.UUID/randomUUID)}
               :writer {:backend :self :writer-ownership :exclusive}
               :keep-history? false
               :schema-flexibility :write}
          _ (d/create-database cfg)
          conn (d/connect cfg)]
      (try
        (d/transact conn [{:db/ident :item/name
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
        (d/transact conn [{:item/name "Apple"}])

        (dv/branch! conn :main :alt)
        (let [alt-conn (d/connect (assoc cfg :branch :alt))]
          (try
            (d/transact alt-conn [{:item/name "Banana"}])

            (dv/merge! conn #{:alt}
                       [{:item/name "Banana"}]
                       nil)

            (let [db (d/db conn)
                  parents (get-in db [:meta :datahike/parents])]
              (is (>= (count parents) 2)
                  "Merge commit should have at least 2 parents"))

            (let [db (d/db conn)]
              (is (some? (d/q '[:find ?e . :where [?e :item/name "Apple"]] db)))
              (is (some? (d/q '[:find ?e . :where [?e :item/name "Banana"]] db))))

            (finally
              (d/release alt-conn))))
        (finally
          (d/release conn)
          (d/delete-database cfg))))))

;; ---------------------------------------------------------------------------
;; Persistence round-trip: commit, release, reconnect

(deftest test-secondary-index-persistence-roundtrip
  (testing "secondary index state survives release + reconnect"
    (let [cfg {:store {:backend :file
                       :id (java.util.UUID/randomUUID)
                       :path (fs/temp-store-path! "datahike-ver-test-")}
               :writer {:backend :self :writer-ownership :exclusive}
               :keep-history? false
               :schema-flexibility :write}
          scriptum-path (fs/temp-dir! "scriptum-persist-")
          _ (d/create-database cfg)
          conn (d/connect cfg)]
      (try
        (d/transact conn [{:db/ident :person/name
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
        (d/transact conn [{:person/name "Alice"}
                          {:person/name "Bob"}])

        ;; Add scriptum index
        (d/transact conn [{:db/ident :idx/fulltext
                           :db.secondary/type :scriptum
                           :db.secondary/attrs [:person/name]
                           :db.secondary/config {:path scriptum-path}}])
        (Thread/sleep 1500)

        ;; Verify works
        (let [ft (get-in (d/db conn) [:secondary-indices :idx/fulltext])]
          (is (some? ft) "Index should exist")
          (when ft
            (is (= :ready (get-in (d/db conn) [:schema :idx/fulltext :db.secondary/status])))))

        ;; Release and reconnect
        (d/release conn)
        (let [conn2 (d/connect cfg)]
          (try
            (Thread/sleep 1500)

            ;; Verify index survives reconnect
            (let [db (d/db conn2)
                  ft (get-in db [:secondary-indices :idx/fulltext])
                  status (get-in db [:schema :idx/fulltext :db.secondary/status])]
              (is (some? ft) "Index should be restored after reconnect")
              (is (= :ready status) "Status should be :ready after restore")
              (when ft
                (let [results (sec/-search ft {:query "Alice" :field :value} nil)]
                  (is (= 1 (es/entity-bitset-cardinality results))
                      "Restored index should find Alice"))))

            (finally
              (d/release conn2))))
        (finally
          (d/delete-database cfg))))))
