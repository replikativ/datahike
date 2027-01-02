(ns datahike.test.fast-forward-test
  (:require [clojure.core.async :as async]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.connections :as connections]
            [datahike.gc :as gc]
            [datahike.gc-roots :as roots]
            [datahike.index.secondary :as sec]
            [datahike.tx-preds :as txp]
            [datahike.versioning :as v]
            [konserve.core :as k])
  (:import [clojure.lang ExceptionInfo]))

(defn- cfg [backend ownership]
  (let [id (random-uuid)]
    {:store (cond-> {:backend backend :id id}
              (= :file backend)
              (assoc :path (str (System/getProperty "java.io.tmpdir") "/dh-fast-forward-" id)))
     :writer {:backend :self :writer-ownership ownership}
     :keep-history? true
     :schema-flexibility :read}))

(def ^:private variants
  (for [backend [:memory :file] ownership [:shared :exclusive]]
    [backend ownership]))

(defn- with-db* [config f]
  (d/create-database config)
  (let [conn (d/connect config)]
    (try (f conn)
         (finally (d/release conn)
                  (d/delete-database config)))))

(defmacro ^:private with-db [[conn config] & body]
  `(with-db* ~config (fn [~conn] ~@body)))

(defmacro ^:private with-branch [[conn config branch] & body]
  `(let [~conn (d/connect (assoc ~config :branch ~branch))]
     (try ~@body (finally (d/release ~conn)))))

(defn- error-type [f]
  (try (f) nil
       (catch ExceptionInfo e (:type (ex-data e)))))

(defn- names [db]
  (set (d/q '[:find [?n ...] :where [_ :name ?n]] db)))

(defn- commit-keys [conn]
  (set (filter uuid? (map :key (k/keys (:store @conn) {:sync? true})))))

(deftest takes-over-the-commit
  (doseq [[backend ownership] variants]
    (testing (str backend " " ownership)
      (let [config (cfg backend ownership)]
        (with-db [conn config]
          (d/transact conn [{:name "a"}])
          (d/branch! conn :main :feature)
          (with-branch [feature config :feature]
            (d/transact feature [{:name "b"}])
            (d/transact feature [{:name "c"}])
            (let [before (d/commit-id @conn)
                  target (d/commit-id @feature)
                  stored (commit-keys conn)
                  report (d/fast-forward! conn :feature)]
              (is (= target (d/commit-id @conn) (d/commit-id (:db-after report))))
              (is (= before (d/commit-id (:db-before report))))
              (is (= [] (:tx-data report)))
              (is (= stored (commit-keys conn)) "no new record")
              (is (= #{"a" "b" "c"} (names @conn)))
              (is (= :main (get-in @conn [:config :branch])))
              (is (= :main (get-in (k/get (:store @conn) [:branch :main] nil {:sync? true})
                                   [:config :branch])))
              (testing "both branches go on independently"
                (d/transact conn [{:name "main"}])
                (d/transact feature [{:name "side"}])
                (is (= #{target} (d/parent-commit-ids @conn) (d/parent-commit-ids @feature)))
                (is (= #{"a" "b" "c" "main"} (names @conn)))
                (is (= #{"a" "b" "c" "side"} (names @feature))))
              (testing "the head is what a new connection opens"
                (d/release conn)
                (with-branch [again config :main]
                  (is (= #{"a" "b" "c" "main"} (names @again))))))))))))

(deftest by-commit-id-and-through-a-merge
  (let [config (cfg :memory :shared)]
    (with-db [conn config]
      (d/transact conn [{:name "a"}])
      (d/branch! conn :main :feature)
      (with-branch [feature config :feature]
        (d/transact feature [{:name "b"}])
        (let [middle (d/commit-id @feature)]
          (d/transact feature [{:name "c"}])
          (d/fast-forward! conn middle)
          (is (= #{"a" "b"} (names @conn))))
        (d/transact conn [{:name "main"}])
        ;; The head of :main is now the second parent of the target.
        (d/merge-db feature #{:main} [{:name "main"}])
        (d/fast-forward! conn :feature)
        (is (= (d/commit-id @feature) (d/commit-id @conn)))
        (is (= #{"a" "b" "c" "main"} (names @conn)))))))

(deftest refusals-change-nothing
  (doseq [ownership [:shared :exclusive]]
    (let [config (cfg :memory ownership)]
      (with-db [conn config]
        (d/transact conn [{:name "a"}])
        (let [old (d/commit-id @conn)]
          (d/branch! conn :main :feature)
          (with-branch [feature config :feature]
            (d/transact feature [{:name "b"}])
            (d/transact conn [{:name "main"}])
            (let [head (d/commit-id @conn)
                  refused (fn [target] (error-type #(d/fast-forward! conn target)))]
              (is (= :fast-forward/diverged (refused :feature)))
              (is (= :fast-forward/diverged (refused old)) "an ancestor is behind")
              (is (= :branch-does-not-exist (refused :nope)))
              (is (= :fast-forward/target-not-found (refused (random-uuid))))
              (is (= :fast-forward/invalid-target (refused "feature")))
              (is (= head (d/commit-id @conn)
                     (get-in (k/get (:store @conn) [:branch :main] nil {:sync? true})
                             [:meta :datahike/commit-id])))
              (testing "the current head is no change"
                (let [{:keys [db-before db-after]} (d/fast-forward! conn head)]
                  (is (= head (d/commit-id db-before) (d/commit-id db-after)))))
              (testing "the writer goes on"
                (d/transact conn [{:name "still"}])
                (is (= #{"a" "main" "still"} (names @conn)))))))))))

(deftest needs-the-commits-in-between
  (testing "missing history is not mistaken for divergence"
    (let [config (cfg :memory :shared)]
      (with-db [conn config]
        (d/transact conn [{:name "a"}])
        (d/branch! conn :main :feature)
        (with-branch [feature config :feature]
          (d/transact feature [{:name "b"}])
          (let [middle (d/commit-id @feature)]
            (d/transact feature [{:name "c"}])
            (k/dissoc (:store @conn) [:commit middle] {:sync? true})
            (is (= :fast-forward/incomplete-history
                   (error-type #(d/fast-forward! conn :feature))))
            (is (= #{"a"} (names @conn))))))))
  (testing "without commit records"
    (let [config (assoc (cfg :memory :shared) :commit-graph? false)]
      (with-db [conn config]
        (d/transact conn [{:name "a"}])
        (d/branch! conn :main :feature)
        (is (= :fast-forward/no-commit-graph
               (error-type #(d/fast-forward! conn :feature))))))))

(deftest ordered-with-transactions
  (doseq [[backend ownership] variants]
    (testing (str backend " " ownership)
      (let [config (cfg backend ownership)]
        (with-db [conn config]
          (d/transact conn [{:name "a"}])
          (testing "queued transactions are committed first, and so make it diverge"
            (d/branch! conn :main :one)
            (with-branch [one config :one]
              (d/transact one [{:name "one"}])
              (let [txs (mapv #(d/transact! conn [{:name (str "tx" %)}]) (range 20))
                    ff (v/fast-forward! conn :one {:sync? false})
                    later (d/transact! conn [{:name "later"}])]
                (run! deref txs)
                (is (= :fast-forward/diverged (error-type #(deref ff))))
                @later
                (is (= 22 (count (names @conn)))))))
          (testing "transactions queued behind it build on the new head"
            (d/branch! conn :main :two)
            (with-branch [two config :two]
              (d/transact two [{:name "two"}])
              (let [ff (v/fast-forward! conn :two {:sync? false})
                    txs (mapv #(d/transact! conn [{:name (str "after" %)}]) (range 20))]
                (is (= (d/commit-id @two) (d/commit-id (:db-after @ff))))
                (run! deref txs)
                (is (= 43 (count (names @conn))))
                (is (contains? (names @conn) "two"))))))))))

(deftest a-foreign-commit-is-not-overwritten
  (testing "the branch moves between the check and the head write"
    (doseq [guarded? [false true]
            :let [config (cfg :file :shared)]]
      (with-db [conn config]
        (d/transact conn [{:name "a"}])
        (d/branch! conn :main :feature)
        (with-branch [feature config :feature]
          (d/transact feature [{:name "b"}])
          (let [original k/assoc
                store (:store @conn)
                raced? (atom false)]
            (with-redefs [k/assoc (fn [s key value & args]
                                    (when (and (= [:branch :main] key) (compare-and-set! raced? false true))
                                      ;; same content, new revision
                                      (original store [:branch :main] (k/get store [:branch :main] nil {:sync? true})
                                                {:sync? true}))
                                    (apply original s key value args))]
              (is (= :datahike/head-conflict
                     (error-type #(if guarded?
                                    (d/compare-and-fast-forward! conn (d/commit-id @conn) :feature)
                                    (d/fast-forward! conn :feature))))))
            (is @raced?)
            (is (= #{"a"} (names @conn)))
            (d/fast-forward! conn :feature)
            (is (= #{"a" "b"} (names @conn)))))))))

(deftest listeners-and-predicates
  (let [config (cfg :memory :shared)
        store-id (get-in config [:store :id])]
    (with-db [conn config]
      (d/transact conn [{:name "a"}])
      (d/branch! conn :main :feature)
      (with-branch [feature config :feature]
        (d/transact feature [{:name "b"}])
        (testing "a predicate can refuse it by its operation"
          (txp/register-tx-pred! store-id
                                 (fn [{:keys [db-after] :datahike/keys [tx-ops]}]
                                   (when (and (contains? tx-ops :db/fast-forward)
                                              (contains? (names db-after) "b"))
                                     (throw (ex-info "no" {:type ::refused})))))
          (try
            (is (= ::refused (error-type #(d/fast-forward! conn :feature))))
            (is (= #{"a"} (names @conn)))
            (finally (txp/unregister-tx-pred! store-id))))
        (let [events (atom []) reports (atom [])]
          (d/listen-commits conn :test #(swap! events conj %))
          (d/listen conn :test #(swap! reports conj %))
          (d/fast-forward! conn :feature)
          (d/fast-forward! conn :feature)
          (is (= [[[] (d/commit-id @feature)]]
                 (map (juxt :tx-data (comp d/commit-id :db-after)) @reports))
              "once: the second call changes nothing")
          (is (= [{:type :datahike/commit :fast-forward? true :branch :main
                   :commit-id (d/commit-id @feature) :tx-count 0 :tx-reports []}]
                 (map #(select-keys % [:type :fast-forward? :branch :commit-id :tx-count :tx-reports])
                      @events))))))))

(deftest the-taken-over-commit-survives-gc
  (let [config (cfg :file :shared)]
    (with-db [conn config]
      (d/transact conn [{:name "a"}])
      (d/branch! conn :main :feature)
      (with-branch [feature config :feature]
        (d/transact feature (mapv #(hash-map :name (str "n" %)) (range 2000))))
      (d/fast-forward! conn :feature)
      (d/delete-branch! conn :feature)
      (d/gc-storage conn (java.util.Date.) {:min-age-ms 0})
      (d/release conn)
      (with-branch [again config :main]
        (is (= 2001 (count (names @again))))
        (d/transact again [{:name "more"}])
        (is (= 2002 (count (names @again))))))))

(defn- answer
  "The value of a promise, its error, or ::timed-out."
  [p]
  (try (deref p 15000 ::timed-out) (catch Throwable e e)))

(defn- with-paused-pred*
  "Call `f` with a promise that is delivered when a write for which `pause?`
   holds reaches the predicates, and with a function that lets it go on. Given an
   error, that function rejects the write with it."
  [config pause? f]
  (let [store-id (get-in config [:store :id]) entered (promise) release (promise)]
    (txp/register-tx-pred! store-id
                           (fn [report]
                             (when (pause? report)
                               (deliver entered true)
                               (when-let [e @release] (throw e)))))
    (try (f entered #(deliver release %))
         (finally (deliver release nil)
                  (txp/unregister-tx-pred! store-id)))))

(defn- fast-forward? [report] (contains? (:datahike/tx-ops report) :db/fast-forward))

(deftest checks-expected-head-in-writer-order
  (doseq [[backend ownership] variants]
    (testing (str backend " " ownership)
      (let [config (cfg backend ownership)]
        (with-db [conn config]
          (d/transact conn [{:name "a"}])
          (d/branch! conn :main :feature)
          (with-branch [feature config :feature]
            (d/transact feature [{:name "b"}])
            (let [a (d/commit-id @conn)
                  b (d/commit-id @feature)
                  c (d/commit-id (:db-after (d/transact feature [{:name "c"}])))]
              ;; Both callers observe A. Pause the first before its write so a
              ;; caller-side check would accept both A -> B and A -> C.
              (with-paused-pred* config fast-forward?
                (fn [entered go-on!]
                  (let [first-move (v/compare-and-fast-forward! conn a b {:sync? false})]
                    (is (true? (deref entered 15000 false)))
                    (is (= a (d/commit-id @conn)))
                    (let [second-move (v/compare-and-fast-forward! conn a c {:sync? false})]
                      (go-on! nil)
                      (is (= b (d/commit-id (:db-after (answer first-move)))))
                      (is (= {:type :fast-forward/stale-head :branch :main
                              :expected-head a :actual-head b}
                             (ex-data (answer second-move))))))))
              (is (= b (d/commit-id @conn)))
              (is (= :fast-forward/stale-head
                     (error-type #(d/compare-and-fast-forward! conn a b))) "even at target")
              (is (= :fast-forward/invalid-expected-head
                     (error-type #(v/compare-and-fast-forward! conn nil c))))
              (is (= :fast-forward/diverged
                     (error-type #(d/compare-and-fast-forward! conn b a))))
              (let [report (d/compare-and-fast-forward! conn b c)]
                (is (= b (d/commit-id (:db-before report))))
                (is (= c (d/commit-id (:db-after report)) (d/commit-id @conn)))
                (is (= #{b} (d/parent-commit-ids @conn))))
              (let [{:keys [db-before db-after]} (d/compare-and-fast-forward! conn c c)]
                (is (identical? db-before db-after)))
              (d/transact conn [{:name "later"}])
              (is (= #{c} (d/parent-commit-ids @conn))))))))))

(deftest guarded-fast-forward-requires-a-revision
  (let [config (cfg :memory :exclusive)]
    (with-db [conn config]
      (let [head (d/commit-id @conn)]
        (with-redefs [k/conditional-write-domain (constantly nil)]
          (is (= :datahike/fencing-unavailable
                 (error-type #(d/compare-and-fast-forward! conn head head)))))))))

(deftest a-released-connection-does-not-overwrite-its-successor
  (let [config (cfg :file :exclusive)]
    (d/create-database config)
    (let [conn (d/connect config)]
      (d/transact conn [{:name "a"}])
      (d/branch! conn :main :feature)
      (with-branch [feature config :feature]
        (d/transact feature [{:name "b"}]))
      (with-paused-pred* config fast-forward?
        (fn [entered go-on!]
          (let [ff (v/fast-forward! conn :feature {:sync? false})]
            (is (true? (deref entered 15000 false)))
            (d/release conn)
            ;; A connect here waits for the released writer. Another process
            ;; does not know of it.
            (binding [connections/*connections* (atom {})]
              (with-branch [successor config :main]
                (d/transact successor [{:name "successor"}])
                (go-on! nil)
                (is (= :datahike/head-conflict (:type (ex-data (answer ff)))))
                (is (= :connection-has-been-released (error-type #(deref conn))))
                (d/transact successor [{:name "more"}])
                (is (= #{"a" "successor" "more"} (names @successor)))))))))
    (with-branch [conn config :main]
      (is (= #{"a" "successor" "more"} (names @conn))))
    (d/delete-database config)))

(defn- failing-head-write
  "`k/assoc` that reports a failure for the next write to `:main`, after having
   performed it if `lands?`."
  [lands?]
  (let [original k/assoc failed? (atom false)]
    (fn [store key & args]
      (if (and (= [:branch :main] key) (compare-and-set! failed? false true))
        (async/go (when lands? (async/<! (apply original store key args)))
                  (ex-info "connection reset" {:type ::reset}))
        (apply original store key args)))))

(deftest an-uncertain-head-write
  (doseq [ownership [:shared :exclusive]]
    (testing (str ownership)
      (let [config (cfg :memory ownership)]
        (with-db [conn config]
          (d/transact conn [{:name "a"}])
          (d/branch! conn :main :feature)
          (with-branch [feature config :feature]
            (d/transact feature [{:name "b"}])
            (testing "that landed is a success"
              (with-redefs [k/assoc (failing-head-write true)]
                (is (= (d/commit-id @feature)
                       (d/commit-id (:db-after (d/fast-forward! conn :feature))))))
              (d/transact conn [{:name "main"}])
              (is (= #{"a" "b" "main"} (names @conn))))
            (testing "that cannot be confirmed stops the writer"
              (d/branch! conn :main :other)
              (with-branch [other config :other]
                (d/transact other [{:name "c"}])
                (with-redefs [k/assoc (failing-head-write false)]
                  (let [ff (v/fast-forward! conn :other {:sync? false})
                        queued (d/transact! conn [{:name "queued"}])]
                    (is (= :fast-forward/outcome-unknown (:type (ex-data (answer ff)))))
                    (is (instance? Throwable (answer queued)))))
                (is (= :writer-shut-down
                       (error-type #(d/transact conn [{:name "late"}]))))))))))))

(deftest the-target-survives-a-collection
  (let [config (cfg :file :shared)]
    (with-db [conn config]
      (d/transact conn [{:name "a"}])
      (d/branch! conn :main :feature)
      (with-branch [feature config :feature]
        (d/transact feature (mapv #(hash-map :name (str "n" %)) (range 2000)))
        (let [target (d/commit-id @feature)]
          (with-paused-pred* config fast-forward?
            (fn [entered go-on!]
              (let [ff (v/fast-forward! conn target {:sync? false})]
                (is (true? (deref entered 15000 false)))
                (d/transact feature (mapv #(hash-map :name (str "m" %)) (range 2000)))
                (Thread/sleep 5)
                @(d/gc-storage feature (java.util.Date.) {:min-age-ms 0})
                (go-on! nil)
                (is (= target (d/commit-id (:db-after (answer ff))))))))
          (is (some? (k/get (:store @conn) [:commit target] nil {:sync? true})))
          (is (= {} (roots/roots (:store @conn) {:sync? true})) "the root is released")
          (with-redefs [gc/cutoff-collections (constantly {:active 1 :generation 1})]
            (is (= :fast-forward/gc-running (error-type #(d/fast-forward! conn :feature))))
            (is (= {} (roots/roots (:store @conn) {:sync? true}))))))
      (d/release conn)
      (with-branch [again config :main]
        (is (= 2001 (count (names @again))))))))

(deftest queued-fast-forwards-are-answered-after-a-release
  (doseq [ownership [:shared :exclusive]]
    (let [config (cfg :memory ownership)]
      (d/create-database config)
      (let [conn (d/connect config)]
        (d/transact conn [{:name "a"}])
        (d/branch! conn :main :feature)
        (with-branch [feature config :feature]
          (d/transact feature [{:name "b"}]))
        (with-paused-pred* config #(seq (:tx-data %))
          (fn [entered go-on!]
            (let [tx (d/transact! conn [{:name "rejected"}])
                  _ (is (true? (deref entered 15000 false)))
                  ffs (mapv (fn [_] (v/fast-forward! conn :feature {:sync? false})) (range 2))]
              (d/release conn)
              (go-on! (ex-info "no" {:type ::refused}))
              (is (= ::refused (:type (ex-data (answer tx)))))
              (is (every? #(map? (answer %)) ffs) "accepted before the release, so they take place"))))
        (d/delete-database config)))))

(deftest goes-after-a-transaction-that-is-retried
  (let [config (cfg :memory :shared)]
    (with-db [conn config]
      (d/transact conn [{:name "a"}])
      (d/branch! conn :main :feature)
      (with-branch [feature config :feature]
        (d/transact feature [{:name "b"}]))
      (let [original k/assoc
            store (:store @conn)
            raced? (atom false)]
        (with-redefs [k/assoc (fn [s key & args]
                                (when (and (= [:branch :main] key) (compare-and-set! raced? false true))
                                  (original store [:branch :main] (k/get store [:branch :main] nil {:sync? true})
                                            {:sync? true}))
                                (apply original s key args))]
          (let [tx (d/transact! conn [{:name "main"}])
                ff (v/fast-forward! conn :feature {:sync? false})
                later (d/transact! conn [{:name "later"}])]
            (is (map? (answer tx)))
            (is (= :fast-forward/diverged (:type (ex-data (answer ff)))))
            (is (map? (answer later)))
            (is @raced?)
            (is (= #{"a" "main" "later"} (names @conn)))))))))

(deftest a-tiered-store-is-asked-for-the-current-branch
  (let [id (random-uuid)
        config {:store {:backend :tiered :id id
                        :frontend-config {:backend :memory :id id}
                        :backend-config {:backend :file :id id
                                         :path (str (System/getProperty "java.io.tmpdir")
                                                    "/dh-fast-forward-" id)}}
                :schema-flexibility :read}]
    (with-db [conn config]
      (d/transact conn [{:name "a"}])
      (d/branch! conn :main :feature)
      (with-branch [feature config :feature]
        (d/transact feature [{:name "b"}])
        (let [frontend (:frontend-store (:store @conn))
              stale (k/get (:store @conn) [:branch :feature] nil {:sync? true})]
          (d/transact feature [{:name "c"}])
          ;; as if another process had written the second transaction
          (k/assoc frontend [:branch :feature] stale {:sync? true})
          (d/fast-forward! conn :feature)
          (is (= (d/commit-id @feature) (d/commit-id @conn)))
          (is (= #{"a" "b" "c"} (names @conn))))))))

(defrecord RebuiltIndex [attrs values]
  sec/ISecondaryIndex
  (-search [_ _ _] nil)
  (-estimate [_ _] 0)
  (-can-order? [_ _ _] false)
  (-slice-ordered [_ _ _ _ _ _] nil)
  (-indexed-attrs [_] attrs)
  (-transact [this {:keys [datom added?]}]
    (assoc this :values ((if added? conj disj) values (:v datom)))))

(sec/register-index-type! :test/fast-forward-rebuilt
                          (fn [config _db] (->RebuiltIndex (set (:attrs config)) #{})))

(deftest rebuilds-indexes-that-are-not-stored
  (let [config (cfg :memory :exclusive)
        ready? (fn [conn]
                 (loop [n 500]
                   (let [status (get-in @conn [:schema :idx/names :db.secondary/status])]
                     (cond (= :ready status) true
                           (zero? n) status
                           :else (do (Thread/sleep 10) (recur (dec n)))))))
        indexed (fn [conn] (:values (get-in @conn [:secondary-indices :idx/names])))]
    (with-db [conn config]
      (d/transact conn [{:db/ident :name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}
                        {:db/ident :idx/names
                         :db.secondary/type :test/fast-forward-rebuilt
                         :db.secondary/attrs [:name]}])
      (d/transact conn [{:name "a"}])
      (is (true? (ready? conn)))
      (d/branch! conn :main :feature)
      (with-branch [feature config :feature]
        (is (true? (ready? feature)))
        (d/transact feature [{:name "b"}])
        (d/fast-forward! conn :feature)
        (d/transact conn [{:name "c"}])
        (is (true? (ready? conn)))
        (is (= #{"a" "b" "c"} (names @conn) (indexed conn)))))))
