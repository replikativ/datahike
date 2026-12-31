(ns datahike.test.release-test
  "What a connection accepted before its release is finished and answered, and no
   second writer starts on the branch before that."
  (:require [clojure.core.async :as async]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.connections :as connections]
            [datahike.connector :as connector]
            [datahike.tx-preds :as txp]
            [datahike.versioning :as v]))

(defn- cfg [backend ownership]
  (let [id (random-uuid)]
    {:store (cond-> {:backend backend :id id}
              (= :file backend)
              (assoc :path (str (System/getProperty "java.io.tmpdir") "/dh-release-" id)))
     :schema-flexibility :read
     :writer {:backend :self :writer-ownership ownership}}))

(defn- names [db]
  (set (d/q '[:find [?n ...] :where [_ :name ?n]] db)))

(defn- answer
  "The value of a promise or future, its error, or ::pending."
  ([p] (answer p 15000))
  ([p ms] (try (deref p ms ::pending)
               (catch java.util.concurrent.ExecutionException e (ex-cause e))
               (catch Throwable e e))))

(defn- with-slow-transaction*
  "Connect, and call `f` with the connection, the promise of a transaction that
   is held up before its commit, and a function that lets it go on."
  [config f]
  (d/create-database config)
  (let [store-id (get-in config [:store :id])
        entered (promise)
        release (promise)
        conn (d/connect config)]
    (d/transact conn [{:name "first"}])
    (txp/register-tx-pred! store-id
                           (fn [report]
                             (when (some #(= "slow" (:v %)) (:tx-data report))
                               (deliver entered true)
                               @release)))
    (try
      (let [slow (d/transact! conn [{:name "slow"}])]
        (is (true? (deref entered 15000 false)))
        (f conn slow #(deliver release true)))
      (finally
        (deliver release true)
        (txp/unregister-tx-pred! store-id)
        (d/delete-database config)))))

(deftest a-reconnect-waits-for-the-released-writer
  (doseq [backend [:memory :file]
          ownership [:exclusive :shared]
          sync? [true false]]
    (testing (str backend " " ownership " sync? " sync?)
      (let [config (cfg backend ownership)]
        (with-slow-transaction* config
          (fn [conn slow go-on!]
            (let [queued (mapv #(d/transact! conn [{:name %}]) ["q1" "q2" "q3"])
                  released (future (d/release conn) :released)
                  _ (is (= :released (answer released 5000)) "release does not wait")
                  reconnect (future (if sync?
                                      (d/connect config)
                                      (async/<!! (d/connect config {:sync? false}))))]
              (is (= ::pending (answer reconnect 200)))
              (go-on!)
              (let [again (answer reconnect)
                    all #{"first" "slow" "q1" "q2" "q3"}]
                (is (every? #(= all (into all (names (:db-after (answer %)))))
                            (cons slow queued)))
                (is (every? #(map? (answer %)) queued))
                (is (= all (names @again)))
                (d/transact again [{:name "successor"}])
                (d/release again)
                (let [last-conn (d/connect config)]
                  (is (= (conj all "successor") (names @last-conn)))
                  (d/release last-conn))))))))))

(deftest a-transaction-right-after-connect-survives-the-release
  (doseq [ownership [:exclusive :shared]
          _ (range 20)]
    (let [config (cfg :memory ownership)]
      (d/create-database config)
      (let [conn (d/connect config)
            tx (d/transact! conn [{:name "a"}])]
        (d/release conn)
        (is (map? (answer tx)))
        (let [again (d/connect config)]
          (is (= #{"a"} (names @again)))
          (d/release again)))
      (d/delete-database config))))

(deftest a-released-writer-still-retries-after-a-head-conflict
  (let [config (cfg :memory :shared)]
    (with-slow-transaction* config
      (fn [conn slow go-on!]
        (let [queued (d/transact! conn [{:name "queued"}])]
          (d/release conn)
          ;; Another process does not see this one's registry.
          (binding [connections/*connections* (atom {})]
            (let [other (d/connect config)]
              (d/transact other [{:name "other"}])
              (d/release other)))
          (go-on!)
          (is (map? (answer slow)))
          (is (map? (answer queued)))
          (let [again (d/connect config)]
            (is (= #{"first" "other" "slow" "queued"} (names @again)))
            (d/release again)))))))

(deftest a-fast-forward-accepted-before-the-release-takes-place
  (doseq [ownership [:exclusive :shared]]
    (let [config (cfg :memory ownership)]
      (d/create-database config)
      (let [conn (d/connect config)]
        (d/transact conn [{:name "a"}])
        (d/branch! conn :db :feature)
        (let [feature (d/connect (assoc config :branch :feature))]
          (d/transact feature [{:name "b"}])
          (let [ff (v/fast-forward! conn :feature {:sync? false})]
            (d/release conn)
            (is (= (d/commit-id @feature) (d/commit-id (:db-after (answer ff))))))
          (d/release feature))
        (let [again (d/connect config)]
          (is (= #{"a" "b"} (names @again)))
          (d/release again)))
      (d/delete-database config))))

(deftest a-connect-gives-up-on-a-writer-that-does-not-finish
  (let [config (cfg :memory :exclusive)]
    (with-slow-transaction* config
      (fn [conn slow go-on!]
        (d/release conn)
        (binding [connections/*close-timeout-ms* 50]
          (is (= :datahike/connection-closing
                 (:type (ex-data (try (d/connect config) (catch Exception e e)))))))
        (go-on!)
        (is (map? (answer slow)))
        (let [again (d/connect config)]
          (is (= #{"first" "slow"} (names @again)))
          (d/release again))))))

(deftest only-the-last-release-of-the-same-branch-is-waited-for
  (let [config (cfg :memory :exclusive)]
    (with-slow-transaction* config
      (fn [conn _slow _go-on!]
        (testing "a lease remains"
          (let [second-lease (d/connect config)]
            (d/release second-lease)
            (let [third-lease (answer (future (d/connect config)) 5000)]
              (is (identical? conn third-lease))
              (d/release third-lease))))
        (testing "another branch"
          (d/branch! conn :db :other)
          (d/release conn)
          (let [other (answer (future (d/connect (assoc config :branch :other))) 5000)]
            (is (= #{"first"} (names @other)))
            (d/release other)))))))

(deftest a-release-can-wait
  (doseq [ownership [:exclusive :shared]
          wait [#(d/release % {:sync? true})
                #(async/<!! (d/release % {:sync? false}))]]
    (let [config (cfg :memory ownership)]
      (with-slow-transaction* config
        (fn [conn slow go-on!]
          (testing "not for a connection others hold"
            (is (identical? conn (d/connect config)))
            (is (not= ::pending (answer (future (wait conn)) 5000))))
          (let [released (future (wait conn))]
            (is (= ::pending (answer released 200)))
            (testing "gives up"
              (binding [connections/*close-timeout-ms* 50]
                (is (= :datahike/connection-closing
                       (:type (ex-data (answer (future (d/release conn {:sync? true})))))))))
            (go-on!)
            (is (contains? #{nil true} (answer released)))
            (is (map? (answer slow 0)) "answered before the release is"))
          (is (nil? (d/release conn {:sync? true})) "again")
          (is (true? (async/<!! (d/release conn {:sync? false})))))))))

(deftest a-release-for-all-holders
  (let [config (cfg :memory :shared)]
    (d/create-database config)
    (let [conn (d/connect config)]
      (d/connect config)
      (is (nil? (d/release conn {:release-all? true :sync? true})))
      (is (= :released @(:wrapped-atom conn))))
    (d/delete-database config)))

(deftest a-delete-waits-for-the-released-writer
  (let [config (cfg :file :exclusive)]
    (with-slow-transaction* config
      (fn [conn slow go-on!]
        (d/release conn)
        (let [deleted (future (d/delete-database config))]
          (is (= ::pending (answer deleted 200)))
          (go-on!)
          (is (map? (answer slow)))
          (answer deleted)
          (is (false? (d/database-exists? config))))))))

(deftest exact-waits-ignore-unrelated-closing-branches
  (let [id [:store :review]
        conn (connections/closable! (connector/->Connection (atom {})) id)
        ch (::connections/closed (meta conn))
        sibling (async/promise-chan)
        pending {id {ch nil sibling nil} [:store :unrelated] {(async/promise-chan) nil}}
        ;; Refuse a linear walk even if the requested key would be first.
        direct (reify clojure.lang.ILookup
                 (valAt [_ k] (get pending k))
                 (valAt [_ k missing] (get pending k missing))
                 clojure.lang.Seqable
                 (seq [_] (throw (AssertionError. "scanned closing branches"))))]
    (binding [connections/*connections* (atom (with-meta {} {::connections/closing direct}))]
      (is (nil? (connections/closing-branch [:store :new])))
      (is (nil? (connections/closing (constantly false) conn)))
      (let [both (connections/closing-branch id)
            one (connections/closing any? conn)]
        (is (some? one))
        (is (some? both))
        (async/close! ch)
        (is (true? (async/<!! one)))
        (is (nil? (async/poll! both)))
        (async/close! sibling)
        (is (true? (async/<!! both)))))
    ;; An older handle may refer to the same branch with a different
    ;; completion channel. A store-wide wait still covers other branches.
    (let [other (async/promise-chan)
          registry {id {other nil}}]
      (binding [connections/*connections* (atom (with-meta {} {::connections/closing registry}))]
        (is (nil? (connections/closing any? conn)))
        (let [all (connections/closing #(= :store (first %)))]
          (is (some? all))
          (async/close! other)
          (is (true? (async/<!! all))))))))
