(ns datahike.kabel.integration-test
  "Integration tests for KabelWriter with konserve-sync.

   These tests verify the full distributed transaction flow using the official
   Datahike API (d/connect, d/transact) with KabelWriter:

   1. Server creates database and registers for remote access
   2. Client connects with :writer {:backend :kabel :local-peer ...}
      - d/connect automatically syncs from remote before returning
   3. Client uses d/transact - routed through KabelWriter to server
   4. Server executes transaction, syncs store
   5. Client receives sync, transaction completes

   Uses CBOR serialization with Datahike handlers."
  (:require [clojure.test :refer [deftest testing is]]
            [clojure.java.io :as io]
            [datahike.api :as d]
            [datahike.kabel.connector :as connector]  ;; registers -connect* :kabel multimethod
            [datahike.optimistic :as optimistic]
            [datahike.migrate :as dm]
            [datahike.kabel.writer :as kw]
            [datahike.connector :refer [release]]
            [hasch.core :as hasch]
            [datahike.kabel.handlers :as handlers]
            [datahike.store-header :as sh]
            [datahike.kabel.cbor-handlers :as ch]
            [kabel.peer :as peer]
            [kabel.http-kit :refer [create-http-kit-handler!]]
            ;; konserve-sync for store replication
            [konserve.core :as k]
            [konserve.store :as ks]
            [datahike.versioning :refer [branch! branch-as-db]]
            [konserve-sync.core :as sync]
            [datahike.kabel.walker :as dh-walker]
            [kabel.remote :as remote]
            [superv.async :refer [<?? S]]
            [clojure.core.async :refer [alts!! timeout go <! <!!]]))

;; =============================================================================
;; Test IDs
;; =============================================================================

(def server-id #uuid "10000000-0000-0000-0000-000000000001")
(def client-id #uuid "20000000-0000-0000-0000-000000000002")

;; =============================================================================
;; Test Helpers
;; =============================================================================

(defn get-free-port []
  (let [socket (java.net.ServerSocket. 0)]
    (try
      (.getLocalPort socket)
      (finally
        (.close socket)))))

(defn- within
  "The value of `f`, or an exception after `ms`: a remote call whose reply is
   lost fails the test instead of hanging the run."
  [ms what f]
  (let [fut (future (f))
        v (deref fut ms ::timed-out)]
    (if (= ::timed-out v)
      (do (future-cancel fut)
          (throw (ex-info (str what " did not answer within " ms " ms") {:ms ms})))
      v)))

(defn create-temp-dir
  "Generate a unique temporary directory path (konserve will create it)."
  [prefix]
  (let [temp-dir (io/file (System/getProperty "java.io.tmpdir")
                          (str prefix "-" (System/currentTimeMillis) "-" (rand-int 10000)))]
    ;; Don't create the directory - let konserve handle it
    ;; This prevents "File store already exists" errors
    (.getAbsolutePath temp-dir)))

(defn delete-dir-recursive
  "Delete a directory and all its contents."
  [path]
  (let [dir (io/file path)]
    (when (.exists dir)
      (doseq [file (reverse (file-seq dir))]
        (.delete file)))))

(def datahike-serialization-middleware
  "CBOR middleware with Datahike type handlers -- frame 14.

  A def rather than a local redefinition: the middleware is one call now, so
  wrapping it in a test-local fn would only hide which format is under test."
  ch/datahike-cbor-middleware)

(defn- release-replica! [conn]
  (release conn)
  (let [result (<!! (connector/await-release! conn))]
    (when-not (true? result)
      (throw (if (instance? Throwable result) result
                 (ex-info "Replica retirement did not complete" {}))))))

;; =============================================================================
;; Schema
;; =============================================================================

(def test-schema
  [{:db/ident :person/name
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}
   {:db/ident :person/age
    :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one}])

;; =============================================================================
;; Integration Tests
;; =============================================================================

(deftest resubscribe-retains-live-replica-and-pending-overlay-after-missed-writes
  (let [port (get-free-port) url (str "ws://localhost:" port)
        store-id (random-uuid)
        server-path (create-temp-dir "resubscribe-server")
        client-path (create-temp-dir "resubscribe-client")
        config {:store {:backend :file :path server-path :id store-id}
                :schema-flexibility :write :keep-history? false}
        client (atom nil) overlay (atom nil) peers (atom [])]
    (d/create-database config)
    (let [server (d/connect config)]
      (try
        (d/transact server test-schema)
        (let [handler (create-http-kit-handler! S url server-id)
              server-peer (peer/server-peer S handler server-id
                                            (comp (sync/server-middleware) remote/middleware)
                                            datahike-serialization-middleware)]
          (swap! peers conj server-peer)
          (<?? S (peer/start server-peer))
          (remote/serve server-peer)
          (handlers/register-global-handlers! server-peer)
          (handlers/register-store-for-remote-access! store-id server server-peer)
          (let [client-peer (peer/client-peer S (random-uuid)
                                              (comp (sync/client-middleware) remote/middleware)
                                              datahike-serialization-middleware)]
            (swap! peers conj client-peer)
            (remote/serve client-peer)
            (<?? S (remote/connect S client-peer url))
            (let [conn (within 15000 "Initial replica sync"
                               #(<!! (d/connect
                                      {:store {:backend :file :path client-path :id store-id}
                                       :schema-flexibility :write :keep-history? false
                                       :writer {:backend :kabel :peer-id server-id :local-peer client-peer}}
                                      {:sync? false})))
                  _ (when (instance? Throwable conn) (throw conn))
                  _ (reset! client conn)
                  writer (:writer @conn) store (:store @conn)
                  view (optimistic/open conn {:prediction-timeout-ms nil :reconciliation-timeout-ms nil})
                  _ (reset! overlay view)
                  prediction (optimistic/predict! view [{:db/id -1 :person/name "Draft" :person/age 7}]
                                                  (constantly false))
                  changes (atom 0)]
              (add-watch conn ::resubscribe (fn [& _] (swap! changes inc)))
              (is (= 1 (count (optimistic/pending view))))
              ;; Simulate loss of the physical subscription, as Kabel does on
              ;; socket disposal. The next writes cannot reach this warm conn.
              (is (true? (<!! (kw/await-topic-release! client-peer store-id 5000))))
              (d/transact server [{:person/name "Offline evidence" :person/age 42}])
              (is (nil? (d/q '[:find ?age . :where [?e :person/name "Offline evidence"]
                               [?e :person/age ?age]] @conn)))
              (let [epoch (random-uuid) result (connector/resubscribe! conn {:epoch epoch})]
                (is (identical? result (connector/resubscribe! conn {:epoch epoch})))
                (is (= {:status :ready :epoch epoch}
                       (within 15000 "Replica resubscription" #(<!! result)))))
              (is (identical? writer (:writer @conn)))
              (is (identical? store (:store @conn)))
              (is (identical? conn (:conn view)))
              (is (pos? @changes))
              (is (= 42 (d/q '[:find ?age . :where [?e :person/name "Offline evidence"]
                               [?e :person/age ?age]] @conn)))
              (is (= #{"Draft" "Offline evidence"}
                     (set (d/q '[:find [?name ...] :where [_ :person/name ?name]] (optimistic/db view)))))
              (is (= [(:ov-id prediction)] (mapv :ov-id (optimistic/pending view))))
              ;; Even a fully current cache must confirm its fresh mutable head.
              (is (= :ready (:status (within 15000 "Unchanged replica handshake"
                                             #(<!! (connector/resubscribe! conn {:epoch (random-uuid)})))))))))
        (finally
          (when-let [view @overlay] (optimistic/close! view))
          (when-let [conn @client]
            (release-replica! conn))
          (doseq [p (reverse @peers)] (<?? S (peer/stop p)))
          (release server)
          (d/delete-database config)
          (delete-dir-recursive server-path)
          (delete-dir-recursive client-path))))))

(deftest replica-checks-the-store-header-first
  (let [port (get-free-port) url (str "ws://localhost:" port)
        store-id (random-uuid)
        server-path (create-temp-dir "header-server")
        client-path (create-temp-dir "header-client")
        config {:store {:backend :file :path server-path :id store-id}
                :schema-flexibility :write :keep-history? false}
        client-config (fn [peer & {:as overrides}]
                        ;; omits :keep-history?: the server's false is not the
                        ;; default config loading fills in
                        (merge {:store {:backend :file :path client-path :id store-id}
                                :schema-flexibility :write
                                :writer {:backend :kabel :peer-id server-id :local-peer peer}}
                               overrides))
        client (atom nil) peers (atom [])]
    (d/create-database config)
    (let [server (d/connect config)
          server-store (:store @(:wrapped-atom server))
          header (k/get server-store sh/header-key nil {:sync? true})]
      (try
        (d/transact server test-schema)
        (let [handler (create-http-kit-handler! S url server-id)
              server-peer (peer/server-peer S handler server-id
                                            (comp (sync/server-middleware) remote/middleware)
                                            datahike-serialization-middleware)]
          (swap! peers conj server-peer)
          (<?? S (peer/start server-peer))
          (remote/serve server-peer)
          (handlers/register-global-handlers! server-peer)
          (handlers/register-store-for-remote-access! store-id server server-peer)
          (let [client-peer (peer/client-peer S (random-uuid)
                                              (comp (sync/client-middleware) remote/middleware)
                                              datahike-serialization-middleware)]
            (swap! peers conj client-peer)
            (remote/serve client-peer)
            (<?? S (remote/connect S client-peer url))
            (testing "a required capability this process does not understand is refused before any head"
              (k/assoc server-store sh/header-key
                       (update header :required-capabilities conj :other-library/edges) {:sync? true})
              (let [result (within 15000 "Refused replica connect"
                                   #(<!! (d/connect (client-config client-peer) {:sync? false})))]
                (is (instance? Throwable result))
                (is (= :datahike.store/unknown-required-capability (:error (ex-data result)))))
              (k/assoc server-store sh/header-key header {:sync? true}))
            (testing "a replica config that names another create-time setting is refused"
              (let [result (within 15000 "Refused replica connect"
                                   #(<!! (d/connect (client-config client-peer :keep-history? true)
                                                    {:sync? false})))]
                (is (instance? Throwable result))
                (is (= :datahike.store/header-settings-mismatch (:error (ex-data result))))
                (is (= {:keep-history? {:header false :config true}} (:conflicts (ex-data result))))))
            (testing "an invalid branch is refused before the server is asked"
              (let [result (within 15000 "Refused replica connect"
                                   #(<!! (d/connect (client-config client-peer :branch :db)
                                                    {:sync? false})))]
                (is (= :datahike.store/invalid-branch-name (:error (ex-data result))))))
            (let [conn (within 15000 "Initial replica sync"
                               #(<!! (d/connect (client-config client-peer) {:sync? false})))
                  _ (when (instance? Throwable conn) (throw conn))
                  _ (reset! client conn)]
              (testing "the replica takes the header's create-time settings"
                (is (= (:settings header) (select-keys (:config @conn) sh/settings-keys))))
              (testing "a raised epoch stops publication and fails a resubscription"
                (k/assoc server-store sh/header-key (assoc header :epoch 1) {:sync? true})
                (Thread/sleep 500)
                (d/transact server [{:person/name "After the upgrade" :person/age 1}])
                (Thread/sleep 500)
                (is (nil? (d/q '[:find ?age . :where [?e :person/name "After the upgrade"]
                                 [?e :person/age ?age]] @conn))
                    "a head under a header the replica refused is not published")
                (let [result (within 15000 "Refused resubscription"
                                     #(<!! (connector/resubscribe! conn {:epoch (random-uuid)})))]
                  (is (instance? Throwable result))
                  (is (= :datahike.store/epoch-advanced (:error (ex-data result)))))))))
        (finally
          (when-let [conn @client]
            (release-replica! conn))
          (doseq [p (reverse @peers)] (<?? S (peer/stop p)))
          (release server)
          (d/delete-database config)
          (delete-dir-recursive server-path)
          (delete-dir-recursive client-path))))))

(deftest replica-header-fetch-is-bounded
  (let [port (get-free-port) url (str "ws://localhost:" port)
        store-id (random-uuid)
        client-path (create-temp-dir "header-bounded-client")
        client-config (fn [peer peer-id]
                        {:store {:backend :file :path client-path :id store-id}
                         :schema-flexibility :write :keep-history? false
                         :writer {:backend :kabel :peer-id peer-id :local-peer peer}})
        timed-connect (fn [cfg]
                        (let [t0 (System/currentTimeMillis)
                              result (within 15000 "Bounded replica connect"
                                             #(<!! (d/connect cfg {:sync? false :handshake-timeout-ms 300})))]
                          [result (- (System/currentTimeMillis) t0)]))
        peers (atom [])
        handler-name 'datahike.kabel/store-header
        original (get @@#'remote/functions handler-name)]
    (try
      (let [client-peer (peer/client-peer S (random-uuid)
                                          (comp (sync/client-middleware) remote/middleware)
                                          datahike-serialization-middleware)]
        (swap! peers conj client-peer)
        (remote/serve client-peer)
        (testing "a missing :peer-id is refused with the other required options"
          (let [[result] (timed-connect (client-config client-peer nil))]
            (is (= :kabel-missing-peer-id (:type (ex-data result))))))
        (testing "an unreachable server fails the connect after the bound"
          (let [[result ms] (timed-connect (client-config client-peer (random-uuid)))]
            (is (= :kabel.remote/not-connected (:type (ex-data result))))
            (is (< ms 10000))))
        (testing "a server that never answers the header request fails it after the bound"
          (let [handler (create-http-kit-handler! S url server-id)
                server-peer (peer/server-peer S handler server-id
                                              (comp (sync/server-middleware) remote/middleware)
                                              datahike-serialization-middleware)]
            (swap! peers conj server-peer)
            (<?? S (peer/start server-peer))
            (remote/serve server-peer)
            (remote/register! handler-name (fn [_] (clojure.core.async/chan)))
            (<?? S (remote/connect S client-peer url))
            (let [[result ms] (timed-connect (client-config client-peer server-id))]
              (is (= :kabel.remote/timeout (:type (ex-data result))))
              (is (< ms 10000)))
            (testing "and so is one the local peer would answer itself"
              ;; kabel runs the handler directly and applies no timeout
              (let [[result ms] (timed-connect (client-config client-peer (:id @client-peer)))]
                (is (= :datahike.kabel/header-timeout (:error (ex-data result))))
                (is (< ms 10000)))))))
      (finally
        (if original
          (remote/register! handler-name original)
          (remote/unregister! handler-name))
        (doseq [p (reverse @peers)] (<?? S (peer/stop p)))
        (delete-dir-recursive client-path)))))

(deftest test-full-flow-with-official-api
  (testing "Full flow: d/connect with KabelWriter, d/transact routed to server"
    (let [port (get-free-port)
          url (str "ws://localhost:" port)
          ;; Shared store ID for matching across client/server
          store-id #uuid "7e570000-0000-0000-0000-000000000001"  ; test-full-flow-store
          store-topic store-id  ; the connector subscribes under the store id itself
          server-path (create-temp-dir "full-flow-server")
          client-path (create-temp-dir "full-flow-client")

          ;; =====================================================================
          ;; SERVER SETUP
          ;; =====================================================================

          ;; Server database config
          server-config {:store {:backend :file :path server-path :id store-id}
                         :schema-flexibility :write
                         :keep-history? false}
          _ (d/create-database server-config)
          server-conn (d/connect server-config)
          _ (d/transact server-conn test-schema)

          ;; Server peer with konserve-sync + kabel.remote + Fressian
          handler (create-http-kit-handler! S url server-id)
          server-peer (peer/server-peer S handler server-id
                                        (comp (sync/server-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (<?? S (peer/start server-peer))
          _ (remote/serve server-peer)

          ;; Register global handlers (once per server)
          _ (handlers/register-global-handlers! server-peer)

          ;; Register for remote transactions (includes sync + tx-broadcast)
          _ (handlers/register-store-for-remote-access! store-id server-conn server-peer)

          ;; =====================================================================
          ;; CLIENT SETUP - d/connect handles sync automatically
          ;; =====================================================================

          ;; Client peer with konserve-sync + kabel.remote + Fressian
          client-peer (peer/client-peer S client-id
                                        (comp (sync/client-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (remote/serve client-peer)
          _ (<?? S (remote/connect S client-peer url))

          ;; Connect with KabelWriter via d/connect
          ;; (async with :kabel backend, returns channel - we take from it with <!!)
          client-config {:store {:backend :file :path client-path :id store-id}
                         :index :datahike.index/persistent-set
                         :schema-flexibility :write
                         :keep-history? false
                         :writer {:backend :kabel
                                  :peer-id server-id

                                  :local-peer client-peer}}
          client-conn (<!! (d/connect client-config {:sync? false}))]

      ;; Debug: inspect connection state
      (when (instance? Throwable client-conn)
        (println "DEBUG: client-conn is exception:" (ex-message client-conn))
        (println "DEBUG: exception data:" (ex-data client-conn))
        (throw client-conn))
      (println "DEBUG: client-conn type:" (type client-conn))
      (println "DEBUG: writer type:" (type (:writer @(:wrapped-atom client-conn))))

      ;; Verify connection works
      (is (some? client-conn) "Client connection should be created")
      (is (instance? datahike.kabel.writer.KabelWriter
                     (:writer @(:wrapped-atom client-conn)))
          "Writer should be KabelWriter")
      (is (= (k/get (:store @server-conn) [:header] nil {:sync? true})
             (k/get (:store @(:wrapped-atom client-conn)) [:header] nil {:sync? true}))
          "the store header is replicated with the nodes")
      (is (some? (k/get (:store @server-conn) [:header] nil {:sync? true})))

      ;; =====================================================================
      ;; TRANSACTION VIA OFFICIAL API
      ;; =====================================================================

      ;; Use d/transact - should route through KabelWriter to server
      (let [tx-result (d/transact client-conn [{:person/name "Alice" :person/age 30}])]
        (is (map? tx-result) "Transaction should return tx-report")
        (is (contains? tx-result :db-after) "tx-report should have :db-after")
        (is (contains? tx-result :db-before) "tx-report should have :db-before")
        (is (contains? tx-result :tx-data) "tx-report should have :tx-data")
        (is (pos? (get-in tx-result [:db-after :max-tx])) "max-tx should be positive")

        ;; Verify db-before and db-after are queryable (indexes properly reconstructed)
        (let [db-before (:db-before tx-result)
              db-after (:db-after tx-result)]
          ;; Alice should NOT exist in db-before
          (is (nil? (d/q '[:find ?age .
                           :where [?e :person/name "Alice"]
                           [?e :person/age ?age]]
                         db-before))
              "Alice should not exist in db-before")
          ;; Alice SHOULD exist in db-after
          (is (= 30 (d/q '[:find ?age .
                           :where [?e :person/name "Alice"]
                           [?e :person/age ?age]]
                         db-after))
              "Alice should exist in db-after with age 30")))

      ;; Send another transaction
      (let [tx-result (d/transact client-conn [{:person/name "Bob" :person/age 25}])]
        (is (map? tx-result) "Second transaction should succeed")
        (is (> (get-in tx-result [:db-after :max-tx])
               (-> server-conn d/db :max-tx dec))
            "max-tx should increase")

        ;; Verify db-before now has Alice but not Bob
        (let [db-before (:db-before tx-result)]
          (is (= 30 (d/q '[:find ?age .
                           :where [?e :person/name "Alice"]
                           [?e :person/age ?age]]
                         db-before))
              "Alice should exist in second tx's db-before")
          (is (nil? (d/q '[:find ?age .
                           :where [?e :person/name "Bob"]
                           [?e :person/age ?age]]
                         db-before))
              "Bob should not exist in second tx's db-before")))

      ;; Verify data exists on server
      (let [server-db (d/db server-conn)
            alice (d/q '[:find ?age .
                         :where [?e :person/name "Alice"]
                         [?e :person/age ?age]]
                       server-db)]
        (is (= 30 alice) "Alice should exist on server with age 30"))

      ;; Wait for sync to update client connection
      (Thread/sleep 500)

      ;; Verify client can query locally after sync!
      ;; The on-db-sync! callback updates the connection's database
      (let [client-db (d/db client-conn)
            alice-client (d/q '[:find ?age .
                                :where [?e :person/name "Alice"]
                                [?e :person/age ?age]]
                              client-db)]
        (is (= 30 alice-client) "Alice should be queryable on client after sync"))

      (testing "fast-forward through the remote writer"
        (let [head (d/commit-id @client-conn)
              unchanged (within 15000 "A fast-forward to the current head"
                                #(d/fast-forward! client-conn head))]
          (is (= head (d/commit-id (:db-after unchanged))))
          (let [result (within 15000 "A guarded no-op"
                               #(d/compare-and-fast-forward! client-conn head head))
                stale (within 15000 "A stale approval"
                              #(try (d/compare-and-fast-forward! client-conn (random-uuid) head)
                                    (catch Throwable e e)))]
            (is (= head (d/commit-id (:db-after result))))
            (is (re-find #"no longer at the expected commit" (str (ex-message stale))))
            (is (= head (d/commit-id @server-conn) (d/commit-id @client-conn)))))
        (branch! server-conn :main :feature)
        (let [feature-conn (d/connect (assoc server-config :branch :feature))]
          (try
            (d/transact feature-conn [{:person/name "Feature" :person/age 1}])
            (let [before (d/commit-id @server-conn)
                  error (within 15000 "A refused fast-forward"
                                #(try (d/fast-forward! client-conn :feature)
                                      (catch Throwable e e)))]
              (is (re-find #"served to replicas" (str (ex-message error))))
              (is (= before (d/commit-id @server-conn) (d/commit-id @client-conn))))
            (finally (release feature-conn)))))

      ;; =====================================================================
      ;; CLEANUP
      ;; =====================================================================

      (release-replica! client-conn)
      (<!! (kw/await-topic-release! client-peer store-topic 10000))
      (handlers/unregister-store-for-remote-access! store-id server-peer)
      (<?? S (peer/stop server-peer))
      (release server-conn)
      (d/delete-database server-config)
      (delete-dir-recursive server-path)
      (delete-dir-recursive client-path))))

(deftest test-multiple-transactions-ordering
  (testing "Multiple transactions maintain ordering through KabelWriter"
    (let [port (get-free-port)
          url (str "ws://localhost:" port)
          store-id #uuid "7e570000-0000-0000-0000-000000000002"  ; test-ordering-store
          store-topic store-id  ; the connector subscribes under the store id itself
          server-path (create-temp-dir "ordering-server")
          client-path (create-temp-dir "ordering-client")

          ;; Server setup
          server-config {:store {:backend :file :path server-path :id store-id}
                         :schema-flexibility :write
                         :keep-history? false}
          _ (d/create-database server-config)
          server-conn (d/connect server-config)
          _ (d/transact server-conn test-schema)

          handler (create-http-kit-handler! S url server-id)
          server-peer (peer/server-peer S handler server-id
                                        (comp (sync/server-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (<?? S (peer/start server-peer))
          _ (remote/serve server-peer)
          _ (handlers/register-global-handlers! server-peer)
          _ (handlers/register-store-for-remote-access! store-id server-conn server-peer)

          ;; Client setup - d/connect handles sync automatically
          client-peer (peer/client-peer S client-id
                                        (comp (sync/client-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (remote/serve client-peer)
          _ (<?? S (remote/connect S client-peer url))

          client-config {:store {:backend :file :path client-path :id store-id}
                         :index :datahike.index/persistent-set
                         :schema-flexibility :write
                         :keep-history? false
                         :writer {:backend :kabel
                                  :peer-id server-id
                                  :store-id store-id
                                  :local-peer client-peer}}
          client-conn (<!! (d/connect client-config {:sync? false}))]

      ;; Send multiple transactions
      (let [tx-results (doall
                        (for [i (range 5)]
                          (d/transact client-conn [{:person/name (str "Person-" i)
                                                    :person/age (+ 20 i)}])))]

        ;; Verify all succeeded
        (is (= 5 (count tx-results)) "All 5 transactions should complete")
        (is (every? map? tx-results) "All results should be tx-reports")

        ;; Verify max-tx increases monotonically
        (let [max-txs (map #(get-in % [:db-after :max-tx]) tx-results)]
          (is (= max-txs (sort max-txs)) "max-tx should increase monotonically"))

        ;; Verify all data on server
        (let [server-db (d/db server-conn)
              people (d/q '[:find ?name ?age
                            :where [?e :person/name ?name]
                            [?e :person/age ?age]]
                          server-db)]
          (is (= 5 (count people)) "All 5 people should exist on server")))

      ;; Cleanup
      (release-replica! client-conn)
      (<!! (kw/await-topic-release! client-peer store-topic 10000))
      (handlers/unregister-store-for-remote-access! store-id server-peer)
      (<?? S (peer/stop server-peer))
      (release server-conn)
      (d/delete-database server-config)
      (delete-dir-recursive server-path)
      (delete-dir-recursive client-path))))

(deftest test-listen-callback-with-kabel-writer
  (testing "d/listen! callbacks fire after sync completes"
    (let [port (get-free-port)
          url (str "ws://localhost:" port)
          store-id #uuid "7e570000-0000-0000-0000-000000000003"  ; test-listen-store
          store-topic store-id  ; the connector subscribes under the store id itself
          server-path (create-temp-dir "listen-server")
          client-path (create-temp-dir "listen-client")

          ;; Server setup
          server-config {:store {:backend :file :path server-path :id store-id}
                         :schema-flexibility :write
                         :keep-history? false}
          _ (d/create-database server-config)
          server-conn (d/connect server-config)
          _ (d/transact server-conn test-schema)

          handler (create-http-kit-handler! S url server-id)
          server-peer (peer/server-peer S handler server-id
                                        (comp (sync/server-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (<?? S (peer/start server-peer))
          _ (remote/serve server-peer)
          _ (handlers/register-global-handlers! server-peer)
          _ (handlers/register-store-for-remote-access! store-id server-conn server-peer)

          ;; Client setup - d/connect handles sync automatically
          client-peer (peer/client-peer S client-id
                                        (comp (sync/client-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (remote/serve client-peer)
          _ (<?? S (remote/connect S client-peer url))

          client-config {:store {:backend :file :path client-path :id store-id}
                         :index :datahike.index/persistent-set
                         :schema-flexibility :write
                         :keep-history? false
                         :writer {:backend :kabel
                                  :peer-id server-id
                                  :store-id store-id
                                  :local-peer client-peer}}
          client-conn (<!! (d/connect client-config {:sync? false}))

          ;; Track listen callbacks
          listen-reports (atom [])
          listener-key (d/listen client-conn (fn [tx-report]
                                               (swap! listen-reports conj tx-report)))]

      ;; Send transactions
      (d/transact client-conn [{:person/name "Carol" :person/age 35}])
      (d/transact client-conn [{:person/name "Dave" :person/age 40}])

      ;; Give listeners time to fire
      (Thread/sleep 200)

      ;; Verify listeners received reports
      (is (= 2 (count @listen-reports)) "Listener should receive 2 tx-reports")

      (when (= 2 (count @listen-reports))
        (let [first-report (first @listen-reports)
              second-report (second @listen-reports)]
          (is (< (get-in first-report [:db-after :max-tx])
                 (get-in second-report [:db-after :max-tx]))
              "Second tx should have higher max-tx")))

      ;; Cleanup
      (d/unlisten client-conn listener-key)
      (release-replica! client-conn)
      (<!! (kw/await-topic-release! client-peer store-topic 10000))
      (handlers/unregister-store-for-remote-access! store-id server-peer)
      (<?? S (peer/stop server-peer))
      (release server-conn)
      (d/delete-database server-config)
      (delete-dir-recursive server-path)
      (delete-dir-recursive client-path))))

(deftest test-tiered-store-caching
  (testing "Tiered store caches data locally and minimizes sync on reconnect"
    (let [port (get-free-port)
          url (str "ws://localhost:" port)
          store-id #uuid "7e570000-0000-0000-0000-000000000004"  ; test-tiered-store
          store-topic store-id  ; the connector subscribes under the store id itself
          server-path (create-temp-dir "tiered-server")
          client-backend-path (create-temp-dir "tiered-client-backend")

          ;; =====================================================================
          ;; SERVER SETUP
          ;; =====================================================================
          server-config {:store {:backend :file :path server-path :id store-id}
                         :schema-flexibility :write
                         :keep-history? false}
          _ (d/create-database server-config)
          server-conn (d/connect server-config)
          _ (d/transact server-conn test-schema)
          ;; Add initial data
          _ (d/transact server-conn [{:person/name "Alice" :person/age 30}
                                     {:person/name "Bob" :person/age 25}])

          handler (create-http-kit-handler! S url server-id)
          server-peer (peer/server-peer S handler server-id
                                        (comp (sync/server-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (<?? S (peer/start server-peer))
          _ (remote/serve server-peer)
          _ (handlers/register-global-handlers! server-peer)
          _ (handlers/register-store-for-remote-access! store-id server-conn server-peer)

          ;; =====================================================================
          ;; FIRST CLIENT CONNECTION - Full sync to empty cache
          ;; =====================================================================
          client-peer-1 (peer/client-peer S client-id
                                          (comp (sync/client-middleware)
                                                remote/middleware)
                                          datahike-serialization-middleware)
          _ (remote/serve client-peer-1)
          _ (<?? S (remote/connect S client-peer-1 url))

          ;; Client uses tiered store: memory frontend + file backend
          ;; All components use the same :id for sync to work properly
          client-config-1 {:store {:backend :tiered
                                   :frontend-config {:backend :memory :id store-id}
                                   :backend-config {:backend :file :path client-backend-path :id store-id}
                                   :id store-id}
                           :index :datahike.index/persistent-set
                           :schema-flexibility :write
                           :keep-history? false
                           :writer {:backend :kabel
                                    :peer-id server-id
                                    :store-id store-id
                                    :local-peer client-peer-1}}
          client-conn-1 (<!! (d/connect client-config-1 {:sync? false}))]

      ;; Check if connection succeeded or returned error
      (when (instance? Throwable client-conn-1)
        (println "DEBUG: Connection failed with error:" (ex-message client-conn-1))
        (println "DEBUG: Error data:" (ex-data client-conn-1))
        (throw client-conn-1))

      (is (some? client-conn-1) "First client connection should succeed")
      (is (not (instance? Throwable client-conn-1)) "Connection should not be an error")

      ;; Verify initial data synced
      (let [client-db (d/db client-conn-1)
            alice (d/q '[:find ?age .
                         :where [?e :person/name "Alice"]
                         [?e :person/age ?age]]
                       client-db)]
        (is (= 30 alice) "Alice should be synced with age 30"))

      ;; Add more data through client
      (d/transact client-conn-1 [{:person/name "Carol" :person/age 35}])

      ;; Wait for sync to propagate
      (Thread/sleep 500)

      ;; Verify Carol exists
      (let [client-db (d/db client-conn-1)
            carol (d/q '[:find ?age .
                         :where [?e :person/name "Carol"]
                         [?e :person/age ?age]]
                       client-db)]
        (is (= 35 carol) "Carol should exist after transaction"))

      ;; =====================================================================
      ;; DISCONNECT FIRST CLIENT - keep server running for reconnect test
      ;; =====================================================================
      (release-replica! client-conn-1)
      (<?? S (peer/stop client-peer-1))

      ;; NOTE: Skip server transact here - there's a race condition between
      ;; unsubscribe and write-hook publish that blocks the server transact.
      ;; This test validates the cache from first connection is used.

      ;; =====================================================================
      ;; SECOND CLIENT CONNECTION - Should use cached data from first connection
      ;; =====================================================================
      (let [client-peer-2 (peer/client-peer S #uuid "20000000-0000-0000-0000-000000000003"
                                            (comp (sync/client-middleware)
                                                  remote/middleware)
                                            datahike-serialization-middleware)
            _ (remote/serve client-peer-2)
            _ (<?? S (remote/connect S client-peer-2 url))

            ;; Same backend path - should have cached data from first connection
            client-config-2 {:store {:backend :tiered
                                     :frontend-config {:backend :memory :id store-id}
                                     :backend-config {:backend :file :path client-backend-path :id store-id}
                                     :id store-id}
                             :index :datahike.index/persistent-set
                             :schema-flexibility :write
                             :keep-history? false
                             :writer {:backend :kabel
                                      :peer-id server-id
                                      :store-id store-id
                                      :local-peer client-peer-2}}
            ;; what the client says it has, so that the server does not send it
            inventories (atom [])
            walk-fn @#'connector/branch-walk-fn
            client-conn-2 (with-redefs [connector/branch-walk-fn
                                        (fn [branch]
                                          (fn [store opts]
                                            (go (let [found (<! ((walk-fn branch) store opts))]
                                                  (swap! inventories conj (set found))
                                                  found))))]
                            (<!! (d/connect client-config-2 {:sync? false})))]

        (is (some? client-conn-2) "Second client connection should succeed")
        (is (seq @inventories))
        (is (every? #(and (contains? % [:branch :main]) (some uuid? %)) @inventories)
            "the nodes of the first connection are still there")

        ;; Verify ALL data is available (cached from first connection)
        (let [client-db (d/db client-conn-2)
              all-people (d/q '[:find ?name ?age
                                :where [?e :person/name ?name]
                                [?e :person/age ?age]]
                              client-db)]
          (is (= 3 (count all-people)) "All 3 people should be available from cache")
          (is (some #(= ["Alice" 30] %) all-people) "Alice should exist")
          (is (some #(= ["Bob" 25] %) all-people) "Bob should exist")
          (is (some #(= ["Carol" 35] %) all-people) "Carol should exist from cache"))

        ;; Cleanup second connection
        (release-replica! client-conn-2)
        (<?? S (peer/stop client-peer-2)))

;; =====================================================================
      ;; FINAL CLEANUP
      ;; =====================================================================
      (handlers/unregister-store-for-remote-access! store-id server-peer)
      (<?? S (peer/stop server-peer))
      (release server-conn)
      (d/delete-database server-config)
      (delete-dir-recursive server-path)
      (delete-dir-recursive client-backend-path))))

(deftest test-remote-create-and-delete-database
  (testing "Client can create and delete database on server via KabelWriter"
    (let [port (get-free-port)
          url (str "ws://localhost:" port)
          store-id #uuid "7e570000-0000-0000-0000-000000000005"  ; test-remote-create-store
          server-path (create-temp-dir "remote-create-server")

          ;; Server peer setup (no database yet!)
          handler (create-http-kit-handler! S url server-id)
          server-peer (peer/server-peer S handler server-id
                                        (comp (sync/server-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (<?? S (peer/start server-peer))
          _ (remote/serve server-peer)

          ;; Register global handlers - no need for scope-specific handlers!
          ;; Global handlers can create databases for any store-id
          _ (handlers/register-global-handlers! server-peer)

          ;; Client peer setup
          client-peer (peer/client-peer S client-id
                                        (comp (sync/client-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (remote/serve client-peer)
          _ (<?? S (remote/connect S client-peer url))]

      ;; Client creates database on server
      (let [create-config {:store {:backend :file :path server-path :id store-id}
                           :schema-flexibility :write
                           :keep-history? false
                           :writer {:backend :kabel
                                    :peer-id server-id
                                    :store-id store-id}}
            create-result (within 60000 "remote create-database" #(d/create-database create-config))]
        (is (map? create-result) "create-database should return result map")
        (is (:success create-result) "create-database should succeed"))

      ;; Verify database exists on server by connecting locally
      (let [server-config {:store {:backend :file :path server-path :id store-id}
                           :schema-flexibility :write
                           :keep-history? false}
            server-conn (d/connect server-config)]
        (is (some? server-conn) "Should be able to connect to created database")

        ;; Transact some data to verify it works
        (let [tx-result (d/transact server-conn [{:db/ident :test/attr
                                                  :db/valueType :db.type/string
                                                  :db/cardinality :db.cardinality/one}])]
          (is (map? tx-result) "Transaction should succeed"))

        (release server-conn))

      ;; Client deletes database on server
      (let [delete-config {:store {:backend :file :path server-path :id store-id}
                           :writer {:backend :kabel
                                    :peer-id server-id
                                    :store-id store-id}}
            delete-result (within 60000 "remote delete-database" #(d/delete-database delete-config))]
        (is (map? delete-result) "delete-database should return result map")
        (is (:success delete-result) "delete-database should succeed"))

      ;; Cleanup
      (<?? S (peer/stop server-peer))
      (delete-dir-recursive server-path))))

(deftest remote-create-and-replica-take-the-canonical-defaults
  (let [port (get-free-port) url (str "ws://localhost:" port)
        store-id (random-uuid)
        server-path (create-temp-dir "canonical-defaults-server")
        client-path (create-temp-dir "canonical-defaults-client")
        peers (atom []) client (atom nil)]
    (try
      (let [handler (create-http-kit-handler! S url server-id)
            server-peer (peer/server-peer S handler server-id
                                          (comp (sync/server-middleware) remote/middleware)
                                          datahike-serialization-middleware)
            _ (swap! peers conj server-peer)
            _ (<?? S (peer/start server-peer))
            _ (remote/serve server-peer)
            _ (handlers/register-global-handlers! server-peer)
            client-peer (peer/client-peer S (random-uuid)
                                          (comp (sync/client-middleware) remote/middleware)
                                          datahike-serialization-middleware)
            _ (swap! peers conj client-peer)
            _ (remote/serve client-peer)
            _ (<?? S (remote/connect S client-peer url))
            writer {:backend :kabel :peer-id server-id :local-peer client-peer}]
        (testing "a remote create on another branch is refused, and creates nothing"
          (let [result (within 60000 "refused remote create-database"
                               #(try (d/create-database {:store {:backend :file :path server-path :id store-id}
                                                         :branch :experiment
                                                         :writer writer})
                                     (catch Throwable e e)))]
            (is (instance? Throwable result))
            (is (= :invalid-create-branch (:type (ex-data result))))
            (is (nil? (handlers/get-connection-for-store store-id :main)) "nothing was registered")))
        (testing "a remote create omitting :keep-history? gets the local create's default"
          ;; one non-default setting, the rest omitted
          (is (:success (within 60000 "remote create-database"
                                #(d/create-database {:store {:backend :file :path server-path :id store-id}
                                                     :commit-graph? false
                                                     :writer writer}))))
          (let [s (ks/connect-store {:backend :file :path server-path :id store-id} {:sync? true})
                header (try (k/get s sh/header-key nil {:sync? true})
                            (finally (ks/release-store {:backend :file :path server-path :id store-id}
                                                       s {:sync? true})))]
            (is (= (assoc (sh/settings {}) :commit-graph? false) (:settings header)))))
        (testing "a replica whose config omits every setting takes the header's"
          (let [conn (within 15000 "Replica connect"
                             #(<!! (d/connect {:store {:backend :file :path client-path :id store-id}
                                               :writer writer}
                                              {:sync? false})))
                _ (when (instance? Throwable conn) (throw conn))
                _ (reset! client conn)]
            (is (true? (get-in @conn [:config :keep-history?])))
            (is (false? (get-in @conn [:config :commit-graph?])))))
        (testing "a replica naming another value is refused"
          (let [result (within 15000 "Refused replica connect"
                               #(<!! (d/connect {:store {:backend :file :path client-path :id store-id}
                                                 :commit-graph? true
                                                 :writer writer}
                                                {:sync? false})))]
            (is (= :datahike.store/header-settings-mismatch (:error (ex-data result))))))
        (testing "the replica's own config, handed back in"
          (let [conn-cfg (:config @@client)
                edited (within 15000 "Refused replica connect"
                               #(<!! (d/connect (assoc conn-cfg :keep-history? false) {:sync? false})))]
            (is (= {:keep-history? {:header true :config false}} (:conflicts (ex-data edited)))
                "edited, it is refused")
            (release-replica! @client)
            (reset! client nil)
            (let [conn (within 15000 "Replica reconnect"
                               #(<!! (d/connect conn-cfg {:sync? false})))
                  _ (when (instance? Throwable conn) (throw conn))
                  _ (reset! client conn)]
              (is (true? (get-in @conn [:config :keep-history?])) "unchanged, it is accepted"))))
        (when-let [conn @client] (release-replica! conn) (reset! client nil))
        (is (:success (within 60000 "remote delete-database"
                              #(d/delete-database {:store {:backend :file :path server-path :id store-id}
                                                   :writer writer})))))
      (finally
        (when-let [conn @client] (release-replica! conn))
        (doseq [p (reverse @peers)] (<?? S (peer/stop p)))
        (delete-dir-recursive server-path)
        (delete-dir-recursive client-path)))))

;; =============================================================================
;; Fork reflection over the wire (the coordinated-fork keystone)
;; =============================================================================

(defn- await-key
  "Poll a konserve store for key `k` to appear (synced), up to timeout-ms."
  [store key timeout-ms]
  (let [deadline (+ (System/currentTimeMillis) timeout-ms)]
    (loop []
      (cond
        (some? (<!! (k/get store key))) true
        (> (System/currentTimeMillis) deadline) false
        :else (do (Thread/sleep 100) (recur))))))

(deftest test-fork-branch-reflects-to-subscriber
  (testing "a server-side FORK branch syncs to a subscribed client and materializes
            (handshake/walker path AND incremental/key-sort-fn path)"
    (let [port (get-free-port)
          url (str "ws://localhost:" port)
          store-id #uuid "7e570000-0000-0000-0000-000000000003"
          store-topic store-id  ; the connector subscribes under the store id itself
          server-path (create-temp-dir "fork-server")
          client-path (create-temp-dir "fork-client")
          base {:schema-flexibility :write :keep-history? true :branch-history? true}
          server-config (assoc base :store {:backend :file :path server-path :id store-id})
          _ (d/create-database server-config)
          server-conn (d/connect server-config)
          _ (d/transact server-conn test-schema)
          _ (d/transact server-conn [{:person/name "Trunk" :person/age 1}])

          ;; FORK BEFORE the client connects → exercises the handshake walker
          _ (branch! server-conn :main :pre-fork)
          pre-conn (d/connect (assoc server-config :branch :pre-fork))
          _ (d/transact pre-conn [{:person/name "PreFork" :person/age 10}])

          handler (create-http-kit-handler! S url server-id)
          server-peer (peer/server-peer S handler server-id
                                        (comp (sync/server-middleware) remote/middleware)
                                        datahike-serialization-middleware)
          _ (<?? S (peer/start server-peer))
          _ (remote/serve server-peer)
          _ (handlers/register-global-handlers! server-peer)
          _ (handlers/register-store-for-remote-access! store-id server-conn server-peer)

          client-peer (peer/client-peer S client-id
                                        (comp (sync/client-middleware) remote/middleware)
                                        datahike-serialization-middleware)
          _ (remote/serve client-peer)
          _ (<?? S (remote/connect S client-peer url))
          client-config (assoc base
                               :store {:backend :file :path client-path :id store-id}
                               :index :datahike.index/persistent-set
                               :writer {:backend :kabel :peer-id server-id :local-peer client-peer})
          client-conn (<!! (d/connect client-config {:sync? false}))
          client-store (:store @(:wrapped-atom client-conn))]

      (is (some? client-conn) "client connected")

      (testing "HANDSHAKE: a fork created before connect materializes on the client"
        (is (await-key client-store [:branch :pre-fork] 5000) ":pre-fork head synced to client")
        ;; materialize the way a client app would: connect (locally) to the branch,
        ;; which reconstructs the deferred indexes from the synced blocks.
        (let [pre (<!! (d/connect (-> client-config (dissoc :writer) (assoc :branch :pre-fork))
                                  {:sync? false}))]
          (is (= 10 (d/q '[:find ?a . :where [?e :person/name "PreFork"] [?e :person/age ?a]]
                         @pre))
              "client reconstructs the pre-fork branch from synced blocks")
          (release pre)))

      (testing "INCREMENTAL: a fork created AFTER connect propagates (key-sort root-last gate)"
        (branch! server-conn :main :post-fork)
        (let [post-conn (d/connect (assoc server-config :branch :post-fork))]
          (d/transact post-conn [{:person/name "PostFork" :person/age 20}]))
        (is (await-key client-store [:branch :post-fork] 8000) ":post-fork head synced incrementally")
        ;; the gate property: when the head key is present, its blocks already are →
        ;; connecting to (materializing) the branch must succeed.
        (let [post (<!! (d/connect (-> client-config (dissoc :writer) (assoc :branch :post-fork))
                                   {:sync? false}))]
          (is (= 20 (d/q '[:find ?a . :where [?e :person/name "PostFork"] [?e :person/age ?a]]
                         @post))
              "client materializes the incrementally-synced fork")
          (release post)))

      (testing "REMOTE WRITE: a fork client dispatches to the fork writer, not trunk"
        ;; A konserve-sync subscription is store-topic scoped, so hand it from
        ;; the trunk connection to the fork connection before reconnecting.
        (release-replica! client-conn)
        ;; Await the drain: a subscribe on the same topic before the old one has
        ;; been released is refused as a duplicate.
        (<!! (kw/await-topic-release! client-peer store-topic 10000))
        (handlers/register-store-for-remote-access! store-id pre-conn server-peer)
        (let [fork-client (<!! (d/connect (assoc client-config :branch :pre-fork)
                                          {:sync? false}))]
          (is (not (instance? Throwable fork-client)) "fork client connected")
          (is (= :pre-fork (:branch (:writer @(:wrapped-atom fork-client)))))
          (let [report (d/transact fork-client
                                   [{:person/name "RemoteFork" :person/age 11}])]
            (is (= 11 (d/q '[:find ?a .
                             :where [?e :person/name "RemoteFork"]
                             [?e :person/age ?a]]
                           (:db-after report))))
            (is (= 11 (d/q '[:find ?a .
                             :where [?e :person/name "RemoteFork"]
                             [?e :person/age ?a]]
                           @pre-conn)))
            (is (nil? (d/q '[:find ?a .
                             :where [?e :person/name "RemoteFork"]
                             [?e :person/age ?a]]
                           @server-conn))
                "trunk remains unchanged"))
          (release-replica! fork-client)
          (<!! (kw/await-topic-release! client-peer store-topic 10000))))

      ;; cleanup
      (handlers/unregister-store-for-remote-access! store-id server-peer)
      (<?? S (peer/stop server-peer))
      (release (d/connect (assoc server-config :branch :post-fork)))
      (release pre-conn)
      (release server-conn)
      (d/delete-database server-config)
      (delete-dir-recursive server-path)
      (delete-dir-recursive client-path))))

(deftest test-import-db-through-kabel-writer
  (testing "`import-db` against a KabelWriter. An import is MANY writer calls,
            and the source-id -> target-id mapping has to survive between them:
            it goes out on the tx-report as `:migration` and back in on the next
            call, because the writer owns the db and the caller cannot reach
            into its loop. Over kabel that map makes a round trip through CBOR
            and `reconstruct-tx-report` each time.

            `:batch-size 3` so there are several calls — with one batch the
            mapping would never have to survive anything, and the test would
            pass whether or not it does."
    (let [port (get-free-port)
          url (str "ws://localhost:" port)
          store-id #uuid "7e570000-0000-0000-0000-00000000000a"
          store-topic store-id  ; the connector subscribes under the store id itself
          server-path (create-temp-dir "import-kabel-server")
          client-path (create-temp-dir "import-kabel-client")
          dump-dir (create-temp-dir "import-kabel-dump")

          ;; A source database exported to a dump, with REFS so the id mapping
          ;; is load-bearing: a ref in a late batch names an entity created in
          ;; an early one, which is the case the mapping exists for.
          src-path (create-temp-dir "import-kabel-src")
          src-config {:store {:backend :file :path src-path
                              :id #uuid "7e570000-0000-0000-0000-00000000000b"}
                      :schema-flexibility :write :keep-history? false}
          _ (d/create-database src-config)
          src-conn (d/connect src-config)
          _ (d/transact src-conn [{:db/ident :person/name :db/valueType :db.type/string
                                   :db/cardinality :db.cardinality/one
                                   :db/unique :db.unique/identity}
                                  {:db/ident :person/friend :db/valueType :db.type/ref
                                   :db/cardinality :db.cardinality/one}])
          _ (d/transact src-conn [{:person/name "a"} {:person/name "b"}
                                  {:person/name "c"} {:person/name "d"}])
          _ (d/transact src-conn [{:person/name "a"
                                   :person/friend [:person/name "d"]}])
          _ (dm/export-db @src-conn dump-dir)
          src-datoms (count (d/datoms @src-conn :eavt))
          _ (release src-conn)

          server-config {:store {:backend :file :path server-path :id store-id}
                         :schema-flexibility :write :keep-history? false}
          _ (d/create-database server-config)
          server-conn (d/connect server-config)

          handler (create-http-kit-handler! S url server-id)
          server-peer (peer/server-peer S handler server-id
                                        (comp (sync/server-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (<?? S (peer/start server-peer))
          _ (remote/serve server-peer)
          _ (handlers/register-global-handlers! server-peer)
          _ (handlers/register-store-for-remote-access! store-id server-conn server-peer)

          client-peer (peer/client-peer S client-id
                                        (comp (sync/client-middleware)
                                              remote/middleware)
                                        datahike-serialization-middleware)
          _ (remote/serve client-peer)
          _ (<?? S (remote/connect S client-peer url))
          client-config {:store {:backend :file :path client-path :id store-id}
                         :index :datahike.index/persistent-set
                         :schema-flexibility :write :keep-history? false
                         :writer {:backend :kabel
                                  :peer-id server-id
                                  :local-peer client-peer}}
          client-conn (<!! (d/connect client-config {:sync? false}))]

      (when (instance? Throwable client-conn) (throw client-conn))
      (is (instance? datahike.kabel.writer.KabelWriter
                     (:writer @(:wrapped-atom client-conn))))

      (let [rep (dm/import-db client-conn dump-dir {:batch-size 3})]
        (is (map? rep) "import-db must return its report map")
        (is (pos? (:tx-count rep)))

        (testing "every source datom arrived"
          (Thread/sleep 500)
          (is (= src-datoms (count (d/datoms (d/db server-conn) :eavt)))
              "the server must hold as many datoms as the source did"))

        (testing "and the REF resolved to the right entity — a ref carries a
                  source eid, so this is wrong unless the mapping survived the
                  round trip between batches"
          (is (= "d" (d/q '[:find ?n .
                            :where [?a :person/name "a"]
                            [?a :person/friend ?f]
                            [?f :person/name ?n]]
                          (d/db server-conn)))
              "a's friend must be d")))

      (release-replica! client-conn)
      (<!! (kw/await-topic-release! client-peer store-topic 10000))
      (handlers/unregister-store-for-remote-access! store-id server-peer)
      (<?? S (peer/stop server-peer))
      (release server-conn)
      (d/delete-database server-config)
      (d/delete-database src-config)
      (delete-dir-recursive server-path)
      (delete-dir-recursive client-path)
      (delete-dir-recursive src-path)
      (delete-dir-recursive dump-dir))))
