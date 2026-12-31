(ns datahike.test.http.credentials-test
  (:require [boring.core :as boring]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [cognitect.transit :as transit]
            [datahike.api :as d]
            [datahike.cbor :as cbor]
            [datahike.config :as config]
            [datahike.credentials :as credentials]
            [datahike.datom :as datom]
            [datahike.http.client :as client]
            [datahike.http.kabel :as http-kabel]
            [datahike.http.routes :as routes]
            [datahike.http.catalog :as catalog]
            [datahike.http.server :as server]
            [datahike.http.system :as system]
            [datahike.http.writer]
            [datahike.json :as json]
            [datahike.kabel.cbor-handlers :as kabel-cbor]
            [kabel.auth.websocket :as auth]
            [datahike.kabel.handlers :as handlers]
            [datahike.kabel.writer]
            [datahike.migrate.fs :as fs]
            [datahike.remote :as remote]
            [datahike.transit :as dt]
            [datahike.writer :as writer]
            [jsonista.core :as j]
            [kabel.auth.jwt :as jwt]
            [kabel.client :as kabel-client]
            [kabel.peer :as peer]
            [kabel.remote :as kabel-remote]
            [konserve.secret :as secret]
            [superv.async :refer [S <??]])
  (:import [java.io ByteArrayInputStream ByteArrayOutputStream]
           [java.net ServerSocket]
           [java.security KeyStore]
           [java.util Base64]
           [javax.net.ssl SSLContext TrustManagerFactory]
           [org.eclipse.jetty.server Server ServerConnector]
           [org.glassfish.tyrus.client ClientManager ClientProperties SslEngineConfigurator]))

(def ^:private password "credential-fixture-password")

(defn- database-config []
  {:store {:backend :memory :id (random-uuid) :password password}})

(defn- error-of [f]
  (try (f) nil (catch Exception e e)))

(defn- contains-password? [x]
  (str/includes? (pr-str x) password))

(deftest config-wrapping-and-data-codecs
  (let [cfg (config/load-config (database-config))
        s (get-in cfg [:store :password])
        r (secret/ref {:env "DATAHIKE_TEST_PASSWORD"})
        formatters [(fn [x] (boring/encode x {:registry (cbor/registry)}))
                    #(j/write-value-as-string % json/mapper)
                    (fn [x] (transit/write (transit/writer (ByteArrayOutputStream.) :json {:handlers dt/write-handlers}) x))
                    (fn [x] (transit/write (transit/writer (ByteArrayOutputStream.) :json {:handlers remote/transit-write-handlers}) x))]]
    (is (secret/secret? s))
    (is (= password (secret/reveal s)))
    (is (not (contains-password? cfg)))
    (is (every? #(some? (error-of (fn [] (% cfg)))) formatters))
    (is (some? (error-of #(j/write-value-as-string {s :value} json/mapper))))
    (testing "a reference read back from the wire keeps its descriptor but is untrusted"
      (let [decoded (j/read-value (j/write-value-as-string r json/mapper) json/mapper)]
        (is (= (secret/data-ref (secret/descriptor r)) decoded))
        (is (not (secret/trusted-ref? decoded)))))
    (let [error (routes/error-response (ex-info "test error" {:arbitrary [s] :ref r
                                                              :datom (datom/datom 1 :credential s 2 true)}))]
      (is (not (contains-password? error)))
      (is (every? #(nil? (error-of (fn [] (% (:body error))))) formatters)))
    (let [deprecated (config/from-deprecated {:backend :pg :username "db" :password password})
          uri-config (config/uri->config (str "datahike:pg://db:" password "@localhost/db"))]
      (is (= s (get-in deprecated [:store :password]) (:password uri-config)))
      (is (secret/secret? (:uri uri-config)))
      (is (not (contains-password? [deprecated uri-config]))))
    (let [raw (database-config)]
      (try
        (d/create-database raw)
        (let [conn (d/connect raw)]
          (is (= password (secret/reveal (get-in @conn [:config :store :password]))))
          (is (not (contains-password? (:config @conn))))
          (d/release conn))
        (finally (d/delete-database raw))))))

(deftest destinations-compare-located-secrets-by-value
  (let [id #uuid "00000000-0000-0000-0000-000000000001"
        store (fn [url] {:backend :jdbc :id id :dbname "app" :jdbcUrl url})
        a "jdbc:postgresql://db-a.internal/app?password=first;tail"
        b "jdbc:postgresql://db-b.internal/app?password=first;tail"]
    (testing "replies and catalogs keep no part of a location-bearing secret"
      (let [reduced (credentials/without-access {:store (store a)})]
        (is (= {:backend :jdbc :id id :dbname "app"} (:store reduced)))
        (is (not (str/includes? (pr-str reduced) "tail")))))
    (testing "destinations differ by the location a credential holds, and print redacted"
      (is (= (credentials/destination (store a)) (credentials/destination (store a))))
      (is (not= (credentials/destination (store a)) (credentials/destination (store b))))
      (is (not (str/includes? (pr-str (credentials/destination (store a))) "db-a"))))
    (testing "a catalog destination lacks the located secret"
      (is (= (credentials/destination (:store (credentials/without-access {:store (store a)})))
             (credentials/without-located-secrets (credentials/destination (store a))))))
    (testing "a raw legacy encryption key counts as access"
      (is (credentials/protected-config? {:store {:backend :memory :id (random-uuid)
                                                  :config {:encryptor {:type :aes :key (byte-array 16)}}}})))))

(deftest resolved-locations-compare-by-value
  (let [id (random-uuid)
        url (atom "jdbc:postgresql://db-a/app")
        calls (atom 0)
        resolver (fn [_]
                   {:backend :jdbc
                    :jdbcUrl (secret/ref (fn [] (swap! calls inc) @url))
                    :password (secret/ref (fn [] (throw (Exception. "keep deferred"))))})
        cfg #(credentials/resolve-store resolver {:id id})
        first-store (cfg)
        conn (atom {:config {:store first-store}})
        state (#'routes/new-state (atom {[id :main] {:conn conn}}))
        server {:resolve-store resolver
                :datahike.http.system/stored-store (constantly {:backend :file :id id :path "/old"})}
        check #(do (#'routes/check-destination! server state {:store (cfg)} :reuse? true) :ok)]
    (is (secret/ref? (:password first-store)))
    ;; "//db-a/", not "db-a": the store's :id is a random UUID, whose printed
    ;; form can contain "db-a" across a hyphen (about one run in 700).
    (is (not (str/includes? (pr-str first-store) "//db-a/")))
    (is (= :ok (check)))
    (is (= 2 @calls))
    (reset! url "jdbc:postgresql://db-b/app")
    (is (= ::credentials/store-mismatch (:type (ex-data (error-of check)))))
    (is (= 3 @calls))
    (is (= :datahike.http/store-refused
           (:type (ex-data (error-of #(credentials/resolve-store
                                       (constantly {:backend :jdbc :jdbcUrl (secret/data-ref {:env "UNTRUSTED"})})
                                       {:id id}))))))))

(deftest destination-checks
  (let [id (random-uuid)
        state (#'routes/new-state (atom {}))
        catalog {:backend :file :id id :path "/data/a"}
        config {:datahike.http.system/stored-store (fn [sid] (when (= sid id) catalog))}
        check (fn [cfg & opts]
                (try (apply #'routes/check-destination! config state cfg opts)
                     :ok
                     (catch Exception e (:type (ex-data e)))))
        mismatch ::credentials/store-mismatch]
    (testing "a request about another store cannot touch this one"
      (is (= :ok (check {:store catalog})))
      (is (= :ok (check (credentials/wrap-config {:store (assoc catalog :password password)}))))
      (is (= mismatch (check {:store {:backend :memory :id id}})))
      (is (= mismatch (check {:store {:backend :file :id id :path "/data/b"}}))))
    (testing "a request naming only backend and id would open the backend's default location"
      (is (= mismatch (check {:store {:backend :file :id id}})))
      (is (= mismatch (check {:store {:backend :file :id id}} :reuse? true))))
    (testing "backend defaults are filled in before comparing"
      (let [mem-id (random-uuid)
            config {:datahike.http.system/stored-store
                    (fn [sid] (when (= sid mem-id) {:backend :memory :id mem-id}))}]
        (is (nil? (#'routes/check-destination! config state {:store {:id mem-id}})))))
    (testing "an open connection on another branch locates the store too"
      (let [fid (random-uuid)
            open {:backend :file :id fid :path "/data/a"}
            state (#'routes/new-state (atom {[fid :feature] {:conn (atom {:config {:store open :branch :feature}})}}))
            check (fn [cfg & opts]
                    (try (apply #'routes/check-destination! {} state cfg opts)
                         :ok
                         (catch Exception e (:type (ex-data e)))))]
        (is (= mismatch (check {:store (assoc open :path "/data/b")})))
        (is (= :ok (check {:store open})))
        (testing "but serves only requests on its own branch"
          (is (= mismatch (check {:store {:backend :file :id fid}} :reuse? true)))
          (is (= :ok (check {:store {:backend :file :id fid} :branch :feature} :reuse? true))))))
    (testing "a URI string is accepted as a config"
      (is (= :memory (get-in (#'routes/client-config {} "datahike:mem://uri-config")
                             [:store :backend]))))
    (testing "a reused connection must be the one the check admitted"
      (let [admitted {:backend :jdbc :id id :dbname "app"}
            conn (atom {:config {:store {:backend :jdbc :id id :dbname "other"}}})]
        (with-redefs [datahike.api/release (fn [& _])]
          (is (= mismatch (try (#'routes/reused! admitted conn)
                               (catch Exception e (:type (ex-data e))))))
          (is (= conn (#'routes/reused! nil conn))))))))

(deftest a-uri-connect-through-the-route-supplies-only-the-store
  ;; The route used to load the URI's config before handing it to the API,
  ;; turning every default into a setting the client "supplied".
  (let [uri (str "datahike:mem://route-uri-" (random-uuid))
        store (:store (#'routes/client-config {} uri))
        cfg {:store store :keep-history? false :schema-flexibility :read}]
    (is (= [:store] (keys (#'routes/client-config {} uri))))
    (d/create-database cfg)
    (try
      (let [conn (d/connect (#'routes/client-config {} uri))]
        (try
          (is (false? (get-in @conn [:config :keep-history?])))
          (is (= :read (get-in @conn [:config :schema-flexibility])))
          (finally (d/release conn))))
      (finally (d/delete-database cfg)))))

(deftest legacy-destination-checks
  (testing "a legacy catalog marker says nothing about the location"
    (let [id (random-uuid)
          state (#'routes/new-state (atom {}))
          config {:datahike.http.system/stored-store
                  (fn [_] {:backend :jdbc :id id :dbname "app" :jdbcUrl "REDACTED"})}]
      (is (nil? (#'routes/check-destination!
                 config state
                 (credentials/wrap-config {:store {:backend :jdbc :id id :dbname "app"
                                                   :jdbcUrl "jdbc:postgresql://db/app?password=p"}}))))
      (is (thrown? Exception
                   (#'routes/check-destination!
                    config state
                    (credentials/wrap-config {:store {:backend :jdbc :id id :dbname "other"
                                                      :jdbcUrl "jdbc:postgresql://db/app?password=p"}})))))))

(deftest process-local-storage
  (let [id (random-uuid)
        store (credentials/managed-store id)
        remote {:store store}
        local {:store {:id id :backend :file :path "/private"
                       :password (secret/ref {:env "NEVER_SENT"})}}]
    (is (= remote (credentials/remote-config {:store {:id id}})))
    (is (= remote (credentials/remote-config (assoc local :writer {:token password}))))
    (is (= [{:store-id id :branch :main}] (routes/databases [remote])))
    (testing "the pg listener resolves a managed catalog entry locally"
      (is (= {:backend :memory :id id}
             (:store (catalog/effective-config {:resolve-store (constantly {:backend :memory})}
                                               {:config remote})))))
    (doseq [resolver [nil (constantly nil) (constantly {:backend :memory :id (random-uuid)})
                      (fn [_] (throw (ex-info password {})))]]
      (let [e (error-of #(credentials/resolve-store resolver store))]
        (is (= :datahike.http/store-refused (:type (ex-data e))))
        (is (not (contains-password? e)))))
    (doseq [cfg [local {:backend :pg :password password} (assoc remote ::credentials/store {}) (database-config)
                 (assoc-in remote [:store :config :encryptor :key] [1 2 3])]]
      (is (= :datahike.http/store-refused
             (:type (ex-data (error-of #(credentials/incoming-config cfg)))))))
    (is (= {:backend :memory :id id}
           (credentials/resolve-store (constantly {:backend :memory})
                                      {:id id :backend :file :path "/ignored"})))))

(deftest pg-resolver-owns-catalog-storage
  (let [id (random-uuid)
        target {:id id :backend :file :path "/registered"}
        policy {:resolve-store (fn [sid] (when (= sid id) target))
                :database-overrides {"app" {:store {:id (random-uuid) :path "/override"}
                                            :store-cache-size 77}}}]
    (doseq [store [(credentials/managed-store id) {:backend :file :id id :path "/old"}]]
      (let [entry {:name "app" :store-id (str id)
                   :config {:store store ::system/store-access-required? true}}
            result (catalog/effective-config policy entry)]
        (is (= target (:store result)))
        (is (= 77 (:store-cache-size result)))
        (is (= :datahike.http/store-refused
               (:type (ex-data (error-of #(catalog/effective-config
                                           (assoc policy :resolve-store (constantly nil)) entry))))))))))

(defn- tls-fixture []
  ;; A test-only localhost identity trusted by these clients for this test.
  (let [bytes (.decode (Base64/getMimeDecoder)
                       (slurp (io/resource "datahike/test/http/fixtures/localhost-test-keystore.base64")))
        keystore (doto (KeyStore/getInstance "PKCS12")
                   (.load (ByteArrayInputStream. bytes) (.toCharArray "test-only")))
        trust (doto (TrustManagerFactory/getInstance (TrustManagerFactory/getDefaultAlgorithm))
                (.init keystore))
        ssl (doto (SSLContext/getInstance "TLS")
              (.init nil (.getTrustManagers trust) nil))]
    [{:keystore keystore :key-password "test-only"} ssl]))

(defn- local-port [^Server instance]
  (.getLocalPort ^ServerConnector (first (.getConnectors instance))))

(deftest managed-http-lifecycle
  (let [system-config {:store {:backend :memory :id (random-uuid)}}
        dir (fs/temp-dir! "dh-managed-")
        id (random-uuid)
        db-config {:store {:backend :file :id id :path (str dir "/store")
                           :password password
                           :config {:encoding {:encryptor {:type :aes :key password}}}}}
        registered (atom {id (assoc (:store db-config) :password "server-only")})
        denied (random-uuid)
        calls (atom [])
        start! #(server/start-server
                 {:host "127.0.0.1" :port 0 :join? false :metrics false
                  :token "http-test-auth" :system-db system-config
                  :authorize (fn [{:keys [db]}] (not= denied (:store-id db)))
                  :resolve-store (fn [sid] (swap! calls conj sid) (get @registered sid))})
        app (atom (start!))
        peer (fn [] {:backend :datahike-server :url (str "http://127.0.0.1:" (local-port @app))
                     :token "http-test-auth"})
        managed (credentials/managed-store id)
        cfg (fn [] {:store {:id id} :remote-peer (peer) :schema-flexibility :read})]
    (try
      (testing "incoming access is rejected before lookup"
        (doseq [raw [db-config {:store managed ::credentials/store {}}]]
          (is (= :datahike.http/store-refused
                 (:type (ex-data (error-of #(client/request-cbor :post "create-database" (peer) [raw])))))))
        (let [e (error-of #(client/request-cbor :post "connect" (peer) [{:store {:id denied}}]))]
          (is (= :datahike.http/forbidden (:type (ex-data e)))))
        (is (empty? @calls)))
      (testing "the distributed reader keeps its own store and the server applies initial-tx once"
        (let [created (d/create-database (assoc db-config :writer (peer)
                                                :schema-flexibility :read
                                                :initial-tx [{:db/id -1 :credential/probe "initial"}]))
              conn (d/connect (dissoc created :writer))]
          (try
            (is (= password (secret/reveal (get-in created [:store :password]))))
            (is (= 1 (count (d/q '[:find ?e :where [?e :credential/probe "initial"]] @conn))))
            (finally (d/release conn)))))
      (let [catalog (d/connect system-config)]
        (try
          (is (= managed (system/stored-store catalog id)))
          (finally (d/release catalog))))
      (server/stop-server @app)
      (reset! app (start!))
      (testing "a cold transactor opens with its own credentials"
        (let [conn (d/connect (assoc db-config :writer (peer) :schema-flexibility :read))]
          (try
            (is (some? (d/transact conn [{:db/ident :credential/writer-after-restart}])))
            (finally (d/release conn)))))
      (testing "a remote-only client can use the same registration"
        (let [conn (client/connect (cfg))]
          (try
            (is (= id (first (:store-id conn))))
            (is (client/database-exists? (cfg)))
            (let [saved @registered]
              (reset! registered {})
              (is (some? (error-of #(client/connect (cfg)))))
              (reset! registered saved))
            (finally (client/release conn)))))
      (is (nil? @(writer/delete-database (assoc db-config :writer (peer)))))
      (is (not (d/database-exists? db-config)))
      (let [created (client/create-database (cfg))]
        (is (= managed (:store created)))
        (is (not (str/includes? (pr-str created) (str dir))))
        (is (nil? (client/delete-database created))))
      (is (= #{id} (set @calls)))
      (finally
        (server/stop-server @app)
        (d/delete-database db-config)
        (d/delete-database system-config)
        (fs/delete! dir)))))

(deftest kabel-resolver-registration
  (let [registrations (atom {})
        peer (atom {:id (random-uuid)})
        id (random-uuid)
        calls (atom [])
        resolve-store (fn [sid]
                        (swap! calls conj sid)
                        (when (= id sid) {:backend :memory}))
        request {:config {:store {:id id :backend :tiered :path "/ignored"}}}]
    (with-redefs [kabel-remote/register! (fn [op f] (swap! registrations assoc op f))]
      (doseq [key [:store-config-fn :create-store-config-fn]]
        (let [opts {key resolve-store}]
          (is (thrown? Exception (http-kabel/validate-config {:kabel opts})))
          (is (thrown? Exception (routes/handler opts)))))
      (doseq [opts [{:create-store-config-fn resolve-store}
                    {:resolve-store resolve-store :store-config-fn handlers/default-store-config-fn}
                    {:store-config-fn 42}]]
        (is (thrown? Exception (handlers/register-global-handlers! peer opts))))
      (is (thrown? Exception (handlers/register-global-handlers! peer {:resolve-store :invalid})))
      (is (empty? @registrations))
      (handlers/register-global-handlers! peer {:resolve-store resolve-store})
      (let [delete! (get @registrations 'datahike.kabel/delete-database)
            unknown (random-uuid)]
        (is (some? (error-of #(<?? S (delete! {:config {:store {:id unknown}}})))))
        (is (:success (<?? S (delete! request))))
        (is (= [unknown id] @calls)))
      (testing "the published callback still sees the UUID and sanitized client configuration"
        (let [seen (atom [])
              legacy (fn [sid cfg]
                       (swap! seen conj [sid cfg])
                       {:backend :memory :scope sid})]
          (handlers/register-global-handlers! peer {:store-config-fn legacy})
          (let [delete! (get @registrations 'datahike.kabel/delete-database)
                cfg (assoc (:config request) :keep-history? false)]
            (is (:success (<?? S (delete! {:config (assoc cfg :writer {:token password})}))))
            (is (= [[id cfg]] @seen))
            (is (some? (error-of #(<?? S (delete! {:config (database-config)})))))
            (is (= 1 (count @seen)))
            (is (= id (:id (#'handlers/request-store {:store-config-fn legacy} :create cfg))))
            (is (thrown? Exception
                         (#'handlers/request-store {:store-config-fn (fn [_ _] {:backend :memory :id (random-uuid)})}
                                                   :create cfg))))))))
  (let [id (random-uuid)
        cfg {:store {:id id :backend :memory}}]
    (is (= (:store cfg) (#'handlers/request-store {} :create cfg)))
    (is (thrown? Exception (#'handlers/request-store {} :create {:store (credentials/managed-store id)})))
    (is (thrown? Exception (#'handlers/request-store {:resolve-store (constantly {:id (random-uuid) :backend :file})}
                                                     :create cfg)))))

(deftest kabel-backend-policy-applies-only-to-create
  (let [id (random-uuid)
        policy {:create-database {:backends #{:memory}}
                :resolve-store (constantly {:backend :file :path "/registered"})}
        opts (#'http-kabel/storage-options policy {})
        lookup (fn [op] (#'handlers/request-store opts op {:store (credentials/managed-store id)}))]
    (is (= :datahike.http/store-refused (:type (ex-data (error-of #(lookup :create))))))
    (doseq [op [:delete :reopen]]
      (is (= {:backend :file :id id :path "/registered"} (lookup op))))))

(deftest kabel-reopens-registered-stores
  (let [id (random-uuid)
        dir (fs/temp-dir! "dh-kabel-managed-")
        store {:backend :file :path (str dir "/db") :id id
               :config {:encoding {:encryptor {:type :aes :key password}}}}
        cfg {:store store}
        port (with-open [socket (ServerSocket. 0)] (.getLocalPort socket))]
    (try
      (d/create-database cfg)
      (let [resource (http-kabel/start! {:resolve-store (fn [sid] (when (= id sid) store))
                                         :create-database {:backends #{:memory}}
                                         :kabel {:host "127.0.0.1" :port port :store-ids #{id}
                                                 :jwt {:alg :HS256 :secret "kabel-test-signing-key"}}})]
        (try
          (is (some? (handlers/get-connection-for-store id :main)))
          (finally (http-kabel/stop! resource))))
      (finally
        (handlers/unregister-connection-for-store! id)
        (d/delete-database cfg)
        (fs/delete! dir)))))

(deftest standalone-kabel-refuses-client-store-credentials
  ;; The shipped factory, not a replaced one: the listener chooses the store.
  (let [[keystore tls] (tls-fixture)
        port (with-open [socket (ServerSocket. 0)] (.getLocalPort socket))
        jwt-key "kabel-tls-fixture-signing-key"
        token (jwt/sign-hs256 jwt-key {:sub "tester" :exp (+ (quot (System/currentTimeMillis) 1000) 300)})
        server-id (random-uuid)
        client (peer/client-peer
                S (random-uuid)
                (comp kabel-remote/middleware
                      (auth/auth-middleware {:authenticate {:token token} :permissive true}))
                kabel-cbor/datahike-cbor-middleware)
        writer-config {:backend :kabel :peer-id server-id :local-peer client}
        manager (ClientManager/createClient)
        connect! kabel-client/client-connect!]
    (.put (.getProperties manager) ClientProperties/SSL_ENGINE_CONFIGURATOR
          (SslEngineConfigurator. tls true false false))
    (with-redefs [kabel-client/client-connect! (fn [S url id rd wr] (connect! S url id rd wr manager))]
      (let [server (http-kabel/start! {:kabel {:host "127.0.0.1" :port port :peer-id server-id
                                               :jwt {:alg :HS256 :secret jwt-key}
                                               :tls keystore :store {:backend :memory}}})]
        (try
          (<?? S (kabel-remote/connect S client (:url server)))
          (doseq [store [{:backend :memory :id (random-uuid) :password password}
                         {:backend :memory :id (random-uuid)
                          :config {:encoding {:encryptor {:type :aes-gcm :key (apply str (repeat 64 "b"))}}}}]]
            (let [e (error-of #(deref (writer/create-database {:store store :writer writer-config})))]
              (is (some? e))
              (is (str/includes? (str (ex-message e) (pr-str (ex-data e))) "does not accept store credentials"))
              (is (not (contains-password? e)))
              (is (nil? (handlers/get-connection-for-store (:id store))))))
          (testing "a client without store settings still creates its database"
            (let [id (random-uuid)
                  reply @(writer/create-database {:store {:backend :memory :id id} :writer writer-config})]
              (is (= true (:success reply)))
              (is (:success @(writer/delete-database {:store {:backend :memory :id id} :writer writer-config})))))
          (finally
            (<?? S (peer/stop client))
            (http-kabel/stop! server)))))))

(deftest diagnostics-redact-pg-users-and-mixed-peer-errors
  (testing "the pg listener's users keep their names, not their passwords"
    (let [redacted (routes/redact {:pg-listener {:users {"app" "pg-fixture-password"}}})]
      (is (= {"app" "REDACTED"} (get-in redacted [:pg-listener :users])))))
  (testing "deployment overrides keep neither a raw encryption key nor an Azure secret"
    (let [redacted (routes/redact {:databases [{:store {:backend :file :path "/data/a"
                                                        :client-secret "azure-fixture-secret"
                                                        :config {:encoding {:encryptor {:type :aes-gcm
                                                                                        :key "fixture-raw-aes-key"}}}}}]
                                   :kabel {:tls {:key-password "tls-fixture-password"}}})
          text (pr-str redacted)]
      (is (= "/data/a" (get-in redacted [:databases 0 :store :path])))
      (is (= :aes-gcm (get-in redacted [:databases 0 :store :config :encoding :encryptor :type])))
      (doseq [s ["fixture-raw-aes-key" "azure-fixture-secret" "tls-fixture-password"]]
        (is (not (str/includes? text s))))))
  (testing "a mixed-peer error carries neither tokens nor credentials"
    (let [e (error-of #(client/get-remote
                        [{:store {:backend :memory :id (random-uuid) :password password}
                          :remote-peer {:backend :datahike-server :url "https://user:url-secret@a.invalid" :token "token-a"}}
                         (reify datahike.remote/PRemotePeer
                           (-remote-peer [_] {:backend :datahike-server :url "https://b.invalid" :token "token-b"}))]))
          text (pr-str (ex-data e))]
      (is (some? e))
      (is (not (str/includes? text "token-a")))
      (is (not (str/includes? text "token-b")))
      (is (not (str/includes? text "url-secret")))
      (is (contains? (:remotes (ex-data e)) {:backend :datahike-server :url "https://a.invalid"}))
      (is (not (contains-password? (ex-data e)))))))

(deftest internal-connect-options-through-the-route-are-ignored
  ;; The route hands the caller's options on to `connect`; Datahike's
  ;; internal option keys among them must not select anything.
  (let [cfg {:store {:backend :memory :id (random-uuid)} :keep-history? false
             :allow-index-backfill? true}
        bare {:store (:store cfg)}
        handler (#'routes/generic-handler {} (#'routes/new-state (atom {})) :connect false #'d/connect)
        connect (fn [config opts]
                  (handler {:parameters {:body [config opts]} :headers {} :params {}
                            :request-method :post}))]
    (d/create-database cfg)
    (try
      (testing "no option adopts the head's configuration"
        (let [resp (connect bare {:datahike.connector/adopt-stored-config? true})]
          (is (= 500 (:status resp)))
          (is (= :config-does-not-match-stored-db (get-in resp [:body :ex-data :type])))))
      (testing "what the caller supplied cannot be injected"
        (let [resp (connect (assoc bare :keep-history? true :allow-index-backfill? true)
                            {:datahike.store-header/supplied {}})]
          (is (= 500 (:status resp)))
          (is (= :datahike.store/header-settings-mismatch (get-in resp [:body :ex-data :error])))))
      (finally (d/delete-database cfg)))))
