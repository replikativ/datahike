(ns datahike.test.http.credentials-test
  (:require [babashka.http-client :as http]
            [boring.core :as boring]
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
            [datahike.http.server :as server]
            [datahike.http.system :as system]
            [datahike.http.writer]
            [datahike.json :as json]
            [datahike.kabel.cbor-handlers :as kabel-cbor]
            [datahike.kabel.credentials :as kabel-credentials]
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

(deftest kept-access-and-destination-checks
  (let [id (random-uuid)
        state (#'routes/new-state (atom {}))
        catalog {:backend :file :id id :path "/data/a"}
        config {:datahike.http.system/stored-store (fn [sid] (when (= sid id) catalog))}
        alice {:sub "alice"}
        bob {:sub "bob"}
        check (fn [principal cfg]
                (try (#'routes/check-destination! config state principal cfg)
                     :ok
                     (catch Exception e (:type (ex-data e)))))
        mismatch ::credentials/store-mismatch]
    (testing "a request about another store cannot touch this one"
      (is (= :ok (check alice {:store catalog})))
      (is (= mismatch (check alice {:store {:backend :memory :id id}})))
      (is (= mismatch (check alice {:store {:backend :file :id id :path "/data/b"}}))))
    (testing "a request naming only backend and id needs the location from somewhere"
      (is (= mismatch (check alice {:store {:backend :file :id id}})))
      (#'routes/keep-access! state alice (credentials/wrap-config {:store (assoc catalog :password password)}))
      (is (= :ok (check alice {:store {:backend :file :id id}})))
      (is (= mismatch (check bob {:store {:backend :file :id id}}))))
    (testing "kept access serves only the principal that sent it"
      (let [cfg {:store {:backend :file :id id}}]
        (is (= password (secret/reveal (get-in (#'routes/with-store-access state alice cfg) [:store :password]))))
        (is (= cfg (#'routes/with-store-access state bob cfg)))
        (is (= cfg (#'routes/with-store-access state nil cfg)))))
    (testing "a delete forgets every principal's access"
      (#'routes/keep-access! state bob (credentials/wrap-config {:store (assoc catalog :password password)}))
      (#'routes/forget-access! state id)
      (is (empty? @(:store-access state)))))
  (testing "without a catalog, kept access is what the server knows"
    (let [id (random-uuid)
          state (#'routes/new-state (atom {}))
          stored {:backend :file :id id :path "/data/a"}
          check (fn [principal cfg]
                  (try (#'routes/check-destination! {} state principal cfg)
                       :ok
                       (catch Exception e (:type (ex-data e)))))]
      (#'routes/keep-access! state {:sub "alice"} (credentials/wrap-config {:store (assoc stored :password password)}))
      (is (= ::credentials/store-mismatch (check {:sub "bob"} {:store {:backend :memory :id id}})))
      (is (= ::credentials/store-mismatch (check {:sub "bob"} {:store {:backend :file :id id :path "/data/b"}})))
      (is (= ::credentials/store-mismatch (check {:sub "bob"} {:store {:backend :file :id id}})))
      (is (= :ok (check {:sub "alice"} {:store {:backend :file :id id}})))
      (testing "a request may not leave out a location only a credential holds"
        (let [jdbc-id (random-uuid)]
          (#'routes/keep-access! state {:sub "alice"}
                                 (credentials/wrap-config {:store {:backend :jdbc :id jdbc-id :dbname "app"
                                                                   :jdbcUrl "jdbc:postgresql://db-a/app?password=p"}}))
          (is (= ::credentials/store-mismatch
                 (check {:sub "bob"} (credentials/wrap-config {:store {:backend :jdbc :id jdbc-id :dbname "app"
                                                                       :password "p"}}))))))
      (testing "equal subjects from different issuers are different principals"
        (is (= ::credentials/store-mismatch
               (check {:sub "alice" :iss "https://other.example"} {:store {:backend :file :id id}}))))))
  (testing "a legacy catalog marker says nothing about the location"
    (let [id (random-uuid)
          state (#'routes/new-state (atom {}))
          config {:datahike.http.system/stored-store
                  (fn [_] {:backend :jdbc :id id :dbname "app" :jdbcUrl "REDACTED"})}]
      (is (nil? (#'routes/check-destination!
                 config state {:sub "alice"}
                 (credentials/wrap-config {:store {:backend :jdbc :id id :dbname "app"
                                                   :jdbcUrl "jdbc:postgresql://db/app?password=p"}}))))
      (is (thrown? Exception
                   (#'routes/check-destination!
                    config state {:sub "alice"}
                    (credentials/wrap-config {:store {:backend :jdbc :id id :dbname "other"
                                                      :jdbcUrl "jdbc:postgresql://db/app?password=p"}})))))))

(deftest caller-access-restores-only-access
  (let [id (random-uuid)
        reply {:store {:backend :file :id id :path "/server/assigned"
                       :config {:encoding {:encryptor {:type :aes}}}}}
        caller {:store {:backend :file :id id :path "/client/chosen" :password password
                        :config {:encoding {:encryptor {:type :aes :key password}}}}}
        restored (credentials/with-access reply caller)]
    (is (= "/server/assigned" (get-in restored [:store :path])))
    (is (= password (secret/reveal (get-in restored [:store :password]))))
    (is (= password (secret/reveal (get-in restored [:store :config :encoding :encryptor :key]))))
    (is (= :aes (get-in restored [:store :config :encoding :encryptor :type])))
    (testing "a caller without credentials changes nothing"
      (is (= reply (credentials/with-access reply (update caller :store dissoc :password :config)))))))

(deftest approved-transport-ref-stays-deferred
  (let [calls (atom 0)
        channel {:operation :create-database :encrypted? true :authenticated? true}
        descriptor {:env "DEPLOYMENT_PASSWORD"}
        cfg (assoc-in (database-config) [:store :password] (secret/ref descriptor))
        encoded (credentials/encode-config cfg channel)
        received (credentials/accept-config
                  encoded channel
                  (fn [requested source]
                    (when (and (= (get-in cfg [:store :id]) (get-in requested [:store :id]))
                               (= descriptor source))
                      (secret/from-fn #(do (swap! calls inc) password)))))
        approved (get-in received [:store :password])]
    (is (zero? @calls))
    (is (secret/ref? approved))
    (is (= password (secret/reveal approved)))
    (is (= 1 @calls))))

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

(deftest authenticated-https-lifecycle-with-credentials
  (let [[keystore tls] (tls-fixture)
        system-config {:store {:backend :memory :id (random-uuid)}}
        dir (fs/temp-dir! "dh-credential-tls-")
        db-config {:store {:backend :file :id (random-uuid) :path (str dir "/store")
                           :password password
                           :config {:encoding {:encryptor {:type :aes :key password}}}}}
        id (get-in db-config [:store :id])
        token "http-test-auth"
        allowed-ref {:env "DATAHIKE_TEST_PASSWORD"}
        start! #(server/start-server
                 (merge keystore {:host "127.0.0.1" :http? false :ssl-port 0 :join? false
                                  :metrics false :token token :system-db system-config
                                  :allow-store-secret-ref
                                  (fn [cfg descriptor]
                                    (when (and (= id (get-in cfg [:store :id]))
                                               (= allowed-ref descriptor))
                                      (secret/secret password)))}))
        app (atom (start!))
        tls-client (http/client (assoc http/default-client-opts :ssl-context tls :follow-redirects :never))
        peer-of (fn [app] {:backend :datahike-server :url (str "https://127.0.0.1:" (local-port app)) :token token})
        peer (peer-of @app)
        request http/request]
    (try
      (with-redefs [http/request (fn [opts]
                                   (request (cond-> opts
                                              (str/starts-with? (:uri opts) "https://")
                                              (assoc :client tls-client))))]
        (testing "refuse cleartext, missing authentication, and unapproved refs"
          (doseq [insecure-peer [(update peer :url str/replace "https://" "http://")
                                 (dissoc peer :token)]]
            (is (= ::credentials/transport-refused
                   (:type (ex-data (error-of #(client/create-database
                                               (assoc db-config :remote-peer insecure-peer))))))))
          (is (= ::credentials/ref-refused
                 (:type (ex-data (error-of #(client/create-database
                                             (-> db-config
                                                 (assoc :remote-peer peer)
                                                 (assoc-in [:store :password]
                                                           (secret/ref {:file "/unapproved"}))))))))))
        (testing "an ordinary create endpoint refuses the credential envelope"
          (let [protected (credentials/encode-config db-config {:operation :create-database
                                                                :encrypted? true :authenticated? true})
                e (error-of #(client/request-cbor :post "create-database" peer [protected]))]
            (is (= ::credentials/transport-refused (:type (ex-data e))))
            (is (not (d/database-exists? db-config)))))
        (testing "the writer uses the lifecycle transport and the server keeps credentials in process"
          (let [created @(writer/create-database (assoc db-config :writer peer))
                cfg (assoc db-config :remote-peer peer)
                other-path (str dir "/other")]
            (testing "another caller's access serves only its own request"
              (testing "a wrong key fails and leaves the kept access in place"
                (is (some? (error-of #(client/connect (assoc-in cfg [:store :config :encoding :encryptor :key]
                                                                "another-key-of-same-size-000")))))
                (let [conn (client/connect (update cfg :store dissoc :password :config))]
                  (is (= id (first (:store-id conn))))
                  (client/release conn)))
              (testing "the same store id at another destination is refused"
                (doseq [f [#(client/connect (assoc-in cfg [:store :path] other-path))
                           #(client/database-exists? (assoc-in cfg [:store :path] other-path))
                           #(client/delete-database (assoc-in cfg [:store :path] other-path))]]
                  (is (= ::credentials/store-mismatch (:type (ex-data (error-of f))))))
                (is (not (fs/exists? other-path)))
                (is (d/database-exists? db-config))))
            (let [conn (client/connect (assoc created :remote-peer peer))
                  catalog (d/connect system-config)]
              (try
                (is (= id (first (:store-id conn))))
                (is (client/database-exists? (assoc created :remote-peer peer)))
                (is (not (contains-password? created)))
                (testing "the caller keeps its own access"
                  (is (= password (secret/reveal (get-in created [:store :password])))))
                (testing "the catalog keeps identity and settings such as the path, never access"
                  (let [entry (some #(when (= (str id) (:store-id %)) %) (system/entries catalog))
                        stored (get-in entry [:config :store])]
                    (is (= (select-keys (:store db-config) [:backend :id :path])
                           (select-keys stored [:backend :id :path])))
                    (is (not (contains? stored :password)))
                    (is (nil? (get-in stored [:config :encoding :encryptor :key])))
                    (is (not (contains-password? entry)))))
                (let [duplicate (error-of #(client/create-database (assoc db-config :remote-peer peer)))]
                  (is (some? duplicate))
                  (is (not (contains-password? duplicate))))
                (finally
                  (client/release conn)
                  (d/release catalog)))))
          (testing "after a restart, a client that sends its credentials reopens the database"
            (server/stop-server @app)
            (reset! app (start!))
            (let [peer (peer-of @app)
                  cfg (assoc db-config :remote-peer peer)]
              (testing "an existence check with credentials keeps no access"
                (is (client/database-exists? cfg))
                (is (some? (error-of #(client/connect (update cfg :store dissoc :password :config))))))
              (testing "without its credentials, the encrypted store stays closed"
                (is (some? (error-of #(client/connect (update cfg :store dissoc :password :config))))))
              (testing "the server keeps access a connect proved, for the destination its catalog knows"
                (client/release (client/connect cfg))
                (let [conn (client/connect (update cfg :store dissoc :password :config))]
                  (is (= id (first (:store-id conn))))
                  (client/release conn))
                (testing "a credential-free request naming another path is refused"
                  (is (= ::credentials/store-mismatch
                         (:type (ex-data (error-of #(client/connect (-> cfg
                                                                        (update :store dissoc :password :config)
                                                                        (assoc-in [:store :path] (str dir "/other")))))))))))
              (let [conn (client/connect cfg)]
                (try
                  (is (client/database-exists? cfg))
                  (is (= id (first (:store-id conn))))
                  (is (some? (client/transact conn [{:db/ident :credential/after-restart}])))
                  (finally (client/release conn))))))
          (is (nil? @(writer/delete-database (assoc db-config :writer (peer-of @app)))))
          (is (not (d/database-exists? db-config))))
        (testing "the public create API applies :initial-tx through the HTTP writer"
          (let [cfg (assoc (database-config) :writer (peer-of @app)
                           :schema-flexibility :read
                           :initial-tx [{:db/id -1 :credential/probe "initial"}])]
            (try
              (let [created (d/create-database cfg)]
                (is (not (contains-password? created)))
                (is (= password (secret/reveal (get-in created [:store :password]))))
                (testing "exactly once"
                  (let [conn (d/connect (dissoc created :writer))]
                    (try
                      (is (= 1 (count (d/q '[:find ?e :where [?e :credential/probe "initial"]] @conn))))
                      (finally (d/release conn))))))
              (finally (d/delete-database (dissoc cfg :writer))))))
        (testing "an Azure connection string travels only through the credential transport"
          (let [account-key "AccountKey=credential-fixture-azure-key"
                cfg {:store {:backend :memory :id (random-uuid) :connection-string account-key}
                     :remote-peer (peer-of @app)}
                created (client/create-database cfg)]
            (try
              (is (not (str/includes? (pr-str created) account-key)))
              (is (not (contains? (:store created) :connection-string)))
              (finally (client/delete-database cfg)))))
        (testing "the public HTTP client sends refs only through the allowlist"
          (let [cfg (-> db-config
                        (assoc :remote-peer (peer-of @app))
                        (assoc-in [:store :password] (secret/ref allowed-ref)))
                created (client/create-database cfg)]
            (is (= id (get-in created [:store :id])))
            (is (not (contains-password? created)))
            (is (nil? (client/delete-database cfg))))))
      (finally
        (server/stop-server @app)
        (d/delete-database db-config)
        (d/delete-database system-config)
        (fs/delete! dir)))))

(deftest authenticated-wss-lifecycle-with-credentials
  (let [[keystore tls] (tls-fixture)
        port (with-open [socket (ServerSocket. 0)] (.getLocalPort socket))
        jwt-key "kabel-tls-fixture-signing-key"
        token (jwt/sign-hs256 jwt-key {:sub "tester" :exp (+ (quot (System/currentTimeMillis) 1000) 300)})
        server-id (random-uuid)
        db-config (database-config)
        id (get-in db-config [:store :id])
        client (peer/client-peer
                S (random-uuid)
                (comp kabel-remote/middleware
                      (kabel-credentials/client-middleware {:token token}))
                kabel-cbor/datahike-cbor-middleware)
        config (assoc db-config :writer {:backend :kabel :peer-id server-id :local-peer client})
        manager (ClientManager/createClient)
        connect! kabel-client/client-connect!]
    (.put (.getProperties manager) ClientProperties/SSL_ENGINE_CONFIGURATOR
          (SslEngineConfigurator. tls true false false))
    ;; Exercise the handler's default store-config-fn so the assertion can see
    ;; the actual credential in the server's connection config.
    (with-redefs [http-kabel/store-config-fn (constantly handlers/default-store-config-fn)
                  kabel-client/client-connect! (fn [S url id rd wr] (connect! S url id rd wr manager))]
      (let [server (http-kabel/start! {:kabel {:host "127.0.0.1" :port port :peer-id server-id
                                               :jwt {:alg :HS256 :secret jwt-key}
                                               :tls keystore :store {:backend :memory}}})]
        (try
          (is (= ::credentials/transport-refused
                 (:type (ex-data (error-of #(deref (writer/create-database config)))))))
          (<?? S (kabel-remote/connect S client (:url server)))
          (let [reply @(writer/create-database config)
                conn (handlers/get-connection-for-store id)]
            (is (= true (:success reply)))
            (is (= id (:store-id reply)))
            (is (not (contains-password? reply)))
            (is (= password (secret/reveal (get-in @conn [:config :store :password]))))
            (is (not (contains-password? (:config @conn)))))
          (is (:success @(writer/delete-database config)))
          (is (not (d/database-exists? db-config)))
          (finally
            (<?? S (peer/stop client))
            (http-kabel/stop! server)
            (d/delete-database db-config)))))))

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
                      (kabel-credentials/client-middleware {:token token}))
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
