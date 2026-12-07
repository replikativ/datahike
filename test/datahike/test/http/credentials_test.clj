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
    (is (= r (j/read-value (j/write-value-as-string r json/mapper) json/mapper)))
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
        app (server/start-server
             (merge keystore {:host "127.0.0.1" :http? false :ssl-port 0 :join? false
                              :metrics false :token token :system-db system-config
                              :allow-store-secret-ref
                              (fn [cfg descriptor]
                                (when (and (= id (get-in cfg [:store :id]))
                                           (= allowed-ref descriptor))
                                  (secret/secret password)))}))
        tls-client (http/client (assoc http/default-client-opts :ssl-context tls :follow-redirects :never))
        peer {:backend :datahike-server :url (str "https://127.0.0.1:" (local-port app)) :token token}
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
                conn (client/connect (assoc created :remote-peer peer))
                catalog (d/connect system-config)]
            (try
              (is (= id (first (:store-id conn))))
              (is (client/database-exists? (assoc created :remote-peer peer)))
              (is (not (contains-password? created)))
              ;; The reply and the catalog keep identity and settings (such as
              ;; the compressor), never access details.
              (is (= (select-keys (:store db-config) [:id :backend])
                     (select-keys (:store created) [:id :backend])))
              (is (empty? (dissoc (:store created) :id :backend :config)))
              (let [entry (some #(when (= (str id) (:store-id %)) %) (system/entries catalog))
                    stored (get-in entry [:config :store])]
                (is (= {:backend :file :id id} (select-keys stored [:backend :id])))
                (is (empty? (dissoc stored :id :backend :config)))
                (is (not (contains-password? entry))))
              (let [duplicate (error-of #(client/create-database (assoc db-config :remote-peer peer)))]
                (is (some? duplicate))
                (is (not (contains-password? duplicate))))
              (finally
                (client/release conn)
                (d/release catalog))))
          (is (nil? @(writer/delete-database (assoc db-config :writer peer))))
          (is (not (d/database-exists? db-config))))
        (testing "the public HTTP client sends refs only through the allowlist"
          (let [cfg (-> db-config
                        (assoc :remote-peer peer)
                        (assoc-in [:store :password] (secret/ref allowed-ref)))
                created (client/create-database cfg)]
            (is (= id (get-in created [:store :id])))
            (is (not (contains-password? created)))
            (is (nil? (client/delete-database cfg))))))
      (finally
        (server/stop-server app)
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
