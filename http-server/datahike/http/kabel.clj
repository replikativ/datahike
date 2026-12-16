(ns datahike.http.kabel
  "Optional JWT-authenticated Kabel endpoint for the standalone server.

   This is a database transport, not an identity provider. The server validates
   a JWT issued elsewhere and stamps its claims onto every Kabel message as the
   principal. What a principal may do is the same question the HTTP routes ask,
   answered by the same `:authorize` policy (see `datahike.http.permissions`):
   a remote call to `datahike.kabel/dispatch` is a `:transact` on its store,
   `create-database` a `:create`, `delete-database` a `:delete`, and a sync
   subscription to a store's topic a `:read`. Without a policy every
   authenticated caller may do everything, as over HTTP."
  (:require [clojure.core.async :as async]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [datahike.connections :refer [*connections*]]
            [datahike.connector :as connector]
            [datahike.http.routes :as routes]
            [datahike.http.stores :as stores]
            [datahike.kabel.cbor-handlers :as cbor]
            [datahike.kabel.handlers :as handlers]
            [datahike.credentials :as dh-credentials]
            [datahike.store-header :as sh]
            [kabel.auth.websocket :as auth]
            [kabel.remote :as remote]
            [kabel.ring-ws :as ring-ws]
            [ring.adapter.jetty :as jetty]
            [kabel.http-kit :refer [create-http-kit-handler!]]
            [kabel.peer :as peer]
            [konserve-sync.core :as sync]
            [konserve.store :as ks]
            [replikativ.logging :as log]
            [superv.async :refer [S <??]]))

(def default-peer-id
  "The stable peer id used when `:kabel :peer-id` is omitted. Browser writer
   configurations address this id, so a random id on every boot is not useful."
  #uuid "aaaaaaaa-0000-0000-0000-000000000001")

(defn validate-config
  "Validate and normalize the opt-in `:kabel` configuration. A Kabel endpoint
   always validates JWTs; omitting `:kabel` disables it."
  [config]
  (if-not (contains? config :kabel)
    config
    (let [kabel (:kabel config)
          fail  (fn [message data]
                  (throw (ex-info message
                                  (assoc data :type :datahike.kabel/invalid-config))))]
      (when-not (map? kabel)
        (fail ":kabel must be a map" {:kabel kabel}))
      (dh-credentials/validate-resolver! config)
      (dh-credentials/validate-resolver! kabel)
      (when (contains? kabel :resolve-store)
        (fail "Set :resolve-store at the server top level" {}))
      (stores/validate-policy (:create-database config))
      (when (and (:resolve-store config) (get-in config [:create-database :store]))
        (fail ":resolve-store cannot be combined with a store template" {}))
      (let [{:keys [port jwt tls]} kabel
            host    (or (:host kabel) (:host config) "127.0.0.1")
            peer-id (or (:peer-id kabel) default-peer-id)
            store   (or (:store kabel) {:backend :file :path "data/kabel"})]
        (when-not (and (integer? port) (< 0 port 65536))
          (fail ":kabel :port must be an integer from 1 through 65535" {:port port}))
        (when-not (and (string? host) (not (str/blank? host)))
          (fail ":kabel :host must be a nonblank string" {:host host}))
        (when-not (uuid? peer-id)
          (fail ":kabel :peer-id must be a UUID" {:peer-id peer-id}))
        (when-not (and (map? jwt) (:alg jwt)
                       (or (:secret jwt) (:public-key jwt) (:issuers jwt)))
          (fail ":kabel :jwt must pin an algorithm and verification key or issuer registry" {}))
        (when (and (some? (:store-ids kabel))
                   (not (and (:resolve-store config) (coll? (:store-ids kabel))
                             (every? uuid? (:store-ids kabel)))))
          (fail ":kabel :store-ids requires a resolver and a collection of UUIDs" {}))
        (when-not (contains? #{:memory :file} (:backend store))
          (fail "The first Kabel server supports :memory and :file stores"
                {:backend (:backend store)}))
        (when (and (= :file (:backend store))
                   (or (not (string? (:path store))) (str/blank? (:path store))))
          (fail "A Kabel :file store requires a nonblank :path" {}))
        (when (and (some? tls) (not (and (map? tls) (:keystore tls))))
          (fail ":kabel :tls requires Jetty keystore options" {}))
        (assoc config :kabel (assoc kabel :host host :peer-id peer-id :store store))))))

(defn- storage-options [{:keys [resolve-store create-database]} {:keys [store]}]
  (let [template (or (:store create-database) store)]
    {:resolve-store (or resolve-store
                        (fn [id]
                          (:store (stores/assign {:store template} {:store {:id id}}))))
     ::handlers/check-store!
     (fn [operation requested resolved]
       ;; A file/memory template cannot honor client encryption settings.
       (when (and (nil? resolve-store)
                  (or (dh-credentials/managed? requested)
                      (some #(and (map? %) (contains? % :encryptor))
                            (tree-seq coll? seq requested))))
         (throw (ex-info "The standalone Kabel server does not accept store credentials or encryption settings from clients."
                         {:type :datahike.http/unsupported-client-store :store-id (:id requested)})))
       (when (= operation :create)
         (stores/assign (select-keys create-database [:backends]) {:store resolved})))}))

(defn- remote-name
  "The function a call names, as the symbol kabel resolves it to: kabel
   accepts the string spelling too, so the gate must see both the same way."
  [fn-name]
  (cond (symbol? fn-name) fn-name
        (string? fn-name) (symbol fn-name)
        :else nil))

(defn- remote-op
  "What one of Datahike's own remote functions does, for authorization; nil
   for any other name."
  [fn-name arg-map]
  (case (remote-name fn-name)
    datahike.kabel/dispatch        (if (= 'gc-storage! (get-in arg-map [:arg-map :op])) :admin :transact)
    datahike.kabel/create-database :create
    datahike.kabel/delete-database :delete
    datahike.kabel/store-header    :read
    nil))

(defn- remote-store-id
  "The store a remote call reaches; only a UUID counts as one."
  [fn-name arg-map]
  (let [id (case (remote-name fn-name)
             (datahike.kabel/dispatch datahike.kabel/store-header) (:store-id arg-map)
             (get-in arg-map [:config :store :id]))]
    (when (uuid? id) id)))

(defn- topic-store-id
  "The store a sync topic belongs to: the store id itself, or the store
   behind a `:tx-report/scope-<id>` broadcast topic."
  [topic]
  (cond
    (uuid? topic) topic
    (and (keyword? topic) (= "tx-report" (namespace topic))
         (str/starts-with? (name topic) "scope-"))
    (parse-uuid (subs (name topic) (count "scope-")))
    :else nil))

(defn- allowed?
  "Ask `config`'s `:authorize` as the HTTP routes do: once per database the
   call reaches, with `:db nil` when it reaches none. Without a policy every
   authenticated principal may proceed."
  [config op principal store-id payload]
  (boolean
   (and principal
        (if-let [policy (:authorize config)]
          (policy {:op op :principal principal
                   :db (when store-id {:store-id store-id})
                   :payload payload})
          true))))

(defn authorize-remote
  "The gate for `kabel.remote/serve`, in the `kabel.authorize` shape.

   Datahike's own remote functions are asked for as the database operation
   they perform. Any other function the host registered on this process (its
   own domain operations, guarded the way it sees fit) is asked for as
   `{:op :invoke :fn-name … :db nil}`, so the built-in permissions allow it
   to server admins only and a custom `:authorize` decides for everyone else."
  [config]
  (fn [{:keys [principal fn-name arg-map]}]
    ;; Decided on a thread: the permission graph is a synchronous Datahike
    ;; query, and kabel asks this gate from inside a go block, where a
    ;; blocking call holds one of the dispatch pool's few threads. Since kabel
    ;; 0.3.134 a gate may answer with a channel.
    (async/thread
      (let [sym (remote-name fn-name)]
        (boolean
         (cond
           (remote-op sym arg-map)
           (allowed? config (remote-op sym arg-map) principal (remote-store-id sym arg-map) arg-map)

           ;; Nothing else under Datahike's own namespace is served; refuse any
           ;; spelling of it rather than asking the host about it.
           (= "datahike.kabel" (some-> sym namespace))
           false

           :else
           (and principal
                (if-let [policy (:authorize config)]
                  (policy {:op :invoke :fn-name sym :principal principal
                           :db nil :payload arg-map})
                  true))))))))

(defn authorize-sync
  "The gate for the sync middleware: subscribing to a store's topic reads the
   store; nobody publishes into the server."
  [config]
  (fn [{:keys [op principal topic]}]
    (async/thread
      (boolean
       (case op
         :subscribe (allowed? config :read principal (topic-store-id topic) nil)
         false)))))

(defn- reopen-databases!
  "A resolver can point outside the listener's file tree. The deployment
   lists the managed UUIDs to serve again after a restart."
  [config server {:keys [store store-ids]} connections resolver]
  (let [ids (if (:resolve-store config)
              store-ids
              (when (= :file (:backend store))
                (some->> (io/file (:path store)) .listFiles
                         (filter #(.isDirectory ^java.io.File %))
                         (keep #(parse-uuid (.getName ^java.io.File %))))))]
    (binding [*connections* connections]
      (doseq [store-id (distinct (seq ids))]
        (try
          ;; Reopen with the create-time settings of the store header -- read
          ;; and checked before anything else, no branch head is decoded
          ;; here -- and local access. The connect checks the header again.
          (let [store-config (dh-credentials/resolve-store resolver {:id store-id})
                store (ks/connect-store store-config {:sync? true})
                header (try (sh/read-header store {:sync? true})
                            (finally (ks/release-store store-config store {:sync? true})))
                _ (when-not header
                    (throw (ex-info "No store header; not a database this server can reopen."
                                    {:error :datahike.store/no-header :store-id store-id})))
                db-config (-> (:settings (sh/check-header! header))
                              (assoc :store store-config :writer {:backend :self}))
                ;; the rest of the database's configuration (e.g.
                ;; :allow-index-backfill?) from its branch head, read after the
                ;; header check and through the header's handlers
                conn (connector/connect db-config {connector/adopt-stored-config-key true})]
            (when-let [state (get config routes/report-bus-key)]
              (routes/register-report-listener! config state conn))
            (handlers/register-store-for-remote-access! store-id conn server)
            (log/info :datahike/kabel-database-reopened {:store-id store-id}))
          (catch Throwable t
            (log/warn :datahike/kabel-database-reopen-failed
                      {:store-id store-id :error-class (.getName (class t))})))))))

(defn- tls-handler [url peer-id host port tls]
  (ring-ws/create-ws-handler!
   S url peer-id (atom {}) (atom {})
   {:run-server (fn [handler {:keys [max-ws]}]
                  (let [server (jetty/run-jetty handler
                                                (merge tls {:host host :http? false :ssl? true
                                                            :ssl-port port :join? false
                                                            :ws-max-text-size max-ws
                                                            :ws-max-binary-size max-ws}))]
                    (fn [& _] (.stop server))))}))

(defn start!
  "Start the configured Kabel listener. Returns an owned peer resource or nil."
  [config]
  (when-let [{:keys [host port peer-id jwt tls] :as kabel}
             (:kabel (validate-config config))]
    (let [connections (or (get config routes/connections-key) *connections*)
          storage (storage-options config kabel)
          bus-state (get config routes/report-bus-key)
          url     (str (if tls "wss://" "ws://") host ":" port)
          handler (if tls
                    (tls-handler url peer-id host port tls)
                    (create-http-kit-handler! S url peer-id (atom {}) (atom {})
                                              {:server-opts {:ip host}}))
          server  (peer/server-peer
                   S handler peer-id
                   (comp (sync/server-middleware {:authorize (authorize-sync config)})
                         remote/middleware
                         (auth/auth-middleware {:validate {:jwt jwt}}))
                   cbor/datahike-cbor-middleware)
          served  (remote/serve server {:authorize (authorize-remote config)})]
      (handlers/register-global-handlers!
       server (assoc storage
                     :on-connect (when bus-state
                                   #(routes/register-report-listener! config bus-state %))
                     :on-report (when bus-state
                                  #(routes/publish-kabel-report! config bus-state %1 %2))
                     :on-delete (when bus-state #(routes/forget-database! config bus-state %))
                     ;; a go block carries its bindings across parks and the local
                     ;; writer onto its thread, so the request's resolver holds
                     ;; through the whole dispatch
                     :wrap-handler (let [run (routes/request-binding config)]
                                     (fn [handler]
                                       (fn [arg-map]
                                         (binding [*connections* connections]
                                           (run #(handler arg-map))))))))
      (reopen-databases! config server kabel connections (:resolve-store storage))
      (<?? S (peer/start server))
      (when-let [peer-ref (get config routes/kabel-peer-key)]
        (reset! peer-ref server))
      (log/info :datahike/kabel-server-started {:url url :peer-id peer-id})
      {:peer server :url url :peer-id peer-id :served served
       :route-peer-ref (get config routes/kabel-peer-key)})))

(defn stop! [resource]
  (when-let [server (:peer resource)]
    (try
      (when-let [peer-ref (:route-peer-ref resource)]
        (reset! peer-ref nil))
      (when-let [stop! (get-in resource [:served :stop!])] (stop!))
      (<?? S (peer/stop server))
      (finally
        (log/info :datahike/kabel-server-stopped {:peer-id (:peer-id resource)}))))
  nil)
