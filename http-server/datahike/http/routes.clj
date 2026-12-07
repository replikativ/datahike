(ns datahike.http.routes
  "Datahike's HTTP API as a Ring handler, for embedding.

   Everything the server serves is here — reitit route data built from
   `datahike.api.specification`, the muuntaja instance (edn, json, transit,
   CBOR), malli coercion, the writer routes — behind ONE composition unit,
   `handler`, that adds what the routes cannot do for themselves: authenticate
   before anything is decoded, cap the body, bind the connection registry for
   the whole request, and authorize each call. `datahike.http.server` is a thin
   main over it; an application with its own Ring stack mounts it under a
   `:prefix`, shares its databases through `:connections`, and lets its own
   auth in through `:validator`/`:authorize`. See doc/http-routes.md.

   The shape follows alekcz's `datahike.http.router` (#755): routes without a
   server, a mountable handler, a shared registry. What differs is that nothing
   is re-implemented — the route generation, formats and auth are the server's
   own, moved here, so the two cannot drift and CBOR (what the remote writer
   speaks) comes along."
  (:refer-clojure :exclude [read-string filter])
  (:require
   [datahike.http.stores :as stores]
   [datahike.query :as query]
   [datahike.query.resolve :as qr]
   [clojure.string :as str]
   [clojure.core.async :as async]
   [clojure.core.async.impl.protocols :as async-protocols]
   [datahike.connections :refer [*connections*]]
   [datahike.connector :as connector]
   [datahike.db.utils :as dbu]
   [datahike.store :as store]
   [datahike.credentials :as credentials]
   [konserve.protocols :as kp]
   [konserve.secret :as secret]
   [clojure.walk :as walk]
   [reitit.core :as reitit]
   [datahike.api.specification :refer [api-specification ->url]]
   [datahike.api.types :as types]
   [datahike.http.middleware :as middleware]
   [datahike.metrics :as metrics]
   [datahike.readers :refer [edn-readers]]
   [datahike.transit :as transit]
   [datahike.remote.cbor :as rcbor]
   [datahike.http.cbor :as cbor]
   [datahike.json :as json]
   [datahike.kabel.handlers :as kabel-handlers]
   [datahike.kabel.tx-broadcast :as tx-broadcast]
   [datahike.api :refer :all :as api]
   [datahike.writer]
   [reitit.ring :as ring]
   [reitit.coercion.malli]
   [malli.util :as mu]
   [reitit.swagger :as swagger]
   [reitit.ring.coercion :as coercion]
   [reitit.ring.middleware.muuntaja :as muuntaja]
   [reitit.ring.middleware.exception :as exception]
   [reitit.ring.middleware.multipart :as multipart]
   [reitit.ring.middleware.parameters :as parameters]
   [muuntaja.core :as m]
   [jsonista.core :as j]
   [replikativ.metrics :as registry]
   [replikativ.logging :as log]
   [ring.core.protocols :as protocols])
  (:import [datahike.datom Datom]
           [datahike.impl.entity Entity]
           [java.io OutputStreamWriter]
           [java.util.concurrent.locks ReentrantReadWriteLock]))

;; ---------------------------------------------------------------------------
;; Errors, secrets, authorization
;; ---------------------------------------------------------------------------

(def ^:private secret-keys
  "Config keys whose values must never leave the server in a diagnostic:
   konserve's store credential keys, and the server's own TLS passwords."
  (into kp/credential-keys #{:keystore-password :key-password :truststore-password}))

(defn- redact-encryptor-key
  "An encryptor's `:key` is too common a word for `secret-keys`: redact it by
   its place, as konserve strips it."
  [x]
  (if (and (map? (:encryptor x)) (contains? (:encryptor x) :key))
    (assoc-in x [:encryptor :key] "REDACTED")
    x))

(defn- redact-pg-users
  "The pg listener's `:users` maps login names to passwords: keep the names."
  [x]
  (if (and (map? x) (map? (get-in x [:pg-listener :users])))
    (update-in x [:pg-listener :users] #(into {} (map (fn [[user _]] [user "REDACTED"])) %))
    x))

(defn redact
  "`x` with secret-valued keys blanked, at any depth."
  [x]
  (cond
    (secret/credential? x) (secret/redact x)
    (instance? Datom x) (assoc x :v (redact (:v x)))
    (map? x) (into {} (map (fn [[k v]]
                             [(redact k) (if (or (secret-keys k)
                                                 (and (= :uri k) (secret/uri-userinfo? v)))
                                           "REDACTED"
                                           (redact v))]))
                     (-> x redact-pg-users redact-encryptor-key))
    (coll? x) (walk/walk redact identity x)
    :else x))

(defn error-response
  "The 500 body the clients decode into a throwable: message plus ex-data,
   with credentials redacted — a backend config in ex-data used to carry them
   straight to the caller."
  [e]
  {:status 500
   :body   {:msg (ex-message e) :ex-data (redact (ex-data e))}})

(declare store-refused)

(defn- query-timeout-response
  "503 means the service deliberately stopped work at its configured resource
   limit; unlike 504, no upstream gateway timed out. The request may be retried
   with a cheaper query."
  [e]
  {:status 503
   :body {:msg (ex-message e) :ex-data (redact (ex-data e))}})

(defn- throwable-response [e]
  (case (:type (ex-data e))
    (:datahike.http/store-refused ::credentials/ref-refused ::credentials/transport-refused
                                  ::credentials/store-mismatch) (store-refused e)
    :datahike/query-timeout (query-timeout-response e)
    (error-response e)))

(defn- store-refused
  "403 for a store the server's `:create-database` policy does not allow."
  [e]
  (metrics/http-rejected! :forbidden)
  {:status 403
   :body   {:msg (ex-message e) :ex-data (redact (ex-data e))}})

(defn forbidden
  "The 403 for `op` on `databases` (`[{:store-id :branch}]`, may be empty)."
  [op databases]
  (metrics/http-rejected! :forbidden)
  {:status 403
   :body   {:msg     (str "Forbidden: " (name op)
                          (when (seq databases)
                            (str " on " (str/join ", " (map (comp str :store-id) databases)))))
            :ex-data {:type :datahike.http/forbidden :op op :databases databases}}})

(declare store-config?)

(defn- config-of
  "The database config behind an argument: a config map, a DB (or a history,
   as-of, since or filtered view of one), a connection, or an entity."
  [x]
  (cond (instance? clojure.lang.IDeref x) (config-of @x)
        (instance? Entity x) (config-of (.-db ^Entity x))
        ;; A DB carries its konserve store under :store too, so :config first.
        (map? x) (cond (:config x)        (config-of (:config x))
                       (:origin-db x)     (config-of (:origin-db x))
                       (:unfiltered-db x) (config-of (:unfiltered-db x))
                       (store-config? (:store x)) x
                       :else              nil)
        :else nil))

(defn- store-config?
  "A Datahike store config, not an application's own `:store` attribute: a
   map naming a `:backend` and carrying the store's UUID."
  [store]
  (and (map? store)
       (keyword? (:backend store))
       (uuid? (datahike.store/store-identity store))))

(defn- database-of [x]
  (when-let [{:keys [store branch]} (config-of x)]
    (when (store-config? store)
      {:store-id (datahike.store/store-identity store) :branch (or branch :db)})))

(defn- descend?
  "Walk into collections that can carry a database — not into a DB's own
   internals, a datom, or bytes."
  [x]
  (and (coll? x) (nil? (database-of x)) (not (instance? Datom x))))

(defn databases
  "Every database `args` reaches, searched in full — a write's transaction
   data included, since a transaction function can be handed a connection or
   database value for another database and read it. Handles are what the wire
   formats decode them to (connections, DB values and their views, entities)
   plus config maps; the walk is linear in the size of the arguments, which
   the request already paid to decode."
  [args]
  (->> args
       (mapcat #(tree-seq descend? seq %))
       (keep database-of)
       distinct
       vec))

(defn- immutable-database-arguments?
  "True when `args` contains a database value and no connection or other
   database-bearing handle."
  [args]
  (let [values (mapcat #(tree-seq descend? seq %) args)]
    (and (some dbu/db? values)
         (not-any? #(or (connector/connection? %)
                        (instance? Entity %))
                   values))))

(defn authorize
  "The 403 for `op` with `args` under `config`'s `:authorize`, or nil when the
   call may proceed. `:authorize` is `(fn [{:keys [op principal db payload]}])`
   and is asked once per database the call reaches — every one must be
   allowed — or once with `:db nil` when it reaches none. Without `:authorize`
   every authenticated caller may do everything."
  [config request op args]
  (when-let [policy (:authorize config)]
    (let [dbs       (databases args)
          principal (:datahike/principal request)
          ask       (fn [db] (policy {:op op :principal principal :db db :payload args}))]
      (when-not (if (seq dbs) (every? ask dbs) (ask nil))
        (forbidden op dbs)))))

(defn route-op
  "What an API function does, for authorization: every GET is a `:read`, and
   so are the POSTs that only open, inspect or close; the rest write."
  [n referentially-transparent?]
  (cond referentially-transparent? :read
        ('#{create-database} n) :create
        ('#{delete-database delete-branch!} n) :delete
        ('#{connect release db database-exists? branches branch-as-db commit-as-db} n) :read
        ('#{gc-storage} n) :admin
        :else :transact))

;; ---------------------------------------------------------------------------
;; Connections the routes hold
;; ---------------------------------------------------------------------------

(defn- conn-id [cfg]
  [(datahike.store/store-identity (:store cfg)) (:branch cfg :db)])

(def kabel-peer-key
  "The internal config key holding the standalone server's live Kabel peer."
  ::kabel-peer)

(def connections-key
  "The internal config key holding the standalone server's connection registry."
  ::connections-registry)

(def report-bus-key
  "The internal config key holding the routes' change-stream state."
  ::report-bus)

(def ^:private report-listener-key ::report-bus)
(def ^:private subscriber-buffer-size 16)
(def ^:private heartbeat-ms 20000)

(deftype OverflowTrackingBuffer [delegate overflowed]
  async-protocols/UnblockingBuffer
  async-protocols/Buffer
  (full? [_] false)
  (remove! [_] (async-protocols/remove! delegate))
  (add!* [this item]
    ;; add!* runs under the channel mutex, so this observes the exact moment
    ;; the sliding buffer evicts an event rather than racing a consumer take.
    (when (>= (count delegate) subscriber-buffer-size)
      (reset! overflowed true))
    (async-protocols/add!* delegate item)
    this)
  (close-buf! [_] (async-protocols/close-buf! delegate))
  clojure.lang.Counted
  (count [_] (count delegate)))

(defn- db-head [store-id branch db]
  {:store-id store-id
   :branch branch
   :commit-id (get-in db [:meta :datahike/commit-id])
   :max-tx (:max-tx db)
   :max-eid (:max-eid db)})

(defn- thin-report [store-id branch report]
  (let [{:keys [db-after tempids tx-data]} report
        head (db-head store-id branch db-after)
        tx-data-count (count tx-data)]
    (cond-> (assoc head :tempids tempids)
      (<= tx-data-count 500) (assoc :tx-data tx-data)
      (> tx-data-count 500) (assoc :truncated true))))

(defn- enqueue!
  "Offer one event without making a transaction callback wait."
  [{:keys [channel] :as subscriber} event]
  (locking subscriber
    (async/offer! channel event)))

(defn- publish-report!
  [{:keys [subscribers heads]} config id report origin]
  (let [[store-id branch] id
        head (db-head store-id branch (:db-after report))]
    (locking subscribers
      ;; Head publication and subscriber registration use the same lock. A new
      ;; subscriber therefore sees either the old head and this report, or the
      ;; new head without this report, never both the new head and its report.
      (swap! heads assoc id head)
      (doseq [subscriber (get @subscribers id)]
        (enqueue! subscriber {:event :report
                              :data (thin-report store-id branch report)})))
    ;; The Kabel handler already published its report with the request id.
    (when (not= origin :kabel)
      (when-let [peer (some-> (get config kabel-peer-key) deref)]
        (tx-broadcast/publish-tx-report! peer store-id report nil)))))

(defn publish-kabel-report!
  "Publish one Kabel-originated report to SSE without broadcasting it again."
  [config state store-id report]
  (let [branch (get-in report [:db-after :config :branch] :db)]
    (publish-report! state config [store-id branch] report :kabel)))

(defn register-report-listener!
  "Install the report listener owned by `conn`'s presence in the shared
   registry. Repeated registration of the same connection is harmless."
  [config {:keys [listener-keys] :as state} conn]
  (let [id (conn-id (:config @conn))
        listener-key [report-listener-key listener-keys]]
    (locking listener-keys
      (when-not (contains? @listener-keys conn)
        (api/listen conn listener-key
                    (fn [report]
                      (try
                        (publish-report! state config id report :connection)
                        (catch Throwable error
                          (log/error :datahike/http-report-publish-failed
                                     (ex-message error)
                                     {:store-id (first id)
                                      :branch (second id)
                                      :error-class (.getName (class error))})))))
        (swap! listener-keys assoc conn {:id id :key listener-key})))
    conn))

(defn- detach-report-listeners!
  [{:keys [listener-keys]} pred]
  (let [removed (locking listener-keys
                  (let [found (into {} (clojure.core/filter
                                        (fn [[_ {:keys [id]}]] (pred id))
                                        @listener-keys))]
                    (swap! listener-keys #(apply dissoc % (keys found)))
                    found))]
    (doseq [[conn {:keys [key]}] removed]
      (try (api/unlisten conn key) (catch Exception _)))))

(defn- new-state
  "What the routes keep per handler: `leases`, per database — `:base`, whether
   the server holds its base lease, and `:api`, how many leases it has handed
   out through `connect` — a report bus, and a read-write lock that lets a
   delete wait for the calls pinned on the database it removes."
  [connections]
  {:leases (atom {})
   :lock (ReentrantReadWriteLock.)
   :connections connections
   :subscribers (atom {})
   :heads (atom {})
   :store-access (atom {})
   :listener-keys (atom {})})

(defn- access-key
  "Kept access belongs to one principal: whoever sent it. It serves only that
   principal's later requests, so a caller can redirect or downgrade no one
   but itself."
  [principal store-id]
  (when (:sub principal)
    ;; The issuer too: equal subjects from two trusted issuers are two
    ;; principals.
    [(select-keys principal [:iss :sub]) store-id]))

(defn- with-store-access
  "`config` with the access `principal` sent earlier for this database, if
   the server keeps some for it and the backend agrees."
  [{:keys [store-access]} principal config]
  (let [store-config (some->> (access-key principal (first (conn-id config))) (get @store-access))]
    (if (and store-config (= (:backend store-config) (get-in config [:store :backend])))
      (assoc config :store store-config)
      config)))

(defn- keep-access!
  "Keep the access `principal` sent with `cfg`, for its own later requests.
   After a connect, only when the connection it got uses exactly that access:
   connect reuses an open connection without opening the store again, so
   otherwise the access proves nothing and would replace working access."
  ([state principal cfg] (keep-access! state principal cfg nil))
  ([{:keys [store-access]} principal cfg conn]
   (when (and (credentials/protected-config? cfg)
              (or (nil? conn)
                  (let [theirs (:store (:config @conn))]
                    (and (= (credentials/access (:store cfg)) (credentials/access theirs))
                         (= (credentials/destination (:store cfg)) (credentials/destination theirs))))))
     (when-let [k (access-key principal (first (conn-id cfg)))]
       (swap! store-access assoc k (:store cfg))))))

(defn- forget-access!
  "Drop every principal's kept access for `store-id`."
  [{:keys [store-access]} store-id]
  (swap! store-access (fn [m] (into {} (remove (fn [[[_ id] _]] (= id store-id))) m))))

(defn- open-connection
  "A connection the registry holds on `branch` of `store-id`, or on any of
   its branches without one, or nil."
  ([state store-id] (open-connection state store-id nil))
  ([{:keys [connections]} store-id branch]
   (some (fn [[[id b] {:keys [conn]}]]
           (when (and conn (= id store-id) (or (nil? branch) (= b branch))) conn))
         (some-> connections deref))))

(defn- located-paths
  "The paths in a destination to locations only a credential holds."
  ([destination] (located-paths [] destination))
  ([path m]
   (into #{} (mapcat (fn [[k v]]
                       (cond (secret/credential? v) [(conj path k)]
                             (map? v) (located-paths (conj path k) v)))
                     m))))

(defn- without-legacy-markers
  "A stored store config without values older releases replaced by
   \"REDACTED\": they say nothing about where the store is."
  [store]
  (walk/postwalk (fn [x] (if (map? x) (into {} (remove (fn [[_ v]] (= "REDACTED" v))) x) x))
                 store))

(defn- known-destinations
  "What this server knows of where `store-id` is: its catalog entry
   (`:catalog`), an open connection (`:connection`), and the access any
   principal keeps (`:kept`, a list). A catalog entry never holds a location
   only a credential says, such as a JDBC URL."
  [config {:keys [store-access] :as state} store-id]
  {:catalog (when-let [stored-store (:datahike.http.system/stored-store config)]
              (some-> (stored-store store-id) without-legacy-markers credentials/destination))
   :connection (try
                 ;; No lease is held: a concurrent release may close it,
                 ;; which only means it says nothing.
                 (some-> (open-connection state store-id) deref :config :store credentials/destination)
                 (catch Exception _ nil))
   :kept (keep (fn [[[_ id] store]] (when (= id store-id) (credentials/destination store)))
               @store-access)})

(defn- same-destination?
  "Whether two destinations of one store id agree wherever both say
   something: a location only a credential holds is compared when both
   have it."
  [a b]
  (let [a' (credentials/without-located-secrets a)
        b' (credentials/without-located-secrets b)]
    (and (= a' b')
         (or (= a b) (= a a') (= b b')))))

(defn- names-location?
  "Whether a destination says more about its store than backend and id."
  [destination]
  (seq (dissoc destination :backend :id)))

(defn- check-destination!
  "Refuse a request that cannot be about the store this server knows by its
   id, so it cannot touch that store's catalog entry, connections or kept
   access: a different backend always, and a different location when the
   request names one. A request naming only backend and id is refused when
   a location is known and the caller's own kept access cannot supply it;
   with `reuse?` (connect, writer calls), an open connection, which such a
   call reuses, can. Otherwise opening it would fall back to the backend's
   default location."
  [config state principal cfg & {:keys [reuse?]}]
  (let [store-id (first (conn-id cfg))
        caller (credentials/destination (:store cfg))
        {:keys [catalog connection kept]} (known-destinations config state store-id)
        known (remove nil? (concat [catalog connection] kept))
        mismatch! #(throw (ex-info "This store id names a different store on this server."
                                   {:type ::credentials/store-mismatch
                                    :store-id store-id}))
        locates? (or (credentials/protected-config? cfg) (names-location? caller))]
    (doseq [d known]
      (when (not= (:backend d) (:backend caller)) (mismatch!))
      (when (and locates? (not (same-destination? d caller))) (mismatch!))
      ;; Leaving out a location the server knows only from a credential
      ;; would fall back to the backend's default.
      (when (and locates? (not (every? (located-paths caller) (located-paths d)))) (mismatch!)))
    (when (and (not locates?)
               (some names-location? known)
               (not (and reuse? (open-connection state store-id (second (conn-id cfg)))))
               (not (some->> (access-key principal store-id) (contains? @(:store-access state)))))
      (mismatch!))))

(defn- request-access
  "The config for one lifecycle request, once `check-destination!` passes:
   a caller that sent access uses it; one that did not gets its own kept
   access, if any."
  [config state principal cfg & {:keys [reuse?]}]
  (check-destination! config state principal cfg :reuse? reuse?)
  (if (credentials/protected-config? cfg)
    cfg
    (with-store-access state principal cfg)))

(defn- with-shared
  "Run `f` holding the read side of the lock, so no delete runs meanwhile."
  [{:keys [^ReentrantReadWriteLock lock]} f]
  (.lock (.readLock lock))
  (try (f)
       (finally (.unlock (.readLock lock)))))

(defn- request-config [server request operation config]
  (credentials/accept-config (dissoc config :remote-peer :writer)
                             {:operation operation
                              :encrypted? (= :https (:scheme request))
                              :authenticated? (::authenticated? request)}
                             (:allow-store-secret-ref server)))

(defn- with-connection
  "Run `f` with a connection to `cfg`'s database, pinned for the duration.

   Two leases are at work. This request's own — `api/connect` validates the
   config against the cached connection and counts one up, `api/release` in
   `finally` counts it back — which keeps a concurrent release from pulling
   the connection out from under the call. And the server's base lease, taken
   once per database so that the connection (and its writer) survives between
   requests instead of being rebuilt for each; `release-all!` drops it on
   shutdown, a delete drops it. The call holds the read side of the lock, so
   a delete (`with-exclusive`) waits for it."
  [cfg {:keys [leases ^ReentrantReadWriteLock lock] :as state} config principal f]
  (.lock (.readLock lock))
  (let [cfg (try
              ;; Under the lock: a delete cannot evict between the lookup
              ;; and the call.
              (request-access config state principal (credentials/wrap-config cfg) :reuse? true)
              (catch Throwable e
                (.unlock (.readLock lock))
                (throw e)))
        id (conn-id cfg)]
    (try
      (locking leases
        (when-not (and (get-in @leases [id :base]) (get-in @*connections* [id :conn]))
          (register-report-listener! config state (api/connect cfg))
          (swap! leases assoc-in [id :base] true)))
      (let [conn (register-report-listener! config state (api/connect cfg))]
        (try (f conn)
             (finally (api/release conn))))
      (catch Exception e
        (throw (credentials/store-error cfg e)))
      (finally (.unlock (.readLock lock))))))

(defn- with-exclusive
  "Run `f`, a deletion, once every pinned call has finished and none starts."
  [{:keys [^ReentrantReadWriteLock lock]} f]
  (.lock (.writeLock lock))
  (try (f)
       (finally (.unlock (.writeLock lock)))))

(defn- granted!
  "Count a lease handed out through `connect`."
  [config {:keys [leases] :as state} conn]
  (register-report-listener! config state conn)
  (swap! leases update-in [(conn-id (:config @conn)) :api] (fnil inc 0))
  conn)

(defn- give-back!
  "Release one lease `connect` handed out — and only such a lease: a caller
   releasing more often than it connected must not drain the host's or the
   server's own."
  [{:keys [leases]} conn]
  (when-let [id (try (conn-id (:config @conn)) (catch Exception _ nil))]
    ;; Check and decrement in one swap: two releases racing on the last
    ;; granted lease must not both succeed.
    (let [[before after] (swap-vals! leases
                                     (fn [m] (if (pos? (get-in m [id :api] 0))
                                               (update-in m [id :api] dec)
                                               m)))]
      (when (not= before after)
        (api/release conn)
        nil))))

(defn release-all!
  "Release every connection in the registry — the routes' and, if the host
   shared its atom, the host's own — for a process shutting down. Takes the
   connections atom or the handler `handler` returned."
  [handler-or-connections]
  (let [state (or (::state (meta handler-or-connections))
                  (when (and (map? handler-or-connections)
                             (:connections handler-or-connections))
                    handler-or-connections))
        connections (or (::connections (meta handler-or-connections))
                        (:connections state)
                        handler-or-connections)]
    (when state
      (detach-report-listeners! state (constantly true))
      (when-let [store-access (:store-access state)]
        (reset! store-access {})))
    (binding [*connections* connections]
      (doseq [[_ {:keys [conn]}] @connections]
        (when conn
          (try (api/release conn true) (catch Exception _)))))))

;; ---------------------------------------------------------------------------
;; Change stream
;; ---------------------------------------------------------------------------

(defn- parse-listen-uuid [value parameter]
  (try
    (java.util.UUID/fromString value)
    (catch Exception _
      (throw (ex-info (str parameter " must be a UUID")
                      {:type :datahike.http/invalid-listen-parameter
                       :parameter parameter
                       :value value})))))

(defn- write-sse! [^OutputStreamWriter writer {:keys [event data]}]
  (.write writer (str "event: " (name event) "\n"
                      "data: " (j/write-value-as-string data json/mapper) "\n\n"))
  (.flush writer))

(defn- remove-subscriber!
  [{:keys [subscribers]} id subscriber]
  (locking subscribers
    (swap! subscribers
           (fn [subscriptions]
             (let [remaining (disj (get subscriptions id #{}) subscriber)]
               (if (seq remaining)
                 (assoc subscriptions id remaining)
                 (dissoc subscriptions id)))))
    (async/close! (:channel subscriber))))

(defn- coalesced-event!
  "Replace queued reports with one current head after the sliding buffer drops."
  [{:keys [heads]} id {:keys [channel overflowed] :as subscriber}]
  (locking subscriber
    (when @overflowed
      (reset! overflowed false)
      (loop []
        (when (async/poll! channel)
          (recur)))
      {:event :coalesced :data (get @heads id)})))

(defn- stream-body [state id subscriber]
  (reify protocols/StreamableResponseBody
    (write-body-to-stream [_ _ output-stream]
      (let [writer (OutputStreamWriter. output-stream "UTF-8")]
        (try
          ;; Commit the response headers even when `since` is current and the
          ;; first event is therefore still in the future.
          (.flush writer)
          (loop [heartbeat (async/timeout heartbeat-ms)]
            (let [[event port] (async/alts!! [(:channel subscriber) heartbeat])]
              (cond
                (= port heartbeat)
                (do (.write writer ": heartbeat\n\n")
                    (.flush writer)
                    (recur (async/timeout heartbeat-ms)))

                (nil? event)
                nil

                :else
                (let [event (or (coalesced-event! state id subscriber) event)]
                  (write-sse! writer event)
                  (when-not (= :deleted (:event event))
                    ;; Keep the one outstanding heartbeat deadline. Busy
                    ;; streams do not accumulate abandoned timeout channels.
                    (recur heartbeat))))))
          (catch java.io.IOException _)
          (finally
            (remove-subscriber! state id subscriber)
            (try (.close writer) (catch java.io.IOException _))))))))

(defn- listen-handler
  [config {:keys [connections subscribers heads] :as state}]
  (fn [request]
    (try
      (let [query (:query-params request)
            store-id (some-> (get query "store") (parse-listen-uuid "store"))
            branch (some-> (get query "branch") (str/replace-first #"^:" "") keyword)
            branch (or branch :db)
            since (some-> (get query "since") (parse-listen-uuid "since"))
            id [store-id branch]
            authorization-config {:store {:backend :listen :id store-id}
                                  :branch branch}]
        (when-not store-id
          (throw (ex-info "store is required"
                          {:type :datahike.http/invalid-listen-parameter
                           :parameter "store"})))
        (or (authorize config request :read [authorization-config])
            (if-let [conn (get-in @connections [id :conn])]
              (let [overflowed (atom false)
                    buffer (OverflowTrackingBuffer.
                            (async/sliding-buffer subscriber-buffer-size)
                            overflowed)
                    subscriber {:channel (async/chan buffer)
                                :overflowed overflowed}]
                (locking subscribers
                  (register-report-listener! config state conn)
                  (let [head (db-head store-id branch @conn)]
                    (swap! heads assoc id head)
                    (when (not= since (:commit-id head))
                      (enqueue! subscriber {:event :resync :data head}))
                    (swap! subscribers update id (fnil conj #{}) subscriber)))
                {:status 200
                 :headers {"Content-Type" "text/event-stream; charset=utf-8"
                           "Cache-Control" "no-cache"}
                 :body (stream-body state id subscriber)})
              {:status 404
               :body {:msg "Database is not connected"
                      :ex-data {:type :datahike.http/not-connected
                                :databases [{:store-id store-id :branch branch}]}}})))
      (catch Exception e
        (error-response e)))))

(defn- delete-subscribers!
  "Send the terminal deletion event and close streams selected by `pred`."
  [{:keys [subscribers heads]} pred]
  (let [removed (locking subscribers
                  (let [selected (fn [entries]
                                   (clojure.core/filter pred (keys entries)))
                        found (select-keys @subscribers (selected @subscribers))]
                    (swap! subscribers #(apply dissoc % (keys found)))
                    (swap! heads #(apply dissoc % (selected %)))
                    found))]
    (doseq [[[store-id branch] subscriptions] removed
            {:keys [channel overflowed] :as subscriber} subscriptions]
      (locking subscriber
        (reset! overflowed false)
        (loop []
          (when (async/poll! channel)
            (recur)))
        (async/offer! channel {:event :deleted
                               :data {:store-id store-id :branch branch}})
        (async/close! channel)))))

(defn forget-database!
  "Remove a store, or one branch, from every transport-owned registry.
   The caller performs the physical database/branch deletion."
  ([config state store-id]
   (forget-database! config state store-id nil))
  ([config {:keys [connections leases] :as state} store-id branch]
   (with-exclusive
     state
     (fn []
       (let [matches? (if branch
                        #(= [store-id branch] %)
                        #(= store-id (first %)))
             conns (keep (fn [[id {:keys [conn]}]]
                           (when (and conn (matches? id)) conn))
                         @connections)
             peer (some-> (get config kabel-peer-key) deref)]
         (delete-subscribers! state matches?)
         ;; Kabel's teardown runs before its physical delete; dropping kept
         ;; access now costs a failed delete a resend of credentials, while
         ;; keeping it would refuse a new store under the id.
         (when-not branch
           (forget-access! state store-id))
         (swap! leases (fn [entries]
                         (reduce (fn [result id]
                                   (if (matches? id) (dissoc result id) result))
                                 entries (keys entries))))
         (detach-report-listeners! state matches?)
         (if branch
           (kabel-handlers/unregister-connection-for-store! store-id branch)
           (if peer
             (kabel-handlers/unregister-store-for-remote-access! store-id peer)
             (kabel-handlers/unregister-connection-for-store! store-id)))
         (binding [*connections* connections]
           (doseq [conn conns]
             (try (api/release conn true) (catch Exception _))))
         nil)))))

;; ---------------------------------------------------------------------------
;; The API routes
;; ---------------------------------------------------------------------------

(defn- generic-handler [config state op referentially-transparent? f]
  (fn [request]
    (try
      (let [{{body :body} :parameters
             :keys [headers params]
             method :request-method} request]
        (log/trace :datahike/http-handler-request {:handler f :op op})
        (or (authorize config request op
                       (if (and (::credential-operation request) (map? (first body)))
                         (cons (-> (first body) (dissoc ::credentials/store) credentials/wrap-config)
                               (rest body))
                         body))
            (let [ret-body
                  (cond (= f #'api/create-database)
                        (with-exclusive state
                          (fn []
                            (let [incoming (request-config config request (::credential-operation request) (first body))
                                  requested (stores/assign (:create-database config) incoming)
                                  principal (:datahike/principal request)]
                              (check-destination! config state principal requested)
                              (try
                                (when-let [prepare! (:datahike.http.system/prepare-register! config)]
                                  (prepare! requested principal))
                                (let [created (apply f requested (rest body))
                                      protected? (credentials/protected-config? created)]
                                  (when protected?
                                    (keep-access! state principal created))
                                  (when-let [register! (:datahike.http.system/register! config)]
                                    (register! created principal))
                                  ;; The server applied `:initial-tx`; a caller
                                  ;; that sees it in the reply would apply it again.
                                  (dissoc (if protected? (credentials/without-access created) created)
                                          :initial-tx))
                                (catch Exception e
                                  (throw (credentials/store-error requested e)))))))

                        (= f #'api/delete-database)
                        (with-exclusive state
                          (fn []
                            (let [requested (request-config config request (::credential-operation request) (first body))
                                  principal (:datahike/principal request)
                                  cfg       (request-access config state principal requested)
                                  id        (first (conn-id cfg))]
                              (try
                                (when-let [prepare! (:datahike.http.system/prepare-delete! config)]
                                  (prepare! cfg principal))
                                (let [result (try
                                               (apply f cfg (rest body))
                                               (catch Throwable e
                                                 (when-let [cancel! (:datahike.http.system/cancel-delete! config)]
                                                   (try
                                                     (cancel! cfg principal)
                                                     (catch Throwable cleanup-error
                                                       (log/error :datahike/catalog-delete-rollback-failed
                                                                  {:error-class (.getName (class cleanup-error))}))))
                                                 (throw e)))]
                                  (forget-access! state id)
                                  (when-let [deleted! (:datahike.http.system/delete! config)]
                                    (deleted! cfg principal))
                                  (forget-database! config state id)
                                  result)
                                (catch Exception e
                                  (throw (credentials/store-error cfg e)))))))

                        (= f #'api/connect)
                        (with-shared state
                          (fn []
                            (let [requested (request-config config request (::credential-operation request) (first body))
                                  principal (:datahike/principal request)
                                  cfg (request-access config state principal requested :reuse? true)]
                              (try
                                (let [conn (granted! config state (apply f cfg (rest body)))]
                                  ;; The caller's access serves only the
                                  ;; caller; it is kept once the connection
                                  ;; shows it is the access in use.
                                  (keep-access! state principal cfg conn)
                                  conn)
                                (catch Exception e
                                  (throw (credentials/store-error cfg e)))))))

                        ;; An existence check keeps no access.
                        (= f #'api/database-exists?)
                        (let [cfg (request-access config state (:datahike/principal request)
                                                  (request-config config request (::credential-operation request) (first body)))]
                          (try
                            (apply f cfg (rest body))
                            (catch Exception e
                              (throw (credentials/store-error cfg e)))))

                        ;; One caller releases one lease of its own.
                        ;; `release-all?` would close a connection the host
                        ;; and other callers share.
                        (= f #'api/release)
                        (give-back! state (first body))

                        (= f #'api/delete-branch!)
                        (let [conn (first body)
                              id [(first (conn-id (:config @conn))) (second body)]
                              result (apply f body)]
                          (forget-database! config state (first id) (second id))
                          result)

                        ;; The public bulk loader is asynchronous locally, but
                        ;; an HTTP response must contain its completed report.
                        (= f #'api/load-entities)
                        @(apply f body)

                        :else
                        (apply f body))]
              (merge
               {:status 200
                :body
                (when-not (headers "no-return-value")
                  ret-body)}
               (when (and (= method :get)
                          (or (get params "args-id") (get params "args"))
                          (get-in config [:cache :get :max-age]))
                 {:headers
                  {"Cache-Control"
                   (str (when (:dev-mode config) "public, ")
                        (if (and referentially-transparent?
                                 (immutable-database-arguments? body))
                          "max-age=31536000, immutable"
                          (str "max-age=" (get-in config [:cache :get :max-age]))))}})))))
      (catch Exception e
        (throwable-response e)))))

(declare create-routes)

(defn- extract-first-sentence [doc]
  (str (first (str/split doc #"\.\s")) "."))

(defn- has-cat-operators?
  "Check if args list contains :cat-specific operators like [:* ...], [:+ ...], [:alt ...], etc.
   These operators are only valid in :cat schemas, not in :tuple schemas."
  [args]
  (some #(and (vector? %) (#{:* :+ :? :alt :altn} (first %))) args))

(defn- extract-input-schema
  "Extract input schema from malli function schema for HTTP body validation.
   Converts [:=> [:cat Type1 Type2] ret] to [:tuple Type1 Type2]
   or [:function [:=> [:cat T1] ret] [:=> [:cat T1 T2] ret]] to [:or [:tuple T1] [:tuple T1 T2]]

   The HTTP body is a tuple/vector of arguments that matches the function signature.
   For zero-arity functions, we use [:= []] to match an empty vector.
   For functions with :cat operators ([:* ...], [:alt ...], etc), we use [:sequential :any]
   since tuples can't express these dynamic patterns."
  [schema]
  (cond
    ;; Multi-arity: [:function [:=> [:cat ...] ret] ...]
    (and (vector? schema) (= :function (first schema)))
    (let [input-schemas (for [arity-schema (rest schema)
                              :when (and (vector? arity-schema)
                                         (= :=> (first arity-schema)))
                              :let [[_ input-schema _] arity-schema
                                    args (when (and (vector? input-schema)
                                                    (= :cat (first input-schema)))
                                           (rest input-schema))]]
                          (cond
                            (not (seq args)) [:= []]  ;; Zero-arity
                            (has-cat-operators? args) [:sequential :any]  ;; Has :cat operators - can't use tuple
                            :else (vec (cons :tuple args))))]  ;; Fixed arity
      (if (> (count input-schemas) 1)
        (vec (cons :or input-schemas))
        (first input-schemas)))

    ;; Single arity: [:=> [:cat Type1 Type2] ret]
    (and (vector? schema) (= :=> (first schema)))
    (let [[_ input-schema _] schema]
      (if (and (vector? input-schema) (= :cat (first input-schema)))
        (let [args (rest input-schema)]
          (cond
            (not (seq args)) [:= []]  ;; Zero-arity
            (has-cat-operators? args) [:sequential :any]  ;; Has :cat operators
            :else (vec (cons :tuple args))))  ;; Fixed arity
        [:sequential :any]))

    ;; Fallback
    :else [:sequential :any]))

;; One registry per process, not per request: building it walks every handler
;; and the result is immutable.
(def ^:private cbor-registry (rcbor/server-registry))

(def ^:private muuntaja-with-opts
  (m/create
   (-> m/default-options
       ;; `application/cbor` is an addition, not a replacement — it takes its
       ;; place beside edn/json/transit and is reached only when a client asks
       ;; for it by Accept or Content-Type. The format carries its own codec
       ;; options, so there is no second place for them to drift from.
       (assoc-in [:formats "application/cbor"] (cbor/cbor-format cbor-registry))
       (assoc-in [:formats "application/edn" :decoder-opts]
                 {:readers edn-readers})
       (assoc-in [:formats "application/json" :decoder-opts]
                 json/mapper-opts)
       (assoc-in [:formats "application/json" :encoder-opts]
                 json/mapper-opts)
       (assoc-in [:formats "application/transit+json" :decoder-opts]
                 {:handlers transit/read-handlers})
       (assoc-in [:formats "application/transit+json" :encoder-opts]
                 {:handlers transit/write-handlers}))))

(def ^:private url-args-formats
  {"cbor"    "application/cbor"
   "transit" "application/transit+json"
   "edn"     "application/edn"
   "json"    "application/json"})

(defn- url-args-middleware
  "A GET may carry its arguments in the URL: `args` is the argument vector,
   encoded in the format `f` names (`cbor` by default) and base64url'd. A
   browser cannot send a GET with a body, and a URL is what an HTTP cache
   keys on, so this is how a browser client gets a cached read. Decoded into
   `:body-params`, where the body would have landed, so coercion and the
   handler see no difference."
  [muuntaja-with-opts]
  (fn [handler]
    (fn [request]
      (if-let [encoded (and (= :get (:request-method request))
                            (get-in request [:query-params "args"]))]
        (let [format (get url-args-formats (get-in request [:query-params "f"] "cbor"))]
          (when-not format
            (throw (ex-info "Unknown args format" {:type :datahike.http/bad-request
                                                   :f (get-in request [:query-params "f"])})))
          (handler (assoc request :body-params
                          (m/decode muuntaja-with-opts format
                                    (java.io.ByteArrayInputStream.
                                     (.decode (java.util.Base64/getUrlDecoder) ^String encoded))))))
        (handler request)))))

(defn- default-route-opts [muuntaja-with-opts]
  {:data      {:coercion   (reitit.coercion.malli/create
                            {:compile mu/closed-schema
                             :strip-extra-keys true
                             :default-values true
                             :options {:registry types/registry}})
               :muuntaja   muuntaja-with-opts
               :middleware [swagger/swagger-feature
                            parameters/parameters-middleware
                            muuntaja/format-negotiate-middleware
                            muuntaja/format-response-middleware
                            exception/exception-middleware
                            muuntaja/format-request-middleware
                            (url-args-middleware muuntaja-with-opts)
                            (middleware/encode-plain-value muuntaja-with-opts)
                            middleware/support-embedded-edn-in-json
                            coercion/coerce-response-middleware
                            coercion/coerce-request-middleware
                            multipart/multipart-middleware
                            middleware/patch-swagger-json]}})

;; This code expands and evals the server route construction given the
;; API specification.
(eval
 `(defn- ~'create-routes [~'config ~'state]
    ~(vec
      (for [[n {:keys [args doc supports-remote? referentially-transparent?]}] api-specification
            :when supports-remote?]
        (let [route {:operationId (str n)
                     :metric-op   (route-op n referentially-transparent?)
                     :summary     (extract-first-sentence doc)
                     :description doc
                     :parameters  {:body (extract-input-schema args)}
                     :handler     `(generic-handler ~'config ~'state ~(route-op n referentially-transparent?) ~referentially-transparent? ~(resolve n))}]
          `[~(str "/" (->url n))
            ;; A read is a GET, cached by its URL: the arguments travel in the
            ;; `args` parameter (`url-args-middleware`) or, for a client that
            ;; can, in the body. It answers POST as well, for arguments too
            ;; large for a URL; that path carries no cache headers.
            ~(if referentially-transparent?
               {:swagger {:tags ["API"]} :get route :post (assoc route :no-doc true)}
               {:swagger {:tags ["API"]} :post route})])))))

(defn- internal-writer-routes
  "What a `:datahike-server` writer posts to; `state` as in `new-state`."
  [config state]
  [["/delete-database-writer"
    {:post {:parameters  {:body [:sequential :any]},
            :metric-op   :delete
            :summary     "Internal endpoint. DO NOT USE!"
            :no-doc      true
            :handler     (generic-handler config state :delete false #'api/delete-database)
            :operationId "delete-database"},
     :swagger {:tags ["Internal"]}}]
   ["/create-database-writer"
    {:post {:parameters  {:body [:sequential :any]},
            :metric-op   :create
            :summary     "Internal endpoint. DO NOT USE!"
            :no-doc      true
            :handler     (generic-handler config state :create false #'api/create-database)
            :operationId "create-database"},
     :swagger {:tags ["Internal"]}}]
   ["/transact!-writer"
    {:post {:parameters  {:body [:sequential :any]},
            :metric-op   :transact
            :summary     "Internal endpoint. DO NOT USE!"
            :no-doc      true
            :handler     (fn [{{:keys [body]} :parameters :as request}]
                           (let [cfg (request-config config request nil (first body))]
                             (or (authorize config request :transact (cons cfg (rest body)))
                                 (try
                                   {:status 200
                                    :body   (with-connection cfg state config (:datahike/principal request)
                                              (fn [conn] @(apply datahike.writer/transact! conn (rest body))))}
                                   (catch Exception e
                                     (throwable-response e))))))
            :operationId "transact"},
     :swagger {:tags ["Internal"]}}]])

(defn- credential-lifecycle-routes [config state]
  ;; Separate paths make older servers reject the request before decoding its
  ;; contents. An old create handler can persist unknown fields on a config.
  (mapv (fn [[op operation f endpoint]]
          (let [handler (generic-handler config state op false f)]
            [(str "/" endpoint "-credentials")
             {:post {:parameters {:body [:sequential :any]}
                     :metric-op op
                     :no-doc true
                     :handler #(handler (assoc % ::credential-operation operation))}}]))
        [[:create :create-database #'api/create-database "create-database"]
         [:delete :delete-database #'api/delete-database "delete-database"]
         [:read :connect-database #'api/connect "connect"]
         [:read :connect-database #'api/database-exists? "database-exists"]]))

;; ---------------------------------------------------------------------------
;; The embeddable surface
;; ---------------------------------------------------------------------------

(defn- normalize-prefix
  "\"/datahike/\" and \"datahike\" mean \"/datahike\"; \"\" and \"/\" mean none."
  [prefix]
  (let [p (str/replace (str prefix) #"^/*|/*$" "")]
    (when (seq p) (str "/" p))))

(defn- router
  [config {:keys [prefix extra-routes state]}]
  (let [routes (vec (concat extra-routes
                            [["/listen"
                              {:muuntaja nil
                               :coercion nil
                               :get {:metric-op :read
                                     :summary "Listen for committed changes."
                                     :handler (listen-handler config state)}}]]
                            (create-routes config state)
                            (internal-writer-routes config state)
                            (credential-lifecycle-routes config state)))]
    (ring/router (if-let [p (normalize-prefix prefix)] [p routes] routes)
                 (default-route-opts muuntaja-with-opts))))

(def default-max-body-bytes (* 64 1024 1024))

(defn- read-body
  "The whole body as bytes, or `::too-large` past `limit` — read up front, so
   no decoder ever sees an unbounded stream and a body that a decoder would
   read only the first form of is still measured in full."
  [^java.io.InputStream in ^long limit]
  (let [out (java.io.ByteArrayOutputStream.)
        buf (byte-array 8192)]
    (loop [total 0]
      (let [n (.read in buf)]
        (cond (neg? n)             (.toByteArray out)
              (> (+ total n) limit) ::too-large
              :else                (do (.write out buf 0 n)
                                       (recur (+ total n))))))))

(def ^:private too-large {:status 413 :body "Request body too large"})

(defn- wrap-api
  "Everything a Datahike API request needs around the router's handler, in
   the order that matters:

   1. The gate, before ANY decoding. A request the router does not route, or
      routes but not for that method (an OPTIONS preflight, a wrong method),
      is handed on untouched — the host's, CORS, swagger-ui, 404, 405. For a
      routed one: the body is read in full and capped at `:max-body-bytes`
      (default 64 MiB), public route or not, so no decoder sees an unbounded
      stream; then, unless the route is `:public? true` (`/swagger.json`),
      the caller must authenticate — `:token`, `:validator`, `:dev-mode`,
      `:auth :upstream`, see `middleware/validators` — or gets 401 with
      nothing parsed. The principal is on the request as
      `:datahike/principal` for the route's authorization.
   2. The registry. `*connections*` is bound to `connections` for the WHOLE
      request, decoding included, so every route — `connect`, `q`, `release`,
      a database handle inside a body — resolves the same connection a host
      holds under that atom."
  [ring-handler rtr config connections]
  (let [max-bytes  (or (:max-body-bytes config) default-max-body-bytes)
        validators (middleware/validators config)]
    (fn [request]
      (binding [*connections* connections]
        (let [method     (:request-method request)
              match      (reitit/match-by-path rtr (:uri request))
              matched?   (and match (contains? (:data match) method))
              metric-op  (get-in match [:data method :metric-op])
              started    (when metric-op (registry/timer))
              response
              (if-not matched?
                (ring-handler request)
                (let [body (when (:body request) (read-body (:body request) max-bytes))
                      ;; Buffered before anyone reads it: a validator that looks
                      ;; at the body (a signed request, say) gets its own copy and
                      ;; the route still gets the whole thing.
                      buffered  (fn [] (cond-> request body (assoc :body (java.io.ByteArrayInputStream. body))))
                      principal (when-not (= ::too-large body)
                                  (middleware/authenticate validators (buffered)))]
                  (cond
                    (> (or (some-> (get-in request [:headers "content-length"]) parse-long) 0) max-bytes)
                    (do (metrics/http-rejected! :too-large) too-large)

                    (= ::too-large body)
                    (do (metrics/http-rejected! :too-large) too-large)

                    (and (not (get-in match [:data :public?])) (nil? principal))
                    (do (metrics/http-rejected! :unauthorized)
                        {:status 401 :body "Not authorized"})

                    :else
                    (ring-handler (assoc (buffered)
                                         :datahike/principal principal
                                         ::authenticated? (boolean
                                                           (and principal
                                                                (not (:dev-mode config))
                                                                (or (not= :upstream (:auth config))
                                                                    (:datahike/principal request)))))))))]
          (when started
            (metrics/http-request! metric-op (:status response) started))
          response)))))

(defn query-function-binding
  "How client input is evaluated: `(fn [thunk])` running `thunk` under the
   query function resolver `config` asks for. Queries, aggregates, attribute
   and entity predicates in what a client sends resolve symbols only to the
   curated safe functions, the read-only Datahike functions and what the
   process registered with `datahike.query.resolve/register-fn!`; the
   binding is carried onto the writer thread by the local writer, so
   transactions are covered too. `:query-functions :permissive` evaluates
   client input with the process's own resolver, which on the JVM reaches
   every function on the classpath, `load-string` included; it is for a
   server that trusts all of its clients and is logged as a warning."
  [{:keys [query-functions] :or {query-functions :safe}}]
  (case query-functions
    :safe (fn [thunk] (binding [qr/*symbol-resolver* qr/safe-symbol-resolver] (thunk)))
    :permissive (do (log/warn :datahike/query-functions
                              {:mode :permissive
                               :warning "clients may call any function on the classpath, load-string included"})
                    (fn [thunk] (thunk)))
    (throw (ex-info ":query-functions must be :safe or :permissive"
                    {:type :datahike.http/invalid-config :query-functions query-functions}))))

(defn request-binding
  "How each HTTP request or Kabel dispatch runs: under the configured query
   function resolver and a query deadline. `:query-timeout-ms` defaults to
   30000; an explicit false or nil disables the server cap."
  [config]
  (let [run (query-function-binding config)
        timeout-ms (if (contains? config :query-timeout-ms)
                     (:query-timeout-ms config)
                     30000)]
    (when-not (or (nil? timeout-ms) (false? timeout-ms)
                  (and (integer? timeout-ms) (<= 0 timeout-ms)))
      (throw (ex-info ":query-timeout-ms must be false, nil, or a nonnegative integer"
                      {:type :datahike.http/invalid-config
                       :query-timeout-ms timeout-ms})))
    (fn [thunk]
      (binding [query/*query-timeout-ms* (when timeout-ms timeout-ms)]
        (run thunk)))))

(defn- wrap-query-functions
  "Run every request under `config`'s query resolver and deadline."
  [handler config]
  (let [run (request-binding config)]
    (fn [request] (run #(handler request)))))

(defn handler
  "A Ring handler serving Datahike's HTTP API, for mounting in a host app.

     (routes/handler {:token \"…\"} {:prefix \"/datahike\" :connections conns})

   `config` is the server config: `:token`, `:validator`, `:dev-mode`,
   `:auth :upstream`, `:authorize`, `:max-body-bytes`. Options:

   - `:prefix` — the path every route lives under; normalized.
   - `:connections` — the registry, an atom; a fresh one by default. Pass
     your own to share databases with the host: the host's
     `(binding [*connections* conns] (d/connect cfg))` and a client's
     `/connect` then resolve the identical connection. Deletion through the
     API invalidates every connection to that database, the host's included.
   - `:extra-routes` — your reitit routes on the same router, under the
     prefix, behind the gate unless marked `:public? true`.
   - `:default-handler` — what answers a request the router does not match;
     reitit's default 404 unless given (the server puts swagger-ui here).

   `:create-database` restricts what a client may create (see
   `datahike.http.stores`): `{:backends #{…}}` allows only those backends,
   `{:store {:backend :file :path root}}` makes the server choose the store
   below its own root. Without it any store configuration is accepted.

   Every request runs under the query function resolver `config` asks for
   (`:query-functions`, `:safe` by default; see `query-function-binding`),
   so what a client sends never resolves symbols the host did not allow,
   while the host's own queries are untouched. Queries are capped by
   `:query-timeout-ms` (30000 by default); false or nil disables the cap.

   The returned fn carries the atom as metadata; `(release-all! handler)`
   releases what the routes opened when the host shuts down."
  ([config] (handler config {}))
  ([config {:keys [connections default-handler] :as opts}]
   (if (stores/validate-policy (:create-database config))
     (log/info :datahike/create-database-policy (select-keys (:create-database config) [:backends :store]))
     (log/info :datahike/create-database-policy
               {:policy :unrestricted
                :note "clients with :create may name any store configuration; set :create-database to restrict"}))
   (let [connections (or connections (atom {}))
         state       (new-state connections)
         rtr         (router config (assoc opts :state state))
         h           (-> (wrap-api (ring/ring-handler rtr (or default-handler (ring/create-default-handler)))
                                   rtr config connections)
                         (wrap-query-functions config))]
     (with-meta h {::connections connections ::state state}))))
