(ns ^:no-doc datahike.kabel.handlers
  "Server-side handlers for remote datahike operations via kabel.

   This namespace provides GLOBAL handlers that are registered with kabel.remote
   to handle remote transaction requests. The handlers look up the local
   connection by store-id and branch and forward operations to its writer.

   Design:
   - Global dispatch, create, and delete operations
   - Store-id and branch are passed in the request payload, not in the handler name
   - The store-registry maps [store-id branch] -> {:conn connection :peer peer-atom}

   Usage (server-side):
   ```clojure
   ;; Register global handlers once at startup
   (register-global-handlers! peer)

   ;; Register a database for remote access
   (register-store-for-remote-access! store-id conn peer)

   ;; Now clients can send transactions to this store via KabelWriter
   ```"
  (:require [datahike.credentials :as credentials]
            [datahike.api :as d]
            [datahike.constants :as c]
            #?(:cljs [datahike.db :refer [TxReport]])
            [datahike.store :as ds]
            [datahike.store-header :as sh]
            [datahike.writer :as writer]
            [datahike.writing :as w]
            [kabel.remote :as remote]
            [datahike.kabel.tx-broadcast :as tx-broadcast]
            [konserve-sync.core :as sync]
            ;; datahike's own walker — follows :db.type/store-ref values so referenced
            ;; blobs replicate, unlike konserve-sync's index-only walker.
            [datahike.kabel.walker :as dh-walker]
            [kabel.peer :as peer]
            #?(:clj [superv.async :refer [go-try S <?]]
               :cljs [superv.async :refer [<?] :refer-macros [go-try]])
            #?(:clj [clojure.core.async :as async :refer [go <! put!]]
               :cljs [clojure.core.async :refer [put!] :include-macros true])
            #?(:clj [replikativ.logging :as log]
               :cljs [replikativ.logging :as log :include-macros true]))
  #?(:cljs (:require-macros [clojure.core.async.macros :refer [go]]))
  #?(:clj (:import [datahike.db TxReport])))

;; =============================================================================
;; Connection Registry
;; =============================================================================

;; Registry mapping [store-id branch] -> {:conn connection :peer peer-atom}.
;; A store can have several independently advancing branch heads; using only
;; store-id here can route a fork write to the trunk writer and leave its client
;; waiting forever for a watermark that never appears on the subscribed branch.
;; Populated when stores are registered for remote access
(defonce store-registry (atom {}))

(defn- registry-key [store-id branch]
  [store-id (or branch c/main-branch)])

(defn- connection-branch [conn]
  (or (some-> conn :wrapped-atom deref :config :branch) c/main-branch))

(defn register-connection-for-store!
  "Register a connection for a store-id and branch.

   Parameters:
   - store-id: UUID identifying the store
   - conn: The datahike connection
   - peer: The kabel peer atom (for tx-report publishing)"
  ([store-id conn peer]
   (register-connection-for-store! store-id (connection-branch conn) conn peer))
  ([store-id branch conn peer]
   (swap! store-registry assoc (registry-key store-id branch)
          {:conn conn :peer peer})))

(defn unregister-connection-for-store!
  "Unregister one branch, or every registered branch for a store-id."
  ([store-id]
   (swap! store-registry
          (fn [registry]
            (into {} (remove (fn [[[registered-store-id _] _]]
                               (= store-id registered-store-id)))
                  registry))))
  ([store-id branch]
   (swap! store-registry dissoc (registry-key store-id branch))))

(defn get-connection-for-store
  "Get the connection for a store-id and branch, or nil if not registered."
  ([store-id] (get-connection-for-store store-id c/main-branch))
  ([store-id branch]
   (get-in @store-registry [(registry-key store-id branch) :conn])))

(defn get-peer-for-store
  "Get the peer for a store-id and branch, or nil if not registered."
  ([store-id] (get-peer-for-store store-id c/main-branch))
  ([store-id branch]
   (get-in @store-registry [(registry-key store-id branch) :peer])))

(defn- store-registrations [store-id]
  (keep (fn [[[registered-store-id _] registration]]
          (when (= store-id registered-store-id) registration))
        @store-registry))

;; =============================================================================
;; Global Dispatch Handler
;; =============================================================================

(defn- dispatch-handler
  [{:keys [store-id branch arg-map request-id]
    :or {branch c/main-branch}}
   on-report]
  #_{:clj-kondo/ignore [:unresolved-symbol]}
  (go-try S
          ;; The request id is echoed to every tx-report subscriber; a client
          ;; does not get to choose its shape. (Older callers omit it.)
          (when (and (some? request-id) (not (uuid? request-id)))
            (throw (ex-info "request-id must be a UUID"
                            {:type :datahike.kabel/invalid-request-id})))
          (log/trace "Global dispatch handler" {:store-id store-id
                                                :branch branch
                                                :op (:op arg-map)})
          (if-let [conn (get-connection-for-store store-id branch)]
            (let [writer (:writer @(:wrapped-atom conn))
                  tx-report (<? S (writer/dispatch! writer arg-map))]
              (when-let [peer (get-peer-for-store store-id branch)]
                (tx-broadcast/publish-tx-report! peer store-id tx-report request-id))
              (when (and on-report (instance? TxReport tx-report))
                (on-report store-id tx-report))
              ;; Return the op's result unchanged. The codec projects live DBs
              ;; only when this value really is a TxReport.
              tx-report)
            (throw (ex-info "Store branch is not registered for remote writes"
                            {:store-id store-id
                             :branch branch
                             :registered-branches
                             (->> (keys @store-registry)
                                  (keep (fn [[registered-store-id registered-branch]]
                                          (when (= store-id registered-store-id)
                                            registered-branch)))
                                  set)})))))

(defn- store-header-handler
  "The store header of a store registered for remote access, read from its
   authoritative tier. A replica fetches it and checks it BEFORE it
   synchronizes or decodes any branch head of the store. Only registered
   stores answer, as for writes."
  [{:keys [store-id]}]
  (go-try S
          (if-let [conn (some :conn (store-registrations store-id))]
            (let [header (<? S (sh/read-header (:store @(:wrapped-atom conn)) {:sync? false}))]
              (or header
                  (throw (ex-info "The store has no header."
                                  {:error :datahike.store/no-header :store-id store-id}))))
            (throw (ex-info "Store is not registered for remote access"
                            {:type :datahike.kabel/store-not-registered
                             :store-id store-id})))))

(defn global-dispatch-handler
  "Route a writer operation by store and branch. Old clients that omit branch
   address the main branch; the optional report callback is installed at registration."
  [arg-map]
  (dispatch-handler arg-map nil))

;; =============================================================================
;; Global Create/Delete Database Handlers
;; =============================================================================

(defn default-store-config-fn
  "Return the ordinary client store for callers using the two-argument Kabel API."
  [_ client-config]
  (credentials/resolve-store nil (:store client-config)))

(defn- request-store [{:keys [resolve-store store-config-fn] :as opts} operation config]
  (let [requested (:store config)
        id (:id requested)]
    (when-not (uuid? id)
      (throw (ex-info "A browser database is identified by a UUID"
                      {:type :datahike.kabel/invalid-store-id :store-id id})))
    ;; Adapt the published two-argument callback after incoming-config has
    ;; checked the request. Both hooks share UUID and credential handling.
    (let [resolver (or resolve-store (when store-config-fn #(store-config-fn % config)))
          store (credentials/resolve-store resolver requested)]
      ;; Standalone listener policy can refuse a request, never replace the store.
      (when-let [check! (::check-store! opts)]
        (check! operation requested store))
      store)))

(defn- make-create-database-handler
  "Create and register the database for dispatch and sync."
  [peer {:keys [on-connect] :as opts}]
  (fn [request]
    (go-try S
            (let [config (credentials/incoming-config (:config request))
                  store-config (request-store opts :create config)
                  store-id (:id store-config)
                  _ (log/info "Global create-database request" {:store-id store-id})
                  ;; The client's create-time settings, and only those it
                  ;; supplied: a setting it omits gets the same default as a
                  ;; local create (`create-database` loads the config and
                  ;; materializes every setting in the header). Its `:branch`
                  ;; too, so the common creation check refuses a branch the
                  ;; first head would not be published under.
                  server-config (merge (select-keys config (conj sh/settings-keys :value-caps :branch))
                                       {:store store-config
                                        :writer {:backend :self}})
                  _ (try
                      (<? S (w/create-database server-config))
                      (catch #?(:clj Exception :cljs :default) e
                        (throw (credentials/store-error server-config e))))
                  _ (log/trace "Database created" {:store-id store-id})

            ;; Connect and register for remote access. Asynchronously: this
            ;; handler runs inside a go block on some servers, and a blocking
            ;; connect there holds one of the dispatch pool's few threads.
                  conn (try
                         (<? S (d/connect server-config {:sync? false}))
                         (catch #?(:clj Exception :cljs :default) e
                           (throw (credentials/store-error server-config e))))
                  _ (log/trace "Connected" {:store-id store-id})
                  _ (when on-connect (on-connect conn))

            ;; Register connection in store registry (use UUID directly)
                  _ (register-connection-for-store! store-id conn peer)

            ;; Register for konserve-sync (use UUID as topic to match client)
                  store (:store @(:wrapped-atom conn))
                  ;; no :key-sort-fn — the walk and the commit batch both carry the order
                  ;; (mutable branch pointers last); :always-send-mutable? so a branch head
                  ;; is never timestamp-deduped away. See register-store-for-remote-access!
                  _ (sync/register-store! peer store-id store
                                          {:walk-fn dh-walker/datahike-walk-fn
                                           :filter-fn dh-walker/replicate-key?
                                           :always-send-mutable? true})
                  _ (log/trace "Registered for sync" {:store-id store-id})

            ;; Register tx-report topic for pubsub (use UUID directly)
                  _ (tx-broadcast/register-tx-report-topic! peer store-id)]

              (log/info "Database created and registered" {:store-id store-id})
              ;; The reply goes to the client: the server's store access
              ;; details (paths, credentials from `:resolve-store`) stay
              ;; here, as in a stored record.
              {:success true :store-id store-id :config (ds/config->stored server-config)}))))

(defn- make-delete-database-handler
  "Resolve the store before releasing any connections or deleting storage."
  [{:keys [on-delete] :as opts}]
  (fn [request]
    (go-try S
            (let [config (credentials/incoming-config (:config request))
                  store-config (request-store opts :delete config)
                  store-id (:id store-config)
                  _ (log/info "Global delete-database request" {:store-id store-id})
                  registrations (vec (store-registrations store-id))
                  peer (:peer (first registrations))
                  conns (distinct (keep :conn registrations))
                  server-config {:store store-config}]

              (if on-delete
                #?(:clj  (<? S (async/thread (on-delete store-id)))
                   :cljs (on-delete store-id))
                (when (seq registrations)
          ;; Unregister from sync (use UUID directly)
                  (when peer
                    (sync/unregister-store! peer store-id)
                    (tx-broadcast/unregister-tx-report-topic! peer store-id))

          ;; Remove from registry (use UUID directly)
                  (unregister-connection-for-store! store-id)

          ;; Release every branch connection registered for this store.
          ;; Releasing closes stores and index writers, blocking work that must
          ;; not run on a go dispatch thread: on the JVM it runs on its own.
                  #?(:clj  (<? S (async/thread (doseq [conn conns] (d/release conn)) true))
                     :cljs (doseq [conn conns] (d/release conn)))
                  (log/trace "Connection released" {:store-id store-id})))

        ;; Delete database using server-side config
              (try
                (<? S (w/delete-database server-config))
                (catch #?(:clj Exception :cljs :default) e
                  (throw (credentials/store-error server-config e))))
              (log/info "Database deleted" {:store-id store-id})

              {:success true :store-id store-id}))))

;; =============================================================================
;; Global Handler Registration
;; =============================================================================

(defn register-global-handlers!
  "Register global handlers for datahike kabel operations.

   This registers four handlers:
   - datahike.kabel/dispatch - routes transactions by store-id
   - datahike.kabel/create-database - creates database and registers for access
   - datahike.kabel/delete-database - unregisters and deletes database
   - datahike.kabel/store-header - the store header of a registered store, which
     a replica checks before it synchronizes any branch head

   Call this once per peer at startup. Each peer should register its own handlers.
   The handlers are idempotent - calling multiple times just updates the handlers.

   Parameters:
   - peer: The kabel peer atom that will handle requests
   - opts: (optional) Options map
     - :wrap-handler - (fn [handler] -> handler) applied to each handler as it
       is registered; the server wraps them in the dynamic bindings a client
       request runs under (e.g. the query function resolver).
     - :on-report - (fn [store-id tx-report]) called after a TxReport is
       published to the Kabel topic.
     - :on-connect - (fn [conn]) called before a new connection is registered.
     - :on-delete - (fn [store-id]) tears down a database's registrations
       before its storage is deleted.
     - :resolve-store - (fn [store-id] -> store-config) supplies server storage
       by UUID. Return nil to refuse an unknown UUID. Without a resolver,
       only ordinary client stores without credentials are accepted.
     - :store-config-fn - Existing embedded servers can supply (fn [id client-config])
       instead of :resolve-store. The config excludes peer and writer settings.

   Example with custom store config (e.g., for different backend on server):
   ```clojure
   (register-global-handlers! peer
     {:resolve-store (fn [id]
                       {:backend :file :path (str \"/var/data/datahike/\" id)})})
   ```"
  ([peer] (register-global-handlers! peer {}))
  ([peer opts]
   (credentials/validate-resolver! (dissoc opts :store-config-fn))
   (when-some [legacy (:store-config-fn opts)]
     (when (or (:resolve-store opts) (not (or (fn? legacy) #?(:clj (var? legacy) :cljs false))))
       (throw (ex-info "Supply one callback, either :resolve-store or :store-config-fn"
                       {:type :datahike.kabel/invalid-config}))))
   (let [wrap (or (:wrap-handler opts) identity)
         on-report (:on-report opts)]
     (log/trace "Registering global datahike.kabel handlers" {:peer-id (some-> @peer :id)})
     (remote/register! 'datahike.kabel/dispatch
                       (wrap #(dispatch-handler % on-report)))
     (remote/register! 'datahike.kabel/create-database
                       (wrap (make-create-database-handler peer opts)))
     (remote/register! 'datahike.kabel/delete-database
                       (wrap (make-delete-database-handler opts)))
     (remote/register! 'datahike.kabel/store-header
                       (wrap store-header-handler))
     (log/info "Registered global datahike.kabel handlers" {:peer-id (some-> @peer :id)}))))

;; =============================================================================
;; Legacy Scope-Specific Handler Registration (Deprecated)
;; =============================================================================

(defn register-store-handlers!
  "DEPRECATED: Use register-global-handlers! instead.

   This function is kept for backwards compatibility but does nothing
   since global handlers are now used."
  [store-id]
  (log/warn "register-store-handlers! is deprecated. Use register-global-handlers! instead."
            {:store-id store-id}))

(defn unregister-store-handlers!
  "DEPRECATED: Global handlers don't need per-scope unregistration.

   This function is kept for backwards compatibility but does nothing."
  [store-id]
  (log/warn "unregister-store-handlers! is deprecated. Global handlers are used."
            {:store-id store-id}))

;; =============================================================================
;; Convenience API
;; =============================================================================

(defn register-store-for-remote-access!
  "Register a datahike store for remote access via kabel.

   This function:
   1. Registers the connection in the scope registry
   2. Registers for konserve-sync
   3. Registers tx-report topic for pubsub broadcasting

   Note: Global handlers (dispatch, create-database, delete-database) must be
   registered first via register-global-handlers!.

   Call this on the server/owner peer to make a store available
   for remote transactions.

   Parameters:
   - store-id: UUID identifying the store (from store :id)
   - conn: The datahike connection
   - peer: The kabel peer atom
   - opts (optional): {:branches <scope>} forwarded to the walker. `:all`
     (default) syncs every branch's nodes so a subscriber can `branch-as-db`
     any branch locally; `:trunk` / a branch keyword / a coll scopes the
     initial node sync to those branches (lean replica of the active branch —
     out-of-scope branches must be fetched on demand). See
     `datahike.kabel.walker/datahike-walk-fn`."
  ([store-id conn peer]
   (register-store-for-remote-access! store-id conn peer nil))
  ([store-id conn peer {:keys [branches]}]
   (let [branch (connection-branch conn)]
     (log/info "Registering store for remote access" {:store-id store-id
                                                      :branch branch
                                                      :branches branches}))

  ;; Register connection lookup
   (register-connection-for-store! store-id conn peer)

  ;; Register for konserve-sync (use UUID directly as topic)
   (let [store   (:store @(:wrapped-atom conn))
         walk-fn (if branches
                   (fn [s opts] (dh-walker/datahike-walk-fn s (assoc opts :branches branches)))
                   dh-walker/datahike-walk-fn)]
     ;; No :key-sort-fn. The order is CARRIED, not guessed:
     ;;   • handshake — datahike-walk-fn returns an ordered vector, index nodes first and
     ;;     the mutable branch pointers LAST, and konserve-sync preserves walk order;
     ;;   • ongoing   — a commit is an ordered multi-assoc batch (branch head last), which
     ;;     konserve-sync relays verbatim.
     ;; Both give the one guarantee that matters: a branch head is applied only after every
     ;; index node it references. :key-sort-fn used to reconstruct that downstream by
     ;; sorting on the SHAPE of the key ("keywords are roots, sort them last") — a guess
     ;; that happened to fit datahike's keys, and would silently misorder any store whose
     ;; keys didn't.
     ;;
     ;; :always-send-mutable? — the branch heads must never be timestamp-deduped away.
     ;; Index nodes are content-addressed and write-once, so "does the peer have it?" is
     ;; settled by presence and the timestamps are harmless. A branch HEAD is the one
     ;; MUTABLE cell — same key, new value every commit — and there a wall-clock compare
     ;; across two machines answers the wrong question: a peer that wrote its own copy
     ;; (e.g. a tiered reader pre-filling its cache from the backing store before it
     ;; subscribes) stamps a LATER time than our commit, so we would conclude it is
     ;; "current" and skip the head entirely. It would then never receive one — and a
     ;; peer whose clock merely runs fast would sit on a stale head indefinitely.
     ;; Commit metadata already marks the nodes :immutable? and leaves the head unmarked,
     ;; so this needs no guesswork about keys.
     (sync/register-store! peer store-id store {:walk-fn walk-fn
                                                :filter-fn dh-walker/replicate-key?
                                                :always-send-mutable? true}))

  ;; Register tx-report topic for pubsub
   (tx-broadcast/register-tx-report-topic! peer store-id)))

(defn unregister-store-for-remote-access!
  "Unregister a datahike store from remote access.

   Cleans up all registrations made by register-store-for-remote-access!.

   Parameters:
   - store-id: UUID identifying the store (from store :id)
   - peer: The kabel peer atom"
  [store-id peer]
  (log/info "Unregistering store from remote access" {:store-id store-id})

  ;; Unregister from sync (use UUID directly as topic)
  (sync/unregister-store! peer store-id)

  ;; Unregister tx-report topic
  (tx-broadcast/unregister-tx-report-topic! peer store-id)

  ;; Remove from registry
  (unregister-connection-for-store! store-id))
