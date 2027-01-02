(ns ^:no-doc datahike.kabel.connector
  "Client-side connection for remote Datahike databases via KabelWriter.

   This namespace provides the internal connection logic for :kabel writer backends.
   It is called by datahike.connector when a kabel writer is detected."
  (:require [datahike.db :as db]
            [datahike.config :as dc]
            [datahike.constants :as c]
            [datahike.connections :refer [add-connection! abandon-reservation!
                                          reserve-connection!]]
            [datahike.connector :refer [->Connection]]
            [datahike.store-registry :as registry]
            [datahike.kabel.walker :as dh-walker]
            [datahike.kabel.writer :as kw]
            [datahike.kabel.subscription :as subscription]
            [datahike.kabel.cleanup :as cleanup]
            [datahike.store :as ds]
            [datahike.store-header :as sh]
            [datahike.store-keys :as keys]
            [kabel.remote :as remote]
            [datahike.writer :as w]
            [datahike.writing :as dw]
            [kabel.pubsub :as pubsub]
            [konserve-sync.pubsub :as sync]
            [konserve.core :as k]
            [konserve.store :as ks]
            [konserve.tiered :as kt]
            #?(:clj [clojure.core.async :refer [go promise-chan put! alts! timeout]]
               :cljs [clojure.core.async :refer [go promise-chan put! alts! timeout] :include-macros true])
            #?(:clj [superv.async :refer [go-try- <?-]]
               :cljs [superv.async :refer [go-try- <?-] :include-macros true])
            #?(:clj [replikativ.logging :as log]
               :cljs [replikativ.logging :as log :include-macros true])))

;; =============================================================================
;; TieredStore Support
;; =============================================================================

(defn- branch-walk-fn
  "Create a konserve-sync walk function scoped to one Datahike branch: what a
   replica has of it. If that cannot be told, because the local copy is damaged
   or of an older format, it has nothing, and the server sends it again."
  [branch]
  (fn [store opts]
    (go-try-
     (try
       ;; As a collection: a branch can be called :all or :trunk.
       (<?- (dh-walker/datahike-walk-fn store (assoc opts :branches [branch])))
       (catch #?(:clj Exception :cljs :default) e
         (log/warn :datahike/local-replica-unreadable {:branch branch :error e})
         [])))))

(defn- with-initial-lock [state f]
  #?(:clj (locking state (f))
     :cljs (f)))

(defn- make-branch-walk-fn
  "Create a walk function for perform-walk-sync that walks a specific branch.

   The branch key (e.g., :main) is stored in the store like any other stored-db.
   This walker fetches the branch's stored-db and discovers all reachable BTSet
   node addresses from its indices."
  [branch]
  (fn [backend-store _root-values opts]
    ((branch-walk-fn branch) backend-store opts)))

(defn- populate-tiered-from-cache!
  "For tiered stores, populate memory frontend from backend (IndexedDB) cache.

   This should be called BEFORE subscribing to konserve-sync so that:
   1. Memory has cached data for immediate queries
   2. Sync handshake sends accurate timestamps → server only sends newer keys

   Uses datahike walker to sync only reachable keys from the branch,
   avoiding syncing old/garbage data."
  [store store-config branch opts]
  (go-try-
   ;; TieredStore record uses :frontend-store/:backend-store field names
   ;; Config uses :frontend-config/:backend-config (avoids collision with :backend :tiered)
   (let [frontend (:frontend-store store)
         backend (:backend-store store)]
     (log/trace "Populating tiered store from cache" {:branch branch})
      ;; Ready sub-stores individually (skip the default sync-on-connect)
      ;; Pass opts with :sync? false to ensure async operation
     (log/trace "Calling ready-store on frontend...")
     (<?- (ds/ready-store (assoc (:frontend-config store-config) :opts opts) frontend))
     (log/trace "Frontend ready. Calling ready-store on backend...")
     (<?- (ds/ready-store (assoc (:backend-config store-config) :opts opts) backend))
     (log/trace "Backend ready. Calling perform-walk-sync...")
      ;; Walk-sync with datahike walker for the branch
     (let [walk-opts (assoc opts :sync? false)
           _ (log/trace "Walk opts: sync?" (:sync? walk-opts))
           result (<?- (kt/perform-walk-sync
                        frontend
                        backend
                        [(keys/branch branch)]  ;; Root keys = the branch
                        (make-branch-walk-fn branch)
                        walk-opts))]
       (log/trace "Tiered store populated from cache" {:keys-synced (count result)})
       result))))

;; =============================================================================
;; Store header
;; =============================================================================

(defn fetch-remote-header
  "The server's store header, fetched and checked BEFORE anything of the store
   is synchronized or decoded: a replica of a format or capability this
   process does not understand is refused up front. Bounded by `timeout-ms`:
   kabel bounds reaching a remote server and its reply only when asked, and
   not at all when `peer-id` is the local peer (it then runs the handler
   directly), so the whole operation is bounded too, a moment later, to let
   kabel's own timeout report first where it applies. Changes no shared
   state."
  [local-peer peer-id store-id timeout-ms]
  (go-try-
   (let [call (remote/invoke local-peer peer-id 'datahike.kabel/store-header
                             {:store-id store-id} {:timeout-ms timeout-ms})
         [header port] (alts! [call (timeout (+ timeout-ms 1000))])]
     (when-not (= port call)
       (throw (ex-info "The server's store header did not arrive in time."
                       {:type :kabel-handshake-timeout
                        :error :datahike.kabel/header-timeout
                        :store-id store-id :timeout-ms timeout-ms})))
     (when (instance? #?(:clj Throwable :cljs js/Error) header)
       (throw header))
     (when-not header
       (throw (ex-info "The server sent no store header."
                       {:error :datahike.store/no-header :store-id store-id})))
     (sh/check-header! header))))

(defn- header-guard
  "What a replica knows about its store's header: the checked header, and the
   first refusal, which is final for this connection (reconnect)."
  [header]
  (atom {:header header :error nil}))

(defn- refuse! [guard e]
  (swap! guard update :error #(or % e))
  (log/error :datahike.kabel/replica-header-refused {:error (ex-message e)})
  false)

(defn- guard-admits?
  "Check one synchronized `key`/`value` against `guard`. A new header must be
   readable and not have raised its epoch; a branch head must agree with the
   header's create-time settings. True only for a head that may be published."
  [guard key value branch]
  (try
    (cond
      (:error @guard) false

      (= key sh/header-key)
      (let [h (sh/check-unchanged! (:header @guard) (sh/check-header! value))]
        (swap! guard assoc :header h)
        false)

      (= key (keys/branch branch))
      (do (sh/check-head-settings! (:header @guard) (:config value))
          true)

      :else false)
    (catch #?(:clj Exception :cljs :default) e
      (refuse! guard e))))

(defn- assert-guard! [guard]
  (when-let [e (:error @guard)]
    (throw e)))

;; =============================================================================
;; Connection
;; =============================================================================

(defn connect-kabel
  "Connect to a remote database via KabelWriter.

   This is a special connection flow for :kabel writer backends where the
   database doesn't exist locally - it will be synchronized from a remote peer.

   The flow:
   1. Create local store with Datahike handlers
   2. Set up sync subscription via konserve-sync
   3. Wait for the initial branch head to be synchronized
   4. Create connection with the synced database
   5. Create KabelWriter for remote transactions

   The writer config must include:
   - :peer-id - UUID of the remote peer (server) for RPC
   - :local-peer - The kabel client peer atom (for sync subscription)

   The store config must include:
   - :id - UUID for the store topic (sync subscription)

   Called by datahike.connector/-connect* when writer backend is :kabel.

   Always returns a channel - kabel connections are inherently async due to
   network sync. Caller must take from the channel to get the connection."
  [raw-config opts]
  (log/info "connect-kabel called" {:store-backend (get-in raw-config [:store :backend])
                                    :opts (sh/without-internal-opts opts)})
  (go-try-
   (let [;; What the caller supplied, as `datahike.connector/connect` captured
         ;; it before loading; `raw-config` itself when called directly.
         supplied (get opts sh/supplied-key (sh/supplied-settings raw-config))
         opts (sh/without-internal-opts opts)
         config (dissoc (dc/load-config raw-config) :initial-tx :remote-peer :name)
         conn-id [(ds/store-identity (:store config)) (or (:branch config) c/main-branch)]
         lease (reserve-connection! conn-id)
         ;; What this connect has set up so far, for a failure to undo.
         cleanup-owner (cleanup/owner)
         opened (:state cleanup-owner)]
     (try
       (let [;; Normalize config with defaults (cache sizes, etc.)
             config (dissoc (dc/load-config raw-config) :initial-tx :remote-peer :name)
             store-config (:store config)
             store-id (ds/store-identity store-config)
             branch (or (:branch config) c/main-branch)
             conn-id [store-id branch]
         ;; Extract store UUID for kabel topic from store config
             store-id (:id store-config)
             {:keys [peer-id local-peer]} (:writer config)
             handshake-timeout-ms (or (:handshake-timeout-ms opts) 120000)
             is-tiered? (= :tiered (:backend store-config))
             _ (log/trace "Connecting via KabelWriter" {:store-id store-id
                                                        :peer-id peer-id
                                                        :branch branch
                                                        :tiered? is-tiered?})

          ;; Validate required kabel config
             _ (when-not local-peer
                 (log/raise "KabelWriter requires :local-peer in writer config"
                            {:type :kabel-missing-local-peer
                             :config (:writer config)}))
             _ (when-not peer-id
                 (log/raise "KabelWriter requires :peer-id in writer config"
                            {:type :kabel-missing-peer-id
                             :config (:writer config)}))
             _ (when-not store-id
                 (log/raise "KabelWriter requires :id in store config"
                            {:type :kabel-missing-store-id
                             :store-config store-config}))
             _ (sh/check-branch-name! branch)

          ;; `:populate-on-connect? false` is REFUSED rather than ignored, and
          ;; before the store is created or opened, so a refused connect leaves
          ;; nothing behind. The branch walk below is not only a cache warm-up:
          ;; the sync handshake that follows sends the frontend's timestamps, and
          ;; under `:write-policy :frontend-only` the subscription writes into the
          ;; frontend directly, so a cold frontend would be refilled with the
          ;; branch's whole reachable state by the sync anyway, over the network
          ;; instead of from the local backend.
             ;; nested tiers are checked here too, before anything is created
             _ (ds/validate-tiered-config! store-config)
             _ (when (and is-tiered?
                          (not (true? (get store-config :populate-on-connect? true))))
                 (throw (ex-info (str ":populate-on-connect? " (pr-str (:populate-on-connect? store-config))
                                      " is not supported on a kabel-synced tiered "
                                      "store: the frontend is populated by the branch walk that the sync "
                                      "handshake depends on. Remove the option.")
                                 {:type :store/tiered-populate-required :writer :kabel})))

          ;; 0. The server's store header, checked before anything of the store
          ;; is opened, synchronized or decoded. Its create-time settings are
          ;; the authority for this replica's config, as for a local connect.
             remote-header (<?- (fetch-remote-header local-peer peer-id store-id
                                                     handshake-timeout-ms))
             guard (header-guard remote-header)
             ;; only the settings the caller supplied can conflict; the
             ;; defaults config loading filled in are replaced by the header's
             config (sh/adopt-settings config supplied remote-header)

          ;; 1. Create or connect to store with Datahike handlers
          ;; For initial connection, store may not exist yet (create-store)
          ;; For reconnection after release, store exists (connect-store)
             _ (log/trace "Checking if store exists..." {:backend (:backend store-config)
                                                         :id (:id store-config)})
             store-exists? (<?- (ks/store-exists? store-config opts))
             _ (log/trace "Store exists?" {:exists store-exists?})
             raw-store (if store-exists?
                         (<?- (ks/connect-store (ds/cbor-config store-config) opts))
                         (<?- (ks/create-store (ds/cbor-config store-config) opts)))
             _ (log/trace "Store ready" {:raw-store (some? raw-store)})
             _ (when-not raw-store
                 (log/raise "Failed to create/connect store." {:type :store-creation-failed
                                                               :backend (:backend store-config)
                                                               :id (:id store-config)}))
             _ (swap! opened assoc :store raw-store :store-config store-config)
          ;; A warm local cache keeps the header it last synchronized, in its
          ;; authoritative tier. It must be readable too before any cached head
          ;; is walked; the server's header stays the one this replica follows.
             local-header (<?- (sh/read-header raw-store opts))
             _ (when local-header (sh/check-header! local-header))
             ;; The handle `opened` releases stays the one konserve returned.
             raw-store (sh/mark-opened raw-store remote-header)
             store (ds/add-cache-and-handlers raw-store config)
             _ (swap! opened assoc :store store :store-config store-config)
             _ (log/trace "Store ready, adding handlers...")

          ;; The store konserve-sync applies pushed nodes to — and dedups against.
          ;; For a :frontend-only tiered store the backend is a SHARED, read-only
          ;; truth (the writer's S3): the peer must never write it, and it already
          ;; holds every node. If we subscribed the tiered store, konserve-sync's
          ;; immutable-skip (`k/exists?` before store) would fall through the
          ;; frontend-first read to that shared backend, see the node "present", and
          ;; skip it — leaving the local frontend cache permanently COLD (warmed only
          ;; by lazy read-through). Subscribe the FRONTEND directly so applies land
          ;; in — and existence is checked against — the local cache. Other tiered
          ;; modes (e.g. {memory, indexeddb} write-through, where the backend IS the
          ;; local durable tier) keep subscribing the whole store.
             sync-store (if (and is-tiered?
                                 (= :frontend-only (:write-policy store-config)))
                          (:frontend-store store)
                          store)

          ;; 1b. For tiered stores, populate memory from backend BEFORE sync
          ;; This ensures sync handshake sends accurate timestamps for cached keys
          ;; For non-tiered stores, just call ready-store normally
             _ (if is-tiered?
                 (<?- (populate-tiered-from-cache! store store-config branch opts))
                 (<?- (ds/ready-store (assoc store-config :opts opts) store)))
             _ (log/trace "Store handlers ready" {:tiered? is-tiered?})

          ;; 1c. Register the store for BTSet reconstruction. Needed BEFORE
          ;; subscribing, because sync messages carry BTSet addresses rather
          ;; than nodes, and a root resolves its storage by :pss/storage-id.
          ;; The registry belongs to persistent-sorted-set and is not tied to a
          ;; serialization format.
             registration (registry/acquire! (:id store-config) store)
             _ (swap! opened assoc :registration registration)
             _ (log/trace "Store registered for index reconstruction")

          ;; 1d. Check if we already have the branch key in cache (for tiered stores)
          ;; If so, we can use it immediately instead of waiting for sync
          ;; Replace server config with client config in cached value
             cached-stored-db (when is-tiered?
                                (when-let [cached (<?- (k/get store (keys/branch branch)))]
                                  (assoc (sh/check-head! store cached) :config config)))
             _ (when cached-stored-db
                 (log/trace "Found cached branch key" {:branch branch
                                                       :max-tx (:max-tx cached-stored-db)}))

          ;; 2. Set up sync subscription and wait for the initial head
          ;; Use a single subscription that handles both initial sync and ongoing updates
          ;; The conn-atom switches behavior after connection is set up
             handshake-complete-ch (promise-chan)  ;; fires when the initial sync has FULLY applied
             stored-db-atom (atom cached-stored-db)  ;; Pre-fill with cached value if available
             conn-atom (atom nil)  ;; Set after connection is created
             initial-active? (atom true)
             _ (swap! opened assoc :retire-initial!
                      #(with-initial-lock initial-active? (fn [] (reset! initial-active? false))))
         ;; Use UUID directly as topic (kabel pubsub supports any EDN value)
             store-topic store-id
             _ (log/trace "Subscribing to store topic" {:store-topic store-topic})

         ;; Never steal today's subscription to repair an earlier asynchronous
         ;; release. The caller owns store-level serialization; duplicate topic
         ;; ownership is refused rather than silently cancelling another user.
             initial-strategy (sync/store-sync-strategy
                               sync-store
                               {;; Inventory only this branch's reachable local keys.
                           ;; A durable browser cache may contain many abandoned
                           ;; fork nodes; enumerating all of IndexedDB here blocks
                           ;; the handshake before the server sees the request.
                                :walk-fn (branch-walk-fn branch)
                                :on-key-update
                                (fn [key value _op]
                                  (with-initial-lock initial-active? (fn []
                                                                       (when (and @initial-active?
                                                                                  (guard-admits? guard key value branch))
                               ;; Replace server config with client config in synced stored-db
                               ;; The server's stored-db contains :backend :file which doesn't exist in browser
                                                                         (let [value-with-client-config (assoc value :config config)]
                                                                           (reset! stored-db-atom value-with-client-config)
                                                                           (if-let [conn @conn-atom]
                                   ;; Connection ready - use ongoing sync handler
                                                                             (do
                                                                               (log/trace "Ongoing sync update" {:branch branch :max-tx (:max-tx value)})
                                                                               (kw/on-db-sync! conn value-with-client-config))
                                   ;; Initial sync — stash the head. Exposure is gated on
                                   ;; :on-complete (full handshake drain), not on this: the
                                   ;; head alone says nothing about the nodes it points at.
                                                                             (do
                                                                               (log/trace "Initial branch received via sync" {:branch branch
                                                                                                                              :max-tx (:max-tx value)})
                                                                               (reset! stored-db-atom value-with-client-config))))))))})
             _ (swap! opened assoc :topic store-topic :peer local-peer :strategy initial-strategy
                      :drain! #(kw/await-topic-release! local-peer store-topic 5000 initial-strategy))
             sub-result (<?- (pubsub/subscribe!
                              local-peer #{store-topic}
                              {:strategies {store-topic initial-strategy}
                               :on-handshake-complete
                               (fn [topic]
                                 (when (= topic store-topic)
                                   (put! handshake-complete-ch :handshake-done)))}))
             _ (log/trace "subscribe-store! returned" {:subscribed? (some? sub-result)})
         ;; A refused subscription (a duplicate on this topic, a closed peer)
         ;; never completes a handshake, so waiting for one would hang forever.
             _ (when-let [error (:error sub-result)]
                 (throw (if (instance? #?(:clj Throwable :cljs js/Error) error)
                          error
                          (ex-info "Store subscription refused"
                                   {:type :datahike.kabel/subscribe-failed
                                    :store-id store-id :error error}))))

          ;; 3. Gate db exposure on the FULL handshake drain (konserve-sync :on-complete):
          ;; every reachable index node applied, THEN the branch head. This is the guarantee we
          ;; need — a db must never be visible that its indices don't back.
          ;;
          ;; Waiting on the head alone is NOT that guarantee. On the cold path it happened to
          ;; be safe (nodes ship before the head), but a peer reconnecting onto a warm cache
          ;; used to publish its cached root immediately, with no node check at all: a PARTIAL
          ;; cache (a root whose subtree an interrupted sync never finished writing) yielded a
          ;; db whose first query walked into an absent node.
          ;;
          ;; The drain signal is exact: kabel acks a handshake batch only after applying every
          ;; item in it, and the server sends handshake-complete only after that ack — so
          ;; :on-complete arrives strictly after the last node AND the head have landed.
          ;; The cached root is now merely a PRE-FILL of stored-db-atom (avoiding a re-fetch
          ;; when the subscriber is current), never a publish shortcut.
          ;;
          ;; Requires kabel with the per-subscription :on-handshake-complete fix — before it,
          ;; subscribe! dropped the callback and this signal could never arrive.
             _ (when-not sub-result
                 (log/raise "KabelWriter store subscription failed — no handshake will arrive"
                            {:type :kabel-subscribe-failed :store-id store-id :branch branch}))
             _ (log/trace "Waiting for handshake to fully drain...")
         ;; Bounded: a handshake the server retired (kabel logs
         ;; :pubsub/subscription-retired-before-ready) never completes, and a
         ;; connect must fail then, not wait forever.
             [_ port] (alts! [handshake-complete-ch (timeout handshake-timeout-ms)])
             _ (when (not= port handshake-complete-ch)
                 (log/raise "KabelWriter store handshake did not complete in time"
                            {:type :kabel-handshake-timeout :store-id store-id :branch branch
                             :timeout-ms handshake-timeout-ms}))
          ;; A header or head the guard refused during the handshake ends the
          ;; connect here, before any db is built.
             _ (assert-guard! guard)
             stored-db (or @stored-db-atom
                           (log/raise "Handshake drained but no branch head is present"
                                      {:type :kabel-no-head :store-id store-id :branch branch}))
             _ (log/trace "Handshake drained — indices complete" {:max-tx (:max-tx stored-db)})

          ;; 4. Reconstruct deferred indexes and create connection
             _ (log/trace "Stored-db received" {:key-count (count (keys stored-db))
                                                :has-eavt? (some? (:eavt-key stored-db))})
         ;; Index roots arrive EAGER (the canonical wire read handler reconstructs them, resolving
         ;; storage by :pss/storage-id from the registry — the store was registered above), so there are
         ;; no deferred maps to convert.
             processed stored-db
             _ (log/trace "Indexes reconstructed" {:has-eavt? (some? (:eavt-key processed))})

          ;; Handle index from synced db
             [config store stored-db]
             (let [intended-index (:index config)
                   stored-index (get-in processed [:config :index])]
               (if (and intended-index stored-index (not= intended-index stored-index))
                 (do
                   (log/warn (str "Stored index does not match configuration. Using stored: " stored-index))
                   (let [config (assoc config :index stored-index)
                         store (ds/add-cache-and-handlers raw-store config)
                         _ (registry/replace! registration store)
                         _ (swap! opened assoc :store store :store-config store-config)]
                     [config store processed]))
                 [config store processed]))

          ;; Create connection - equivalent to conn-from-db but avoiding circular dep
          ;; The stored-db now has client config (replaced in on-key-update callback)
             _ (log/info "Creating connection with config"
                         {:store-backend (get-in config [:store :backend])
                          :writer-backend (get-in config [:writer :backend])})
             live-db (dw/stored->db stored-db store)
             _ (log/info "Connection created, checking db config"
                         {:db-store-backend (get-in live-db [:config :store :backend])})
             conn (->Connection (atom live-db :meta {:listeners (atom {})}))

          ;; 5. Create writer and wire up ongoing sync
          ;; Pass store-config for cleanup on shutdown
             _ (log/trace "Creating KabelWriter" {:peer-id peer-id :store-id store-id})
             writer-config (assoc (:writer config)
                                  :store-config store-config
                                  :branch branch)
             sync-controller
             (subscription/controller
              {:peer local-peer :topic store-topic :store sync-store :branch branch
               :strategy initial-strategy
           ;; One monitor for initial and reconnect publication: DB watches may
           ;; synchronously request resubscription while publishing an initial
           ;; head. Two nested monitors would invert their acquisition order.
               :lock initial-active?
               :retire-initial! #(with-initial-lock initial-active? (fn [] (reset! initial-active? false)))
               :release! #(kw/await-topic-release! local-peer store-topic %1 %2)
           ;; Force the server to confirm the mutable head, even if our cached
           ;; timestamp matches. Immutable inventory remains branch-scoped.
               :walk-fn (fn [store opts]
                          (go-try-
                           (vec (remove #{(keys/branch branch)} (<?- ((branch-walk-fn branch) store opts))))))
               ;; A resubscription fetches and checks the server's header again
               ;; first; it must not have raised its epoch.
               ;; The fetch is pure; the guard changes only in
               ;; `:apply-header!`, which the controller calls while the
               ;; resubscription is still current.
               :fetch-header (fn [timeout-ms]
                               (go
                                 (try {:header (<?- (fetch-remote-header local-peer peer-id store-id
                                                                         timeout-ms))}
                                      (catch #?(:clj Throwable :cljs :default) e
                                        {:error e}))))
               :apply-header! (fn [{:keys [header error]}]
                                (assert-guard! guard)
                                (when error (throw error))
                                (try (sh/check-unchanged! (:header @guard) header)
                                     (catch #?(:clj Exception :cljs :default) e
                                       (refuse! guard e)
                                       (throw e)))
                                (swap! guard assoc :header header))
               :check-key! (fn [key value] (guard-admits? guard key value branch))
               :publish! (fn [head]
                           (assert-guard! guard)
                           (kw/on-db-sync! conn (assoc head :config config)))})
             writer (assoc (w/create-writer writer-config conn)
                           :sync-subscription sync-controller
                           :sync-close! #(subscription/close! sync-controller))
             _ (swap! opened assoc :drain! #(w/shutdown writer))
             _ (alter-meta! (:wrapped-atom conn) assoc
                            :datahike/retire! #(cleanup/cleanup! cleanup-owner))
             _ (log/trace "Writer created")
             _ (swap! (:wrapped-atom conn) assoc :writer writer :store store)
             _ (log/trace "Writer attached to connection")

          ;; Set connection reference in writer (for tx-report reconstruction)
             _ (kw/set-connection! writer conn)

          ;; 6. Switch the subscription callback to use on-db-sync! for ongoing updates
          ;; By setting conn-atom, the on-key-update callback now calls on-db-sync!
          ;; instead of just stashing the head for the initial handshake
         ;; A live head may arrive between the initial drain and attaching the
         ;; connection. Do not lose it in that window.
             _ (with-initial-lock initial-active?
                 (fn []
                   (reset! conn-atom conn)
                   (when-not (= stored-db @stored-db-atom)
                     (kw/on-db-sync! conn @stored-db-atom))))
             _ (log/trace "Connection atom set, ongoing sync enabled")]

      ;; 7. Register connection
         ;; A replica never takes a registered connection in place of its own.
         ;; The id can belong to the server's local connection in the same
         ;; process, or to a replica over another local peer; neither can stand
         ;; in for this one. A second replica over the SAME local peer does not
         ;; get this far: kabel refuses its subscription to the topic. So this
         ;; publish replaces the entry, as it always has.
         (when-not (add-connection! conn-id lease conn (constantly false))
           (w/shutdown writer)
           (reset! conn :released)
           (log/raise "Database was deleted while connecting."
                      {:type :database-deleted-during-connect
                       :config config}))

         (log/info "KabelWriter connection complete" {:store-id store-id :max-tx (:max-tx stored-db)})
      ;; Return connection - caller must take from channel
         conn)
       (catch #?(:clj Exception :cljs :default) e
         (abandon-reservation! conn-id lease)
         ;; Fence callbacks, join only the captured strategy, THEN release its
         ;; store. Failed cleanup retains a local retry capability, not a false
         ;; signal that another constructor may safely overlap these resources.
         (<?- (cleanup/failure! cleanup-owner e)))))))

(defn cleanup-confirmed?
  "Does this local failed-connect result positively confirm native cleanup?"
  [error]
  (cleanup/confirmed? error))

(defn await-release!
  "After d/release has retired a Kabel connection, join its complete resource
   cleanup (subscription, reconstruction lease, native store). d/release keeps
   its nil-return contract. A later explicit call retries unfinished cleanup
   after failure; never reconnect until this channel yields true."
  [conn]
  (if (and (= :released @(:wrapped-atom conn)) (:datahike/retire! (meta conn)))
    ((:datahike/retire! (meta conn)))
    (go-try-
     (throw (ex-info "Connection has not been retired as a Kabel replica"
                     {:type :datahike.kabel/not-retired})))))

(defn recover-connect!
  "Retry ONLY the exact resources retained by a failed constructor. Local-only:
   failed-connect exceptions may carry native functions; do not serialize them."
  [error]
  (cleanup/retry! error))

(defn resubscribe!
  "Refresh an existing Kabel replica after transport authentication.

   Pass {:epoch authenticated-connection-id}; calls for the same epoch share
   one result channel. Success {:status :ready :epoch ...} follows full sync
   drain and a newly confirmed branch head, NOT merely sending subscribe.
   Errors are delivered on the channel, retaining the last known DB. A new
   epoch can retry. Optional :handshake-timeout-ms defaults to 120000.

   Keeps the exact connection, writer, store, listeners and optimistic overlay;
   never retries remote transactions. Caller must first prepare/authorize the
   server's store topic. A new principal/peer requires session replacement."
  [conn opts]
  (if-let [controller (:sync-subscription (:writer @(:wrapped-atom conn)))]
    (subscription/subscribe! controller opts)
    (go-try-
     (throw (ex-info "Connection has no live Kabel subscription owner"
                     {:type :datahike.kabel/no-subscription})))))

;; =============================================================================
;; Multimethod Integration
;; =============================================================================

(defmethod datahike.connector/-connect* :kabel [config opts]
  (log/info "Kabel -connect* multimethod dispatched" {:sync? (:sync? opts)})
  (when (:sync? opts)
    (log/raise "Kabel connections must be async. Use {:sync? false} or omit :sync? option."
               {:type :kabel-requires-async
                :config config}))
  (connect-kabel config (assoc opts :sync? false)))
