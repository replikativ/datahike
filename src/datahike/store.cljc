(ns ^:no-doc datahike.store
  "Datahike-specific store utilities.

   Most store lifecycle operations (create, connect, delete, release) are now
   handled by konserve.store directly. This namespace provides:

   - add-cache-and-handlers: Wraps konserve stores with LRU cache and BTSet handlers
   - store-identity: Returns store UUID from config
   - ready-store: Tiered-specific initialization (populate cache from backend)"
  (:require [konserve.tiered :as kt]
            [konserve.core :as k]
            [konserve.protocols :as kp]
            [datahike.index :as di]
            [konserve.cache :as kc]
            #?(:clj [clojure.core.cache :as cache]
               :cljs [cljs.cache :as cache])
            [konserve.utils :refer [#?(:clj async+sync) *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]
            [superv.async #?(:clj :refer :cljs :refer-macros) [go-try- <?-]]
            #?(:cljs [clojure.core.async :refer-macros [go]])))

;; =============================================================================
;; Cache and Handlers
;; =============================================================================

(def ^:private default-compressor
  "What a new database compresses with when its store config names no
  compressor and its store can write it."
  :zstd)

(defn- compressor-in
  "The compressor type one store config names, in `:config :encoding` or the
  older `:config` spelling; nil when it names none."
  [store-config]
  (or (get-in store-config [:config :encoding :compressor :type])
      (get-in store-config [:config :compressor :type])))

(defn- store-configs
  "`store-config` and every store config nested in it, tiers included."
  [store-config]
  (when store-config
    (cons store-config
          (mapcat store-configs [(:frontend-config store-config)
                                 (:backend-config store-config)]))))

(defn configured-compressor
  "The compressor type `store-config` names, nil when it names none. A tiered
  store config names one when it, or any tier in it, does: a compressor named
  for one tier is a choice the default must not override."
  [store-config]
  (some compressor-in (store-configs store-config)))

(defn with-compressor
  "`store-config` naming compressor `type` for the store as a whole."
  [store-config type]
  (assoc-in store-config [:config :encoding :compressor] {:type type}))

(defn with-default-compressor
  "`config` for a new database on `raw-store`: when its store config names no
  compressor and the store can write the default one, the store config names
  that. The store config is stored with the database, so the choice is made
  once, at creation; `connector` adopts it on every connect. Existing
  databases, and stores that keep values as they are (memory, LMDB), name
  none and write uncompressed as before."
  [config raw-store]
  (if (or (configured-compressor (:store config))
          (not (contains? (k/supported-compressors raw-store) default-compressor)))
    config
    (update config :store with-compressor default-compressor)))

(defn cbor-config
  "`store-config` as Datahike opens it: every tier writes its values as CBOR.
  Values are read by the serializer their own header names. The memory backend
  keeps values as they are, and konserve-lmdb writes CBOR by itself."
  [store-config]
  (letfn [(cbor [{:keys [backend] :as tier}]
            (let [named (or (get-in tier [:config :encoding :serializer])
                            (:default-serializer tier))]
              (when-not (contains? #{nil :BoringSerializer} named)
                (throw (ex-info (str "Datahike stores its values as CBOR; the store config names "
                                     (pr-str named) ". Remove the serializer from it.")
                                {:type :datahike.store/unsupported-serializer
                                 :serializer named})))
              (cond-> (dissoc tier :default-serializer)
                (not (contains? #{:tiered :memory} backend))
                (assoc-in [:config :encoding :serializer] :BoringSerializer)
                (:frontend-config tier) (update :frontend-config cbor)
                (:backend-config tier)  (update :backend-config cbor))))]
    (some-> store-config cbor)))

;; =============================================================================
;; Config as a stored record keeps it
;; =============================================================================

(def ^:private process-local-config-keys
  "Top-level config keys that describe the process, not the database. Every
   0.8 connect ignores them in a stored config: `ensure-stored-config-consistency`
   drops the cache sizes and always drops `:writer`, and `connect` strips
   `:remote-peer` from its own config. Readers of a stored record default them
   when absent. `:writer` and `:remote-peer` can carry a token.

   A deny-list on purpose: a key connect compares that a record no longer
   carried would make every connect naming it fail, on this release and on
   earlier ones. That is why `:allow-unsafe-config` stays (an explicit `false`
   is compared) and so does `:online-gc` (compared before #1233)."
  [:writer :remote-peer :search-cache-size :store-cache-size])

(defn- store-config->stored
  "The part of a store config a stored record keeps: `:backend` and `:id`, the
   store's identity (audit, connect's identity check and GC read them from a
   record), plus the compressor the database writes with, which connect
   adopts when its own store config names none. Everything else — paths, hosts,
   buckets, users, passwords, keys, tier configs, encryption settings — belongs
   to the process that opens the store and is not written into it."
  [store-config]
  (when store-config
    (let [compressor (configured-compressor store-config)]
      (cond-> (select-keys store-config [:backend :id])
        compressor (with-compressor compressor)))))

(defn config->stored
  "`config` as a record written into the store keeps it: head and commit
   records, and GC root records copied from them. The record keeps the
   settings the database was created with, which connect compares or adopts;
   the connecting process's store access details (credentials included) and
   its process-local settings stay out. Idempotent, so a record copied from
   another record (`versioning/branch!`, a GC pin) can pass through it again;
   nil stays nil."
  [config]
  (when config
    (cond-> (apply dissoc config process-local-config-keys)
      (contains? config :store) (update :store store-config->stored))))

(defn- apply-compressor
  "`raw-store` writing new values with the compressor `store-config` names for
  the store as a whole. konserve applies a compressor it is connected with
  itself; this covers one adopted from the stored config after connecting, and
  a tiered store, whose tiers konserve connects with their own configs."
  [raw-store store-config]
  (if-let [type (compressor-in store-config)]
    (try
      (k/assoc-compressor raw-store type)
      (catch #?(:clj Exception :cljs :default) e
        (throw (ex-info (str "This database writes with compressor " (pr-str type)
                             ", which this store or platform cannot write. "
                             (ex-message e))
                        {:type :datahike/compressor-unavailable
                         :compressor type}
                        e))))
    raw-store))

(defn add-cache-and-handlers
  "Wrap a raw konserve store with LRU cache and Datahike BTSet handlers.

   The cache improves read performance by keeping frequently accessed keys
   in memory. The handlers write and read index nodes.

   Also attaches two cells of `datahike.schema-cache`: the last key of the schema-meta,
   and the proof that it is durable. The proof belongs to the STORE
   rather than to a store id: sibling connections (branches) each build their own
   store over their own konserve connection, so a per-store cell is proven and
   dropped with the thing it makes a claim about, and two stores sharing an `:id`
   can never borrow each other's proof. See `datahike.schema-cache`."
  [raw-store config]
  (assoc
   (di/add-konserve-handlers
    config
    (kc/ensure-cache
     (apply-compressor raw-store (:store config))
     (atom (cache/lru-cache-factory {} :threshold (:store-cache-size config)))))
   ;; The keys and the cells' shapes are `datahike.schema-cache`'s; spelled out here rather than required, because
   ;; that namespace reads `datahike.config`, which reads this one. Two literal
   ;; keywords are a cheaper coupling than breaking that cycle open.
   :datahike/schema-meta-key (atom nil)
   :datahike/schema-meta-durable (atom nil)))

;; =============================================================================
;; Store Identity
;; =============================================================================

(defn store-identity
  "Returns the UUID that identifies the store.

   All konserve stores require an :id field containing a UUID.
   This is the stable identifier used for connection tracking,
   distributed coordination, and store matching."
  [config]
  (:id config))

(defn canonical-store-id
  "The live Konserve store's identity for write/GC coordination.

   Prefer the backend's attached/overridden `PStoreConfig` identity: a backend
   may collapse two configs that open the same physical bytes, which is required
   for a sound shared GC fence. `store-config` is only the compatibility fallback
   for stores constructed directly rather than through `konserve.store`."
  [store store-config]
  (or (kp/store-id store)
      (:id store-config)
      (throw (ex-info "A store used for coordinated writes has no identity."
                      {:type :datahike/store-id-missing}))))

;; =============================================================================
;; Ready Store (Tiered-Specific)
;; =============================================================================

(defmulti ready-store
  "Notify when the store is ready to use.

   Most backends are ready immediately after connection. The :tiered backend
   needs special handling to populate the memory frontend from the backend
   before use."
  {:arglists '([config store])}
  (fn [{:keys [backend]} _store]
    backend))

(defmethod ready-store :default [{:keys [opts]} _]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try- true)))

(defn- tiered-configs
  "`store-config`, a tiered store config, and every tiered store config nested
   in it."
  [store-config]
  (cons store-config
        (mapcat #(when (= :tiered (:backend %)) (tiered-configs %))
                [(:frontend-config store-config) (:backend-config store-config)])))

(defn- check-opt-out-tiers!
  "Refuse `:populate-on-connect? false` unless every tier in `tiers` reads
   frontend-first and writes through.

   Under `:read-policy :frontend-only` a key the frontend does not hold reads as
   absent. Every tier must also keep the backend authoritative and the frontend
   current at once. Under :write-behind and :frontend-only the frontend takes a
   write first, and an update of a key it does not hold starts from nothing:
   after a cold connect, adding a GC pin built a registry holding only the new
   pin, and GC trusted it. Under :write-around the frontend copy is evicted after
   the backend commit, asynchronously, so a GC can read the old registry in
   between. A tier with such a policy, nested or enclosing, leaves a store stale
   for the tier above it to read."
  [tiers]
  (doseq [tier tiers]
    (when (= :frontend-only (:read-policy tier))
      (throw (ex-info (str ":populate-on-connect? false needs :read-policy :frontend-first "
                           "on every tiered store: under :frontend-only a key the frontend "
                           "does not hold reads as absent.")
                      {:type :store/tiered-populate-required
                       :read-policy (:read-policy tier)})))
    (when-not (= :write-through (get tier :write-policy :write-through))
      (throw (ex-info (str ":populate-on-connect? false needs :write-policy :write-through "
                           "on every tiered store; got " (pr-str (:write-policy tier))
                           ". Other policies let the frontend go stale or start an "
                           "update from nothing.")
                      {:type :store/tiered-populate-required
                       :write-policy (:write-policy tier)})))))

(defn tiered-populate-on-connect?
  "Whether tiered store config `store-config` copies the backend into its
   frontend on connect (the default) — and refuse `:populate-on-connect?` where
   it cannot be honored.

   `false` (JVM only) makes the frontend fill by READ-THROUGH instead: under
   `:read-policy :frontend-first` (the default) a key missing from the frontend
   is read from the backend and cached. That is sound wherever the backend can
   be read synchronously, which on the JVM every konserve backend can. It is
   refused on ClojureScript, where the synchronous engine must never fall
   through to an asynchronous backend, and unless every tier reads frontend-first
   and writes through (`check-opt-out-tiers!`).

   The policy is read from the CONFIG, the source of truth, not from the
   cache-wrapped store record."
  [store-config]
  (let [v (get store-config :populate-on-connect? true)]
    (when-not (boolean? v)
      (throw (ex-info (str ":populate-on-connect? must be true or false; got " (pr-str v) ".")
                      {:type :store/invalid-populate-on-connect :value v})))
    (when-not v
      #?(:cljs (throw (ex-info (str "A :tiered store must populate its frontend on connect on "
                                    "ClojureScript: the synchronous engine cannot read through to "
                                    "an asynchronous backend. Remove :populate-on-connect? false.")
                               {:type :store/tiered-populate-required}))
         :clj (check-opt-out-tiers! (tiered-configs store-config))))
    v))

(defn validate-tiered-config!
  "Check `:populate-on-connect?` on a tiered store config and on every tiered
   store nested in it, before anything is opened or reused: `ready-store`
   checks each tier as it opens it, but a connection that is reused opens
   nothing. A tier that opts out needs every tier of the tree to qualify, the
   ones enclosing it too, which `ready-store` on that tier cannot see."
  [store-config]
  (when (= :tiered (:backend store-config))
    (let [tiers (tiered-configs store-config)]
      (run! tiered-populate-on-connect? tiers)
      (when (some #(false? (get % :populate-on-connect? true)) tiers)
        #?(:clj (check-opt-out-tiers! tiers)))))
  nil)

(defmethod ready-store :tiered [{:keys [opts frontend-config backend-config] :as store-config}
                                store]
  "Populate tiered store frontend from backend and sync on connect.

   This ensures:
   1. Memory frontend has cached data for immediate queries
   2. Subsequent sync handshakes send accurate timestamps (only fetch newer keys)

   `:populate-on-connect? false` (JVM only) skips the full copy; see
   `tiered-populate-on-connect?`."
  (async+sync (:sync? (or opts {:sync? true})) *default-sync-translation*
              (go-try-
               (let [populate? (tiered-populate-on-connect? store-config)]
                 ;; Config uses :frontend-config/:backend-config (avoids collision with :backend :tiered)
                 ;; Store record uses :frontend-store/:backend-store (field names in TieredStore)
                 (<?- (ready-store (assoc frontend-config :opts opts) (:frontend-store store)))
                 (<?- (ready-store (assoc backend-config :opts opts) (:backend-store store)))
                 (when populate?
                   (<?- (kt/sync-on-connect store kt/populate-missing-strategy opts)))
                 true))))

(defn refresh-tiered-frontend
  "Materialize every backend key that is still missing from a tiered frontend.

   Datahike's query and transaction engines deliberately remain synchronous.
   An asynchronous durable backend (S3 in a browser) is therefore usable only
   behind a complete synchronous frontend. `ready-store` establishes that
   invariant at connect. Moved persistent-set heads now hydrate their structural
   delta directly; this full-store synchronization remains the compatibility
   fallback for legacy index implementations that cannot expose that delta.

   The branch head must be read from the authoritative backend *before* this is
   called. S3's strongly consistent GET/LIST contract then guarantees that the
   following listing contains every object referenced by the observed head.
   Writes publish immutable objects before the mutable head, so after this call
   `stored->db` and the synchronous index engine cannot fall through to S3.

   This intentionally runs only when the observed Datahike commit id changed,
   not before every local transaction. Existing frontend keys are not fetched
   again."
  [store opts]
  (if (and (:frontend-store store) (:backend-store store))
    (kt/perform-sync (:frontend-store store)
                     (:backend-store store)
                     kt/populate-missing-strategy
                     opts)
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try- true))))
