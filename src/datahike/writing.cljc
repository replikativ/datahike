(ns datahike.writing
  "Manage all state changes and access to state of durable store."
  (:require #?(:cljs [is.simm.partial-cps.async :as pa :include-macros true])
            [datahike.connections :refer [invalidate-store-connections! closing]]
            [datahike.commit-delta :as delta]
            [datahike.constants :as c]
            [datahike.db :as db]
            [datahike.dependency-tracking :as tracking]
            [datahike.gc-guard :as guard]
            [datahike.gc :as gc]
            [datahike.gc-roots :as roots]
            [datahike.db.transaction :as dbtx]
            #?(:clj [datahike.backfill.capture :as capture])
            #?(:clj [datahike.backfill.admission :as avet-admission])
            #?(:clj [datahike.backfill.job :as avet-job])
            [datahike.db.utils :as dbu]
            [datahike.db.ids :as ids]
            [datahike.db.interface :as dbi]
            [datahike.index :as di]
            [datahike.index.interface :as dii]
            [datahike.index.persistent-set :as dip]
            [datahike.index.audit :as audit]
            [datahike.index.secondary :as sec]
            [datahike.store :as ds]
            [datahike.tools :as dt]
            #?(:cljs [datahike.tx-fn :as txf])
            [datahike.core :as core]
            [datahike.query :as dq]
            [datahike.config :as dc]
            [datahike.schema-cache :as sc]
            [datahike.tx-preds :as txp]
            [datahike.online-gc :as online-gc]
            [datahike.store-header :as sh]
            [konserve.core :as k]
            #?(:cljs [konserve.memory :refer [MemoryStore]])
            [konserve.protocols :as kp]
            [konserve.store :as ks]
            [replikativ.logging :as log]
            [hasch.core :refer [uuid squuid]]
            [hasch.platform]
            [clojure.core.async :as async :refer [go put! <!]]
            [superv.async #?(:clj :refer :cljs :refer-macros) [go-try- <?-]]
            [konserve.utils :refer [#?(:clj async+sync) multi-key-capable? *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]))

;; mapping to storage

(defonce ^:private value-caps-warning-emitted? (atom false))

(defn stored-db? [obj]
  ;; TODO use proper schema to match?
  (let [keys-to-check [:config :max-tx :max-t :op-count :hash :meta]]
    (and (every? #(contains? obj %) keys-to-check)
         (or (contains? obj :indexes)
             (every? #(contains? obj %) [:eavt-key :aevt-key :avet-key])))))

(def ^:private stored-head-identity-keys
  "Persisted fields that determine a database materialized from a legacy head.

   Current heads carry a commit id. Older heads do not, so a shared writer needs
   a complete non-persistent comparison token to retain an unchanged live
   secondary generation without becoming blind to a foreign update. The primary
   indexes are compared by the addresses of their roots."
  [:merkle-roots :schema-meta-key :secondary-index-keys
   :schema :rschema :system-entities :ref-ident-map :ident-ref-map
   :max-tx :max-t :max-schema-id :tx-count :op-count :hash :meta :avet-build :avet-build-result])

(defn- stored-head-identity [stored]
  (-> (assoc stored :merkle-roots (delta/merkle-roots stored))
      (select-keys stored-head-identity-keys)
      (update :meta dissoc :datahike/commit-id)))

(defn get-and-clear-pending-kvs!
  "Retrieves and clears pending key-value pairs from the store's pending-writes atom.
  Assumes :pending-writes in store's storage holds an atom of a collection of [key value] pairs."
  [store]
  (let [pending-writes-atom (-> store :storage :pending-writes) ; Assumes :storage key holds the CachedStorage
        kvs-to-write (atom [])]
    (when pending-writes-atom
      ;; Atomically get current KVs and reset the pending-writes atom.
      (swap! pending-writes-atom (fn [old-kvs] (reset! kvs-to-write old-kvs) [])))
    @kvs-to-write))

(defn- delivered
  "Return an already-delivered awaitable in the core.async dialect used by the
   commit path."
  [value]
  (let [ch (async/promise-chan)]
    (put! ch value)
    ch))

#?(:clj
   (defn- throw-if-lifecycle-failure [value]
     (cond
       (instance? Error value)
       (throw (ex-info "Fatal error during secondary index lifecycle."
                       {:type :fatal-commit-error}
                       value))

       (instance? Throwable value) (throw value)
       :else value)))

#?(:clj
   (defn- take-result!! [awaitable]
     (throw-if-lifecycle-failure (async/<!! awaitable))))

#?(:clj
   (defn- invoke-lifecycle [f]
     (try
       (f)
       (catch Throwable failure
         (throw-if-lifecycle-failure failure)))))

#?(:clj
   (defonce ^:private unresolved-secondary-publications*
     ;; An indeterminate mutable-head write may still land after its caller has
     ;; received an error. Keep the preparation handles strongly reachable so
     ;; their lightweight generation fences survive until an authoritative
     ;; primary-head read reconciles the attempt. Durable/cross-process
     ;; ownership is supplied by Konserve's publisher protocol; this registry
     ;; is the exact in-process half of the same lifecycle.
     (atom {})))

#?(:clj
   (defn ^:no-doc unresolved-secondary-publications
     "Return diagnostics for primary publications whose outcomes still need
      reconciliation. Preparation handles and causes stay private."
     []
     (into {}
           (map (fn [[attempt-id {:keys [branch index-idents observed-at
                                         head-proven? retry-status]}]]
                  [attempt-id {:branch branch
                               :index-idents index-idents
                               :head-proven? head-proven?
                               :retry-status retry-status
                               :observed-at observed-at}]))
           @unresolved-secondary-publications*)))

#?(:clj
   (defn ^:no-doc prepare-secondary-generations
     "Prepare every durable secondary index and retain each preparation in
      `prepared*` as soon as it exists, so a later failure can abort a partial
      prepare set. Transient indices are not persisted."
     [db prepared* attempt-id]
     (go-try-
      (loop [entries (seq (:secondary-indices db))
             prepared-db db
             key-maps {}]
        (if-let [[idx-ident idx] (first entries)]
          (if (= :building
                 (get-in db [:schema idx-ident :db.secondary/status]))
            ;; A partial backfill is not a publishable generation. Its pointer
            ;; and audit root are deliberately omitted by db->stored.
            (recur (next entries) prepared-db key-maps)
            (if (sec/durable-secondary? idx)
              (let [preparation
                    (throw-if-lifecycle-failure
                     (<?- (invoke-lifecycle
                           #(sec/-sec-prepare
                             idx {:store (:store db)
                                  :branch (get-in db [:config :branch])
                                  :index-ident idx-ident
                                  :attempt-id attempt-id
                                  :base-primary-commit-id
                                  (get-in db [:meta :datahike/commit-id])}))))]
                (when-not (satisfies? sec/IPreparedSecondaryGeneration preparation)
                  (throw (ex-info "A durable secondary index returned an invalid prepared generation."
                                  {:type :invalid-secondary-preparation
                                   :index-ident idx-ident
                                   :value preparation})))
                ;; Retain the handle before consulting it so accessor or validation
                ;; failures can still abort an already-created durable generation.
                (swap! prepared* assoc idx-ident preparation)
                (let [prepared-index (invoke-lifecycle
                                      #(sec/-sec-generation-index preparation))
                      _ (when-not (and (satisfies? sec/ISecondaryIndex prepared-index)
                                       (satisfies? sec/IDurableSecondaryIndex prepared-index))
                          (throw (ex-info "A preparation must expose a pinned durable secondary index."
                                          {:type :invalid-prepared-secondary-index
                                           :index-ident idx-ident})))
                      key-map (invoke-lifecycle
                               #(sec/validate-generation-key-map
                                 (sec/-sec-generation-key-map prepared-index)))]
                  (recur (next entries)
                         (assoc-in prepared-db [:secondary-indices idx-ident]
                                   prepared-index)
                         (assoc key-maps idx-ident key-map))))
              (recur (next entries) prepared-db key-maps)))
          {:db prepared-db :key-maps key-maps})))))

#?(:clj
   (defn ^:no-doc release-secondary-generations!
     [preparations outcome]
     (go-try-
      (let [attempt-id (:attempt-id outcome)]
        (when (and (= :unknown (:status outcome)) attempt-id (seq preparations))
          (swap! unresolved-secondary-publications*
                 assoc attempt-id
                 {:preparations preparations
                  :store (:store outcome)
                  :branch (:branch outcome)
                  :primary-commit-id (:primary-commit-id outcome)
                  :secondary-index-keys (:secondary-index-keys outcome)
                  :head-proven? false
                  :retry-status nil
                  :index-idents (vec (keys preparations))
                  :observed-at (java.time.Instant/now)}))
        (let [failures (atom {})]
          (doseq [[idx-ident preparation] preparations]
            (try
              (throw-if-lifecycle-failure
               (<?- (invoke-lifecycle
                     #(sec/-sec-release preparation outcome))))
              (catch Throwable release-error
                ;; Cleanup never controls visibility. In particular, a committed or
                ;; ambiguous head may already name this generation, so a release
                ;; failure is logged and may not turn it into a retry or deletion.
                (swap! failures assoc idx-ident release-error)
                (log/warn :datahike/secondary-generation-release-failed
                          {:index idx-ident
                           :outcome (dissoc outcome :cause :store)
                           :error release-error}))))
          (when (and attempt-id
                     (#{:committed :aborted} (:status outcome)))
            (if (empty? @failures)
              (swap! unresolved-secondary-publications* dissoc attempt-id)
              ;; A definitive visibility outcome does not make failed guard
              ;; completion disposable. Retain the preparation handles for
              ;; both root and abort retries; otherwise an abort failure can
              ;; lose the only strong reference protecting its CAS objects.
              (swap! unresolved-secondary-publications*
                     assoc attempt-id
                     {:preparations preparations
                      :store (:store outcome)
                      :branch (:branch outcome)
                      :primary-commit-id (:primary-commit-id outcome)
                      :secondary-index-keys (:secondary-index-keys outcome)
                      :head-proven? (= :committed (:status outcome))
                      :retry-status (:status outcome)
                      :index-idents (vec (keys @failures))
                      :observed-at (java.time.Instant/now)})))
          {:failures @failures})))))

#?(:clj
   (defn- commit-descends-from?
     "Conservatively prove that `head-cid` has `ancestor-cid` in its immutable
      commit graph. A missing/disabled graph returns false; it never licenses
      publication cleanup."
     [store head-cid ancestor-cid]
     (go-try-
      (loop [frontier (if head-cid [head-cid] [])
             visited #{}
             remaining 10000]
        (cond
          (some #{ancestor-cid} frontier) true
          (or (empty? frontier) (zero? remaining)) false
          :else
          (let [cid (peek frontier)
                frontier (pop frontier)]
            (if (contains? visited cid)
              (recur frontier visited remaining)
              (let [stored (<?- (k/get store cid nil {:sync? false}))
                    parents (get-in stored [:meta :datahike/parents] #{})]
                (recur (into frontier (remove visited parents))
                       (conj visited cid)
                       (dec remaining))))))))))

#?(:clj
   (defn ^:no-doc reconcile-secondary-publication!
     "Resolve an indeterminate publication after an authoritative read proves
      that its primary head landed. Returns an awaitable yielding true when an
      attempt was found, false when it was already resolved. A missing head is
      not by itself a definitive abort while its write can still arrive."
     [attempt-id]
     (go-try-
      (if-let [{:keys [preparations store branch primary-commit-id
                       secondary-index-keys head-proven? retry-status]}
               (get @unresolved-secondary-publications* attempt-id)]
        (if (= :aborted retry-status)
          (let [result
                (<?- (release-secondary-generations!
                      preparations {:status :aborted
                                    :attempt-id attempt-id
                                    :branch branch}))]
            (empty? (:failures result)))
          (let [head (when-not head-proven?
                       (<?- (k/get store branch nil {:sync? false})))
                head-cid (get-in head [:meta :datahike/commit-id])
                same-roots? (and (seq secondary-index-keys)
                                 (= secondary-index-keys
                                    (:secondary-index-keys head)))
                expected (when (and (not head-proven?)
                                    head-cid
                                    (not= primary-commit-id head-cid)
                                    (not same-roots?))
                           (<?- (k/get store primary-commit-id nil
                                       {:sync? false})))
                descendant? (and expected
                                 (= primary-commit-id
                                    (get-in expected [:meta :datahike/commit-id]))
                                 (= secondary-index-keys
                                    (:secondary-index-keys expected))
                                 (<?- (commit-descends-from?
                                       store head-cid primary-commit-id)))
                landed? (or head-proven?
                            (and (= primary-commit-id head-cid)
                                 (= secondary-index-keys
                                    (:secondary-index-keys head)))
                            same-roots?
                            descendant?)]
            (if landed?
              (let [result
                    (<?- (release-secondary-generations!
                          preparations {:status :committed
                                        :attempt-id attempt-id
                                        :store store
                                        :branch branch
                                        :primary-commit-id primary-commit-id
                                        :secondary-index-keys secondary-index-keys}))]
                (empty? (:failures result)))
              false)))
        false))))

(defn- durable-trees?
  "Whether the primary indexes of `config` are trees that a commit writes to a store."
  [config]
  (and (= :datahike.index/persistent-set (:index config))
       (not= :memory (get-in config [:store :backend]))))

(def ^:private index-roots
  "The primary indexes of a database, and where a record has the root of each."
  {:eavt :eavt-root, :aevt :aevt-root, :avet :avet-root
   :temporal-eavt :temporal-eavt-root
   :temporal-aevt :temporal-aevt-root
   :temporal-avet :temporal-avet-root})

(defn- roots-of
  "`{:eavt-root node …}` with what `root-of` has for the indexes of `db`."
  [db root-of]
  (into {}
        (keep (fn [[index root-key]]
                (when-let [root (some-> (get db index) root-of)] [root-key root])))
        index-roots))

(defn ^:no-doc held-roots
  "The roots that the indexes of `db` hold themselves, as a resolved commit record has them
   (`datahike.commit-delta`). The store need not have an object for them, so whoever hands
   the indexes on has to hand these on with them."
  [db]
  (when (durable-trees? (:config db))
    (roots-of db di/-held-root)))

(defn- db->stored*
  "Maps memory db to storage layout. Durable secondary key-maps must already
   have been prepared; serialization never invokes an adapter. The primary indexes are
   stored as they are: `flush-record` flushes them first."
  [db flush? prepared-secondary-index-keys]
  (when-not (dbu/db? db)
    (log/raise "Argument is not a database."
               {:type     :argument-is-not-a-db
                :argument db}))
  (let [{:keys [eavt aevt avet temporal-eavt temporal-aevt temporal-avet
                schema rschema system-entities ident-ref-map ref-ident-map config
                op-count hash meta store]} db
        schema-meta {:schema schema
                     :rschema rschema
                     :system-entities system-entities
                     :ident-ref-map ident-ref-map
                     :ref-ident-map ref-ident-map}
        schema-meta-key (sc/key-of store schema-meta)
        ;; Prepare schema meta KV pair for writing, but don't write it here —
        ;; and do NOT record it as written here either. This function is called
        ;; on paths that never write at all (`datahike.cbor` projects a db onto
        ;; the wire with `(db->stored db false)`) and on paths that can still
        ;; throw before the batch lands, so marking here would claim durability
        ;; for a blob nothing ever stored. The commit marks it once the write has
        ;; been awaited; see `datahike.schema-cache`.
        schema-meta-kv-to-write (when-not (sc/schema-meta-durable?
                                           store schema-meta-key
                                           (sc/re-assert-after-ms config))
                                  [schema-meta-key schema-meta])]
    (when-not (sc/cache-has? schema-meta-key)
      (sc/cache-miss schema-meta-key schema-meta))
    (let [history? (:keep-history? config)
          temporal-eavt (when history? temporal-eavt)
          temporal-aevt (when history? temporal-aevt)
          temporal-avet (when history? temporal-avet)
          ;; Secondary indices manage their own storage (Lucene files,
          ;; konserve, mmap) so they must always be flushed regardless of
          ;; the primary store backend.
          secondary-index-keys
          (when flush?
            (let [;; Carry opaque committed addresses even in a runtime that
                  ;; cannot instantiate their adapters.  In particular, a CLJS
                  ;; writer may share a store with JVM Scriptum/Stratum/Proximum
                  ;; readers.  Lack of a live CLJS adapter is not authorization
                  ;; to delete the generation from the next root.
                  carried (into {}
                                (filter (fn [[ident _]]
                                          (and (get-in db [:schema ident
                                                           :db.secondary/type])
                                               (not= :building
                                                     (get-in db [:schema ident
                                                                 :db.secondary/status])))))
                                (:secondary-index-keys db))
                  unavailable (seq (remove #(contains? (:secondary-indices db) %)
                                           (keys carried)))
                  _ (when unavailable
                      (throw
                       (ex-info
                        (str "Cannot publish a database update while committed durable "
                             "secondary generations are unavailable in this runtime. "
                             "Restore their adapters, or explicitly remove and rebuild "
                             "the secondary schema before writing.")
                        {:type :secondary/unavailable-durable-generations
                         :index-idents (vec unavailable)})))]
              #?(:clj
                 (let [durable-ready-idents
                       (into #{}
                             (keep (fn [[idx-ident idx]]
                                     (when (and (sec/durable-secondary? idx)
                                                (not= :building
                                                      (get-in db [:schema idx-ident
                                                                  :db.secondary/status])))
                                       idx-ident)))
                             (:secondary-indices db))
                       _ (when (and (seq durable-ready-idents)
                                    (nil? prepared-secondary-index-keys))
                           (throw (ex-info
                                   "Durable secondary indices must be prepared before serializing a database root."
                                   {:type :secondary/unprepared-durable-indices
                                    :index-idents durable-ready-idents})))
                       missing-preparations
                       (when (some? prepared-secondary-index-keys)
                         (seq (remove #(contains? prepared-secondary-index-keys %)
                                      durable-ready-idents)))
                       _ (when missing-preparations
                           (throw (ex-info
                                   "Prepared secondary key maps are missing durable indices."
                                   {:type :secondary/missing-prepared-generations
                                    :index-idents (vec missing-preparations)})))
                       prepared (or prepared-secondary-index-keys {})]
                   ;; A prepared generation supersedes its carried predecessor.
                   ;; Removal remains explicit: retracting the schema entry is
                   ;; what removes the carried address.
                   (not-empty (merge carried prepared)))
                 :cljs (not-empty carried))))
          ;; Audit roots: per-index content-addressed UUIDs that feed
          ;; into the commit-id via merkle-leaves.
          ;;
          ;; Primary indexes implement IAuditable: their flushed instance
          ;; carries the merkle root (e.g. PSS `_address` is post-flush).
          ;;
          ;; Secondary roots come from the exact prepared generation: either
          ;; its immutable live view implements IAuditable or its key-map
          ;; carries a truthful :merkle-root. An opaque immutable generation ID
          ;; is not a Merkle root and must omit that key.
          safe-root      (fn [x]
                           (when x
                             (try (audit/-merkle-root x)
                                  (catch #?(:clj Throwable :cljs js/Error) _ nil))))
          sec-roots      (when (seq (:secondary-indices db))
                           (not-empty
                            (reduce-kv
                             (fn [acc idx-ident idx]
                               (if (= :building
                                      (get-in db [:schema idx-ident :db.secondary/status]))
                                 acc
                                 (assoc acc idx-ident
                                        (or (safe-root idx)
                                            (:merkle-root
                                             (get secondary-index-keys idx-ident))))))
                             {} (:secondary-indices db))))
          merkle-roots
          (cond-> {:eavt-key (safe-root eavt)
                   :aevt-key (safe-root aevt)
                   :avet-key (safe-root avet)}
            (:keep-history? config)
            (assoc :temporal-eavt-key (safe-root temporal-eavt)
                   :temporal-aevt-key (safe-root temporal-aevt)
                   :temporal-avet-key (safe-root temporal-avet))
            sec-roots
            (assoc :secondary sec-roots))
          ;; Detach index roots before they enter the store: a stored value
          ;; must never carry a live storage handle. Serializing backends
          ;; strip it anyway (the canonical write handler); this makes the
          ;; same invariant hold for identity-preserving stores (tiered
          ;; memory frontend), which would otherwise cache the live root
          ;; with this connection's storage inside. stored->db rebinds.
          detach (fn [idx] (di/with-storage (:index config) idx nil))]
      [schema-meta-kv-to-write
       (merge
        (select-keys db ids/allocator-keys)
        {:schema-meta-key  schema-meta-key
         :config          config
         :meta            meta
         :hash            hash
         :op-count        op-count
         :merkle-roots    merkle-roots
         :eavt-key        (detach eavt)
         :aevt-key        (detach aevt)
         :avet-key        (detach avet)}
        (when (:keep-history? config)
          {:temporal-eavt-key (detach temporal-eavt)
           :temporal-aevt-key (detach temporal-aevt)
           :temporal-avet-key (detach temporal-avet)})
        ;; Only durable job metadata crosses this boundary. Local journal paths,
        ;; cursors, pending effects, candidate roots and leases stay process-local.
        (select-keys db [:avet-build :avet-build-result])
        (when secondary-index-keys
          {:secondary-index-keys secondary-index-keys}))])))

(defn db->stored
  "Maps memory db to storage layout. `flush?` says that it is for storing. The primary
   indexes have to be flushed already then."
  ([db flush?] (db->stored* db flush? nil))
  ([db flush? prepared-secondary-index-keys]
   (db->stored* db flush? prepared-secondary-index-keys)))

(def ^:dynamic *on-secondary-restore-failure*
  "What to do when a secondary index that EXISTS in storage cannot be restored.

   `:fail` (default) aborts materialization — see `restore-secondary-indices` for
   why silently continuing loses the index for good. `:drop` comes up without it
   for degraded reads, but the resulting database is deliberately read-only:
   publishing while an adapter is absent could carry a stale generation. Remove
   the secondary schema explicitly before writing if its primary values make it
   rebuildable.

   Not a config key: it is a property of the PROCESS doing the restoring, not of
   the database, and the stored config is the wrong place to record it."
  :fail)

(defn- restore-secondary-indices
  "Restore secondary index instances from stored key-maps.
   For durable indices (IDurableSecondaryIndex), restores from immutable storage.
   Transient indices with no key-map are created empty and need backfill. A
   stored key-map for a transient adapter is rejected: silently rebuilding would
   discard authoritative state while pretending the same snapshot was opened.

   A failure to restore an index THAT HAS A STORED KEY-MAP aborts the whole
   materialization. Dropping it instead — which is what this did — produces a db
   that is indistinguishable from one whose index has simply never been built:
   `finalize-secondary-indices` then creates a fresh empty instance on the next
   transaction, the commit overwrites the stored key-map with that empty one, and
   the index is durably gone. Nothing detects it afterwards, because an empty
   index and a lost index look the same. Failing at connect is recoverable; that
   is not.

   An index with NO stored key-map is a different case and still yields an empty
   skeleton: there is nothing to lose, and backfill is the normal path.

   Binding `*on-secondary-restore-failure*` to `:drop` permits degraded reads for
   a deployment that would rather inspect/export the primary than remain down.
   It does not permit writes until the adapter is restored or the secondary is
   explicitly removed. It logs at ERROR, not WARN."
  [schema ident-ref-map secondary-index-keys store store-id]
  #?(:clj
     (reduce-kv
      (fn [acc ident entry]
        (if (and (map? entry) (:db.secondary/type entry))
          (let [idx-type (:db.secondary/type entry)
                idx-attrs (set (:db.secondary/attrs entry))
                close-all! (fn [indices]
                             (doseq [[_ idx] indices]
                               (when (instance? java.io.Closeable idx)
                                 (try
                                   (.close ^java.io.Closeable idx)
                                   (catch Throwable close-e
                                     (log/warn :datahike/secondary-index-close-failed
                                               {:error (.getMessage close-e)}))))))
                ;; A key-map written while the schema says :building is, at
                ;; best, a partial snapshot from an older Datahike. Ignore it
                ;; and rebuild from the primary index instead.
                key-map (when-not (= :building (:db.secondary/status entry))
                          (get secondary-index-keys ident))
                idx-config (cond-> (merge (:db.secondary/config entry)
                                          {:attrs idx-attrs
                                           ::sec/index-ident ident
                                           ::sec/store store
                                           ::sec/store-id store-id})
                             (seq ident-ref-map)
                             (assoc :ident-ref-map ident-ref-map)
                             (= :building (:db.secondary/status entry))
                             (assoc ::sec/build-attempt (random-uuid)))]
            (try
              (let [skeleton (sec/create-index idx-type idx-config nil)]
                (cond
                  (and key-map (satisfies? sec/IDurableSecondaryIndex skeleton))
                  ;; Restore from durable storage. The skeleton existed
                  ;; only to satisfy the protocol check; close its native
                  ;; resources (e.g. Lucene's per-branch write lock)
                  ;; before `-sec-restore` opens its own writer at the
                  ;; same path/branch — otherwise the two contend.
                  (do (when (instance? java.io.Closeable skeleton)
                        (try (.close ^java.io.Closeable skeleton)
                             (catch Exception _)))
                      (assoc acc ident (sec/-sec-restore skeleton store key-map)))

                  key-map
                  (do
                    ;; This skeleton is not transferred into the accumulator.
                    ;; Close it before raising, including for an adapter whose
                    ;; factory acquired native state before revealing that it
                    ;; cannot restore the stored generation.
                    (close-all! [[ident skeleton]])
                    (throw (ex-info
                            (str "Secondary index " (pr-str ident)
                                 " has a stored durable generation, but its adapter "
                                 "does not implement IDurableSecondaryIndex.")
                            {:type :secondary/stored-generation-with-transient-adapter
                             :index-ident ident
                             :key-map key-map})))

                  ;; No stored keys — empty index, needs backfill
                  :else
                  (assoc acc ident skeleton)))
              (catch Throwable e
                (cond
                  (instance? Error e)
                  (do
                    (close-all! acc)
                    (throw e))

                  (and key-map (not= :drop *on-secondary-restore-failure*))
                  (do
                    ;; Nobody will ever hold the indices restored before this
                    ;; one: the accumulator dies with the raise. Close them, or
                    ;; each failed attempt strands another native writer — and
                    ;; for a lock-holding backend (Lucene) the leaked lock is
                    ;; what makes the NEXT attempt fail too, turning a transient
                    ;; failure into a permanent one.
                    (close-all! acc)
                    (log/raise "Could not restore a secondary index that exists in storage. Bind datahike.writing/*on-secondary-restore-failure* to :drop only to come up for degraded reads; writes remain refused until the adapter is restored or the secondary schema is explicitly removed."
                               {:type  :secondary-index-restore-failed
                                :ident ident
                                :index-type idx-type
                                :error e}))

                  :else
                  (do
                    (log/error :datahike/secondary-index-restore-failed
                               {:ident ident :has-stored-index? (some? key-map)
                                :error (.getMessage e)})
                    acc)))))
          acc))
      {} schema)
     :cljs {}))

(defn- read-schema-meta [store stored-db {:keys [sync?] :as opts}]
  ;; A snapshot holds the schema itself. Only head hydration needs to wait
  ;; for a tiered cache fill on a miss. Neither read proves durability.
  (async+sync sync? *default-sync-translation*
              (go-try-
               (when-let [key (:schema-meta-key stored-db)]
                 (or (sc/cache-lookup key)
                     (if-let [value (<?- (k/get store key nil opts))]
                       (do (sc/cache-miss key value) value)
                       (log/raise "Schema metadata missing from store. The commit names a schema-meta key that no value is stored under, so its schema cannot be reconstructed."
                                  {:type :schema-meta-missing
                                   :schema-meta-key key
                                   :commit-id (get-in stored-db [:meta :datahike/commit-id])
                                   :branch (get-in stored-db [:config :branch])})))))))

(defn- materialize-db [stored-db store schema-meta]
  (let [{:keys [eavt-key aevt-key avet-key
                temporal-eavt-key temporal-aevt-key temporal-avet-key
                eavt-root aevt-root avet-root
                temporal-eavt-root temporal-aevt-root temporal-avet-root
                secondary-index-keys
                schema rschema system-entities ref-ident-map ident-ref-map
                config max-tx op-count hash meta]
         :or   {op-count 0}} stored-db
        effective-schema (or (:schema schema-meta) schema)
        legacy-hash? (and (:attribute-refs? config) (not (:datahike/hash-includes-system-datoms? meta)))
        hash (if legacy-hash?
               (+ hash (db/restore-system-datom-hash effective-schema
                                                     (or (:system-entities schema-meta) system-entities)))
               hash)
        meta (cond-> meta legacy-hash? (assoc :datahike/hash-includes-system-datoms? true))
        ;; A partial key-map from an older release must not survive merely
        ;; because stored->db retained it for the carry-forward path.
        secondary-index-keys
        (not-empty
         (into {}
               (remove (fn [[ident _]]
                         (= :building
                            (get-in effective-schema [ident :db.secondary/status]))))
               secondary-index-keys))
        effective-ident-ref-map (or (:ident-ref-map schema-meta) ident-ref-map)
        sec-indices (restore-secondary-indices
                     effective-schema effective-ident-ref-map
                     secondary-index-keys store
                     (ds/canonical-store-id store (:store config)))
        ;; A rebuildable index has no durable generation. A stored :ready
        ;; status describes the committed schema, not a newly connected
        ;; process's empty skeleton; fail it closed until recovery has replayed
        ;; AEVT. Without this runtime transition a reconnect silently answers
        ;; from an empty index forever.
        transient-idents (into #{}
                               (keep (fn [[ident idx]]
                                       (when (and (not (sec/durable-secondary? idx))
                                                  (= :ready
                                                     (get-in effective-schema
                                                             [ident :db.secondary/status])))
                                         ident)))
                               sec-indices)
        runtime-schema (reduce (fn [s ident]
                                 (-> s
                                     (assoc-in [ident :db.secondary/status] :building)
                                     (assoc-in [ident :db.secondary/building-since-tx]
                                               max-tx)))
                               effective-schema transient-idents)
        runtime-schema-meta (assoc schema-meta :schema runtime-schema)
        empty       (db/empty-db nil config store)
        ;; Bind each index to THIS connection's storage (as a copy). Stored
        ;; values are storage-detached (db->stored) and deserializing
        ;; backends bind on read anyway, but identity-preserving stores
        ;; (tiered memory frontend) return the stored object as-is — so
        ;; binding must happen here, at materialization, for every backend.
        ;;
        ;; A root the record has itself (`delta/resolve-roots`, or a db sent by
        ;; a peer) goes into the COPY, never into the stored record's index —
        ;; the record may be shared through the store's cache by every reader
        ;; of this key, and shared objects are read-only (the cross-version
        ;; projection lesson, persistent-sorted-set #19). The with-storage copy
        ;; is owned and unpublished, so the seed mutation is single-threaded by
        ;; construction.
        attach (fn [idx root]
                 (cond-> (di/with-storage (:index config) idx (:storage store))
                   root (di/-seed-root! root)))]
    ;; A value of its own for the query result cache: what was stored cannot
    ;; name it (`db->stored` keeps a `with` result's parent commit id).
    (db/new-snapshot
     (merge
      (assoc (merge empty (select-keys stored-db ids/allocator-keys))
             :config config
             :meta meta
             :schema runtime-schema
             :hash hash
             :op-count op-count
             :eavt (attach eavt-key eavt-root)
             :aevt (attach aevt-key aevt-root)
             :avet (attach avet-key avet-root)
             :temporal-eavt (attach temporal-eavt-key temporal-eavt-root)
             :temporal-aevt (attach temporal-aevt-key temporal-aevt-root)
             :temporal-avet (attach temporal-avet-key temporal-avet-root)
             :rschema rschema
             :system-entities system-entities
             :ident-ref-map ident-ref-map
             :ref-ident-map ref-ident-map
             :store store)
     ;; Kept on the db so the next db->stored can carry forward the pointer of
     ;; an index whose restore failed (see there). Only when there is one: an
     ;; explicit nil would make every db built from storage unequal to the
     ;; same db built in memory.
      (select-keys stored-db [:avet-build :avet-build-result])
      (when (seq secondary-index-keys)
        {:secondary-index-keys secondary-index-keys})
      (when (seq sec-indices)
        {:secondary-indices sec-indices})
     ;; Runtime-only identity for cid-less legacy heads. db->stored deliberately
     ;; does not include this field.
      (when-not (get-in stored-db [:meta :datahike/commit-id])
        {::stored-head-identity (stored-head-identity stored-db)})
      runtime-schema-meta))))

(defn- complete-record
  "`stored-db` with the settings of the store header, without which it is no database."
  [store stored-db]
  (let [stored-db (sh/with-header-settings store stored-db)]
    (when-not (contains? (:config stored-db) :index)
      (log/raise "A commit record can be read only through a store that was opened with its header."
                 {:type :datahike/record-without-settings
                  :commit-id (get-in stored-db [:meta :datahike/commit-id])}))
    stored-db))

(defn- writable-snapshot
  "The db of `stored-db`, on which a commit can build: what that needs to know of the record
   is kept with the store."
  [stored-db store opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (let [stored-db   (complete-record store stored-db)
                     schema-meta (<?- (read-schema-meta store stored-db opts))
                     resolved    (<?- (delta/resolve-roots store stored-db opts))]
                 (delta/remember! store (delta/state resolved) nil)
                 (materialize-db resolved store schema-meta)))))

(defn stored->db
  "Constructs in-memory db instance from stored map value."
  [stored-db store]
  (writable-snapshot stored-db store {:sync? true}))

#?(:cljs
   (defn load-stored-db
     "`stored->db` for a store that has to be awaited."
     [stored-db store sync?]
     (writable-snapshot stored-db store {:sync? sync?})))

(defn- read-only-snapshot [stored-db store sync?]
  (async+sync sync? *default-sync-translation*
              (go-try-
               (let [stored-db   (complete-record store stored-db)
                     schema-meta (<?- (read-schema-meta store stored-db {:sync? sync?}))
                     resolved    (<?- (delta/resolve-roots store stored-db {:sync? sync?}))]
                 (binding [*on-secondary-restore-failure* :drop]
                   (materialize-db resolved store schema-meta))))))

(defn stored->db-read-only
  "`stored->db` for a db that can never be written back — a historical commit, a
   branch loaded as a value, a reader-materialized db.

   The reason [[*on-secondary-restore-failure*]] defaults to `:fail` is that a
   dropped index would be overwritten with an empty one by the NEXT COMMIT on
   that db. A db nothing can commit cannot lose an index that way, so failing
   here buys no safety and costs availability: it turns a history walk into a
   hard error whenever an index backend is momentarily unrestorable — which for
   scriptum, whose Lucene directory holds a per-branch write lock, is simply
   \"a writer is running\".

   Use this ONLY where the db is a value handed to the caller AND no writer
   reads an index off it. `deref-conn` does hand back a value — it never
   `reset!`s the connection — but it must still keep `:fail`, because
   `versioning/branch!` takes `(:secondary-indices @conn)` as its LIVE index set
   and writes the resulting key-map as the new branch record's
   `:secondary-index-keys`. An index dropped from that deref is simply absent
   from the reduce, so the new branch is created without its pointer — the same
   durable loss, one level removed."
  ([stored-db store]
   (read-only-snapshot stored-db store true))
  ([stored-db store sync?]
   (read-only-snapshot stored-db store sync?)))

(defn reload-head
  "`old` itself when `stored` is the very commit `old` already is, otherwise a
   fresh in-memory db built from `stored`.

   A record with no cid uses the complete persisted-head identity cached by
   `stored->db`. This retains an unchanged legacy head's live secondary handles
   while still rebuilding after any primary root, schema, secondary generation,
   transaction boundary, hash, or metadata change.

   Identity is the commit-id: the same cid means the same stored record, hence
   the same primary index roots AND the same secondary-index key-maps, so there
   is nothing to rebuild and nothing to re-open — which is what makes a re-read
   cheap enough to do per transaction. A moved head rebuilds everything,
   secondary indices included; index creation and removal ride on the cid too.

   The runtime config and the `:writer` are carried over from `old`: neither
   lives in storage (`:writer` is the connection's own transactor), and dropping
   it would leave the connection without a transactor."
  ([old stored store] (reload-head old stored store nil nil))
  ([old stored store head-revision] (reload-head old stored store head-revision nil))
  ([old stored store head-revision materialized]
   (let [stored-cid (get-in stored [:meta :datahike/commit-id])
         same-head? (if stored-cid
                      (= stored-cid (get-in old [:meta :datahike/commit-id]))
                      (= (stored-head-identity stored)
                         (::stored-head-identity old)))
         ;; The konserve revision the head blob was AT when we read it, carried on
         ;; the db so a later commit can fence its head write against it. Distinct
         ;; from the commit-id: the cid identifies datahike's state, the revision
         ;; identifies the STORAGE write, and only the latter is what konserve can
         ;; compare-and-set on. Kept as an internal top-level field so it travels
         ;; with the db through the writer loop, but never enters db->stored,
         ;; public database metadata, or the content-derived commit id.
         ;; Re-stamp only a changed revision: an unmoved head then comes back as
         ;; the very db the caller holds, not an equal copy.
         stamp (fn [db] (cond-> db
                          (and head-revision (not= head-revision (::head-revision db)))
                          (assoc ::head-revision head-revision)))]
     (if same-head?
       ;; Unmoved head: the db is unchanged, but the revision may not be — the blob
       ;; can have been rewritten with identical content. Take the fresh one.
       (stamp old)
       (stamp (assoc (or materialized
                         (stored->db (assoc stored :config (:config old)) store))
                     :writer (:writer old)))))))

(def ^:private primary-index-keys
  [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet])

(defn- hydrate-moved-head
  "Materialize a moved persistent-set head without enumerating the store.

   Wait for tiered read-through on schema and index misses so synchronous
   readers can use the changed index pages immediately. Shared subtrees
   are pruned by persistent-sorted-set."
  [old stored store sync?]
  (async+sync sync? *default-sync-translation*
              (go-try-
               (let [walk-opts {:sync? sync? :await-read-through? true}
                     new-db (<?- (writable-snapshot (assoc stored :config (:config old)) store walk-opts))]
                 #?(:clj
                    (doseq [index-key primary-index-keys]
                      (let [old-index (get old index-key)
                            new-index (get new-db index-key)]
                        (when (and old-index new-index)
                          (dip/walk-index-delta old-index new-index walk-opts))))
                    :cljs
                    (doseq [index-key primary-index-keys]
                      (let [old-index (get old index-key)
                            new-index (get new-db index-key)]
                        (when (and old-index new-index)
                          (<?- (dip/walk-index-delta old-index new-index walk-opts))))))
                 new-db))))

;; The engine below this boundary is synchronous. Hydrate only
;; the immutable PSS frontier introduced by a foreign head,
;; then publish the new db.
(defn- materialize-head
  "The live db of `stored`, a record other than the one `old` was built from."
  [old stored store sync?]
  ;; Two id-less legacy heads are ambiguous. A full rebuild
  ;; cannot establish logical identity, but it avoids treating
  ;; the old tree as a proven delta base.
  (let [lineage-known? (boolean (and (get-in old [:meta :datahike/id])
                                     (get-in stored [:meta :datahike/id])))]
    (async+sync sync? *default-sync-translation*
                (go-try-
                 (if (and lineage-known?
                          (= :datahike.index/persistent-set
                             (get-in old [:config :index])))
                   (<?- (hydrate-moved-head old stored store sync?))
                   (do
                     ;; A frontend that is a read-through cache
                     ;; (`:populate-on-connect? false`, JVM only) must
                     ;; not be filled with the whole backend here
                     ;; either: the new head's nodes read through on
                     ;; demand, like every other miss.
                     (when (ds/tiered-populate-on-connect? (get-in old [:config :store]))
                       (<?- (ds/refresh-tiered-frontend store {:sync? sync?})))
                     #?(:clj (stored->db (assoc stored :config (:config old)) store)
                        :cljs (<?- (load-stored-db (assoc stored :config (:config old)) store sync?)))))))))

(defn reload-branch-head
  "Re-read `old`'s branch head from storage and rebuild an in-memory db from it
   when it moved (see [[reload-head]]).

   This is the synchronization point of a SHARED self writer (`:writer
   {:backend :self :writer-ownership :shared}`), which is the default. Opt-in
   exclusive ownership assumes this JVM is the only writer and keeps the branch head
   in memory, so a second process
   holding a writer for the same database would transact on top of its own
   stale snapshot and overwrite the other's commits. Re-reading before every
   transaction makes each one apply to whatever is actually stored.

   An unchanged head costs ONE konserve read (one S3 GET). A moved
   persistent-set head additionally walks and hydrates only the changed Merkle
   frontier, pruning structurally shared subtrees and never listing the store.
   A legacy index falls back to the full tier synchronization it required
   before this incremental path existed.

   SECONDARY INDICES are re-read with the rest of the head whenever it moved.
   Stratum and proximum are konserve-backed copy-on-write values, so that is
   exactly right for them: another process's commit is picked up. Scriptum is
   the exception — it keeps its own Lucene directory with a per-branch write
   lock and is NOT multi-process safe. That is transitional (its blobs are
   konserve-backed, but its manifest is still written unconditionally, so two
   writers on one branch orphan the loser's segments), not a property of
   secondary indices."
  ([old] (reload-branch-head old true))
  ([old sync?]
   (async+sync sync? *default-sync-translation*
               (go-try-
                (let [store    (:store old)
                      branch   (:branch (:config old))
                      fenced?  (some? (k/conditional-write-domain store))
                      ;; ONE read for both when the store can fence. Reading the
                      ;; revision separately would be racy. On a tiered store the
                      ;; revision-bearing read deliberately goes to the backend,
                      ;; because that is where the conditional write is decided.
                      raw      (if fenced?
                                 (<?- (k/get store branch nil {:sync? sync?
                                                               :with-revision? true}))
                                 [(<?- (k/get store branch nil {:sync? sync?})) nil])
                      [stored revision] raw]
                  (when-not stored
                    (log/raise "Branch head vanished from the store; the database may have been deleted."
                               {:type   :branch-head-does-not-exist-in-store
                                :branch branch}))
                  ;; Every refreshed head, like the one connect read, must agree
                  ;; with the store header's create-time settings.
                  (sh/check-head! store stored)
                  ;; A store id survives delete/recreate; :datahike/id does not.
                  ;; Never use a head from another database as this connection's
                  ;; delta, or silently rebind a writer to that database.
                  (let [old-lineage    (get-in old [:meta :datahike/id])
                        stored-lineage (get-in stored [:meta :datahike/id])]
                    ;; One missing id and one present id is also a definite
                    ;; transition (for example, legacy database -> modern recreate).
                    (when (not= old-lineage stored-lineage)
                      (log/raise "Branch head belongs to a different database; this connection outlived the database it was opened on. Reconnect."
                                 {:type            :database-lineage-changed
                                  :branch          branch
                                  :connection-db   old-lineage
                                  :stored-db       stored-lineage})))
                  (let [moved? (not= (get-in stored [:meta :datahike/commit-id])
                                     (get-in old [:meta :datahike/commit-id]))
                        #?@(:cljs [moved? (or moved?
                                              (and (nil? (get-in stored [:meta :datahike/commit-id]))
                                                   (not= (stored-head-identity stored) (::stored-head-identity old))))])
                        materialized (when moved?
                                       (<?- (materialize-head old stored store sync?)))]
                    (reload-head old stored store revision materialized)))))))

(defn branch-heads-as-commits
  "Resolve keyword parents (branch names) to their head commit-ids.

   `known-heads` is an optional {branch-keyword commit-id} map of heads the
   caller already holds in memory: under datahike's single-writer invariant
   the writer's current db carries its own branch's head cid in
   [:meta :datahike/commit-id], so re-reading the branch record from storage
   (one konserve read per parent branch, i.e. one S3 GET for the single parent
   of an ordinary commit) is redundant for it. A nil or
   missing entry falls back to the storage read — first load, foreign
   branches (merge parents), or writers without an in-memory head. This is a
   read elision, not a fence: head-flip semantics on concurrent writer misuse
   are unchanged (last-writer-wins, exactly as with the read)."
  ([store parents] (branch-heads-as-commits store parents {}))
  ([store parents known-heads]
   (set (doall (for [p parents]
                 (do
                   (when (nil? p)
                     (log/raise "Parent cannot be nil." {:type :parent-cannot-be-nil
                                                         :parent p}))
                   (if-not (keyword? p) p
                           (or (get known-heads (sh/check-branch-name! p))
                               (let [{{:keys [datahike/commit-id]} :meta :as old-db}
                                     (k/get store p nil {:sync? true})]
                                 (when-not old-db
                                   (log/raise "Parent does not exist in store."
                                              {:type   :parent-does-not-exist-in-store
                                               :parent p}))
                                 commit-id)))))))))

#?(:cljs
   (defn resolve-parents
     "Await only unknown branch heads. The ordinary single-parent commit
      already has the revision it needs, so it performs no storage read."
     [store parents known-heads]
     (go-try-
      (loop [remaining (seq parents) resolved #{}]
        (if remaining
          (let [p (first remaining)]
            (when (nil? p)
              (log/raise "Parent cannot be nil." {:type :parent-cannot-be-nil :parent p}))
            (let [cid (if (keyword? p)
                        (or (get known-heads (sh/check-branch-name! p))
                            (let [head (<?- (k/get store p nil {:sync? false}))]
                              (when-not head
                                (log/raise "Parent does not exist in store."
                                           {:type :parent-does-not-exist-in-store :parent p}))
                              (get-in head [:meta :datahike/commit-id])))
                        p)]
              (recur (next remaining) (conj resolved cid))))
          resolved)))))

(defn- audit-grade?
  "Audit-grade cids require :crypto-hash? on a persistent backend,
   plus a `:merkle-roots` map computed during `db->stored` whose
   primary entries (eavt-key/aevt-key/avet-key) are non-nil — i.e.
   the primary index impl extends `IAuditable`."
  [config stored-db]
  (and (:crypto-hash? config)
       (not= :memory (get-in config [:store :backend]))
       (some? stored-db)
       (every? some?
               (vals (select-keys (delta/merkle-roots stored-db)
                                  [:eavt-key :aevt-key :avet-key])))))

(defn create-commit-id
  "Compute the commit-id for `db`.

   In audit-grade mode, returns a content-addressed UUID-5 over the
   stored `:merkle-roots` map + schema-meta-key + max-tx + max-t +
   meta. Otherwise the id is unique and says nothing about the content:
   `:hash` is additive and collides, so an id made from it could name two
   different commits."
  ([db] (create-commit-id db nil))
  ([db stored-db]
   (let [{:keys [max-tx max-t meta config]} db]
     (if (audit-grade? config stored-db)
       (uuid [(delta/merkle-roots stored-db)
              (:schema-meta-key stored-db)
              max-tx max-t
              (dissoc meta :datahike/commit-id)])
       (squuid)))))

(defn write-pending-kvs!
  "Writes a collection of key-value pairs to the store.
  Handles synchronous and asynchronous writes.
  Assumes it's called within a go-try- block if sync? is false."
  [store kvs sync?]
  ;; pending-kvs are index nodes (write-once) → mark immutable so a sync
  ;; peer can skip re-storing/re-publishing a node it already holds (anti-entropy/echo).
  (if sync?
    (doseq [[k v] kvs]
      (k/assoc store k v {:immutable? true} {:sync? true}))
    (let [pending-ops (mapv (fn [[k v]] (k/assoc store k v {:immutable? true} {:sync? false})) kvs)]
      ;; Every started write is awaited before the first failure is rethrown:
      ;; stopping at the first one let a caller release its GC guard while the
      ;; later writes were still landing.
      (go-try-
       (when-let [e (loop [ops pending-ops, err nil]
                      (if-let [op (first ops)]
                        (let [r (async/<! op)]
                          (recur (rest ops)
                                 (or err (when (instance? #?(:clj Throwable :cljs js/Error) r) r)
                                     ;; Keep draining launched writes even after a missing ack.
                                     #?(:cljs (when (nil? r)
                                                (ex-info "Index write closed without an acknowledgement"
                                                         {:error :async/no-result :op :commit/node}))))))
                        err))]
         ;; an Error rethrown by hand is not caught by `go-try-`: the block
         ;; would die and its channel close empty, which reads as success
         (throw #?(:clj (dt/error->ex-info e) :cljs e)))))))

(defn- as-awaitable
  "Hand `x` back in the shape the streaming index builder's `await` expects.

   Two async worlds meet at this seam and they are not the same one. Everything
   in datahike's write path is core.async: `write-pending-kvs!` returns a channel
   under `:sync? false`. persistent-sorted-set's ClojureScript builder is
   partial-cps, and its `await` wants a continuation — handed a channel it fails
   with `fexpr.call is not a function` on the very first flush, because a channel
   is not callable.

   On the JVM the builder is synchronous and never awaits, so the value passes
   through untouched; only ClojureScript needs the adapter. konserve delivers
   errors as values, so an error on the channel becomes a rejection rather than a
   result that looks like success."
  [x]
  #?(:clj x
     :cljs (fn [resolve reject]
             (if (satisfies? cljs.core.async.impl.protocols/ReadPort x)
               (async/take! x (fn [v] (if (instance? js/Error v) (reject v) (resolve v))))
               (resolve x)))))

(def ^:const default-index-flush-threshold
  "Nodes allowed to accumulate in `pending-writes` before a streaming index build
   drains them. ~1000 nodes at the default branching factor is on the order of
   tens of MB — generous enough that no ordinary build pays for the check, small
   enough that the bound is a bound."
  1000)

(defn bulk-flush-fn
  "A `:flush-fn` for `di/init-index-sorted`: drain `pending-writes` once it grows
   past `threshold`, else do nothing.

   ## The caller MUST hold the GC guard

   This writes index nodes that nothing in the store references yet — the branch
   head still names the previous snapshot. `datahike.gc-guard` spells out what
   that means: a mark running in that window classifies them as garbage and a
   sweep deletes them, after which the commit publishes a root pointing at
   deleted addresses. The guard must therefore be held across the WHOLE
   sequence, from the first flush to the commit that makes the root reachable —
   `(guard/writing! store-id)` before the build, `(guard/done! …)` after the
   commit.

   It lives here rather than in `datahike.index.persistent-set` for exactly that
   reason. The index layer cannot hold the guard for the right span, because the
   span extends past the build into a commit it knows nothing about; and
   durability policy — when nodes become durable, in what order, under whose
   guard — already lives in this namespace. An earlier version drained from
   inside the index layer, unguarded, which is the blind spot `gc_guard`
   exists to close.

   Writes go through `write-pending-kvs!`, so the flush and the commit share one
   implementation of the write discipline rather than the index layer keeping a
   weaker copy.

   nil when there is nothing to drain or flushing is switched off, which lets the
   builder skip the hook entirely."
  ([store] (bulk-flush-fn store true))
  ([store sync?]
   (let [pending   (-> store :storage :pending-writes)
         threshold (:datahike/index-flush-threshold store default-index-flush-threshold)]
     (when (and pending (pos? threshold))
       (fn []
         (if (>= (count @pending) threshold)
           (let [[kvs _] (swap-vals! pending (constantly []))]
             (cond-> (write-pending-kvs! store kvs sync?)
               (not sync?) as-awaitable))
           ;; Nothing to do — but the builder AWAITS this, so the async arm still
           ;; has to hand back something awaitable.
           (when-not sync? (as-awaitable nil))))))))

(defn flush-pending-nodes!
  "Write every node waiting in `store`'s `pending-writes` now rather than at
   the commit.

   A bulk build calls this to read its database back before publishing it: a
   pending node the cache has evicted is in neither the cache nor the store,
   and reading it fails with `:node-not-found`. The build passes a store with
   its OWN buffer (see `with-own-pending-writes`): the connection's buffer
   holds the nodes of a transaction committing beside it, which only that
   commit may write. Same guard contract as `bulk-flush-fn`. Written as one ordered batch on a store that takes one, the way
   the commit would have written them."
  [store sync?]
  (let [kvs (get-and-clear-pending-kvs! store)]
    ;; one ordered batch where the store takes one, as the commit writes them
    (if (and (seq kvs) (multi-key-capable? store))
      (k/multi-assoc store kvs (into {} (map (fn [[k _]] [k {:immutable? true}])) kvs)
                     {:sync? sync?})
      (write-pending-kvs! store kvs sync?))))

(defn with-own-pending-writes
  "`store` with an index storage whose `pending-writes` buffer is a fresh one,
   everything else shared. A bulk build writes its nodes through it, so its
   flushes drain only what it built; a tree it built must be rebound to the
   connection's storage (`di/with-storage`) before it is published."
  [store]
  (cond-> store
    (:storage store) (update :storage assoc :pending-writes (atom []))))

(defn ^:private fencing-required?
  "Did the caller demand fencing for this connection?

   Truthiness, NOT `some?`, so that it answers the same question
   `check-fencing!` asks at connect: there `:require-fencing false` skips the
   check (a `when`), so reading it as a demand HERE would admit a connection at
   connect and then fail its every commit — the two gates disagreeing about what
   `false` means. `false` is what nil becomes in a config that cannot spell nil
   (JSON, env vars), and both gates now read it as \"not required\"."
  [db]
  (boolean (get-in db [:config :writer :require-fencing])))

(defn- bind-primary-storage [db storage]
  (reduce (fn [db k]
            (if-let [tree (get db k)]
              (assoc db k (di/with-storage :datahike.index/persistent-set tree storage))
              db))
          db primary-index-keys))

(defn- attempt-storage [storage]
  (assoc storage :pending-writes (atom []) :freed-addresses (atom [])
         :freed-set (atom #{})))

#?(:cljs
   (defn ^:no-doc suspending-flush?
     "Whether the flush of a commit may have to read: a root that takes up changes of its
      children, or gives them to them, restores those children."
     [db]
     (durable-trees? (:config db))))

#?(:cljs
   (defn- flush-suspending [db backend opts]
     (pa/async
      (loop [db db, ks (seq primary-index-keys)]
        (if-let [k (first ks)]
          (recur (if-let [index (get db k)]
                   (assoc db k (pa/await (di/-flush index backend (assoc opts :sync? false))))
                   db)
                 (next ks))
          db)))))

(defn- flush-indexes
  "`[db writes]`: `db` with its primary indexes flushed, and what they queued.

   With `apart?` that is done on copies, and the queue of the connection never holds a part
   of it: for a flush that suspends, or runs beside the writer."
  [db opts apart? sync?]
  (let [{:keys [store config]} db
        storage (:storage store)
        attempt (if apart? (attempt-storage storage) storage)
        backend (di/konserve-backend (:index config) store)
        bind    (fn [db storage] (cond-> db apart? (bind-primary-storage storage)))
        db      (bind db attempt)]
    (async+sync sync? *default-sync-translation*
                (go-try-
                 (let [flushed (if #?(:clj true :cljs sync?)
                                 (reduce (fn [db k]
                                           (cond-> db (get db k) (update k di/-flush backend opts)))
                                         db primary-index-keys)
                                 #?(:cljs (<?- (dt/pcps->chan (flush-suspending db backend opts) :commit/flush))))]
                   [(bind flushed storage) (get-and-clear-pending-kvs! {:storage attempt})])))))

(defn ^:no-doc carry-indexes
  "`db` with the indexes that `flushed` has for those of `unflushed`, which it was made from.
   A commit that writes new nodes for an index leaves the one it was given as it is, for its
   readers; the next transaction has to go on from the new one, see `datahike.writer`. If all
   of them are carried, a purge that `flushed` was committed with is done."
  [db unflushed flushed]
  (let [same (filterv #(identical? (get db %) (get unflushed %)) primary-index-keys)
        db   (reduce (fn [db k] (cond-> db (get db k) (assoc k (get flushed k)))) db same)]
    (cond-> db
      (and (= same primary-index-keys) (not (delta/erases? flushed)))
      delta/without-erasure)))

(defn ^:no-doc flush-record
  "Flush `db` and make the record of its commit. Yields the flushed `:db`, `:cid`, `:record`,
   `:writes` for the nodes, `:schema-write`, and the `:state` for the next commit
   (`datahike.commit-delta`), nil when the store has no trees for the indexes.

   `:state` in `opts` is that of the parent if this commit is to hold its change against it.
   `:apart?` is for a commit outside the writer, see `flush-indexes`."
  [db key-maps {:keys [state apart?]} sync?]
  (let [{:keys [store config]} db
        commit-graph? (get config :commit-graph? true)
        parent (delta/known-state store (get-in db [:meta :datahike/parents]))
        opts (cond-> {:durable-roots (set (vals (:base parent)))}
               state (assoc :hold-root? true :root-buffer delta/root-buffer
                            :branch-buffer (:branch-buffer (delta/checkpoint-buffers config)))
               (not state) (merge (delta/checkpoint-buffers config)))
        copies? #?(:clj apart? :cljs (or apart? (not sync?)))]
    (async+sync sync? *default-sync-translation*
                (go-try-
                 (try
                   (let [[db writes] (if (durable-trees? config)
                                       (dt/delivered! (<?- (flush-indexes db opts copies? sync?))
                                                      {:op :commit/flush})
                                       [db nil])
                         ;; A bulk build leaves its last nodes in the queue of the connection.
                         writes (cond->> writes
                                  (not apart?) (into (vec (get-and-clear-pending-kvs! store))))
                         [schema-write stored] (db->stored* db true key-maps)
                         cid    (create-commit-id db stored)
                         ;; The record keeps no store credentials or process-local
                         ;; settings (`ds/config->stored`); the cid never covered config.
                         record (-> stored
                                    (assoc-in [:meta :datahike/commit-id] cid)
                                    (update :config sh/record-config))
                         ;; A checkpoint has just erased what there was to erase.
                         db (cond-> db (not state) delta/without-erasure)
                         {:keys [record state]}
                         (cond
                           state (dt/delivered!
                                  (<?- (delta/describe store state record (roots-of db di/-root-node) cid
                                                       {:sync? sync? :commit-graph? commit-graph?}))
                                  {:op :commit/describe})
                           (durable-trees? config)
                           {:record record :state (delta/checkpoint-state record (roots-of db di/-root-node) cid)}
                           :else {:record record})]
                     {:db db
                      :cid cid
                      :record (cond-> record (durable-trees? config) delta/without-indexes)
                      :state state
                      :schema-write schema-write
                      :writes writes})
                   (catch #?(:clj Throwable :cljs :default) e
                     (throw (delta/deliverable e))))))))

(defn- stored-elsewhere?
  "Whether `db` has an index that is stored already, but not as the commit with `state` has
   it: one that was built outside the writer. Its root is a node in the store, which the
   commit can name and need not describe."
  [db {:keys [steps]}]
  (boolean
   (some (fn [[index root-key]]
           (when-let [index (get db index)]
             (when-let [address (audit/-merkle-root index)]
               (and (not= address (get (:addresses (peek steps)) root-key))
                    (nil? (di/-held-root index))))))
         index-roots)))

(defn- prepare-commit
  "`flush-record` of `db` as a change to an earlier commit, or as a checkpoint if it has
   to be one. A change can turn out too large only when it is there; the checkpoint is made
   of it then."
  [db key-maps sync?]
  (async+sync sync? *default-sync-translation*
              (go-try-
               (let [parent (delta/known-state (:store db) (get-in db [:meta :datahike/parents]))
                     change (when (and parent (delta/delta? parent db) (not (stored-elsewhere? db parent)))
                              (<?- (flush-record db key-maps {:state parent} sync?)))]
                 (if (and change (<= (:weight (peek (:steps (:state change)))) delta/max-weight))
                   change
                   (-> (<?- (flush-record (if change (:db change) db) key-maps nil sync?))
                       (update :writes #(into (vec (:writes change)) %))))))))

#?(:cljs
   (defn- acknowledged-head-revision [result fenced?]
     ;; A missing response can mean the head landed. Never retry it as a
     ;; conflict or let the next commit inherit a pre-write revision.
     (dt/delivered! result {:op :commit/head})
     (when fenced?
       ;; :with-revision? returns [[old new] revision]. A store returning
       ;; plain [old new] would otherwise make the new DB itself the fence.
       (dt/delivered! (when (and (vector? result) (vector? (first result)))
                        (second result))
                      {:op :commit/head-revision}))))

(defn commit!
  ([db parents]
   (commit! db parents true))
  ([db parents sync?]
   (commit! db parents sync? nil))
  ([db parents sync? known-head-cid] (commit! db parents sync? known-head-cid nil))
  ([db parents sync? known-head-cid head-revision]
   (commit! db parents sync? known-head-cid head-revision (fn [_db])))
  ([db parents sync? known-head-cid head-revision on-flushed]
   ;; `on-flushed` is called with the database once its indexes are as the commit has them.
   ;; What is derived from others must not be committed after it: see `new-turn` in
   ;; `datahike.writer`.
   ;; Set by whichever write path runs; read after, to stamp the db we return.
   (when (and (nil? head-revision) (fencing-required? db))
     ;; A nil revision means "write unconditionally", which is right for a store
     ;; that cannot fence — and wrong, silently, for a connection that DEMANDED
     ;; fencing. Refuse instead: one unfenced commit is exactly the lost update
     ;; :require-fencing was set to prevent.
     (log/raise (str "This commit has no head revision to fence against, but the connection requires fencing. "
                     "On an upgraded database this means the branch head predates revisions: one ordinary "
                     "transact on a connection WITHOUT :require-fencing writes the head once unconditionally "
                     "and it is fenceable from then on.")
                {:type :datahike/fencing-unavailable
                 :branch (:branch (:config db))}))
   (let [;; Every head published into a store with a header carries exactly
         ;; the header's create-time settings: a db whose config disagrees is
         ;; refused before anything is prepared or written, and one that lacks
         ;; a setting gets the header's.
         db (sh/check-head! (:store db) db)
         new-head-revision (atom nil)]
     (async+sync sync? *default-sync-translation*
                 (go-try-
                ;; Contain fatal ERRORS (AssertionError, OOM, ...): go-try- catches
                ;; Exception only, so an Error would escape the go state machine,
                ;; kill the dispatch thread, and leave the returned channel silent —
                ;; the writer's commit loop parks on it FOREVER and every queued
                ;; transact hangs with no diagnostic. Convert to ex-info at the go
                ;; boundary so the error flows through the channel to the writer's
                ;; Throwable handler: callbacks get the error and the writer shuts
                ;; down loudly. Commit ordering is unaffected (the HEAD flip never
                ;; happened when we land here).
                ;;
                ;; GC GUARD: everything from here until the head flips is written
                ;; UNREFERENCED — the head still names the previous snapshot — so a
                ;; concurrent collector would call it garbage and sweep it. Opened
                ;; BEFORE preparation because a same-store secondary generation
                ;; writes konserve keys from inside it. Closed in the finally: an
                ;; aborted commit leaves orphans, which are genuinely collectable.
                  (let [gc-store-id   (ds/canonical-store-id
                                       (:store db) (get-in db [:config :store]))
                        gc-token      (guard/writing! gc-store-id)
                        attempt-id    (random-uuid)
                        preparations* (atom {})
                        primary-commit-id* (atom nil)
                        secondary-index-keys* (atom nil)
                        head-write-issued? (atom false)
                        head-published? (atom false)]
                    (try
                      (let [;; Secondary generations become durable before the
                          ;; primary record is serialized.  Their prepared live
                          ;; instances replace the pre-flush values in the db we
                          ;; eventually publish and return.
                            preparation-result
                            #?(:clj (let [prepared (prepare-secondary-generations
                                                    db preparations* attempt-id)]
                                      (if sync?
                                        (take-result!! prepared)
                                        (<?- prepared)))
                               :cljs {:db db :key-maps {}})
                            prepared-db (:db preparation-result)
                            key-maps (:key-maps preparation-result)
                            db prepared-db
                            _ (when-not (dbu/db? db)
                                (throw (ex-info "Prepared value is not a database."
                                                {:type :invalid-prepared-database
                                                 :value-type (type db)
                                                 :result-type (type preparation-result)
                                                 :result-keys (when (map? preparation-result)
                                                                (keys preparation-result))})))
                            {:keys [store config]} db
                        ;; Head-cid cache: for an ORDINARY commit (no explicit
                        ;; parents) the writer's own head cid is already in
                        ;; memory — stamped by the previous commit!, or by
                        ;; stored->db at connect — so skip the per-commit
                        ;; branch-head storage read (ONE konserve read = one
                        ;; S3 GET: konserve-s3 >= 0.1.33 is PReadMissSafe and
                        ;; serves header, metadata and value out of that
                        ;; single response body, with no HEAD probe in front
                        ;; of it). Explicit-parents commits (merge!,
                        ;; branch machinery) keep the read: their db may
                        ;; descend from ANOTHER branch's lineage, so its meta
                        ;; cid is not necessarily this branch's head.
                        ;; known-head-cid is threaded by the WRITER's commit
                        ;; loop (its previous commit's cid) — nil on the first
                        ;; commit after connect, which falls back to the read.
                        ;; The db's own meta cid is NOT usable here: the
                        ;; transaction loop chains applied dbs whose meta
                        ;; predates recent commits (the old storage read was,
                        ;; in effect, the cross-loop synchronization point).
                            known-heads   (if (and (nil? parents) known-head-cid)
                                            {(get config :branch) known-head-cid}
                                            {})
                            parents       (or parents #{(get config :branch)})
                            parents       #?(:clj (branch-heads-as-commits store parents known-heads)
                                             :cljs (if (or sync? (seq known-heads))
                                                     (branch-heads-as-commits store parents known-heads)
                                                     (<?- (resolve-parents store parents known-heads))))
                      ;; Stamp parents BEFORE flushing so they're in the
                      ;; stored form the cid will be derived from.
                            db            (assoc-in db [:meta :datahike/parents] parents)
                      ;; Flush first → cid sees post-flush storage
                      ;; addresses (true merkle leaves under crypto-hash?).
                            {db :db, cid :cid, db-to-store :record, pending-kvs :writes
                             schema-meta-kv-to-write :schema-write, commit-state :state}
                            (<?- (prepare-commit db key-maps sync?))
                            db            (assoc-in db [:meta :datahike/commit-id] cid)
                            _             (reset! primary-commit-id* cid)
                            _             (reset! secondary-index-keys* key-maps)
                            _             (on-flushed db)
                        ;; Commit graph (opt-out): the immutable cid record is
                        ;; the provenance chain (audit, ancestry, ?commit=
                        ;; refs). With :commit-graph? false only the branch
                        ;; head is written — the cid is still computed and
                        ;; stamped in :meta, so identity, sync dedup and the
                        ;; writer's head-cid threading are unaffected.
                            commit-graph? (get config :commit-graph? true)]

                        (if (multi-key-capable? store)
                          (let [[meta-key meta-val] schema-meta-kv-to-write
                                branch-key (:branch config)
                            ;; ORDERED batch. konserve applies a [k v] seq in sequence order,
                            ;; so state the SAME causal discipline the non-atomic path below
                            ;; spells out ("make sure all pointed to values are written before
                            ;; the commit log and branch"): every value the new head references
                            ;; first, the MUTABLE branch head LAST.
                            ;;
                            ;; Handing konserve a MAP would throw that order away — and the
                            ;; order is real: pending-kvs comes out of the index flush with
                            ;; children before the parents that address them. A torn batch then
                            ;; leaves unreachable orphans (collectable), never a head pointing
                            ;; at values that were never written. That is what makes the batch
                            ;; safe WITHOUT atomic multi-key writes, which S3 and filesystems
                            ;; cannot give us anyway.
                            ;;
                            ;; It also means a sync subscriber relaying this batch applies it
                            ;; in the order we committed it, instead of guessing an order back
                            ;; from the shape of the keys.
                            ;; FENCED: the head leaves the batch. `multi-assoc`
                            ;; refuses `:expected-revision`, and rightly so —
                            ;; verifying every key and then writing every key is
                            ;; not one atomic step when locks are per blob. The
                            ;; ordering that matters is unaffected: values as a
                            ;; batch, THEN the mutable pointer, which is the same
                            ;; barrier the unfenced path spells out below.
                                writes (cond-> (vec pending-kvs)
                                         schema-meta-kv-to-write (conj [meta-key meta-val])
                                         commit-graph?           (conj [cid db-to-store])
                                         (not head-revision)     (conj [branch-key db-to-store]))
                            ;; nodes + schema-meta (uuid) + commit (cid) are content-addressed →
                            ;; immutable; the branch-head pointer stays mutable (unmarked).
                                metas  (into {}
                                             (comp (map first)
                                                   (remove #(= % branch-key))
                                                   (map (fn [k] [k {:immutable? true}])))
                                             writes)]
                            ;; Without a commit graph, a small fenced commit can have
                            ;; nothing to write before the head: `db-to-store` holds the
                            ;; change of the roots, there is no cid record, and the head
                            ;; deliberately left this batch.
                            ;; Some transactional backends (DynamoDB in particular)
                            ;; reject an empty transaction, so do not issue one.
                            (when (seq writes)
                              (when-not head-revision
                                (reset! head-write-issued? true))
                              #?(:clj (<?- (k/multi-assoc store writes metas {:sync? sync?}))
                                 :cljs (dt/delivered! (<?- (k/multi-assoc store writes metas {:sync? sync?}))
                                                      {:op :commit/batch}))
                              ;; AWAITED, so the blob is durable: now the proof is
                              ;; earned. Recording it before the write is what let a
                              ;; failed commit strand every later commit on a key
                              ;; nothing had stored.
                              (when schema-meta-kv-to-write
                                (sc/mark-schema-meta-durable! store meta-key)))
                            (when head-revision
                              ;; `:with-revision? true` and the capture below are
                              ;; NOT optional bookkeeping. The commit loop threads
                              ;; the revision this write CREATES into the next
                              ;; commit group's fence; without them the returned db
                              ;; kept the pre-commit stamp, and on every multi-key
                              ;; store each chained group fenced against a revision
                              ;; this very writer had already moved — measured as
                              ;; 24 manufactured head conflicts in 300 transactions
                              ;; from a SOLE writer, each one a retry with backoff,
                              ;; and each one a caller-visible error under
                              ;; :head-conflict-retries 0.
                              (let [_ (reset! head-write-issued? true)
                                    r (<?- (k/assoc store branch-key db-to-store
                                                    {:sync? sync?
                                                     :expected-revision head-revision
                                                     :with-revision? true}))]
                                (reset! new-head-revision
                                        #?(:clj (second r)
                                           :cljs (acknowledged-head-revision r true))))))
                    ;; Then write schema-meta, commit-log, branch
                          (let [[meta-key meta-val] schema-meta-kv-to-write
                                schema-meta-written (when schema-meta-kv-to-write
                                                ;; schema-meta-key = (uuid schema-meta) → content-addressed → immutable
                                                      (k/assoc store meta-key meta-val {:immutable? true} {:sync? sync?}))

                          ;; Make sure all pointed to values are written before the commit log and branch
                                _ (when schema-meta-kv-to-write
                                    #?(:clj (<?- schema-meta-written)
                                       :cljs (dt/delivered! (<?- schema-meta-written) {:op :commit/schema}))
                                ;; AWAITED, so the blob is durable: now the proof
                                ;; is earned. See the multi-key path above.
                                    (sc/mark-schema-meta-durable! store meta-key))
                                _ (<?- (write-pending-kvs! store pending-kvs sync?))

                          ;; the commit is content-addressed by cid → immutable; the branch head is mutable
                                commit-log-written (when commit-graph?
                                                     (k/assoc store cid db-to-store {:immutable? true} {:sync? sync?}))
                            ;; AWAIT the commit record before ISSUING the head write.
                            ;; Under :sync? false both k/assoc calls return ops that are
                            ;; ALREADY RUNNING, so binding them side by side lets the
                            ;; mutable head land before the immutable record it names —
                            ;; a crash in between truncates branch-history. (Under
                            ;; :sync? true k/assoc blocks, so the order already holds.)
                                _                  (when (and commit-log-written (not sync?))
                                                     #?(:clj (<?- commit-log-written)
                                                        :cljs (dt/delivered! (<?- commit-log-written) {:op :commit/record})))
                            ;; THE FENCE. `head-revision` is the konserve revision
                            ;; the head was at when this transaction was applied to
                            ;; it; the write is rejected if anything has written
                            ;; there since. nil means unfenced — a store that cannot
                            ;; compare, or a caller that did not read a revision —
                            ;; and behaves exactly as before.
                                _ (reset! head-write-issued? true)
                                branch-written     (k/assoc store (:branch config) db-to-store
                                                            (cond-> {:sync? sync?}
                                                              head-revision
                                                              (assoc :expected-revision head-revision
                                                                     :with-revision? true)))]
                            (reset! new-head-revision
                                    (let [r (if sync? branch-written (<?- branch-written))]
                                      #?(:clj (when head-revision (second r))
                                         :cljs (acknowledged-head-revision r head-revision))))))

                      ;; Everything before this point is preparation.  Both
                      ;; storage paths return only after the mutable primary
                      ;; branch head has landed, which is the publication point.
                        (reset! head-published? true)
                        (when commit-state
                          (delta/remember! store commit-state parents))

                      ;; The primary head now names each prepared generation.
                      ;; Release is cleanup/reconciliation only; failures may not
                      ;; turn this committed transaction into a retry.
                        #?(:clj
                           (let [released (release-secondary-generations!
                                           @preparations*
                                           {:status :committed
                                            :attempt-id attempt-id
                                            :branch (get-in db [:config :branch])
                                            :store store
                                            :secondary-index-keys key-maps
                                            :primary-commit-id cid})]
                             (if sync?
                               (take-result!! released)
                               (<?- released))))

                  ;; Online GC: delete freed addresses after writes are committed
                        (when (get-in config [:online-gc :enabled?])
                          (try
                            (let [collected (online-gc/online-gc!
                                             store (assoc (:online-gc config)
                                                          :sync? false))]
                              #?(:clj (if sync?
                                        (take-result!! collected)
                                        (<?- collected))
                                 :cljs (<?- collected)))
                            (catch #?(:clj Throwable :cljs :default) gc-error
                              ;; The head is already durable. GC is maintenance,
                              ;; so its failure cannot make the committed
                              ;; transaction look retryable to the caller.
                              (log/warn :datahike/post-commit-online-gc-failed
                                        {:commit-id cid :error gc-error}))))

                      ;; Keep what we just wrote on the db we hand back, so the
                      ;; NEXT db->stored can carry a pointer forward for an
                      ;; index whose live instance went missing meanwhile.
                      ;; The head revision this commit created rides along for the
                      ;; same reason: the next commit of the same batch fences
                      ;; against it, and asking storage for it would be a read we
                      ;; just earned the right not to make.
                        (cond-> (if (contains? db-to-store
                                               :secondary-index-keys)
                                  (assoc db :secondary-index-keys
                                         (:secondary-index-keys db-to-store))
                                  (dissoc db :secondary-index-keys))
                          @new-head-revision
                          (assoc ::head-revision @new-head-revision)))
                      (catch #?(:clj Throwable :cljs :default) e
                      ;; A pre-write or revision-mismatch failure is definitively
                      ;; aborted. Any other failed head write has an unknown
                      ;; outcome and the adapter must retain readability.
                        #?(:clj
                           (let [aborted? (or (not @head-write-issued?)
                                              (= :konserve/revision-mismatch
                                                 (:type (ex-data e))))
                                 released (release-secondary-generations!
                                           @preparations*
                                           (if aborted?
                                             {:status :aborted
                                              :attempt-id attempt-id
                                              :branch (get-in db [:config :branch])
                                              :cause e}
                                             {:status :unknown
                                              :attempt-id attempt-id
                                              :branch (get-in db [:config :branch])
                                              :store (:store db)
                                              :primary-commit-id @primary-commit-id*
                                              :secondary-index-keys
                                              @secondary-index-keys*
                                              :cause e}))]
                             (if sync?
                               (take-result!! released)
                               (<?- released))))
                        (when (and (seq @preparations*)
                                   @head-write-issued?
                                   (not @head-published?)
                                   (not= :konserve/revision-mismatch
                                         (:type (ex-data e))))
                          (log/warn :datahike/secondary-preparation-head-outcome-unknown
                                    {:branch (get-in db [:config :branch])
                                     :attempt-id attempt-id
                                     :error e}))
                        #?(:clj  (if (or (instance? Error e)
                                         (= :datahike/fatal-error (:type (ex-data e))))
                                   (throw (ex-info "Fatal error during commit."
                                                   {:type :fatal-commit-error
                                                    :datahike/attempt-id attempt-id}
                                                   e))
                                   (throw (ex-info (.getMessage ^Throwable e)
                                                   (assoc (or (ex-data e) {})
                                                          :datahike/attempt-id attempt-id)
                                                   e)))
                           :cljs (throw e)))
                      (finally
                        (guard/done! gc-store-id gc-token)))))))))

(defn complete-db-update [old tx-report]
  (let [{:keys [writer]} old
        {:keys [db-after]
         {:keys [db/txInstant]} :tx-meta} tx-report
        ;; Writers that install whole indexes (bulk import, recount) inherit
        ;; the old record's metadata. Every published value needs its own mark.
        mark (db/snapshot-id db-after)
        db-after (if (or (nil? mark) (identical? (db/snapshot-id old) mark))
                   (db/new-snapshot db-after)
                   db-after)
        new-meta  (assoc (:meta db-after) :datahike/updated-at txInstant)
        db        (tracking/schema-transition old (assoc db-after :meta new-meta :writer writer))
        ;; Propagate query result cache from old DB to new DB
        _ (dq/propagate-query-cache old db tx-report)
        tx-report (assoc tx-report :db-after db)]
    tx-report))

(defprotocol PDatabaseManager
  (-create-database [config opts])
  (-delete-database [config])
  (-database-exists? [config]))

(defn -database-exists?* [config]
  (let [p (dt/throwable-promise)]
    (go
      (put! p (try
                (let [config (dc/load-config config)
                      store-config (:store config)
                      ;; First check if store exists (avoids exception when store not in registry)
                      store-exists? (<?- (ks/store-exists? store-config {:sync? false}))]
                  (if store-exists?
                    ;; Store exists, now check if it contains a database
                    (let [raw-store (<?- (ks/connect-store (ds/cbor-config store-config) {:sync? false}))
                          store (ds/add-cache-and-handlers raw-store config)
                          ;; Existence only: the head is not decoded, so this
                          ;; answers for a store of any format. A store whose
                          ;; creation stopped after the header (created but
                          ;; empty) holds no head and reports false, so the
                          ;; usual exists?-then-create finishes it.
                          head? (or (<?- (k/exists? store c/main-branch {:sync? false}))
                                    ;; a 0.8 store
                                    (<?- (k/exists? store c/legacy-main-branch {:sync? false})))]
                      ;; Release store and await completion
                      (<?- (ks/release-store store-config store {:sync? false}))
                      head?)
                    ;; Store doesn't exist, so database doesn't exist
                    false))
                (catch #?(:clj Exception :cljs js/Error) e
                  e))))
    p))

(defn- check-finishing-creation!
  "A create that finds a header but no head finishes a creation that stopped
   after the header was written. It may do so only with the settings and the
   required capabilities that header holds."
  [existing intended store-config]
  (let [mismatch (cond-> {}
                   (not= (:settings existing) (:settings intended))
                   (assoc :settings {:header (:settings existing) :config (:settings intended)})
                   (not= (:required-capabilities existing) (:required-capabilities intended))
                   (assoc :required-capabilities {:header (:required-capabilities existing)
                                                  :requested (:required-capabilities intended)}))]
    (when (seq mismatch)
      (throw (ex-info (str "This store was created with different settings, and its creation "
                           "stopped before the first branch head was written. Create it again "
                           "with the same configuration, or delete it first.")
                      {:error :datahike.store/header-settings-mismatch
                       :type :db-already-exists
                       :mismatch mismatch
                       :config store-config})))))

(declare create-in-store*)

(defonce ^:private creations
  ;; store identity -> the done-channel of the latest creation of that store
  ;; in this process
  (atom {}))

(defn- begin-creation!
  "Serialize the creations of one store within this process: two concurrent
   creates of the same memory store id cannot both see an absent store and
   both succeed. Returns `[done prev]`: put to `done` when this creation ends,
   and wait for `prev` (when non-nil) before starting it."
  [id]
  (let [done (async/promise-chan)
        [old _] (swap-vals! creations assoc id done)]
    [done (get old id)]))

(defn- end-creation! [id done]
  (swap! creations (fn [m] (if (identical? (get m id) done) (dissoc m id) m)))
  (put! done true))

(defn -create-database*
  "Create a database. `create-opts` is internal: `:required-capabilities`, the
   application capabilities the store header requires (see
   `create-database-requiring`)."
  ([config deprecated-config] (-create-database* config deprecated-config nil))
  ([config deprecated-config create-opts]
   (go-try-
    (let [opts {:sync? false}
         ;; Value-size caps are OPT-IN. Resolve the `:value-caps :default` preset
         ;; and drop the selector at create only; an unconfigured database is left
         ;; unbounded. Warn once so the choice is conscious rather than silent.
          loaded-config (dc/load-config config deprecated-config)
          _ (when (and (not (dc/value-caps-configured? loaded-config))
                       (compare-and-set! value-caps-warning-emitted? false true))
              (log/warn :datahike/value-caps-unset
                        (str "No value-size caps set — large :db.type/string / :db.type/bytes / "
                             ":db.type/float-array / :db.type/double-array values can bloat the "
                             "index and hit backend limits. Pass :value-caps :default for the "
                             "default caps (or set :max-string-length etc. explicitly) to bound "
                             "them, or :max-string-length 0 to stay unbounded and silence this.")))
          ;; A database is created with its first head under the default
          ;; branch; other branches are made from it (`branch!`). A creation
          ;; config naming another branch would store that branch in the head's
          ;; config but publish the main one, and could not connect.
          _ (sh/check-branch-name! (:branch loaded-config))
          _ (when-not (= c/main-branch (:branch loaded-config))
              (throw (ex-info (str "A database is created on the " (pr-str c/main-branch)
                                   " branch; the config names " (pr-str (:branch loaded-config))
                                   ". Create it without :branch, then use branch! to make "
                                   (pr-str (:branch loaded-config)) ".")
                              {:error :datahike.store/create-on-non-default-branch
                               :type :invalid-create-branch
                               :branch (:branch loaded-config)})))
          config (dc/apply-default-value-caps loaded-config)
         ;; Every create-time setting made explicit, as the header records
         ;; it: the first head carries exactly the header's settings.
          config (merge config (sh/settings config))
         ;; Every database created by this code has a store header, and online
         ;; GC is disabled on such stores (this replaces 0.8's narrower
         ;; `online-gc/assert-safe-config!` here).
          _ (online-gc/refuse-on-headered-store! config)
          required (sh/check-required-capabilities!
                    (or (:required-capabilities create-opts) #{}))
          store-config (:store config)
         ;; The 0.9 format makes fencing mandatory (format note, section 7.6):
         ;; a store whose tier policy gives up conditional writes cannot hold
         ;; a 0.9 database.
          _ (sh/check-fenced-creation! store-config)
          creation-id (ds/store-identity store-config)
          [done prev] (begin-creation! creation-id)]
      (try
        (when prev (<! prev))
        (<?- (create-in-store* config store-config required opts))
        (finally (end-creation! creation-id done)))))))

(defn- create-in-store*
  "The part of `-create-database*` that opens the store and writes the
   database, serialized per store in this process (`begin-creation!`). Every
   store handle it opens is released, and the release awaited, on every path."
  [{:keys [keep-history?] :as config} store-config required opts]
  (go-try-
   (let [opened* (volatile! nil)]
     (try
       (let [;; An existing store is opened rather than created, for its header:
             ;; a creation that stopped after the header was written is finished
             ;; here. Without a header it is refused exactly as before (konserve's
             ;; create-store refuses an existing memory or file store).
             store-existed? (<?- (ks/store-exists? store-config opts))
             raw-store (if store-existed?
                         (<?- (ks/connect-store (ds/cbor-config store-config) opts))
                         (<?- (ks/create-store (ds/cbor-config store-config) opts)))
             _ (vreset! opened* raw-store)
             ;; The header first, through the raw store: no Datahike handler is
             ;; needed to read it, and nothing else is decoded before it is checked.
             existing-header (<?- (sh/read-header raw-store opts))
             _ (when existing-header (sh/check-header! existing-header))
             _ (when (and (nil? existing-header)
                          (<?- (sh/legacy-store? raw-store nil opts)))
                 ;; A 0.8 store: refused, and no header is written into it.
                 (throw (sh/legacy-store-error store-config)))
             raw-store (if (and store-existed? (nil? existing-header))
                         (do (vreset! opened* nil)
                             (<?- (ks/release-store store-config raw-store opts))
                             (<?- (ks/create-store (ds/cbor-config store-config) opts)))
                         raw-store)
             _ (vreset! opened* raw-store)
             config (ds/with-default-compressor config raw-store)
             store (ds/add-cache-and-handlers raw-store config)
             _ (vreset! opened* store)
             _ (when (<?- (k/exists? store c/main-branch opts))
                 (log/raise "Database already exists."
                            {:type :db-already-exists :config store-config}))
             {:keys [eavt aevt avet temporal-eavt temporal-aevt temporal-avet
                     schema rschema system-entities ref-ident-map ident-ref-map
                     config op-count hash meta] :as db}
             (db/empty-db nil config store)
             backend (di/konserve-backend (:index config) store)
             schema-meta {:schema schema
                          :rschema rschema
                          :system-entities system-entities
                          :ident-ref-map ident-ref-map
                          :ref-ident-map ref-ident-map}
             schema-meta-key (uuid schema-meta)
         ;; Flush first → cid sees post-flush storage addresses.
             eavt'          (di/-flush eavt backend)
             aevt'          (di/-flush aevt backend)
             avet'          (di/-flush avet backend)
             temporal-eavt' (when keep-history? (di/-flush temporal-eavt backend))
             temporal-aevt' (when keep-history? (di/-flush temporal-aevt backend))
             temporal-avet' (when keep-history? (di/-flush temporal-avet backend))
             safe-root      (fn [x]
                              (when x
                                (try (audit/-merkle-root x)
                                     (catch #?(:clj Throwable :cljs :default) _ nil))))
             merkle-roots   (cond-> {:eavt-key (safe-root eavt')
                                     :aevt-key (safe-root aevt')
                                     :avet-key (safe-root avet')}
                              keep-history?
                              (assoc :temporal-eavt-key (safe-root temporal-eavt')
                                     :temporal-aevt-key (safe-root temporal-aevt')
                                     :temporal-avet-key (safe-root temporal-avet')))
         ;; Detach roots before they enter the store (see db->stored).
             detach (fn [idx] (di/with-storage (:index config) idx nil))
             pre-cid-stored
             (merge (select-keys db ids/allocator-keys)
                    {:op-count        op-count
                     :hash            hash
                     :merkle-roots    merkle-roots
                     :schema-meta-key schema-meta-key
                     :config          (sh/record-config
                                       (update config :initial-tx (comp not empty?)))
                     :meta            meta
                     :eavt-key        (detach eavt')
                     :aevt-key        (detach aevt')
                     :avet-key        (detach avet')}
                    (when keep-history?
                      {:temporal-eavt-key (detach temporal-eavt')
                       :temporal-aevt-key (detach temporal-aevt')
                       :temporal-avet-key (detach temporal-avet')}))
             cid (create-commit-id db pre-cid-stored)
             meta (assoc meta :datahike/commit-id cid)
             db-to-store (cond-> (assoc pre-cid-stored :meta meta)
                           (durable-trees? config) delta/without-indexes)
         ;; GC guard: same values-then-pointer sequence as commit!. A brand-new
         ;; store cannot be collected (no :branches key yet), but a store being
         ;; RE-created after delete-database can still have a background collector
         ;; running against it from a previous connection.
             gc-store-id (ds/canonical-store-id store store-config)
             intended-header (sh/make-header config (:datahike/version meta) required)
         ;; The store header, create-if-absent, before anything else is
         ;; written. A header already there is from a creation that stopped
         ;; before its first head (or a concurrent creator); it is kept, never
         ;; written a second time, and this create finishes the database only
         ;; with the settings it holds.
             header (if existing-header
                      existing-header
                      (sh/check-header! (<?- (sh/write-header! store intended-header opts))))
             _ (check-finishing-creation! header intended-header store-config)
             gc-token (guard/writing! gc-store-id)]
         (try
       ;; schema-meta-key = (uuid schema-meta) → content-addressed, immutable.
       ;; AWAITED before the proof is recorded, like every other write of it.
           (<?- (k/assoc store schema-meta-key schema-meta {:immutable? true} opts))
           (sc/mark-schema-meta-durable! store schema-meta-key)
           (when-not (sc/cache-has? schema-meta-key)
             (sc/cache-miss schema-meta-key schema-meta))

       ;; Process pending KVs from index flushes synchronously
           (let [pending-kvs (get-and-clear-pending-kvs! store)]
             (<?- (write-pending-kvs! store pending-kvs false)))

           (<?- (k/assoc store cid db-to-store {:immutable? true} opts)) ; content-addressed commit
       ;; Claim the initial mutable head. The existence check above is useful for
       ;; its message but cannot serialize two creators in different processes;
       ;; on a conditional store, exactly one absent-key CAS wins. Everything the
       ;; loser wrote before this point is immutable and collectable.
           (try
             (<?- (k/assoc store c/main-branch db-to-store
                           (cond-> opts
                             (k/conditional-write-domain store)
                             (assoc :expected-revision k/absent))))
             (catch #?(:clj Throwable :cljs :default) e
               (if (= :konserve/revision-mismatch (:type (ex-data e)))
                 (log/raise "Database already exists."
                            {:type :db-already-exists :config store-config})
                 (throw e))))
       ;; :branches names the main branch, so it is a POINTER and must be written
       ;; LAST — a collector that reads it before the head exists marks nothing.
           (<?- (k/assoc store :branches #{c/main-branch} opts))           ; mutable: branch set
           (finally
             (guard/done! gc-store-id gc-token)))
         (vreset! opened* nil)
         (<?- (ks/release-store store-config store opts))
         config)
       (catch #?(:clj Throwable :cljs :default) e
         (when-some [s @opened*]
           (try
             (<?- (ks/release-store store-config s opts))
             (catch #?(:clj Throwable :cljs :default) release-error
               (log/warn :datahike/create-store-release-failed
                         {:error (ex-message release-error)}))))
         (throw e))))))

(defn -delete-database* [config]
  (go-try-
   (let [config (dc/load-config config {})
         config-store-id (ds/store-identity (:store config))]
     ;; AWAIT the deletion.
     ;;
     ;; konserve.store/delete-store defaults to {:sync? false}, and the async backends
     ;; (:s3, …) then hand back a CHANNEL. Without awaiting it, this go-try- yields that
     ;; channel as its value, so `delete-database` resolves — handing a raw core.async
     ;; channel to the caller — while the store is still being deleted. `(d/delete-database
     ;; cfg)` followed by `(d/database-exists? cfg)` then still sees the database, and
     ;; delete-then-recreate races its own deletion.
     ;;
     ;; Requires konserve >= 0.9.357: -delete-store used to ignore :sync? on :memory
     ;; and :file (returning a plain value where the contract promises a channel), and
     ;; :tiered dropped its backend's channel entirely — so a tiered delete over S3
     ;; removed nothing. konserve#152 makes all backends honour the contract, which is
     ;; what lets us simply await here.
     (let [;; Nor delete under a released connection that is still writing.
           _ (when-let [closed (closing (fn [[store-id _branch]] (= store-id config-store-id)))]
               (when-not (<?- closed)
                 (log/warn :datahike/delete-with-closing-connection {:store-id config-store-id})))
           result (<?- (ks/delete-store (:store config)))]
       ;; Do not invalidate healthy connections when the physical deletion
       ;; failed. Successful remote backends follow the same ordering.
       ;; The schema-meta durability proof needs nothing here: it lives on the
       ;; store object, so it is discarded with the store rather than outliving
       ;; the database under a store id that a re-creation could reuse.
       (invalidate-store-connections! config-store-id)
       result))))

(extend-protocol PDatabaseManager
  #?(:clj String :cljs string)
  (-create-database #?(:clj [uri & opts] :cljs [uri opts])
    (-create-database (dc/uri->config uri) opts))

  (-delete-database [uri]
    (-delete-database (dc/uri->config uri)))

  (-database-exists? [uri]
    (-database-exists? (dc/uri->config uri)))

  #?(:clj clojure.lang.IPersistentMap :cljs PersistentArrayMap)
  (-database-exists? [config]
    (-database-exists?* config))
  (-create-database [config opts]
    (-create-database* config opts))
  (-delete-database [config]
    (-delete-database* config))

  #?(:cljs PersistentHashMap)
  #?(:cljs
     (-database-exists? [config]
                        (-database-exists?* config)))
  #?(:cljs (-create-database [config opts] (-create-database* config opts)))
  #?(:cljs (-delete-database [config] (-delete-database* config))))

;; public API

(defn create-database
  ([]
   (-create-database {} nil))
  ([config & opts]
   (-create-database config opts)))

(defn delete-database
  ([]
   (-delete-database {}))
  ;;deprecated
  ([config]
   ;; TODO log deprecation notice with #54
   (-delete-database config)))

(defn database-exists?
  ([]
   (-database-exists? {}))
  ([config]
   ;; TODO log deprecation notice with #54
   (-database-exists? config)))

#?(:clj
   (defn- close-secondary-index! [idx]
     (when (instance? java.io.Closeable idx)
       (try (.close ^java.io.Closeable idx)
            (catch Exception e
              (log/warn :datahike/secondary-index-close-failed
                        {:error (.getMessage e)}))))))

#?(:clj
   (defn build-secondary-index!
     "Backfill a secondary index by scanning AEVT for all covered attributes.
      Returns a channel so the writer can continue serving transactions. While
      it runs, those transactions journal changes for this index; the serialized
      install operation replays that delta before publishing the result."
     [old idx-ident]
     (log/trace :datahike/build-secondary-index {:idx-ident idx-ident})
     (let [db old
           writer-config (get-in db [:config :writer])
           _ (when-not (and (= :self (get writer-config :backend :self))
                            (= :exclusive
                               (get writer-config :writer-ownership :shared)))
               (log/raise
                "Asynchronous secondary-index backfill requires local exclusive writer ownership."
                {:type :secondary-index-backfill-unsupported-writer
                 :idx-ident idx-ident
                 :writer writer-config}))
           idx (get-in db [:secondary-indices idx-ident])
           _ (when-not idx
               (log/raise "Secondary index not found" {:idx-ident idx-ident}))
           attrs (sec/-indexed-attrs idx)
           building-since-tx (get-in db [:schema idx-ident :db.secondary/building-since-tx])
           _ (when-not building-since-tx
               (log/raise "A building secondary index has no snapshot boundary"
                          {:type :secondary-index-missing-build-boundary
                           :idx-ident idx-ident}))
           use-transient? (satisfies? sec/ITransientSecondaryIndex idx)
           t-idx (if use-transient?
                   (binding [sec/*durable-secondary-write-context* :commit]
                     (sec/-as-transient idx))
                   idx)
           ;; The scan reads the DURABLE head, not `old`. The db a writer op
           ;; receives can run ahead of the commit loop — unflushed roots, a
           ;; lagging :meta — and nothing unflushed can be pinned. Any committed
           ;; snapshot at or after the boundary is a correct scan source: the
           ;; scan skips datoms newer than the boundary and the journal carries
           ;; them, and a datom retracted after the boundary is replayed as a
           ;; retraction of nothing. The schema commit was awaited before this
           ;; op was dispatched, so the head is at least that far.
           store (:store db)
           branch (get-in db [:config :branch] c/main-branch)
           head-record (k/get store branch nil {:sync? true})
           _ (when-not (and head-record (>= (:max-tx head-record) building-since-tx))
               (log/raise "The branch head is behind the backfill boundary; the schema commit has not landed."
                          {:type :secondary-index-head-behind-boundary
                           :idx-ident idx-ident
                           :head-max-tx (:max-tx head-record)
                           :building-since-tx building-since-tx}))
           ;; No secondary indices on the scan snapshot: it is read for its
           ;; primary AEVT only, and restoring adapters (a Lucene lock, say)
           ;; is work and hazard for nothing.
           snapshot (stored->db-read-only (dissoc head-record :secondary-index-keys) store)
           gc-store-id (ds/canonical-store-id (:store db)
                                              (get-in db [:config :store]))
           ;; A durable adapter may write private nodes while it builds. They
           ;; remain unreachable until install's commit publishes its key-map,
           ;; so protect the whole scan -> ready-commit window from GC in this
           ;; process. (A durable checkpoint for them is the follow-up.)
           gc-token (guard/writing! gc-store-id)
           ;; The snapshot being scanned is pinned with a DURABLE root, so a
           ;; collector in any process keeps it until the ready commit lands.
           ;; The lease is renewed in the background; if it is ever lost the
           ;; build is discarded at install rather than published over swept
           ;; nodes.
           lost (atom nil)]
       (go-try-
        (let [root-id (try (<?- (roots/root! db {:kind :pin
                                                 :record head-record
                                                 :note (str "secondary-index backfill " idx-ident)
                                                 :owner {:idx-ident idx-ident}}))
                           (catch Throwable e
                             (close-secondary-index! idx)
                             (guard/done! gc-store-id gc-token)
                             (throw e)))
              stop-renewal! (roots/start-renewal! db root-id {:on-lost #(reset! lost %)})
              release-root! (fn []
                              (stop-renewal!)
                              (try (roots/release! db root-id {:sync? true})
                                   (catch Throwable e
                                     (log/warn :datahike/secondary-index-root-release-failed
                                               {:idx-ident idx-ident
                                                :message (.getMessage ^Throwable e)
                                                :error e}))))]
          (try
            (let [populated-idx
                  (reduce
                   (fn [current-idx attr]
                     (let [datoms (dbi/datoms snapshot :aevt [attr])
                           n (atom 0)]
                       (log/debug :datahike/backfilling {:attr attr})
                       (let [result (reduce
                                     (fn [idx d]
                                       (if (> (.-tx ^datahike.datom.Datom d) building-since-tx)
                                         idx
                                         (do (swap! n inc)
                                             (let [tx-id (.-tx ^datahike.datom.Datom d)
                                                   tx-report {:datom d :added? true
                                                              :tx-meta (dbtx/meta-for-tx-id snapshot tx-id)}]
                                               (if use-transient?
                                                 (do (sec/-transact! idx tx-report) idx)
                                                 (sec/-transact idx tx-report))))))
                                     current-idx datoms)]
                         (log/debug :datahike/backfilled {:attr attr :count @n})
                         result)))
                   t-idx attrs)
                  final-idx (if use-transient?
                              (sec/-persistent! populated-idx)
                              populated-idx)]
              (log/trace :datahike/secondary-index-built {:idx-ident idx-ident})
              {:idx-ident idx-ident
               :index final-idx
               :building-since-tx building-since-tx
               ::gc-store-id gc-store-id
               ::gc-token gc-token
               ::root-id root-id
               ::root-db db
               ::root-lost lost
               ::release-root! release-root!})
            (catch Throwable e
              (when (satisfies? sec/IAbortableSecondaryTransient t-idx)
                (sec/-abort-transient! t-idx))
              (close-secondary-index! idx)
              (guard/done! gc-store-id gc-token)
              (release-root!)
              (throw e))))))))

#?(:clj
   (defn finish-secondary-index-build!
     "Release the GC guard and the durable root carried by a completed
      background build. Call only after install's writer callback, which means
      its ready commit is durable. Idempotent."
     [build-result]
     (when-let [token (::gc-token build-result)]
       (guard/done! (::gc-store-id build-result) token))
     (when-let [release! (::release-root! build-result)]
       (release!))
     (when-let [precursor (::precursor-index build-result)]
       (close-secondary-index! precursor))))

#?(:clj
   (defn- assert-build-root-live!
     "The publish-time check: the root that pinned this build's snapshot is
      still there and was renewed recently. A build whose lease was lost —
      reaped, or eaten by an older collector — may have scanned nodes that
      have since been swept, and must not be published."
     [{:keys [idx-ident] ::keys [root-id root-db root-lost]}]
     (when-let [e (some-> root-lost deref)]
       (throw (ex-info "Discarding a secondary-index build whose GC root was lost during the scan."
                       {:type :gc/root-lost :idx-ident idx-ident :root-id root-id}
                       e)))
     (when root-id
       (roots/assert-live! root-db root-id (quot roots/DEFAULT_TTL_MS 2) {:sync? true}))))

#?(:clj
   (defn- drop-build-deltas [db idx-ident]
     (let [remaining (dissoc (:secondary-index-build-deltas db) idx-ident)]
       (if (empty? remaining)
         (dissoc db :secondary-index-build-deltas)
         (assoc db :secondary-index-build-deltas remaining)))))

#?(:clj
   (defn- drop-build-failure [db idx-ident]
     (let [remaining (dissoc (:secondary-index-build-failures db) idx-ident)]
       (if (empty? remaining)
         (dissoc db :secondary-index-build-failures)
         (assoc db :secondary-index-build-failures remaining)))))

#?(:clj
   (defn cancel-secondary-index-build!
     "Atomically remove the exact secondary build generation named by
      `building-since-tx` and discard its buffered deltas.

      The generation check is the cancellation fence: a delayed timeout or
      operator request cannot remove a replacement build that reused the same
      index ident. The detached background scan may finish, but install's
      equivalent generation check prevents it from publishing into the new
      root and releases its resources."
     ([old idx-ident building-since-tx]
      (cancel-secondary-index-build! old idx-ident building-since-tx nil))
     ([old idx-ident building-since-tx failure]
      (let [status (get-in old [:schema idx-ident :db.secondary/status])
            current-boundary (get-in old [:schema idx-ident
                                          :db.secondary/building-since-tx])]
        (when-not (and (= :building status)
                       (= building-since-tx current-boundary))
          (log/raise "Secondary-index build generation is no longer current"
                     {:type :secondary-index-build-generation-mismatch
                      :idx-ident idx-ident
                      :expected-building-since-tx building-since-tx
                      :actual-building-since-tx current-boundary
                      :status status}))
        (let [entity-id (dbu/entid-strict old [:db/ident idx-ident])
              tx-report
              (binding [sec/*durable-secondary-write-context* :commit]
                (core/with old [[:db/retractEntity entity-id]] nil))]
          (-> tx-report
              (update :db-after drop-build-deltas idx-ident)
              (cond-> failure
                (assoc-in [:db-after :secondary-index-build-failures idx-ident]
                          (assoc failure :building-since-tx building-since-tx)))
              (assoc :secondary-index-build-canceled
                     {:idx-ident idx-ident
                      :building-since-tx building-since-tx})
              (as-> report (complete-db-update old report))))))))

#?(:clj
   (defn install-secondary-index!
     "Replay changes accumulated during an asynchronous backfill and publish
     the resulting index. This operation is serialized by the writer, which
     closes the handoff gap between the delta journal and normal live updates."
     [old {:keys [idx-ident index building-since-tx] :as build-result}]
     (let [transient-index (atom nil)
           final-index (atom nil)]
       (try
         (let [status (get-in old [:schema idx-ident :db.secondary/status])
               current-boundary (get-in old [:schema idx-ident
                                             :db.secondary/building-since-tx])]
           (when-not (and (= :building status)
                          (= building-since-tx current-boundary))
             (log/raise "Discarding a stale secondary-index build"
                        {:type :secondary-index-stale-build
                         :idx-ident idx-ident
                         :expected-building-since-tx current-boundary
                         :actual-building-since-tx building-since-tx
                         :status status}))
           (assert-build-root-live! build-result)
           (let [use-transient? (satisfies? sec/ITransientSecondaryIndex index)
                 t-idx (if use-transient?
                         (binding [sec/*durable-secondary-write-context* :commit]
                           (sec/-as-transient index))
                         index)
                 _ (reset! transient-index t-idx)
                 replayed (capture/reduce-deltas old idx-ident (fn [idx tx-report]
                                                                 (if use-transient?
                                                                   (do (sec/transact-or-purge! idx tx-report) idx)
                                                                   (sec/-transact idx tx-report)))
                                                 t-idx)
                 final-idx (if use-transient? (sec/-persistent! replayed) replayed)
                 _ (reset! final-index final-idx)
                 db-after (-> old
                              (assoc-in [:secondary-indices idx-ident] final-idx)
                              (assoc-in [:schema idx-ident :db.secondary/status] :ready)
                              (update-in [:schema idx-ident] dissoc
                                         :db.secondary/building-since-tx)
                              (drop-build-deltas idx-ident)
                              (drop-build-failure idx-ident))]
             (complete-db-update
              old {:db-before old
                   :db-after db-after
                   :tx-data []
                   :tx-meta {:db/txInstant (get-in old [:meta :datahike/updated-at])}
                   :secondary-index-build-guard
                   (cond-> (select-keys build-result
                                        [::gc-store-id ::gc-token ::release-root!])
                     (not (identical? index final-idx))
                     (assoc ::precursor-index index))})))
         (catch Throwable e
           (when-let [t-idx @transient-index]
             (when (satisfies? sec/IAbortableSecondaryTransient t-idx)
               (sec/-abort-transient! t-idx)))
           ;; Once persistence succeeds the transient is deliberately frozen,
           ;; so aborting it is a no-op. Close the unpublished immutable result
           ;; as well; it owns the sealed generation until commit preparation.
           (when-let [final-idx @final-index]
             (when-not (identical? index final-idx)
               (close-secondary-index! final-idx)))
           (close-secondary-index! index)
           (finish-secondary-index-build! build-result)
           (throw e))))))

#?(:clj
   (defn reset-secondary-index-build-boundary!
     "Re-anchor a recovered :building index's snapshot boundary at the current
      head. The stored boundary was set by the schema transaction; every
      transaction after it was journaled only in the process that then
      stopped, so on reconnect those datoms exist solely in the primary index.
      Moving the boundary to this head makes the scan cover everything
      committed so far while the journal covers everything committed after
      this serialized operation. Any entries journaled before it belong to
      transactions the scan will see, so they are dropped."
     [old idx-ident]
     (let [status (get-in old [:schema idx-ident :db.secondary/status])]
       (when-not (= :building status)
         (log/raise "Only a building secondary index has a snapshot boundary to reset"
                    {:type :secondary-index-not-building
                     :idx-ident idx-ident
                     :status status}))
       (complete-db-update
        old {:db-before old
             :db-after (-> old
                           (assoc-in [:schema idx-ident
                                      :db.secondary/building-since-tx]
                                     (:max-tx old))
                           (drop-build-deltas idx-ident))
             :tx-data []
             :tx-meta {:db/txInstant (get-in old [:meta :datahike/updated-at])}}))))

(defn- merge-report
  "Apply the transaction data of a merge. The report carries the parents for the
   commit loop, not the database: later transactions build on `:db-after`, and
   their commits are no merges.

   Branches allocate ids on their own. What the merge allocates lies above the
   ids of every parent, whose stored records are `parent-records`."
  [old parents parent-records {:keys [tx-data tx-meta]}]
  (assoc (complete-db-update
          old
          (binding [sec/*durable-secondary-write-context* :commit]
            (assoc (core/with (reduce ids/above old (filter stored-db? parent-records))
                              tx-data tx-meta)
                   :db-before old)))
         :datahike/merge-parents parents))

(defn merge-writer!
  "Writer operation for merge. Applies tx-data and hands the merge parents to
   the commit loop, which creates a multi-parent merge commit.

   Branches are resolved here, to the commits they name now. A parent that does
   not exist is the caller's mistake and refuses this merge only; found during
   the commit it would shut the writer down."
  [old {:keys [parents tx-data] :as args}]
  (log/trace :datahike/merge {:parent-count (count parents) :tx-count (count tx-data)})
  (let [branch (get-in old [:config :branch])
        store (:store old)
        ;; The commit loop knows the head of the branch it writes. A head from
        ;; before commit ids has none and stays a branch name.
        resolved (fn [parent cids] (or (first cids) parent))]
    #?(:clj
       (let [others (disj (set parents) branch)
             commits (mapv #(resolved % (branch-heads-as-commits store [%])) others)]
         (merge-report old (into #{branch} commits)
                       (mapv #(k/get store % nil {:sync? true}) others)
                       args))
       :cljs
       (pa/async
        (loop [remaining (seq (disj (set parents) branch))
               parents #{branch}
               records []]
          (if remaining
            (let [parent (first remaining)
                  cids (pa/await (dip/chan->async-expr (resolve-parents store [parent] {})))
                  record (pa/await (dip/chan->async-expr (k/get store parent nil {:sync? false})))]
              (recur (next remaining) (conj parents (resolved parent cids)) (conj records record)))
            (merge-report old parents records args)))))))

(defn- read-current
  "Yields `[value revision]` of a mutable `key` as the store itself holds it. A
   tiered store answers a plain read from its frontend, which can be behind."
  [store key]
  (go-try-
   (if (k/conditional-write-domain store)
     (<?- (k/get store key nil {:sync? false :with-revision? true}))
     [(<?- (k/get store key nil {:sync? false})) nil])))

(defn- fast-forward-target
  "Yields the stored record that `target`, a commit id or a branch, stands for.
   It becomes a head, so it is checked against the store header like every head,
   and carries exactly the header's create-time settings."
  [store target]
  (go-try-
   (when-not (or (uuid? target) (keyword? target))
     (log/raise "The target of a fast-forward must be a commit id or a branch."
                {:type :fast-forward/invalid-target :target target}))
   (when (keyword? target) (sh/check-branch-name! target))
   ;; A deleted branch leaves its head record behind until GC.
   (when (and (keyword? target)
              (not (contains? (set (first (<?- (read-current store :branches)))) target)))
     (log/raise "Branch does not exist." {:type :branch-does-not-exist :branch target}))
   (let [stored (if (keyword? target)
                  (first (<?- (read-current store target)))
                  (<?- (k/get store target nil {:sync? false})))
         cid (when (stored-db? stored)
               (get-in stored [:meta :datahike/commit-id]))]
     (when-not (and cid (or (keyword? target) (= cid target)))
       (log/raise "The target of a fast-forward is not a commit in this store."
                  {:type :fast-forward/target-not-found :target target}))
     (sh/check-head! store stored))))

(defn- check-descends-from!
  "Yields an error unless the commit `ancestor` can be reached from the record
   `stored` through parent commits. Reads the records in between, and the whole
   history if there is no such path."
  [store stored ancestor]
  (let [parents #(filter uuid? (get-in % [:meta :datahike/parents]))
        cid (get-in stored [:meta :datahike/commit-id])]
    (go-try-
     (loop [to-check (vec (parents stored))
            visited #{cid}
            missing? false]
       (if-let [id (first to-check)]
         (cond
           (= id ancestor) nil
           (visited id) (recur (subvec to-check 1) visited missing?)
           :else (let [record (<?- (k/get store id nil {:sync? false}))]
                   (recur (into (subvec to-check 1) (parents record))
                          (conj visited id)
                          (or missing? (nil? record)))))
         (if missing?
           (log/raise "Cannot tell whether the branch head is an ancestor of the target: part of the target's history is not in this store."
                      {:type :fast-forward/incomplete-history :head ancestor :target cid})
           (log/raise "The branch has commits that the target does not contain. Merge instead."
                      {:type :fast-forward/diverged :head ancestor :target cid})))))))

(defn- check-not-replicated!
  "A replica over Kabel is sent what is written through the store that serves it.
   A fast-forward writes only the head, so a replica would get a head without the
   index nodes that were written through the connection of another branch."
  [store]
  (when (some-> (kp/-get-write-hooks store) deref seq)
    (log/raise "This store is served to replicas, which would not receive the data of the target. Fast-forward is not supported here. Merge instead."
               {:type :fast-forward/replicated-store})))

(defn- building? [schema]
  (some #(and (map? %) (= :building (:db.secondary/status %))) (vals schema)))

(defn- check-no-index-build!
  "A build in progress belongs to the head it was started on."
  [avet-build schema cid]
  (when (or avet-build (building? schema))
    (log/raise "An index is being built. Fast-forward when the build has finished or was cancelled."
               {:type :fast-forward/index-build-active :commit-id cid})))

(defn- pin-target!
  "Root the commit `stored` so that no collection takes it before a branch names
   it. Yields the root's id.

   A root is honoured by every collection that reads the registry later. One in
   this process that may have read it already is still running, and is refused;
   one that has finished has removed the record, if it was going to. A collection
   with a cutoff in ANOTHER process that is already sweeping is not noticed."
  [db stored]
  (go-try-
   (let [store (:store db)
         cid (get-in stored [:meta :datahike/commit-id])
         root-id (<?- (roots/root! db {:kind :ref :record stored :note "fast-forward"}))
         error (cond
                 (pos? (:active (gc/cutoff-collections
                                 (ds/canonical-store-id store (get-in db [:config :store])))))
                 (ex-info "A garbage collection with a cutoff is running and may take the target. Fast-forward when it has finished."
                          {:type :fast-forward/gc-running :target cid})

                 (not (<?- (k/get store cid nil {:sync? false})))
                 (ex-info "The target of a fast-forward was garbage collected."
                          {:type :fast-forward/target-not-found :target cid}))]
     (when error
       (<?- (roots/release! db root-id))
       (throw error))
     root-id)))

(defn- write-fast-forward-head!
  "Yields the revision the head record was written at, nil if the store has none.
   If the write fails and it cannot be confirmed that it landed after all, the
   error has the type `:fast-forward/outcome-unknown`: the write may still land."
  [store branch record revision]
  (go-try-
   (let [written (try
                   (<?- (k/assoc store branch record
                                 (cond-> {:sync? false}
                                   revision (assoc :expected-revision revision
                                                   :with-revision? true))))
                   (catch #?(:clj Throwable :cljs :default) e
                     (when (= :konserve/revision-mismatch (:type (ex-data e)))
                       (throw e))
                     {::write-error e}))]
     (if-let [error (when (map? written) (::write-error written))]
       (let [[stored current] (try (<?- (read-current store branch))
                                   (catch #?(:clj Throwable :cljs :default) _ nil))]
         (if (= (get-in record [:meta :datahike/commit-id])
                (get-in stored [:meta :datahike/commit-id]))
           current
           (throw (ex-info "Writing the branch head failed, and it is not known whether the write took effect. The writer shuts down; release and reconnect."
                           {:type :fast-forward/outcome-unknown :branch branch}
                           error))))
       (when revision (second written))))))

(defn- fast-forward*
  "Writer operation: make the existing commit `target` (a commit id or a branch)
   the head of `old`'s branch, provided the current head is one of its
   ancestors. Only the head record is written; the commit keeps its id.

   Unlike other writer operations this publishes the head itself, so `old` must
   be the durable head with nothing applied on top. Yields a report whose
   `:db-after` is `old` itself if the branch is already at `target`, and else
   has `::rebuild` in its metadata: the secondary indexes the caller has to
   rebuild because they are not stored."
  [old target expected-head]
  (let [{:keys [store config]} old
        branch (:branch config)
        head-cid (get-in old [:meta :datahike/commit-id])
        ;; Only an exclusive writer builds indexes in the background. A shared
        ;; one shows an index that is not stored as :building for good.
        exclusive? (= :exclusive (get-in config [:writer :writer-ownership]))
        report (fn [db]
                 (db/map->TxReport
                  {:db-before old
                   :db-after db
                   :tx-data []
                   :tempids {}
                   :tx-meta {:db/commitId (get-in db [:meta :datahike/commit-id])}}))]
    (go-try-
     (when-not (and head-cid (:commit-graph? config true))
       (log/raise "Fast-forward needs commit records. This database keeps none (:commit-graph? false), or its head predates them."
                  {:type :fast-forward/no-commit-graph :branch branch}))
     ;; Also for an exclusive writer, which otherwise trusts its memory: after a
     ;; release and a reconnect there can be another one.
     (let [[head revision] (<?- (read-current store branch))
           actual-head (get-in head [:meta :datahike/commit-id])]
       ;; Check the durable value even for a no-op. The same read supplies the
       ;; revision that fences the write after ancestry and predicate checks.
       (when (and expected-head (not= expected-head actual-head))
         (throw (ex-info "The branch is no longer at the expected commit."
                         {:type :fast-forward/stale-head :branch branch
                          :expected-head expected-head :actual-head actual-head})))
       (when (not= head-cid actual-head)
         (throw (ex-info "The branch head moved during the fast-forward, so it was not applied."
                         {:type :datahike/head-conflict :branch branch})))
       (when (and (nil? revision) (or expected-head (fencing-required? old)))
         (log/raise "The branch head has no revision to fence against, but this operation requires fencing."
                    {:type :datahike/fencing-unavailable :branch branch}))
       (let [stored (<?- (fast-forward-target store target))
             target-cid (get-in stored [:meta :datahike/commit-id])]
         (if (= head-cid target-cid)
           (report old)
           (do
             (check-not-replicated! store)
             (check-no-index-build! (:avet-build old) (when exclusive? (:schema old)) head-cid)
             (<?- (check-descends-from! store stored head-cid))
             (let [root-id (<?- (pin-target! old stored))]
               (try
                 (let [;; The stored status: loading shows an index that is not
                       ;; stored as :building although its build has finished.
                       ;; This first read can satisfy materialize-head from the
                       ;; schema cache, so await any tiered fill here too.
                       schema-meta (<?- (read-schema-meta store stored {:sync? false :await-read-through? true}))
                       _ (check-no-index-build! (:avet-build stored)
                                                (or (:schema schema-meta) (:schema stored))
                                                target-cid)
                       ;; Before the head moves: missing nodes must fail here.
                       db (assoc (<?- (materialize-head old stored store false))
                                 :writer (:writer old))
                       ;; There are no datoms to judge. The operation's name tells
                       ;; a predicate to compare the two databases if it needs to.
                       candidate (assoc (report db) :datahike/tx-ops #{:db/fast-forward})
                       result #?(:clj (txp/check-report candidate)
                                 :cljs (<?- (dt/pcps->chan (txp/check-report candidate true)
                                                           :fast-forward/predicate)))
                       ;; As in force-branch!: the branch may stop naming its
                       ;; schema record, which can then be collected.
                       _ (sc/forget-schema-meta-durable! store)
                       _ (<?- (roots/assert-live! old root-id nil))
                       written (<?- (write-fast-forward-head!
                                     store branch
                                     (-> stored
                                         (update :config sh/record-config)
                                         (assoc-in [:config :branch] branch))
                                     revision))]
                   (with-meta
                     (assoc result :db-after (cond-> db written (assoc ::head-revision written)))
                     {::rebuild (when exclusive?
                                  (into [] (keep (fn [[ident entry]]
                                                   (when (building? {ident entry}) ident)))
                                        (:schema db)))}))
                 (finally
                   (try (<?- (roots/release! old root-id))
                        (catch #?(:clj Throwable :cljs :default) e
                          ;; It expires by itself, and the head may have moved.
                          (log/warn :datahike/fast-forward-root-not-released
                                    {:id root-id :error e})))))))))))))

(defn fast-forward! [old target]
  (fast-forward* old target nil))

(defn compare-and-fast-forward! [old expected-head target]
  (when-not (uuid? expected-head)
    (throw (ex-info "The expected head must be a commit id."
                    {:type :fast-forward/invalid-expected-head :expected-head expected-head})))
  (fast-forward* old target expected-head))

#?(:clj
   (defn- validate-secondary-backfill-writer!
     "Reject a new asynchronous backfill before its schema report reaches the
      commit queue. This belongs at the writer boundary so pure `db-with` can
      still model a :building database without owning a writer."
     [old {:keys [db-after]}]
     (let [before (:schema old)
           new-building
           (into []
                 (keep (fn [[ident entry]]
                         (when (and (= :building (:db.secondary/status entry))
                                    (not= :building
                                          (get-in before
                                                  [ident :db.secondary/status])))
                           ident)))
                 (:schema db-after))
           writer-config (get-in old [:config :writer])
           local-exclusive? (and (= :self (get writer-config :backend :self))
                                 (= :exclusive
                                    (get writer-config :writer-ownership :shared)))]
       (when (and (seq new-building) (not local-exclusive?))
         ;; Factories already ran in core/with. Close any native private
         ;; generation before refusing its uncommitted schema report.
         (doseq [idx-ident new-building]
           (close-secondary-index! (get-in db-after [:secondary-indices idx-ident])))
         (log/raise
          "Asynchronous secondary-index backfill currently requires local exclusive writer ownership. Remote writers cannot transfer a live build generation, and shared writers cannot coordinate its local scratch journal across processes."
          {:type :secondary-index-backfill-unsupported-writer
           :idx-ident (first new-building)
           :idx-idents (set new-building)
           :writer writer-config})))))

#?(:cljs
   (defn ^:no-doc transact-async
     "Evaluate one local writer attempt. Only the commit loop may publish it.
      Superseded nodes are speculative until publication. On this path leave
      their reclamation to offline GC, including after a fencing conflict."
     [old {:keys [tx-meta tx-options] :as args}]
     (pa/async
      (let [config (:config old)]
        (when-let [unsupported
                   (cond
                     (not= :datahike.index/persistent-set (:index config)) :index
                     (get-in config [:online-gc :enabled?]) :online-gc
                     ;; Immutable local adapters can participate in a speculative db.
                     ;; A transient adapter or durable generation needs an owner
                     ;; that can roll back after suspension and predicate rejection.
                     (or (seq (:secondary-index-keys old))
                         (some (fn [ids]
                                 (some #(= :building (get-in old [:schema % :db.secondary/status])) ids))
                               (vals (get-in old [:rschema :db.secondary/index])))
                         (some #(or (sec/durable-secondary? %)
                                    (satisfies? sec/ITransientSecondaryIndex %))
                               (vals (:secondary-indices old)))) :secondary-index)]
          (throw (ex-info "Operation needs a resident transaction evaluator"
                          {:error :transact/unsupported-async :operation unsupported}))))
      (let [storage (get-in old [:store :storage])
            attempt (when storage (attempt-storage storage))
            tx-data (if-let [prepare (:datahike.writer/prepare-tx-data args)]
                      (pa/await (txf/invoke prepare [old] true))
                      (:tx-data args))
            initial (cond-> (core/initial-report old tx-meta)
                      attempt (update :db-after bind-primary-storage attempt))
            ;; A mutated root loses its address even if siblings are still
            ;; cold. Check the actual reader bound to the attempt. Only the
            ;; native memory store guarantees synchronous reads here.
            resident? (and (= :memory (get-in old [:config :store :backend]))
                           (instance? MemoryStore (:store storage)))
            report (pa/await (dbtx/transact-tx-data-internal
                              initial tx-data tx-options nil (cond-> {:sync? false}
                                                               resident? (assoc ::dbtx/resident? true))))]
        (when (and attempt (seq @(:pending-writes attempt)))
          (throw (ex-info "Unexpected index flush during evaluation"
                          {:error :transact/premature-flush})))
        (complete-db-update old (cond-> report
                                  attempt (update :db-after bind-primary-storage storage)))))))

(defn transact! [old {:keys [tx-data tx-meta tx-options] :as args}]
  (let [tx-data (if-let [prepare (:datahike.writer/prepare-tx-data args)]
                  (prepare old)
                  tx-data)]
    (log/debug :datahike/transact {:tx-count (count tx-data)})
    (log/trace :datahike/transact-detail {:tx-data tx-data :tx-meta tx-meta})
    (let [tx-report (binding [sec/*durable-secondary-write-context* :commit]
                      (core/with old tx-data tx-meta tx-options))]
      #?(:clj (validate-secondary-backfill-writer! old tx-report))
      (complete-db-update old tx-report))))

#?(:clj
   (defn ^:no-doc begin-avet-build!
     "Accept one durable background request without changing effective schema.
      Completion is a separate fenced activation, not success of this report."
     [old patch]
     (avet-job/supported! old)
     (let [base (if (:datahike.backfill.runtime/lost-lineage? old)
                  (dissoc old :avet-build :avet-build-journal :avet-build-effects
                          :avet-build-invalidated? :datahike.backfill.runtime/lost-lineage?)
                  old)
           request (avet-admission/plan base patch)
           descriptor (avet-job/descriptor base request)
           report (binding [sec/*durable-secondary-write-context* :commit]
                    (core/with base [] nil))]
       (complete-db-update
        old (update (assoc report :db-before old :avet-build-id (:id descriptor)) :db-after
                    #(-> %
                         (assoc :avet-build descriptor)
                         (dissoc :avet-build-journal :avet-build-effects
                                 :avet-build-invalidated? :avet-build-result)))))))

#?(:clj
   (defn ^:no-doc install-avet-build!
     "Apply a coordinator-owned prepared certificate through ordinary report
      admission. The coordinator retains private resources through publication."
     [old certificate]
     (avet-job/supported! old)
     (when-not (avet-job/matches? old (:avet-build old))
       (throw (ex-info "AVET schema or branch prerequisites changed."
                       {:type :avet-build-stale-schema})))
     (let [report (binding [sec/*durable-secondary-write-context* :commit]
                    (core/with-prepared-avet old certificate))]
       (complete-db-update
        old (assoc-in report [:db-after :avet-build-result]
                      {:id (get-in old [:avet-build :id]) :status :ready})))))

#?(:clj
   (defn ^:no-doc cancel-avet-build!
     "Retire only the named durable generation. Safe for recovery on any writer;
      cancellation performs no private build or schema change."
     ([old id] (cancel-avet-build! old id :canceled))
     ([old id reason]
      (when-not (and (uuid? id) (= id (get-in old [:avet-build :id])))
        (throw (ex-info "Cannot cancel a different AVET generation."
                        {:type :avet-build-generation-mismatch :id id})))
      (when-not (contains? #{:canceled :schema-changed :head-conflict :owner-lost
                             :recovered :build-failed :unsupported-operation}
                           reason)
        (throw (ex-info "Unknown AVET cancellation reason."
                        {:type :avet-build-invalid-cancellation})))
      (let [report (binding [sec/*durable-secondary-write-context* :commit]
                     (core/with old [] nil))]
        (complete-db-update
         old (update report :db-after
                     #(-> %
                          (dissoc :avet-build :avet-build-journal :avet-build-effects
                                  :avet-build-invalidated?)
                          (assoc :avet-build-result
                                 {:id id :status (if (= :canceled reason) :canceled :failed)
                                  :reason reason}))))))))

(defn load-entities
  [old entities]
  (log/debug :datahike/load-entities {:entity-count (count entities)})
  (complete-db-update
   old
   (binding [sec/*durable-secondary-write-context* :commit]
     (core/load-entities-with old entities nil nil))))

(defn ^:no-doc load-entities-migrating
  "`load-entities` threading an import's id mapping. **Internal to
   `datahike.migrate`.**

   `migration` is the `{:eids … :tids …}` map `transact-entities-directly` takes
   in and hands back on the report: an import is many calls, and a ref in a late
   batch may name an entity first seen in an early one, so the mapping has to
   survive between them.

   A SEPARATE function rather than an arity on `load-entities`, because that one
   is public, `:stability :stable`, and declared in `datahike.api.specification`
   as taking exactly two arguments. Widening it would have made an
   import-internal id map part of the contract that generates the Java, pod, CLI
   and TypeScript bindings, where it means nothing — and this release already
   changes `load-entities`' BEHAVIOUR (transaction ids no longer vary with
   `:batch-size`). One change to a stable function is a documented bug fix; two
   is a habit."
  ([old entities migration] (load-entities-migrating old entities migration nil))
  ([old entities migration cursor]
   (log/debug :datahike/load-entities-migrating {:entity-count (count entities)})
   (when-let [expected (:expected-max-t migration)]
     (when (not= (long expected) (long (:max-t old)))
       (throw (ex-info (str "The database was written to during this import, which keeps the source's ids"
                            " or moves them by a fixed distance. The two could have used the same ids, so the"
                            " import stops. Let nothing else write while it runs, or use :eids :allocate.")
                       {:error :import/concurrent-write
                        :expected-max-t expected :max-t (:max-t old)}))))
   ;; A dump may put several source transactions in one import batch. If one of
   ;; those transactions declares a secondary index and a later one contains
   ;; :db.secondary/only values, applying the whole batch as one pure step would
   ;; instantiate the index only at the very end. The primary would have to
   ;; discard the values before an authoritative secondary existed.
   ;;
   ;; Checkpoint the PURE in-memory replay after each transaction that declares
   ;; a secondary. Nothing is published between segments: complete-db-update is
   ;; still called exactly once below. The checkpoint merely lets
   ;; finalize-secondary-indices create the fully configured, empty generation
   ;; before later source transactions feed values into it. Transaction groups
   ;; without a declaration stay coalesced, so ordinary import throughput is
   ;; unchanged.
   (let [secondary-declaration?
         (fn [records]
           (some (fn [record]
                   (contains? #{:db.secondary/type :db.secondary/attrs}
                              (nth record 1)))
                 records))
         segments
         (loop [tx-groups (seq (partition-by #(nth % 3) entities))
                current []
                result []]
           (if-let [group (first tx-groups)]
             (let [current (into current group)]
               (if (secondary-declaration? group)
                 (recur (next tx-groups) [] (conj result current))
                 (recur (next tx-groups) current result)))
             (cond-> result (seq current) (conj current))))
         report
         (loop [remaining (seq segments)
                db old
                migration migration
                tx-data []
                tempids {}]
           (if-let [segment (first remaining)]
             (let [segment-report
                   (binding [sec/*durable-secondary-write-context* :commit]
                     (core/load-entities-with db segment nil migration))]
               (recur (next remaining)
                      (:db-after segment-report)
                      (:migration segment-report)
                      (into tx-data (:tx-data segment-report))
                      (merge tempids (:tempids segment-report))))
             {:db-before old
              ;; A resumable import's CURSOR rides in the commit's `:meta`, so
              ;; it becomes durable in the same head write as the datoms it
              ;; describes — the two cannot disagree after a crash. See
              ;; `datahike.migrate/run-import`, "Resuming".
              :db-after (if cursor
                          (let [c (if (fn? cursor) (cursor migration) cursor)
                                head (get-in old [:meta :datahike.import/cursor])
                                head-pos (when head [(:import-id head) (:status head)
                                                     (:chunk head) (:offset head)])]
                            ;; COMPARE-AND-SET on the import's position: the
                            ;; batch was cut from the position `:prev` names, and
                            ;; lands only if the head is still there. Two resumers
                            ;; of one import otherwise both apply the same batch.
                            ;; This runs inside the writer, against the db every
                            ;; commit of this connection is built on.
                            (when (not= (:prev c) head-pos)
                              (throw (ex-info (str "Another import moved this database on since this batch "
                                                   "was cut (expected position " (pr-str (:prev c))
                                                   ", found " (pr-str head-pos) "). Two resumers "
                                                   "of one import are running; this one stops.")
                                              {:error :resume/conflict
                                               :expected (:prev c) :found head-pos})))
                            ;; ...and on the head's `:max-tx`. An ordinary
                            ;; transaction between two batches leaves the
                            ;; position alone; the import keeps the source's
                            ;; transaction ids, so applying the batch anyway
                            ;; could land on the id that transaction took, and
                            ;; the next cursor would hide the interference.
                            (when (and (contains? c :prev-max-tx)
                                       (not= (long (:max-tx old)) (long (:prev-max-tx c))))
                              (throw (ex-info (str "The database was written to since this import's last "
                                                   "batch (max-tx " (:max-tx old) ", the import expected "
                                                   (:prev-max-tx c) "). A resumable import needs the target "
                                                   "to itself; this one stops.")
                                              {:error :import/resume-target-changed
                                               :expected-max-tx (:prev-max-tx c) :max-tx (:max-tx old)})))
                            ;; `:max-tx` from the database this batch produced
                            (assoc-in db [:meta :datahike.import/cursor]
                                      (-> c (dissoc :prev :prev-max-tx) (assoc :max-tx (:max-tx db)))))
                          db)
              :tx-data tx-data
              :tempids tempids
              :tx-meta nil
              :migration (cond-> migration
                           (:expected-max-t migration) (assoc :expected-max-t (:max-t db)))}))]
     (complete-db-update old report))))

(def ^:private index-keys
  [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet])

#?(:clj
   (defn- counts-complete-meta
     "`meta` for a persistent-set database whose every index branch is stored with
      its count: the mark, and `:persistent.set/version` raised to this runtime's so
      that `connector/version-check` refuses the database to a runtime with an older
      persistent-sorted-set -- one whose writes would store branches without counts
      under the mark."
     [meta]
     (cond-> (assoc meta :datahike/index-counts dii/counts-complete)
       (neg? (compare (str (:persistent.set/version meta)) (str dt/persistent-set-version)))
       (assoc :persistent.set/version dt/persistent-set-version))))

(defn ^:no-doc recount-indices!
  "Writer operation: store every branch of every index of `old` with its element
   count, mark the database `dii/counts-complete`, and commit. The front door is
   `datahike.index.recount/recount!`.

   Runs on the writer so that the database it recounts is the one it commits.

   The commit carries NO transaction, like `publish-built-db!`: the database is the
   same one, datom for datom, with the uncounted branches (and the path above each)
   made dirty so that they are written with their counts. No tx entity, no :max-tx
   step, nothing for a transaction predicate or a listener to see.

   It raises `:persistent.set/version` in the database's meta to this runtime's.
   `connector/version-check` then refuses the database to a runtime with an older
   persistent-sorted-set -- one whose writes would store branches without counts
   under the mark.

   A rewritten branch gets a new address, on a :crypto-hash? store as well."
  [old]
  #?(:cljs
     (throw (ex-info "Index counts can only be rewritten from the JVM."
                     {:type :recount/unsupported-platform}))
     :clj
     (let [index (get-in old [:config :index])]
       (when-not (= :datahike.index/persistent-set index)
         (throw (ex-info "Only persistent-set indices keep counts; there is nothing to recount."
                         {:type :recount/unsupported-index :index index})))
       ;; The writer treats any operation it does not know as one a running AVET
       ;; build cannot survive, and fails the build.
       (when (:avet-build old)
         (throw (ex-info "Index counts cannot be rewritten while an AVET build is running; wait for it to finish."
                         {:type :recount/avet-build-active})))
       (let [storage (get-in old [:store :storage])
             freed-set (:freed-set storage)
             freed-before (if freed-set @freed-set #{})
             unhint! (fn []
                       (when freed-set
                         (let [mine (reduce disj @freed-set freed-before)]
                           (when (seq mine)
                             (swap! freed-set #(reduce disj % mine))
                             (swap! (:freed-addresses storage) #(filterv (fn [[a _]] (not (contains? mine a))) %))
                             (when-let [stacks (:freed-stacks storage)]
                               (swap! stacks #(reduce dissoc % mine)))))))
             counted (try
                       (reduce (fn [db k]
                                 (if-let [ix (get db k)]
                                   (assoc db k (dii/recount index ix))
                                   db))
                               old index-keys)
                       (finally (unhint!)))]
         ;; Rewriting reports each replaced node as freed. Take those hints back.
         ;; If this commit loses a head race, the winning head still names the
         ;; nodes, and online GC -- on this connection or a background collector on
         ;; this storage -- would recycle addresses that are live. A rejected
         ;; transaction has that exposure; a maintenance step need not. The
         ;; replaced nodes are left to offline GC (`d/gc-storage`), which decides by
         ;; reachability.
         (complete-db-update
          old
          {:db-before old
           :db-after  (update counted :meta counts-complete-meta)
           :tx-data   []
           :tempids   {}
           :tx-meta   {:db/txInstant (dt/get-date)}})))))

(defn publish-built-db!
  "Replace `old`'s indexes and derived fields wholesale with ones built OUTSIDE
   the writer, and hand the result to the ordinary commit path.

   `datahike.migrate/run-index-build` builds six index trees from a dump by
   sorting it, which takes as long as the import takes. Doing that inside the
   writer's transaction loop would block every other write on this connection for
   the duration and, worse, would put a multi-minute synchronous call inside a
   `go` block. So the build happens outside and this only substitutes the
   result — the writer's own commit loop then flushes, commits and publishes it,
   which is what keeps an index-build import's durability identical to a transaction's.

   `fields` carries only what a bulk build computes: the index trees, the
   schema-derived maps, the allocator state, `:hash`, `:op-count`. Everything
   else — store, config, writer, meta, system entities — is `old`'s, so this
   cannot smuggle in a database from somewhere else.

   `:tx-data` is empty and this is deliberately NOT wrapped in `with-tx-pred`: a
   transaction predicate judges datoms, and an index-build import presents none for it to
   judge. A store that relies on a tx-pred as a gate should not enable `:build-indexes?`.

   Refuses a non-empty `old`, which is the same precondition
   `migrate/check-target!` enforces one level up — restated here because this is
   the function that would silently discard the data."
  [old fields]
  (log/debug :datahike/publish-built-db {:max-tx (:max-tx fields) :max-t (:max-t fields)})
  (when-not (zero? (count (:eavt old)))
    (throw (ex-info "publish-built-db! would discard an existing database"
                    {:error :index-build/target-not-empty})))
  (complete-db-update
   old
   {:db-before old
    ;; Every index is replaced by one built whole, so every branch has its count
    ;; whatever the (empty) target looked like before.
    :db-after  (cond-> (tracking/forget (merge old fields))
                 #?(:clj (= :datahike.index/persistent-set (get-in old [:config :index])) :cljs false)
                 (update :meta #?(:clj counts-complete-meta :cljs identity)))
    :tx-data   []
    :tempids   {}
    :tx-meta   {:db/txInstant (dt/get-date)}}))
