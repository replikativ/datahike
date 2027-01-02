(ns datahike.db.transaction
  (:require
   [clojure.spec.alpha :as s]
   [is.simm.partial-cps.async :as pa #?@(:cljs [:refer-macros [async+sync async]]
                                         :clj [:refer [async+sync]])]
   #?(:cljs [is.simm.partial-cps.sequence :as ps])
   [clojure.string :as str]
   #?(:clj [datahike.db.transaction-macros :refer [write-index]])
   [datahike.index :as di]
   [datahike.datom :as dd :refer [datom datom-tx datom-added datom?]]
   [datahike.db :as db #?@(:cljs [:refer [HistoricalDB]])]
   [datahike.array :as arr]
   [datahike.backfill.effects :as effects]
   [datahike.commit-delta :as delta]
   #?(:clj [datahike.backfill.admission :as admission])
   [datahike.attr-preds :as ap]
   [datahike.db.ids :as ids]
   [datahike.db.interface :as dbi]
   [datahike.db.search :as dbs]
   [datahike.db.utils :as dbu]
   [datahike.dependency-tracking :as tracking]
   [datahike.bitemporal.platform :as bp]
   [datahike.constants :as c :refer [tx0 e0 emax txmax]]
   #?(:cljs [datahike.tx-fn :as txf])
   [datahike.tools :refer [get-date date->epoch-ms]]
   [datahike.value :as value]
   [replikativ.logging :as log]
   [datahike.schema :as ds]
   [datahike.time :as time]
   [datahike.store :as store]
   [datahike.index.secondary :as sec]
   ;; The id-mapping vocabulary. `migrated-eid`/`remember-eid` below serve
   ;; `transact-entities-directly` and nothing else — they are import helpers
   ;; that happen to live here — so taking the rule from the namespace that
   ;; owns mappings is the direction that keeps the two import paths agreeing.
   [datahike.migrate.ids :as mids]
   [org.replikativ.persistent-sorted-set.arrays :as arrays])
  #?(:cljs (:require-macros [datahike.db.transaction-macros :refer [write-index]] [datahike.datom :refer [datom]]))
  #?(:clj (:import [clojure.lang ExceptionInfo]
                   [datahike.datom Datom]
                   [datahike.db HistoricalDB]
                   [java.util Date])))

;; What an error shows of a datom: the attribute by its name.
(defn- named [db ^Datom datom]
  [(.-e datom) (dbu/attr-ident db (.-a datom)) (.-v datom)])

(defn- named-op [db [_ _ a :as op]]
  (cond-> op (number? a) (assoc 2 (dbu/attr-ident db a))))

;; Internal transaction calls carry nil for direct execution or
;; {:sync? false} for the suspendable CLJS writer. The JVM has no mode
;; argument and async+sync erases await sites at macro expansion.
(defn validate-datom
  #?(:cljs ([db datom] (validate-datom db datom nil)))
  ([db ^Datom datom #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    (when (and (datom-added datom)
               (dbu/is-attr? db (.-a datom) :db/unique))
      (when-let [found (not-empty (pa/await (dbi/datoms db :avet [(.-a datom) (.-v datom)] #?@(:cljs [opts]))))]
        (log/raise "Cannot add " (named db datom) " because of unique constraint: " (mapv #(named db %) found)
                   {:error :transact/unique :attribute (dbu/attr-ident db (.-a datom)) :datom datom}))))))

(defn- conform-val
  "`v` as attribute `a` stores it (`ds/conform-value`). Throws if the attribute
   declares a type that has no such value."
  [v [_ _ a _ _ :as at] {:keys [schema ref-ident-map ident-ref-map] :as db}]
  (when (nil? v)
    (log/raise "Cannot store nil as a value at " (named-op db at)
               {:error :transact/syntax, :value v, :context at}))
  (when-not (value/well-formed? v)
    (log/raise "Cannot store " (pr-str v) " at " (named-op db at) ": its text has half of a UTF-16 surrogate pair, "
               "which is no character. Use a byte array for data that is not text."
               {:error :transact/malformed-text :value v :attribute (dbu/attr-ident db a)}))
  (let [a-ident (dbu/attr-ident db a)
        value-type (ds/declared-type a-ident schema)
        ;; `:db/valueType` and its like hold the id of a system entity and are
        ;; checked by its name.
        system? (dbu/system-attrib-ref? db a)
        v-ident (if system? (get ref-ident-map v v) v)]
    (if (or system? value-type)
      (let [conformed (ds/conform-value value-type v-ident)]
        (when (nil? conformed)
          (let [data {:error :transact/schema :value v-ident :attribute a-ident :schema (get-in db [:schema a-ident])}]
            (when (and (= :db.type/float value-type) (number? v-ident))
              (log/raise "Bad entity value " v-ident " at " (named-op db at) ", value does not match schema definition. "
                         "A float cannot hold it exactly. Convert it first (`float`, `Math.fround`), "
                         "or declare the attribute :db.type/double." data))
            (log/raise "Bad entity value " v-ident " at " (named-op db at) ", value does not match schema definition. Must be conform to: "
                       (ds/describe-type value-type) data)))
        (cond
          system?                        (get ident-ref-map v-ident v)
          (= :db.type/tuple value-type)  (ds/conform-tuple (dbu/attr-schema db a-ident) conformed)
          :else                          conformed))
      (arr/plain-bytes v))))

(defn- moments->instants
  "Transaction metadata with its moments as `:db.type/instant` holds them."
  [tx-meta]
  (reduce (fn [m k] (if-let [d (some-> (get m k) time/->instant)] (assoc m k d) m))
          tx-meta [:db/txInstant :db.valid/from :db.valid/to]))

(defn- as-stored
  "`v` as attribute `a` holds it, or `v` itself if it cannot hold it."
  [db a v]
  (if (dbu/system-attrib-ref? db a)
    (get (:ident-ref-map db) v v)
    (let [stored (ds/stored-form (dbi/-schema db) (dbu/attr-ident db a) v)]
      (arr/plain-bytes (if (nil? stored) v stored)))))

(defn- reserved-id?
  "The ids of partition 0 are for Datahike's own entities and for attributes.
   Attributes get theirs as they are needed, so data at an id that is still free
   would end up on one of them. `schema?`: for the description of an attribute."
  [db id schema?]
  (let [id (long id)]
    (and (< id c/partition-size)
         (not (contains? (dbi/-system-entities db) id))
         (or (< id c/first-schema-id)
             (and (not schema?) (> id (long (:max-schema-id db))))))))

(defn- check-id!
  "`id`, chosen by the caller, for an entity that `ent` is about or refers to."
  [db id schema? ent]
  (let [id (long id)]
    (when (reserved-id? db id schema?)
      (log/raise (str "Entity id " id " is not for data: the ids below " c/partition-size " belong to attributes"
                      " and to Datahike. Ids are allocated by the database: use a tempid (a negative number or"
                      " a string), or leave out :db/id.")
                 {:error :entity-id/reserved :entity-id id :context ent})))
  id)

(defn- current-tx [report]
  (ids/next-tx (:db-before report)))

(defn- #?@(:clj [^Boolean tx-id?]
           :cljs [^boolean tx-id?])
  [e]
  (or (= e :db/current-tx)
      (= e ":db/current-tx")                                ;; for datahike.js interop
      (= e "datomic.tx")
      (= e "datahike.tx")))

(defn- #?@(:clj [^Boolean tempid?]
           :cljs [^boolean tempid?])
  [x]
  (or (and (number? x) (neg? x)) (string? x)))

(defn- schema-entity-map? [entity]
  (or (contains? entity :db/valueType) (contains? entity :db/cardinality)
      (contains? entity :db.secondary/type)))

(defn- schema-tempids
  "The tempids in transaction data `es` that name a schema entity. Its id comes
   from the schema range, and the first operation on a tempid need not be the
   one that tells."
  [db es]
  (into #{}
        (keep (fn [x]
                (cond
                  (map? x) (when (schema-entity-map? x) (:db/id x))
                  (and (sequential? x) (= :db/add (first x))
                       (let [a (nth x 2 nil)]
                         (ds/defines-schema-entity? (if (number? a) (dbi/-ident-for db a) a))))
                  (nth x 1))))
        es))

(defn- with-schema-tempids
  "`report`, aware of the schema entities in `es`, more transaction data."
  [report es]
  (let [before (::schema-tempids report)]
    (assoc report ::schema-tempids
           (delay (into (schema-tempids (:db-before report) es) (some-> before force))))))

(defn- new-eid
  "An id for the new entity that `e`, a tempid or nil, stands for."
  [report e schema?]
  (let [db (:db-after report)]
    (if (or schema? (and (some? e) (contains? (force (::schema-tempids report)) e)))
      (ids/next-schema-id db)
      (ids/next-eid db))))

(defn- allocate-eid
  ([report eid]
   (update-in report [:db-after] ids/advance eid))
  ([report e eid]
   (cond-> report
     (tx-id? e)
     (assoc-in [:tempids e] eid)
     (tempid? e)
     (assoc-in [:tempids e] eid)
     true
     (update-in [:db-after] ids/advance eid))))

(defn- ident-owner
  "The entity whose present name is `ident`."
  [db ident]
  (let [e (get (:ident-ref-map db) ident)]
    (when (= ident (get (:ref-ident-map db) e)) e)))

;; `:ident-ref-map` has the earlier names too, `:ref-ident-map` only the present
;; ones. Both follow from the datoms of `:db/ident` and `:db/formerIdents`, in
;; whatever order a transaction has them.

(defn- own-properties
  "The schema entry of entity `e`, which it keeps under its name if it has one."
  [db e]
  (let [entry (get-in db [:schema e])]
    (if (keyword? entry) (get-in db [:schema entry]) entry)))

(defn- drop-name
  "`db` in which `ident` no longer stands for `e`, unless it is an earlier name."
  [db e ident]
  (if (and (= e (get (:ident-ref-map db) ident))
           (not (some #{ident} (:db/formerIdents (own-properties db e)))))
    (update db :ident-ref-map dissoc ident)
    db))

(defn- bind-schema-ident [db e ident]
  (let [schema (dbi/-schema db)
        owner (ident-owner db ident)
        previous (get schema e)]
    (when (and owner (not= e owner))
      (log/raise (str "Schema with attribute " ident " already exists")
                 {:error :transact/schema :attribute ident}))
    ;; An unnamed entity holds its properties under its eid. A schema
    ;; supplied at creation can already declare properties under the name.
    (let [entry (if (keyword? previous)
                  (get schema previous)
                  (merge (get schema ident) previous))
          db (if (and (keyword? previous) (not= previous ident))
               (-> (drop-name db e previous) (update :schema dissoc previous))
               db)]
      (-> db
          (assoc-in [:schema ident] (assoc entry :db/ident ident))
          (assoc-in [:schema e] ident)
          (assoc-in [:ident-ref-map ident] e)
          (assoc-in [:ref-ident-map e] ident)))))

(defn update-schema [db ^Datom datom]
  (let [schema (dbi/-schema db)
        e (.-e datom)
        a (.-a datom)
        v (.-v datom)
        a-ident (dbu/attr-ident db a)
        v-ident (if (and (dbu/system-attrib-ref? db a)
                         (contains? (dbi/-system-entities db) v))
                  (dbi/ident-for db v :error-on-missing)
                  v)]
    (when (contains? (dbi/-system-entities db) e)
      (log/raise "System schema entity cannot be changed"
                 {:error :transact/schema :entity-id e}))
    (let [db (if (and (= a-ident :db/formerIdents) (nil? (ident-owner db v)))
               (assoc-in db [:ident-ref-map v] e)
               db)
          new-db (if (= a-ident :db/ident)
                   (bind-schema-ident db e v-ident)
                   ;; Many-valued schema attrs (entity-spec preds/attrs, :db.attr/preds)
                   ;; accumulate into a vector; single-valued overwrite. Applied in EVERY
                   ;; branch so the result is order-independent — a pred datom arriving
                   ;; before its entity's :db/ident (map ordering differs across
                   ;; platforms) must still land as a vector, not a bare value.
                   (let [accum (fn [old]
                                 (if (or (ds/entity-spec-attr? a-ident)
                                         (= a-ident :db.attr/preds)
                                         (= a-ident :db/formerIdents))
                                   (if old (conj old v-ident) [v-ident])
                                   v-ident))]
                     (if-let [schema-entry (schema e)]
                       (if (schema schema-entry)
                         (update-in db [:schema schema-entry a-ident] accum)
                         (update-in db [:schema e a-ident] accum))
                       (update-in db [:schema e a-ident] accum))))]
      ;; A schema mutation must not produce a shape that lets GC delete a
      ;; still-referenced object — a :db.type/store-ref inside a tuple, or under
      ;; :db/noHistory (schema/key-bearing-misuse). check-schema-update rejects the
      ;; all-in-one declaration, but this is the universal chokepoint every schema
      ;; datom flows through, so it also catches the shape being COMPLETED by a
      ;; separate op — an entity-map partial update or a raw
      ;; `[:db/add e :db/noHistory true]`, neither of which restates :db/valueType.
      ;; Checked on the RESULTING entry, so whichever datom lands last is the one
      ;; that trips it, regardless of order.
      (when (not= a-ident :db/ident)
        (let [entry (get-in new-db [:schema (get-in new-db [:schema e])])]
          (when (map? entry)
            (when-let [why (ds/key-bearing-misuse entry)]
              (log/raise why {:error :transact/schema :entity-id e :attribute a-ident})))))
      (effects/schema-change new-db))))

(defn update-rschema [db]
  (assoc db :rschema (dbu/rschema (:schema db))))

(defn- apply-schema-datom [db ^Datom datom mutate]
  (let [next-db (mutate db datom)
        before (:schema db)
        after (:schema next-db)
        eid (.-e datom)]
    (if (identical? before after)
      next-db
      ;; An unnamed entry lives under the eid. Assertion or retraction of
      ;; :db/ident can move the entry to or from its ident; a retraction
      ;; after a rename may also refer to the previous ident by value.
      (let [touched (into #{eid} (filter keyword?)
                          [(get before eid) (get after eid) (.-v datom)])]
        (assoc next-db :rschema
               (dbu/rschema-after (:rschema db) before after touched))))))

(defn- last-tx-instant
  "Read the :db/txInstant value of the most-recently-committed tx
   (`:max-tx`). Returns nil only on a truly empty DB that has not
   even seen the bootstrap tx — in practice always returns at least
   the epoch sentinel from `tx0`."
  [db #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [attr (dbu/attr-ref-or-ident db :db/txInstant)
         rows (pa/await (dbi/datoms db :eavt [(:max-tx db) attr] #?@(:cljs [opts])))]
     (when-let [^Datom d (first rows)] (.-v d)))))

(defn- allocate-instant [now-ms previous]
  (let [prev-ms (some-> previous date->epoch-ms)
        ms (if (or (nil? prev-ms) (< (long prev-ms) (long now-ms)))
             (long now-ms)
             (inc (long prev-ms)))]
    #?(:clj (Date. ms) :cljs (js/Date. ms))))

(defn ^:dynamic next-tx-instant
  "Strictly-monotonic `:db/txInstant` allocator. Returns
   `max(get-date, prev-tx-instant + 1ms)` so back-to-back writes
   that share a wall-clock millisecond still get distinct,
   strictly-ordered instants — matching Datomic's contract for
   auto-stamped `:db/txInstant` and removing the `d/as-of <Date>`
   tied-instant ambiguity at the source.

   Reads the wall-clock via `datahike.tools/get-date`, so the
   existing dynamic-binding clock-pinning patterns keep working.
   A pinned constant clock turns into a *logical clock* for free:
   the allocator advances by 1ms per tx, producing deterministic
   monotonic stamps across the whole binding without any separate
   logical-clock mode.

   User-provided `:db/txInstant` in `:tx-meta` still wins over the
   allocator's default; historical imports and SCD2 surgery tests
   that intentionally back-date are unaffected.

   Cost: one EAVT seek (~1µs on PSS in-memory at 10k txes; <0.3%
   of `d/transact`). The `^:dynamic` shape leaves room for a
   future caller-supplied allocator (e.g., HLC) without breaking
   the default path.

   See ADR for the design rationale."
  [db-before]
  (allocate-instant (date->epoch-ms (get-date)) (last-tx-instant db-before #?@(:cljs [nil]))))

#?(:cljs
   (defn- unsupported! [operation]
     (throw (ex-info "Operation needs a resident transaction evaluator"
                     {:error :transact/unsupported-async :operation operation}))))

#?(:cljs
   (def ^:private default-clock next-tx-instant))

#?(:cljs
   (defn- tx-instant [db opts]
     (if opts
       (async
        (if (identical? default-clock next-tx-instant)
          (allocate-instant (date->epoch-ms (get-date)) (pa/await (last-tx-instant db opts)))
          (pa/await (txf/invoke next-tx-instant [db] opts))))
       (next-tx-instant db))))

#?(:clj
   (defn- attrs-have-datoms?
     "True iff at least one of `attrs` has any datoms in `db`'s AEVT index.
      Used by `instantiate-secondary` to skip the async backfill path when
      the index is being registered on an empty (or empty-for-these-attrs)
      database — eliminating the writer race between
      `build-secondary-index!` and subsequent user writes that would
      otherwise clobber the live updates with an empty rebuild.

      Attrs not declared in the schema have no datoms by definition;
      `dbi/-datoms` validates the attr ident and throws otherwise. A
      secondary-index spec can legitimately reference an attr that
      hasn't been declared yet (an open database, or the index
      is registered before any data writes touch the attr), so we
      gate the lookup on schema membership."
     [db attrs]
     (let [ctx    (dbi/-search-context db)
           schema (dbi/-schema db)]
       (boolean
        (some (fn [a]
                (and (contains? schema a)
                     (seq (dbi/-datoms db :aevt [a] ctx))))
              attrs)))))

#?(:clj
   (defn- instantiate-secondary
     "Create the secondary-index instance for `idx-ident` from a fully
      populated schema entry. Used at end-of-tx so the factory sees the
      complete config (including `:db.secondary/config`, which may have
      been applied as a later datom within the same tx).

      Status auto-detection: if AEVT has no datoms for any of the
      indexed attrs, the index is ready immediately (no backfill
      needed) and status is `:ready`. Otherwise status is `:building`
      and the writer auto-dispatches `build-secondary-index!` to
      backfill from AEVT. Common case (register on a fresh-or-empty
      db) avoids the async-build race entirely."
     [db idx-ident idx-schema]
     (let [idx-type (:db.secondary/type idx-schema)
           idx-attrs (set (:db.secondary/attrs idx-schema))
           needs-backfill? (attrs-have-datoms? db idx-attrs)
           secondary-only-attrs (set (filter #(dbu/secondary-only? db %) idx-attrs))
           _ (when (and needs-backfill? (seq secondary-only-attrs))
               (throw (ex-info
                       (str "Secondary index " (pr-str idx-ident)
                            " cannot be backfilled from the primary index because "
                            "it covers :db.secondary/only attributes whose primary "
                            "values are content hashes. Migrate from an existing "
                            "authoritative secondary generation explicitly.")
                       {:type :secondary/secondary-only-backfill-requires-source-generation
                        :index-ident idx-ident
                        :attributes secondary-only-attrs})))
           primary-store (:store db)
           primary-store-config (get-in db [:config :store])
           primary-store-id (when (or primary-store (:id primary-store-config))
                              (store/canonical-store-id primary-store
                                                        primary-store-config))
           idx-config (cond-> (merge (:db.secondary/config idx-schema)
                                     {:attrs idx-attrs
                                      ::sec/index-ident idx-ident
                                      ::sec/store primary-store})
                        primary-store-id
                        (assoc ::sec/store-id primary-store-id)
                        (seq (:ident-ref-map db))
                        (assoc :ident-ref-map (:ident-ref-map db))
                        needs-backfill?
                        (assoc ::sec/build-attempt (random-uuid)))
           idx (sec/create-index idx-type idx-config nil)
           _ (when (and needs-backfill?
                        (not (sec/current-value-backfill? idx)))
               (throw
                (ex-info
                 (str "Secondary index " (pr-str idx-ident)
                      " requires transaction-history reconstruction; generic "
                      "current AEVT backfill would be incomplete.")
                 {:type :secondary/transaction-history-backfill-required
                  :index-ident idx-ident
                  :index-type idx-type
                  :backfill-policy (sec/-backfill-policy idx)})))
           base (-> db
                    (assoc-in [:secondary-indices idx-ident] idx)
                    (assoc-in [:schema idx-ident :db.secondary/status]
                              (if needs-backfill? :building :ready)))]
       (if needs-backfill?
         (assoc-in base [:schema idx-ident :db.secondary/building-since-tx]
                   (:max-tx db))
         base)))
   :cljs
   (defn- instantiate-secondary [db _idx-ident _idx-schema] db))

(defn- drop-secondary-build-failure [db idx-ident]
  (let [remaining (dissoc (:secondary-index-build-failures db) idx-ident)]
    (if (empty? remaining)
      (dissoc db :secondary-index-build-failures)
      (assoc db :secondary-index-build-failures remaining))))

#?(:clj
   (defn finalize-secondary-indices
     "Reconcile the runtime secondary-index map with the post-tx schema, then
      create instances for declarations that do not have one yet.

      A removed declaration is dissociated from the new db value without
      closing the old instance: historical db values may still reference that
      immutable generation.  Storage reclamation therefore remains the job of
      commit-root-aware secondary GC.

      Called at the end of `transact-tx-data` so the factory sees a
      complete schema entry — fixes the race where instantiating per-
      datom would call the factory before `:db.secondary/config` had
      been applied. The writer's auto-backfill (status :building →
      `build-secondary-index!`) populates the new index from AEVT, so
      data datoms applied in the same tx are picked up asynchronously."
     [db]
     (let [declared (into #{}
                          (keep (fn [[k entry]]
                                  (when (and (keyword? k)
                                             (map? entry)
                                             (:db.secondary/type entry)
                                             (:db.secondary/attrs entry))
                                    k)))
                          (:schema db))
           db (update db :secondary-indices
                      (fn [indices]
                        ;; Keep the canonical no-secondary representation nil.
                        ;; Unconditionally reducing into {} made every ordinary
                        ;; transaction differ from an otherwise identical bulk
                        ;; import even when neither database declared an index.
                        (when (or (seq indices) (seq declared))
                          (into {}
                                (filter (comp declared key))
                                indices))))]
       (reduce
        (fn [d k]
          (if (get-in d [:secondary-indices k])
            d
            (-> (instantiate-secondary d k (get-in d [:schema k]))
                (drop-secondary-build-failure k))))
        db declared)))
   :cljs
   (defn finalize-secondary-indices [db] db))

(defn- prune-retracted-schema-entry
  "Drop entity `e`'s schema entry once every attribute of it has been
   retracted. Retracting `:db/ident` parks the attribute's remaining schema
   under its entity id so the remaining retractions can find it; without
   this, the emptied `e -> {}` stayed in the schema map forever, so a
   workload that creates and drops attributes (DROP/CREATE TABLE in
   pg-datahike) grew the schema map without bound and every schema scan
   slowed down with it. A live attribute's entry is its ident keyword, never
   a map, so only fully retracted entries match."
  [db e]
  (if (= {} (get-in db [:schema e]))
    (update db :schema dissoc e)
    db))

(defn- drop-schema-value
  "Schema entry `k` without `v-ident` for `a-ident`. A many-valued schema
   attribute loses just that value and keeps the rest; any other loses the key."
  [db k a-ident v-ident]
  (if (contains? #{:db.attr/preds :db.entity/attrs :db.entity/preds :db/formerIdents} a-ident)
    (let [left (vec (remove #{v-ident} (get-in db [:schema k a-ident])))]
      (if (seq left)
        (assoc-in db [:schema k a-ident] left)
        (update-in db [:schema k] dissoc a-ident)))
    (update-in db [:schema k] dissoc a-ident)))

(defn remove-schema [db ^Datom datom]
  (let [schema (dbi/-schema db)
        e (.-e datom)
        a (.-a datom)
        v (.-v datom)
        a-ident (dbu/attr-ident db a)
        v-ident (if (and (dbu/system-attrib-ref? db a)
                         (contains? (dbi/-system-entities db) v))
                  (dbi/ident-for db v :error-on-missing)
                  v)]
    (when (contains? (dbi/-system-entities db) e)
      (log/raise "System schema entity cannot be changed"
                 {:error :retract/schema :entity-id e}))
    (let [db (effects/schema-change db)]
      (if (= a-ident :db/ident)
        (if-not (schema v-ident)
          (let [err-msg (str "Schema with attribute " v-ident " does not exist")
                err-map {:error :retract/schema :attribute v-ident}]
            (throw (ex-info err-msg err-map)))
          (-> (assoc-in db [:schema e] (dissoc (schema v-ident) a-ident))
              (update-in [:schema] #(dissoc % v-ident))
              (drop-name e v-ident)
              (update-in [:ref-ident-map] #(dissoc % e))
              (prune-retracted-schema-entry e)))
        (if-let [schema-entry (schema e)]
          (cond-> (if (schema schema-entry)
                    (drop-schema-value db schema-entry a-ident v-ident)
                    ;; the entry is held under the entity id (its ident was retracted)
                    (-> (drop-schema-value db e a-ident v-ident)
                        (prune-retracted-schema-entry e)))
            (and (= a-ident :db/formerIdents) (not= v (get (:ref-ident-map db) e)))
            (drop-name e v))
          (let [err-msg (str "Schema with entity id " e " does not exist")
                err-map {:error :retract/schema :entity-id e :attribute a :value e}]
            (throw (ex-info err-msg err-map))))))))

;; In context of `with-datom` we can use faster comparators which
;; do not check for nil (~10-15% performance gain in `transact`)

(def meta-attrs-for-secondary
  "Tx-meta attrs surfaced to secondary indices on each `-transact` call.
   See `datahike.index.secondary/ISecondaryIndex` — adapters that want
   vt-pushdown read these from `tx-report :tx-meta`."
  #{:db/txInstant :db.valid/from :db.valid/to})

(defn meta-for-tx-id
  "Return the meta-attrs map for the given tx-id by EAVT-seeking the tx
   entity. Public so writing/build-secondary-index! can reconstruct
   tx-meta during backfill (where the writing tx is not the in-progress
   tx). Returns nil when no meta-attrs are set on that tx."
  [db ^long tx-id]
  (let [m (reduce
           (fn [m ^Datom d]
             (let [a-ident (dbi/-ident-for db (.-a d))]
               (if (contains? meta-attrs-for-secondary a-ident)
                 (assoc m a-ident (.-v d))
                 m)))
           {}
           (dbi/-datoms db :eavt [tx-id] (dbi/-search-context db)))]
    (not-empty m)))

(defn- update-secondary-indices
  "Update all secondary indices that cover the given attribute.
   When the index supports ITransientSecondaryIndex (batch mode), uses
   -transact! (mutates in place, no assoc). Otherwise falls back to
   -transact (persistent, returns new instance).
   Returns updated db with modified secondary-indices map.

   Per bitemporal-v1, `tx-report` also carries `:tx-meta` — the
   tx-entity's `:db/txInstant` / `:db.valid/from` / `:db.valid/to`
   attrs — so adapters that implement `IValidTimeAware` can persist
   the tx's valid-time window alongside their content keys.

   `idx-pred`, when given, restricts delivery to the covering indices it
   accepts — see `notify-vt-aware-indices`. With `purge`, a map of what
   `sec/ISecondaryPurge` wants to know besides, the value is erased where the
   index can tell that from a retraction."
  ([db a-ident ^Datom datom added?]
   (update-secondary-indices db a-ident datom added? nil any?))
  ([db a-ident ^Datom datom added? tx-meta]
   (update-secondary-indices db a-ident datom added? tx-meta any?))
  ([db a-ident ^Datom datom added? tx-meta idx-pred]
   (update-secondary-indices db a-ident datom added? tx-meta idx-pred nil))
  ([db a-ident ^Datom datom added? tx-meta idx-pred purge]
   (let [sec-idx-map (get-in db [:rschema :db.secondary/index a-ident])]
     (if (seq sec-idx-map)
       (let [secondary-only? (dbu/secondary-only? db a-ident)
             value-hash (if (and secondary-only? (not added?))
                          (.-v datom)
                          (sec/secondary-only-hash (.-v datom)))
             tx-report {:datom (sec/named-datom datom a-ident)
                        :added? added?
                        :value-hash value-hash
                        :secondary-only? secondary-only?
                        ;; The transactor allocated this exact monotonic value
                        ;; before processing any datoms. Reading the in-progress
                        ;; tx entity cannot work (its datoms are not searchable
                        ;; yet), and a second wall-clock read can collide or
                        ;; disagree with the primary commit timestamp.
                        :tx-meta tx-meta}
             tx-report (if purge (merge tx-report purge {:purge? true}) tx-report)]
         (reduce (fn [db' idx-ident]
                   (let [status (get-in db' [:schema idx-ident :db.secondary/status])
                         building (when (= :building status)
                                    (get-in db' [:secondary-indices idx-ident]))]
                     (cond
                       ;; Disabled indices are no longer maintained.
                       (= :disabled status) db'

                       ;; The background worker exclusively owns the building
                       ;; instance. Collect this transaction's notifications;
                       ;; the writer spools them only after predicates accept
                       ;; the report. Pure db-with keeps this collection local.
                       (= :building status)
                       (if (and building (not (idx-pred building)))
                         db'
                         (update-in db' [:secondary-index-build-deltas idx-ident]
                                    (fnil conj []) tx-report))

                       :else
                       (if-let [idx (get-in db' [:secondary-indices idx-ident])]
                         (cond
                           (not (idx-pred idx)) db'
                           (and (sec/durable-secondary? idx)
                                (= :pure sec/*durable-secondary-write-context*))
                           (throw
                            (ex-info
                             "Pure d/db-with cannot mutate a durable external secondary index until that adapter provides an immutable in-memory delta overlay. Use a connection transaction."
                             {:type :secondary/durable-db-with-unsupported
                              :index-ident idx-ident
                              :attribute a-ident}))
                           (or (satisfies? sec/ITransientSecondaryIndex idx)
                               (and purge (satisfies? sec/ISecondaryPurge idx)))
                           (do (sec/transact-or-purge! idx tx-report) db')
                           :else (assoc-in db' [:secondary-indices idx-ident]
                                           (sec/-transact idx tx-report)))
                         db'))))
                 db sec-idx-map))
       db))))

(def secondary-only-hash
  "See `datahike.index.secondary/secondary-only-hash`. Kept here as an alias
   because this is where callers look for it and the transactor is its busiest
   user; the definition moved because EXPORT needs the same hash to check what a
   secondary index hands back, and a second spelling of it would be a second
   opinion about what the primary holds."
  sec/secondary-only-hash)

(defn- assert-secondary-only-storable!
  "Refuse a `:db.secondary/only` datom the covering index cannot store as its
   own value.

   The primary indexes keep only `secondary-only-hash`, so the secondary index
   IS the storage. Most of them answer per ENTITY — stratum is columnar with one
   cell per `[eid column]`, proximum is keyed by external id — and for those a
   second value under the same `[eid attr]` overwrites the first at WRITE time.
   Nothing said so: the transaction succeeded, the entity kept one of its
   values, and the loss surfaced later as a backup that could not name which
   value a datom meant.

   So cardinality-many is allowed only when every covering index declares
   `ISecondaryHashAddressable`, which is the claim that it stores values one per
   datom and can find one by its content hash. Refused at the first such write,
   next to the uncovered check, because that is the moment a value would be
   lost and the last moment the caller can still do something about it —
   declaring the schema alone loses nothing.

   Costs a rschema lookup on a path that already does several, and only for
   `:db.secondary/only` attributes."
  [db a-ident datom sec-idx-idents]
  (when (dbu/multival? db a-ident)
    (let [idxs (keep #(get (:secondary-indices db) %) sec-idx-idents)]
      (when-not (and (= (count idxs) (count sec-idx-idents))
                     (every? sec/hash-addressable? idxs))
        (log/raise "Attribute " a-ident " is :db.secondary/only AND :db.cardinality/many, but every "
                   "covering index must store values per datom and resolve them by content hash — "
                   "otherwise one covering index would silently lose the second value."
                   {:error :transact/secondary-only-multival-unstorable
                    :attribute a-ident
                    :datom datom
                    :index-idents (vec sec-idx-idents)
                    :incapable-index-idents
                    (into []
                          (remove (fn [ident]
                                    (some-> (get (:secondary-indices db) ident)
                                            sec/hash-addressable?)))
                          sec-idx-idents)})))))

(defn- assert-secondary-only-transactional!
  "Require every covering index to be a ready durable generation.

   The primary keeps only a hash, so a transient, missing, disabled, or building
   adapter cannot be repaired after a crash. Requiring every covering index also
   prevents a declared index from silently becoming empty on reconnect."
  [db a-ident datom sec-idx-idents]
  (let [invalid
        (keep (fn [idx-ident]
                (let [idx (get-in db [:secondary-indices idx-ident])
                      status (get-in db [:schema idx-ident :db.secondary/status])]
                  (when-not (and (= :ready status)
                                 idx
                                 (sec/transactionally-durable-secondary? idx))
                    {:index-ident idx-ident
                     :status status
                     :present? (some? idx)
                     :durable? (boolean
                                (and idx
                                     (sec/transactionally-durable-secondary?
                                      idx)))})))
              sec-idx-idents)]
    (when (seq invalid)
      (log/raise
       (str "Attribute " a-ident " is :db.secondary/only, but every covering "
            "secondary must be ready and transactionally durable before its "
            "value can be removed from the primary index.")
       {:error :transact/secondary-only-requires-durable-index
        :attribute a-ident
        :datom datom
        :invalid-indices (vec invalid)}))))

(defn- project-primary
  "For an *added* `:db.secondary/only` datom, a copy with its value replaced by
   the content hash (what the primary EAVT/AEVT/AVET store). Preserves e/a/tx.
   The full-value `datom` still flows to the secondary index. Retraction datoms
   already carry the stored hash (the retract handler searches by hash), so they
   pass through unchanged — no double-hashing."
  [secondary-only? ^Datom datom]
  (if (and secondary-only? (datom-added datom))
    (dd/datom (.-e datom) (.-a datom) (secondary-only-hash (.-v datom)) (.-tx datom) (datom-added datom))
    datom))

(defn- exact-slice
  "Only the entries at one EAV or EAVT key. A temporal key can hold
   both polarities. Keep the direct cursor lazy."
  [tree lo hi #?@(:cljs [opts])]
  #?(:clj (di/-slice tree lo hi :eavt)
     :cljs (if opts
             (async (when-let [rows (pa/await (di/-slice tree lo hi :eavt opts))]
                      (pa/await (ps/into [] rows))))
             (di/-slice tree lo hi :eavt))))

(defn- end-of-repeated
  "The retraction history needs when the transaction `tx` ends `ended`, which it
   asserted itself. None as a rule: such an assertion was never in the database.
   But it can have repeated a value that was, in another valid-time window. That
   moved the earlier assertion to history without a retraction, and it ends now."
  [db ^Datom ended tx #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [e (.-e ended) a (.-a ended) v (.-v ended)
         ^Datom latest (last (pa/await (exact-slice (:temporal-eavt db) (dd/datom e a v tx0) (dd/datom e a v txmax)
                                                    #?@(:cljs [opts]))))]
     (when (and latest (datom-added latest))
       (dd/datom e a v tx false)))))

(defn- write-history-end
  "Put the retraction `end` into the history indexes."
  [db a-ident ^Datom end indexing? op-count #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (cond-> db
     true (write-index :temporal-eavt di/-temporal-insert opts end :eavt op-count)
     (effects/enabled? db) (effects/emit a-ident :temporal :temporal-insert end nil)
     true (write-index :temporal-aevt di/-temporal-insert opts end :aevt op-count)
     indexing? (write-index :temporal-avet di/-temporal-insert opts end :avet op-count))))

(defn- with-datom
  "`removing`, for a retraction, is the current datom it removes when the
   caller has already looked it up (see `transact-report`).

   `as-given?` is the migration replay. A retraction it carries was in the
   source's history, so it is stored in history here whatever `:db/noHistory`
   says at this point of the replay: the dump decides what the history holds,
   and it does not say whether the flag changed before or after the retraction
   inside one transaction."
  ([db datom tx-meta] (with-datom db datom tx-meta ::not-looked-up false))
  ([db datom tx-meta removing-known] (with-datom db datom tx-meta removing-known false))
  #?(:cljs ([db datom tx-meta removing-known as-given?] (with-datom db datom tx-meta removing-known as-given? nil)))
  ([db ^Datom datom tx-meta removing-known as-given? #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    (pa/await (validate-datom db datom #?@(:cljs [opts])))
    (let [{a-ident :ident} (dbu/attr-info db (.-a datom) :error-on-missing)
          indexing? (dbu/indexing? db a-ident)
          schema? (or (ds/schema-attr? a-ident) (ds/entity-spec-attr? a-ident)
                      (ds/secondary-index-attr? a-ident))
          keep-history? (and (dbi/-keep-history? db)
                             (or as-given? (not (dbu/no-history? db a-ident))))
          op-count (:op-count db)
          has-secondary? (seq (get-in db [:rschema :db.secondary/index a-ident]))
          secondary-only? (dbu/secondary-only? db a-ident)
        ;; primary indexes hold the content hash for :db.secondary/only attrs;
        ;; the full value goes only to the secondary index (`datom` below).
          prim ^Datom (project-primary secondary-only? datom)]
      (when (and secondary-only? (datom-added datom) (not has-secondary?))
        (log/raise "Attribute " a-ident " is :db.secondary/only but no secondary index covers it — its value would be lost"
                   {:error :transact/secondary-only-uncovered :attribute a-ident :datom datom}))
      (when (and secondary-only? (datom-added datom) has-secondary?)
        (let [sec-idx-idents (get-in db [:rschema :db.secondary/index a-ident])]
          (assert-secondary-only-transactional! db a-ident datom sec-idx-idents)
          (assert-secondary-only-storable! db a-ident datom sec-idx-idents)))
      (if (datom-added datom)
        (cond-> db
          true (tracking/changed a-ident schema?)
          true (write-index :eavt di/-insert opts prim :eavt op-count)
          (effects/enabled? db) (effects/emit a-ident :current :insert prim nil)
          true (write-index :aevt di/-insert opts prim :aevt op-count)
          indexing? (write-index :avet di/-insert opts prim :avet op-count)
          has-secondary? (update-secondary-indices a-ident datom true tx-meta)
          true (ids/advance (.-e datom))
          true (update :hash + (hash prim))
          schema? (apply-schema-datom datom update-schema)
          true (update :op-count inc))

        (if-some [removing ^Datom (if (= ::not-looked-up removing-known)
                                    (first (dbi/search db [(.-e prim) (.-a prim) (.-v prim)]))
                                    removing-known)]
          (let [own? (= (datom-tx removing) (datom-tx prim))
                end (when (and keep-history? own?)
                      (pa/await (end-of-repeated db removing (datom-tx prim) #?@(:cljs [opts]))))
                ;; an assertion that its own transaction ends was never in the
                ;; database
                keep-history? (and keep-history? (not own?))]
            (cond-> db
              true (tracking/changed a-ident schema?)
              true (write-index :eavt di/-remove opts removing :eavt op-count)
              (effects/enabled? db) (effects/emit a-ident :current :remove removing nil)
              true (write-index :aevt di/-remove opts removing :aevt op-count)
              indexing? (write-index :avet di/-remove opts removing :avet op-count)
              has-secondary? (update-secondary-indices a-ident datom false tx-meta)
              true (update :hash - (hash removing))
              schema? (apply-schema-datom datom remove-schema)
              end (as-> r (pa/await (write-history-end r a-ident end indexing? op-count #?@(:cljs [opts]))))
              keep-history? (write-index :temporal-eavt di/-temporal-insert opts removing :eavt op-count)
              keep-history? (write-index :temporal-eavt di/-temporal-insert opts prim :eavt (inc op-count))
              (and keep-history? (effects/enabled? db)) (effects/emit a-ident :temporal :temporal-insert removing nil)
              (and keep-history? (effects/enabled? db)) (effects/emit a-ident :temporal :temporal-insert prim nil)
              keep-history? (write-index :temporal-aevt di/-temporal-insert opts removing :aevt op-count)
              keep-history? (write-index :temporal-aevt di/-temporal-insert opts prim :aevt (inc op-count))
              keep-history? (update :hash + (hash prim))
              (and keep-history? indexing?) (write-index :temporal-avet di/-temporal-insert opts removing :avet op-count)
              (and keep-history? indexing?) (write-index :temporal-avet di/-temporal-insert opts prim :avet (inc op-count))
              true (update :op-count + (if (or keep-history? indexing?) 2 1))))
          db))))))

(defn- reduce-map-entries
  "Keep key order and complete each lookup before advancing the queue."
  [step init entries #?@(:cljs [opts])]
  #?(:clj (reduce-kv step init entries)
     :cljs (if opts
             (async
              (loop [acc init remaining (seq entries)]
                (if-let [[k v] (first remaining)]
                  (recur (pa/await (step acc k v)) (next remaining))
                  acc)))
             (reduce-kv step init entries))))

(defn- first-attribute-value [db e attr #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (:v (first (pa/await (dbi/datoms db :eavt [e attr] #?@(:cljs [opts])))))))

(defn- queue-tuples [queue tuples db e v #?@(:cljs [opts])]
  (reduce-map-entries
   (fn [queue tuple idx]
     (async+sync
      #?(:clj true :cljs (nil? opts))
      (let [current (or (get queue tuple)
                        (pa/await (first-attribute-value db e tuple #?@(:cljs [opts])))
                        (vec (repeat (count (get-in (dbi/-schema db) [tuple :db/tupleAttrs])) nil)))]
        (assoc queue tuple (assoc current idx v)))))
   queue tuples #?@(:cljs [opts])))

(defn validate-datom-upsert #?(:cljs ([db datom] (validate-datom-upsert db datom nil)))
  ([db ^Datom datom #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    (when (dbu/is-attr? db (.-a datom) :db/unique)
      (when-let [old (first (pa/await (dbi/datoms db :avet [(.-a datom) (.-v datom)] #?@(:cljs [opts]))))]
        (when-not (= (.-e datom) (.-e ^Datom old))
          (log/raise "Cannot add " (named db datom) " because of unique constraint: " (named db old)
                     {:error     :transact/unique
                      :attribute (dbu/attr-ident db (.-a datom))
                      :datom     datom})))))))

(defn- first-row [rows #?@(:cljs [opts])]
  #?(:clj (first rows)
     :cljs (if opts
             (async (pa/await (ps/first (pa/await rows))))
             (first rows))))

(defn- first-eav
  "Pass nil for v only when cardinality one makes the EA prefix unique."
  [db e a v #?@(:cljs [opts])]
  (let [rows (di/-slice (:eavt db) (dd/datom e a v tx0) (dd/datom e a v txmax)
                        :eavt #?@(:cljs [(or opts {:sync? true})]))]
    (first-row rows #?@(:cljs [opts]))))

(defn- current-datom-for-ea [db e a]
  (first-eav db e a nil #?@(:cljs [nil])))

(defn- with-datom-upsert
  "`old-datom` is the current `[e a]` datom. `transact-add` has already looked it
   up to decide whether this assertion is redundant or a supersession, so it is
   passed in rather than found again — the same lookup used to happen up to three
   times per cardinality-one write."
  ([db ^Datom datom]
   (with-datom-upsert db datom
     (current-datom-for-ea db (.-e datom) (.-a datom))
     nil))
  #?(:cljs ([db datom old-datom tx-meta] (with-datom-upsert db datom old-datom tx-meta nil)))
  ([db ^Datom datom old-datom tx-meta #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    (pa/await (validate-datom-upsert db datom #?@(:cljs [opts])))
    (let [indexing?     (dbu/indexing? db (.-a datom))
          {a-ident :ident} (dbu/attr-info db (.-a datom) :error-on-missing)
          schema?       (or (ds/schema-attr? a-ident)
                            (ds/secondary-index-attr? a-ident))
          keep-history? (and (dbi/-keep-history? db) (not (dbu/no-history? db a-ident))
                             (not= :db/txInstant a-ident))
          op-count      (:op-count db)
          has-secondary? (seq (get-in db [:rschema :db.secondary/index a-ident]))
          secondary-only? (dbu/secondary-only? db a-ident)
        ;; primary indexes hold the content hash for :db.secondary/only attrs;
        ;; the full value goes only to the secondary index (`datom` below).
          prim ^Datom (project-primary secondary-only? datom)
          end (when (and keep-history? old-datom
                         (= (datom-tx old-datom) (datom-tx prim))
                         (not (zero? (value/compare-values (.-v ^Datom old-datom) (.-v prim)))))
                (pa/await (end-of-repeated db old-datom (datom-tx prim) #?@(:cljs [opts]))))]
      (when (and secondary-only? (not has-secondary?))
        (log/raise "Attribute " a-ident " is :db.secondary/only but no secondary index covers it — its value would be lost"
                   {:error :transact/secondary-only-uncovered :attribute a-ident :datom datom}))
      (when (and secondary-only? has-secondary?)
        (let [sec-idx-idents (get-in db [:rschema :db.secondary/index a-ident])]
          (assert-secondary-only-transactional! db a-ident datom sec-idx-idents)
          (assert-secondary-only-storable! db a-ident datom sec-idx-idents)))
      (cond-> db
        true (tracking/changed a-ident (or schema? (ds/entity-spec-attr? a-ident)))

        end           (as-> r (pa/await (write-history-end r a-ident end indexing? op-count #?@(:cljs [opts]))))
        keep-history? (write-index :temporal-eavt di/-temporal-upsert opts prim :eavt op-count old-datom)
        (and keep-history? (effects/enabled? db)) (effects/emit a-ident :temporal :temporal-upsert prim old-datom)
        true          (write-index :eavt di/-upsert opts prim :eavt op-count old-datom)
        (effects/enabled? db) (effects/emit a-ident :current :upsert prim old-datom)

        keep-history? (write-index :temporal-aevt di/-temporal-upsert opts prim :aevt op-count old-datom)
        true          (write-index :aevt di/-upsert opts prim :aevt op-count old-datom)

        (and keep-history? indexing?) (write-index :temporal-avet di/-temporal-upsert opts prim :avet op-count old-datom)
        indexing?                     (write-index :avet di/-upsert opts prim :avet op-count old-datom)

      ;; Secondary indices: retract old, assert new (full value)
        (and has-secondary? old-datom) (update-secondary-indices a-ident old-datom false tx-meta)
        has-secondary? (update-secondary-indices a-ident datom true tx-meta)

        true    (update :op-count inc)
        true    (ids/advance (.-e datom))
      ;; `:hash` counts every assertion the current and history indexes hold,
      ;; once. The old datom's term goes when nothing holds it any more, which
      ;; is without history, or when it is this transaction's own.
        (and old-datom
             (or (not keep-history?) (= (datom-tx old-datom) (datom-tx prim))))
        (update :hash - (hash old-datom))
        true    (update :hash + (hash prim))
        schema? (apply-schema-datom datom update-schema))))))

(defn- computed-tx
  "The target transaction for source transaction `t` in an import that computes
   it: the source's own, moved by `:tx-delta`. That is the target's `:max-t` when
   the import began, so it is above every transaction that was there."
  [migration-state t]
  (+ (long (ids/source-tx t)) (long (:tx-delta migration-state))))

(defn- moved-eid
  "The target eid for `e`, an id of this layout, under `:offset` or `:preserve`.

   A preserved id that is one of this database's system entities would attach
   the source's data to it, or point a ref at it."
  [migration-state delta e]
  (let [e' (ids/move delta e)]
    (when (contains? (:reserved-eids migration-state) e')
      (throw (ex-info (str ":eids :preserve cannot keep the source's entity " e
                           ", a system entity of this database. If the source means"
                           " a system entity too, declare its numbering as"
                           " :source-meta {:system-idents {id ident}}; otherwise use"
                           " :eids :allocate.")
                      {:error :import/system-entity-collision :entity-id e})))
    e'))

(defn- migrated-eid
  "The target eid for source eid `e`, or nil.

   `:eids` is normally a MAP built up as the import goes. It may instead be a
   FUNCTION, which is what lets an import state its id policy up front — offset
   by a constant, or preserve source ids — without materialising an entry per
   entity. That map is O(entities) and is what `estimate-import-memory` warns
   about; a function is O(1). `:offset` and `:preserve` are an `:eid-delta`
   instead: the state travels to the writer, which may be another process.

   `:tids` is consulted first and is always a map. Transaction entities are
   allocated by the tx branch and aliased into `:eids`, so a lookup has to see
   that allocation rather than route a tx entity through the caller's entity
   policy.

   `t` is the source transaction of the record that names `e`. A ref to a
   transaction that has not come yet is not put to a computed mapping or a
   policy, which are about entities: it is nil the first time, and then the
   entity id allocated for it.

   Safe with a function because the allocator does not depend on this:
   `with-datom` and `with-datom-upsert` advance it from the datom's own `e`,
   whatever chose that `e`."
  [migration-state t e]
  (or (get (:tids migration-state) e)
      ;; an attribute used before the source declares it (`with-declarations`)
      (get (:declared migration-state) e)
      ;; An import that computes transaction ids (`:tx-delta` present: all but
      ;; `:allocate`) knows the target id of any source transaction —
      ;; whether its `:tids` entry was made in this process or died with an
      ;; earlier one. That is what lets a resumed import translate a ref to a
      ;; transaction committed before the interruption, identically to an
      ;; uninterrupted run. See `datahike.migrate/run-import`, "Resuming".
      (when (and (:tx-delta migration-state) (ids/source-tx? t e))
        (computed-tx migration-state e))
      ;; `mids/lookup-id` rather than a local branch: the bulk-index path reads the
      ;; SAME `:eids` through `ids/apply-mapping`, and when the two spelled the rule
      ;; out separately they disagreed — a function was called here and `get`-ed
      ;; there, so it silently mapped nothing on that path. One owner now.
      (when (or (map? (:eids migration-state)) (not (ids/source-tx? t e)))
        (mids/lookup-id (:eids migration-state) e nil))
      (when-let [delta (:eid-delta migration-state)]
        (when-not (ids/source-tx? t e)
          (moved-eid migration-state delta (ids/source-eid t e))))
      ;; then what WE allocated for an id the caller's mapping does not name. See
      ;; `remember-eid`: a caller mapping may be partial, and the allocations made
      ;; for the ids it skips have to be remembered somewhere it can be written to.
      (get (:allocated migration-state) e)))

(defn- eid-table?
  "Is `:eids` the import's own id table — absent (`:allocate`) or a map — rather
   than a computed mapping? Only a table can hold memoised entries; a computed
   mapping's allocations go to `:allocated` (see `remember-eid`)."
  [migration-state]
  (let [m (:eids migration-state)]
    (or (nil? m) (map? m))))

(defn- remember-eid
  "Record source eid `e` -> `new-e`, in whichever table can hold it.

   Keyed on whether `:eids` can HOLD the entry, not on `fn?`. A reified `ILookup`
   is neither a function nor associative, so the `fn?` test let it through to
   `assoc-in`, which threw from `clojure.lang.RT/assoc`.

   `nil` MEMOISES, and that is not a detail: `:allocate` — the default policy —
   supplies no `:eids` at all and relies on this to build the map up as it goes.
   Testing `map?` alone silently skipped every memoisation there, so each id was
   allocated afresh on every reference and the streaming path drifted away from
   the bulk one (measured: 9 ids allocated against 4, with the two hashes
   disagreeing). Only comparing the two paths on the same records caught it.

   A COMPUTED mapping memoises into `:allocated`. It used to memoise nowhere, on
   the reasoning that a total function has nothing to memoise — true, and the
   trap is that nothing enforces totality. A PARTIAL function was already
   accepted, and for every id it did not name, each datom of that entity got a
   SEPARATE fresh eid: measured on unpatched main, a two-attribute schema came
   out at eids `(1 4)` with one attribute's three datoms scattered, so `:pal`
   never became a ref and its ref value was left pointing at the untranslated
   source id — a dangling reference, silently. Writing allocations to a table the
   mapping does not own makes a partial computed mapping behave exactly like a
   partial map, which is the only defensible answer: both are the caller naming
   some ids and not others."
  [migration-state e new-e]
  (if (eid-table? migration-state)
    (assoc-in migration-state [:eids e] new-e)
    (assoc-in migration-state [:allocated e] new-e)))

(defn- foreign-tx
  "Mark the transaction as carrying a write dated to another transaction than
   its own. Such input replays recorded data, and is stored as given: see
   `net-transaction`. Called where a write happens, so an operation that
   changes nothing does not count."
  [report ^Datom datom]
  (if (not= (datom-tx datom) (current-tx report))
    (assoc report ::as-written true)
    report))

(defn- current-datom
  "The datom the current index holds for exactly this `[e a v]`, or nil."
  [db e a v #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [probe (dd/datom e a v tx0)]
     (some (fn [^Datom d] (when (zero? (dd/cmp-datoms-eavt-prefix probe d)) d))
           (pa/await (exact-slice (:eavt db) probe (dd/datom e a v txmax) #?@(:cljs [opts])))))))

(defn- cmp-keys
  "Order of the bookkeeping's keys: datoms on `[e a v]`. Two values the index
   comparator cannot order — two unequal maps of equal hash, which never meet
   in an index — are ordered by their printed form, so tracking a transaction
   cannot throw where writing it does not."
  [^Datom x ^Datom y]
  (try
    (dd/cmp-datoms-eavt-prefix x y)
    (catch #?(:clj Exception :cljs :default) _
      (compare (pr-str (.-v x)) (pr-str (.-v y))))))

(defn- history-kept?
  "Does a write to this attribute reach the history indexes?"
  [db a-ident]
  (and (dbi/-keep-history? db) (not (dbu/no-history? db a-ident))))

(defn- track-removal
  "Note that this transaction removed the current datom `k`. `hash-delta` is
   what the write added to `:hash` for it.

   `::touched` maps a key — a datom as the primary indexes hold it, compared on
   `[e a v]` — to `{:before :hd :net?}`: the datom that was current before the
   transaction (nil when the transaction created it), the sum of its `:hash`
   contributions so far, and whether it has been written more than once. Only
   removed keys are entered, so a transaction that only asserts tracks nothing.
   `::rewritten` is set once any key has been written twice; without it the
   transaction has nothing to net.

   A removal of a datom that carries this transaction's id is the second write
   to a key this transaction asserted: a new one, or a value of a valid-time
   attribute written again. The assertion added its own term to `:hash`, and
   without history (`hist?`) took away that of the datom it replaced. A datom
   that `db-before` holds with this very id came from another transaction, which
   dated it ahead."
  [report ^Datom k hash-delta hist? #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [touched (or (::touched report) (sorted-map-by cmp-keys))
         entry (get touched k)
         db-before (:db-before report)]
     (cond
       entry
       (assoc report ::rewritten true
              ::touched (assoc touched k (-> entry (update :hd + hash-delta) (assoc :net? true))))

       :else
       (let [own? (= (datom-tx k) (current-tx report))
             before (if own?
                      (pa/await (current-datom db-before (.-e k) (.-a k) (.-v k) #?@(:cljs [opts])))
                      k)]
         (if (or (nil? before) (not= (datom-tx before) (datom-tx k)))
           (assoc report ::rewritten true
                  ::touched (assoc touched k {:before before
                                              :hd (- (+ (hash k) hash-delta)
                                                     (if (and before (not hist?)) (hash before) 0))
                                              :net? true}))
           (assoc report ::touched (assoc touched k {:before k :hd hash-delta :net? false}))))))))

(defn- track-assertion
  "Note that this transaction asserted `k`. Only a key it removed before is of
   interest: that is its second write."
  [report ^Datom k]
  (if-let [touched (::touched report)]
    (if-let [entry (get touched k)]
      (assoc report ::rewritten true
             ::touched (assoc touched k (-> entry (update :hd + (hash k)) (assoc :net? true))))
      report)
    report))

(declare sync-new-attribute-index)

(defn- transact-report
  ([report datom] (transact-report report datom false))
  ([report datom upsert?] (transact-report report datom upsert? ::not-looked-up))
  ;; `old` is the current `[e a]` datom when the caller already has it — see
  ;; `with-datom-upsert`. `::not-looked-up` is distinct from `nil`, which is the
  ;; legitimate answer "the entity has no value for this attribute".
  #?(:cljs ([report datom upsert? old] (transact-report report datom upsert? old nil)))
  ([report ^Datom datom upsert? old #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    (let [db      (:db-after report)
          a       (:a datom)
          tx-meta (:tx-meta report)
          as-given? (::as-given report)
          added?  (datom-added datom)
         ;; A retraction is looked up here, once: it is reported and tracked
         ;; only when it removes something.
          removing (when (and (not as-given?) (not upsert?) (not added?))
                     (pa/await (current-datom db (.-e datom) (.-a datom) (.-v datom) #?@(:cljs [opts]))))]
      (if (and (not as-given?) (not upsert?) (not added?) (nil? removing))
       ;; Retracts a fact the database does not hold: nothing changes, and
       ;; nothing is reported.
        report
        (let [a-ident (when-not as-given?
                        (:ident (dbu/attr-info db (.-a datom) :error-on-missing)))
              ^Datom old (if (and upsert? (= ::not-looked-up old))
                           (current-datom-for-ea db (.-e datom) (.-a datom))
                           (when upsert? old))
              ^Datom prim (if (and (not as-given?) added?)
                            (project-primary (dbu/secondary-only? db a-ident) datom)
                            datom)
             ;; a cardinality-one assertion over another value removes it, and
             ;; so does one over the same value that this transaction wrote in
             ;; another form
              supersedes? (and (not as-given?) upsert? (some? old)
                               (not= :db/txInstant a-ident)
                               (or (= (datom-tx old) (datom-tx prim))
                                   (not (value/same? (.-v old) (.-v prim)))))
             ;; Tracking is for keys written twice, and the first write that
             ;; counts is a removal: an assertion in a transaction that has
             ;; removed nothing has nothing to look up. The checks that read
             ;; the schema come last, so a plain insert pays for none of them.
              track?  (and (not as-given?)
                           (not (::as-written report))
                           (or (not added?) supersedes? (some? (::touched report)))
                           (not= :db/txInstant a-ident))
              hist?   (and (or track? supersedes?) (history-kept? db a-ident))
              ends-past? (fn [^Datom ended] (and hist? (not= (datom-tx ended) (datom-tx datom))))
             ;; attributes that describe the schema or a secondary index all
             ;; live in a `db` namespace; asking the spec is for those only
              db-attr? (and (not as-given?) (keyword? a-ident)
                            (when-let [n (namespace a-ident)]
                              (str/starts-with? n "db")))
              report' (cond-> report
                        (and track? (not added?))
                       ;; what `with-datom` does to `:hash`: the stored datom's
                       ;; term goes, and with history the retraction's own comes
                        (as-> r (pa/await (track-removal r removing (- (if (ends-past? removing) (hash datom) 0) (hash removing)) hist? #?@(:cljs [opts]))))

                        (and track? supersedes?)
                        (as-> r (pa/await (track-removal r old (if (ends-past? old) 0 (- (hash old))) hist? #?@(:cljs [opts]))))

                        (and track? added?)
                        (track-assertion prim))
              report' (cond-> report'
                        (not as-given?) (foreign-tx datom)
                       ;; a write to an attribute's own entity: its keys are
                       ;; left as written (see `net-transaction`)
                        (and db-attr? (ds/schema-attr? a-ident))
                        (update ::schema-entities (fnil conj #{}) (.-e datom))
                       ;; a rename, or a change to a secondary index, reaches
                       ;; attributes other than the entity written to: the
                       ;; whole transaction is left as written
                        (and db-attr?
                             (or (= :db/ident a-ident) (ds/secondary-index-attr? a-ident)))
                        (assoc ::as-written true)
                        true (assoc :db-after
                                    (if upsert?
                                      (pa/await (with-datom-upsert db datom old tx-meta #?@(:cljs [opts])))
                                      (pa/await (with-datom db datom tx-meta
                                                  (if (or added? as-given?) ::not-looked-up removing)
                                                  as-given? #?@(:cljs [opts])))))
                       ;; no later transaction may take the id of a recorded one
                        (and (not as-given?) (not= (datom-tx datom) (current-tx report))
                             (ids/tx? (datom-tx datom)))
                        (update :db-after ids/advance (datom-tx datom))
                        (and added? (= :db/ident a-ident))
                        (assoc-in [::named (.-e datom)] (.-v datom))
                        (and db-attr? (#{:db/ident :db/index :db/unique :db/valueType} a-ident))
                        (as-> r (pa/await (sync-new-attribute-index r db (.-e datom) #?@(:cljs [opts]))))
                        true (update-in [:tx-data] conj datom))]
         ;; ONE resolving lookup, not a resolving predicate plus a raw lookup.
         ;; `tuple-source?` resolved `a` ref→ident and answered yes; the `get` that
         ;; followed did not, so (`a` is an id
         ;; and `:db/attrTuples` is ident-keyed) it found nil and `queue-tuples`
         ;; reduced over nothing — composite tuples were silently never derived,
         ;; and with them uniqueness on the composite silently unenforced. Asking
         ;; once for the value cannot disagree with itself.
          (if-let [tuples (dbu/attr-props db a :db/attrTuples)]
            (let [e     (:e datom)
                  v     (if (datom-added datom) (:v datom) nil)
                  queue (or (-> report' ::queued-tuples (get e)) {})]
              (update report' ::queued-tuples assoc e (pa/await (queue-tuples queue tuples db e v #?@(:cljs [opts])))))
            report')))))))

(defn- check-upsert-conflict [entity acc]
  (let [[e a v] acc
        _e (:db/id entity)]
    (if (or (nil? _e)
            (tempid? _e)
            (nil? acc)
            (== _e e))
      acc
      (log/raise "Conflicting upsert: " [a v] " resolves to " e
                 ", but entity already has :db/id " _e
                 {:error :transact/upsert
                  :entity entity
                  :assertion acc}))))

(defn- merge-upsert [entity acc e a v]
  (cond
    (nil? acc) [e a v]
    (= (first acc) e) acc
    :else
    (log/raise "Conflicting upserts: " (subvec acc 1) " resolves to " (first acc)
               ", but " [a v] " resolves to " e
               {:error :transact/upsert :entity entity
                :assertion [e a v] :conflict acc})))

(defn- composite-identity [db entity tuple #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [attrs (get-in (dbi/-schema db) [tuple :db/tupleAttrs])]
     ;; Resolve references only for a complete identity without tempids.
     (when (and (seq attrs)
                (every? #(contains? entity %) attrs)
                (not-any? #(and (dbu/ref? db %) (tempid? (get entity %))) attrs))
       (loop [remaining (seq attrs) values []]
         (if-let [a (first remaining)]
           (let [v (get entity a)
                 v (conform-val v [nil nil a v nil] db)]
             (recur (next remaining)
                    (conj values (if (dbu/ref? db a)
                                   (pa/await (dbu/entid-strict db v #?@(:cljs [nil opts])))
                                   v))))
           values))))))

(defn- upsert-eid [db entity tempids #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (when-let [unique-idents (not-empty (dbi/-attrs-by db :db.unique/identity))]
     (let [unique-tuples (clojure.set/intersection (dbi/-attrs-by db :db.type/tuple) unique-idents)
           ;; Look up identities in the evolving DB, including earlier writes.
           found (pa/await
                  (reduce-map-entries
                   (fn [acc ident raw]
                     (async+sync
                      #?(:clj true :cljs (nil? opts))
                      (if-not (contains? unique-idents ident)
                        acc
                        (let [a (dbu/attr-ref-or-ident db ident)
                              v (if (and (dbu/ref? db ident) (tempid? raw)) (tempids raw) raw)
                              v (when (some? v) (conform-val v [nil nil a v nil] db))
                              e (when (some? v)
                                  (pa/await (dbu/entid db [a v] #?@(:cljs [nil opts]))))]
                          (if e (merge-upsert entity acc e ident v) acc)))))
                   nil entity #?@(:cljs [opts])))
           resolved (loop [tuples (seq unique-tuples) acc found]
                      (if-let [tuple (first tuples)]
                        (let [v (pa/await (composite-identity db entity tuple #?@(:cljs [opts])))
                              e (when v (:e (first (pa/await (dbi/datoms db :avet [tuple v] #?@(:cljs [opts]))))))]
                          (recur (next tuples) (if e (merge-upsert entity acc e tuple v) acc)))
                        acc))]
       (first (check-upsert-conflict entity resolved))))))

(defn- maybe-wrap-multival [db a-ident vs]
  (cond
    ;; not a multival context
    (not (or (dbu/reverse-ref? a-ident)
             (dbu/multival? db a-ident)))
    [vs]

    ;; not a collection at all, so definitely a single value
    (not (or (arrays/array? vs)
             (and (coll? vs) (not (map? vs)))))
    [vs]

    ;; probably lookup ref, but not an entity spec; only refs can have one, so
    ;; for others these are two keywords
    (and (= (count vs) 2)
         (or (dbu/reverse-ref? a-ident) (dbu/ref? db a-ident))
         (keyword? (first vs))
         (dbu/is-attr? db (first vs) :db.unique/identity)
         (not (ds/entity-spec-attr? a-ident)))
    [vs]

    :else vs))

(defn- explode [db entity]
  (let [eid (:db/id entity)
        ensure (:db/ensure entity)
        ;; an entity needs a name before it can have an earlier one
        pairs (if (and (contains? entity :db/formerIdents) (contains? entity :db/ident))
                (cons [:db/ident (:db/ident entity)] (dissoc entity :db/ident))
                entity)
        entities (for [[a-ident vs] pairs
                       :when (not (or (= a-ident :db/id) (= a-ident :db/ensure)))
                       :let [_ (dbu/validate-attr-ident a-ident {:db/id eid, a-ident vs} db)
                             reverse? (dbu/reverse-ref? a-ident)
                             straight-a-ident (if reverse? (dbu/reverse-ref a-ident) a-ident)
                             straight-a (dbu/attr-ref-or-ident db straight-a-ident)
                             _ (when (and reverse? (not (dbu/ref? db straight-a-ident)))
                                 (log/raise "Bad attribute " a-ident ": reverse attribute name requires {:db/valueType :db.type/ref} in schema"
                                            {:error :transact/syntax, :attribute a-ident, :context {:db/id eid, a-ident vs}}))]
                       v (maybe-wrap-multival db a-ident vs)]
                   (if (and (dbu/ref? db straight-a-ident) (map? v)) ;; another entity specified as nested map
                     (assoc v (dbu/reverse-ref a-ident) eid)
                     (if reverse?
                       [:db/add v straight-a eid]
                       [:db/add eid straight-a v])))]
    (if ensure
      (let [{:keys [:db.entity/attrs :db.entity/preds]} (-> db :schema (get (dbi/current-ident db ensure)))]
        (if (empty? attrs)
          (if (empty? preds)
            entities
            (concat entities [[:db.ensure/preds eid ensure preds]]))
          (if (empty? preds)
            (concat entities [[:db.ensure/attrs eid ensure attrs]])
            (concat entities [[:db.ensure/attrs eid ensure attrs]
                              [:db.ensure/preds eid ensure preds]]))))
      entities)))

(defn- vt-meta-attr?
  "Cheap branch — true iff the resolved a-ident is one of the bitemporal
   tx-meta attrs. Two keyword compares; called once per :db/add."
  [a-ident]
  (or (= a-ident :db.valid/from) (= a-ident :db.valid/to)))

(defn- system-ident?
  "System / meta / entity-spec / secondary-index attribute — exempt from the
   implicit value-size default (e.g. `:db/doc` is a string but must not be
   capped)."
  [a-ident]
  (or (ds/schema-attr? a-ident) (ds/meta-attr? a-ident)
      (ds/entity-spec-attr? a-ident) (ds/secondary-index-attr? a-ident)))

(defn- enforce-attr-constraints
  "Per-value constraints, on assertion only (called from `transact-add`, never on
   retract), gated on the O(1) `:db.attr/constrained` rschema set so
   unconstrained attributes pay nothing:

   - Value-size caps: an explicit `:db/maxLength` bounds the value's length —
     chars for a `:db.type/string`, bytes for a `:db.type/bytes` — and wins over
     the per-database default; otherwise, for a user attribute with a declared
     type, the per-database `:max-string-length` / `:max-bytes-length`
     applies. `:db.secondary/only` values (stored out-of-line) are exempt.
     Raises `:transact/max-length`.
   - `:db.attr/preds` value predicates. Raises `:transact/attr-pred`
     (`:transact/attr-pred-unresolved` when a named predicate can't be resolved)."
  [db a-ident v ctx]
  (when (contains? (get-in db [:rschema :db.attr/constrained]) a-ident)
    (let [attr    (get (dbi/-schema db) a-ident)
          config  (dbi/-config db)
          default? (and (:db/valueType attr) (not (system-ident? a-ident))
                        (not (dbu/secondary-only? db a-ident)))]
      ;; --- value-size caps ---
      (cond
        (string? v)
        (when-let [eff (or (:db/maxLength attr)
                           (when default? (:max-string-length config)))]
          (when (and (pos? eff) (> (count v) eff))
            (log/raise "String value for " a-ident " exceeds max length " eff " (was " (count v) ")"
                       {:error :transact/max-length :attribute a-ident
                        :length (count v) :limit eff :unit :chars :context ctx})))

        (arr/bytes? v)
        (when-let [eff (or (:db/maxLength attr)
                           (when default? (:max-bytes-length config)))]
          (when (and (pos? eff) (> (arr/byte-count v) eff))
            (log/raise "Byte value for " a-ident " exceeds max length " eff " bytes (was " (arr/byte-count v) ")"
                       {:error :transact/max-length :attribute a-ident
                        :length (arr/byte-count v) :limit eff :unit :bytes :context ctx})))

        (arr/float-array? v)
        (when-let [eff (or (:db/maxLength attr)
                           (when default? (:max-float-array-length config)))]
          (when (and (pos? eff) (> (arr/value-array-length v) eff))
            (log/raise "Float-array value for " a-ident " exceeds max length " eff " (was " (arr/value-array-length v) ")"
                       {:error :transact/max-length :attribute a-ident
                        :length (arr/value-array-length v) :limit eff :unit :floats :context ctx})))

        (arr/double-array? v)
        (when-let [eff (or (:db/maxLength attr)
                           (when default? (:max-double-array-length config)))]
          (when (and (pos? eff) (> (arr/value-array-length v) eff))
            (log/raise "Double-array value for " a-ident " exceeds max length " eff " (was " (arr/value-array-length v) ")"
                       {:error :transact/max-length :attribute a-ident
                        :length (arr/value-array-length v) :limit eff :unit :doubles :context ctx}))))
      ;; --- predicates ---
      (doseq [p (let [ps (:db.attr/preds attr)]      ; tolerate bare or collection
                  (cond (nil? ps) nil (coll? ps) ps :else [ps]))]
        (if-let [f (ap/resolve-pred p)]
          (when-not (true? (f v))
            (log/raise "Value for " a-ident " failed :db.attr/preds predicate " p
                       {:error :transact/attr-pred :attribute a-ident :value v :pred p :context ctx}))
          (log/raise "Unresolved :db.attr/preds predicate " p " for " a-ident
                     " — register it with datahike.attr-preds/register-attr-pred! (or ensure the symbol is resolvable)"
                     {:error :transact/attr-pred-unresolved :attribute a-ident :pred p :context ctx}))))))

#?(:cljs
   (defn- check-suspendable-attr! [db a v]
     (let [ident (dbu/attr-ident db a)]
       (cond
         (and (ds/entity-spec-attr? ident) (not= :db.entity/attrs ident)) (unsupported! :entity-spec)
         (or (= :db.secondary/only ident)
             (= :db.secondary/building-since-tx ident)
             (and (= :db.secondary/status ident) (= :building v))
             (dbu/secondary-only? db ident)) (unsupported! :secondary-index)))))

(defn- definitions-naming
  "The composite tuples and entity specs of `db` that name the attribute `ident`,
   as pairs of an entity id and its properties."
  [db ident]
  (for [id (keys (dbi/-schema db))
        :when (number? id)
        :let [{:db/keys [tupleAttrs] :db.entity/keys [attrs] :as entry} (own-properties db id)]
        :when (or (some #{ident} tupleAttrs) (some #{ident} attrs))]
    [id entry]))

(defn- check-former-ident!
  "An earlier name can also be given by hand, to an entity that has a name."
  [db e ident]
  (when-not (contains? (:ref-ident-map db) e)
    (log/raise (str "Entity " e " has no :db/ident, so it cannot have the earlier name " ident ".")
               {:error :transact/schema :entity-id e :attribute ident}))
  (when-let [owner (ident-owner db ident)]
    (log/raise (str ident " is the name of entity " owner ", so it cannot be an earlier name of " (get (:ref-ident-map db) e) ".")
               {:error :transact/schema :entity-id e :attribute ident :owner owner}))
  (when-let [[id] (first (definitions-naming db ident))]
    (log/raise (str ident " cannot be an earlier name of " (get (:ref-ident-map db) e) ": "
                    (get (:ref-ident-map db) id id) " refers to an attribute by this name.")
               {:error :transact/schema :entity-id e :attribute ident :tuple (get (:ref-ident-map db) id id)})))

(defn- transact-add #?(:cljs ([report ent] (transact-add report ent nil)))
  ([{:keys [db-after] :as report} [_ e a v tx :as ent] #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    (let [a (dbu/normalize-and-validate-attr a ent db-after)
          v (conform-val v ent db-after)
          tx (or tx (current-tx report))
          db db-after
          a-ident (dbu/attr-ident db a)
          _ (when (and (or (= :db/ident a-ident) (= :db/formerIdents a-ident)) (ds/is-system-keyword? v))
              (log/raise "Using namespace 'db' for attribute identifiers is not allowed"
                         {:error :transact/schema :attribute v :context ent}))
          e (check-id! db (pa/await (dbu/entid-strict db e #?@(:cljs [nil opts]))) (ds/is-system-keyword? a-ident) ent)
          _ (when (contains? (dbi/-system-entities db) e)
              (log/raise "Entity with ID " e " is a system attribute " (dbi/-ident-for db e) " and cannot be changed"
                         {:error :transact/syntax, :eid e, :attribute (dbi/-ident-for db e) :context ent}))
          #?@(:cljs [_ (when opts (check-suspendable-attr! db a v))])
          _ (enforce-attr-constraints db a-ident v ent)
          v (if (dbu/ref? db a-ident)
              (check-id! db (pa/await (dbu/entid-strict db v #?@(:cljs [nil opts]))) false ent)
              v)
          _ (when (= :db/formerIdents a-ident) (check-former-ident! db e v))
          report (if-let [refs (cond (dbu/ref? db a-ident) [v]
                                     (dbu/tuple? db a)     (not-empty (mids/tuple-refs (mids/tuple-ref-slots (dbi/-schema db) a-ident) v)))]
                   (update report :db-after #(reduce ids/advance-ref % refs))
                   report)
          db (:db-after report)
          new-datom (datom e a v tx)
          upsert? (not (dbu/multival? db a))
          ;; Check the final pair, including explicit writes to :db/current-tx.
          ;; A retract alone only broadens the window.
          report (cond-> report
                   (and (vt-meta-attr? a-ident) (>= ^long e ^long tx0))
                   (update ::pending-vt-validation (fnil conj #{}) e))]
    ;; ONE index lookup decides all three cases, as DataScript's `transact-add`
    ;; does. It used to take up to three per cardinality-one write — a
    ;; `value-present?` probe, `with-datom-upsert`'s own slice for the datom it
    ;; supersedes, and a third to build the retraction — which cost ~11% on
    ;; overwrites, the commonest write there is. `old` is threaded into
    ;; `with-datom-upsert` and is itself the retraction datom.
    ;;
    ;; Cardinality-one asks the index for whatever `[e a]` currently holds;
    ;; cardinality-many asks for this exact `[e a v]`, since every value is its
    ;; own datom. Both probe through `-slice`, so `:db.secondary/only` attrs are
    ;; matched on the content hash the primary index actually stores.
      (let [prim ^Datom (project-primary (dbu/secondary-only? db a-ident) new-datom)
            pv (.-v prim)
          ;; `^Datom old`, NOT `old ^Datom (if …)`. Metadata on the VALUE form
          ;; hints the `if` expression and never reaches the local, so both
          ;; `(.-v old)` sites below compiled to REFLECTIVE field access. That
          ;; works on the JVM and fails in a native image, where there is no
          ;; reflection metadata for the field: `No matching field found: v for
          ;; class datahike.datom.Datom`, which is what has been failing the
          ;; native bb-pod tests on main.
            ^Datom old (pa/await (first-eav db e a (when-not upsert? pv) #?@(:cljs [opts])))
            same-value? (and (some? old) (or (not upsert?) (value/same? (.-v old) pv)))]
        (cond
        ;; Re-states a value the entity already holds: changes nothing anywhere
        ;; — no primary write, no secondary-index event, no :tx-data entry.
        ;; Datomic and DataScript both decide this here, at the operation rather
        ;; than inside the index update, and both leave the datom's original
        ;; `tx` alone. Deciding it further down let the write run, which re-dated
        ;; the cardinality-one fact to the new transaction while history went on
        ;; dating it to the original, and made cardinality-many report a datom
        ;; that is in no index at all.
        ;;
        ;; Two writes of the same value are recorded, as an assertion that
        ;; retracts nothing. One of a cardinality-one value in another form, as
        ;; 1.0 over 1: the attribute has the last one written. And one in a new
        ;; valid-time window, see `vt-mode-attr?`, unless it is the second of its
        ;; transaction, and so in the same window.
          (and same-value?
               (or (not upsert?) (value/written-alike? (.-v old) pv))
               (or (= (datom-tx old) tx) (not (dbu/vt-mode-attr? db a-ident))))
          report

        ;; Cardinality-one over a DIFFERENT value. The supersession is a real
        ;; retraction — `-temporal-upsert` writes it into history at this very
        ;; tx — so it is reported, or history contradicts :tx-data.
          (and upsert? (some? old) (not same-value?))
          (pa/await (transact-report (update report :tx-data conj (datom (.-e old) (.-a old) (.-v old) tx false))
                                     new-datom upsert? old #?@(:cljs [opts])))

          :else (pa/await (transact-report report new-datom upsert? old #?@(:cljs [opts])))))))))

(defn- transact-retract-datom [report ^Datom d keep-tx-id #?@(:cljs [opts])]
  #?(:cljs (when opts (check-suspendable-attr! (:db-after report) (:a d) (:v d))))
  (let [txid (or (and keep-tx-id (datom-tx d)) (current-tx report))]
    (transact-report report (datom (.-e d) (.-a d) (.-v d) txid false)
                     false ::not-looked-up #?@(:cljs [opts]))))

(defn- temporal-entry
  "The entry the history index holds for exactly this `[e a v tx added]`, or nil."
  [db ^Datom d added? #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [probe (dd/datom (.-e d) (.-a d) (.-v d) (datom-tx d) (boolean added?))]
     (when-let [past (:temporal-eavt db)]
       (some (fn [^Datom x] (when (zero? (dd/cmp-temporal-datoms-eavt-quick probe x)) x))
             (pa/await (exact-slice past d d #?@(:cljs [opts]))))))))

(defn- purge-from-secondaries
  "Tell the secondary indices covering `a-ident` that `datom`, an assertion, was
   purged. An index that keeps past values erases this one once `db` holds no
   assertion of it any more. The others represent current state only: they get a
   retraction if the datom was current, and never saw it otherwise."
  [db a-ident ^Datom datom current? #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [keeps-past? #(satisfies? sec/ISecondaryPurge %)
         e (.-e datom)
         a (.-a datom)
         held? (or (some? (pa/await (current-datom db (.-e datom) (.-a datom) (.-v datom) #?@(:cljs [opts]))))
                   (boolean
                    (some datom-added
                          (when-let [past (:temporal-eavt db)]
                            (pa/await (exact-slice past
                                                   (dd/datom (.-e datom) (.-a datom) (.-v datom) tx0)
                                                   (dd/datom (.-e datom) (.-a datom) (.-v datom) txmax)
                                                   #?@(:cljs [opts])))))))
         other-value? (when-not held?
                        (boolean (seq (pa/await (exact-slice (:eavt db)
                                                             (dd/datom e a nil tx0)
                                                             (dd/datom e a nil txmax)
                                                             #?@(:cljs [opts]))))))]
     (cond-> db
       current?    (update-secondary-indices a-ident datom false nil (complement keeps-past?))
       (not held?) (update-secondary-indices a-ident datom false nil keeps-past?
                                             {:other-value? other-value?})))))

(defn- with-temporal-datom
  "Purge `datom` from history and, when `purge-current?`, the current datom
   for that exact assertion."
  [db ^Datom datom purge-current? #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [{a-ident :ident} (dbu/attr-info db (.-a datom) :error-on-missing)
         indexing? (dbu/indexing? db a-ident)
         schema? (or (ds/schema-attr? a-ident) (ds/entity-spec-attr? a-ident))
         current-datom ^Datom (when (datom-added datom)
                                (pa/await (current-datom db (.-e datom) (.-a datom) (.-v datom) #?@(:cljs [opts]))))
         history-datom ^Datom (pa/await (temporal-entry db datom (datom-added datom) #?@(:cljs [opts])))
         live? (and current-datom (= (datom-tx current-datom) (datom-tx datom)))
         current? (and purge-current? live?)
         ;; The current indexes had every assertion once. Their nodes can still have one that
         ;; is not current any more, behind a buffered change which says that it is gone.
         erased ^Datom (cond current? current-datom
                             (and (datom-added datom) (not live?)) datom)
         history? (not (nil? history-datom))
         op-count (:op-count db)
         has-secondary? (seq (get-in db [:rschema :db.secondary/index a-ident]))]
     (cond-> db
       (or current? history?) (tracking/changed a-ident (or schema?
                                                            (ds/secondary-index-attr? a-ident)))
       erased (write-index :eavt di/-erase opts erased :eavt op-count)
       (and erased (effects/enabled? db)) (effects/emit a-ident :current :erase erased nil)
       erased (write-index :aevt di/-erase opts erased :aevt op-count)
       erased (write-index :avet di/-erase opts erased :avet op-count)
       ;; The database hash counts each assertion in current ∪ history
       ;; once, including a superseded value, never a retraction.
       (or current? (and history? (datom-added history-datom)))
       (update :hash - (hash datom))
       (and current? schema?) (apply-schema-datom datom remove-schema)
       history? (write-index :temporal-eavt di/-erase opts history-datom :eavt op-count)
       (and history? (effects/enabled? db)) (effects/emit a-ident :temporal :erase history-datom nil)
       history? (write-index :temporal-aevt di/-erase opts history-datom :aevt op-count)
      ;; Disabling an index retains its historical AVET slice. Purge must also
      ;; remove those old entries, even though new writes are no longer indexed.
       history? (write-index :temporal-avet di/-erase opts history-datom :avet op-count)
       (or current? history?) (update :op-count inc)
       (and has-secondary? (datom-added datom) (or current? history?))
       (as-> purged (pa/await (purge-from-secondaries purged a-ident (if current? current-datom history-datom)
                                                      current? #?@(:cljs [opts]))))))))

(defn- set-temporal-entry
  "Make the three history indexes hold `d` or not. An entry the database held
   before the transaction is never removed."
  [db db-before a-ident ^Datom d want? indexing? #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [present (pa/await (temporal-entry db d (datom-added d) #?@(:cljs [opts])))
         op-count (:op-count db)]
     (cond
       (and want? (not present))
       (cond-> db
         true (write-index :temporal-eavt di/-temporal-insert opts d :eavt op-count)
         (effects/enabled? db) (effects/emit a-ident :temporal :temporal-insert d nil)
         true (write-index :temporal-aevt di/-temporal-insert opts d :aevt op-count)
         indexing? (write-index :temporal-avet di/-temporal-insert opts d :avet op-count)
         true (update :op-count inc))

       (and (not want?) present (nil? (pa/await (temporal-entry db-before d (datom-added d) #?@(:cljs [opts])))))
       (cond-> db
         true (write-index :temporal-eavt di/-remove opts present :eavt op-count)
         (effects/enabled? db) (effects/emit a-ident :temporal :remove present nil)
         true (write-index :temporal-aevt di/-remove opts present :aevt op-count)
         true (write-index :temporal-avet di/-remove opts present :avet op-count)
         true (update :op-count inc))

       :else db))))

(defn- net-key
  "Bring what the transaction left for one re-written key `k` to its net effect.
   Returns `[db net]`, the second being what `:tx-data` reports for the key:
   the datom now current, the retraction of the one that was, or nil when the
   key ends as it began. A cardinality-one value that was there before and is there
   again in another form or valid-time window (see `dbu/vt-mode-attr?`) was asserted
   anew: it is reported and kept as that assertion."
  [db db-before a-ident ^Datom k {:keys [^Datom before hd]} tx #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [e (.-e k) a (.-a k) v (.-v k)
         ^Datom after (pa/await (current-datom db e a v #?@(:cljs [opts])))
         indexing? (dbu/indexing? db a-ident)
         multi? (dbu/multival? db a-ident)
         hist? (history-kept? db a-ident)
         created? (and (nil? before) (some? after))
         removed? (and (some? before) (nil? after))
         kept? (and (some? before) (some? after))
        ;; a value written again in another form, or in another valid-time
        ;; window, is a new assertion, which stays.
        ;; Not for cardinality many, whose indexes hold one open assertion per
        ;; value: `-insert` keeps the first, here as in an import.
         restated? (and kept? (not multi?) (not= (datom-tx before) (datom-tx after))
                        (or (dbu/vt-mode-attr? db a-ident) (not (value/written-alike? (.-v before) (.-v after)))))
        ;; any other value that is current again keeps the transaction it came from.
         db (if (and kept? (not restated?) (not= (datom-tx before) (datom-tx after)))
              (let [oc (:op-count db) oc' (inc oc)]
                (cond-> db
                  true (-> (write-index :eavt di/-remove opts after :eavt oc)
                           (write-index :eavt di/-insert opts before :eavt oc'))
                  (effects/enabled? db) (effects/emit a-ident :current :remove after nil)
                  (effects/enabled? db) (effects/emit a-ident :current :insert before nil)
                  true (-> (write-index :aevt di/-remove opts after :aevt oc)
                           (write-index :aevt di/-insert opts before :aevt oc'))
                  indexing? (-> (write-index :avet di/-remove opts after :avet oc)
                                (write-index :avet di/-insert opts before :avet oc'))
                  true (update :op-count + 2)))
              db)
         db (if hist?
              (cond-> db
               ;; an assertion of this transaction is current or was never to be
                true (as-> tree (pa/await (set-temporal-entry tree db-before a-ident (dd/datom e a v tx true)
                                                              false indexing? #?@(:cljs [opts]))))
                true (as-> tree (pa/await (set-temporal-entry tree db-before a-ident (dd/datom e a v tx false)
                                                              (and removed? (value/written-alike? v (.-v before)))
                                                              indexing? #?@(:cljs [opts]))))
               ;; what a retraction names is the form that was there
                removed?
                (as-> tree (pa/await (set-temporal-entry tree db-before a-ident (dd/datom e a (.-v before) tx false)
                                                         true indexing? #?@(:cljs [opts]))))
               ;; the assertion that a retraction or a new one closes
                (or removed? restated?)
                (as-> tree (pa/await (set-temporal-entry tree db-before a-ident before true indexing? #?@(:cljs [opts]))))
               ;; a retraction the transaction took back wrote that assertion
               ;; too; `set-temporal-entry` keeps it if it was there before
                (and kept? (not restated?))
                (as-> tree (pa/await (set-temporal-entry tree db-before a-ident before false indexing? #?@(:cljs [opts])))))
              db)
         net-hash (cond created? (hash after)
                        restated? (if hist? (hash after) 0)
                        removed? (if hist? 0 (- (hash before)))
                        :else 0)]
     [(update db :hash + (- net-hash hd))
      (cond (or created? restated?) after
            removed? (dd/datom e a (.-v before) tx false)
            :else nil)])))

(defn- net-tx-data
  "`:tx-data` with every netted key reduced to its net entry, at the place of
   its first entry. An assertion is reported as it was last written, which for
   a `:db.secondary/only` attribute is the full value, not the stored hash."
  [db tx-data net]
  (let [cmp cmp-keys
        ;; only entries of a netted attribute of a netted entity are keyed, so
        ;; no value of another attribute is projected here
        netted-ea (into #{} (map (fn [[^Datom k _]] [(.-e k) (.-a k)])) net)
        key-of (fn [^Datom d]
                 (when (contains? netted-ea [(.-e d) (.-a d)])
                   (let [k (if (datom-added d)
                             (project-primary
                              (dbu/secondary-only? db (:ident (dbu/attr-info db (.-a d)))) d)
                             d)]
                     (when (contains? net k) k))))
        keyed (mapv (fn [d] [(key-of d) d]) tx-data)
        last-assertion (reduce (fn [m [k ^Datom d]]
                                 (if (and k (datom-added d)) (assoc m k d) m))
                               (sorted-map-by cmp) keyed)
        seen (volatile! (sorted-set-by cmp))]
    (into []
          (keep (fn [[k d]]
                  (cond
                    (nil? k) d
                    (contains? @seen k) nil
                    :else (do (vswap! seen conj k)
                              (when-let [^Datom n (get net k)]
                                (if (datom-added n)
                                  (get last-assertion k n)
                                  n))))))
          keyed)))

(defn- net-transaction
  "A transaction records its NET effect.

   Operations run in order and each sees the result of the one before, so one
   transaction can assert and retract the same `[e a v]`, or set a
   cardinality-one attribute several times. Written step by step, that leaves
   the same value both asserted and retracted under one transaction id — and a
   history is a set, which does not say which came last. So before the
   transaction is finished, every key it wrote more than once is brought to the
   difference between the database before and after: one entry in the history
   indexes and in `:tx-data`, or none.

   Left as written: the import path (`::as-given`) and a transaction holding a
   write dated to another transaction, which both replay recorded data; a
   transaction that purges, which rewrites history itself; one that renames an
   attribute or changes a secondary index; and the keys of an attribute whose
   own entity this transaction wrote to (a schema change, even one it took
   back, decides how each step was recorded)."
  [{:keys [db-before db-after] :as report} #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [touched (::touched report)
         schema-entities (::schema-entities report)
         report (dissoc report ::touched ::schema-entities ::as-written ::rewritten)]
     (if (empty? touched)
       report
       (let [tx (current-tx report)
             old-schema (dbi/-schema db-before)
             new-schema (dbi/-schema db-after)
             written-idents (into #{} (mapcat (fn [e] [(get old-schema e) (get new-schema e)]))
                                  schema-entities)
             ident-of (fn [^Datom k]
                        (let [a (.-a k)]
                          (when-not (contains? schema-entities a)
                            (get (:ref-ident-map db-after) a))))
             [db net] (loop [db db-after net (sorted-map-by cmp-keys) entries (seq touched)]
                        (if-let [[k entry] (first entries)]
                          (let [ident (when (:net? entry) (ident-of k))
                               ;; Leave an incomparable key as written. The first
                               ;; lookup in net-key precedes all mutations.
                                result (when (and ident (not (contains? written-idents ident)))
                                         (try
                                           (pa/await (net-key db db-before ident k entry tx #?@(:cljs [opts])))
                                           (catch ExceptionInfo ex
                                             (when-not (= :datahike/incomparable-values (:error (ex-data ex)))
                                               (throw ex)))))]
                            (if result
                              (recur (first result) (assoc net k (second result)) (next entries))
                              (recur db net (next entries))))
                          [db net]))]
         (cond-> (assoc report :db-after db)
           (seq net) (update :tx-data #(net-tx-data db % net))))))))

(defn- retract-components [db datoms]
  (into #{} (comp
             (filter (fn [^Datom d] (dbu/component? db (.-a d))))
             (map (fn [^Datom d] [:db.fn/retractEntity (.-v d)]))) datoms))

(defn- purge-components [db datoms]
  (let [xf (comp
            (filter (fn [^Datom d] (dbu/component? db (.-a d))))
            (map (fn [^Datom d] [:db.purge/entity (.-v d)])))]
    (into #{} xf datoms)))

(declare transact-tx-data-internal)

(defn- retry-with-tempid [initial-report report es tempid upserted-eid tx-options prepared #?@(:cljs [opts])]
  (if (contains? (:tempids initial-report) tempid)
    (log/raise "Conflicting upsert: " tempid " resolves"
               " both to " upserted-eid " and " (get-in initial-report [:tempids tempid])
               {:error :transact/upsert})
    ;; try to re-run from the beginning
    ;; but remembering that `tempid` will resolve to `upserted-eid`
    (let [tempids' (-> (:tempids report)
                       (assoc tempid upserted-eid))
          ;; The tempids keep the ids they got, so those stay taken: a new
          ;; entity would otherwise get the id of one of them.
          report' (-> (assoc initial-report :tempids tempids' ::installed (::installed report))
                      (update :db-after ids/above (:db-after report)))]
      (sec/abort-tracked-secondary-transients!)
      (transact-tx-data-internal report' es tx-options prepared #?@(:cljs [opts])))))

(defn assert-preds [db [_ e _ preds]]
  #?(:cljs (throw (ex-info "tx predicate resolution is not supported in cljs at this time" {:e e :preds preds}))
     :clj
     (reduce
      (fn [coll pred]
        (let [f (or (ap/resolve-pred pred)
                    (throw (ex-info (str "Unknown entity predicate " pred
                                         " (see datahike.query.resolve/*symbol-resolver*)")
                                    {:error :transact/preds :pred pred :e e})))]
          (if (f db e)
            coll
            (conj coll pred))))
      #{} preds)))

(def builtin-op?
  #{:db.fn/call
    :db.fn/call-with-tempids
    :db.fn/cas
    :db/cas
    :db/add
    :db/retract
    :db.fn/retractAttribute
    :db.fn/retractEntity
    :db/retractEntity
    :db/purge
    :db.ensure/attrs
    :db.ensure/preds
    :db.purge/entity
    :db.purge/attribute
    :db.history.purge/before})

(defn- rebuild-tuple [db owner tuple #?@(:cljs [opts])]
  ;; Wait for the entire component cascade. An owner or another source
  ;; of the same tuple may itself be purged before the flush.
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (loop [attrs (seq (get-in (dbi/-schema db) [tuple :db/tupleAttrs])) values []]
     (if-let [attr (first attrs)]
       (let [value (pa/await (first-attribute-value db owner (dbu/attr-ref-or-ident db attr)
                                                    #?@(:cljs [opts])))]
         (recur (next attrs) (conj values value)))
       values))))

(defn- tuple-changes [report eid tuple current value]
  ;; Recorded composites supply dates only when their values agree with the
  ;; sources. When replaying a replacement its assertion also dates the
  ;; implicit retraction if no matching retraction was supplied.
  (let [recorded (get-in (::recorded-tuples report) [eid tuple])
        asserted (get recorded true)
        removed (get recorded false)
        add-tx (when (and asserted (value/same? value (:v asserted))) (datom-tx asserted))
        retract-tx (if (and removed (value/same? current (:v removed))) (datom-tx removed) add-tx)
        ;; One upsert already handles a replacement. For a handoff, release
        ;; every old identity first, independently of queue iteration order.
        release? (and current
                      (or (nil? value)
                          (and (> (count (::queued-tuples report)) 1)
                               (dbu/is-attr? (:db-after report) tuple :db/unique))))]
    [(when release? (cond-> ^::internal [:db/retract eid tuple current]
                      retract-tx (conj retract-tx)))
     (when value (cond-> ^::internal [:db/add eid tuple value]
                   add-tx (conj add-tx)))]))

(defn flush-tuples
  "Derive changed values from the same snapshot, then release superseded
   identities before checking new owners. Only generated ops are internal."
  #?(:cljs ([report] (flush-tuples report nil)))
  ([report #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    (let [db (:db-after report)
          [removals additions]
          (pa/await
           (reduce-map-entries
            (fn [ops eid values]
              (reduce-map-entries
               (fn [[removals additions :as ops] tuple value]
                 (async+sync
                  #?(:clj true :cljs (nil? opts))
                  (let [value (if (= ::rebuild value)
                                (pa/await (rebuild-tuple db eid tuple #?@(:cljs [opts])))
                                value)
                        value (when-not (every? nil? value) value)
                        current (pa/await (first-attribute-value db eid tuple #?@(:cljs [opts])))]
                    (if (and (value/same? value current) (value/written-alike? value current))
                      ops
                      (let [[remove-op add-op] (tuple-changes report eid tuple current value)]
                        [(cond-> removals remove-op (conj remove-op))
                         (cond-> additions add-op (conj add-op))])))))
               ops values #?@(:cljs [opts])))
            [[] []] (::queued-tuples report) #?@(:cljs [opts])))]
      (into removals additions)))))

(defn- incomplete-replay? [report eid]
  (let [queued (::queued-tuples report)
        recorded (::recorded-tuples report)]
    (or (empty? queued)
        ;; A composite can sort before its sources in an EAVT snapshot.
        (some (fn [[tuple ops]]
                (and (contains? ops true) (not (contains? (get queued eid) tuple))))
              (get recorded eid))
        ;; The last assertion in a report can be unrelated to the owners
        ;; whose tuples need flushing. Check the entire pending group.
        (some (fn [[owner values]]
                (some (fn [[tuple value]]
                        (let [ops (get-in recorded [owner tuple])]
                          (if (and (vector? value) (every? nil? value))
                            (not (contains? ops false))
                            (not (value/same? value (get-in ops [true :v]))))))
                      values))
              queued))))

(defn- replay-tail [report ^Datom d entities]
  ;; A snapshot can mix assertion dates within one entity. Once all the
  ;; composites agree, a new transaction starts a separate report even
  ;; when the caller removed its txInstant.
  (let [following (when (= ::flush-tuples (first entities)) (second entities))]
    (if (and (datom? following)
             (or (= (datom-tx d) (datom-tx following))
                 (and (datom-added d) (datom-added following) (= (:e d) (:e following))
                      (incomplete-replay? report (:e d)))))
      (next entities)
      entities)))

(defn flush-tx-meta
  "Generates add-operations for transaction meta data."
  [{:keys [tx-meta db-before] :as report}]
  (let [;; tx-meta (merge {:db/txInstant (get-date)} tx-meta)
        tid (current-tx report)
        open? (dbu/open? db-before)]
    (reduce-kv
     (fn [entities attribute value]
       (let [straight-a (or (dbi/-ref-for db-before attribute) (when open? attribute))]
         (if (and (some? straight-a) (not (dbu/reverse-ref? attribute)))
           (conj entities
                 [:db/add
                  tid
                  straight-a
                  value
                  tid])
           (log/raise "Bad transaction meta attribute " attribute " at " tx-meta ", not defined in system or current schema"
                      {:error :transact/schema :attribute attribute :context tx-meta}))))
     []
     tx-meta)))

(defn check-schema-update [db entity new-eid]
  (when (ds/schema-entity? entity)
    (when (and (contains? entity :db/ident)
               (ds/is-system-keyword? (:db/ident entity)))
      (log/raise "Using namespace 'db' for attribute identifiers is not allowed"
                 {:error :transact/schema :entity entity}))
    ;; Reject shapes that would let GC delete an object a datom still names.
    ;; Rejected, not documented: both failure modes are silent data loss.
    (when-let [why (ds/key-bearing-misuse entity)]
      (log/raise why {:error :transact/schema :entity entity}))
    (if-let [attr-name (get-in db [:schema new-eid])]
      ;; A :db/ident change is a RENAME: datoms hold the
      ;; attribute's entity id, so the data follows it. Same as the vector form
      ;; [:db/add aid :db/ident :new]; `validate-ident-renames!` decides.
      (do
        (when-let [new-ident (:db/ident entity)]
          (when (and (not= new-ident attr-name)
                     (ident-owner db new-ident))
            (log/raise "Schema with attribute " new-ident " already exists"
                       {:error :transact/schema :attribute new-ident})))
        (when-let [invalid-updates (ds/find-invalid-schema-updates
                                    (dissoc entity :db/ident)
                                    (get-in db [:schema attr-name]))]
          (when-not (empty? invalid-updates)
            (log/raise "Update not supported for these schema attributes"
                       {:error :transact/schema :entity entity :invalid-updates invalid-updates}))))
      (when-not (dbu/open? db)
        ;; Secondary index entities only need :db/ident + :db.secondary/type + :db.secondary/attrs
        (if (ds/secondary-index-entity? entity)
          (when-not (and (:db/ident entity) (:db.secondary/type entity) (:db.secondary/attrs entity))
            (log/raise "Incomplete secondary index schema, expected :db/ident, :db.secondary/type, :db.secondary/attrs"
                       {:error :transact/schema :entity entity}))
          (when (or (:db/cardinality entity) (:db/valueType entity))
            (when-not (ds/schema? entity)
              (log/raise "Incomplete schema transaction attributes, expected :db/ident, :db/valueType, :db/cardinality"
                         {:error :transact/schema :entity entity}))))))))

(defn entity-map->op-vec
  #?(:cljs ([db report entity] (entity-map->op-vec db report entity nil)))
  ([db {:keys [tempids] :as report} entity #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    (let [old-eid (:db/id entity)
          tx? (tx-id? old-eid) ;; :db/current-tx / "datomic.tx"
          resolved-eid (cond tx?                   (current-tx report)
                             (sequential? old-eid) (pa/await (dbu/entid-strict db old-eid #?@(:cljs [nil opts])))
                             (keyword? old-eid)    (pa/await (dbu/entid-strict db old-eid #?@(:cljs [nil opts])))
                             :else                 old-eid)
          updated-entity (assoc entity :db/id resolved-eid)
          updated-report (cond-> report
                           tx? (allocate-eid old-eid resolved-eid))
          resolved-tempid (tempids resolved-eid)
          upserted-eid (pa/await (upsert-eid db updated-entity tempids #?@(:cljs [opts])))]
      (if (and (some? upserted-eid)
               resolved-tempid
               (not= upserted-eid resolved-tempid))
        {:retry? true :old-eid resolved-eid :upserted-eid upserted-eid}
        (let [eid (cond
                    (some? upserted-eid)   upserted-eid
                    (nil? resolved-eid)    (new-eid report nil (schema-entity-map? entity))
                    (tempid? resolved-eid) (or resolved-tempid
                                               (new-eid report resolved-eid (schema-entity-map? entity)))
                    (number? resolved-eid) (check-id! db resolved-eid (some ds/is-system-keyword? (keys (dissoc entity :db/id))) entity)
                    :else (log/raise "Expected number, string, keyword or lookup ref for :db/id, got " old-eid
                                     {:error :entity-id/syntax, :entity updated-entity}))
              new-entity (assoc updated-entity :db/id eid)]
          (check-schema-update db updated-entity eid)
          {:new-report (allocate-eid updated-report resolved-eid eid)
           :new-entities (explode db new-entity)}))))))

(defn compare-and-swap
  #?(:cljs ([db report op-vec] (compare-and-swap db report op-vec nil)))
  ([db report op-vec #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    (let [[_ e a ov nv] op-vec
          e (pa/await (dbu/entid-strict db e #?@(:cljs [nil opts])))
          a (dbu/normalize-and-validate-attr a op-vec db)
          nv (if (dbu/ref? db a) (pa/await (dbu/entid-strict db nv #?@(:cljs [nil opts]))) nv)
          datoms #?(:clj (dbi/search db [e a])
                    :cljs (if opts
                            (pa/await (dbi/datoms db :eavt [e (dbu/attr-ref-or-ident db a)] opts))
                            (dbi/search db [e a])))]
      (if (nil? ov)
        (if (empty? datoms)
          [(pa/await (transact-add report [:db/add e a nv] #?@(:cljs [opts]))) []]
          (log/raise ":db.fn/cas failed on datom [" e " " (dbu/attr-ident db a) " " (if (dbu/multival? db a) (map :v datoms) (:v (first datoms))) "], expected nil"
                     {:error :transact/cas, :old (if (dbu/multival? db a) datoms (first datoms)), :expected ov, :new nv}))
        (let [ov (if (dbu/ref? db a)
                   (pa/await (dbu/entid-strict db ov #?@(:cljs [nil opts])))
                   (as-stored db a ov))]
          (conform-val nv op-vec db)
          (if (dbu/multival? db a)
            (if (some (fn [^Datom d] (value/same? (.-v d) ov)) datoms)
              [(pa/await (transact-add report [:db/add e a nv] #?@(:cljs [opts]))) []]
              (log/raise ":db.fn/cas failed on datom [" e " " (dbu/attr-ident db a) " " (map :v datoms) "], expected " ov
                         {:error :transact/cas, :old datoms, :expected ov, :new nv}))
            (let [v (:v (first datoms))]
              (if (value/same? v ov)
                [(pa/await (transact-add report [:db/add e a nv] #?@(:cljs [opts]))) []]
                (log/raise ":db.fn/cas failed on datom [" e " " (dbu/attr-ident db a) " " v "], expected " ov
                           {:error :transact/cas, :old (first datoms), :expected ov, :new nv}))))))))))

(def ^:dynamic ^:no-doc *expansion-remaining* nil)

(defn- spend-expansion! [remaining]
  (when (zero? @remaining)
    (throw (ex-info "Transaction expansion limit reached"
                    {:error :transact/expansion-limit})))
  (vswap! remaining dec))

(defn- resident-retraction-datoms [db pattern]
  (if-let [remaining *expansion-remaining*]
    (do
      (spend-expansion! remaining)
      ;; Current DB only. Use the normal index strategy directly so a cold
      ;; search cache cannot realize a full slice before we visit its rows.
      (if-let [{:keys [db-index lookup-fn]} (dbs/search-strategy-with-index db pattern false)]
        (into [] (map (fn [d] (spend-expansion! remaining) d))
              (lookup-fn db-index pattern))
        []))
    (dbi/search db pattern)))

(defn- removal-datoms
  "Freeze the matching rows before the first mutation. Outgoing facts
   are an EAVT prefix, incoming references an AVET prefix."
  [db pattern #?@(:cljs [opts])]
  (cond
    #?@(:cljs [opts (let [[e a v] pattern]
                      (dbs/validate-pattern db pattern false)
                      (cond
                        e (dbi/datoms db :eavt pattern opts)
                        (dbu/indexing? db a) (dbi/datoms db :avet [a v] opts)
                        :else (unsupported! :unindexed-reverse-ref)))])
    :else (vec (if (instance? HistoricalDB db)
                 (dbi/search db pattern)
                 (resident-retraction-datoms db pattern)))))

(defn- incoming-refs [db e #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (loop [attrs (seq (dbi/-attrs-by db :db.type/ref)) rows []]
     (if-let [attr (first attrs)]
       (let [a (dbu/attr-ref-or-ident db attr)
             more (pa/await (removal-datoms db [nil a e] #?@(:cljs [opts])))]
         (recur (next attrs) (into rows more)))
       rows))))

(defn- retract-rows [db report rows #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (loop [r report remaining (seq rows)]
     (if-let [d (first remaining)]
       (recur (pa/await (transact-retract-datom r d false #?@(:cljs [opts])))
              (next remaining))
       r))))

(defn retract-entity
  #?(:cljs ([db report op-vec] (retract-entity db report op-vec nil)))
  ([db report [_ eid] #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    (if-let [e (pa/await (dbu/entid db eid #?@(:cljs [nil opts])))]
      (let [outgoing (pa/await (removal-datoms db [e] #?@(:cljs [opts])))
            incoming (pa/await (incoming-refs db e #?@(:cljs [opts])))]
        [(pa/await (retract-rows db report (concat outgoing incoming) #?@(:cljs [opts])))
         (retract-components db outgoing)])
      [report []]))))

(defn- retract-attribute [db report [op eid attr value :as op-vec] #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (if-some [e (pa/await (dbu/entid db eid #?@(:cljs [nil opts])))]
     (let [a (dbu/normalize-and-validate-attr attr op-vec db)
           cascade? (= op :db.fn/retractAttribute)
           pattern (if (or cascade? (nil? value))
                     [e a]
                     (let [v (if (dbu/ref? db a)
                               (pa/await (dbu/entid-strict db value #?@(:cljs [nil opts])))
                               value)
                           v (conform-val v op-vec db)]
                       [e a (if (dbu/secondary-only? db a) (secondary-only-hash v) v)]))
           rows (pa/await (removal-datoms db pattern #?@(:cljs [opts])))]
       [(if-let [tx (and (::internal (meta op-vec)) (nth op-vec 4 nil))]
          (pa/await (transact-retract-datom report (datom e a value tx false) true #?@(:cljs [opts])))
          (pa/await (retract-rows db report rows #?@(:cljs [opts]))))
        (if cascade? (retract-components db rows) [])])
     [report []])))

(defn check-tuple [db op-vec]
  (let [[op _ a v] op-vec
        ;; By IDENT. `schema` is dual-keyed, but the id
        ;; key holds a POINTER — `update-schema` stores `[:schema e] → v-ident` —
        ;; so a raw numeric `a` returned a keyword here, every branch below was
        ;; false, and tuple validation silently did nothing: a composite could be
        ;; written by hand past the guard at the bottom, and an arity- or
        ;; type-invalid heterogeneous tuple was accepted. Resolving first is also
        ;; why `attr-schema` must be a MAP; anything else means the lookup missed.
        a-ident (dbu/attr-ident db a)
        attr-schema (dbu/attr-schema db a)]
    (when-not (vector? v)
      (log/raise "Tuple values must be vectors: " (named-op db op-vec)
                 {:error :transact/syntax, :tx-data op-vec}))
    ;; Validate assertions, but leave retractions available to clean up values
    ;; written by an older or more permissive version. Datomic likewise accepts
    ;; no-op retractions of malformed vector-shaped tuple metadata.
    (when (= :db/add op)
      (when (and (contains? #{:db/tupleAttrs :db/tupleTypes} a-ident)
                 (< (count v) 2))
        (log/raise "Tuple schema definitions require at least 2 values: " (named-op db op-vec)
                   {:error :transact/syntax, :tx-data op-vec}))
      (cond (:db/tupleType attr-schema)
            (cond (> (count v) 8)
                  (log/raise "Cannot store more than 8 values for homogeneous tuple: " (named-op db op-vec)
                             {:error :transact/syntax, :tx-data op-vec})

                  (every? #(some? (ds/conform-value (:db/tupleType attr-schema) %)) v)
                  nil

                  (not (apply = (map type v)))
                  (log/raise "Cannot store homogeneous tuple with values of different type: " (named-op db op-vec)
                             {:error :transact/syntax, :tx-data op-vec})

                  :else
                  (log/raise "Cannot store homogeneous tuple. Values are of wrong type: " (named-op db op-vec)
                             {:error :transact/syntax, :tx-data op-vec}))
            (:db/tupleTypes attr-schema)
            (cond (not (= (count v) (count (:db/tupleTypes attr-schema))))
                  (log/raise (str "Cannot store heterogeneous tuple: expecting " (count (:db/tupleTypes attr-schema)) " values, got " (count v))
                             {:error :transact/syntax, :tx-data op-vec})

                  (not (every? some? (map ds/conform-value (:db/tupleTypes attr-schema) v)))
                  (log/raise (str "Cannot store heterogeneous tuple: there is a mismatch between values " v " and their types " (:db/tupleTypes attr-schema))
                             {:error :transact/syntax, :tx-data op-vec}))))
    (when (and (:db/tupleAttrs attr-schema)
               (not (::internal (meta op-vec))))
      (log/raise "Can’t modify tuple attrs directly: " (named-op db op-vec)
                 {:error :transact/syntax, :tx-data op-vec}))
    ;; String-slot length cap (Datomic parity, default 256). Assert-only
    ;; (`:db/add` — never blocks retracting a pre-cap value). Structural checks
    ;; above run first.
    (when (= :db/add op)
      (when-let [limit (:max-tuple-string-length (dbi/-config db))]
        (when (pos? limit)
          (let [types (cond
                        (:db/tupleType attr-schema)  (repeat (count v) (:db/tupleType attr-schema))
                        (:db/tupleTypes attr-schema) (:db/tupleTypes attr-schema))]
            (doseq [[t slot] (map vector types v)]
              (when (and (= :db.type/string t) (string? slot) (> (count slot) limit))
                (log/raise "Tuple string slot for " a-ident " exceeds max length " limit " (was " (count slot) ")"
                           {:error :transact/max-length :attribute a-ident :length (count slot)
                            :limit limit :unit :chars :context op-vec})))))))))

(defn- whole-db
  "Everything `db` holds: what is current, and what was if it keeps history."
  [db]
  (if (dbi/-keep-history? db) (HistoricalDB. db (volatile! nil)) db))

(defn- purge-rows
  "Purging rewrites history, so leave the transaction as written. A cutoff
   purge must preserve a later live assertion of the same EAV."
  [report rows purge-current? #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (loop [r report remaining (seq rows)]
     (if-let [d (first remaining)]
       (let [db (:db-after r)
             #?@(:cljs [_ (when opts
                            (check-suspendable-attr! db (:a d) (:v d))
                            (when (ds/secondary-index-attr? (dbu/attr-ident db (:a d)))
                              (unsupported! :secondary-index)))])
             after (pa/await (with-temporal-datom db d purge-current? #?@(:cljs [opts])))]
         (recur (assoc r ::as-written true :db-after after) (next remaining)))
       r))))

(defn- purge-index [db temporal? #?@(:cljs [opts])]
  ;; Same-tx adds and retracts differ only in polarity. Preserve both
  ;; through the set difference and the subsequent history removal.
  (let [empty-index (sorted-set-by dd/cmp-temporal-datoms-eavt-quick)]
    (cond
      #?@(:cljs [opts (async
                       (let [tree (if temporal? (:temporal-eavt db) (:eavt db))
                             rows (pa/await (di/-slice tree (datom e0 nil nil tx0)
                                                       (datom emax nil nil txmax) :eavt opts))]
                         (pa/await (ps/into empty-index rows))))])
      :else (into empty-index (if temporal?
                                (dbs/search-temporal-indices db nil)
                                (dbs/search-current-indices db nil))))))

(defn- purge-before [db report before-date #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [past (pa/await (purge-index db true #?@(:cljs [opts])))
         live (pa/await (purge-index db false #?@(:cljs [opts])))
         candidates (clojure.set/difference past live)
         before? (fn [^Datom d] (bp/date-before? (.-v d) before-date))
         txs (cond
               #?@(:cljs [opts (pa/await (db/matching-txs db candidates before? opts))])
               :else (dbu/filter-txInstant candidates before? db))
         rows (into [] (filter #(contains? txs (datom-tx %))) candidates)]
     ;; A historical link confers no ownership of the child today.
     [(pa/await (purge-rows report rows false #?@(:cljs [opts]))) []])))

(defn- purge-composites
  "Erase every derived occurrence of a purged value, then let the ordinary
   tuple flush rebuild surviving owners. Source history may already be gone
   (e.g. :db/noHistory), so an entity purge must inspect the ref-bearing
   composites themselves, including references from former owners."
  [report [e a v] #?@(:cljs [opts])]
  (let [db (:db-after report)
        entity? (nil? a)
        attrs (if entity? (dbi/-attrs-by db :db.type/ref) [a])
        slots (reduce (fn [m attr]
                        (reduce-kv (fn [m tuple i] (update m tuple (fnil conj []) i))
                                   m (dbu/attr-props db attr :db/attrTuples))) {} attrs)
        target (if entity? e v)]
    (reduce-map-entries
     (fn [r tuple positions]
       (async+sync
        #?(:clj true :cljs (nil? opts))
        (let [current (:db-after r)
              history (whole-db current)
              key (dbu/attr-ref-or-ident current tuple)
              rows (pa/await (dbi/datoms history (if entity? :aevt :eavt)
                                         (if entity? [key] [e key]) #?@(:cljs [opts])))
              matches (filterv (fn [d]
                                 (some (fn [i]
                                         (let [slot (nth (:v d) i)]
                                           (and (some? slot) (or (nil? target) (zero? (value/compare-values target slot))))))
                                       positions)) rows)
              cleaned (pa/await (purge-rows r matches true #?@(:cljs [opts])))]
          ;; Datom equality ignores time and polarity. Coalesce owners in
          ;; the queue only after erasing every matching historical row.
          (reduce (fn [acc d] (assoc-in acc [::queued-tuples (:e d) tuple] ::rebuild))
                  cleaned matches))))
     report slots #?@(:cljs [opts]))))

(defn- purge [db report [op eid attr value :as op-vec] #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (when (and (= :db.history.purge/before op) (not (dbi/-keep-history? db)))
     (log/raise "Purging history is only available in temporal databases."
                {:error :transact/purge :operation op :tx-data op-vec}))
   (let [history (whole-db db)
         ;; For the commit: what is erased here may still be in recent commit records.
         report (update report :db-after delta/erased)]
     (if (= :db.history.purge/before op)
       (pa/await (purge-before db report eid #?@(:cljs [opts])))
       (if-some [e (pa/await (dbu/entid history eid #?@(:cljs [nil opts])))]
         (let [entity? (= :db.purge/entity op)
               single? (= :db/purge op)
               a (when-not entity? (dbu/normalize-and-validate-attr attr op-vec db))
               pattern (cond
                         entity? [e]
                         single? [e a (if (dbu/entity-valued? history a)
                                        (pa/await (dbu/entid-strict history value #?@(:cljs [nil opts])))
                                        value)]
                         :else [e a])
               outgoing (pa/await (removal-datoms history pattern #?@(:cljs [opts])))
               incoming (when entity? (pa/await (incoming-refs history e #?@(:cljs [opts]))))]
           (let [r (pa/await (purge-rows report (concat outgoing incoming) true #?@(:cljs [opts])))]
             [(if (seq (dbi/-attrs-by db :db/attrTuples))
                (pa/await (purge-composites r pattern #?@(:cljs [opts])))
                r)
              (if single? [] (purge-components history outgoing))]))
         (log/raise "Can't find entity with ID " eid " to be purged"
                    {:error :transact/purge :operation op :tx-data op-vec}))))))

(defn- ensure-attrs [report [op e a v :as op-vec] #?@(:cljs [opts])]
  ;; Read the final entity, including values inherited from the old basis.
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [db (:db-after report)
         eid (pa/await (dbu/entid-strict db e #?@(:cljs [nil opts])))
         rows (pa/await (dbi/datoms db :eavt [eid] #?@(:cljs [opts])))
         present (into #{} (map (fn [^Datom d] (dbu/attr-ident db (.-a d)))) rows)
         missing (clojure.set/difference (set v) present)]
     (if (empty? missing)
       [report []]
       (log/raise "Entity " e " missing attributes " missing " of spec " a
                  {:error :transact/ensure :operation op :tx-data op-vec
                   :asserting-datoms rows})))))

(defn- apply-other-op [db report [op e a :as op-vec] #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (if (= op :db.ensure/preds)
     (do
       #?(:cljs (when opts (unsupported! :db.ensure/preds)))
       (let [preds (assert-preds (:db-after report) op-vec)]
         (when (seq preds)
           (log/raise "Entity " e " failed predicates " preds " of spec " a
                      {:error :transact/ensure :operation op :tx-data op-vec}))
         [report []]))
     (let [[f args]
           (case op
             :db.fn/call [e (nnext op-vec)]
             :db.fn/call-with-tempids [e (cons (:tempids report) (nnext op-vec))]
             (if (and (keyword? op) (not (builtin-op? op)))
               (if-some [ident (pa/await (dbu/entid db op #?@(:cljs [nil opts])))]
                 (let [f (pa/await (first-attribute-value db ident (dbu/attr-ref-or-ident db :db/fn) #?@(:cljs [opts])))]
                   (when-not (fn? f)
                     (log/raise "Entity " op " expected to have :db/fn attribute with fn? value"
                                {:error :transact/syntax :operation :db.fn/call :tx-data op-vec}))
                   [f (next op-vec)])
                 (log/raise "Can’t find entity for transaction fn " op
                            {:error :transact/syntax :operation :db.fn/call :tx-data op-vec}))
               (log/raise "Unknown operation at " op-vec ", expected " (str/join "," builtin-op?)
                          " or an ident corresponding to an installed transaction function"
                          {:error :transact/syntax :operation op :tx-data op-vec})))
           tx-data #?(:clj (apply f db args)
                      :cljs (pa/await (txf/invoke f (cons db args) opts)))]
       [(with-schema-tempids report tx-data)
        (if (and (seq tx-data) (seq (dbi/-attrs-by db :db.type/tuple)))
                 ;; Preserve the existing single tuple flush for grouped
                 ;; callback edits. Only purges bypass ordinary tuple writes
                 ;; and require a boundary around their component cascade.
          (mapcat (fn [item]
                    (if (and (sequential? item)
                             (#{:db/purge :db.purge/entity :db.purge/attribute} (first item)))
                      [::flush-tuples item ::flush-tuples]
                      [item])) tx-data)
          tx-data)]))))

(defn- with-present-names
  "The entity map `entity` with an attribute that it has under an earlier name
   under its present one."
  [db entity]
  (if (dbi/-renamed? db)
    (reduce-kv (fn [m k _]
                 (if (or (contains? (dbi/-schema db) k) (not (keyword? k)) (= :db/id k))
                   m
                   (let [k' (if (dbu/reverse-ref? k)
                              (dbu/reverse-ref (dbi/current-ident db (dbu/reverse-ref k)))
                              (dbi/current-ident db k))]
                     (cond
                       (= k k') m
                       (contains? m k') (log/raise (str k " is an earlier name of " k' ", and the entity map has both.")
                                                   {:error :transact/syntax :attribute k' :context entity})
                       :else (-> m (dissoc k) (assoc k' (get m k)))))))
               entity entity)
    entity))

(defn- renamed-definition-ops [db ident renamed]
  (mapcat (fn [[id {:db/keys [tupleAttrs] :db.entity/keys [attrs]}]]
            (cond-> []
              (some #{ident} tupleAttrs)
              (conj [:db/add id :db/tupleAttrs (mapv #(if (= ident %) renamed %) tupleAttrs)])
              (some #{ident} attrs)
              (conj [:db/retract id :db.entity/attrs ident] [:db/add id :db.entity/attrs renamed])))
          (definitions-naming db ident)))

(defn- naming-ops
  "What follows when an operation, which led from `before` to `after`, gave an
   entity another name: the operations that take the new name from the entity
   that had it earlier, record the previous one, and rename the attribute in the
   composite tuples and entity specs that name it."
  [before after #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [db (:db-after after)
         named (:ref-ident-map db)]
     (when-not (identical? (:ref-ident-map (:db-after before)) named)
       (loop [ops []
              ids (distinct (keep (fn [^Datom d]
                                    (when (and (datom-added d) (= :db/ident (dbi/-ident-for db (.-a d))))
                                      (.-e d)))
                                  (subvec (:tx-data after) (count (:tx-data before)))))]
         (if-let [e (first ids)]
           (let [ident    (get named e)
                 start    (:db-before after)
                 ;; a name retracted earlier in the transaction was given up for this one
                 previous (or (get (:ref-ident-map (:db-after before)) e) (get (:ref-ident-map start) e))
                 holder   (ident-owner start ident)
                 free     (fn [^Datom f] [:db/retract (.-e f) :db/formerIdents (.-v f)])
                 taken    (when (contains? (:ident-ref-map (:db-after before)) ident)
                            (pa/await (dbi/datoms db :avet [:db/formerIdents ident] #?@(:cljs [opts]))))
                 passed-on (when (and previous (not= previous ident) (nil? (ident-owner db previous)))
                             (pa/await (dbi/datoms db :avet [:db/formerIdents previous] #?@(:cljs [opts]))))]
             (when-let [[id] (and holder (not= e holder) (first (definitions-naming db ident)))]
               (log/raise (str "Cannot give the name " ident " to another attribute in the transaction that takes it from entity "
                               holder ": " (get named id id) " refers to that by this name. Use two transactions.")
                          {:error :transact/schema :attribute ident :entity-id holder :tuple (get named id id)}))
             (recur (cond-> (into ops (map free) taken)
                      (and previous (not= previous ident))
                      (into (concat (map free passed-on)
                                    (renamed-definition-ops db previous ident)
                                    (when-not (ident-owner db previous)
                                      [[:db/add e :db/formerIdents previous]]))))
                    (next ids)))
           ops))))))

(defn- given-up-names
  "At the end of a transaction: an entity whose name was retracted and that got no
   other gives up its earlier names as well."
  [{:keys [db-before db-after]}]
  (when-not (identical? (:ref-ident-map db-before) (:ref-ident-map db-after))
    (for [[id _] (dbi/-schema db-after)
          :when (and (number? id) (not (contains? (:ref-ident-map db-after) id)))
          ident (:db/formerIdents (own-properties db-after id))]
      [:db/retract id :db/formerIdents ident])))

(defn apply-db-op
  #?(:cljs ([db report op-vec] (apply-db-op db report op-vec nil)))
  ([db report op-vec #?@(:cljs [opts])]
   (let [op (first op-vec)
        ;; The resolved datom delta intentionally cannot represent operations
        ;; such as purge, which remove history without asserting retractions.
        ;; Preserve the operation kinds actually interpreted by the transactor
        ;; so writer-side transaction predicates can distinguish an ordinary
        ;; delta-local write from one that requires a wider snapshot audit.
        ;; Recording happens here (rather than at API input) so operations
        ;; returned by transaction functions are included as well.
         report (update report :datahike/tx-ops (fnil conj #{}) op)]
     (case op
       :db/add (async+sync
                #?(:clj true :cljs (nil? opts))
                ;; Only an ordinary addition to inline primary trees can skip
                ;; suspension. The surrounding attempt still awaits callbacks,
                ;; validates the report and stages writes exactly once.
                [(if #?(:clj false
                        :cljs (and (::resident? opts)
                                   (let [ident (dbu/attr-ident db (nth op-vec 2 nil))]
                                     (and (keyword? ident) (not (system-ident? ident))
                                          (not (dbu/secondary-only? db ident))))))
                   (transact-add report op-vec)
                   (pa/await (transact-add report op-vec #?@(:cljs [opts])))) []])
       (:db.fn/cas :db/cas) (compare-and-swap db report op-vec #?@(:cljs [opts]))
       (:db/retract :db.fn/retractAttribute) (retract-attribute db report op-vec #?@(:cljs [opts]))
       (:db/retractEntity :db.fn/retractEntity) (retract-entity db report op-vec #?@(:cljs [opts]))
       (:db/purge :db.purge/attribute :db.purge/entity :db.history.purge/before)
       (purge db report op-vec #?@(:cljs [opts]))
       :db.ensure/attrs (ensure-attrs report op-vec #?@(:cljs [opts]))
       (apply-other-op db report op-vec #?@(:cljs [opts]))))))

(defn- validate-cross-tx-vt-windows!
  "Cross-tx vf<vt guard. For each tx-entity that received a
   :db.valid/from or :db.valid/to write in this tx (see
   `transact-add` ::pending-vt-validation queue), look up the
   resulting (vf, vt) pair on db-after and raise if vf >= vt.

   Single EAVT seek per affected tx-entity (3 datoms returned —
   txInstant + vf + vt). No-op when no such writes occurred (the
   ::pending-vt-validation set is absent).

   Mirrors the pre-loop guard at the top of `transact-tx-data` which
   checks the *current* tx's :tx-meta; this check also covers explicit edits.

   Throws `:transact/invalid-valid-times-cross-tx` on first violation."
  [{:keys [db-after] :as report} #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (when-let [pending (::pending-vt-validation report)]
     (let [vf-a (dbi/-ref-for db-after :db.valid/from)
           vt-a (dbi/-ref-for db-after :db.valid/to)
           sc (dbi/-search-context db-after)
           #?@(:cljs [sc (cond-> sc opts (assoc ::dbi/read-opts opts))])]
       (doseq [tx-eid pending]
         (let [datoms (pa/await (dbi/-datoms db-after :eavt [tx-eid] sc))
               vf (some (fn [^Datom d] (when (= vf-a (.-a d)) (.-v d))) datoms)
               vt (some (fn [^Datom d] (when (= vt-a (.-a d)) (.-v d))) datoms)]
           (when (and vf vt (not (bp/date-before? vf vt)))
             (log/raise (str "Invalid cross-tx valid-time window: tx-entity "
                             tx-eid " would have :db.valid/from >= :db.valid/to "
                             "(from=" vf ", to=" vt ") after this commit")
                        {:error :transact/invalid-valid-times-cross-tx
                         :tx-eid tx-eid
                         :db.valid/from vf
                         :db.valid/to vt}))))))))

(defn- schema-slice
  "Scan a physical attribute in the evolving transaction without caching
   transient data. A dropped attribute may only have its numeric key left."
  [db ident tree order #?@(:cljs [opts])]
  (let [a (get (:ident-ref-map db) ident ident)]
    (di/-slice (get db tree) (datom e0 a nil tx0) (datom emax a nil txmax)
               order #?@(:cljs [(or opts {:sync? true})]))))

(defn- schema-attr-current-datoms [db ident #?@(:cljs [opts])]
  (schema-slice db ident :aevt :aevt #?@(:cljs [opts])))

(defn- schema-attr-history-datoms [db ident #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (when (dbi/-keep-history? db)
     (pa/await (schema-slice db ident :temporal-aevt :aevt #?@(:cljs [opts]))))))

(defn- schema-data?
  "Stop at the first matching row. Inspect history only if requested and
   the current slice was empty."
  [db ident history? #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (or (pa/await (first-row (schema-attr-current-datoms db ident #?@(:cljs [opts])) #?@(:cljs [opts])))
       (and history?
            (pa/await (first-row (schema-attr-history-datoms db ident #?@(:cljs [opts])) #?@(:cljs [opts])))))))

(defn- reduce-schema-rows
  "Both the cursor and an index update can suspend. Finish the update
   before pulling the next row. The direct path keeps ordinary reduce."
  [step init rows #?@(:cljs [opts])]
  #?(:clj (reduce step init rows)
     :cljs
     (if opts
       (async
        (loop [acc init cursor rows]
          (if-let [[d tail] (pa/await (ps/anext cursor))]
            (let [result (pa/await (step acc d))]
              (if (reduced? result) @result (recur result tail)))
            acc)))
       (reduce step init rows))))

(defn- multi-valued-entity
  "In AEVT order duplicate entities are adjacent. Stop at the first pair."
  [db ident #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [rows (pa/await (schema-attr-current-datoms db ident #?@(:cljs [opts])))
         result (pa/await
                 (reduce-schema-rows
                  (fn [^Datom previous ^Datom d]
                    (async+sync
                     #?(:clj true :cljs (nil? opts))
                     (if (and previous (= (.-e d) (.-e previous)))
                       (reduced (.-e d))
                       d)))
                  nil rows #?@(:cljs [opts])))]
     (when (number? result) result))))

(defn- untyped-datom
  "A datom of the attribute whose value is not what an attribute of
   `value-type` stores, or nil. Only what is current counts, so a user can convert
   the values and then declare the type. Except for a type whose values name
   other things: an import or a garbage collector goes by it in the past too.

   `before` is the database at the start of the transaction. An id that was not
   allocated then can be that of an entity which the transaction creates."
  [before db ident value-type #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [a-ident (dbu/attr-ident db ident)
         slots (mids/tuple-ref-slots (dbi/-schema db) a-ident)
         step (fn [_ ^Datom d]
                (async+sync
                 #?(:clj true :cljs (nil? opts))
                 (let [v (.-v d)
                       stored (ds/suiting-form (dbi/-schema db) a-ident v)
                       known? (let [counted (if (<= (datom-tx d) (long (:max-tx before))) before db)]
                                (fn [id] (and (ids/passed? counted id) (not (reserved-id? db id false)))))]
                   (when-not (and (some? stored) (value/same? stored v) (value/written-alike? stored v)
                                  (or (not= :db.type/ref value-type) (known? v))
                                  (or (nil? slots) (every? known? (mids/tuple-refs slots v))))
                     (reduced d)))))]
     (or (pa/await (reduce-schema-rows step nil (pa/await (schema-attr-current-datoms db ident #?@(:cljs [opts])))
                                       #?@(:cljs [opts])))
         (when (or (#{:db.type/ref :db.type/tuple} value-type) (ds/key-bearing-value-types value-type))
           (pa/await (reduce-schema-rows step nil (pa/await (schema-attr-history-datoms db ident #?@(:cljs [opts])))
                                         #?@(:cljs [opts]))))))))

(defn- underived-datom
  "A current datom of the composite tuple `ident` whose value is not that of its
   `components`, or nil."
  [db ident components #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [ids (mapv #(get (:ident-ref-map db) %) components)]
     (pa/await
      (reduce-schema-rows
       (fn [_ ^Datom d]
         (async+sync
          #?(:clj true :cljs (nil? opts))
          (loop [[a & more :as left] ids, derived []]
            (if (seq left)
              (let [^Datom component (when a (pa/await (first-eav db (.-e d) a nil #?@(:cljs [opts]))))]
                (recur more (conj derived (when component (.-v component)))))
              (when-not (value/same? derived (.-v d)) (reduced d))))))
       nil (pa/await (schema-attr-current-datoms db ident #?@(:cljs [opts]))) #?@(:cljs [opts]))))))

(defn- validate-unique-avet!
  "Compare adjacent current values in the completed AVET, retaining a
   single previous datom. Historical repetitions are allowed."
  [db ident #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [rows (pa/await (schema-slice db ident :avet :avet #?@(:cljs [opts])))]
     (pa/await
      (reduce-schema-rows
       (fn [^Datom previous ^Datom current]
         (async+sync
          #?(:clj true :cljs (nil? opts))
          (when (and previous
                     (zero? (value/compare-values (.-v previous) (.-v current))))
            (log/raise (str "Cannot add :db/unique to " ident
                            ": existing duplicate value " (.-v current))
                       {:error :transact/schema :attribute ident :value (.-v current)}))
          current))
       nil rows #?@(:cljs [opts])))
     nil)))

(defn- backfill-attribute [db ident #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [current (pa/await (schema-attr-current-datoms db ident #?@(:cljs [opts])))
         db (pa/await
             (reduce-schema-rows
              (fn [db d]
                (async+sync
                 #?(:clj true :cljs (nil? opts))
                 (-> db
                     (write-index :avet di/-insert opts d :avet (:op-count db))
                     (update :op-count inc))))
              db current #?@(:cljs [opts])))
         history (pa/await (schema-attr-history-datoms db ident #?@(:cljs [opts])))]
     (pa/await
      (reduce-schema-rows
       (fn [db d]
         (async+sync
          #?(:clj true :cljs (nil? opts))
          (-> db
              (write-index :temporal-avet di/-temporal-insert opts d :avet (:op-count db))
              (update :op-count inc))))
       db history #?@(:cljs [opts]))))))

(defn- clear-current-avet
  "Take every datom of an attribute out of the current AVET. What the attribute
   holds is read from AEVT, which this does not change. The transaction can have
   written values after it turned the index off, so AVET can still hold what they
   replaced: that is read from AVET itself, and is as much as the transaction wrote."
  [db ident #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [remove-row (fn [db d]
                      (async+sync
                       #?(:clj true :cljs (nil? opts))
                       (-> db
                           (write-index :avet di/-remove opts d :avet (:op-count db))
                           (update :op-count inc))))
         current (pa/await (schema-attr-current-datoms db ident #?@(:cljs [opts])))
         db (pa/await (reduce-schema-rows remove-row db current #?@(:cljs [opts])))
         rest-rows (pa/await (schema-slice db ident :avet :avet #?@(:cljs [opts])))
         replaced (pa/await (reduce-schema-rows
                             (fn [acc d] (async+sync #?(:clj true :cljs (nil? opts)) (conj acc d)))
                             [] rest-rows #?@(:cljs [opts])))]
     (loop [db db replaced (seq replaced)]
       (if replaced
         (recur (pa/await (remove-row db (first replaced))) (next replaced))
         db)))))

(defn- sync-new-attribute-index
  ;; An attribute declared in this transaction has no entry in the
  ;; schema against which end-of-transaction migrations are compared.
  ;; Earlier operations may already have written its values. Maintain the
  ;; index at the schema operation so subsequent transaction functions and
  ;; lookup refs see exactly the same rows as an attribute scan.
  [{:keys [db-before db-after] :as report} prior-db eid #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [ident (get (:schema db-after) eid)]
     (if (and (keyword? ident) (nil? (get (:ref-ident-map db-before) eid)))
       (let [;; A rename keeps the physical index key, the attribute's id. Compare against its previous name.
             prior-ident (get (:schema prior-db) eid ident)
             was-indexed? (dbu/indexing? prior-db prior-ident)
             indexed? (dbu/indexing? db-after ident)]
         (cond-> report
           (and indexed? (not was-indexed?))
           (assoc :db-after (pa/await (backfill-attribute db-after ident #?@(:cljs [opts]))))

           (and was-indexed? (not indexed?))
           (assoc :db-after (pa/await (clear-current-avet db-after ident #?@(:cljs [opts]))))

           ;; Only a late unique declaration with preceding values needs
           ;; final validation. Declarations before their data use normal
           ;; per-write uniqueness checks.
           (and (get-in db-after [:schema ident :db/unique])
                (not (get-in prior-db [:schema prior-ident :db/unique]))
                (pa/await (schema-data? db-after ident false #?@(:cljs [opts]))))
           (update ::new-unique-checks (fnil conj #{}) eid)))
       ;; an attribute from before this transaction: its index is settled at the
       ;; end, which needs to know that writes may have passed it by
       (let [prior-ident (get (:schema prior-db) eid)]
         (cond-> report
           (and (keyword? ident) (keyword? prior-ident)
                (dbu/indexing? prior-db prior-ident) (not (dbu/indexing? db-after ident)))
           (update ::unindexed (fnil conj #{}) eid)))))))

(defn- follow-index-setting
  "Migration replay: after a `:db/index`, `:db/unique` or `:db/valueType` datom
   on attribute entity `e`, bring AVET in line with whether that attribute is
   indexed now. `db-before` is the database before that datom.

   An ordinary transaction does this once, at its end, by comparing the schema
   before and after (`backfill-enabled-indices`, `remove-disabled-indices`). A
   replay did not do it at all: an attribute indexed after it had data came
   out of a restore with an empty AVET, and one that stopped being indexed
   kept its entries. A replay batch holds many transactions, so an attribute
   can be installed, written and then indexed inside one batch; comparing the
   batch's two ends would miss that, hence datom by datom.

   `:db/valueType` because a ref attribute is indexed whatever `:db/index`
   says. An entity with no ident yet (its `:db/ident` comes later in the
   transaction) is a new attribute with no data to sweep. An attribute created
   within the same replay batch is also handled by `sync-new-attribute-index`;
   backfilling twice is an idempotent upsert. Its deferred uniqueness check
   runs only at the end of an ordinary transaction, so the replay checks here."
  [db-after db-before e]
  (let [ident (let [x (get (dbi/-schema db-after) e)] (when (keyword? x) x))
        has? (fn [db prop] (contains? (dbi/-attrs-by db prop) ident))]
    (if (nil? ident)
      db-after
      (let [was (has? db-before :db/index)
            is  (has? db-after :db/index)
            db  (cond
                  (= was is) db-after
                  is  (backfill-attribute db-after e #?@(:cljs [nil]))
                  :else (clear-current-avet db-after e #?@(:cljs [nil])))]
        ;; as `backfill-enabled-indices` does: values written before the
        ;; attribute became unique must be unique now
        (when (and (has? db :db/unique) (not (has? db-before :db/unique)))
          (validate-unique-avet! db ident #?@(:cljs [nil])))
        db))))

(defn- schema-transitions
  "Compare named schema entries by the key their datoms actually store. A
   rename keeps that key, while reusing a retired name
   for another entity creates an independent attribute."
  [{:keys [db-before db-after] :as report}]
  (let [before (dbi/-schema db-before)
        after (dbi/-schema db-after)]
    (when-not (identical? before after)
      (let [physical-key (fn [db other ident]
                           (or (get (:ident-ref-map db) ident) (get (:ident-ref-map other) ident) ident))
            ident-at (fn [db other attr-key]
                       (if (number? attr-key)
                         (or (get (:ref-ident-map db) attr-key)
                             (let [ident (get (:ref-ident-map other) attr-key)]
                               (when (nil? (get (:ident-ref-map db) ident)) ident)))
                         attr-key))
            add-changed (fn [acc db other]
                          (let [other-schema (dbi/-schema other)
                                owners (:ident-ref-map db)
                                other-owners (:ident-ref-map other)]
                            (reduce-kv (fn [acc ident entry]
                                         (if (and (keyword? ident)
                                                  (or (not (identical? entry (get other-schema ident)))
                                                      (and (not (identical? owners other-owners))
                                                           (not= (get owners ident) (get other-owners ident)))))
                                           (conj acc (physical-key db other ident))
                                           acc))
                                       acc (dbi/-schema db))))]
        (for [k (-> (into (or (::new-unique-checks report) #{}) (::unindexed report))
                    (add-changed db-before db-after)
                    (add-changed db-after db-before))
              :let [old-ident (ident-at db-before db-after k)
                    new-ident (ident-at db-after db-before k)
                    old (get before old-ident)
                    new (get after new-ident)]
              :when (or (not (identical? old new)) (contains? (::new-unique-checks report) k))]
          [(if new new-ident old-ident) k old new])))))

(defn- indexed-entry? [entry]
  (or (:db/index entry) (:db/unique entry) (= :db.type/ref (:db/valueType entry))))

(defn- backfill-enabled-indices
  "Index-backfill migration: for every attribute whose :db/index or
   :db/unique was ENABLED by this transaction (assess-schema-transition's
   :index-backfill / :unique-backfill data checks), populate AVET (and
   :temporal-avet on history dbs) with the attribute's pre-existing
   datoms, then verify current value uniqueness when :db/unique was added.
   Runs on the still-transient :db-after right before it is made
   persistent — the same discipline as finalize-secondary-indices.

   Datoms co-transacted after the schema datom in the same transaction
   were already AVET-inserted by with-datom (rschema updates mid-tx);
   re-inserting an identical datom is an idempotent upsert in the index
   implementations, so the backfill can sweep the full :aevt slice
   without tracking which datoms arrived when."
  [report prepared transitions #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [;; its index went and came back in this transaction
         again? (fn [k old] (and (indexed-entry? old) (contains? (::unindexed report) k)))]
     (loop [report report pending (seq transitions)]
       (if-let [[ident k old new] (first pending)]
         (if (and (indexed-entry? new)
                  (or (again? k old)
                      (and old (or (not (indexed-entry? old))
                                   (and (:db/unique new) (not (:db/unique old)))))
                      (and (:db/unique new) (contains? (::new-unique-checks report) k)))
                  #?(:clj (not (admission/covers? prepared ident old new)) :cljs true))
           (let [db (:db-after report)
                 db (if (again? k old)
                      (pa/await (clear-current-avet db k #?@(:cljs [opts])))
                      db)
                 db (if (and old (or (not (indexed-entry? old)) (again? k old)))
                      (pa/await (backfill-attribute db k #?@(:cljs [opts])))
                      db)]
             (when (:db/unique new)
               (pa/await (validate-unique-avet! db ident #?@(:cljs [opts]))))
             (recur (assoc report :db-after db) (next pending)))
           (recur report (next pending)))
         report)))))

(defn- remove-disabled-indices
  "Remove current AVET entries when an attribute stops being indexed.

   This is the inverse of `backfill-enabled-indices` and runs at the same
   end-of-transaction chokepoint. Doing the complete AEVT→AVET sweep after all
   datoms and schema changes have settled makes the result independent of
   transaction order: no stale entry can survive merely because `with-datom`
   observed the new, non-indexing schema before a later retraction.

   Temporal AVET is deliberately retained. Historical database roots already
   name their immutable trees, while a history-enabled current root may still
   need the old entries to answer an as-of view whose schema had the index.
   Re-enabling performs the existing full current+history backfill."
  [report transitions #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (loop [report report pending (seq transitions)]
     (if-let [[_ k old new] (first pending)]
       (recur (if (and (indexed-entry? old) (not (indexed-entry? new)))
                (assoc report :db-after (pa/await (clear-current-avet (:db-after report) k #?@(:cljs [opts]))))
                report)
              (next pending))
       report))))

(defn- definition-before
  "The schema entry `entry` from `before` with the names that attributes have in
   `after`: a renamed component does not change a composite."
  [before after entry]
  (cond-> entry
    (:db/tupleAttrs entry)
    (update :db/tupleAttrs
            (partial mapv (fn [n] (get (:ref-ident-map after) (get (:ident-ref-map before) n) n))))))

(defn- validate-name-references!
  "Schema-only checks for consumers of attribute names."
  [db-before db-after old-rim new-rim]
  ;; A composite names its components in :db/tupleAttrs and derives its value
  ;; through those names. A rename renames the component there as well. One
  ;; that only gives up its name would leave the composite underived.
  (doseq [id (keys (dbi/-schema db-before))
          :when (number? id)
          :let [now (own-properties db-after id)]
          ;; dropped with its components is fine
          :when (some? now)
          n (:db/tupleAttrs (own-properties db-before id))
          :let [holder (ident-owner db-before n), renamed (get new-rim holder)]
          :when (and holder (not= n renamed)
                     (not (some #{renamed} (:db/tupleAttrs now))))]
    (log/raise (str "Cannot " (if renamed (str "rename " n " to " renamed) (str "retract the ident " n))
                    ": composite tuple " (get new-rim id id) " names it in :db/tupleAttrs, which cannot change.")
               {:error :transact/schema :attribute n :new-attribute renamed
                :tuple (get new-rim id id) :entity-id holder}))
  ;; A rename preserves the attribute's declaration, including its index.
  (doseq [[e new-ident] new-rim]
    (let [old-ident (get old-rim e)]
      (when (and old-ident (not= old-ident new-ident))
        ;; The rows of a secondary index are stored under the name.
        (when-let [index (some (fn [[k m]]
                                 (when (and (keyword? k) (map? m)
                                            (not= :disabled (:db.secondary/status m))
                                            (some #{old-ident} (:db.secondary/attrs m)))
                                   k))
                               (dbi/-schema db-after))]
          (log/raise (str "Cannot rename " old-ident " to " new-ident ": the secondary index " index
                          " covers it by name. Remove the index first and declare it again"
                          " with the new name.")
                     {:error :transact/schema :attribute old-ident
                      :new-attribute new-ident :index index}))
        (let [declaration #(dissoc % :db/ident :db/formerIdents :db.entity/attrs)
              old-entry (get (dbi/-schema db-before) old-ident)
              new-entry (get (dbi/-schema db-after) new-ident)]
          (when (and (map? old-entry) (map? new-entry)
                     (not= (declaration (definition-before db-before db-after old-entry)) (declaration new-entry)))
            (log/raise (str "Cannot rename " old-ident " to " new-ident
                            " and change its schema in the same transaction."
                            " Rename it in one transaction and change it in another.")
                       {:error :transact/schema :attribute old-ident
                        :new-attribute new-ident :entity-id e})))))))

(defn- validate-ident-renames!
  "Protect consumers that refer to an attribute by name. The data of a renamed
   attribute follows it, as a datom holds the attribute's id.

   Not part of `update-schema`: an import replays recorded transactions, whose
   renames were checked when they were made."
  [{:keys [db-before db-after]}]
  (let [old-rim (:ref-ident-map db-before)
        new-rim (:ref-ident-map db-after)]
    (when-not (identical? old-rim new-rim)
      (validate-name-references! db-before db-after old-rim new-rim))))

(defn- validate-attribute-references!
  "What the definition of a composite tuple, an entity spec or a secondary index
   says about attributes, if it is new."
  [db-after new-schema ident old-entry new-entry]
  (doseq [k [:db/tupleAttrs :db.entity/attrs :db.secondary/attrs]
          :when (not= (get old-entry k) (get new-entry k))
          n (get new-entry k)
          :let [current (dbi/current-ident db-after n)]
          :when (not= n current)]
    (log/raise (str k " of " ident " references " n ", an earlier name of " current ". Name it " current ".")
               {:error :transact/schema :attribute ident :tuple-attr n
                :current current}))
  ;; Composite tuple definitions: an UNDECLARED referenced
  ;; attribute is supported (its slot stays nil until declared
  ;; and asserted), but a reference to an attribute DEFINED as
  ;; cardinality-many or as a tuple itself can never index
  ;; soundly.
  (when-let [tuple-attrs (and new-entry
                              (not= (:db/tupleAttrs old-entry)
                                    (:db/tupleAttrs new-entry))
                              (:db/tupleAttrs new-entry))]
    (doseq [ta tuple-attrs]
      (let [entry (get new-schema ta)]
        (when (map? entry)
          (when (= :db.cardinality/many (:db/cardinality entry))
            (log/raise (str ":db/tupleAttrs of " ident " references " ta
                            ", which must not have :db.cardinality/many.")
                       {:error :transact/schema :attribute ident :tuple-attr ta}))
          (when (= :db.type/tuple (:db/valueType entry))
            (log/raise (str ":db/tupleAttrs of " ident " references " ta
                            ", which is itself a tuple attribute.")
                       {:error :transact/schema :attribute ident :tuple-attr ta})))))))

(defn- validate-schema-changes!
  "End-of-transaction schema validation on the RESULTING state.

   Compares every changed schema entry of db-after against db-before via
   ds/assess-schema-transition and runs the data checks it requests. Runs at
   the same deferred chokepoint as validate-cross-tx-vt-windows!, so it is
   uniform across the entity-map path, raw datom vectors, retracts, partial
   updates and any datom order — check-schema-update (entity-map path only)
   remains as an early, friendlier error for the common case, but this is the
   guard that actually holds. Costs nothing when the transaction touched no
   schema (identical? short-circuit).

   Check surviving current and historical data before dropping or changing
   an attribute. Narrowing cardinality requires at most one current value
   per entity. On a used attribute, indexing and uniqueness require backfill
   admission. Uniqueness is checked after the new AVET is complete."
  [{:keys [db-before db-after] :as report} tx-options prepared transitions #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [old-schema (dbi/-schema db-before)
         new-schema (dbi/-schema db-after)]
     (when-not (identical? old-schema new-schema)
       ;; Dropping an attribute entity that still has datoms would orphan its
       ;; data (#532), including when a new entity takes over its former name.
       (let [after-rim (:ref-ident-map db-after)]
         (doseq [[id old-ident] (concat (:ref-ident-map db-before) (::named report))]
           (when (and (not (contains? after-rim id))
                      (pa/await (schema-data? db-after id true #?@(:cljs [opts]))))
             (log/raise (str "Cannot remove the attribute " old-ident " (entity " id
                             "): it has existing (or history) datoms, which would be"
                             " left without an attribute. Migrate the data to a new"
                             " attribute instead.")
                        {:error :transact/schema :attribute old-ident :entity-id id}))))
       (let [closed? (not (dbu/open? db-after))]
         (doseq [[ident k old-entry new-entry] transitions
                 :let [old-entry (definition-before db-before db-after old-entry)]]
           (when (not= old-entry new-entry)
             (let [{:keys [invalid data-checks]}
                   (ds/assess-schema-transition old-entry new-entry closed?)]
               (when (seq invalid)
                 (log/raise (str "Invalid schema state for " ident " after transaction")
                            {:error :transact/schema :attribute ident
                             :invalid-updates invalid}))
               ;; "Used" is evaluated on the RESULTING state: retracting an
               ;; attribute's datoms and removing its schema entry in ONE
               ;; transaction is the legitimate drop-table pattern, so
               ;; datoms retracted by this very transaction must not block
               ;; it. History datoms still count (db-after's history
               ;; includes the just-retracted datoms), so history-keeping
               ;; databases keep their protection; and a valueType change
               ;; with surviving datoms is still rejected.
               (when (and (contains? data-checks :attr-used?)
                          (pa/await (schema-data? db-after k true #?@(:cljs [opts]))))
                 (log/raise (str "Schema change on " ident " requires the attribute to be unused,"
                                 " but it has existing (or history) datoms. Migrate the data to a"
                                 " new attribute instead.")
                            {:error :transact/schema :attribute ident
                             :old old-entry :new new-entry}))
               (when (contains? data-checks :typed?)
                 (when-let [^Datom d (and (:db/tupleAttrs new-entry)
                                          (pa/await (underived-datom db-after k (:db/tupleAttrs new-entry) #?@(:cljs [opts]))))]
                   (log/raise (str "Cannot declare " ident " as a composite tuple, whose values Datahike derives: entity "
                                   (.-e d) " has the value " (pr-str (.-v d)) ".")
                              {:error :transact/schema :attribute ident :entity-id (.-e d) :value (.-v d)}))
                 (when-let [^Datom d (pa/await (untyped-datom db-before db-after k (:db/valueType new-entry) #?@(:cljs [opts])))]
                   (log/raise (str "Cannot declare " ident " as " (:db/valueType new-entry) ": entity " (.-e d)
                                   " has the value " (pr-str (.-v d)) ".")
                              {:error :transact/schema :attribute ident :entity-id (.-e d) :value (.-v d)})))
               (when (contains? data-checks :single-valued?)
                 (when-let [e (pa/await (multi-valued-entity db-after k #?@(:cljs [opts])))]
                   (log/raise (str "Cannot narrow " ident " to :db.cardinality/one: entity " e
                                   " holds more than one value.")
                              {:error :transact/schema :attribute ident :entity-id e})))
               ;; Enabling :db/index or adding :db/unique on a USED attribute
               ;; requires the end-of-transaction AVET backfill migration,
               ;; which is opt-in: without :allow-index-backfill? true in the
               ;; database config the transition keeps its historical
               ;; rejection. An unused attribute needs no migration and is
               ;; accepted as before.
               (when (and (or (contains? data-checks :index-backfill)
                              (contains? data-checks :unique-backfill))
                          (not (or #?(:clj (admission/covers? prepared ident old-entry new-entry)
                                      :cljs false)
                                   (:allow-index-backfill? (dbi/-config db-after))
                                   (:allow-index-backfill? tx-options)))
                          (pa/await (schema-data? db-after k true #?@(:cljs [opts]))))
                 (log/raise (str "Schema change on " ident " enables indexing/uniqueness on a"
                                 " used attribute. Set :allow-index-backfill? true in the"
                                 " database config to run the backfill migration (Experimental),"
                                 " or migrate the data to a new attribute.")
                            {:error :transact/schema :attribute ident
                             :old old-entry :new new-entry}))
               (validate-attribute-references! db-after new-schema ident old-entry new-entry)))))))))

(defn validate-tx-options!
  "Validate transaction-local execution options. nil means no options. These
   are not transaction metadata and must never be persisted on the database."
  [tx-options]
  (when-not (or (nil? tx-options) (map? tx-options))
    (log/raise "Bad transaction options, expected a map or nil"
               {:error :transact/invalid-options :tx-options tx-options}))
  (when (map? tx-options)
    (when-let [unknown (seq (remove #{:allow-index-backfill? :track-dependencies} (keys tx-options)))]
      (log/raise "Unknown transaction options: " (vec unknown)
                 {:error :transact/invalid-options :unknown-options (vec unknown)}))
    (when (and (contains? tx-options :allow-index-backfill?)
               (not (boolean? (:allow-index-backfill? tx-options))))
      (log/raise ":allow-index-backfill? must be a boolean"
                 {:error :transact/invalid-options
                  :option :allow-index-backfill?
                  :value (:allow-index-backfill? tx-options)}))
    (when (contains? tx-options :track-dependencies)
      (tracking/validate-options! (:track-dependencies tx-options))))
  tx-options)

(defn- undeclared-attribute
  "An attribute that `x`, one piece of transaction data, asserts and `db` does
   not have. Names in the `db` namespaces are not for users."
  [db x]
  (let [undeclared (fn [a]
                     (when (and (keyword? a) (not (contains? (:ident-ref-map db) a)))
                       (let [a (if (dbu/reverse-ref? a) (dbu/reverse-ref a) a)]
                         (when-not (or (contains? (:ident-ref-map db) a) (ds/is-system-keyword? a))
                           a))))]
    (cond
      (map? x)        (some undeclared (keys x))
      (datom? x)      (when (datom-added x) (undeclared (:a x)))
      (sequential? x) (when (#{:db/add :db/cas :db.fn/cas} (first x)) (undeclared (nth x 2 nil))))))

(defn- check-explicit-id!
  "An id that the caller of the transaction gave to the entity of `x`. Checked
   before `x` installs an attribute, which could take that very id."
  [db x]
  (let [e (cond (map? x) (:db/id x), (datom? x) (:e x), :else (nth x 1))]
    (when (and (number? e) (pos? e))
      (check-id! db e (and (map? x) (boolean (some ds/is-system-keyword? (keys (dissoc x :db/id))))) x))))

(defn- install-attribute
  "Declare the attribute `ident` without properties, where attributes need no
   declaration. Its data refers to it by its id, like that of any other.
   Nothing the transaction wrote before depends on it, so its data is brought
   to its net effect (see `net-transaction`)."
  [report ident #?@(:cljs [opts])]
  (async+sync
   #?(:clj true :cljs (nil? opts))
   (let [id (or (get (::installed report) ident)           ;; before a retry
                (ids/next-schema-id (:db-after report)))
         installed (pa/await (transact-add (allocate-eid report id) [:db/add id :db/ident ident] #?@(:cljs [opts])))]
     (-> (dissoc installed ::schema-entities ::as-written)
         (merge (select-keys report [::schema-entities ::as-written]))
         (assoc-in [::installed ident] id)))))

(defn ^:no-doc transact-tx-data-internal
  #?(:cljs ([report es tx-options prepared]
            (transact-tx-data-internal report es tx-options prepared nil)))
  ([{:keys [db-before] :as initial-report} initial-es tx-options prepared #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (nil? opts))
    #?(:clj (when prepared (admission/check! prepared db-before initial-es))
       :cljs (when prepared (throw (ex-info "Prepared AVET admission requires the JVM." {}))))
    (validate-tx-options! tx-options)
    (when-not (or (nil? initial-es)
                  (sequential? initial-es))
      (log/raise "Bad transaction data " initial-es ", expected sequential collection"
                 {:error :transact/syntax, :tx-data initial-es}))
    (let [initial-report #?(:clj (if prepared
                                   (assoc initial-report :db-after (admission/prepare-db prepared db-before))
                                   initial-report)
                            :cljs initial-report)
          has-tuples? (seq (dbi/-attrs-by (:db-after initial-report) :db.type/tuple))
          initial-es' (if has-tuples?
                        (interleave initial-es (repeat ::flush-tuples))
                        initial-es)
          #?@(:cljs [stamp (pa/await (tx-instant db-before opts))])
          initial-report (-> initial-report
                             (update :tx-meta moments->instants)
                           ;; marked again by the caller when finished
                             (update :db-after db/without-snapshot)
                             ;; a retry has taken more already
                             (update-in [:db-after :max-t] max (:max-t (ids/begin-tx db-before)))
                             (with-schema-tempids initial-es)
                             (update :db-after tracking/enroll (:track-dependencies tx-options))
                             (update :datahike/tx-ops #(or % #{}))
                             (update :tx-meta
                                     #(merge {:db/txInstant  #?(:clj (next-tx-instant db-before) :cljs stamp)} %)))
        ;; Reject zero-width or reverse valid-time windows. A tx
        ;; with `:db.valid/from >= :db.valid/to` would produce a
        ;; tx-entity that no `d/valid-at` query can ever match
        ;; (the AVET predicate is `vf <= at < vt`, unsatisfiable
        ;; when from >= to) — a silent data-quality bug. Throw at
        ;; the transactor so it surfaces immediately.
          _ (let [tm (:tx-meta initial-report)
                  vf (:db.valid/from tm)
                  vt (:db.valid/to tm)]
              (when (and vf vt (not (bp/date-before? vf vt)))
                (log/raise (str "Invalid valid-time window: :db.valid/from "
                                "must be strictly before :db.valid/to "
                                "(got from=" vf ", to=" vt ")")
                           {:error :transact/invalid-valid-times
                            :db.valid/from vf
                            :db.valid/to vt})))
          open? (dbu/open? db-before)
          meta-entities (flush-tx-meta initial-report)]
      (loop [report (update initial-report :db-after db/db-transient)
             es (if (dbi/-keep-history? db-before)
                  (concat meta-entities
                          initial-es')
                  initial-es')]
        (when (and *expansion-remaining* (seq es))
          (spend-expansion! *expansion-remaining*))
        (let [[entity & entities] es
              {:keys [tempids db-after]} report
              db db-after]
          (cond
            (and (empty? es) (seq (given-up-names report)))
            (recur report (given-up-names report))

            (and (empty? es) (or (::touched report) (::schema-entities report)
                                 (::as-written report)))
          ;; `::rewritten`: some key was written more than once. Without it
          ;; there is nothing to net, whatever was tracked.
            (recur (if (or (::as-written report) (not (::rewritten report)))
                     (dissoc report ::touched ::schema-entities ::as-written ::rewritten)
                     (pa/await (net-transaction report #?@(:cljs [opts]))))
                   es)

          ;; `:db/ensure` is checked against the entity as the transaction
          ;; leaves it — every other operation applied and the
          ;; transaction netted — so its checks run last.
            (and (empty? es) (seq (::deferred-ensure report)))
            (recur (-> report (dissoc ::deferred-ensure) (assoc ::ensuring true))
                   (::deferred-ensure report))

            (and (empty? es) (::ensuring report))
            (recur (dissoc report ::ensuring) es)

            (empty? es)
            (let [transitions (schema-transitions report)]
            ;; Cross-tx vf<vt validation: any prior tx-entity touched
            ;; by this commit's vt-meta writes is checked against the
            ;; final combined state. Throws on invalid window. The
            ;; ::pending-vt-validation bookkeeping is stripped before
            ;; the report exits, matching the ::queued-tuples cleanup
            ;; discipline.
              (pa/await (validate-cross-tx-vt-windows! report #?@(:cljs [opts])))
            ;; Deferred schema validation on the RESULTING state — covers
            ;; raw datom vectors, retracts and any datom order uniformly
            ;; (check-schema-update only sees the entity-map path).
              (validate-ident-renames! report)
              (pa/await (validate-schema-changes! report tx-options prepared transitions #?@(:cljs [opts])))
              (-> report
                ;; Index-backfill migration for :db/index / :db/unique
                ;; enabled on existing attributes — must run while
                ;; :db-after is still transient.
                  (cond-> transitions (as-> r (pa/await (backfill-enabled-indices r prepared transitions #?@(:cljs [opts])))))
                  (dissoc ::new-unique-checks ::unindexed ::schema-tempids ::installed ::named)
                  (cond-> (::tuple-boundaries report) (dissoc ::tuple-boundaries))
                ;; The inverse transition is equally atomic: remove the full
                ;; current AVET slice before this database value is published.
                  (cond-> transitions (as-> r (pa/await (remove-disabled-indices r transitions #?@(:cljs [opts])))))
                  (dissoc ::pending-vt-validation)
                  (assoc-in [:tempids :db/current-tx] (current-tx report))
                  (update :db-after ids/end-tx (current-tx report))
                  (update :db-after db/db-persistent!)
                  (update :db-after finalize-secondary-indices)
                  (#?(:clj (fn [report] (admission/finish prepared report))
                      :cljs identity))
                  (update :db-after #(tracking/schema-transition db-before %))))

            (nil? entity)
            (recur report entities)

            (and open? (undeclared-attribute db entity))
            (do (check-explicit-id! db entity)
                (recur (pa/await (install-attribute report (undeclared-attribute db entity) #?@(:cljs [opts]))) es))

            (= ::flush-tuples entity)
            (if (contains? report ::queued-tuples)
              (recur
               (dissoc report ::queued-tuples ::recorded-tuples)
               (concat (pa/await (flush-tuples report #?@(:cljs [opts]))) entities))
              (recur (dissoc report ::recorded-tuples) entities))

            (map? entity)
            (let [entity (with-present-names db entity)
                  {:keys [new-report new-entities retry? old-eid upserted-eid]} (pa/await (entity-map->op-vec db report entity #?@(:cljs [opts])))]
              (if retry?
                (pa/await (retry-with-tempid initial-report report initial-es old-eid upserted-eid tx-options prepared #?@(:cljs [opts])))
                (recur new-report (concat new-entities entities))))

            (sequential? entity)
            (let [op (first entity)
                  ;; Function arguments are opaque. Neither a string argument
                  ;; nor a tuple attribute in this position is an EAV input.
                  [_ e a v] (when (or (= :db/add op)
                                      (and (builtin-op? op)
                                           (not= :db.fn/call op)
                                           (not= :db.fn/call-with-tempids op)))
                              entity)
                  tuple? (dbu/tuple? db a)
                  ;; The first composite may be installed in this transaction.
                  ;; Schedule boundaries once before expanding the next map.
                  start-tuples? (and tuple? (not has-tuples?)
                                     (or (= op :db/add) (= op :db/cas) (= op :db.fn/cas))
                                     (= :db/tupleAttrs (dbu/attr-ident db a))
                                     (not (::tuple-boundaries report)))
                  report (if start-tuples? (assoc report ::tuple-boundaries true) report)
                  entities (if start-tuples? (interleave entities (repeat ::flush-tuples)) entities)]
              (when tuple?
                ;; CAS asserts the replacement. Its expected value may be nil.
                (check-tuple db (if (or (= op :db.fn/cas) (= op :db/cas))
                                  [:db/add e a (nth entity 4 nil)]
                                  entity)))
              (cond
                (tx-id? e)
                (recur (allocate-eid report e (current-tx report)) (cons [op (current-tx report) a v] entities))

                (and (dbu/ref? db a) (tx-id? v))
                (recur (allocate-eid report v (current-tx report)) (cons [op e a (current-tx report)] entities))

                (tempid? e)
                (let [allocated-eid (get tempids e)]
                  (cond
                    (= op :db/add)
                    (let [upserted-eid (when (dbu/is-attr? db a :db.unique/identity)
                                         (pa/await (dbu/entid db [a v] #?@(:cljs [nil opts]))))]
                      (if (and upserted-eid allocated-eid (not= upserted-eid allocated-eid))
                        (pa/await (retry-with-tempid initial-report report initial-es e upserted-eid tx-options prepared #?@(:cljs [opts])))
                        (let [eid (or upserted-eid allocated-eid
                                      (new-eid report e (ds/defines-schema-entity? (dbu/attr-ident db a))))]
                          (recur (allocate-eid report e eid) (cons [op eid a v] entities)))))

                    (contains? #{:db/retract :db.fn/retractAttribute
                                 :db/retractEntity :db.fn/retractEntity} op)
                    (if allocated-eid
                      (recur report (cons (into [op allocated-eid] (nnext entity)) entities))
                      (log/raise "Cannot retract an unresolved tempid: " e
                                 {:error :transact/syntax, :op entity}))

                    :else
                    (log/raise "Can't use tempid in '" entity "'. Tempids are allowed in :db/add only"
                               {:error :transact/syntax, :op entity})))

                (and (dbu/ref? db a) (tempid? v))
                (if-let [vid (get tempids v)]
                  (recur report (cons [op e a vid] entities))
                  (recur (allocate-eid report v (new-eid report v false)) es))

                (and (contains? #{:db.ensure/attrs :db.ensure/preds} op)
                     (not (::ensuring report)))
                (recur (update report ::deferred-ensure (fnil conj []) entity) entities)

                :else
                (let [[new-report new-entities] (pa/await (apply-db-op db report entity #?@(:cljs [opts])))
                      naming (pa/await (naming-ops report new-report #?@(:cljs [opts])))]
                  (recur new-report (concat (if naming (into naming new-entities) new-entities) entities)))))

            (datom? entity)
            (let [[e a v tx added] entity
                  a (dbu/normalize-and-validate-attr a entity db)
                  tuple? (dbu/tuple? db a)
                  derived? (and tuple? (some? (:db/tupleAttrs (dbu/attr-schema db a))))]
              (when (and added tuple? (not derived?))
                (check-tuple db [:db/add e a v]))
              ;; an assertion is converted when it is added
              ;; Installing a composite through a raw schema datom needs
              ;; the same flush boundaries as an explicit schema add, and a
              ;; name has the same consequences.
              (if (and added (#{:db/tupleAttrs :db/ident} (dbu/attr-ident db a)))
                (recur report (cons [:db/add e a v tx] entities))
                (let [report (cond
                               derived? (assoc-in report [::recorded-tuples e (dbu/attr-ident db a) added]
                                                  (datom e a (as-stored db a v) tx added))
                               added (pa/await (transact-add report [:db/add e a v tx] #?@(:cljs [opts])))
                               :else (pa/await (transact-retract-datom report (datom e a (as-stored db a v) tx false) true
                                                                       #?@(:cljs [opts]))))]
                  (recur report (replay-tail report entity entities)))))

            :else
            (log/raise "Bad entity type at " entity ", expected map or vector"
                       {:error :transact/syntax, :tx-data entity}))))))))

(defn transact-tx-data
  ([initial-report initial-es] (transact-tx-data initial-report initial-es nil))
  ([initial-report initial-es tx-options]
   (transact-tx-data-internal initial-report initial-es tx-options nil)))

(defn- source-tid
  "The target transaction for source transaction `t` seen for the first time."
  [migration-state db t]
  (if (:tx-delta migration-state)
    (computed-tx migration-state t)
    (ids/next-tx db)))

(defn- take-tx [db tid]
  (if (= tid (:max-tx db))
    db                        ;; a resumed import's first transaction, taken before
    (-> (ids/advance db tid)
        (assoc :max-tx (max (long (:max-tx db)) (long tid)))
        (update :tx-count inc))))

(defn- unnamed!
  "A resumable import's mapping must name every id: what the importer would
   allocate for an unnamed one exists only in this process, so a resume could
   not reproduce it."
  [e]
  (log/raise (str "The :eids mapping names no target id for source id " e ". A resumable import "
                  "needs a mapping that names every id (allocations for unnamed ones would not "
                  "survive a resume).")
             {:error :import/resume-partial-mapping :source-id e}))

(defn- check-named!
  "A caller mapping named `mapped` for source id `e` — an id the importer had
   already ALLOCATED to a different, unnamed source id. Left alone, the two
   entities merge into one."
  [migration-state e mapped]
  (when-let [owner (get (:allocated-for migration-state) mapped)]
    (when (not= owner e)
      (log/raise (str "The :eids mapping assigns target id " mapped " to source id " e
                      ", which the import already allocated to source id " owner
                      " (an id the mapping did not name). A partial mapping must not name ids"
                      " in the range the importer allocates from; name every id, or none above"
                      " the target's ids.")
                 {:error :import/eid-collision :source-id e :target-id mapped :allocated-to owner}))))

(defn- recorded [db a-ident v op]
  (when-not (value/well-formed? v)
    (log/raise "The source has a value of " a-ident " whose text has half of a UTF-16 surrogate pair, which is no character: "
               (pr-str v)
               {:error :transact/malformed-text :value v :attribute a-ident}))
  (if op
    (ds/recorded-value (dbi/-schema db) a-ident v)
    ;; can end a value from before the type was declared, in the same transaction
    (let [stored (ds/stored-form (dbi/-schema db) a-ident v)] (if (nil? stored) v stored))))

(defn- check-late-types!
  "An attribute of an open database can get its type after it was used. Its
   current values have to be of that type at the end of the transaction."
  [{db :db-after :as report}]
  (doseq [id (::typed-now report)]
    (let [ident (dbi/-ident-for db id)
          value-type (:db/valueType (dbu/attr-schema db ident))]
      (when-let [^Datom d (and value-type (untyped-datom db db ident value-type #?@(:cljs [nil])))]
        (ds/unsuited! (dbi/-schema db) ident (.-v d)))))
  report)

(defn- schema-eids
  "The source ids of the schema entities among `records`: their ids come from the
   schema range. A batch holds whole transactions, and a definition is one
   transaction's."
  [db records]
  (into #{}
        (keep (fn [[e a]]
                (when (ds/defines-schema-entity? (if (number? a) (dbi/-ident-for db a) a))
                  e)))
        records))

(defn- with-declarations
  "An open database takes an attribute without a declaration: its first use
   installs it (`:undeclared`, ident to id). If the source declares it later,
   the source entity with that `:db/ident` is the same attribute, as it is for
   transactions. `:declared` maps such source entities to the attribute's id, and
   `::declares` the idents `records` declare to their source entity.

   Datoms the entity got in an earlier batch are under another id already, and
   cannot be moved."
  [migration-state db records]
  (reduce (fn [state [e a v t op]]
            (if-not (and op (= :db/ident (if (number? a) (dbi/-ident-for db a) a)))
              state
              (let [id (get (:undeclared state) v)
                    mapped (when id (migrated-eid state t e))]
                (when (and mapped (not= mapped id)
                           (or (and (map? (:eids state)) (contains? (:eids state) e))
                               (contains? (:allocated state) e)
                               (seq (dbi/datoms db :eavt [mapped]))))
                  (log/raise (str "Entity " e " declares attribute " v ", which earlier records already use,"
                                  " and earlier records also name the entity. Import with"
                                  " :build-indexes? true or a larger :batch-size.")
                             {:error :import/attribute-declared-after-use
                              :attribute v :entity-id e}))
                (cond-> (assoc-in state [::declares v] e)
                  id (assoc-in [:declared e] id)))))
          (dissoc migration-state ::declares)
          records))

(defn- refuse-moved-ids!
  "Attribute `id` is declared a ref, or a tuple with refs, now. Values that an
   import wrote before were taken for numbers. If the entities they name have
   other ids here, the values are wrong, and it is too late to change them."
  [db migration-state t id ids-in]
  (doseq [^Datom d (dbi/datoms (whole-db db) :aevt [id])
          x (ids-in (.-v d))
          :let [mapped (migrated-eid migration-state t x)]
          :when (not= x mapped)]
    (log/raise (str "Attribute " (dbi/-ident-for db id) " is declared to hold references after entity " (.-e d)
                    " got the value " (pr-str (.-v d)) " for it, which was imported as a number. Give the source's"
                    " final schema as :schema, or import with :build-indexes? true.")
               {:error :import/attribute-declared-after-use
                :attribute (dbi/-ident-for db id) :entity-id (.-e d) :value (.-v d)})))

(defn transact-entities-directly
  "Load `initial-es` (raw `[e a v t op]` records) into `(:db-after
   initial-report)`, remapping source ids to target ones.

   The id mapping goes IN as `:migration` on the report and comes OUT the same
   way — it is NOT stored on the database value. An import is many calls and a
   ref in a late batch may name an entity first seen in an early one, so the
   mapping has to survive between calls; it used to do that by riding on the db,
   which is the only thing the writer loop threads forward.

   That was the wrong home and cost three bugs. A db value has two holders — the
   connection atom and the writer's own loop — so neither is authoritative, and
   `swap!`ing the connection to seed or clear the mapping never reached the
   transactor. It also put O(entities) of import bookkeeping inside a value that
   means \"the database\", which is why clearing it seemed to need a separate
   finalization step at all. (`datahike.migrate/finalize-import!` and its
   `:finalize?` option existed for that and have been removed: the map goes in
   and comes out on the REPORT, never on `db-after`, so the step had nothing to
   clear even before this changed.)

   Now the caller owns it: pass the previous call's `:migration` back in, and
   the map goes out of scope when the import ends."
  [initial-report initial-es]
  (loop [report (-> initial-report
                    ;; recorded data is stored as given, never netted
                    (assoc ::as-given true)
                    (update :datahike/tx-ops #(or % #{}))
                    (update :db-after #(ids/above % (:source-counters (:migration initial-report))))
                    (update :db-after (comp db/db-transient db/without-snapshot)))
         es initial-es
         migration-state (-> (:migration initial-report)
                             (assoc ::schema-eids (schema-eids (:db-after initial-report) initial-es))
                             (cond-> (dbu/open? (:db-after initial-report))
                               (with-declarations (:db-after initial-report) initial-es)))]
    (if (empty? es)
      ;; NO `max-tx` bump here. One call is one BATCH, not one transaction, and
      ;; the per-transaction bump below (the `:tids` miss branch) has already
      ;; advanced `max-tx` past every id this call allocated.
      ;;
      ;; Bumping per call made the result depend on `:batch-size`: each batch
      ;; boundary skipped an id, so the same dump imported at `:batch-size 5`
      ;; and at one batch produced datoms whose `tx` components differed —
      ;; measured at 240 of 253 on a six-transaction fixture — and `as-of`,
      ;; `since`, `tx-range` and `diff` all read that. It also left `max-tx`
      ;; pointing at an id NO datom uses, a hole a transacted database never
      ;; has. Dropping it restores that invariant and makes a restore
      ;; `max-tx`-identical to its source, which is what the index-build path
      ;; already produced.
      (-> (check-late-types! report)
          (dissoc ::as-given ::typed-now ::typed-at)
          (assoc :migration (dissoc migration-state ::schema-eids ::declares))
          (update :db-after db/db-persistent!)
          (update :db-after finalize-secondary-indices)
          (update :db-after #(tracking/schema-transition (:db-before initial-report) %)))
      (let [[entity & entities] es
            db (:db-after report)
            [e a v t op] entity
            a-ident (if (number? a) (dbi/-ident-for db a) a)
            a (get (:ident-ref-map db) a-ident)
            ;; A ref ELEMENT of a tuple is an id like a ref attribute's value and
            ;; is translated the same way: allocated on first sight (the branch
            ;; below), then rewritten here. It used to be stored verbatim, so a
            ;; restore that moved ids left the tuple naming whatever entity held
            ;; the source's number. Composite tuples are not re-derived by this
            ;; path, so they need it too.
            position (when (dbu/open? db) (mids/id-position (:id-positions migration-state) a-ident t op))
            ref? (or (dbu/ref? db a) (and (true? position) (int? v)))
            slots (if (contains? (dbi/-attrs-by db :db.type/tuple) a-ident)
                    (mids/tuple-ref-slots (dbi/-schema db) a-ident)
                    (when (vector? position) position))
            unmapped-slot (when slots
                            (some #(when (nil? (migrated-eid migration-state t %)) %)
                                  (mids/tuple-refs slots v)))
            v (if (and slots (nil? unmapped-slot))
                (mids/map-tuple-refs slots #(migrated-eid migration-state t %) v)
                v)
            fresh-id (fn [id]
                       (if (or (contains? (::schema-eids migration-state) id)
                               (ids/schema-id? (:source-max-schema-id migration-state) id))
                         (ids/next-schema-id db)
                         (ids/next-eid db)))]
        (cond
          ;; the transaction that declared a type is over
          (and (::typed-now report) (not= t (::typed-at report)))
          (recur (dissoc (check-late-types! report) ::typed-now) es migration-state)

          (= :db.install/attribute a-ident)
          (recur report entities migration-state)

          ;; A source states an attribute's declaration before data that uses it
          (and (nil? a) (or (not (dbu/open? db)) (not (keyword? a-ident)) (ds/is-system-keyword? a-ident)))
          (log/raise (str "Attribute " a-ident " is not installed in this database. A source must emit an"
                          " attribute's schema datoms before any datom using it.")
                     {:error :transact/unknown-attribute :attribute a-ident :data entity})

          ;; tx not added yet
          (nil? (get-in migration-state [:tids t]))
          (let [tid (source-tid migration-state db t)]
            (recur (update report :db-after take-tx tid)
                   es (assoc-in migration-state [:tids t] tid)))

          ;; undeclared, where that is allowed
          (nil? a)
          (let [declarer (get (::declares migration-state) a-ident)
                id (or (when declarer (migrated-eid migration-state t declarer))
                       (ids/next-schema-id db))]
            (recur (transact-report (allocate-eid report id)
                                    (dd/datom id (dbi/-ref-for db :db/ident) a-ident (get-in migration-state [:tids t]) true)
                                    true)
                   es (cond-> (-> migration-state
                                  (update :installed (fnil inc 0))
                                  (assoc-in [:undeclared a-ident] id))
                        declarer (assoc-in [:declared declarer] id))))

          ;; its declaration: the attribute has its name already
          (and op (= :db/ident a-ident) (contains? (:undeclared migration-state) v)
               (= (get-in migration-state [:undeclared v]) (get-in migration-state [:declared e])))
          (recur report entities (-> migration-state
                                     (update :installed dec)
                                     (update :undeclared dissoc v)))

          ;; A transaction can describe another one: closing a valid-time window
          ;; later does. The described one may not have come yet.
          (and (ds/meta-attr? a-ident) (not= e t) (ids/source-tx? t e)
               (nil? (migrated-eid migration-state t e)))
          (let [tid (source-tid migration-state db e)]
            (recur (update report :db-after take-tx tid)
                   es (assoc-in migration-state [:tids e] tid)))

          ;; meta entity
          (ds/meta-attr? a-ident)
          (let [tid (get-in migration-state [:tids t])
                described (if (and (not= e t) (ids/source-tx? t e)) (migrated-eid migration-state t e) tid)
                new-datom (dd/datom described a (recorded db a-ident v op) tid op)]
            (recur (transact-report report new-datom (not (dbu/multival? db a-ident)))
                   entities
                   ;; `:tids` already answers for `e` (`migrated-eid` reads it
                   ;; first), so the alias into `:eids` is kept only where `:eids`
                   ;; IS the id table (`:allocate`, a caller map). Under a computed
                   ;; mapping it went to `:allocated` instead — one entry per
                   ;; transaction, for nothing.
                   (cond-> (assoc-in migration-state [:tids e] described)
                     (and (eid-table? migration-state) (not (:eid-delta migration-state)))
                     (remember-eid e described))))

          ;; ref not added yet
          (and ref? (nil? (migrated-eid migration-state t v)))
          (do (when (:require-total? migration-state) (unnamed! v))
              (let [id (fresh-id v)]
                (recur (allocate-eid report id) es
                       (cond-> (remember-eid migration-state v id)
                         (:caller-mapping? migration-state)
                         (assoc-in [:allocated-for id] v)))))

          ;; a tuple's ref element not added yet — one per pass, as above
          (some? unmapped-slot)
          (do (when (:require-total? migration-state) (unnamed! unmapped-slot))
              (let [id (fresh-id unmapped-slot)]
                (recur (allocate-eid report id) es
                       (cond-> (remember-eid migration-state unmapped-slot id)
                         (:caller-mapping? migration-state)
                         (assoc-in [:allocated-for id] unmapped-slot)))))

          :else
          (let [mapped (migrated-eid migration-state t e)
                _ (cond
                    (nil? mapped)
                    (when (:require-total? migration-state) (unnamed! e))
                    ;; An entity among the transactions is indistinguishable
                    ;; from one. A source id that names a transaction maps to
                    ;; one by design.
                    (and (ids/tx? mapped) (not (ids/source-tx? t e)))
                    (log/raise (str "The :eids mapping put entity " e " at " mapped
                                    ", an id of a transaction.")
                               {:error :import/eid-names-tx :entity-id e :mapped mapped})
                    (seq (:allocated-for migration-state))
                    (check-named! migration-state e mapped))
                new-datom ^Datom (dd/datom
                                  (or mapped (fresh-id e))
                                  a
                                  (cond
                                    ref?
                                    (migrated-eid migration-state t v)
                                    ;; `:db/valueType`, `:db/cardinality`, … name
                                    ;; a SYSTEM entity, in the source's numbering,
                                    ;; and are translated by it alone: an id it
                                    ;; does not cover would otherwise land as a
                                    ;; target id, or go through an `:offset` policy.
                                    (and (number? v) (dbu/system-attrib-ref? db a))
                                    (if-let [seed (:system-seed migration-state)]
                                      (or (get seed v)
                                          (log/raise (str "The source names system entity " v
                                                          " as the value of " a-ident
                                                          ", but its :system-idents does not"
                                                          " list it or this database does not"
                                                          " have it.")
                                                     {:error :import/unknown-system-entity
                                                      :value v :attribute a-ident :data entity}))
                                      ;; not an import (`load-entities`): the
                                      ;; value is already this database's.
                                      v)
                                    (and (keyword? v) (dbu/system-attrib-ref? db a))
                                    (dbi/ref-for db v :error-on-missing)
                                    :else (recorded db a-ident v op))
                                  (get-in migration-state [:tids t])
                                  op)
                upsert? (and (not (dbu/multival? db a-ident))
                             op)
                _ (when (and op (dbu/open? db) (#{:db/valueType :db/tupleTypes} a-ident)
                             (nil? (mids/id-position (:id-positions migration-state) (dbi/-ident-for db (.-e new-datom)) t op)))
                    (let [x (.-v new-datom)]
                      (cond
                        (= x (get (:ident-ref-map db) :db.type/ref))
                        (refuse-moved-ids! db migration-state t (.-e new-datom) #(when (int? %) [%]))
                        (and (vector? x) (some #{:db.type/ref} x))
                        (let [refs (mapv #(= :db.type/ref %) x)]
                          (refuse-moved-ids! db migration-state t (.-e new-datom) #(mids/tuple-refs refs %))))))]
            ;; Remember ONLY what was allocated here. An id the mapping already
            ;; answered for needs no memo — `migrated-eid` will answer again —
            ;; and memoising it anyway turned every computed mapping (`:offset`,
            ;; `:preserve`, a caller's ILookup or function) back into the
            ;; O(entities) table it exists to avoid: one `:allocated` entry per
            ;; source entity.
            (recur (cond-> (transact-report report new-datom upsert?)
                     ;; A ref may name an entity without datoms of its own; its
                     ;; id must not go to a new one. The bulk path does the same.
                     (and ref? (number? (.-v new-datom)))
                     (update :db-after ids/advance-ref (.-v new-datom))
                     slots
                     (update :db-after #(reduce ids/advance-ref % (mids/tuple-refs slots (.-v new-datom))))
                     (and op (= :db/valueType a-ident) (dbu/open? db))
                     (-> (update ::typed-now (fnil conj #{}) (.-e new-datom)) (assoc ::typed-at t))
                     (contains? #{:db/index :db/unique :db/valueType} a-ident)
                     (update :db-after follow-index-setting (:db-after report) (.-e new-datom)))
                   entities
                   (if mapped
                     migration-state
                     (cond-> (remember-eid migration-state e (.-e new-datom))
                       (:caller-mapping? migration-state)
                       (assoc-in [:allocated-for (.-e new-datom)] e))))))))))
