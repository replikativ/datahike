(ns ^:no-doc datahike.migrate.ids
  "Entity- and transaction-id remapping for import, as a PRE-PASS.

   ## Why a pre-pass

   `db.transaction/transact-entities-directly` builds the mapping incrementally:
   an id is allocated the first time it is seen, while datoms are being written.
   That is a fold — the mapping is not known until the import is over — and three
   things we want are blocked by it:

   1. **Bulk index build.** Building a PSS tree from sorted input needs the FINAL
      ids before sorting, because the sort order is over those ids. A fold cannot
      provide them.
   2. **Resumable import.** `migrate/import-db` refuses a non-empty target with
      \"import is not resumable — recreate and restart\", because a partial import
      leaves ids allocated and re-running would allocate different ones. A mapping
      computed up front is deterministic, so progress can be recorded against it.
   3. **Import into a populated database.** Same reason as (2).

   This namespace computes the whole mapping in one pass over the dump, before a
   single datom is written. The second pass then becomes `apply-mapping`, a PURE
   function of one record — which is what makes it sortable, parallelisable, and
   suitable as bulk-builder input.

   ## What it does NOT change

   Memory. `migrate/estimate-import-memory` already calls the O(entities) id map
   \"the dominant, unavoidable term\"; this relocates that cost rather than removing
   it. What it buys is that the map is complete before the writing starts.

   ## Portability

   Deliberately `.cljc` and free of IO: the caller supplies a reducing function
   over the dump's records, so this works over a file, a konserve store, or a
   channel. It is the piece of the import path with no platform coupling at all."
  (:require [datahike.db.ids :as ids]
            [datahike.schema :as ds]))

(defn lookup-id
  "One id through a caller's mapping, or `nf` when it does not name one.

   THE mapping vocabulary, in one place, because the two import paths used to
   disagree about it and that disagreement was a silent wrong answer rather than
   an error:

     `db.transaction/migrated-eid`  (streaming)      called a function
     `apply-mapping`               (bulk index build) `get`-ed it

   `(get some-fn k nf)` returns `nf` — a function is not `ILookup` — so a mapping
   that worked on the streaming path silently mapped NOTHING on the other one,
   leaving every id unchanged with no error at any point. A caller who had a
   working import and switched on `:build-indexes?` got wrong ids and a clean
   report. Both paths come through here now, so the two cannot drift again.

   Accepts what an id mapping can reasonably be:

     a map      the materialised case, and what `assign-ids` returns
     ILookup    a COMPUTED mapping — `(get lk k nf)` is its whole contract, so a
                caller can pack an id space with a handful of entries instead of
                one per entity. A map is `ILookup` too; this is the general case.
     a function O(1), and already documented by the streaming path's `:eids`
                policy, which is why refusing it here would have been a trap of
                its own.

   `nil` means no mapping and returns `nf`."
  [m k nf]
  (cond
    (nil? m) nf
    (map? m) (get m k nf)
    (fn? m) (let [v (m k)] (if (nil? v) nf v))
    :else (get m k nf)))

(defn- ref-attr?
  "Is `a` a `:db.type/ref` in `schema`? The dump carries attributes as idents, so
   this is a schema lookup rather than anything db-dependent."
  [schema a]
  (= :db.type/ref (:db/valueType (get schema a))))

(defn tuple-ref-slots
  "For a tuple attribute with ref elements, a vector with one boolean per
   element, true where that element is an entity id; nil for any other
   attribute.

   A ref inside a tuple is an id exactly like a ref attribute's value, so it has
   to move with the entity it names. Two schemas put one there:

     :db/tupleTypes [:db.type/ref …]   heterogeneous, declared per element
     :db/tupleAttrs [:some-ref …]      composite, derived from its components —
                                       the stored value holds the component's
                                       eid, not a lookup ref

   A homogeneous `:db/tupleType :db.type/ref` is not covered: the transactor
   files such an attribute under `:db.type/ref` and reads its value as a lookup
   ref, so no database holds one to export.

   `schema` is ident-keyed, as both a dump's manifest and a live db's
   `-schema` are."
  [schema a]
  (let [m (get schema a)
        slots (cond
                (:db/tupleTypes m) (mapv #(= :db.type/ref %) (:db/tupleTypes m))
                (:db/tupleAttrs m) (mapv #(ref-attr? schema %) (:db/tupleAttrs m)))]
    (when (some true? slots) slots)))

(defn ident-at
  "The ident attribute-entity `e` carried at time `t`, or nil when `timeline` does
   not cover `e` (which means the name never changed — the caller`s current
   resolution is already right)."
  [timeline e t]
  (when-let [entries (get timeline e)]
    (second (last (take-while (fn [[t0 _]] (<= (long t0) (long t))) entries)))))

(defn timeline-names
  "All names in an ident `timeline`."
  [timeline]
  (into #{} (comp (mapcat val) (map second)) timeline))

(defn renamed-attribute
  "`[entity final-name]` of the renamed attribute that a record of transaction `t`
   calls `a`, the name in force then; else nil. `names` are the `timeline-names`.
   A retraction (`op` false) goes by the name from before its transaction."
  [timeline names a t op]
  (when (contains? names a)
    (some (fn [[e entries]]
            (when (= a (or (when (and (false? op) (number? t)) (ident-at timeline e (dec t)))
                           (ident-at timeline e t)))
              [e (second (last entries))]))
          timeline)))

(defn id-positions
  "Which attributes hold ids in their values in the end, for `id-position`. An open
   database can use an attribute before it declares it a ref, so the schema at a
   record does not tell. `schema` goes by final names."
  [schema timeline]
  {:positions (into {} (keep (fn [a]
                               (when-let [p (or (ref-attr? schema a) (tuple-ref-slots schema a))]
                                 [a p])))
                    (keys schema))
   :timeline  timeline
   :names     (timeline-names timeline)})

(defn id-position
  "For the attribute that a record of transaction `t` calls `a`: `true` if it is a
   ref in the end, the `tuple-ref-slots` of a tuple, or nil. By the time of the
   record, as a name can be another attribute's later."
  [{:keys [positions timeline names]} a t op]
  (let [[_ final] (renamed-attribute timeline names a t op)]
    (get positions (or final a))))

(defn tuple-refs
  "The ids in tuple `v` at its ref `slots`.

   Integers only. nil is an unset composite component, and the transactor's
   `:db.type/id` spec lets anything else into a ref slot (a keyword, a string,
   a fraction); none names an entity, so none is allocated or rewritten — the
   tuple is carried as the source holds it, as before."
  [slots v]
  (when (vector? v)
    (into [] (keep-indexed (fn [i x] (when (and (get slots i) (int? x)) x))) v)))

(defn map-tuple-refs
  "`v` with `f` applied to each id at a ref slot (integers only; see `tuple-refs`)."
  [slots f v]
  (if (vector? v)
    (into [] (map-indexed (fn [i x] (if (and (get slots i) (int? x)) (f x) x))) v)
    v))

(defn collect-ids
  "Scan every record once and return the ids they name, for `assign-ids`.

   `reduce-records` is `(fn [rf init] -> acc)`, the same shape
   `migrate/reduce-dump-records` and `migrate.store/reduce-records` already have.
   What it returns is returned as is, a channel included.

   Three id positions matter, and missing any one silently corrupts a restore:

     e  entity, except on a tx-entity datom where e IS the transaction
     t  transaction, always
     v  when the attribute is a ref — a ref value may point FORWARD to an entity
        whose own datoms appear later, so it counts on sight rather than when it
        is encountered as an `e`; and each ref element of a tuple, for the same
        reason (`tuple-ref-slots`)"
  [schema reduce-records]
  (reduce-records
   (fn [acc record]
     (let [[e a v t _op] record
           see (fn [acc kind id]
                 (if (contains? (:seen acc) id)
                   acc
                   (-> acc (update :seen assoc id kind) (update :order conj id))))
           acc (see acc :tx t)
           ;; a ref may name a transaction; one that comes later is numbered
           ;; when it comes
           see-ref (fn [acc id]
                     (if (ids/source-tx? t id)
                       (update acc :tx-refs conj id)
                       (see acc :entity id)))
           acc (if (and (ref-attr? schema a) (number? v)) (see-ref acc v) acc)
           acc (if-let [slots (tuple-ref-slots schema a)]
                 (reduce see-ref acc (tuple-refs slots v))
                 acc)]
       ;; `e` names the TRANSACTION exactly when it equals `t`. The earlier
       ;; test — `ds/meta-attr?` on the attribute — was wrong: that is a
       ;; closed set of five idents, but `flush-tx-meta` writes ARBITRARY
       ;; user attributes onto the tx entity. So `{:tx-meta {:author "x"}}`
       ;; produced [tx :db/txInstant ..] mapped through :tids and
       ;; [tx :author "x"] mapped through :eids — splitting one entity in
       ;; two and orphaning the metadata onto an id nothing else references.
       ;; Comparing e to t is structural and needs no schema.
       ;;
       ;; Or an EARLIER transaction: a fact written later about a past
       ;; transaction (Datomic allows `[:db/add old-tx :tx/note "x"]`)
       ;; names it in `e`. Records arrive in `t` order, so it was seen.
       (cond-> (see acc :entity e)
         (ds/defines-schema-entity? a) (update :schema conj e))))
   {:seen {} :order [] :schema #{} :tx-refs #{}}))

(defn assign-ids
  "The COMPLETE id mapping for the ids `collect-ids` found, in a database whose
   allocator state is `allocator`:

     {:eids {old new} :tids {old new} :allocator state-after}

   `system-entities` are seeded to THEMSELVES: a ref to a system entity must be
   translated to the target's own id, never reallocated (#508/#531). Every new
   id is above anything the target has, which is what makes a populated target
   safe.

   A ref to a transaction that no record belongs to gets an entity id: it names
   nothing in the source, and must not name a transaction here.

   `:max-schema-id` is that of the source, if it numbers its entities as this
   version does: an attribute that has a name only is known by its id.

   Transactions keep their order, whatever the order of the records: what a later
   one wrote stays later. Other ids are handed out FIRST-SEEN-FIRST in record
   order. Since a dump is written in a fixed order, the mapping is a deterministic
   function of (dump, target state) — which is the property resumability rests on."
  [{:keys [seen order schema tx-refs max-schema-id]} system-entities allocator]
  (let [sys (set system-entities)
        tx? #(= :tx (get seen %))
        ;; one counter numbers transactions and entities, so each keeps its turn
        order (first (reduce (fn [[ids txs] id]
                               (if (tx? id) [(conj ids (first txs)) (rest txs)] [(conj ids id) txs]))
                             [[] (sort (filter tx? order))] order))]
    (reduce
     (fn [{db :allocator :as acc} id]
       (cond
         (contains? sys id) acc
         (= :tx (get seen id))
         (let [tx (ids/next-tx db)]
           (-> acc
               (assoc-in [:tids id] tx)
               (assoc :allocator (ids/end-tx (ids/begin-tx db) tx))))
         :else
         (let [eid (if (or (contains? schema id) (ids/schema-id? max-schema-id id))
                     (ids/next-schema-id db)
                     (ids/next-eid db))]
           (-> acc
               (assoc-in [:eids id] eid)
               (assoc :allocator (ids/advance db eid))))))
     {:eids (into {} (map (fn [e] [e e])) sys) :tids {} :allocator allocator}
     (concat order (sort (remove #(contains? seen %) tx-refs))))))

(defn apply-mapping
  "Rewrite one dump record's ids. PURE — no db, no allocation, no order
   dependence, which is the whole point of the pre-pass.

   Unmapped ids pass through unchanged rather than throwing: a system entity is
   seeded to itself, and a value that merely looks like an id (a `:db.type/long`
   that happens to be 4) must not be touched. The guard is the schema, not the
   shape of the number."
  [{:keys [eids tids]} schema record]
  (let [[e a v t op] record
        ;; structural, matching `collect-ids`: e names a transaction iff e = t,
        ;; or e is an earlier transaction :tids knows
        e' (if (or (= e t) (some? (lookup-id tids e nil)))
             (lookup-id tids e e)
             (lookup-id eids e e))
        ;; a ref may point at a transaction. :tids answers first: an id is a
        ;; transaction or an entity, never both, and an :eids that is a function
        ;; answers for every number, transactions included
        ref' (fn [x] (if (number? x)
                       (let [t (lookup-id tids x nil)]
                         (if (some? t) t (lookup-id eids x x)))
                       x))
        v' (if (and (ref-attr? schema a) (number? v))
             (ref' v)
             (if-let [slots (tuple-ref-slots schema a)]
               (map-tuple-refs slots ref' v)
               v))
        t' (lookup-id tids t t)]
    [e' a v' t' op]))
