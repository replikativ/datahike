(ns ^:no-doc datahike.constants)

(def main-branch
  "The branch a new database's first head is published under, and the branch
   meant wherever none is named. A literal in the format, not a setting."
  :main)

(def legacy-main-branch
  "What 0.8 called its main branch. In 0.9 a head under this key, without a
   store header, is the mark of a 0.8 store, so it is not a branch name."
  :db)

;; Ids are a partition above a counter of 42 bits; see `datahike.db.ids`.
(def ^:const partition-size 4398046511104)                  ;; 2^42

(def ^:const e0 0)
(def ^:const emax 9007199254740991)                         ;; 2^53 - 1
(def ^:const tx0 13194139533312)                            ;; partition 3
(def ^:const txmax 17592186044415)
(def ^:const user0 17592186044416)                          ;; partition 4
(def ^:const usermax 21990232555519)

(def ^:const first-schema-id
  "The entity ids below this one are reserved:

     0-127      Datomic's built-in entities, at Datomic's ids. The gaps belong
                to Datomic entities that Datahike does not have.
     128-1023   Datahike's own system entities
     1024-2047  partition entities, should partitions become a feature"
  2048)

(def ^:const system-schema
  "The system entities. Their ids are part of the storage format: an entity is
   added at a free id of its range, and an id is never moved or reused. Datomic's
   ids are those of peer 1.0.7705."
  [{:db/id        tx0
    :db/txInstant #inst"1970-01-01T00:00:00.000-00:00"}
   {:db/id 10
    :db/ident :db/ident
    :db/valueType :db.type/keyword
    :db/cardinality :db.cardinality/one
    :db/doc "An attribute's or specification's identifier"
    :db/unique :db.unique/value}
   {:db/id 40
    :db/ident :db/valueType
    :db/valueType :db.type/valueType
    :db/cardinality :db.cardinality/one
    :db/doc "An attribute's value type"}
   {:db/id 41
    :db/ident :db/cardinality
    :db/valueType :db.type/cardinality
    :db/cardinality :db.cardinality/one
    :db/doc "An attribute's cardinality"}
   {:db/id 62
    :db/ident :db/doc
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/doc "An attribute's documentation"}
   {:db/id 44
    :db/ident :db/index
    :db/valueType :db.type/boolean
    :db/cardinality :db.cardinality/one
    :db/doc "An attribute's index selection"}
   {:db/id 42
    :db/ident :db/unique
    :db/valueType :db.type/unique
    :db/cardinality :db.cardinality/one
    :db/doc "An attribute's unique selection"}
   {:db/id 45
    :db/ident :db/noHistory
    :db/valueType :db.type/boolean
    :db/cardinality :db.cardinality/one
    :db/doc "An attribute's history selection"}
   {:db/id 13
    :db/ident :db.install/attribute
    :db/valueType :db.type.install/attribute
    :db/cardinality :db.cardinality/one
    :db/doc "Only for interoperability with Datomic"}
   {:db/id 50
    :db/ident :db/txInstant
    :db/valueType :db.type/instant
    :db/cardinality :db.cardinality/one
    :db/doc "A transaction's time-point"
    :db/noHistory true
    :db/index true}
   {:db/id 36
    :db/ident :db.cardinality/many}
   {:db/id 35
    :db/ident :db.cardinality/one}
   {:db/id 0
    :db/ident :db.part/db}
   {:db/id 3
    :db/ident :db.part/tx}
   {:db/id 4
    :db/ident :db.part/user}
   {:db/id 61
    :db/ident :db.type/bigdec}
   {:db/id 60
    :db/ident :db.type/bigint}
   {:db/id 24
    :db/ident :db.type/boolean}
   {:db/id 57
    :db/ident :db.type/double}
   {:db/id 145
    :db/ident :db.type/cardinality}
   {:db/id 58
    :db/ident :db.type/float}
   {:db/id 128
    :db/ident :db.type/number}
   {:db/id 25
    :db/ident :db.type/instant}
   {:db/id 21
    :db/ident :db.type/keyword}
   {:db/id 22
    :db/ident :db.type/long}
   {:db/id 20
    :db/ident :db.type/ref}
   {:db/id 23
    :db/ident :db.type/string}
   {:db/id 64
    :db/ident :db.type/symbol}
   {:db/id 146
    :db/ident :db.type/unique}
   {:db/id 56
    :db/ident :db.type/uuid}
   {:db/id 144
    :db/ident :db.type/valueType}
   {:db/id 147
    :db/ident :db.type.install/attribute}
   {:db/id 38
    :db/ident :db.unique/identity}
   {:db/id 37
    :db/ident :db.unique/value}
   {:db/id 43
    :db/ident :db/isComponent}
   {:db/id 65
    :db/ident :db/tupleType}
   {:db/id 66
    :db/ident :db/tupleTypes}
   {:db/id 67
    :db/ident :db/tupleAttrs}
   {:db/id 63
    :db/ident :db.type/tuple}
   ;; Bitemporal valid-time tx-meta — graduated from kontor-side
   ;; userland into system schema. Tx-attached, half-open
   ;; [from, to). Both AVET-indexed so the query planner can seek
   ;; into them via the `valid-at` / `valid-between` rule rewrites.
   {:db/id 176
    :db/ident :db.valid/from
    :db/valueType :db.type/instant
    :db/cardinality :db.cardinality/one
    :db/doc "A transaction's valid-time lower bound (inclusive).
             Every datom in the tx inherits this vt-from. When
             absent the transaction's `:db/txInstant` is used.
             See `doc/valid_time.md` for usage."
    :db/index true}
   {:db/id 177
    :db/ident :db.valid/to
    :db/valueType :db.type/instant
    :db/cardinality :db.cardinality/one
    :db/doc "A transaction's valid-time upper bound (exclusive).
             When absent the interval is open-ended (treated as +∞).
             May be written retroactively on a prior tx-entity to
             close that tx's window; the write is a normal commit,
             the prior tx's hash is unchanged, and the transactor
             enforces a cross-tx `vf < vt` check on the combined
             state. See `doc/valid_time.md` for usage."
    :db/index true}
   ;; Secondary-index schema attrs — graduated into the system schema so the
   ;; whole `:db.secondary/*` family has stable entity IDs that align across
   ;; attribute-refs databases (mirrors how `:db.valid/*` was added). Their
   ;; value-types live in `schema/implicit-schema-spec`, like the other
   ;; schema-meta flag attrs (`:db/index`, `:db/isComponent`, …).
   {:db/id 192
    :db/ident :db.secondary/type}
   {:db/id 193
    :db/ident :db.secondary/attrs}
   {:db/id 194
    :db/ident :db.secondary/config}
   {:db/id 195
    :db/ident :db.secondary/status}
   {:db/id 196
    :db/ident :db.secondary/building-since-tx}
   {:db/id 197
    :db/ident :db.secondary/only}
   ;; Cross-database reference attrs (datahike.reference) — graduated into
   ;; the system schema like `:db.valid/*`, so reified `dh://` references
   ;; are transactable on any database without a user schema declaration.
   ;; Plain USER-DATA attrs (not schema-meta): deliberately NOT part of the
   ;; `schema?` datom classification in db.transaction. `:dh.ref/db` and
   ;; `:dh.ref/value` are AVET-indexed for reverse lookups ("all references
   ;; into database X / to value V"). See `doc/cross-db-references.md`.
   {:db/id 208
    :db/ident :dh.ref/db
    :db/valueType :db.type/uuid
    :db/cardinality :db.cardinality/one
    :db/doc "Cross-db reference: target database (store :id)"
    :db/index true}
   {:db/id 209
    :db/ident :dh.ref/attr
    :db/valueType :db.type/keyword
    :db/cardinality :db.cardinality/one
    :db/doc "Cross-db reference: unique attribute of the target lookup ref"}
   {:db/id 210
    :db/ident :dh.ref/value
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/doc "Cross-db reference: lookup-ref value, canonically encoded"
    :db/index true}
   {:db/id 211
    :db/ident :dh.ref/temporal
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/doc "Cross-db reference: temporal qualifier (tx:/date:/valid:/branch:); absent = live head"}
   {:db/id 212
    :db/ident :dh.ref/type
    :db/valueType :db.type/keyword
    :db/cardinality :db.cardinality/one
    :db/doc "Cross-db reference: link predicate (application vocabulary)"}
   ;; A :db/valueType is a REF to the entity naming the type, so every value type
   ;; that can be declared needs a system entity.
   {:db/id 131
    :db/ident :db.type/store-ref}
   {:db/id 27
    :db/ident :db.type/bytes}
   {:db/id 129
    :db/ident :db.type/float-array}
   {:db/id 130
    :db/ident :db.type/double-array}
   {:db/id 132
    :db/ident :db.type/value}
   {:db/id 133
    :db/ident :db.type/timestamp}
   {:db/id 134
    :db/ident :db.type/date}
   ;; Attribute-value constraints (opt-in). Full specs inline (like
   ;; :db.valid/*) so `ref-implicit-schema` conveys cardinality — needed
   ;; because :db.attr/preds is many-valued and must be recognized as such
   ;; under :attribute-refs? too.
   {:db/id 160
    :db/ident :db/maxLength
    :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one}
   {:db/id 71
    :db/ident :db.attr/preds
    :db/valueType :db.type/symbol
    :db/cardinality :db.cardinality/many}
   ;; Entity specs. Under :attribute-refs? a datom names its attribute by entity
   ;; id, so without a system entity a spec `{:db.entity/attrs [...]}` resolved
   ;; to attribute nil and could not be transacted. Types as in
   ;; `implicit-schema-spec`. `:db/ensure` needs none: it is read off the entity
   ;; map and never stored.
   {:db/id 69
    :db/ident :db.entity/attrs
    :db/valueType :db.type/keyword
    :db/cardinality :db.cardinality/many}
   {:db/id 70
    :db/ident :db.entity/preds
    :db/valueType :db.type/symbol
    :db/cardinality :db.cardinality/many}])

(def ^:const system-entities
  "Holds the entity IDs of system attributes"
  (set (reduce
        (fn [m {:keys [db/ident db/id] :as attr}]
          (when ident (conj m id)))
        []
        system-schema)))

(def ^:const non-ref-implicit-schema
  ;; Pre-existing system attrs whose schema is "implicit" in non-attribute-
  ;; refs mode (i.e. they're not in the user-installed schema, but the
  ;; transactor + query planner must know their properties). Historically
  ;; only carried the four entries below — but `:db/txInstant` was missing
  ;; `:db/index true` even though it IS indexed both in `ref-implicit-schema`
  ;; and in `implicit-schema-spec` (schema.cljc). The `:db/index` omission
  ;; meant `(dbu/indexing? db :db/txInstant)` returned false, which silently
  ;; broke the planner's AVET pushdown for predicates pivoting on these
  ;; attrs (e.g. `[(<= ?vf ?at)]` after `[?tx :db.valid/from ?vf]` produced
  ;; 0 results because the pushdown bounds were computed but the seek path
  ;; treated the attr as non-indexed).
  ;;
  ;; The fix: declare the `:db/index true` flag here too so rschema is
  ;; consistent across modes. Bitemporal-v1 also adds `:db.valid/from` and
  ;; `:db.valid/to`, which join `:db/txInstant` as AVET-indexed tx-meta.
  ;; Note: `:db/txInstant` is deliberately NOT flagged `:db/index true`
  ;; here even though `system-schema` (above) and `implicit-schema-spec`
  ;; (schema.cljc) declare it as such. Flipping it on would land every
  ;; tx's `:db/txInstant` datom in AVET — a semantic change that ripples
  ;; through existing tests + breaks the existing `:db/txInstant`-by-tx
  ;; lookup path. Bitemporal v1 keeps that as-is and only graduates
  ;; `:db.valid/from` / `:db.valid/to`, which are the new tx-meta attrs
  ;; the planner needs to AVET-seek.
  {:db/ident      {:db/unique :db.unique/identity}
   :db/txInstant  {:db/noHistory true}
   :db.valid/from {:db/index true}
   :db.valid/to   {:db/index true}
   :dh.ref/db     {:db/index true}
   :dh.ref/value  {:db/index true}
   :db.entity/attrs {:db/cardinality :db.cardinality/many}
   :db.entity/preds {:db/cardinality :db.cardinality/many}
   :db.attr/preds {:db/cardinality :db.cardinality/many}})

(def ^:const ref-implicit-schema
  "Maps attribute names to the attribute's specification"
  (reduce
   (fn [m {:keys [db/ident] :as attr}]
     (when ident
       (assoc m ident (dissoc attr :db/ident))))
   {}
   system-schema))
