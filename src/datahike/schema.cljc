(ns ^:no-doc datahike.schema
  (:require [clojure.spec.alpha :as s]
            [datahike.array :as arr]
            [datahike.constants :as c]
            [datahike.datom]
            [datahike.time :as time]
            [datahike.value :as value]
            ;; cljs bigdec values are fress `Bigdec` (unscaled js/BigInt + scale) —
            ;; the same type konserve round-trips via the Fressian BIGDEC (0xC7)
            ;; handlers. Recognise it so :db.type/bigdec accepts a real decimal in
            ;; the browser instead of rejecting everything (the previous
            ;; `(complement any?)` placeholder). Arrives transitively via konserve
            ;; (≥ the release carrying fress 0.4.317), like `fress.api` already does.
            #?(:cljs [fress.impl.bigdec :as fbd]))
  #?(:clj (:import [datahike.datom Datom])))

(s/def :db.type/id #?(:clj #(or (= (class %) java.lang.Long) string?)
                      :cljs #(or (and (number? %)
                                      (js/Number.isSafeInteger %))
                                 string?)))

;; db types
(s/def :db.type/bigdec #?(:cljs fbd/bigdec?
                          :clj decimal?))
(s/def :db.type/bigint #?(:clj integer?
                          :cljs #(or (integer? %)
                                     (= js/BigInt (type %)))))
(s/def :db.type/boolean boolean?)
(s/def :db.type/bytes arr/bytes?)
(s/def :db.type/double double?)
(s/def :db.type/float float?)
(s/def :db.type/number number?)
(s/def :db.type/instant #?(:clj #(= (class %) java.util.Date)
                           :cljs inst?))
;; Moments with nanoseconds, and calendar days without a time zone.
(s/def :db.type/timestamp time/timestamp?)
(s/def :db.type/date time/date?)
(s/def :db.type/keyword keyword?)
(s/def :db.type/long #?(:clj #(= (class %) java.lang.Long)
                        :cljs #(js/Number.isSafeInteger %)))
(s/def :db.type/ref :db.type/id)
(s/def :db.type/string string?)
(s/def :db.type/symbol symbol?)
(s/def :db.type/uuid uuid?)
(s/def :db.type/tuple vector?)
;; Primitive numeric arrays — a whole embedding/signal vector as one scalar
;; value. JVM float[]/double[]; JS Float32Array/Float64Array. Compared
;; by their elements, see `datahike.value`.
(s/def :db.type/float-array arr/float-array?)
(s/def :db.type/double-array arr/double-array?)

(def builtin-value-types
  #{:db.type/bigdec
    :db.type/bigint
    :db.type/boolean
    :db.type/bytes
    :db.type/float-array
    :db.type/double-array
    :db.type/double
    :db.type/float
    :db.type/number
    :db.type/instant
    :db.type/timestamp
    :db.type/date
    :db.type/keyword
    :db.type/long
    :db.type/ref
    :db.type/string
    :db.type/symbol
    :db.type/uuid
    :db.type/store-ref
    :db.type/value
    :db.type/tuple
    :db.type/cardinality
    :db.type.install/attribute
    :db.type/valueType
    :db.type/unique})

(s/def :db.type/value builtin-value-types)

;; :db.type/store-ref — a UUID that NAMES AN OBJECT: a blob, an out-of-line payload.
;; The ONE thing it adds over :db.type/uuid is that the garbage collector MARKS it,
;; so the object it names is known to be live (`key-bearing-value-types` below).
;;
;; It deliberately does NOT say where the bytes are. They may be in this database's
;; konserve store — then `gc-storage!` spares and reclaims them for you — or in a raw
;; S3 prefix a browser uploads to with a presigned URL, in which case
;; `datahike.gc/reachable-store-refs` hands you the live set and you sweep it. Same
;; type, same mark, two deployments.
;;
;; The id must PIN THE CONTENT (`datahike.blob/blob-id`). A store-ref is dereferenced
;; when you read it — including `as-of` an old transaction — so a mutable pointer
;; would hand an old read whatever is behind it NOW. See doc/store-refs.md.
;;
;; NOT for structured data. A store-ref is for bytes with no queryable structure — a
;; PDF, an image, model weights. If you would ever filter or join on something INSIDE
;; the value it is a document, not a blob: transact it as datoms
;; (`datahike.experimental.unstructured`) or index it with a secondary index. Datoms
;; are already sparse, so you never had to declare your fields — blobbing structured
;; data buys no flexibility you did not already have, and costs you the indices.
(s/def :db.type/store-ref uuid?)

(def key-bearing-value-types
  "Value types whose values NAME AN OBJECT in a store, so the collector must mark
   them or the sweep deletes objects a datom still references.

   The GC mark scans the datoms of attributes declared with one of these — and ONLY
   those, so a database that uses none pays nothing (`datahike.gc/store-refs`). For
   every type here the VALUE IS THE KEY; nothing more elaborate has been needed."
  #{:db.type/store-ref})

;; TODO: add bytes

(s/def :db.type/cardinality #{:db.cardinality/one :db.cardinality/many})
(s/def :db.type/unique #{:db.unique/identity :db.unique/value})

;; only for old datomic compliance, will be part of partioning in the future
(s/def :db.type.install/_attribute #{:db.part/tx :db.part/db :db.part/user})

(s/def ::schema-attribute #{:db/id :db/ident :db/isComponent :db/noHistory :db/valueType :db/cardinality :db/unique :db/index :db.install/_attribute :db/doc :db/tupleAttrs  :db/tupleType :db/tupleTypes :db.secondary/only :db/maxLength :db.attr/preds :db/formerIdents})

(s/def ::secondary-index-attribute #{:db.secondary/type :db.secondary/attrs :db.secondary/config :db.secondary/status :db.secondary/building-since-tx})

(s/def ::entity-spec-attribute #{:db/ensure :db.entity/attrs :db.entity/preds})
;; ADR — bitemporal v1: :db.valid/from and :db.valid/to graduate from
;; userland tx-meta into datahike system schema. They are tx-attached
;; (every datom in a tx inherits its tx's vt window) and AVET-indexed
;; so the query planner can seek into them.
(s/def ::meta-attribute #{:db/txInstant :db/retracted :db/noCommit
                          :db.valid/from :db.valid/to})

(s/def ::schema (s/keys :req [:db/ident :db/valueType :db/cardinality]
                        :opt [:db/id :db/unique :db/index :db.install/_attribute :db/doc :db/noHistory :db/tupleType :db/tupleTypes :db.secondary/only :db/maxLength :db.attr/preds]))

(s/def ::entity-spec (s/keys :opt [:db.entity/attrs :db.entity/preds]))

(s/def ::enum (s/keys :req [:db/ident]))

(def required-keys #{:db/ident :db/valueType :db/cardinality})

(s/def :db.secondary/status-type #{:building :ready :disabled})
(s/def :db.type/any any?)

(def ^:const implicit-schema-spec {:dh.ref/db {:db/valueType   :db.type/uuid
                                               :db/cardinality :db.cardinality/one
                                               :db/index       true}
                                   :dh.ref/attr {:db/valueType   :db.type/keyword
                                                 :db/cardinality :db.cardinality/one}
                                   :dh.ref/value {:db/valueType   :db.type/string
                                                  :db/cardinality :db.cardinality/one
                                                  :db/index       true}
                                   :dh.ref/temporal {:db/valueType   :db.type/string
                                                     :db/cardinality :db.cardinality/one}
                                   :dh.ref/type {:db/valueType   :db.type/keyword
                                                 :db/cardinality :db.cardinality/one}
                                   :db.secondary/type {:db/valueType   :db.type/keyword
                                                       :db/cardinality :db.cardinality/one}
                                   :db.secondary/attrs {:db/valueType   :db.type/tuple
                                                        :db/cardinality :db.cardinality/one}
                                   :db.secondary/config {:db/valueType   :db.type/any
                                                         :db/cardinality :db.cardinality/one}
                                   :db.secondary/status {:db/valueType   :db.type/keyword
                                                         :db/cardinality :db.cardinality/one}
                                   :db.secondary/building-since-tx {:db/valueType   :db.type/long
                                                                    :db/cardinality :db.cardinality/one}
                                   :db/ident {:db/valueType   :db.type/keyword
                                              :db/unique      :db.unique/identity
                                              :db/cardinality :db.cardinality/one}
                                   :db/valueType {:db/valueType   :db.type/value
                                                  :db/unique      :db.unique/identity
                                                  :db/cardinality :db.cardinality/one}
                                   :db/id {:db/valueType   :db.type/id
                                           :db/unique      :db.unique/identity
                                           :db/cardinality :db.cardinality/one}
                                   :db/cardinality {:db/valueType   :db.type/cardinality
                                                    :db/unique      :db.unique/identity
                                                    :db/cardinality :db.cardinality/one}
                                   :db/index {:db/valueType   :db.type/boolean
                                              :db/unique      :db.unique/identity
                                              :db/cardinality :db.cardinality/one}
                                   :db/unique {:db/valueType   :db.type/unique
                                               :db/unique      :db.unique/identity
                                               :db/cardinality :db.cardinality/one}
                                   :db/isComponent {:db/valueType :db.type/boolean
                                                    :db/unique :db.unique/identity
                                                    :db/cardinality :db.cardinality/one}
                                   :db/noHistory {:db/valueType :db.type/boolean
                                                  :db/unique :db.unique/identity
                                                  :db/cardinality :db.cardinality/one}
                                   :db.secondary/only {:db/valueType :db.type/boolean
                                                       :db/cardinality :db.cardinality/one}
                                   ;; Attribute-value constraints (opt-in). :db/maxLength is a
                                   ;; declarative string-length bound; :db.attr/preds names value
                                   ;; predicates (registry keywords or, on clj, resolvable symbols),
                                   ;; many-valued. Both enforced on assertion in transact-add.
                                   :db/maxLength {:db/valueType :db.type/long
                                                  :db/cardinality :db.cardinality/one}
                                   ;; symbol-typed (like :db.entity/preds) so many-valued
                                   ;; preds stay homogeneous — the datom index compares
                                   ;; values directly and can't order keyword-vs-symbol.
                                   :db.attr/preds {:db/valueType :db.type/symbol
                                                   :db/cardinality :db.cardinality/many}
                                   :db/txInstant {:db/valueType :db.type/instant
                                                  :db/unique :db.unique/identity
                                                  :db/index true
                                                  :db/cardinality :db.cardinality/one}
                                   ;; Bitemporal valid-time tx-meta — see ::meta-attribute above.
                                   ;; Half-open interval [from, to). Both AVET-indexed.
                                   :db.valid/from {:db/valueType :db.type/instant
                                                   :db/index true
                                                   :db/cardinality :db.cardinality/one}
                                   :db.valid/to   {:db/valueType :db.type/instant
                                                   :db/index true
                                                   :db/cardinality :db.cardinality/one}
                                   :db/noCommit  {:db/valueType :db.type/boolean
                                                  :db/unique :db.unique/identity
                                                  :db/cardinality :db.cardinality/one}
                                   :db/retracted {:db/valueType :db.type/long
                                                  :db/unique :db.unique/identity
                                                  :db/cardinality :db.cardinality/many}
                                   :db/ensure {:db/valueType :db.type/keyword
                                               :db/cardinality :db.cardinality/one}
                                   :db.entity/attrs {:db/valueType :db.type/keyword
                                                     :db/cardinality :db.cardinality/many}
                                   :db.entity/preds {:db/valueType :db.type/symbol
                                                     :db/cardinality :db.cardinality/many}
                                   :db/doc {:db/valueType :db.type/string
                                            :db/index true
                                            :db/cardinality :db.cardinality/one}
                                   :db.install/_attribute {:db/valueType   :db.type.install/_attribute
                                                           :db/unique      :db.unique/identity
                                                           :db/cardinality :db.cardinality/one}
                                   :db/tupleType {:db/valueType :db.type/value
                                                  :db/cardinality :db.cardinality/one}
                                   :db/tupleTypes {:db/valueType :db.type/tuple
                                                   :db/tupleType :db.type/keyword
                                                   :db/cardinality :db.cardinality/one}
                                   :db/tupleAttrs {:db/valueType :db.type/tuple
                                                   :db/tupleType :db.type/keyword
                                                   :db/cardinality :db.cardinality/one}})
(s/def :db/helpers #{:db.install/attribute :db})
(s/def :db.part/types #{:db.part/tx :db.part/db :db.part/user})

(s/def :db.meta/attributes #{:db/txInstant :db.valid/from :db.valid/to})

(s/def ::sys-idents (s/or :value :db.type/value
                          :cardinality :db.type/cardinality
                          :parts :db.part/types
                          :helpers :db/helpers
                          :meta :db.meta/attributes
                          :unique :db.type/unique))

(def schema-keys #{:db/ident :db/isComponent :db/noHistory :db/valueType :db/cardinality :db/unique :db/index :db.install/_attribute :db/doc :db/tupleType :db/tupleTypes :db/tupleAttrs
                   :db.secondary/type :db.secondary/attrs :db.secondary/config :db.secondary/status :db.secondary/building-since-tx
                   :db.secondary/only :db/maxLength :db.attr/preds})

(s/def ::old-schema-val (s/keys :req [:db/valueType :db/cardinality]
                                :opt [:db/ident :db/unique :db/index :db.install/_attribute :db/doc :db/noHistory :db/maxLength :db.attr/preds]))

(s/def ::old-schema-key keyword?)

(s/def ::old-schema (s/nilable (s/map-of ::old-schema-key ::old-schema-val)))

(defn old-schema-valid? [schema]
  (s/valid? ::old-schema schema))

(defn explain-old-schema [schema]
  (s/explain-data ::old-schema schema))

(defn meta-attr? [a-ident]
  (s/valid? ::meta-attribute a-ident))

(defn schema-attr? [a-ident]
  (s/valid? ::schema-attribute a-ident))

(defn sys-ident? [a-ident]
  (s/valid? ::sys-idents a-ident))

(defn entity-spec-attr? [a-ident]
  (s/valid? ::entity-spec-attribute a-ident))

(defn secondary-index-attr? [a-ident]
  (s/valid? ::secondary-index-attribute a-ident))

;; Cross-database reference attrs (datahike.reference) — system-installed
;; USER-DATA attrs: transactable without user schema (see the
;; :schema-mode gate in db.utils), type-validated against
;; implicit-schema-spec, but NOT schema-entities (no `schema?` datom
;; classification).
(s/def ::reference-attribute #{:dh.ref/db :dh.ref/attr :dh.ref/value
                               :dh.ref/temporal :dh.ref/type})

(defn reference-attr? [a-ident]
  (s/valid? ::reference-attribute a-ident))

;; ---------------------------------------------------------------------------
;; One representation per declared type
;;
;; An index node does not say which type an attribute declares, so a value has to
;; carry its type itself. Conversions that keep the value are made; a value that
;; would change is refused.

#?(:clj
   (defn- whole->floating
     "The double or float equal to the integer `n`, or nil."
     [n floating]
     (let [d (floating n)]
       (when (and (not (Double/isInfinite (double d)))
                  (zero? (.compareTo (java.math.BigDecimal. (double d)) (bigdec n))))
         d))))

(defn- convert
  "`v` in the representation of `value-type`, or nil if that needs another value."
  [value-type v]
  #?(:clj
     (case value-type
       :db.type/long   (when (and (integer? v) (<= Long/MIN_VALUE v Long/MAX_VALUE)) (long v))
       :db.type/double (cond (float? v)   (double v)
                             (integer? v) (whole->floating v #(.doubleValue ^Number %)))
       :db.type/float  (cond (instance? Float v) v
                             (float? v)   (let [f (.floatValue ^Number v)]
                                            (when (zero? (Double/compare (double f) (double v))) f))
                             (integer? v) (whole->floating v #(.floatValue ^Number %)))
       :db.type/bigint (when (integer? v) (bigint v))
       :db.type/bigdec (cond (decimal? v) v
                             (integer? v) (bigdec v))
       :db.type/number (cond (instance? BigInteger v) (bigint v)
                             (int? v)    (long v)
                             (number? v) v)
       :db.type/instant   (time/->instant v)
       :db.type/timestamp (time/->timestamp v)
       :db.type/date      (time/->date v)
       nil)
     :cljs
     (case value-type
       :db.type/bytes (when (arr/bytes? v) (arr/plain-bytes v))
       :db.type/float (when (and (number? v) (or (js/isNaN v) (== v (js/Math.fround v)))) v)
       :db.type/instant   (time/->instant v)
       :db.type/timestamp (time/->timestamp v)
       :db.type/date      (time/->date v)
       nil)))

(def ^:private converted-types
  #?(:clj  #{:db.type/long :db.type/double :db.type/float :db.type/bigint :db.type/bigdec :db.type/number
             :db.type/instant :db.type/timestamp :db.type/date}
     :cljs #{:db.type/bytes :db.type/float :db.type/instant :db.type/timestamp :db.type/date}))

(defn declared-type [a-ident schema]
  (or (:db/valueType (get implicit-schema-spec a-ident))
      (:db/valueType (get schema a-ident))))

(def ^:private kinds
  (into {} (for [[example types] [[true [:db.type/boolean]]
                                  [1    [:db.type/long :db.type/ref :db.type/bigint :db.type/bigdec
                                         :db.type/double :db.type/float :db.type/number]]
                                  [(time/of-epoch 0 0) [:db.type/instant :db.type/timestamp]]
                                  [(time/of-epoch-day 0) [:db.type/date]]
                                  [""   [:db.type/string]]
                                  [:a   [:db.type/keyword]]
                                  ['a   [:db.type/symbol]]
                                  [#uuid "00000000-0000-0000-0000-000000000000" [:db.type/uuid]]
                                  [[]   [:db.type/tuple]]]
                 t types]
             [t (value/kind example)])))

(defn value-kind
  "The `datahike.value/kind` of all values of an attribute of `value-type`, or nil
   if it is not known to be one."
  [value-type]
  (get kinds value-type))

(defn conform-value
  "`v` as an attribute of `value-type` stores it, or nil if it is not a value of
   that type. An attribute without a type stores what it is given."
  [value-type v]
  (cond
    (nil? value-type)                      v
    (contains? converted-types value-type) (convert value-type v)
    (s/valid? value-type v)                v))

(defn slot-types
  "The declared types of the `n` slots of a tuple attribute, or nil for a
   composite one, whose slots hold values of other attributes."
  [{:keys [db/tupleType db/tupleTypes]} n]
  (cond tupleType  (repeat n tupleType)
        tupleTypes (when (= n (count tupleTypes)) tupleTypes)))

(defn conform-tuple
  "The tuple `v` with every slot as its type stores it. A slot that has no such
   value stays as given; `datahike.db.transaction/check-tuple` refuses it."
  [attr-schema v]
  (if-let [types (slot-types attr-schema (count v))]
    ;; not `(empty v)`: a vector of primitives would convert the slots back
    (into []
          (map (fn [t x] (let [c (conform-value t x)] (if (nil? c) x c)))
               types v))
    v))

(defn stored-form
  "`v` as attribute `a-ident` holds it in an index, or nil if it cannot hold it.
   For values that are looked up or were recorded earlier: only representations
   are converted, whether `v` suits the attribute otherwise is not checked."
  [schema a-ident v]
  (let [form       (fn [t x] (if (contains? converted-types t) (convert t x) x))
        value-type (declared-type a-ident schema)]
    (if (and (= :db.type/tuple value-type) (vector? v))
      (let [{:keys [db/tupleAttrs] :as attr-schema} (get schema a-ident)
            types (or (slot-types attr-schema (count v))
                      (when (= (count v) (count tupleAttrs))
                        (map #(declared-type % schema) tupleAttrs)))
            slots (if types (mapv form types v) v)]
        (when-not (some true? (map (fn [x slot] (and (some? x) (nil? slot))) v slots))
          slots))
      (form value-type v))))

(defn- suits
  "`v` as a value of `value-type` is stored, or nil if it is none."
  [value-type v]
  (case value-type
    ;; an entity: negative ids are temporary
    :db.type/ref (when (and (int? v) (not (neg? v))) v)
    (conform-value value-type v)))

(def ^:private by-name-types #{:db.type/value :db.type/cardinality :db.type/unique :db.type/any :db.type/id
                               :db.type.install/attribute :db.type.install/_attribute})

(defn suiting-form
  "`v` as attribute `a-ident` holds it, or nil if it does not suit the attribute's
   declaration. Limits and predicates are not checked: they hold for what is
   written after them. Nor are the slots of a composite tuple, see
   `recorded-value`."
  [schema a-ident v]
  (let [{:db/keys [tupleType tupleTypes tupleAttrs] :db.secondary/keys [only]} (get schema a-ident)
        value-type (declared-type a-ident schema)]
    (cond
      ;; the index has a hash instead
      (and only (string? v) (parse-uuid v)) v
      (or (nil? value-type) (by-name-types value-type) (= :db.secondary/attrs a-ident) tupleAttrs)
      (stored-form schema a-ident v)
      (not= :db.type/tuple value-type) (suits value-type v)
      (not (vector? v))                nil
      (or tupleType tupleTypes)
      (when-let [types (when (or tupleTypes (<= (count v) 8)) (slot-types (get schema a-ident) (count v)))]
        (let [slots (mapv (fn [t x]
                            ;; a transaction takes a name there too, as it is
                            (if (and (= :db.type/ref t) (not (int? x))) (conform-value t x) (suits t x)))
                          types v)]
          (when (every? some? slots) slots)))
      :else                            (stored-form schema a-ident v))))

(defn unsuited!
  "Refuse `v`, recorded in a datom or dump."
  [schema a-ident v]
  (let [value-type (declared-type a-ident schema)]
    (throw (ex-info (str "The recorded value " (pr-str v) " of " a-ident " is not one of its declared type "
                         value-type ".")
                    {:error :transact/schema :attribute a-ident :value v :db/valueType value-type}))))

(defn recorded-value
  "`suiting-form` of a value recorded in a datom or dump. Throws if there is none.
   The slots of a composite tuple are nil or values of its components."
  [schema a-ident v]
  (let [components (:db/tupleAttrs (get schema a-ident))
        stored (if components
                 (when (and (vector? v) (= (count v) (count components)))
                   (let [slots (mapv (fn [component x] (when (some? x) (suiting-form schema component x))) components v)]
                     (when (every? true? (map (fn [x slot] (= (nil? x) (nil? slot))) v slots)) slots)))
                 (suiting-form schema a-ident v))]
    (if (nil? stored) (unsuited! schema a-ident v) stored)))

(defn instant? [db ^Datom datom schema]
  (let [a-ident ((:ref-ident-map db) (.-a datom))
        schema (if (or (meta-attr? a-ident) (schema-attr? a-ident))
                 implicit-schema-spec
                 schema)]
    (= (get-in schema [a-ident :db/valueType]) :db.type/instant)))

(defn schema-entity? [entity]
  (some #(contains? entity %) schema-keys))

(defn defines-schema-entity?
  "Is `a-ident` an attribute that only a schema entity has: an attribute, or a
   secondary index?"
  [a-ident]
  (or (= :db/valueType a-ident) (= :db/cardinality a-ident) (= :db.secondary/type a-ident)))

(defn secondary-index-entity? [entity]
  (contains? entity :db.secondary/type))

(defn schema? [schema]
  (s/valid? ::schema schema))

(defn describe-type [schema-type]
  ;; The "Bad entity value ..." error shows the user the enumeration of legal value
  ;; types. `:db.type/value` is now defined by reference to `builtin-value-types`, so
  ;; `s/describe` renders that var rather than the alternatives — build the enum here.
  (if (= schema-type :db.type/value)
    (into (sorted-set) builtin-value-types)
    (s/describe schema-type)))

(defn key-bearing-misuse
  "Reasons this schema entity would let the collector delete live data, or nil.

   A key-bearing value type (`:db.type/store-ref`) NAMES an object in the store. The
   collector keeps such an object alive by scanning the datoms of attributes declared
   with that type. Two shapes defeat that scan, both silently — so they are rejected
   rather than documented:

   TUPLES. A `:db/tupleType` / `:db/tupleTypes` value is a vector on a
   `:db.type/tuple` attribute. The attribute's OWN valueType is the builtin tuple, so
   the mark scans by valueType and the keys nested inside the vector are invisible to
   it: the objects get swept while the datom still names them.

   :db/noHistory. Retracted values of a `:db/noHistory` attribute are not retained
   in the temporal indices. Under `:keep-history? true` an `as-of` read can still
   reach the retracted datom, but the object it names has been collected — a
   dangling reference in history."
  [{:keys [db/valueType db/tupleType db/tupleTypes db/noHistory] :as _entity}]
  (let [key-bearing? (fn [t] (contains? key-bearing-value-types t))
        nested       (cond-> (set tupleTypes)
                       tupleType (conj tupleType))]
    (cond
      (some key-bearing? nested)
      (str "a tuple cannot hold " (pr-str (first (filter key-bearing? nested)))
           ": the collector marks store-naming values by attribute valueType, and a"
           " tuple's valueType is :db.type/tuple — the keys inside it would be"
           " invisible to the mark and their objects would be swept while still"
           " referenced. Give the reference its own attribute.")

      (and noHistory (key-bearing? valueType))
      (str ":db/noHistory cannot be combined with " (pr-str valueType)
           ": retracted values are not retained in the temporal indices, so under"
           " :keep-history? the object a retracted reference names would be"
           " collected while an as-of read can still reach the datom naming it."))))

(defn find-invalid-schema-updates [entity attr-schema]
  (reduce-kv
   (fn [m attr-def new-value]
     (let [old-value (get-in attr-schema [attr-def])]
       (when (not= old-value new-value)
         (case attr-def
           ;; A first type is checked against the data, a change refused.
           (:db/valueType :db/tupleAttrs :db/tupleType :db/tupleTypes)
           (when (some? (:db/valueType attr-schema))
             (assoc m attr-def [old-value new-value]))

           :db/cardinality
           ;; Prohibit update from :db.cardinality/one to :db.cardinality/many, if there is a :db/unique constraint.
           (when (and (= new-value :db.cardinality/many)
                      (#{:db.unique/value :db.unique/identity} (:db/unique attr-schema)))
             (assoc m attr-def [old-value new-value]))

           :db/unique
           ;; Adding :db/unique to an existing cardinality-one attribute is
           ;; supported: the end-of-transaction backfill migration populates
           ;; AVET for pre-existing datoms and verifies uniqueness (see
           ;; assess-schema-transition :unique-backfill and
           ;; transaction/backfill-enabled-indices). Only unique on a
           ;; cardinality-many attribute stays invalid.
           (when (not= :db.cardinality/one (or (:db/cardinality entity) (:db/cardinality attr-schema) :db.cardinality/one))
             (assoc m attr-def [old-value new-value]))

           :db/index
           ;; Both directions are handled by the end-of-transaction AVET
           ;; migration. Enabling backfills existing values; disabling first
           ;; removes the attribute's complete current AVET slice, so later
           ;; retractions cannot strand stale entries.
           (when-not (or (true? new-value) (false? new-value))
             (assoc m attr-def [old-value new-value]))

           ;; Always allow these attributes to be updated.
           :db/doc nil
           :db/noHistory nil
           :db/isComponent nil

           ;; Attribute-value constraints may be added or changed on an
           ;; existing attribute; they only affect future assertions.
           :db/maxLength nil
           :db.attr/preds nil
           :db/formerIdents nil

           ;; Secondary index: monotonic status transitions only
           ;; :building → :ready → :disabled (no going back)
           :db.secondary/status
           (let [valid-transitions {:building #{:ready :disabled}
                                    :ready    #{:disabled}}]
             (when-not (contains? (get valid-transitions old-value) new-value)
               (assoc m attr-def [old-value new-value])))
           :db.secondary/building-since-tx nil

           (assoc m attr-def [old-value new-value])))))
   {}
   (dissoc entity :db/id)))

(def attr-defining-keys
  "Schema keys that make an entry define an ATTRIBUTE (as opposed to an enum
   ident, a doc-only entity, or an entity-spec). An entry carrying any of
   these must be complete (:db/valueType + :db/cardinality) in a
   database with :schema-mode :closed."
  #{:db/valueType :db/cardinality :db/unique :db/index :db/noHistory
    :db/tupleAttrs :db/tupleType :db/tupleTypes :db/isComponent})

(def ^:private always-allowed-schema-keys
  "Schema-entry keys whose change never needs a transition rule or data scan.
   The value-constraint keys (:db/maxLength, :db.attr/preds) belong here with
   their sibling :db.entity/preds: they are enforced on assertion only, so
   adding or changing one never invalidates existing (or history) datoms —
   it is a valid post-hoc addition to an already-defined attribute."
  #{:db/doc :db/isComponent :db/noHistory :db/ident :db/formerIdents
    :db/maxLength :db.attr/preds
    :db.entity/attrs :db.entity/preds :db.secondary/building-since-tx})

(defn assess-schema-transition
  "Assess a schema entry TRANSITION on the RESULTING state: `old-entry` is the
   entry before the transaction, `new-entry` after it (nil = entry removed).
   Pure and data-independent — the caller performs the returned data checks
   against the database.

   This is the state-based successor of `find-invalid-schema-updates`, which
   compares a transacted DELTA against the pre-tx schema and therefore only
   guards the entity-map transaction path in the order the datoms happen to
   arrive. Assessing old→new resulting entries at the end of the transaction
   loop covers raw datom vectors, partial updates, retracts and adversarial
   datom order uniformly (the same chokepoint discipline as
   `key-bearing-misuse` in update-schema and the cross-tx vt-window guard).

   Returns {:invalid {key [old new]}     ;; unconditional violations
            :data-checks #{...}}         ;; checks the caller runs against data:
     :attr-used?       — reject when the attribute has current or history
                         datoms (valueType change, tuple-def change, entry
                         removal)
     :typed?           — reject when a current value is not one
                         of the type that the attribute now declares first
     :single-valued?   — reject when some entity has >1 current value
                         (cardinality many→one)
     :index-backfill   — :db/index enabled on an existing attribute; the
                         caller must populate AVET for pre-existing datoms
     :unique-backfill  — :db/unique added; the caller must verify existing
                         values are distinct, then populate AVET"
  [old-entry new-entry closed?]
  (let [old (or old-entry {})
        new (or new-entry {})
        changed? (fn [k] (not= (get old k) (get new k)))
        ;; A brand-new entry is a DECLARATION, not a transition: the existing
        ;; create-time semantics (validate-schema, implicit defaults, tuple
        ;; nil-filling for undeclared refs, unique on card-many) stay as they
        ;; are, and datoms co-transacted with the declaration are written
        ;; under it. Transition rules and data checks apply only when the
        ;; entry existed before the transaction.
        transition? (some? old-entry)
        ;; A secondary declaration names an optional derived generation, not a
        ;; primary datom attribute. Removing the complete declaration is the
        ;; supported DROP operation: the new Datahike root omits its generation
        ;; address while historical roots retain theirs. Partial removal
        ;; remains invalid below.
        secondary-removal? (and transition?
                                (nil? new-entry)
                                (:db.secondary/type old)
                                (:db.secondary/attrs old))
        invalid
        (cond-> {}
          ;; Completeness (closed): an attribute-defining entry must carry
          ;; valueType and cardinality once the transaction settles.
          (and closed?
               (some? new-entry)
               (some #(contains? new %) attr-defining-keys)
               (not (and (:db/valueType new) (:db/cardinality new))))
          (assoc :db/valueType-and-cardinality-required
                 [(select-keys old [:db/valueType :db/cardinality])
                  (select-keys new [:db/valueType :db/cardinality])])

          ;; one→many under a unique constraint
          (and transition?
               (changed? :db/cardinality)
               (= (:db/cardinality new) :db.cardinality/many)
               (#{:db.unique/value :db.unique/identity} (:db/unique new)))
          (assoc :db/cardinality [(:db/cardinality old) (:db/cardinality new)])

          ;; ADDING unique to a cardinality-many attribute. Changing an
          ;; existing unique (identity↔value) is allowed regardless of
          ;; cardinality — the long-standing contract (see schema-test
          ;; "Allow to update :db/unique only if it already exists"). An
          ;; absent cardinality is implicitly one in an open database.
          (and transition?
               (some? new-entry)
               (:db/unique new)
               (not (:db/unique old))
               (some? (:db/cardinality new))
               (not= :db.cardinality/one (:db/cardinality new)))
          (assoc :db/unique [(:db/unique old) (:db/unique new)])

          ;; secondary-index status: monotonic transitions only
          (and (not secondary-removal?)
               (changed? :db.secondary/status)
               (contains? old :db.secondary/status)
               (not (contains? (get {:building #{:ready :disabled}
                                     :ready    #{:disabled}}
                                    (:db.secondary/status old))
                               (:db.secondary/status new))))
          (assoc :db.secondary/status
                 [(:db.secondary/status old) (:db.secondary/status new)])

          ;; any other db-namespaced key change is rejected (mirrors
          ;; find-invalid-schema-updates' strict default)
          (and transition? (not secondary-removal?))
          (merge (into {}
                       (keep (fn [k]
                               (when (and (keyword? k)
                                          (re-matches #"db(\..*)?" (or (namespace k) ""))
                                          (not (contains? always-allowed-schema-keys k))
                                          (not (contains? attr-defining-keys k))
                                          (not (#{:db.secondary/status} k))
                                          (changed? k))
                                 [k [(get old k) (get new k)]])))
                       (into #{} (concat (keys old) (keys new))))))
        data-checks
        (cond-> #{}
          ;; entry removed while the attribute may still have datoms
          (and transition? (nil? new-entry) (not secondary-removal?))
          (conj :attr-used?)

          ;; valueType CHANGE poisons existing (incl. history) datoms with
          ;; mixed types — comparators and predicates silently misbehave
          (and transition? (some? new-entry)
               (:db/valueType old) (changed? :db/valueType))
          (conj :attr-used?)

          ;; an attribute in use without a type declares one; an open database
          ;; can have used it earlier in the same transaction
          (and (or transition? (not closed?))
               (or (and (:db/valueType new) (nil? (:db/valueType old)))
                   (some (fn [k] (and (get new k) (nil? (get old k))))
                         [:db/tupleAttrs :db/tupleType :db/tupleTypes])))
          (conj :typed?)

          ;; tuple definition change invalidates existing tuple values
          (and transition? (some? new-entry)
               (some (fn [k] (and (contains? old k) (changed? k)))
                     [:db/tupleAttrs :db/tupleType :db/tupleTypes]))
          (conj :attr-used?)

          ;; enabling :db/index retroactively — AVET was not populated for
          ;; existing datoms; request the end-of-transaction backfill
          ;; migration (transaction/backfill-enabled-indices) instead of
          ;; requiring an unused attribute. A ref is indexed as well, but only
          ;; an open database gets here with data, and its first declaration
          ;; needs no permission.
          (and transition? (some? new-entry) (changed? :db/index) (:db/index new))
          (conj :index-backfill)

          ;; many→one with entities holding multiple values leaves state that
          ;; q/pull/entity disagree on (entity crashes). Data-checked (not
          ;; :attr-used?) because card-one enforcement reads EAVT, which
          ;; covers pre-existing datoms.
          ;; Without a cardinality an attribute has one value.
          (and (some? new-entry)
               (changed? :db/cardinality)
               (= (:db/cardinality old) :db.cardinality/many))
          (conj :single-valued?)

          ;; unique added retroactively: validate-datom checks uniqueness via
          ;; AVET, and datoms inserted before the attribute was unique/indexed
          ;; are not in AVET. The end-of-transaction backfill migration closes
          ;; that hole — it verifies existing values are distinct (raising on
          ;; duplicates) and then populates AVET, after which uniqueness is
          ;; enforceable exactly as for a declared-unique attribute.
          (and transition? (some? new-entry)
               (:db/unique new) (not (:db/unique old)))
          (conj :unique-backfill))]
    {:invalid invalid
     :data-checks data-checks}))

(defn is-system-keyword? [value]
  (and (or (keyword? value) (string? value))
       (if-let [ns (namespace (keyword value))]
         (= "db" (first (clojure.string/split ns #"\.")))
         false)))

(defn get-user-schema [{:keys [schema]}]
  (into {} (filter (fn [[ident _]] (and (keyword? ident) (not (c/system-idents ident))))) schema))
