(ns datahike.db.utils
  (:require
   [clojure.data]
   [is.simm.partial-cps.async :as pa #?@(:cljs [:refer-macros [async+sync async]]
                                         :clj [:refer [async+sync]])]
   [clojure.set :as set]
   [clojure.walk]
   [datahike.constants :as c :refer [e0 tx0 emax txmax]]
   [datahike.datom :refer [datom datom-tx index-type->cmp-quick]]
   [datahike.db.interface :as dbi]
   [datahike.index :as di]
   [datahike.schema :as ds]
   [datahike.tools :refer [merge-distinct-sorted-seqs
                           distinct-sorted-seq?]]
   [datahike.value :as value]
   [replikativ.logging :as log])
  #?(:cljs (:require-macros [datahike.datom :refer [datom]]))
  #?(:clj (:import [datahike.datom Datom])))

(defn attr-ident
  "The present name of `attr`, an attribute's id, name or earlier name. Datoms
   hold ids, `schema` and `rschema` have present names as keys."
  [db attr]
  (cond
    (not (number? attr))      (dbi/current-ident db attr)
    (= c/no-attribute attr)   nil
    :else                     (dbi/ident-for db attr :error-on-missing)))

(defn vt-mode-attr?
  "True when a covering secondary index is in valid-time (SCD2) mode — i.e. keys
   on more than `[e a v]`.

   For such an attribute a re-assertion is NOT redundant: an `IValidTimeAware`
   adapter stores SCD2 rows keyed by (entity, valid-time window), and
   `update-secondary-indices` hands it the in-progress tx's `:tx-meta`. The same
   `[e a v]` under a new `:db.valid/from` is a new version — the row it opens
   has to carry every column, including the ones whose values did not change.

   Reproducing that from the no-op path is not merely a matter of re-emitting
   the events: the stratum adapter builds each new row solely from the
   assertions it receives during the transaction (`pending-adds`, stratum.clj),
   with no merge from the previous row, so a suppressed restatement leaves that
   column nil. The full write runs for these attributes and is reported — which
   is the same rule as everywhere else, since for them the write really happens.

   The question is about how the index STORES, so it is answered from the
   schema. `IValidTimeAware` is a different property — a query capability, and
   an optional one: `secondary.cljc` says non-implementers stay correct via a
   generic post-hoc filter, while `-native-valid-time?` lets a persistent
   adapter instance opt into native query pushdown. Mid-transaction
   `:secondary-indices` holds a `TransientStratumIndex`, which does not expose
   that query protocol, so `sec/vt-aware?` would answer false exactly when this
   storage-layout question is asked."
  [db attr]
  (boolean
   (some #(get-in db [:schema % :db.secondary/config :valid-time])
         (get-in db [:rschema :db.secondary/index (attr-ident db attr)]))))

(defn #?@(:clj [^Boolean is-attr?]
          :cljs [^boolean is-attr?]) [db attr property]
  (contains? (dbi/-attrs-by db property) (attr-ident db attr)))

(defn attr-props
  "Value of `rschema` `property` for `attr` — the MAP-valued counterpart of
   `is-attr?`, which only answers whether an entry exists.

   The pair matters: without this, a caller needing the value hand-rolls
   `(get (dbi/-attrs-by db property) attr)` and silently loses the ident
   resolution `is-attr?` does. That is exactly how composite `:db/tupleAttrs`
   once came to be dropped — the guard resolved and said
   yes, then the lookup did not and found nothing."
  [db attr property]
  (get (dbi/-attrs-by db property) (attr-ident db attr)))

(defn attr-schema
  "The effective schema entry for `attr`, including Datahike's implicit
   built-in attributes.

   `dbi/-schema` deliberately contains installed user schema rather than the
   entire metaschema.  Callers concerned with an attribute's VALUE TYPE must
   nevertheless see built-ins such as `:db/tupleAttrs`, `:db/tupleTypes`, and
   `:db.secondary/attrs`.  Datomic models the first two as tuple-valued schema
   attributes; treating their vectors as lookup refs based on vector length is
   both ambiguous and wrong."
  [db attr]
  (let [ident (attr-ident db attr)
        installed (get (dbi/-schema db) ident)
        implicit (get ds/implicit-schema-spec ident)]
    ;; The system entry can also appear in `-schema`, but there
    ;; its valueType is stored as a numeric ref.  The canonical
    ;; implicit entry is ident-based and cannot be user-overridden, so prefer it.
    (when (or (map? installed) implicit)
      (merge (when (map? installed) installed) implicit))))

(defn #?@(:clj [^Boolean multival?]
          :cljs [^boolean multival?]) [db attr]
  (is-attr? db attr :db.cardinality/many))

(defn #?@(:clj [^Boolean ref?]
          :cljs [^boolean ref?]) [db attr]
  (is-attr? db attr :db.type/ref))

(defn #?@(:clj [^Boolean system-attrib-ref?]
          :cljs [^boolean system-attrib-ref?]) [db attr]
  (is-attr? db attr :db/systemAttribRef))

(defn #?@(:clj [^Boolean entity-valued?]
          :cljs [^boolean entity-valued?])
  "Is a value of `attr` the id of an entity, which a name or a lookup ref can
   stand for? That of a ref, and of `:db/valueType` and its like."
  [db attr]
  (or (ref? db attr) (system-attrib-ref? db attr)))

(defn #?@(:clj [^Boolean component?]
          :cljs [^boolean component?]) [db attr]
  (is-attr? db attr :db/isComponent))

(defn #?@(:clj [^Boolean indexing?]
          :cljs [^boolean indexing?]) [db attr]
  (is-attr? db attr :db/index))

(defn #?@(:clj [^Boolean secondary-only?]
          :cljs [^boolean secondary-only?]) [db attr]
  (is-attr? db attr :db.secondary/only))

(defn #?@(:clj [^Boolean no-history?]
          :cljs [^boolean no-history?]) [db attr]
  (is-attr? db attr :db/noHistory))

(defn #?@(:clj  [^Boolean tuple-source?]
          :cljs [^boolean tuple-source?])
  "Returns true if 'attr' is an attribute basis of a tuple attribute.
   E.g. ':a' is an attribute part of the tuple attribute ':a+b'.
   (tuple-source? :a) returns true."
  [db attr]
  (is-attr? db attr :db/attrTuples))

(defn #?@(:clj  [^Boolean tuple?]
          :cljs [^boolean tuple?])
  "Returns true if 'attr' is a tuple attribute.
   I.e., if 'attr' value is of type ':db.type/tuple'"
  [db attr]
  (= :db.type/tuple (:db/valueType (attr-schema db attr))))

(defn #?@(:clj [^Boolean reverse-ref?]
          :cljs [^boolean reverse-ref?])
  [ident]
  (cond
    (keyword? ident)
    (= \_ (nth (name ident) 0))

    (string? ident)
    (boolean (re-matches #"(?:([^/]+)/)?_([^/]+)" ident))

    (number? ident)
    false

    :else
    (log/raise "Bad attribute type: " ident ", expected keyword or string"
               {:error :transact/syntax, :attribute ident})))

(defn reverse-ref [ident]
  (cond
    (keyword? ident)
    (if (reverse-ref? ident)
      (keyword (namespace ident) (subs (name ident) 1))
      (keyword (namespace ident) (str "_" (name ident))))

    (string? ident)
    (let [[_ ns name] (re-matches #"(?:([^/]+)/)?([^/]+)" ident)]
      (if (= \_ (nth name 0))
        (if ns (str ns "/" (subs name 1)) (subs name 1))
        (if ns (str ns "/_" name) (str "_" name))))

    :else
    (log/raise "Bad attribute type: " ident ", expected keyword or string"
               {:error :transact/syntax, :attribute ident})))

(defn db? [x]
  (and (satisfies? dbi/ISearch x)
       (satisfies? dbi/IIndexAccess x)
       (satisfies? dbi/IDB x)))

(defn numeric-entid? [x]
  (and (integer? x) (not (neg? x))))

(defn- named-entid
  "The entity id that `x` is: 5 for 5, 5.0 and 5N, as in a query. nil if it is none."
  [x]
  (let [id (if (int? x) x (value/whole-number x))]
    (when (and (some? id) (not (neg? id))) id)))

(defn- lookup-key
  "Validate a non-numeric ID without doing I/O. Return the AVET key to
   resolve against this view, nil or the caller's explicit error sentinel."
  [db eid error-code]
  (cond
    (sequential? eid)
    (let [[attr value] eid]
      (cond
        (not= (count eid) 2)
        (or error-code
            (log/raise "Lookup ref should contain 2 elements: " eid
                       {:error :lookup-ref/syntax, :entity-id eid}))
        (not (is-attr? db attr :db/unique))
        (or error-code
            (log/raise "Lookup ref attribute should be marked as :db/unique: " eid
                       {:error :lookup-ref/unique, :entity-id eid}))
        (nil? value)
        nil
        :else
        eid))

    #?@(:cljs [(array? eid) (recur db (array-seq eid) error-code)])

    (keyword? eid)
    [:db/ident eid]

    :else
    (or error-code
        (log/raise "Expected number or lookup ref for entity id, got " eid
                   {:error :entity-id/syntax, :entity-id eid}))))

(defn require-entid [eid result error-code]
  (or result error-code
      (log/raise "Nothing found for entity id " eid
                 {:error :entity-id/missing
                  :entity-id eid})))

(defn open?
  "Does `db` take an attribute that is not declared?"
  [db]
  (= :open (:schema-mode (dbi/-config db))))

(defn value-kind
  "The `datahike.value/kind` of all values of attribute `a`, or nil if it can have
   values of several. The past of one that was declared late can have others than
   its type."
  [db a]
  (when-not (or (system-attrib-ref? db a) (and (open? db) (dbi/context-temporal? (dbi/-search-context db))))
    (ds/value-kind (ds/declared-type (attr-ident db a) (dbi/-schema db)))))

(defn lookup-entid
  "A unique ref may itself be named by a lookup ref. Resolve it on the
   original view before the physical index builds its two slice bounds."
  [db eid error-code read-opts]
  (async+sync #?(:clj true :cljs (not (false? (:sync? read-opts))))
              (let [named  (when (keyword? eid) (dbi/-ref-for db eid))
                    target (when-not named (lookup-key db eid error-code))]
                (if (or named (nil? target) (identical? target error-code))
                  (or named target)
                  (let [[a v] target
                        key (if (ref? db a)
                              [a (or (named-entid v)
                                     (require-entid v (pa/await (lookup-entid db v nil read-opts)) nil))]
                              (when (some? v) [a v]))]
                    (when key
                      (:e (first (pa/await (dbi/datoms db :avet key
                                                       #?@(:cljs [(when read-opts (assoc read-opts :limit 1))])))))))))))

(defn entid
  ([db eid] (entid db eid nil))
  ([db eid error-code]
   {:pre [(db? db)]}
   (or (named-entid eid)
       (lookup-entid db eid error-code nil)))
  #?(:cljs
     ([db eid error-code opts]
      (async+sync
       (not (false? (:sync? opts)))
       (or (named-entid eid)
           (pa/await (lookup-entid db eid error-code opts)))))))

(defn entid-strict
  ([db eid] (entid-strict db eid nil))
  ([db eid error-code]
   (require-entid eid (entid db eid error-code) error-code))
  #?(:cljs
     ([db eid error-code opts]
      (async+sync
       (not (false? (:sync? opts)))
       (require-entid eid (pa/await (entid db eid error-code opts)) error-code)))))

(defn entid-some [db eid]
  (when eid
    (entid-strict db eid)))

(defn attr-ref-or-ident
  "The id of `attr`, an attribute's name or id. An attribute that `db` does not
   have gets an id that no datom has."
  [db attr]
  (if (or (nil? attr) (number? attr))
    attr
    (dbi/ref-for db attr :no-match)))

(defn attr-info
  "The name and the id of an attribute, given one of them."
  ([db attr] (attr-info db attr :allow-missing))
  ([db attr missing-strategy]
   (if (number? attr)
     {:ident (dbi/ident-for db attr missing-strategy) :ref attr}
     {:ident (attr-ident db attr) :ref (attr-ref-or-ident db attr)})))

(defn- requires-declaration? [db a-ident]
  (and (not (open? db))
       (not (or (ds/meta-attr? a-ident) (ds/schema-attr? a-ident) (ds/entity-spec-attr? a-ident)
                (ds/secondary-index-attr? a-ident) (ds/reference-attr? a-ident)))))

(defn read-attribute
  "A forward lookup of an undeclared attribute is a miss. Never pass
   nil as a slice component, where it would mean every attribute."
  [db ident]
  (when (or (not (requires-declaration? db ident))
            (contains? (:db/ident (dbi/-rschema db)) (attr-ident db ident)))
    (attr-ref-or-ident db ident)))

(defn validate-attr-ident [a-ident at db]
  (when-not (keyword? a-ident)
    (log/raise "Bad entity attribute " a-ident " at " at ", expected a keyword"
               {:error :transact/syntax, :attribute a-ident, :context at}))
  (when (requires-declaration? db a-ident)
    (if-let [db-idents (:db/ident (dbi/-rschema db))]
      (let [attr (if (reverse-ref? a-ident)
                   (reverse-ref a-ident)
                   a-ident)]
        (when-not (db-idents (attr-ident db attr))
          (log/raise "Bad entity attribute " a-ident " at " at ", not defined in current schema"
                     {:error :transact/schema :attribute a-ident :context at})))
      (log/raise "No schema found in db."
                 {:error :transact/schema :attribute a-ident :context at}))))

(defn resolve-datom
  "A bound of an index slice; `default-tx` is `tx0` for the lower one. A lower
   bound with a given transaction is a retraction: a history sorts it before the
   assertion of the same value in the same transaction, so an assertion as the
   bound leaves it out."
  [db e a v t default-e default-tx]
  (let [{a-ident :ident a-db :ref} (attr-info db a :allow-missing)]
    (when a-ident (validate-attr-ident a-ident (list 'resolve-datom 'db e a v t) db))
    (datom
     (or (entid-some db e) default-e)                       ;; e
     a-db                                                   ;; a
     (if (and (some? v) (entity-valued? db a-ident))        ;; v
       (entid-strict db v)
       v)
     (or (entid-some db t) default-tx)                      ;; t
     (or (nil? t) (not= tx0 default-tx)))))                 ;; added

(defn components->pattern [db index [c0 c1 c2 c3] default-e default-tx]
  (case index
    :eavt (resolve-datom db c0 c1 c2 c3 default-e default-tx)
    :aevt (resolve-datom db c1 c0 c2 c3 default-e default-tx)
    :avet (resolve-datom db c2 c0 c1 c3 default-e default-tx)))

#?(:clj
   (deftype MergingIterator [^java.util.Comparator cmp ^java.util.Iterator as ^java.util.Iterator bs
                             ^:unsynchronized-mutable a ^:unsynchronized-mutable b]
     java.util.Iterator
     (hasNext [_] (or (some? a) (some? b)))
     (next [_]
       (cond
         (and (nil? a) (nil? b)) (throw (java.util.NoSuchElementException.))
         (or (nil? b) (and (some? a) (neg? (.compare cmp a b))))
         (let [x a] (set! a (when (.hasNext as) (.next as))) x)
         :else
         (let [x b] (set! b (when (.hasNext bs) (.next bs))) x)))))

(defn merge-datoms
  "Lazily merges `a` and `b`, which have no datom in common, in the order of an
   index; without `index-type` in no particular order."
  [index-type a b]
  (cond
    (empty? a) b
    (empty? b) a
    (nil? index-type) (concat a b)
    :else
    (let [cmp (index-type->cmp-quick index-type false)]
      #?(:cljs (merge-distinct-sorted-seqs cmp a b)
         :clj (let [as (.iterator ^Iterable a) bs (.iterator ^Iterable b)]
                (iterator-seq (MergingIterator. cmp as bs (.next as) (.next bs))))))))

(defn distinct-sorted-datoms? [index-type datoms]
  (when index-type
    (distinct-sorted-seq?
     (index-type->cmp-quick index-type false)
     datoms)))

(defn distinct-datoms
  "The history view of an index: `current-datoms` and `history-datoms`, slices of
   the two trees. A history index holds what the current one no longer holds, the
   assertions that ended and the retractions that ended them, so the two have no
   datom in common."
  [db index-type current-datoms history-datoms]
  (if (dbi/-keep-history? db)
    (merge-datoms index-type current-datoms history-datoms)
    current-datoms))

(defn distinct-datoms-desc
  "Like `distinct-datoms`, but for DESCENDING inputs. `current-datoms`
   and `history-datoms` are each distinct and sorted DESCENDING by the
   index's temporal comparator (e.g. from `-rslice`); returns a lazy,
   distinct, descending merge. Mirrors `distinct-datoms` exactly, only
   with the merge comparator reversed — so `(take n …)` touches just the
   n datoms nearest the seek point (no realization of the bounded range)."
  [db index-type current-datoms history-datoms]
  (if (dbi/-keep-history? db)
    (let [cmp  (index-type->cmp-quick index-type false)
          rcmp (fn [a b] (cmp b a))]
      (merge-distinct-sorted-seqs
       rcmp
       current-datoms
       history-datoms))
    current-datoms))

(defn temporal-datoms [db index-type cs]
  (let [index (get db index-type)
        temporal-index (get db (keyword (str "temporal-" (name index-type))))
        from (components->pattern db index-type cs e0 tx0)
        to (components->pattern db index-type cs emax txmax)]
    (distinct-datoms db
                     index-type
                     (di/-slice index from to index-type)
                     (di/-slice temporal-index from to index-type))))

(def temporal-context (assoc dbi/base-context
                             :temporal true
                             :historical false))

(defn filter-txInstant [datoms pred db]
  (let [txInstant (dbi/-ref-for db :db/txInstant)]
    (into #{}
          (comp
           (map datom-tx)
           (distinct)
           (mapcat (fn [tx] (dbi/-datoms db :eavt [tx] temporal-context)))
           (keep (fn [^Datom d]
                   (when (and (= txInstant (.-a d)) (pred d))
                     (.-e d)))))
          datoms)))

(defn validate-attr
  "Throws unless `attr` is an attribute of `db`, by name or id. If attributes
   need no declaration, one that does not exist is no error."
  [attr at db]
  (cond
    (not (number? attr)) (validate-attr-ident attr at db)
    (dbi/-ident-for db attr) (validate-attr-ident (dbi/-ident-for db attr) at db)
    (and (= c/no-attribute attr) (open? db)) nil
    :else (log/raise "Bad entity attribute " attr " at " at ", not defined in current schema"
                     {:error :transact/schema :attribute attr :context at})))

(defn normalize-and-validate-attr
  "The id of the attribute that transaction data `at` names. One that needs no
   declaration and does not exist is `no-attribute`, except in the `db`
   namespaces, which are not for users: `:db/type` is a mistake."
  [attr at db]
  (when-not (number? attr)
    (validate-attr-ident attr at db))
  (let [id (attr-ref-or-ident db attr)]
    (when (and (= c/no-attribute id) (ds/is-system-keyword? attr))
      (log/raise "Bad entity attribute " attr " at " at ": Datahike has no such attribute, and names in the db namespaces are reserved for it"
                 {:error :transact/schema :attribute attr :context at}))
    (validate-attr id at db)
    id))

(defn attr->properties [k v]
  (case v
    :db.unique/identity [:db/unique :db.unique/identity :db/index]
    :db.unique/value [:db/unique :db.unique/value :db/index]
    :db.cardinality/many [:db.cardinality/many]
    :db.type/ref [:db.type/ref :db/index]
    :db.type/tuple [:db.type/tuple]

    ;; string/bytes/float-array/double-array attrs are candidates for the
    ;; value-size resource model (default cap resolved at enforcement); mark them
    ;; so the transactor's O(1) :db.attr/constrained gate fires.
    :db.type/string [:db.attr/constrained]
    :db.type/bytes [:db.attr/constrained]
    :db.type/float-array [:db.attr/constrained]
    :db.type/double-array [:db.attr/constrained]

    :db.type/valueType [:db/systemAttribRef]
    :db.type/cardinality [:db/systemAttribRef]
    :db.type/unique [:db/systemAttribRef]

    (cond
      (= k :db/ident) [:db/ident]
      ;; attribute-value constraints — mark the attr constrained so the
      ;; transactor can gate enforcement on an O(1) rschema lookup.
      (= k :db/maxLength) [:db.attr/constrained]
      (= k :db.attr/preds) [:db.attr/constrained]
      (true? v)
      (case k
        :db/isComponent [:db/isComponent]
        :db/index [:db/index]
        :db/noHistory [:db/noHistory]
        :db.secondary/only [:db.secondary/only]
        []))))

(defn reduce-indexed
  "Same as reduce, but `f` takes [acc el idx]"
  [f init xs]
  (first
   (reduce
    (fn [[acc idx] x]
      (let [res (f acc x idx)]
        (if (reduced? res)
          (reduced [res idx])
          [res (inc idx)])))
    [init 0]
    xs)))

(defn- attrTuples
  "For each attribute involved in a composite tuple, returns a map made of the tuple attribute it is involved in, plus its position in the tuple.
  E.g. {:a => {:a+b+c 0, :a+d 0}
        :b => {:a+b+c 1}
        ... }"
  [schema rschema]
  (reduce
   (fn [m tuple-attr]
     (reduce-indexed
      (fn [m attr idx]
        (update m attr assoc tuple-attr idx))
      m
      (get-in schema [tuple-attr :db/tupleAttrs])))
   {}
   (:db.type/tuple rschema)))

(defn- secondary-index-mapping
  "Build reverse mapping: attr → #{idx-ident ...} for secondary indices.
   Schema entries with :db.secondary/type and :db.secondary/attrs define
   secondary indices covering multiple attributes."
  [schema]
  (reduce-kv
   (fn [m idx-ident idx-schema]
     (if-not (and (map? idx-schema) (:db.secondary/type idx-schema))
       m
       (let [attrs (:db.secondary/attrs idx-schema)]
         (reduce (fn [m attr]
                   (update m attr (fnil conj #{}) idx-ident))
                 m attrs))))
   {} schema))

(defn- reduce-properties [f acc entry]
  (if (map? entry)
    (reduce-kv (fn [out key value]
                 (reduce f out (attr->properties key value)))
               (f acc :db/ident) entry)
    acc))

(defn- add-member [rs prop attr]
  (update rs prop (fnil conj #{}) attr))

(defn- remove-member [rs prop attr]
  (let [remaining (disj (get rs prop) attr)]
    (if (seq remaining) (assoc rs prop remaining) (dissoc rs prop))))

(defn rschema [schema]
  (let [rschema (reduce-kv
                 (fn [m attr entry]
                   (reduce-properties #(add-member %1 %2 attr) m entry))
                 {} schema)]
    (-> rschema
        (assoc :db/attrTuples (attrTuples schema rschema))
        (assoc :db.secondary/index (secondary-index-mapping schema)))))

(defn rschema-after
  "Update the reverse schema for forward-schema entries affected by one datom."
  [rs before after touched]
  (let [changed (remove #(identical? (get before %) (get after %)) touched)
        cross-attribute? (fn [entry] (or (:db/tupleAttrs entry) (:db.secondary/type entry)))]
    (if (some #(or (cross-attribute? (get before %)) (cross-attribute? (get after %))) changed)
      (rschema after)
      (reduce (fn [rs attr]
                (let [old (reduce-properties conj #{} (get before attr))
                      new (reduce-properties conj #{} (get after attr))]
                  (reduce #(add-member %1 %2 attr)
                          (reduce #(remove-member %1 %2 attr) rs (set/difference old new))
                          (set/difference new old))))
              rs changed))))
