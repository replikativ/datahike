(ns ^:no-doc datahike.db
  (:refer-clojure :exclude [seqable?])
  (:require
   [clojure.data :as data]
   #?(:cljs [is.simm.partial-cps.async :refer [await] :refer-macros [async]])
   #?(:cljs [is.simm.partial-cps.sequence :as ps :include-macros true])
   [clojure.walk :refer [postwalk]]
   #?(:clj [clojure.pprint :as pp])
   [datahike.config :as dc]
   [datahike.constants :as c :refer [e0 tx0 emax txmax system-schema]]
   [datahike.datom :as dd :refer [datom datom-tx datom-added]]
   [datahike.db.ids :as ids]
   [datahike.db.interface :as dbi]
   [datahike.db.search :as dbs]
   [datahike.db.utils :as dbu]
   [datahike.dependency-tracking :as tracking]
   [datahike.index :as di]
   [datahike.index.interface :as dii]
   [datahike.index.secondary :as sec]
   [datahike.migrate.ids :as mids]
   [datahike.schema :as ds]
   [datahike.store :as store]
   [datahike.value :as value]
   [datahike.tools :as tools :refer [group-by-step #?(:clj meta-data)]]
   [org.replikativ.persistent-sorted-set.arrays :as arrays]
   [medley.core :as m]
   [replikativ.logging :as log])
  #?(:cljs (:require-macros [datahike.db :refer [defrecord-updatable]]
                            [datahike.datom :refer [combine-cmp datom]]
                            [datahike.tools :refer [meta-data]]))
  #?(:clj (:import [clojure.lang AMapEntry IPersistentCollection Seqable
                    IHashEq Associative IKeywordLookup ILookup]
                   [datahike.datom Datom]
                   [java.io Writer]
                   [java.util Date])))

(declare equiv-db empty-db db-view-hash)
#?(:cljs (declare pr-db pr-hist-db))

;; ----------------------------------------------------------------------------
;; macros and funcs to support writing defrecords and updating
;; (replacing) builtins, i.e., Object/hashCode, IHashEq hasheq, etc.
;; code taken from prismatic:
;;  https://github.com/Prismatic/schema/commit/e31c419c56555c83ef9ee834801e13ef3c112597
;;

;; ----------------------------------------------------------------------------

#?(:cljs
   (do
     (def Exception js/Error)
     (def IllegalArgumentException js/Error)
     (def UnsupportedOperationException js/Error)))

;; ----------------------------------------------------------------------------

(defn #?@(:clj [^Boolean seqable?]
          :cljs [^boolean seqable?])
  [x]
  (and (not (string? x))
       #?(:cljs (or (cljs.core/seqable? x)
                    (arrays/array? x))
          :clj (or (seq? x)
                   (instance? Seqable x)
                   (nil? x)
                   (instance? Iterable x)
                   (arrays/array? x)
                   (instance? java.util.Map x)))))

(defn- cljs-env?
  "Take the &env from a macro, and tell whether we are expanding into cljs."
  [env]
  (boolean (:ns env)))

#?(:clj
   (defmacro if-cljs
     "Return then if we are generating cljs code and else for Clojure code.
     https://groups.google.com/d/msg/clojurescript/iBY5HaQda4A/w1lAQi9_AwsJ"
     [then else]
     (if (cljs-env? &env) then else)))

#?(:clj
   (defn- get-sig [method]
     ;; expects something like '(method-symbol [arg arg arg] ...)
     ;; if the thing matches, returns [fully-qualified-symbol arity], otherwise nil
     (and (sequential? method)
          (symbol? (first method))
          (vector? (second method))
          (let [sym (first method)
                ns (or (some->> sym resolve meta :ns str) "clojure.core")]
            [(symbol ns (name sym)) (-> method second count)]))))

#?(:clj
   (defn- dedupe-interfaces [deftype-form]
     ;; get the interfaces list, remove any duplicates, similar to remove-nil-implements in potemkin
     ;; verified w/ deftype impl in compiler:
     ;; (deftype* tagname classname [fields] :implements [interfaces] :tag tagname methods*)
     (let [[deftype* tagname classname fields implements interfaces & rest] deftype-form]
       (when (or (not= deftype* 'deftype*) (not= implements :implements))
         (throw (IllegalArgumentException. "deftype-form mismatch")))
       (list* deftype* tagname classname fields implements (vec (distinct interfaces)) rest))))

#?(:clj
   (defn- make-record-updatable-clj [name fields & impls]
     (let [impl-map (->> impls (map (juxt get-sig identity)) (filter first) (into {}))
           body (macroexpand-1 (list* 'defrecord name fields impls))]
       (postwalk
        (fn [form]
          (if (and (sequential? form) (= 'deftype* (first form)))
            (->> form
                 dedupe-interfaces
                 (remove (fn [method]
                           (when-let [impl (-> method get-sig impl-map)]
                             (not= method impl)))))
            form))
        body))))

;; This doesn't work, it creates duplicate implementation warnings.
#_(:clj
   (defn- make-record-updatable-cljs [name fields & impls]
     `(defrecord ~name ~fields ~@impls)))

#?(:clj
   (defn- make-record-updatable-cljs [name fields & impls]
     `(do
        (defrecord ~name ~fields)
        (extend-type ~name ~@impls))))

#?(:clj
   (defmacro defrecord-updatable [name fields & impls]
     `(if-cljs
       ~(apply make-record-updatable-cljs name fields impls)
       ~(apply make-record-updatable-clj name fields impls))))

;; TxReport

(defrecord TxReport [db-before db-after tx-data tempids tx-meta])

;; DB

(defn- date? [d]
  #?(:cljs (instance? js/Date d)
     :clj (instance? Date d)))

(defn- date<= [^Date a ^Date b]
  #?(:cljs (not (< (.getTime b) (.getTime a)))
     :clj (not (.before b a))))

(defn- as-of-pred
  "Create an as-of predicate, *including* the time-point"
  [time-point]
  (if (date? time-point)
    (fn [^Datom d] (date<= (.-v d) time-point))
    (fn [^Datom d] (<= (dd/datom-tx d) time-point))))

(defn- since-pred
  "Create a since predicate, *excluding* the time-point. The opposite of `as-of-pred`."
  [time-point]
  (complement (as-of-pred time-point)))

(defn assemble-datoms-xform
  "From groups of history datoms by `[e a]` to the datoms that are visible.

   An assertion and a retraction of one value in the same transaction mean that
   an earlier assertion ended and the value was set again: an assertion which its
   own transaction ends is never written. So the assertion counts."
  [db]
  (mapcat
   (fn [[[_ a] datoms]]
     (if (dbu/multival? db a)
       ;; an explicit comparator, since `juxt` keys allocate per datom
       (let [ordered (sort (fn [^Datom a ^Datom b]
                             (let [c (compare (datom-tx a) (datom-tx b))]
                               (if (zero? c)
                                 (compare (if (datom-added a) 1 0)
                                          (if (datom-added b) 1 0))
                                 c)))
                           datoms)]
         (vals (reduce (fn [cur ^Datom d]
                         (if (datom-added d)
                           (assoc cur (value/value-key (.-v d)) d)
                           (dissoc cur (value/value-key (.-v d)))))
                       {}
                       ordered)))
       (let [last-ea-tx (apply max (map datom-tx datoms))]
         (when-let [d (first (filter #(and (= last-ea-tx (datom-tx %)) (datom-added %)) datoms))]
           [d]))))))

(defn temporal-datom-filter [datoms pred db]
  (let [filtered-tx-ids (dbu/filter-txInstant datoms pred db)]
    (filter (fn [^Datom d]
              (contains? filtered-tx-ids
                         (datom-tx d))))))

(defn- index-order
  "The order of the datoms of an index, in a view too. `descending?` reverses it."
  [index-type descending?]
  (let [cmp (dd/index-type->cmp-quick index-type false)]
    (if descending? (fn [a b] (cmp b a)) cmp)))

(defn- time-selected-datoms
  "Assembling a view groups the datoms by [e a] and loses their order. `order`,
   a comparator or nil if the caller needs none, restores it before `xform`,
   which may stop at a limit."
  [db context datoms time-xform xform order]
  (if (dbi/context-historical? context)
    (into [] (dbi/nil-comp time-xform xform) datoms)
    (let [groups (transduce time-xform
                            (group-by-step (fn [^Datom d] [(.-e d) (.-a d)]))
                            datoms)
          assemble (assemble-datoms-xform db)]
      (if order
        (into [] (or xform identity) (sort order (into [] assemble groups)))
        (into [] (dbi/nil-comp assemble xform) groups)))))

(defn post-process-datoms
  "`slot-xform`, when given, selects from the datoms of an ASSEMBLED view (as-of,
   since), see `assembled-slots-xform`. It runs after assembly and before the
   context's own transform, which may turn datoms into rows of the caller's
   choosing. `order` is for a caller that promises the order of an index, see
   `index-order`: without it the datoms of an assembled view come in any order."
  ([datoms db context] (post-process-datoms datoms db context nil nil))
  ([datoms db context slot-xform] (post-process-datoms datoms db context slot-xform nil))
  ([datoms db context slot-xform order]
   (let [xform (dbi/nil-comp slot-xform (dbi/context-xform context))
         time-pred (dbi/context-time-pred context)]
     (cond

       time-pred
       (time-selected-datoms db context datoms (temporal-datom-filter datoms time-pred db)
                             xform order)

       xform (into [] xform datoms)

       :else datoms))))

;; A DB deliberately does not implement IEditableCollection. `transient` must
;; return an ITransientAssociative, and `into`/`merge` transient any editable
;; collection — Clojure 1.13's `merge` goes through `into1`, so
;; `(merge db {...})` raised a ClassCastException (#1157). The transaction
;; path calls db-transient / db-persistent! by name instead.
(defn new-snapshot
  "Mark `db` as a finished database value of its own: one a transaction
   produced (`with`, the writer, an import batch) or one read from storage.
   Caches keyed on a snapshot (`datahike.query/db-cache-key`) need it because
   nothing on the value identifies it: the additive `:hash` omits the tx and
   collides (\"Aa\" and \"BB\" hash alike), and the commit id is derived from
   that hash and is carried unchanged by a `with` result. Runtime only: record
   metadata is never stored, is not part of equality, and is kept by `assoc`."
  [db]
  (vary-meta db assoc ::snapshot (random-uuid)))

(defn without-snapshot
  "`db` with no mark: a value a transaction is still changing."
  [db]
  (vary-meta db dissoc ::snapshot))

(defn snapshot-id
  "The mark `new-snapshot` gave `db`, or nil for a value that has none (a
   transaction's value in progress, an empty db not yet transacted to)."
  [db]
  (::snapshot (meta db)))

(defn db-transient [db]
  (-> db
      (update :eavt di/-transient)
      (update :aevt di/-transient)
      (update :avet di/-transient)
      (update :secondary-indices
              (fn [indices]
                (when indices
                  (into {}
                        (map (fn [[k idx]]
                               [k (if (satisfies? sec/ITransientSecondaryIndex idx)
                                    (if (and (sec/durable-secondary? idx)
                                             (= :pure
                                                sec/*durable-secondary-write-context*)
                                             (not (sec/pure-secondary-mutation? idx)))
                                      idx
                                      (sec/track-secondary-transient!
                                       (sec/-as-transient idx)))
                                    idx)]))
                        indices))))))

(defn db-persistent! [db]
  (-> db
      (update :eavt di/-persistent!)
      (update :aevt di/-persistent!)
      (update :avet di/-persistent!)
      (update :secondary-indices
              (fn [indices]
                (when indices
                  (persistent!
                   (reduce-kv (fn [acc k idx]
                                (assoc! acc k
                                        (if (satisfies? sec/ITransientSecondaryIndex idx)
                                          (sec/-persistent! idx)
                                          idx)))
                              (transient {}) indices)))))))

(defn contextual-search-fn [context]
  (case (dbi/context-temporal? context)
    true dbs/temporal-search
    false dbs/search-current-indices))

(defn- assembled-view?
  "An as-of or since view is ASSEMBLED from the temporal index: the datoms of
   an entity's attribute are reduced to what the view holds. The assembly needs
   all of them. A lookup that takes only those of one transaction, or only the
   assertions, hides the later retraction of a value, and the view then seems to
   hold it still."
  [context]
  (and (some? (dbi/context-time-pred context))
       (not (dbi/context-historical? context))))

(defn- assembled-slots-xform
  "Select by the transaction and `added` slot of a pattern after the assembly.
   A symbol in the transaction slot is a variable that the caller joins on."
  [tx added]
  (dbi/nil-comp
   (when (and (some? tx) (not (symbol? tx)))
     (filter (fn [d] (= tx (datom-tx d)))))
   (when (boolean? added)
     (filter (fn [d] (= added (boolean (datom-added d))))))))

(defn- contextual-lookup
  "Run `search` with `pattern`. For an assembled view its transaction and `added`
   slots are left open in the search and applied to the result."
  [db pattern context search]
  (let [[_ _ _ tx added] pattern]
    (if (and (assembled-view? context) (or tx (boolean? added)))
      (post-process-datoms (search (assoc (vec pattern) 3 nil 4 (when-not (boolean? added) added)))
                           db context (assembled-slots-xform tx added))
      (post-process-datoms (search pattern) db context))))

(defn contextual-search [db pattern context]
  (contextual-lookup db pattern context
                     (fn [pattern] ((contextual-search-fn context) db pattern))))

(defn contextual-batch-search [db pattern-mask batch-fn context]
  (contextual-lookup db pattern-mask context
                     (fn [mask] ((contextual-search-fn context) db mask batch-fn))))

(defn- current-datoms [db index-type cs #?@(:cljs [opts])]
  (di/-slice (get db index-type)
             (dbu/components->pattern db index-type cs e0 tx0)
             (dbu/components->pattern db index-type cs emax txmax)
             index-type #?@(:cljs [opts])))

#?(:cljs
   (defn ^:no-doc matching-txs
     "Read tx metadata on the physical basis, outside user filters and
      demand. Like filter-txInstant, require a txInstant even for a tx id."
     [db datoms pred opts]
     (let [attr (dbu/attr-ref-or-ident db :db/txInstant)
           context (assoc dbu/temporal-context ::dbi/read-opts opts)]
       (async
        (loop [txs (seq (into #{} (map datom-tx) datoms)) accepted #{}]
          (if-let [tx (first txs)]
            (let [rows (await (dbi/-datoms db :eavt [tx attr] context))]
              (recur (next txs) (cond-> accepted (some pred rows) (conj tx))))
            accepted))))))

#?(:cljs
   (defn- collect-slice [tree index from to {:keys [check!] :as opts} xf]
     (async
      (when check! (check!))
      (let [slice (await (di/-slice tree from to index opts))]
        (when check! (check!))
        (let [rows (await (ps/into [] xf slice))]
          (when check! (check!))
          rows)))))

#?(:cljs
   (defn- temporal-slice [db index from to context opts check-xf]
     (async
      (let [retain! (:retain! opts)
            raw-xf (if retain! (comp check-xf (map (fn [d] (retain!) d))) check-xf)
            collect #(collect-slice (get db %) index from to opts raw-xf)
            current (await (collect index))
            past (when (dbi/-keep-history? db)
                   (await (collect (keyword (str "temporal-" (name index))))))
            rows (dbu/distinct-datoms db index current past)
            xf (dbi/context-xform context)]
        (if-let [pred (dbi/context-time-pred context)]
          (let [txs (await (matching-txs db rows pred (dissoc opts :retain!)))]
            (time-selected-datoms db context rows
                                  (comp check-xf (filter #(contains? txs (datom-tx %))))
                                  xf (index-order index false)))
          (into [] (dbi/nil-comp check-xf xf) rows))))))

#?(:cljs
   (defn- filter-slice [db index from to context opts check-xf]
     ;; A nested metadata lookup cannot inherit the caller's limit or
     ;; scan transform. Only visit the next row if the consumer needs it.
     (let [pred-opts (cond-> (select-keys opts [:sync? :check!])
                       (not (dbi/context-temporal? context)) (assoc ::dbi/current-only? true))
           check! (:check! opts)]
       (async
        (when check! (check!))
        (let [rows (if (dbi/context-temporal? context)
                     (await (temporal-slice db index from to (assoc context :xform nil) opts check-xf))
                     (await (di/-slice (get db index) from to index opts)))
              visible (reduce (fn [xs pred]
                                (let [test-row (::dbi/async-pred (meta pred))]
                                  (ps/for [d xs
                                           :when (do (when check! (check!))
                                                     (if test-row (await (test-row d pred-opts)) (pred d)))]
                                    d)))
                              rows (::dbi/filters context))]
          (when check! (check!))
          (let [result (await (ps/into [] (or (::dbi/output-xf context) identity) visible))]
            (when check! (check!))
            result))))))

#?(:cljs
   (defn- read-slice [db index cs context]
     (let [{:keys [check!] :as opts} (::dbi/read-opts context)
           [from to] (or (::dbi/bounds context)
                         [(dbu/components->pattern db index cs e0 tx0)
                          (dbu/components->pattern db index cs emax txmax)])
           check-xf (if check! (map (fn [d] (check!) d)) identity)]
       (cond
         (some #(::dbi/async-pred (meta %)) (::dbi/filters context))
         (filter-slice db index from to context opts check-xf)
         (dbi/context-temporal? context) (temporal-slice db index from to context opts check-xf)
         :else (collect-slice (get db index) index from to opts
                              (dbi/nil-comp check-xf (dbi/context-xform context)))))))

(defn- context-selecting
  "`context` with `xform` run on the visible datoms, before what the caller does
   with them: a limit counts only the datoms that pass."
  [context xform]
  (cond-> (update context :xform #(dbi/nil-comp xform %))
    (::dbi/output-xf context) (update ::dbi/output-xf #(dbi/nil-comp xform %))))

(defn- without-tx-component [cs]
  (vec (take 3 cs)))

(defn contextual-datoms [db index-type cs context]
  (let [tx (when (assembled-view? context) (nth cs 3 nil))
        context (if tx
                  (context-selecting context (assembled-slots-xform (dbu/entid-some db tx) nil))
                  context)
        cs (if tx (without-tx-component cs) cs)]
    (cond
      #?@(:cljs [(::dbi/read-opts context) (read-slice db index-type cs context)])
      :else
      (post-process-datoms
       (if (dbi/context-temporal? context)
         (dbu/temporal-datoms db index-type cs)
         (current-datoms db index-type cs #?@(:cljs [{:sync? true}])))
       db context nil (index-order index-type false)))))

(defn contextual-seek-datoms [db index-type cs context]
  (-> (case (dbi/context-temporal? context)
        true (dbs/temporal-seek-datoms db index-type cs)
        false (di/-slice (get db index-type)
                         (dbu/components->pattern db index-type cs e0 tx0)
                         (datom emax nil nil txmax)
                         index-type))
      (post-process-datoms db context nil (index-order index-type false))))

(defn contextual-rseek-datoms
  "Datoms <= the components pattern, DESCENDING to the beginning of the
   index — the documented rseek-datoms semantics ('same as seek-datoms,
   but goes backwards until the beginning of the index'). The previous
   implementation forward-sliced from cs to the END of the index and
   reversed a realized vector: wrong direction per its own docstring,
   and O(everything after cs) on lazy konserve-backed indexes."
  [db index-type cs context]
  (let [tx? (and (assembled-view? context) (some? (nth cs 3 nil)))
        ^Datom start (when tx? (dbu/components->pattern db index-type cs emax txmax))
        ;; the seek starts at a transaction, but a retraction after it decides
        ;; whether the view holds the value
        context (if tx?
                  (context-selecting context
                                     (remove (fn [^Datom d]
                                               (and (= (.-e d) (.-e start))
                                                    (= (.-a d) (.-a start))
                                                    (value/same? (.-v d) (.-v start))
                                                    (> (datom-tx d) (datom-tx start))))))
                  context)
        cs (if tx? (without-tx-component cs) cs)]
    (-> (case (dbi/context-temporal? context)
          true (dbs/temporal-rseek-datoms db index-type cs)
          false (di/-rslice (get db index-type)
                            (dbu/components->pattern db index-type cs emax txmax)
                            (datom e0 nil nil tx0)
                            index-type))
        (post-process-datoms db context nil (index-order index-type true)))))

(defn contextual-index-range [db avet attr start end context]
  (let [temporal? (dbi/context-temporal? context)
        current-db (dbi/context-current-db context)]
    (assert (or (not temporal?) current-db))
    (-> (case temporal?
          true (dbs/temporal-index-range db current-db attr start end)
          false (do (when-not (dbu/indexing? db attr)
                      (log/raise "Attribute "
                                 attr " should be marked as :db/index true" {}))

                    (dbu/validate-attr
                     attr (list '-index-range 'db attr start end) db)
                    (di/-slice
                     avet
                     (dbu/resolve-datom db nil attr start nil e0 tx0)
                     (dbu/resolve-datom db nil attr end nil emax txmax)
                     :avet)))
        (post-process-datoms db context nil (index-order :avet false)))))

(defn deeper-index-range [origin-db db attr start end context]
  (dbi/-index-range origin-db
                    attr
                    start
                    end
                    (dbi/context-set-current-db-if-not-set context db)))

(defrecord-updatable DB [schema eavt aevt avet temporal-eavt temporal-aevt temporal-avet max-t max-schema-id tx-count max-tx op-count rschema hash config system-entities ident-ref-map ref-ident-map secondary-indices meta]
  tracking/ITrackedSnapshot
  (-dependency-entry [db id] (tracking/state-entry db id))
  #?@(:cljs
      [IHash (-hash [db] (.-hash db))
       IEquiv (-equiv [db other] (equiv-db db other))
       ISeqable (-seq [db] (di/-seq (.-eavt db)))
       IReversible (-rseq [db] (-rseq (.-eavt db)))
       ICounted (-count [db] (count (.-eavt db)))
       IEmptyableCollection (-empty [db] (empty-db (ds/get-user-schema db)))
       IPrintWithWriter (-pr-writer [db w opts] (pr-db db w opts))]

      :clj
      ;; `equals` must be given explicitly, not inherited. defrecord's
      ;; generated one delegates to APersistentMap/mapEquals, which walks
      ;; `(.seq this)` casting each element to Map.Entry — but `seq` here
      ;; yields Datoms, so it raised a ClassCastException from inside JDK
      ;; code instead of answering false. That breaks the Object.equals
      ;; contract and takes down any java.util collection holding a DB
      ;; (HashMap, HashSet, Objects.equals, List.contains). Delegating to
      ;; equiv-db also keeps `.equals` and `=` in agreement.
      [Object (hashCode [db] hash)
       (equals [db other] (equiv-db db other))
       clojure.lang.IHashEq (hasheq [db] hash)
       Seqable (seq [db] (di/-seq eavt))
       IPersistentCollection
       (count [db] (di/-count eavt))
       (equiv [db other] (equiv-db db other))
       (empty [db] (empty-db (ds/get-user-schema db)))])

  dbi/IDB
  (-schema [db] (.-schema db))
  (-rschema [db] (.-rschema db))
  (-system-entities [db] (.-system-entities db))
  (-attrs-by [db property] ((.-rschema db) property))
  (-temporal-index? [db] (dbi/-keep-history? db))
  (-keep-history? [db] (:keep-history? (.-config db)))
  (-max-tx [db] (.-max-tx db))
  (-max-t [db] (.-max-t db))
  (-entity-count [db] (ids/entity-count db))
  (-config [db] (.-config db))
  (-ref-for [db a-ident]
            (get (.-ident-ref-map db) a-ident))
  (-ident-for [db a-ref]
              (get (.-ref-ident-map db) a-ref))
  (-renamed? [db]
             (not= (count (.-ident-ref-map db)) (count (.-ref-ident-map db))))

  dbi/ISecondaryView
  (-secondary-view [db]
                   {:indices (.-secondary-indices db)
                    :system {:mode :current}
                    :filtered-depth 0})

  dbi/ISearch
  (-search-context [db] dbi/base-context)
  (-search [db pattern context]
           (contextual-search db pattern context))
  (-batch-search [db pattern-mask batch-fn context]
                 (contextual-batch-search db pattern-mask batch-fn context))

  dbi/IIndexAccess
  (-datoms [db index-type cs context]
           (contextual-datoms db index-type cs context))

  (-seek-datoms [db index-type cs context]
                (contextual-seek-datoms db index-type cs context))

  (-rseek-datoms [db index-type cs context]
                 (contextual-rseek-datoms db index-type cs context))

  (-index-range [db attr start end context]
                (contextual-index-range db (.-avet db) attr start end context))

  data/EqualityPartition
  (equality-partition [x] :datahike/db)

  data/Diff
  (diff-similar [a b]
                (let [datoms-a (di/-slice (:eavt a) (datom e0 nil nil tx0) (datom emax nil nil txmax) :eavt)
                      datoms-b (di/-slice (:eavt b) (datom e0 nil nil tx0) (datom emax nil nil txmax) :eavt)]
                  (dd/diff-sorted datoms-a datoms-b dd/cmp-datoms-eavt-quick))))

;; FilteredDB

(defrecord-updatable FilteredDB [unfiltered-db pred hash-cache]
  #?@(:cljs
      [IEquiv (-equiv [db other] (equiv-db db other))
       ISeqable (-seq [db] (dbi/datoms db :eavt []))
       ICounted (-count [db] (count (dbi/datoms db :eavt [])))
       IPrintWithWriter (-pr-writer [db w opts] (pr-db db w opts))

       IEmptyableCollection (-empty [_] (throw (js/Error. "-empty is not supported on FilteredDB")))

       ILookup (-lookup ([_ _] (throw (js/Error. "-lookup is not supported on FilteredDB")))
                        ([_ _ _] (throw (js/Error. "-lookup is not supported on FilteredDB"))))

       IAssociative
       (-contains-key? [_ _] (throw (js/Error. "-contains-key? is not supported on FilteredDB")))
       (-assoc [_ _ _] (throw (js/Error. "-assoc is not supported on FilteredDB")))]

      :clj
      ;; Same reasoning as DB above, and here `hashCode`/`hasheq` are
      ;; needed too: this view overrides `seq` to yield Datoms but
      ;; declared no Object impls at all, so the INHERITED mapHash /
      ;; mapHasheq / mapEquals all walked that seq casting to Map.Entry
      ;; and threw. A view could not be hashed or put in a HashSet, and
      ;; `(= view db)` threw while `(= db view)` answered true —
      ;; asymmetric, which `equals` may never be.
      [Object
       (hashCode [db] (db-view-hash db (.-hash-cache db)))
       (equals [db other] (equiv-db db other))

       clojure.lang.IHashEq
       (hasheq [db] (db-view-hash db (.-hash-cache db)))

       IPersistentCollection
       (count [db] (count (dbi/datoms db :eavt [])))
       (equiv [db o] (equiv-db db o))
       (cons [db [k v]] (throw (UnsupportedOperationException. "cons is not supported on FilteredDB")))
       (empty [db] (throw (UnsupportedOperationException. "empty is not supported on FilteredDB")))

       Seqable (seq [db] (dbi/datoms db :eavt []))

       clojure.lang.ILookup (valAt [db k] (throw (UnsupportedOperationException. "valAt/2 is not supported on FilteredDB")))
       (valAt [db k nf] (throw (UnsupportedOperationException. "valAt/3 is not supported on FilteredDB")))
       clojure.lang.IKeywordLookup (getLookupThunk [db k]
                                                   (throw (UnsupportedOperationException. "getLookupThunk is not supported on FilteredDB")))

       Associative
       (containsKey [e k] (throw (UnsupportedOperationException. "containsKey is not supported on FilteredDB")))
       (entryAt [db k] (throw (UnsupportedOperationException. "entryAt is not supported on FilteredDB")))
       (assoc [db k v] (throw (UnsupportedOperationException. "assoc is not supported on FilteredDB")))])

  dbi/IDB
  (-schema [db] (dbi/-schema (.-unfiltered-db db)))
  (-rschema [db] (dbi/-rschema (.-unfiltered-db db)))
  (-system-entities [db] (dbi/-system-entities (.-unfiltered-db db)))
  (-attrs-by [db property] (dbi/-attrs-by (.-unfiltered-db db) property))
  (-temporal-index? [db] (dbi/-keep-history? db))
  (-keep-history? [db] (dbi/-keep-history? (.-unfiltered-db db)))
  (-max-tx [db] (dbi/-max-tx (.-unfiltered-db db)))
  (-max-t [db] (dbi/-max-t (.-unfiltered-db db)))
  (-entity-count [db] (dbi/-entity-count (.-unfiltered-db db)))
  (-config [db] (dbi/-config (.-unfiltered-db db)))
  (-ref-for [db a-ident] (dbi/-ref-for (.-unfiltered-db db) a-ident))
  (-ident-for [db a-ref] (dbi/-ident-for (.-unfiltered-db db) a-ref))
  (-renamed? [db] (dbi/-renamed? (.-unfiltered-db db)))

  dbi/ISecondaryView
  (-secondary-view [db]
                   (update (dbi/-secondary-view (.-unfiltered-db db))
                           :filtered-depth (fnil inc 0)))

  dbi/ISearch
  (-search-context [db] (dbi/context-with-xform-after
                         (dbi/-search-context (.-unfiltered-db db))
                         (filter (.-pred db))))
  (-search [db pattern context]
           (dbi/-search (.-unfiltered-db db) pattern context))
  (-batch-search [db pattern-mask batch-fn context]
                 (dbi/-batch-search (.-unfiltered-db db) pattern-mask batch-fn context))

  dbi/IIndexAccess
  (-datoms [db index cs context]
           (dbi/-datoms (.-unfiltered-db db) index cs
                        #?(:clj context
                           :cljs (cond-> context
                                   (::dbi/read-opts context)
                                   (update ::dbi/filters conj (.-pred db))))))

  (-seek-datoms [db index cs context]
                (dbi/-seek-datoms (.-unfiltered-db db) index cs context))

  (-rseek-datoms [db index cs context]
                 (dbi/-rseek-datoms (.-unfiltered-db db) index cs context))

  (-index-range [db attr start end context]
                (deeper-index-range (.-unfiltered-db db)
                                    db
                                    attr
                                    start end
                                    context)))

;; HistoricalDB

(defrecord-updatable HistoricalDB [origin-db hash-cache]
  #?@(:cljs
      [IEquiv (-equiv [db other] (equiv-db db other))
       ISeqable (-seq [db] (dbi/datoms db :eavt []))
       ICounted (-count [db] (count (dbi/datoms db :eavt [])))
       IPrintWithWriter (-pr-writer [db w opts] (pr-hist-db db w opts "HistoricalDB" false))

       IEmptyableCollection (-empty [_] (throw (js/Error. "-empty is not supported on HistoricalDB")))

       ;; No ILookup override: keep the defrecord's default field lookup so
       ;; `(:origin-db db)` works as on the JVM (which doesn't override valAt).

       IAssociative
       (-contains-key? [_ _] (throw (js/Error. "-contains-key? is not supported on HistoricalDB")))
       (-assoc [_ _ _] (throw (js/Error. "-assoc is not supported on HistoricalDB")))]
      :clj
      ;; Same reasoning as DB above, and here `hashCode`/`hasheq` are
      ;; needed too: this view overrides `seq` to yield Datoms but
      ;; declared no Object impls at all, so the INHERITED mapHash /
      ;; mapHasheq / mapEquals all walked that seq casting to Map.Entry
      ;; and threw. A view could not be hashed or put in a HashSet, and
      ;; `(= view db)` threw while `(= db view)` answered true —
      ;; asymmetric, which `equals` may never be.
      [Object
       (hashCode [db] (db-view-hash db (.-hash-cache db)))
       (equals [db other] (equiv-db db other))

       clojure.lang.IHashEq
       (hasheq [db] (db-view-hash db (.-hash-cache db)))

       IPersistentCollection
       (count [db] (count (dbi/datoms db :eavt [])))
       (equiv [db o] (equiv-db db o))
       (cons [db [k v]] (throw (UnsupportedOperationException. "cons is not supported on HistoricalDB")))
       (empty [db] (throw (UnsupportedOperationException. "empty is not supported on HistoricalDB")))

       Seqable
       (seq [db] (dbi/datoms db :eavt []))

       Associative
       (assoc [db k v] (throw (UnsupportedOperationException. "assoc is not supported on HistoricalDB")))])

  dbi/IDB
  (-schema [db] (dbi/-schema (.-origin-db db)))
  (-rschema [db] (dbi/-rschema (.-origin-db db)))
  (-system-entities [db] (dbi/-system-entities (.-origin-db db)))
  (-attrs-by [db property] (dbi/-attrs-by (.-origin-db db) property))
  (-temporal-index? [db] (dbi/-keep-history? (.-origin-db db)))
  (-keep-history? [db] (dbi/-keep-history? (.-origin-db db)))
  (-max-tx [db] (dbi/-max-tx (.-origin-db db)))
  (-max-t [db] (dbi/-max-t (.-origin-db db)))
  (-entity-count [db] (dbi/-entity-count (.-origin-db db)))
  (-config [db] (dbi/-config (.-origin-db db)))
  (-ref-for [db a-ident] (dbi/-ref-for (.-origin-db db) a-ident))
  (-ident-for [db a-ref] (dbi/-ident-for (.-origin-db db) a-ref))
  (-renamed? [db] (dbi/-renamed? (.-origin-db db)))

  dbi/IHistory
  (-time-point [db] nil)
  (-origin [db] (.-origin-db db))

  dbi/ISecondaryView
  (-secondary-view [db]
                   (let [view (dbi/-secondary-view (.-origin-db db))]
                     ;; History widens only an unbounded current view. A nested
                     ;; as-of/since bound remains authoritative; replacing it
                     ;; with :history would let valid-time pushdown read future
                     ;; secondary state.
                     (if (= :current (get-in view [:system :mode]))
                       (assoc view :system {:mode :history})
                       (assoc view :history? true))))

  dbi/ISearch
  (-search-context [db]
                   (-> (.-origin-db db)
                       dbi/-search-context
                       dbi/context-with-history))
  (-search [db pattern context]
           (dbi/-search (.-origin-db db) pattern context))
  (-batch-search [db pattern-mask batch-fn context]
                 (dbi/-batch-search (.-origin-db db) pattern-mask batch-fn context))

  dbi/IIndexAccess
  (-datoms [db index-type cs context] (dbi/-datoms (.-origin-db db) index-type cs context))

  (-seek-datoms [db index-type cs context] (dbi/-seek-datoms (.-origin-db db) index-type cs context))

  (-rseek-datoms [db index-type cs context] (dbi/-rseek-datoms (.-origin-db db) index-type cs context))

  (-index-range [db attr start end context] (deeper-index-range (.-origin-db db) db attr start end context)))

;; AsOfDB

(defrecord-updatable AsOfDB [origin-db time-point hash-cache]
  #?@(:cljs
      [IEquiv (-equiv [db other] (equiv-db db other))
       ISeqable (-seq [db] (dbi/datoms db :eavt []))
       ICounted (-count [db] (count (dbi/datoms db :eavt [])))
       IPrintWithWriter (-pr-writer [db w opts] (pr-hist-db db w opts "AsOfDB" true))

       IEmptyableCollection (-empty [_] (throw (js/Error. "-empty is not supported on AsOfDB")))

       ;; No ILookup override — default field lookup (`:origin-db`, `:time-point`).

       IAssociative
       (-contains-key? [_ _] (throw (js/Error. "-contains-key? is not supported on AsOfDB")))
       (-assoc [_ _ _] (throw (js/Error. "-assoc is not supported on AsOfDB")))]
      :clj
      ;; Same reasoning as DB above, and here `hashCode`/`hasheq` are
      ;; needed too: this view overrides `seq` to yield Datoms but
      ;; declared no Object impls at all, so the INHERITED mapHash /
      ;; mapHasheq / mapEquals all walked that seq casting to Map.Entry
      ;; and threw. A view could not be hashed or put in a HashSet, and
      ;; `(= view db)` threw while `(= db view)` answered true —
      ;; asymmetric, which `equals` may never be.
      [Object
       (hashCode [db] (db-view-hash db (.-hash-cache db)))
       (equals [db other] (equiv-db db other))

       clojure.lang.IHashEq
       (hasheq [db] (db-view-hash db (.-hash-cache db)))

       IPersistentCollection
       (count [db] (count (dbi/datoms db :eavt [])))
       (equiv [db o] (equiv-db db o))
       (cons [db [k v]] (throw (UnsupportedOperationException. "cons is not supported on AsOfDB")))
       (empty [db] (throw (UnsupportedOperationException. "empty is not supported on AsOfDB")))

       Seqable
       (seq [db] (dbi/datoms db :eavt []))

       Associative
       (assoc [db k v] (throw (UnsupportedOperationException. "assoc is not supported on AsOfDB")))])

  dbi/IDB
  (-schema [db] (dbi/-schema (.-origin-db db)))
  (-rschema [db] (dbi/-rschema (.-origin-db db)))
  (-system-entities [db] (dbi/-system-entities (.-origin-db db)))
  (-attrs-by [db property] (dbi/-attrs-by (.-origin-db db) property))
  (-temporal-index? [db] (dbi/-keep-history? (.-origin-db db)))
  (-keep-history? [db] (dbi/-keep-history? (.-origin-db db)))
  (-max-tx [db] (dbi/-max-tx (.-origin-db db)))
  (-max-t [db] (dbi/-max-t (.-origin-db db)))
  (-entity-count [db] (dbi/-entity-count (.-origin-db db)))
  (-config [db] (dbi/-config (.-origin-db db)))
  (-ref-for [db a-ident] (dbi/-ref-for (.-origin-db db) a-ident))
  (-ident-for [db a-ref] (dbi/-ident-for (.-origin-db db) a-ref))
  (-renamed? [db] (dbi/-renamed? (.-origin-db db)))

  dbi/IHistory
  (-time-point [db] (.-time-point db))
  (-origin [db] (.-origin-db db))

  dbi/ISecondaryView
  (-secondary-view [db]
                   (assoc (dbi/-secondary-view (.-origin-db db))
                          :system {:mode :as-of
                                   :time-point (.-time-point db)}))

  dbi/ISearch
  (-search-context [db] (dbi/context-with-temporal-timepred
                         (dbi/-search-context (.-origin-db db))
                         (as-of-pred (.-time-point db))))
  (-search [db pattern context]
           (dbi/-search (.-origin-db db) pattern context))
  (-batch-search [db pattern batch-fn context]
                 (dbi/-batch-search (.-origin-db db) pattern batch-fn context))

  dbi/IIndexAccess
  (-datoms [db index-type cs context]
           (dbi/-datoms (.-origin-db db) index-type cs context))

  (-seek-datoms [db index-type cs context]
                (dbi/-seek-datoms (.-origin-db db) index-type cs context))

  (-rseek-datoms [db index-type cs context]
                 (dbi/-rseek-datoms (.-origin-db db) index-type cs context))

  (-index-range [db attr start end context]
                (deeper-index-range (.-origin-db db) db attr start end context)))

(defrecord-updatable SinceDB [origin-db time-point hash-cache]
  #?@(:cljs
      [IEquiv (-equiv [db other] (equiv-db db other))
       ISeqable (-seq [db] (dbi/datoms db :eavt []))
       ICounted (-count [db] (count (dbi/datoms db :eavt [])))
       IPrintWithWriter (-pr-writer [db w opts] (pr-hist-db db w opts "SinceDB" true))

       IEmptyableCollection (-empty [_] (throw (js/Error. "-empty is not supported on SinceDB")))

       ;; No ILookup override — default field lookup (`:origin-db`, `:time-point`).

       IAssociative
       (-contains-key? [_ _] (throw (js/Error. "-contains-key? is not supported on SinceDB")))
       (-assoc [_ _ _] (throw (js/Error. "-assoc is not supported on SinceDB")))]
      :clj
      ;; Same reasoning as DB above, and here `hashCode`/`hasheq` are
      ;; needed too: this view overrides `seq` to yield Datoms but
      ;; declared no Object impls at all, so the INHERITED mapHash /
      ;; mapHasheq / mapEquals all walked that seq casting to Map.Entry
      ;; and threw. A view could not be hashed or put in a HashSet, and
      ;; `(= view db)` threw while `(= db view)` answered true —
      ;; asymmetric, which `equals` may never be.
      [Object
       (hashCode [db] (db-view-hash db (.-hash-cache db)))
       (equals [db other] (equiv-db db other))

       clojure.lang.IHashEq
       (hasheq [db] (db-view-hash db (.-hash-cache db)))

       IPersistentCollection
       (count [db] (count (dbi/datoms db :eavt [])))
       (equiv [db o] (equiv-db db o))
       (cons [db [k v]] (throw (UnsupportedOperationException. "cons is not supported on SinceDB")))
       (empty [db] (throw (UnsupportedOperationException. "empty is not supported on SinceDB")))

       Seqable
       (seq [db] (dbi/datoms db :eavt []))

       Associative
       (assoc [db k v] (throw (UnsupportedOperationException. "assoc is not supported on SinceDB")))])

  dbi/IDB
  (-schema [db] (dbi/-schema (.-origin-db db)))
  (-rschema [db] (dbi/-rschema (.-origin-db db)))
  (-system-entities [db] (dbi/-system-entities (.-origin-db db)))
  (-attrs-by [db property] (dbi/-attrs-by (.-origin-db db) property))
  (-temporal-index? [db] (dbi/-keep-history? (.-origin-db db)))
  (-keep-history? [db] (dbi/-keep-history? (.-origin-db db)))
  (-max-tx [db] (dbi/-max-tx (.-origin-db db)))
  (-max-t [db] (dbi/-max-t (.-origin-db db)))
  (-entity-count [db] (dbi/-entity-count (.-origin-db db)))
  (-config [db] (dbi/-config (.-origin-db db)))
  (-ref-for [db a-ident] (dbi/-ref-for (.-origin-db db) a-ident))
  (-ident-for [db a-ref] (dbi/-ident-for (.-origin-db db) a-ref))
  (-renamed? [db] (dbi/-renamed? (.-origin-db db)))

  dbi/IHistory
  (-time-point [db] (.-time-point db))
  (-origin [db] (.-origin-db db))

  dbi/ISecondaryView
  (-secondary-view [db]
                   (assoc (dbi/-secondary-view (.-origin-db db))
                          :system {:mode :since
                                   :time-point (.-time-point db)}))

  dbi/ISearch
  (-search-context [db] (dbi/context-with-temporal-timepred
                         (dbi/-search-context (.-origin-db db))
                         (since-pred (.-time-point db))))
  (-search [db pattern context]
           (dbi/-search (.-origin-db db) pattern context))
  (-batch-search [db pattern batch-fn context]
                 (dbi/-batch-search (.-origin-db db) pattern batch-fn context))

  dbi/IIndexAccess
  (dbi/-datoms [db index-type cs context]
               (dbi/-datoms (.-origin-db db) index-type cs context))

  (dbi/-seek-datoms [db index-type cs context]
                    (dbi/-seek-datoms (.-origin-db db) index-type cs context))

  (dbi/-rseek-datoms [db index-type cs context]
                     (dbi/-rseek-datoms (.-origin-db db) index-type cs context))

  (dbi/-index-range [db attr start end context]
                    (deeper-index-range (.-origin-db db)
                                        db
                                        attr
                                        start end
                                        context)))

(defn- equiv-db-index [x y]
  (loop [xs (seq x)
         ys (seq y)]
    (cond
      (nil? xs) (nil? ys)
      (= (first xs) (first ys)) (recur (next xs) (next ys))
      :else false)))

(defn- equiv-db [db other]
  ;; The identity case has to come first. Only DB and FilteredDB are
  ;; comparable by content below, so without it a HistoricalDB / AsOfDB /
  ;; SinceDB was not even equal to itself — and `equals` is required to
  ;; be reflexive.
  (or (identical? db other)
      ;; BOTH sides must be content-comparable kinds, not just `other`. Testing
      ;; only `other` let a view reach the content branch as the LEFT argument,
      ;; so `(= (d/history db) db)` answered true while `(= db (d/history db))`
      ;; answered false — `Object.equals` is required to be symmetric, and a
      ;; java.util.HashSet holding both then contains two entries for what one
      ;; side calls the same value. Same one-way asymmetry for AsOfDB and SinceDB.
      (and (or (instance? DB db) (instance? FilteredDB db))
           (or (instance? DB other) (instance? FilteredDB other))
           (or (not (instance? DB other)) (= (hash db) (hash other)))
           (= (dbi/-schema db) (dbi/-schema other))
           (equiv-db-index (dbi/datoms db :eavt []) (dbi/datoms other :eavt [])))))

(defn- db-view-hash
  "Content hash for the DB views (FilteredDB / HistoricalDB / AsOfDB /
   SinceDB), which carry no precomputed `:hash` field of their own.

   Deliberately the SAME additive datom-sum DB maintains incrementally
   (see `:hash` in `new-db`), so a view and a DB holding the same datoms
   hash alike — `equiv-db` reports those equal, so their hashes must
   agree.

   The sum is O(n) to compute — there is no running sum to read off, the
   same reason `count` on a view is O(n) — so it is memoized per instance
   in the view's `hash-cache` volatile: the first hasheq/hashCode scans,
   later calls read the cached value. Views are immutable once constructed
   (only ever assoc'd with non-content keys), so the cache never goes stale.

   `cache` (the view's `hash-cache` volatile) is read by each caller from its
   own typed record and passed in, so this shared fn carries no polymorphic
   field access — which ClojureScript would reject as an un-inferable target."
  [db cache]
  (if-let [h (and cache @cache)]
    h
    (let [h (reduce #(+ %1 (hash %2)) 0 (dbi/datoms db :eavt []))]
      (some-> cache (vreset! h))
      h)))

#?(:cljs
   (do
     ;; Mirror the JVM pr-db EXACTLY (store-id + commit-id + max-tx + max-t, no
     ;; trailing space) so `pr-str` of a DB is identical across platforms.
     (defn pr-db [db w _opts]
       (-write w "#datahike/DB {")
       (-write w ":store-id [")
       (-write w (pr-str (store/store-identity (:store (dbi/-config db)))))
       (-write w " ")
       (-write w (pr-str (:branch (dbi/-config db))))
       (-write w "] ")
       (-write w (str ":commit-id " (pr-str (:datahike/commit-id (:meta db))) " "))
       (-write w (str ":max-tx " (dbi/-max-tx db) " "))
       (-write w (str ":max-t " (dbi/-max-t db)))
       (-write w "}"))

     ;; cljs counterpart of the JVM pr-hist-db — the hist DBs printed via pr-db
     ;; before (wrong flavor + DB fields); now they render #datahike/<flavor>.
     (defn pr-hist-db [db w opts flavor time-point?]
       (-write w (str "#datahike/" flavor " {:origin "))
       (pr-db (dbi/-origin db) w opts)
       (when time-point?
         (-write w (str " :time-point " (dbi/-time-point db))))
       (-write w "}"))))

#?(:clj
   (do
     (defn pr-db [db, ^Writer w]
       (.write w (str "#datahike/DB {"))
       (.write w ":store-id [")
       (.write w (pr-str (store/store-identity (:store (dbi/-config db)))))
       (.write w " ")
       (.write w (pr-str (:branch (dbi/-config db))))
       (.write w "] ")
       (.write w (str ":commit-id " (pr-str (:datahike/commit-id (:meta db))) " "))
       (.write w (str ":max-tx " (dbi/-max-tx db) " "))
       (.write w (str ":max-t " (dbi/-max-t db)))
       (.write w "}"))

     (defn pr-hist-db [db ^Writer w flavor time-point?]
       (.write w (str "#datahike/" flavor " {"))
       (.write w ":origin ")
       (binding [*out* w]
         (pr (dbi/-origin db)))
       (when time-point?
         (.write w " :time-point ")
         (binding [*out* w]
           (pr (dbi/-time-point db))))
       (.write w "}"))

     (defmethod print-method DB [db w] (pr-db db w))
     (defmethod print-method FilteredDB [db w] (pr-db db w)) ;; why not with "FilteredDB" ?
     (defmethod print-method HistoricalDB [db w] (pr-hist-db db w "HistoricalDB" false))
     (defmethod print-method AsOfDB [db w] (pr-hist-db db w "AsOfDB" true))
     (defmethod print-method SinceDB [db w] (pr-hist-db db w "SinceDB" true))

     (defmethod pp/simple-dispatch Datom [^Datom d]
       (pp/pprint-logical-block :prefix "#datahike/Datom [" :suffix "]"
                                (pp/write-out (.-e d))
                                (.write ^Writer *out* " ")
                                (pp/pprint-newline :linear)
                                (pp/write-out (.-a d))
                                (.write ^Writer *out* " ")
                                (pp/pprint-newline :linear)
                                (pp/write-out (.-v d))
                                (.write ^Writer *out* " ")
                                (pp/pprint-newline :linear)
                                (pp/write-out (datom-tx d))))

     (defn- pp-db [db ^Writer w]
       (pp/pprint-logical-block :prefix "#datahike/DB {" :suffix "}"
                                (pp/pprint-logical-block
                                 (pp/write-out :max-tx)
                                 (.write ^Writer *out* " ")
                                 (pp/pprint-newline :linear)
                                 (pp/write-out (dbi/-max-tx db))
                                 (.write ^Writer *out* " ")
                                 (pp/pprint-newline :linear)
                                 (pp/write-out :max-t)
                                 (.write ^Writer *out* " ")
                                 (pp/pprint-newline :linear)
                                 (pp/write-out (dbi/-max-t db)))
                                (pp/pprint-newline :linear)))

     (defmethod pp/simple-dispatch DB [db] (pp-db db *out*))
     (defmethod pp/simple-dispatch FilteredDB [db] (pp-db db *out*))))

(defn- validate-schema-key [a k v expected]
  (when-not (or (nil? v)
                (contains? expected v))
    (throw (ex-info (str "Bad attribute specification for " (pr-str {a {k v}}) ", expected one of " expected)
                    {:error :schema/validation
                     :attribute a
                     :key k
                     :value v}))))

(defn- validate-tuple-schema [a kv]
  (when (= :db.type/tuple (:db/valueType kv))
    (case (some #{:db/tupleAttrs :db/tupleTypes :db/tupleType} (keys kv))
      :db/tupleAttrs (when (not (vector? (:db/tupleAttrs kv)))
                       (throw (ex-info (str "Bad attribute specification for " a ": {:db/tupleAttrs ...} should be a vector}")
                                       {:error     :schema/validation
                                        :attribute a
                                        :key       :db/tupleAttrs})))
      :db/tupleTypes (when (not (vector? (:db/tupleTypes kv)))
                       (throw (ex-info (str "Bad attribute specification for " a ": {:db/tupleTypes ...} should be a vector}")
                                       {:error     :schema/validation
                                        :attribute a
                                        :key       :db/tupleTypes})))
      :db/tupleType  (when (not (keyword? (:db/tupleType kv)))
                       (throw (ex-info (str "Bad attribute specification for " a ": {:db/tupleType ...} should be a keyword}")
                                       {:error     :schema/validation
                                        :attribute a
                                        :key       :db/tupleType}))))))

(defn- validate-schema [schema]
  (doseq [[a-ident kv] schema]
    (let [comp? (:db/isComponent kv false)]
      (validate-schema-key a-ident :db/isComponent (:db/isComponent kv) #{true false})
      (when (and comp? (not= (:db/valueType kv) :db.type/ref))
        (throw (ex-info (str "Bad attribute specification for " a-ident ": {:db/isComponent true} should also have {:db/valueType :db.type/ref}")
                        {:error :schema/validation
                         :attribute a-ident
                         :key :db/isComponent}))))
    (validate-schema-key a-ident :db/unique (:db/unique kv) #{:db.unique/value :db.unique/identity})
    (validate-schema-key a-ident :db/valueType (:db/valueType kv) ds/builtin-value-types)
    (validate-schema-key a-ident :db/cardinality (:db/cardinality kv) #{:db.cardinality/one :db.cardinality/many})
    (validate-tuple-schema a-ident kv)))

(defn to-old-schema [new-schema]
  (if (or (vector? new-schema) (seq? new-schema))
    (reduce
     (fn [acc {:keys [:db/ident] :as schema-entity}]
       (assoc acc ident schema-entity))
     {}
     new-schema)
    new-schema))

(defn- validate-write-schema [schema]
  (when-not (ds/old-schema-valid? schema)
    (log/raise "Incomplete schema attributes, expected at least :db/valueType, :db/cardinality"
               (ds/explain-old-schema schema))))

(defn- allocator-of
  "The allocator state of a database made of `datoms`. `positions` has where
   values refer to entities, by attribute id: `true`, or the slots of a tuple."
  [datoms positions]
  (let [txs (into #{} (comp (map datom-tx) (remove #(= tx0 %))) datoms)
        tx  (reduce max tx0 txs)]
    (-> (reduce (fn [acc ^Datom d]
                  (let [position (get positions (.-a d))]
                    (reduce ids/advance-ref (ids/advance acc (.-e d))
                            (cond (true? position) [(.-v d)]
                                  position         (mids/tuple-refs position (.-v d))))))
                ids/empty-allocator datoms)
        (ids/advance tx)
        (assoc :max-tx tx :tx-count (count txs)))))

(def ^:private multi-valued-schema-attrs #{:db.attr/preds :db.entity/attrs :db.entity/preds :db/formerIdents})

(def ^:private system-ids
  (into {} (keep (fn [{:keys [db/ident db/id]}] (when ident [ident id]))) system-schema))

(defn- schema-datoms
  "The datoms that declare `entries`, entity maps with a `:db/id`. `id-of` maps
   attribute names to ids."
  [id-of entries]
  (vec (for [{:keys [db/id] :as entry} entries
             [k v] (sort-by key (dissoc entry :db/id))
             v     (if (and (multi-valued-schema-attrs k) (coll? v)) v [v])
             :when (some? v)]
         (dd/datom id (id-of k)
                   (if (#{:db/valueType :db/cardinality :db/unique} k) (id-of v v) v)
                   tx0))))

(def ref-datoms (schema-datoms system-ids system-schema))

(defn- with-ids
  "The entries of `schema`, a map from attribute names to properties, as entity
   maps. An entry without a `:db/id` gets the next id of the schema range."
  [schema]
  (let [taken (into #{} (keep (comp :db/id val)) schema)
        free  (remove taken (iterate inc c/first-schema-id))]
    (loop [[[ident entry] & more] (sort-by key schema), free free, acc []]
      (cond
        (nil? ident)   acc
        (:db/id entry) (recur more free (conj acc (assoc entry :db/ident ident)))
        :else          (recur more (rest free) (conj acc (assoc entry :db/ident ident :db/id (first free))))))))

(defn- undeclared-attributes [schema datoms]
  (into {} (comp (map #(.-a ^Datom %))
                 (remove #(or (number? %) (contains? schema %) (contains? c/implicit-schema %)))
                 (remove (into #{} (mapcat :db/formerIdents) (vals schema)))
                 (map #(vector % {})))
        datoms))

(def ^:private system-names (clojure.set/map-invert system-ids))

(defn- described-attributes
  "The schema that `datoms` with the ids of attributes describe themselves, as
   those of another database do."
  [datoms]
  (let [name-of #(if (number? %) (system-names %) (when (contains? system-ids %) %))
        named (into #{} (keep (fn [^Datom d]
                                (when (and (= :db/ident (name-of (.-a d))) (>= (.-e d) c/first-schema-id))
                                  (.-e d))))
                    datoms)
        by-entity (reduce (fn [m ^Datom d]
                            (let [e (.-e d) a (when (contains? named e) (name-of (.-a d)))]
                              (if (nil? a)
                                m
                                (let [v (if (#{:db/valueType :db/cardinality :db/unique} a)
                                          (system-names (.-v d) (.-v d))
                                          (.-v d))]
                                  (if (multi-valued-schema-attrs a)
                                    (update-in m [e a] (fnil conj []) v)
                                    (assoc-in m [e a] v))))))
                          {} datoms)]
    (into {} (for [[e entry] by-entity
                   ;; any other name is refused with its datom
                   :when (keyword? (:db/ident entry))]
               [(:db/ident entry) (-> entry (dissoc :db/ident) (assoc :db/id e))]))))

(defn- checked-names
  "Refuses a `schema` that gives an earlier name to two entities, or the name of
   another one."
  [schema]
  (let [earlier (for [[ident {:db/keys [formerIdents]}] schema, n formerIdents] [n ident])
        twice   (some (fn [[n owners]] (when (next owners) n)) (group-by first earlier))]
    (when-let [n (or twice (some #(when (contains? schema %) %) (map first earlier)))]
      (log/raise (str n " cannot be an earlier name: it is a name of two entities.")
                 {:error :transact/schema :attribute n}))
    schema))

(defn- build-db
  "The database with the attributes of `schema` and the current `datoms`, which
   may name an attribute by its name."
  [datoms schema config store]
  (let [{:keys [keep-history? index]} config
        described     (described-attributes datoms)
        schema        (merge described schema)
        schema        (merge (undeclared-attributes schema datoms) schema)
        entries       (with-ids (checked-names schema))
        present-ids   (into system-ids (map (juxt :db/ident :db/id)) entries)
        ident-ref-map (into (into {} (for [{:db/keys [id formerIdents]} entries, ident formerIdents] [ident id]))
                            present-ids)
        full-schema   (reduce (fn [m {:keys [db/id db/ident] :as entry}]
                                (assoc m ident (dissoc entry :db/id) id ident))
                              c/implicit-schema entries)
        rschema       (dbu/rschema full-schema)
        declarations  (into ref-datoms (schema-datoms ident-ref-map (remove #(= (dissoc % :db/ident) (described (:db/ident %))) entries)))
        datoms        (into declarations
                            (comp (map (fn [^Datom d]
                                         (let [a     (if (number? (.-a d)) (.-a d) (ident-ref-map (.-a d)))
                                               ident (or (get full-schema a) (system-names a))
                                               v     (if (ds/declared-type ident full-schema)
                                                       (ds/recorded-value full-schema ident (.-v d))
                                                       (.-v d))]
                                           (datom (.-e d) a v (datom-tx d) (datom-added d)))))
                                  (remove (set declarations)))
                            datoms)
        indexed       (into #{} (map ident-ref-map) (:db/index rschema))
        index-config  (assoc (:index-config config) :indexed indexed)
        init          (fn [datoms index-type]
                        (di/init-index index store datoms index-type 0 index-config))]
    (map->DB
     (merge
      (allocator-of datoms (update-keys (:positions (mids/id-positions full-schema nil)) ident-ref-map))
      {:schema          full-schema
       :rschema         rschema
       :config          config
       :eavt            (init datoms :eavt)
       :aevt            (init datoms :aevt)
       :avet            (init (filter (fn [^Datom d] (contains? indexed (.-a d))) datoms) :avet)
       :op-count        (count datoms)
       :hash            (transduce (map hash) + 0 datoms)
       :system-entities c/system-entities
       :ident-ref-map   ident-ref-map
       :ref-ident-map   (clojure.set/map-invert present-ids)
       :meta            (dii/mark-counts-complete (meta-data) index)}
      (when keep-history?
        {:temporal-eavt (di/empty-index index store :eavt index-config)
         :temporal-aevt (di/empty-index index store :aevt index-config)
         :temporal-avet (di/empty-index index store :avet index-config)})))))

(defn- complete-config [user-config]
  (let [config (-> (merge (dc/storeless-config) user-config)
                   dc/with-attribute-ids
                   (dc/with-schema-mode :open))]
    (dc/validate-config config)
    (dc/remove-nils config)))

(defn ^DB empty-db
  "A database without user data. `schema` maps attribute names to their
   properties, or is a collection of schema entities. Prefer `create-database`."
  ([] (empty-db nil nil nil))
  ([schema] (empty-db schema nil nil))
  ([schema user-config] (empty-db schema user-config nil))
  ([schema user-config store]
   {:pre [(or (nil? schema) (map? schema) (coll? schema))]}
   (let [config (complete-config user-config)
         schema (to-old-schema schema)]
     (if (= :open (:schema-mode config))
       (validate-schema schema)
       (validate-write-schema schema))
     (build-db nil schema config store))))

(defn ^DB init-db
  "The database that holds `datoms`. Attributes that `schema` does not declare
   are installed without properties."
  ([datoms] (init-db datoms nil nil nil))
  ([datoms schema] (init-db datoms schema nil nil))
  ([datoms schema user-config] (init-db datoms schema user-config nil))
  ([datoms schema user-config store]
   (validate-schema schema)
   (build-db datoms schema (complete-config user-config) store)))

(defn- attributes-of
  "The attributes that have datoms in an AEVT-ordered `index`, found by
   seeking past each one — O(#attributes · log n), no scan."
  [index]
  (loop [d   (first (di/-seq index))
         acc (transient [])]
    (if d
      (let [a (.-a ^Datom d)]
        (recur (first (di/-slice index (datom emax a nil txmax) nil :aevt))
               (conj! acc a)))
      (persistent! acc))))

(defn- attr-counts
  "Datoms per attribute: one O(log n) `count-slice` per attribute on the
   AEVT-ordered `aevt` when it carries subtree counts, else a scan of `eavt`."
  [db aevt eavt temporal?]
  (if (di/-has-subtree-counts? aevt)
    (let [cmp (dd/index-type->cmp-quick :aevt (not temporal?))]
      (into {}
            (map (fn [a]
                   [(dbi/ident-for db a :error-on-missing)
                    (di/-count-slice aevt (datom e0 a nil tx0) (datom emax a nil txmax) cmp)]))
            (attributes-of aevt)))
    (reduce (fn [m ^Datom d]
              (update m (dbi/ident-for db (.-a d) :error-on-missing) (fnil inc 0)))
            {}
            (di/-seq eavt))))

(defn metrics
  "Datom counts: `:count`, `:avet-count`, `:per-attr-counts`, and with history
   `:temporal-count` and `:temporal-avet-count`, which count what is no longer
   current: ended assertions and their retractions — from the indices' subtree
   counts, so a large database answers in O(#attributes · log n). Pass
   `{:per-entity-counts? true}` for `:per-entity-counts` as well; that one is a
   walk over every datom, with a map entry per entity, and is off by default."
  ([^DB db] (metrics db {}))
  ([^DB db {:keys [per-entity-counts?]}]
   (let [rschema  (.-rschema db)
         indexed  (fn [counts]
                    (->> counts
                         (m/filter-keys #(contains? (:db/index rschema) %))
                         vals
                         (reduce + 0)))
         per-attr (attr-counts db (.-aevt db) (.-eavt db) false)]
     (cond-> {:count           (di/-count (.-eavt db))
              :avet-count      (indexed per-attr)
              :per-attr-counts per-attr}
       per-entity-counts?
       (assoc :per-entity-counts
              (reduce (fn [m ^Datom d] (update m (.-e d) (fnil inc 0))) {} (di/-seq (.-eavt db))))

       (dbi/-keep-history? db)
       (merge (let [temporal (attr-counts db (.-temporal-aevt db) (.-temporal-eavt db) true)]
                {:temporal-count      (di/-count (.-temporal-eavt db))
                 :temporal-avet-count (indexed temporal)}))))))
