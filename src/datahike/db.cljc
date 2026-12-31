(ns ^:no-doc datahike.db
  (:refer-clojure :exclude [seqable?])
  (:require
   [clojure.data :as data]
   #?(:cljs [is.simm.partial-cps.async :refer [await] :refer-macros [async]])
   #?(:cljs [is.simm.partial-cps.sequence :as ps :include-macros true])
   [clojure.walk :refer [postwalk]]
   #?(:clj [clojure.pprint :as pp])
   [datahike.array :as arr]
   [datahike.config :as dc]
   [datahike.constants :as c :refer [ue0 e0 tx0 utx0 emax txmax system-schema]]
   [datahike.datom :as dd :refer [datom datom-tx datom-added]]
   [datahike.db.interface :as dbi]
   [datahike.db.search :as dbs]
   [datahike.db.utils :as dbu]
   [datahike.dependency-tracking :as tracking]
   [datahike.index :as di]
   [datahike.index.interface :as dii]
   [datahike.index.secondary :as sec]
   [datahike.schema :as ds]
   [datahike.store :as store]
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

(defn- live-now?
  "Is this history entry actually the LIVE datom, merged in from the current
   tree rather than read out of a temporal one?

   `distinct-datoms` unions the current datoms of card-many and `:db/noHistory`
   attributes into the history stream, and after that merge nothing distinguishes
   a superseded assertion from a live one — they are both `[e a v tx true]`. The
   current tree answers it: if it holds this exact `[e a v]` at this exact `tx`,
   this entry IS the live datom.

   `=` on Datoms compares `[e a v]` only, so the tx has to be compared
   explicitly."
  [db ^Datom d]
  (when-let [^Datom c (first (dbi/search db [(.-e d) (.-a d) (.-v d)]))]
    (= (datom-tx c) (datom-tx d))))

(defn assemble-datoms-xform
  ([db] (assemble-datoms-xform db live-now?))
  ([db live?]
   (mapcat
    (fn [[[_ a] datoms]]
      (if (dbu/multival? db a)
       ;; Sorted so that within one transaction ASSERTIONS are folded before
       ;; RETRACTIONS, which makes the retraction win on a tie. A temporal
       ;; assertion and retraction sharing a tx can only mean the datom was
       ;; created and removed inside that transaction, so absent is right.
       ;;
       ;; That alone would be wrong for the other order — retract-then-assert,
       ;; where the re-assertion is live and must survive. It is not in the
       ;; temporal tree at all; it arrives from the current tree via the merge,
       ;; and `live-now?` is what tells the two apart. Only values the fold
       ;; dropped are probed, so the lookup is paid on retracted values only.
       ;; The fold itself reports which values need that probe: a `dissoc` whose
       ;; victim was asserted at the SAME tx is precisely the ambiguous case.
       ;; Anything else the fold already resolves, so an ordinary retraction
       ;; costs no lookup. Written with an explicit comparator and no grouping
       ;; because both allocate per datom on a hot path — with `juxt` keys and a
       ;; `group-by` this scan measured 30ms against a 19ms baseline.
        (let [ordered (sort (fn [^Datom a ^Datom b]
                              (let [c (compare (datom-tx a) (datom-tx b))]
                                (if (zero? c)
                                  (compare (if (datom-added a) 0 1)
                                           (if (datom-added b) 0 1))
                                  c)))
                            datoms)
             ;; a volatile rather than a tuple accumulator: the fold runs per
             ;; datom and a `[cur amb]` pair allocated on every step, which cost
             ;; more than the probe it was there to avoid
              ambiguous (volatile! nil)
              surviving (reduce (fn [cur ^Datom d]
                                  (if (datom-added d)
                                    (assoc cur (arr/value-key (.-v d)) d)
                                    (let [k (arr/value-key (.-v d))
                                          ^Datom prev (get cur k)]
                                      (when (and prev (= (datom-tx prev) (datom-tx d)))
                                        (vswap! ambiguous conj prev))
                                      (dissoc cur k))))
                                {}
                                ordered)
              ambiguous @ambiguous
              revived (when ambiguous
                        (reduce (fn [m ^Datom d]
                                  (if (live? db d) (assoc m (arr/value-key (.-v d)) d) m))
                                {} ambiguous))]
          (vals (if revived (merge surviving revived) surviving)))
       ;; Cardinality-one, same rule but PER VALUE. The group is keyed by
       ;; [e a], so a transaction that retracts one value and asserts another
       ;; — `[[:db/retract e :aka "Tupen"] [:db/add e :aka "Devil"]]` — has both
       ;; a retraction and an assertion at the latest tx, and only the retracted
       ;; VALUE may be suppressed by it.
        (let [last-ea-tx (apply max (map datom-tx datoms))
              at-last (filter #(= last-ea-tx (datom-tx %)) datoms)
              retracted-at-last (set (map #(arr/value-key (.-v ^Datom %)) (remove datom-added at-last)))
              added-at-last (filter datom-added at-last)
             ;; an assertion whose own value was not retracted in the same tx
              survivor (first (remove #(contains? retracted-at-last (arr/value-key (.-v ^Datom %)))
                                      added-at-last))]
          (if survivor
            [survivor]
           ;; No assertion survived the tx on its own, so every one of them was
           ;; also retracted in it. Such a value is still live if the retraction
           ;; came FIRST — retract-then-assert — and only the current indices can
           ;; say. Deliberately inside this branch: as a `let` binding it ran on
           ;; every cardinality-one group, one index probe per group, even though
           ;; a survivor makes the answer irrelevant. That is the common case.
            (if-let [live (first (filter #(live? db %) added-at-last))]
              [live]
              []))))))))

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
  [db context datoms time-xform xform live? order]
  (if (dbi/context-historical? context)
    (into [] (dbi/nil-comp time-xform xform) datoms)
    (let [groups (transduce time-xform
                            (group-by-step (fn [^Datom d] [(.-e d) (.-a d)]))
                            datoms)
          assemble (assemble-datoms-xform db live?)]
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
                             xform live-now? order)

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
                  (let [ctx {:ident-ref-map (:ident-ref-map db)}]
                    (into {}
                          (map (fn [[k idx]]
                                 (let [idx (if (satisfies? sec/IDbContextAware idx)
                                             (sec/-with-db-context idx ctx)
                                             idx)]
                                   [k (if (satisfies? sec/ITransientSecondaryIndex idx)
                                        (if (and (sec/durable-secondary? idx)
                                                 (= :pure
                                                    sec/*durable-secondary-write-context*)
                                                 (not (sec/pure-secondary-mutation? idx)))
                                          idx
                                          (sec/track-secondary-transient!
                                           (sec/-as-transient idx)))
                                        idx)])))
                          indices)))))))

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
     ;; Keep the original current slice for same-transaction ties. A
     ;; Datom key compares EAV only, so the live tx is checked separately.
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
          (let [txs (await (matching-txs db rows pred (dissoc opts :retain!)))
                live (delay (into {} (map (juxt identity datom-tx)) current))]
            (time-selected-datoms db context rows
                                  (comp check-xf (filter #(contains? txs (datom-tx %))))
                                  xf (fn [_ d] (= (datom-tx d) (get @live d)))
                                  (index-order index false)))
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
                                                    (= (.-v d) (.-v start))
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
                      (log/raise "Attribute"
                                 attr "should be marked as :db/index true" {}))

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

(defrecord-updatable DB [schema eavt aevt avet temporal-eavt temporal-aevt temporal-avet max-eid max-tx op-count rschema hash config system-entities ident-ref-map ref-ident-map secondary-indices meta]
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
  (-max-eid [db] (.-max-eid db))
  (-config [db] (.-config db))
  (-ref-for [db a-ident]
            (if (:attribute-refs? (.-config db))
              (let [ref (get (.-ident-ref-map db) a-ident)]
                (when (nil? ref)
                  (log/warn :datahike/attribute-not-found {:attribute a-ident}))
                ref)
              a-ident))
  (-ident-for [db a-ref]
              (if (:attribute-refs? (.-config db))
                (get (.-ref-ident-map db) a-ref)
                a-ref))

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
  (-max-eid [db] (dbi/-max-eid (.-unfiltered-db db)))
  (-config [db] (dbi/-config (.-unfiltered-db db)))
  (-ref-for [db a-ident] (dbi/-ref-for (.-unfiltered-db db) a-ident))
  (-ident-for [db a-ref] (dbi/-ident-for (.-unfiltered-db db) a-ref))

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
  (-max-eid [db] (dbi/-max-eid (.-origin-db db)))
  (-config [db] (dbi/-config (.-origin-db db)))
  (-ref-for [db a-ident] (dbi/-ref-for (.-origin-db db) a-ident))
  (-ident-for [db a-ref] (dbi/-ident-for (.-origin-db db) a-ref))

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
  (-max-eid [db] (dbi/-max-eid (.-origin-db db)))
  (-config [db] (dbi/-config (.-origin-db db)))
  (-ref-for [db a-ident] (dbi/-ref-for (.-origin-db db) a-ident))
  (-ident-for [db a-ref] (dbi/-ident-for (.-origin-db db) a-ref))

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
  (-max-eid [db] (dbi/-max-eid (.-origin-db db)))
  (-config [db] (dbi/-config (.-origin-db db)))
  (-ref-for [db a-ident] (dbi/-ref-for (.-origin-db db) a-ident))
  (-ident-for [db a-ref] (dbi/-ident-for (.-origin-db db) a-ref))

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
     ;; Mirror the JVM pr-db EXACTLY (store-id + commit-id + max-tx + max-eid, no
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
       (-write w (str ":max-eid " (dbi/-max-eid db)))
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
       (.write w (str ":max-eid " (dbi/-max-eid db)))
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
                                 (pp/write-out :max-eid)
                                 (.write ^Writer *out* " ")
                                 (pp/pprint-newline :linear)
                                 (pp/write-out (dbi/-max-eid db)))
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
    (validate-schema-key a-ident :db/valueType (:db/valueType kv) #{:db.type/ref :db.type/tuple})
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

(defn init-max-eid [eavt]
  ;; solved with reverse slice first in datascript
  (if-let [datoms (di/-slice
                   eavt
                   (datom e0 nil nil tx0)
                   (datom (dec tx0) nil nil txmax)
                   :eavt)]
    (-> datoms vec rseq first :e)                           ;; :e of last datom in slice
    e0))

(defn get-max-tx [eavt]
  (transduce (map (fn [^Datom d] (datom-tx d))) max tx0 (di/-all eavt)))

(defn- system-schema-datoms [system-schema]
  (let [idents (reduce (fn [m {:keys [db/ident db/id]}]
                         (assoc m ident id))
                       {}
                       system-schema)]
    (->> system-schema
         (mapcat
          (fn [{:keys [db/id] :as i}]
            (reduce-kv
             (fn [coll k v]
               (let [v-ref (idents v)
                       ;; datom val can be system schema eid (v-ref), or ident or regular (v)
                     d-val (if (and (not= k :db/ident) v-ref) v-ref v)]
                 (conj coll (dd/datom id (idents k) d-val tx0))))
             []
             (dissoc i :db/id))))
         vec)))

(def ref-datoms (system-schema-datoms system-schema))

(def ^:private ref-datoms-hash
  (reduce #(+ %1 (hash %2)) 0 ref-datoms))

(defn restore-system-datom-hash
  "Legacy attribute-ref databases started their running sum at zero. Recover
   the missing term from the immutable system schema installed by the creating
   release. Its attribute ids and definitions can differ from today's. The
   bootstrap transaction itself has no ident and is absent from that schema."
  [schema system-entities]
  (let [bootstrap (some #(when (= tx0 (:db/id %)) %) system-schema)
        entries (into [bootstrap]
                      (keep (fn [[ident spec]]
                              (when (and (map? spec) (contains? system-entities (:db/id spec)))
                                (assoc spec :db/ident ident))))
                      schema)]
    (transduce (map hash) + 0 (system-schema-datoms entries))))

(defn get-ident-ref-map
  "Maps IDs of system entities to their names (keyword) and attribute names to the attribute's specification"
  [schema]
  (reduce
   (fn [m [a {:keys [db/id]}]]
     (when a
       (assoc m a id)))
   {}
   schema))

(defn- initial-meta [index attribute-refs?]
  (cond-> (dii/mark-counts-complete (meta-data) index)
    attribute-refs? (assoc :datahike/hash-includes-system-datoms? true)))

(defn ^DB empty-db
  "Prefer create-database in api, schema only in index for attribute reference database."
  ([] (empty-db nil nil nil))
  ([schema] (empty-db schema nil nil))
  ([schema user-config] (empty-db schema user-config nil))
  ([schema user-config store]
   {:pre [(or (nil? schema) (map? schema) (coll? schema))]}
   (let [complete-config (merge (dc/storeless-config) user-config)
         _ (dc/validate-config complete-config)
         complete-config (dc/remove-nils complete-config)
         {:keys [keep-history? index schema-flexibility attribute-refs?]} complete-config
         on-read? (= :read schema-flexibility)
         schema (to-old-schema schema)
         _ (if on-read?
             (validate-schema schema)
             (validate-write-schema schema))
         complete-schema (merge schema
                                (if attribute-refs?
                                  c/ref-implicit-schema
                                  c/non-ref-implicit-schema))
         rschema (dbu/rschema complete-schema)
         ident-ref-map (if attribute-refs? (get-ident-ref-map complete-schema) {})
         ref-ident-map (if attribute-refs? (clojure.set/map-invert ident-ref-map) {})
         system-entities (if attribute-refs? c/system-entities #{})
         indexed (if attribute-refs?
                   (set (map ident-ref-map (:db/index rschema)))
                   (:db/index rschema))
         index-config (merge (:index-config complete-config)
                             {:indexed indexed})
         eavt (if attribute-refs?
                (di/init-index index store ref-datoms :eavt 0 index-config)
                (di/empty-index index store :eavt index-config))
         aevt (if attribute-refs?
                (di/init-index index store ref-datoms :aevt 0 index-config)
                (di/empty-index index store :aevt index-config))
         indexed-datoms (filter (fn [[_ a _ _]] (contains? indexed a)) ref-datoms)
         avet (if attribute-refs?
                (di/init-index index store indexed-datoms :avet 0 index-config)
                (di/empty-index index store :avet index-config))
         max-eid (if attribute-refs? ue0 e0)
         max-tx (if attribute-refs? utx0 tx0)]
     (map->DB
      (merge
       {:schema complete-schema
        :rschema rschema
        :config complete-config
        :eavt eavt
        :aevt aevt
        :avet avet
        :max-eid max-eid
        :max-tx max-tx
        :hash (if attribute-refs? ref-datoms-hash 0)
        :system-entities system-entities
        :ref-ident-map ref-ident-map
        :ident-ref-map ident-ref-map
        :meta (initial-meta index attribute-refs?)
        :op-count (if attribute-refs? (count ref-datoms) 0)}
       (when keep-history?                                  ;; no difference for attribute references since no update possible
         {:temporal-eavt eavt
          :temporal-aevt aevt
          :temporal-avet avet}))))))

(defn ^DB init-db
  ([datoms] (init-db datoms nil nil nil))
  ([datoms schema] (init-db datoms schema nil nil))
  ([datoms schema user-config] (init-db datoms schema user-config nil))
  ([datoms schema user-config store]
   (validate-schema schema)
   (let [{:keys [index keep-history? attribute-refs?] :as complete-config}  (merge (dc/storeless-config) user-config)
         _ (dc/validate-config complete-config)
         complete-schema (merge schema
                                (if attribute-refs?
                                  c/ref-implicit-schema
                                  c/non-ref-implicit-schema))
         rschema (dbu/rschema complete-schema)
         ident-ref-map (if attribute-refs? (get-ident-ref-map schema) {})
         ref-ident-map (if attribute-refs? (clojure.set/map-invert ident-ref-map) {})
         system-entities (if attribute-refs? c/system-entities #{})

         indexed (if attribute-refs?
                   (set (map ident-ref-map (:db/index rschema)))
                   (:db/index rschema))
         new-datoms (if attribute-refs? (concat ref-datoms datoms) datoms)
         indexed-datoms (filter (fn [[_ a _ _]] (contains? indexed a)) new-datoms)
         op-count 0
         index-config (assoc (:index-config complete-config)
                             :indexed indexed)
         avet (di/init-index index store indexed-datoms :avet op-count index-config)
         eavt (di/init-index index store new-datoms :eavt op-count index-config)
         aevt (di/init-index index store new-datoms :aevt op-count index-config)
         max-eid (init-max-eid eavt)
         max-tx (get-max-tx eavt)
         op-count (count new-datoms)]
     (map->DB (merge {:schema complete-schema
                      :rschema rschema
                      :config complete-config
                      :eavt eavt
                      :aevt aevt
                      :avet avet
                      :max-eid max-eid
                      :max-tx max-tx
                      :op-count op-count
                      :hash (reduce #(+ %1 (hash %2)) (if attribute-refs? ref-datoms-hash 0) datoms)
                      :system-entities system-entities
                      :meta (initial-meta index attribute-refs?)
                      :ref-ident-map ref-ident-map
                      :ident-ref-map ident-ref-map}
                     (when keep-history?
                       {:temporal-eavt (di/empty-index index store :eavt index-config)
                        :temporal-aevt (di/empty-index index store :aevt index-config)
                        :temporal-avet (di/empty-index index store :avet index-config)}))))))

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
   AEVT-ordered `aevt` when it carries subtree counts, else a scan of `eavt`
   (the hitchhiker tree's `-seq` assumes EAVT order)."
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
   `:temporal-count` and `:temporal-avet-count` — from the indices' subtree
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
