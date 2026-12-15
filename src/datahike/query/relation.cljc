(ns datahike.query.relation
  "Relation record and relational algebra utilities.
   Extracted from datahike.query to break circular dependencies
   between datahike.query and datahike.query.execute."
  (:require
   #?(:cljs [is.simm.partial-cps.async :refer [await] :refer-macros [async]])
   [clojure.set :as set]
   [datahike.array :as arr]
   [datahike.constants :as constants]
   [datahike.query.analyze :as analyze]
   [datahike.query.ir :as ir]
   [datahike.query.cancel :as cancel]
   [datahike.query.resource :as resource]
   [datahike.db.interface :as dbi]
   [datahike.db.utils :as dbu]
   [datahike.tools :as dt]
   [replikativ.logging :as log]
   [org.replikativ.persistent-sorted-set.arrays :as da]))

#?(:clj (set! *warn-on-reflection* true))

;; ---------------------------------------------------------------------------
;; Relation record

;; attrs:
;;    {?e 0, ?v 1} or {?e2 "a", ?age "v"}
;; tuples:
;;    [ #js [1 "Ivan" 5 14] ... ]
;; or [ (Datom. 2 "Oleg" 1 55) ... ]
(defrecord Relation [attrs tuples])

;; ---------------------------------------------------------------------------
;; Shared predicates

(defn free-var? [sym]
  (and (symbol? sym)
       (= \? (first (name sym)))))

;; ---------------------------------------------------------------------------
;; Set utilities

(defn context-bound-vars
  "Variables supplied by scalar constants and by columns of materialized relations."
  [context]
  (into (set (keys (:consts context)))
        (mapcat (comp keys :attrs))
        (:rels context)))

(defn check-all-bound [context vars form]
  (let [bound (context-bound-vars context)]
    (when-not (set/subset? vars bound)
      (let [missing (set/difference (set vars) bound)]
        (log/raise "Insufficient bindings: " missing " not bound in " form
                   {:error :query/where
                    :form form
                    :vars missing})))))

(defn intersect-keys [attrs1 attrs2]
  (set/intersection (set (keys attrs1))
                    (set (keys attrs2))))

(defn same-keys? [a b]
  (and (= (count a) (count b))
       (every? #(contains? b %) (keys a))))

;; ---------------------------------------------------------------------------
;; Dynamic vars

(def ^{:dynamic true
       :doc "Comparison slot by variable for the pattern being matched."}
  *pattern-slots* nil)

(def ^{:dynamic true
       :doc "Default pattern source. Lookup refs, patterns, rules will be resolved with it"}
  *implicit-source* nil)

;; ---------------------------------------------------------------------------
;; Tuple operations

(defn tget
  "(get tuple idx), without reflection when the tuple is an array: `get` on an
   array goes through java.lang.reflect.Array on the JVM."
  [tuple idx]
  (if (da/array? tuple)
    (aget ^objects tuple (int idx))
    (get tuple idx)))

#?(:cljs
   (defn predicate-failure [sym e]
     ;; Incomparable values can fail an ordinary comparison. User errors,
     ;; storage failures and structured exceptions must reach the caller.
     (if (and (or (contains? analyze/range-ops sym) (#{'before? 'after?} sym)) (nil? (ex-data e)))
       false
       (throw e))))

(defn tuple-call
  "Bind static operands once for this execution. Only tuple columns vary by row.
   Arguments retained by a user function stay valid after the next row."
  [{:keys [consts sources literal-values]} attrs f args]
  (let [readers (mapv (fn [a]
                        (cond
                          (not (symbol? a))
                          (constantly (cond
                                        (ir/literal-operand? a) (nth literal-values (:index a))
                                        (analyze/quote-form? a) (second a)
                                        :else a))
                          (contains? consts a) (constantly (get consts a))
                          (contains? sources a) (constantly (get sources a))
                          :else (let [col (get attrs a)]
                                  (if (some? col) #(tget % col) (constantly nil)))))
                      args)
        n (count readers)
        [a b c] readers]
    ;; Fixed arities do not allocate an argument collection per row.
    (case n
      0 (fn [_] (f))
      1 (fn [row] (f (a row)))
      2 (fn [row] (f (a row) (b row)))
      3 (fn [row] (f (a row) (b row) (c row)))
      (fn [row]
        (let [argv (da/make-array n)]
          (dotimes [i n]
            (da/aset argv i ((nth readers i) row)))
          (apply f argv))))))

(defn ref-slot?
  "Does the value of this concrete attribute hold an entity in this source?"
  [source attr]
  (and (or (keyword? attr) (string? attr)
           (and (number? attr) (dbi/-ident-for source attr)))
       (dbu/ref? source attr)))

(defn- lookup-ref-shape? [v]
  ;; the attribute by ident (a keyword, or a string), or by id under
  ;; :attribute-refs?
  (and (sequential? v) (= 2 (count v))
       (let [a (first v)] (or (keyword? a) (number? a) (string? a)))))

#?(:cljs
   (def ^:dynamic *join-ids*
     "Snapshot-local keys for one synchronous hash join after a suspendable scan."
     nil))

#?(:cljs
   (defn- join-entid [db value]
     (if *join-ids*
       (if (contains? *join-ids* value)
         (get *join-ids* value)
         (throw (ex-info "Unprepared entity join key" {:error :query/unsupported-async})))
       (dbu/entid db value))))

#?(:cljs
   (defn prepare-join-ids
     "Only bound columns that join an entity slot need translation. Leave
      their tuples intact: two lookup refs can name the same entity and
      still have distinct projected values. An unmatched key stays data."
     [db rels slots opts]
     (let [account (resource/account :join-lookup)
           check! (:check! opts)
           keys (for [{:keys [attrs tuples]} rels
                      [v idx] attrs
                      :let [slot (get slots v)]
                      :when (or (#{:entity :ident :attribute} slot) (and (free-var? slot) (contains? attrs slot)))
                      t tuples
                      :let [_ (when check! (check!))
                            x (tget t idx)
                            x (if (array? x) (array-seq x) x)]
                      :when (or (and (= slot :attribute) (number? x)
                                     (not (:attribute-refs? (dbi/-config db)))
                                     (integer? x) (<= 1 x constants/emax))
                                (and (not= slot :attribute) (keyword? x))
                                (and (not= slot :ident) (lookup-ref-shape? x)
                                     (dbu/is-attr? db (first x) :db/unique)))]
                  [x slot])]
       (async
        (loop [xs (seq keys) ids {}]
          (if xs
            (let [[x slot] (first xs)
                  ids (if (contains? ids x)
                        ids
                        (do
                          (when account (resource/reserve! account 2))
                          (let [eid (try (if (number? x)
                                           (:v (first (await (dbi/datoms db :eavt [x :db/ident] (assoc opts :limit 1)))))
                                           (await (dbu/lookup-entid db x nil opts)))
                                         (catch :default e
                                           (when-not (#{"lookup-ref" "entity-id"}
                                                      (some-> (:error (ex-data e)) namespace))
                                             (throw e))))]
                            (assoc ids x eid))))
                  ;; Attribute lookup pairs require two translations on
                  ;; keyword stores, from pair to eid, then eid to ident.
                  eid (get ids x)
                  more (next xs)]
              (recur (if (and (= slot :attribute) (sequential? x) (number? eid)
                              (not (:attribute-refs? (dbi/-config db))) (not (contains? ids eid)))
                       (cons [eid :attribute] more)
                       more) ids))
            ids))))))

(defn input-slots
  "Caller bindings may denote lookup refs. Stored tuples are plain data,
   even when their first element happens to be a unique attribute."
  [slots lookup-vars]
  (reduce-kv (fn [out v slot]
               (cond
                 (contains? lookup-vars v) out
                 (= slot :entity) (assoc out v :ident)
                 (free-var? slot) (dissoc out v)
                 :else out)) slots slots))

(defn entity-slot-value [db db? lookup-refs? eid]
  (cond
    (number? eid) eid                               ;; quick path to avoid fn call
    ;; Only a value that can be a lookup ref is resolved: a tuple
    ;; value such as [1 2 3] in a ref column is data that matches no
    ;; entity, and asking entid for it threw.
    (sequential? eid) (if (and lookup-refs? db? (lookup-ref-shape? eid)
                               (dbu/is-attr? db (first eid) :db/unique))
                        ;; a value that is not a resolvable lookup
                        ;; ref stays what it is and matches nothing
                        (or (try #?(:clj (dbu/entid db eid) :cljs (join-entid db eid))
                                 (catch #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) e
                                   ;; only a value that is not a resolvable
                                   ;; lookup ref; any other failure (a missing
                                   ;; index node, say) still propagates
                                   (if (#{"lookup-ref" "entity-id"}
                                        (some-> (:error (ex-data e)) namespace))
                                     nil
                                     (throw e))))
                            eid)
                        eid)
    #?@(:cljs [(and lookup-refs? (array? eid))
               (entity-slot-value db db? lookup-refs? (array-seq eid))])
    ;; An ident names an entity where one is expected, as in Datomic:
    ;; `:in $ ?i` with `:an/ident` joins `[?e :ref-attr ?i]` (#75).
    (and db? (keyword? eid)) (or #?(:clj (dbu/entid db eid) :cljs (join-entid db eid)) eid)
    :else eid))

(defn attribute-slot-value
  "Express a binding in the form this source stores in its attribute slot."
  [db value missing]
  (let [refs? (:attribute-refs? (dbi/-config db))]
    (cond
      (and refs? (keyword? value)) (dbi/ref-for db value :no-match)
      (and refs? (number? value)) (if (dbi/-ident-for db value) value missing)
      (and (not refs?) (number? value))
      (or (when (and (integer? value) (<= 1 value constants/emax))
            #?(:clj (:v (first (dbi/datoms db :eavt [value :db/ident])))
               :cljs (if *join-ids* (join-entid db value)
                         (:v (first (dbi/datoms db :eavt [value :db/ident]))))))
          missing)
      (or (sequential? value) #?(:cljs (array? value) :clj false))
      (let [eid (entity-slot-value db true true value)]
        (if (number? eid) (attribute-slot-value db eid missing) missing))
      :else value)))

(defn attribute-value-getter
  "Compare a value using the attribute in the same tuple."
  [db attrs a v]
  (let [ai (get attrs a)
        vi (get attrs v)]
    (fn [tuple]
      (let [value (tget tuple vi)
            attr (tget tuple ai)]
        (if (and (or (keyword? value) (sequential? value) (da/array? value))
                 (ref-slot? db (attribute-slot-value db attr nil)))
          (entity-slot-value db true true value)
          value)))))

(defn getter-fn [attrs attr]
  (let [idx (attrs attr)
        slot (get *pattern-slots* attr)
        db *implicit-source*]
    (case slot
      :attribute (fn [tuple]
                   (let [value (tget tuple idx)]
                     (attribute-slot-value db value value)))
      (:entity :ident)
      (let [lookup-refs? (= slot :entity)
            db? (dbu/db? db)]
        (fn [tuple] (entity-slot-value db db? lookup-refs? (tget tuple idx))))
      (if (and (free-var? slot) (contains? attrs slot))
        (attribute-value-getter db attrs slot attr)
        (fn [tuple] (tget tuple idx))))))

;; THE key rule lives in datahike.array — see `value-key` there, and its twin
;; `native-key` for the planner's java.util/JS probe containers. A join hashes
;; into Clojure containers, so this is the Clojure-equality one.
(def join-key arr/value-key)

(defn tuple-key-fn
  "Builds the join key for a tuple. THE implementation — `datahike.query`'s
   var of the same name delegates here, because the planner joins through this
   namespace and the base engine through that one, and two copies of one rule
   is how a fix lands on one engine only."
  [getters]
  (if (== (count getters) 1)
    (let [g (first getters)]
      (fn [tuple] (join-key (g tuple))))
    (let [getters (to-array getters)]
      (fn [tuple]
        (list* #?(:cljs (.map getters #(join-key (% tuple)))
                  :clj (to-array (map #(join-key (% tuple)) getters))))))))

(defn hash-attrs
  "Index tuple references by join key. The optional key width counts structural
   key cells, not the size of values stored in them. One account spans every
   bucket: a tuple reference costs one slot, and a new key/bucket costs its key
   width plus two container references. Input tuples themselves are shared."
  ([key-fn tuples] (hash-attrs key-fn tuples 1))
  ([key-fn tuples key-width]
   (let [account (resource/account :join-index)
         tick (when cancel/*cancel* (cancel/ticker))]
     ;; Check the temporary key's known width before invoking its constructor.
     ;; Custom key functions and the values inside keys are not allocator-owned.
     (when (and account (seq tuples))
       (resource/check-size! :join-key key-width))
     (loop [tuples tuples
            hash-table (transient {})]
       (if-some [tuple (first tuples)]
         (let [_ (when tick (tick))
               key (key-fn tuple)
               bucket (get hash-table key)]
           (when account
             (resource/reserve! account (if bucket 1 (resource/checked-add key-width 3))))
           (recur (next tuples)
                  (assoc! hash-table key (conj (or bucket '()) tuple))))
         (persistent! hash-table))))))

(defn join-tuples [t1 #?(:cljs idxs1
                         :clj ^{:tag "[Ljava.lang.Object;"} idxs1)
                   t2 #?(:cljs idxs2
                         :clj ^{:tag "[Ljava.lang.Object;"} idxs2)]
  (let [l1 (alength idxs1)
        l2 (alength idxs2)
        #?@(:clj [^objects res (da/make-array (+ l1 l2))]
            :cljs [res (da/make-array (+ l1 l2))])]
    (dotimes [i l1]
      (aset res i (tget t1 (aget idxs1 i))))
    (dotimes [i l2]
      (aset res (+ l1 i) (tget t2 (aget idxs2 i))))
    res))

;; ---------------------------------------------------------------------------
;; Relational algebra

(defn hash-join [rel1 rel2]
  (let [tuples1      (:tuples rel1)
        tuples2      (:tuples rel2)
        attrs1       (:attrs rel1)
        attrs2       (:attrs rel2)
        common-attrs (vec (intersect-keys (:attrs rel1) (:attrs rel2)))
        common-gtrs1 (map #(getter-fn attrs1 %) common-attrs)
        common-gtrs2 (map #(getter-fn attrs2 %) common-attrs)
        keep-attrs1  (keys attrs1)
        keep-attrs2  (vec (set/difference (set (keys attrs2)) (set (keys attrs1))))
        keep-idxs1   (to-array (map attrs1 keep-attrs1))
        keep-idxs2   (to-array (map attrs2 keep-attrs2))
        key-fn1      (tuple-key-fn common-gtrs1)
        key-fn2      (tuple-key-fn common-gtrs2)
        output-account (resource/account :join-output)
        output-slots (when output-account
                       (resource/tuple-slots (+ (alength keep-idxs1)
                                                (alength keep-idxs2))))]
    (if (or (empty? tuples1) (empty? tuples2))
      (Relation. (zipmap (concat keep-attrs1 keep-attrs2) (range)) [])
      (if (< (count tuples1) (count tuples2))
        (let [tick       (cancel/ticker)
              hash       (hash-attrs key-fn1 tuples1 (count common-attrs))
              new-tuples (->>
                        ;; On the OUTER loop, never per produced tuple.
                        ;; With no common attribute this join is a
                        ;; Cartesian product -- `tuple-key-fn` over zero
                        ;; getters returns one constant key, so every left
                        ;; tuple matches every right -- and it built all
                        ;; |left|x|right| of them without ever looking at
                        ;; the deadline. A 3000x3000 query with
                        ;; `:timeout 2000` ran 45 seconds and returned
                        ;; nine million rows.
                        ;;
                        ;; `ticker`, not `check!`: the cancel cell is an
                        ;; arbitrary caller-supplied `IDeref`, so reading
                        ;; it once per outer tuple is O(|outer|) calls
                        ;; into someone else's code. The tick counts the
                        ;; tuples the pass is about to emit, not the
                        ;; iteration, so the gap between checks stays
                        ;; ~512 TUPLES however wide the join is.
                          (reduce (fn [acc tuple2]
                                    (let [key     (key-fn2 tuple2)
                                          matches (get hash key)]
                                    ;; The pass about to run, or 1 for
                                    ;; the iteration itself -- an outer
                                    ;; tuple that matches nothing is
                                    ;; still work, and a join that
                                    ;; matches nothing at all must not
                                    ;; run uninterruptible.
                                      (tick (if matches (count matches) 1))
                                      (if matches
                                        (reduce (fn [acc tuple1]
                                                  (when output-account
                                                    (resource/reserve! output-account output-slots))
                                                  (conj! acc (join-tuples tuple1 keep-idxs1 tuple2 keep-idxs2)))
                                                acc matches)
                                        acc)))
                                  (transient []) tuples2)
                          (persistent!))]
          (Relation. (zipmap (concat keep-attrs1 keep-attrs2) (range))
                     new-tuples))
        (let [tick       (cancel/ticker)
              hash       (hash-attrs key-fn2 tuples2 (count common-attrs))
              new-tuples (->>
                          (reduce (fn [acc tuple1]
                                    (let [key     (key-fn1 tuple1)
                                          matches (get hash key)]
                                      (tick (if matches (count matches) 1))
                                      (if matches
                                        (reduce (fn [acc tuple2]
                                                  (when output-account
                                                    (resource/reserve! output-account output-slots))
                                                  (conj! acc (join-tuples tuple1 keep-idxs1 tuple2 keep-idxs2)))
                                                acc matches)
                                        acc)))
                                  (transient []) tuples1)
                          (persistent!))]
          (Relation. (zipmap (concat keep-attrs1 keep-attrs2) (range))
                     new-tuples))))))

(defn- append-shared-tuples!
  "Copy tuple references into a guarded output. Count the actual retained tuple
   width, including unused physical cells, rather than only projected attrs."
  [account output tuples]
  (reduce (fn [output tuple]
            (resource/reserve! account (resource/tuple-slots (count tuple)))
            (conj! output tuple))
          output tuples))

(defn sum-rel [a b]
  (let [{attrs-a :attrs, tuples-a :tuples} a
        {attrs-b :attrs, tuples-b :tuples} b
        output (resource/account :union-output)]
    (cond
      (= attrs-a attrs-b)
      (Relation. attrs-a
                 (if output
                   (persistent!
                    (append-shared-tuples! output
                                           (append-shared-tuples! output (transient []) tuples-a)
                                           tuples-b))
                   (into (vec tuples-a) tuples-b)))

      (not (same-keys? attrs-a attrs-b))
      (log/raise "Can't sum relations with different attrs: " attrs-a " and " attrs-b
                 {:error :query/where})

      (every? number? (vals attrs-a))                       ;; can't conj into BTSetIter
      (let [idxb->idxa (vec (for [[sym idx-b] attrs-b]
                              [idx-b (attrs-a sym)]))
            tlen (->> (vals attrs-a) (reduce max) (inc))
            slots (when output (resource/tuple-slots tlen))
            tuples' (persistent!
                     (reduce
                      (fn [acc tuple-b]
                        (when output (resource/reserve! output slots))
                        (let [tuple' (da/make-array tlen)]
                          (doseq [[idx-b idx-a] idxb->idxa]
                            (aset tuple' idx-a (tget tuple-b idx-b)))
                          (conj! acc tuple')))
                      (if output
                        (append-shared-tuples! output (transient []) tuples-a)
                        (transient (vec tuples-a)))
                      tuples-b))]
        (Relation. attrs-a tuples'))

      :else
      (let [all-attrs (zipmap (keys (merge attrs-a attrs-b)) (range))]
        (-> (Relation. all-attrs [])
            (sum-rel a)
            (sum-rel b))))))

(defn distinct-rel
  "Retain one tuple per visible binding, even when tuples have hidden fields."
  [{:keys [attrs tuples] :as relation}]
  (if (< (count tuples) 2)
    relation
    (let [key-width (count attrs)
          key-fn (tuple-key-fn (map (fn [idx] #(tget % idx)) (vals attrs)))
          account (resource/account :relation-distinct)
          tick (when cancel/*cancel* (cancel/ticker))]
      (resource/check-size! :relation-distinct-key key-width)
      (loop [remaining (seq tuples), seen (transient #{}), output (transient [])]
        (if-let [tuple (first remaining)]
          (do
            (when tick (tick))
            (let [key (key-fn tuple)]
              (if (contains? seen key)
                (recur (next remaining) seen output)
                (do
                  (when account
                    (resource/reserve! account (+ key-width 1 (resource/tuple-slots (count tuple)))))
                  (recur (next remaining) (conj! seen key) (conj! output tuple))))))
          (assoc relation :tuples (persistent! output)))))))

(defn subtract-rel [a b]
  (let [{attrs-a :attrs, tuples-a :tuples} a
        {attrs-b :attrs, tuples-b :tuples} b
        attrs (intersect-keys attrs-a attrs-b)
        getters-b (map #(getter-fn attrs-b %) attrs)
        key-fn-b (tuple-key-fn getters-b)
        hash (hash-attrs key-fn-b tuples-b (count attrs))
        getters-a (map #(getter-fn attrs-a %) attrs)
        key-fn-a (tuple-key-fn getters-a)]
    (assoc a
           :tuples (filterv #(nil? (hash (key-fn-a %))) tuples-a))))

(defn collapse-rels [rels new-rel]
  (loop [rels rels
         new-rel new-rel
         acc []]
    (if-some [rel (first rels)]
      (if (not-empty (intersect-keys (:attrs new-rel) (:attrs rel)))
        (recur (next rels) (hash-join rel new-rel) acc)
        (recur (next rels) new-rel (conj acc rel)))
      (conj acc new-rel))))

;; ---------------------------------------------------------------------------
;; Pattern / variable utilities

(defn var-mapping [pattern indices]
  (->> (map vector pattern indices)
       (filter (fn [[s _]] (free-var? s)))
       (into {})))

;; ---------------------------------------------------------------------------
;; Column-less relations carry a TRUTH VALUE
;;
;; A relation with no columns constrains no variable, so all it says is whether
;; it has a tuple: one empty tuple is TRUE (the identity for hash-join), zero
;; tuples is FALSE (an annihilator). Losing that distinction — by treating "no
;; columns" as "no relation" — has produced a family of silent wrong answers:
;; a disjunction branch read as true when unsatisfied, an existence scan read as
;; unsatisfied when it matched, and a negation dropped entirely. Prefer these
;; named constructors over rebuilding the shape inline.

(defn unit-rel
  "TRUE: no columns, one empty tuple. The identity of hash-join, and what a
   satisfied column-less test evaluates to."
  []
  (->Relation {} [#?(:clj (object-array 0) :cljs (make-array 0))]))

(defn empty-rel
  "FALSE: no columns and no tuples. Annihilates any join it takes part in."
  []
  (->Relation {} []))

;; ---------------------------------------------------------------------------
;; Context utilities

(defn limit-rel
  "Project `rel` onto `vars`, or nil when it has none of them.

   CAUTION: nil is returned both for a satisfied and for an unsatisfied
   column-less relation — the truth value is lost. Callers that can receive one
   must disambiguate on the tuple count before discarding it (see the comment
   above)."
  [rel vars]
  (when-some [attrs' (not-empty (select-keys (:attrs rel) vars))]
    (assoc rel :attrs attrs')))

(defn limit-context [context vars]
  (assoc context
         :rels (->> (:rels context)
                    (keep #(limit-rel % vars)))))

(defn sub-context
  "The context a SUB-PLAN runs in: everything non-relational the caller had —
   `:sources`, `:consts`, `:cancel`, `:settings`, `:rules`, the rule
   accumulators and the rule demand sink — with exactly the relations the
   caller chose to expose.

   NOTE the key list is an ALLOW-LIST: a new non-relational context key is
   dropped from every sub-plan until it is added here, and dropping one fails
   silently. Both bugs below were that.

   Sub-plan execution sites used to improvise this, and improvised differently:
   one passed `{:rels [] :sources {}}` and so lost the source bindings (a
   `$2`-prefixed pattern inside a `not-join` silently fell back to the default
   db), the cancellation flag (a long negation scan ignored timeouts) and the
   consts; another passed the caller's relations wholesale into a scope where
   the same var name means something else.

   Sites that deliberately expose outer relations still build their own context
   — this names the non-relational part they all need, it does not claim to be
   the only way a sub-plan may be constructed."
  [context rels]
  (-> (select-keys context [:sources :consts :cancel :settings :rules :literal-values
                            :rule-accumulators :entity-filters
                            #?@(:cljs [:datahike.query.execute/rule-inputs])
                            ;; The recursive fixpoint's demand sink: a
                            ;; `:rule-lookup` inside a branch SUB-PLAN is where
                            ;; demand is harvested, so dropping it here loses
                            ;; every demand tuple and the fixpoint silently
                            ;; stops after the base case (#918).
                            :rule-demand-sink])
      (assoc :rels (vec rels))))

;; ---------------------------------------------------------------------------
;; Late-binding registry for query engine functions.
;; Breaks circular dependency: execute.cljc needs some functions from query.cljc,
;; but query.cljc needs to call execute.cljc. In CLJ this is solved via
;; requiring-resolve; in CLJS we register the functions here at load time.

(defonce ^:private legacy-fns (atom {}))

(defn register-legacy-fns!
  "Register query engine functions that execute.cljc needs.
   Called by datahike.query at load time."
  [fns-map]
  (reset! legacy-fns fns-map))

(defn get-legacy-fn
  "Retrieve a registered legacy function by key."
  [k]
  (or (get @legacy-fns k)
      (throw (ex-info (str "Legacy function not registered: " k
                           ". Ensure datahike.query is loaded.")
                      {:key k}))))
