(ns datahike.query.analyze
  "Clause analysis for the query planner.
   Classifies clauses, extracts variable dependencies, and detects
   pushable predicates."
  (:require
   [clojure.walk :as walk]
   [datahike.db.utils :as dbu]
   [datahike.db.interface :as dbi]
   [datahike.query.resolve :as qr]
   [replikativ.logging :as log]))

#?(:clj (set! *warn-on-reflection* true))

;; ---------------------------------------------------------------------------
;; Variable extraction

(defn free-var?
  "A free variable is a symbol starting with '?'"
  [x]
  (and (symbol? x)
       (= \? (first (name x)))))

(defn aggregate-param
  "`[f ?x]` if a parameter of a rule head is an aggregate, `(f ?x)`."
  [x]
  (when (and (sequential? x) (= 2 (count x)) (symbol? (first x)) (not (free-var? (first x))) (free-var? (second x)))
    (vec x)))

(defn required-rule-params [head]
  (when (and (vector? (second head)) (not (aggregate-param (second head)))) (second head)))

(defn- raw-rule-params [head]
  (if-let [inputs (required-rule-params head)]
    (concat inputs (nnext head))
    (rest head)))

(defn rule-params
  "Positional formals of a rule head, including the leading required inputs. Of
   an aggregate it is the variable."
  [head]
  (map #(or (second (aggregate-param %)) %) (raw-rule-params head)))

(defn rule-aggregate
  "`[position f]` if a rule head aggregates, as `(dist ?a ?b (min ?d))` does."
  [head]
  (first (keep-indexed (fn [i x] (when-let [[f] (aggregate-param x)] [i f])) (raw-rule-params head))))

(defn aggregates?
  "Does the rule with these `branches` aggregate?"
  [branches]
  (boolean (some (comp rule-aggregate first) branches)))

(defn rule-signature [head]
  [(count (rule-params head)) (count (required-rule-params head)) (rule-aggregate head)])

(defn required-call-vars [branches args]
  (when-let [inputs (seq (required-rule-params (ffirst branches)))]
    (when-not (= (count args) (count (rule-params (ffirst branches))))
      (log/raise "Wrong number of rule arguments for " (ffirst branches)
                 {:error :query/rules :head (ffirst branches) :args args}))
    (into #{} (filter free-var?) (take (count inputs) args))))

(defn rename-rule-vars
  "Substitute head variables and give local variables a fresh name. Keep literal
   subtrees intact so renaming cannot change their collection type or metadata."
  [form replacements seqid]
  (letfn [(rename [x]
            (cond
              (free-var? x) (or (get replacements x) (symbol (str (name x) "__auto__" seqid)))
              (coll? x) (let [renamed (walk/walk rename identity x)]
                          (if (= x renamed) x renamed))
              :else x))]
    (rename form)))

(defn extract-vars
  "Extract all free variables from a clause form."
  [form]
  (cond
    (free-var? form) #{form}
    (sequential? form) (into #{} (mapcat extract-vars) form)
    :else #{}))

(defn quote-form?
  "A (quote x) form — the one seq shape allowed as a function/predicate
   argument. The arg resolvers unwrap it to its constant."
  [x]
  (and (seq? x) (= 'quote (first x)) (= 2 (count x))))

(defn nested-expr-arg?
  "A seq (list) argument to a function/predicate clause, other than (quote x).

   The runtime resolves fn/pred args FLAT — only top-level ?var symbols are
   substituted (-call-fn / bind-by-fn / post-apply-fns) — so a nested form
   like (= ?x 1) is passed to the function as a LITERAL LIST. It is never
   evaluated: `[(and (= ?x 999) (some? ?x)) ?out]` binds ?out to the truthy
   list `(some? ?x)` regardless of ?x. Such clauses always compute garbage
   silently, so they are rejected at clause processing time. Write the
   sub-expression as its own clause instead:
     [(= ?x ?p) ?m1] [(some? ?y) ?m2] [(and ?m1 ?m2) ?out]"
  [arg]
  (and (seq? arg) (not (quote-form? arg))))

(defn check-fn-args
  "Raise when any function/predicate argument is a nested expression form.
   See nested-expr-arg? for why these are always an error."
  [clause args]
  (when-some [bad (some #(when (nested-expr-arg? %) %) args)]
    (throw (ex-info (str "Nested expression forms are not supported as function/predicate "
                         "arguments — bind the sub-expression to a variable in its own "
                         "clause, e.g. [(= ?x ?p) ?m] instead of nesting (= ?x ?p).")
                    {:error :query/where :form clause :arg bad}))))

;; ---------------------------------------------------------------------------
;; Clause classification

(defn source?
  "Whether a symbol names a source, such as `$` or `$2`."
  [sym]
  (and (symbol? sym)
       #?(:clj (.startsWith (name sym) "$")
          :cljs (= (subs (name sym) 0 1) "$"))))

(defn external-engine-meta
  "If fn-sym is a namespaced symbol the query function resolver admits and
   that resolves to a var with
   :datahike/external-engine metadata, return that metadata. Else nil."
  [fn-sym]
  #?(:cljs nil
     :clj (when (and (symbol? fn-sym) (namespace fn-sym))
            (try
              (when-some [v (when (qr/*symbol-resolver* fn-sym) (resolve fn-sym))]
                (:datahike/external-engine (meta v)))
              (catch Exception e
                (log/debug :datahike/external-engine-meta-failed {:fn-sym fn-sym :error (.getMessage e)})
                nil)))))

(defn external-binding-vars
  "Output variables in the column order an external engine returns."
  [binding]
  (cond
    (and (sequential? binding) (= '... (second binding))) [(first binding)]
    (and (sequential? binding) (sequential? (first binding))) (first binding)
    :else [binding]))

(defn literal-function-binding?
  "A named function binding that can be evaluated without any query inputs.
   Unquoted symbols are resolved from the execution context. Other arguments
   follow the same literal rules as the function evaluator."
  [clause]
  (and (vector? clause)
       (= 2 (count clause))
       (let [[call] clause]
         (and (seq? call)
              (let [[f & args] call]
                (and (symbol? f)
                     (not (or (free-var? f) (source? f)))
                     (every? #(not (or (symbol? %) (nested-expr-arg? %))) args)
                     ;; External operators also consume the current relation.
                     (not (external-engine-meta f))))))))

(defn- lookup-ref-form? [form]
  (and (sequential? form) (= 2 (count form))
       (let [attr (first form)]
         (or (keyword? attr) (string? attr) (number? attr)))))

(defn pattern-head?
  "An entity slot can contain a scalar or a literal lookup pair. A call
   in head position belongs to a predicate or function clause."
  [head]
  (or (not (sequential? head)) (lookup-ref-form? head)))

(defn data-pattern? [form]
  (and (vector? form) (pattern-head? (first form))))

(defn branch-group?
  "Does this OR branch contain an implicit sequence of clauses? Prefer a
   datom pattern when lookup refs can fill its entity and attribute slots."
  [branch]
  (and (or (vector? (first branch))
           ;; a pattern of another source, as a list: `[($2 ?x :a 1) …]`
           (and (vector? branch) (seq? (first branch)) (source? (ffirst branch))))
       (every? sequential? branch)
       (not (and (lookup-ref-form? (first branch))
                 (or (nil? (next branch)) (lookup-ref-form? (second branch)))))))

(defn classify-clause
  "Classify a where clause into its type. Returns a map with :type and
   clause-specific fields."
  [clause]
  (cond
    ;; [[pred ?x ?y]] — predicate
    (and (sequential? clause)
         (= 1 (count clause))
         (sequential? (first clause))
         (symbol? (ffirst clause)))
    (do (check-fn-args clause (rest (first clause)))
        {:type :predicate
         :clause clause
         :fn-sym (ffirst clause)
         :args (rest (first clause))
         :vars (extract-vars (first clause))})

    ;; [[fn ?x ?y] ?result] — function binding
    (and (sequential? clause)
         (= 2 (count clause))
         (sequential? (first clause))
         (symbol? (ffirst clause)))
    (do (check-fn-args clause (rest (first clause)))
        {:type :function
         :clause clause
         :fn-sym (ffirst clause)
         :args (rest (first clause))
         :binding (second clause)
         :vars (extract-vars clause)})

    ;; (or ...)
    (and (sequential? clause)
         (= 'or (first clause)))
    {:type :or
     :clause clause
     :branches (rest clause)
     :vars (extract-vars (rest clause))}

    ;; (or-join [...] ...)
    (and (sequential? clause)
         (= 'or-join (first clause)))
    {:type :or-join
     :clause clause
     :join-vars (second clause)
     :branches (drop 2 clause)
     :vars (extract-vars clause)}

    ;; (not ...)
    (and (sequential? clause)
         (= 'not (first clause)))
    {:type :not
     :clause clause
     :sub-clauses (rest clause)
     :vars (extract-vars (rest clause))}

    ;; (not-join [...] ...)
    (and (sequential? clause)
         (= 'not-join (first clause)))
    {:type :not-join
     :clause clause
     :join-vars (second clause)
     :sub-clauses (drop 2 clause)
     :vars (extract-vars clause)}

    ;; (and ...)
    (and (sequential? clause)
         (= 'and (first clause)))
    {:type :and
     :clause clause
     :sub-clauses (rest clause)
     :vars (extract-vars (rest clause))}

    ;; [$source ...] — source-prefixed clause
    (and (sequential? clause)
         (source? (first clause)))
    {:type :source-prefix
     :clause clause
     :source-sym (first clause)
     :inner-clause (vec (rest clause))
     :vars (extract-vars (rest clause))}

    ;; [?e :attr ?v] — data pattern
    (and (sequential? clause)
         (pattern-head? (first clause)))
    {:type :pattern
     :clause clause
     :pattern (vec clause)
     :vars (extract-vars clause)
     :e (first clause)
     :a (second clause)
     :v (get (vec clause) 2)
     :tx (get (vec clause) 3)}

    :else
    {:type :unknown
     :clause clause
     :vars (extract-vars clause)}))

;; ---------------------------------------------------------------------------
;; Predicate pushdown detection

(def range-ops
  "Operators that can be pushed into index scan bounds."
  #{'> '< '>= '<= '= '== 'not=})

(defn- pushable-pred?
  "Returns pushdown info if predicate clause can be pushed into a pattern's
   index scan. A predicate is pushable when:
   - It's a binary comparison: (op ?var const) or (op const ?var)
   - op is a range operator
   - ?var appears as the value variable of a pattern with an indexed attribute
   Returns nil if not pushable."
  [pred-info pattern-infos bound-vars scalar-input-vars]
  (let [args (:args pred-info)
        op (:fn-sym pred-info)]
    (when (and (contains? range-ops op)
               (= 2 (count args)))
      (let [[arg1 arg2] args
            ;; Determine which arg is the variable and which is the constant
            [var-sym const-val flipped?]
            (cond
              (and (free-var? arg1)
                   (not (free-var? arg2)))
              [arg1 arg2 false]

              (and (free-var? arg2)
                   (not (free-var? arg1)))
              [arg2 arg1 true]

              ;; Prepared execution deliberately keeps scalar :in values out
              ;; of the query form so one plan can serve every value. Such a
              ;; value is still a sound per-call index bound, but CARDINALITY
              ;; cannot identify it: a correlated outer variable may also have
              ;; one estimated value. The root lowering scope therefore carries
              ;; scalar/tuple input provenance explicitly. Nested plans decline
              ;; this optimization until prepared-plan rebinding reaches them.
              ;; execute/bind-plan-consts replaces this symbol before opening
              ;; the top-level index slice.
              (and (free-var? arg1) (free-var? arg2)
                   (contains? scalar-input-vars arg2))
              [arg1 arg2 false]

              (and (free-var? arg1) (free-var? arg2)
                   (contains? scalar-input-vars arg1))
              [arg2 arg1 true]

              ;; A var-vs-var comparison is NOT pushable. These two cases used
              ;; to treat a "bound" var as a constant and hand the SYMBOL to
              ;; `pushdown-to-bounds`, which wrote it straight into the index
              ;; bounds: an AVET slice from '?y to '?y matches nothing, and a
              ;; range op casts it to Number and throws
              ;; `class clojure.lang.Symbol cannot be cast to class
              ;; java.lang.Number`. It reached users three ways —
              ;;   [:find ?x :in $ [?y ...] :where [?x :e ?v] [(= ?y ?v)]]  -> #{}
              ;;   (not-join [?a] [?a :e ?b] [(= ?a ?b)])   -> negation ignored
              ;;   (not-join [?a] [?a :e ?b] [(> ?b ?a)])   -> ClassCastException
              ;; Nothing is lost by declining: a root scalar/tuple input took
              ;; the explicit-provenance branch above (or was const-folded in a
              ;; one-off query). A var that survives to here is bound to a
              ;; DIFFERENT value per row — a collection binding, an earlier
              ;; pattern's variable, an enclosing scope's — which is precisely
              ;; what one index bound cannot express.
              :else nil)]
        (when var-sym
          ;; Find pattern clauses where var-sym is the value variable
          (some (fn [pi]
                  (when (and (= :pattern (:type pi))
                             (= var-sym (:v pi))
                             (not (free-var? (:a pi)))) ;; attribute must be ground
                    {:pred-clause (:clause pred-info)
                     :pattern-clause (:clause pi)
                     :var var-sym
                     :op (if flipped?
                           ;; Flip operator when constant was first arg
                           (case op > '< < '> >= '<= <= '>= op)
                           op)
                     :const-val const-val}))
                pattern-infos))))))

(defn detect-pushdown
  "Analyze all clauses and detect which predicates can be pushed into
   pattern scans. Returns a map:
   {:pushdowns {pattern-clause → [{:op :const-val :var}...]}
    :consumed #{consumed-predicate-clauses}}"
  ([classified-clauses bound-vars]
   (detect-pushdown classified-clauses bound-vars nil))
  ([classified-clauses bound-vars scalar-input-vars]
   (let [patterns (filterv #(= :pattern (:type %)) classified-clauses)
         predicates (filterv #(= :predicate (:type %)) classified-clauses)]
     (reduce
      (fn [acc pred-info]
        (if-let [push (pushable-pred? pred-info patterns bound-vars
                                      scalar-input-vars)]
          (-> acc
              (update-in [:pushdowns (:pattern-clause push)]
                         (fnil conj [])
                         (select-keys push [:op :const-val :var :pred-clause]))
              (update :consumed (fnil conj #{}) (:pred-clause push)))
          acc))
      {:pushdowns {} :consumed #{}}
      predicates))))

;; ---------------------------------------------------------------------------
;; Schema introspection helpers

(defn pattern-schema-info
  "For a pattern clause with a ground attribute, extract schema information
   from the database. Returns map with :cardinality, :indexed?, :unique?, :ref?"
  [db pattern-info]
  (let [a (:a pattern-info)]
    (when (and (some? a) (not (symbol? a)))
      {:attr a
       :card-one? (not (dbu/multival? db a))
       :indexed? (dbu/indexing? db a)
       :unique? (dbu/is-attr? db a :db/unique)
       :ref? (dbu/ref? db a)})))

(defn- tautological-identity?
  "Does `clause` have the shape `[(identity X) X]` — binding a value to the
   variable it was just read from?"
  [clause]
  (and (vector? clause)
       (= 2 (count clause))
       (seq? (first clause))
       (= 'identity (ffirst clause))
       (= 2 (count (first clause)))
       (= (second (first clause)) (second clause))))

(defn collapsed-identity-obligation?
  "True when substituting a caller's arguments COLLAPSED `[(identity X) Y]`
   into `[(identity X) X]` — the shape a normalised rule head's obligation
   takes when the caller passes the SAME variable in two head positions.

   `identity(x) = x` always holds, so the collapsed clause constrains nothing
   and can be dropped. It must be: the planner cannot resolve a self-binding
   function clause inside a `not-join` body, and before rule heads were
   normalised nothing ever emitted one — so leaving it in turned
   `(not-join [?e] (same ?e ?e))` from an answer into \"Cannot resolve any
   more clauses\".

   It takes BOTH forms because the collapse is what licenses the drop, not the
   shape. A clause a user wrote as `[(identity ?a) ?a]` is already tautological
   before substitution; silently dropping that one would leave `?a` unbound and
   answer `nil` where the engine used to raise. Whatever that clause deserves,
   it is not this rule.

   Lives here because BOTH substitution paths must apply it — `expand-rule` in
   datahike.query and `rename-rule-branch` in datahike.query.lower — and a
   second copy is how #917 happened."
  [original substituted]
  (and (tautological-identity? substituted)
       (not (tautological-identity? original))))

;; ---------------------------------------------------------------------------
;; An attribute's id compared with a name

(defn- compared-name
  "A keyword that the call compares the variable `v` with, if that can only fail:
   `(= v :name)`, or a lookup in a collection that has nothing but names."
  [fn-sym args v]
  (let [args (map #(if (quote-form? %) (second %) %) args)]
    (case (when (symbol? fn-sym) (name fn-sym))
      ("=" "==" "not=" "!=" "identical?" "<" ">" "<=" ">=" "compare") (some #(when (keyword? %) %) args)
      ("contains?" "get") (let [[coll k] args
                                names (cond (set? coll) coll (map? coll) (keys coll))]
                            (when (and (= v k) (seq names) (every? keyword? names))
                              (first names)))
      nil)))

(defn attribute-comparisons
  "The clauses that compare the attribute of a datom with a keyword, like
   `[(= ?a :person/name)]` next to `[?e ?a ?v]`. Each one is
   `{:clause :var :name :source}`; `:source` is where the pattern reads, since a
   plain relation may well hold keywords there. A variable that is in `bound`, or
   that another clause binds to a value, like `[?x :db/ident ?a]`, has the value
   it was given and is left out. So is one that a rule is called with, as the rule
   may bind it."
  ([clauses bound] (attribute-comparisons clauses bound '$))
  ([clauses bound source]
   (letfn [(rule-call? [clause]
             (let [head (when (seq? clause) (first clause))]
               (and (symbol? head) (not (free-var? head)) (not= '_ head)
                    (not (contains? '#{or or-join and not not-join} head)))))
           (attributes [source clauses]
             ;; {variable source}
             (reduce
              (fn [acc clause]
                (let [{:keys [type a source-sym inner-clause branches sub-clauses join-vars]} (classify-clause clause)]
                  (case type
                    :pattern (cond-> acc (and (free-var? a) (not (rule-call? clause))) (assoc a source))
                    :source-prefix (merge acc (attributes source-sym [inner-clause]))
                    (:or :and :not) (merge acc (attributes source (or branches sub-clauses)))
                    (:or-join :not-join) (merge acc (select-keys (attributes source (or branches sub-clauses))
                                                                 (extract-vars join-vars)))
                    acc)))
              {} clauses))
           (bindings [clauses]
             (into #{}
                   (mapcat (fn [clause]
                             (let [{:keys [type binding v inner-clause branches sub-clauses join-vars]} (classify-clause clause)]
                               (case type
                                 :function (extract-vars binding)
                                 :pattern (cond
                                            (rule-call? clause) (extract-vars clause)
                                            (free-var? v)       [v])
                                 :source-prefix (bindings [inner-clause])
                                 (:or :and :not) (bindings (or branches sub-clauses))
                                 (:or-join :not-join) (filter (extract-vars join-vars) (bindings (or branches sub-clauses)))
                                 nil))))
                   clauses))
           (scope [source clauses outer bound]
             (let [bound (into bound (bindings clauses))]
               (check source clauses (apply dissoc (merge outer (attributes source clauses)) bound) bound)))
           (check [source clauses attrs bound]
             (mapcat (fn [clause]
                       (let [{:keys [type fn-sym args source-sym inner-clause branches sub-clauses join-vars]} (classify-clause clause)]
                         (case type
                           (:predicate :function)
                           (let [v (some #(when (contains? attrs %) %) args)
                                 k (when v (compared-name fn-sym args v))]
                             (when k
                               [{:clause clause :var v :name k :source (get attrs v)}]))
                           :source-prefix (check source-sym [inner-clause] attrs bound)
                           (:or :and :not) (check source (or branches sub-clauses) attrs bound)
                           (:or-join :not-join)
                           (let [shared (extract-vars join-vars)]
                             (scope source (or branches sub-clauses) (select-keys attrs shared)
                                    (into #{} (filter shared) bound)))
                           nil)))
                     clauses))]
     (vec (scope source clauses {} (set bound))))))
