(ns datahike.query.lower
  "Lowering pass: transforms a LogicalPlan into a physical plan map.

   Makes all physical decisions:
   - Predicate pushdown detection
   - Index selection per pattern
   - DP-optimal merge ordering within entity groups
   - Anti-merge selectivity sorting
   - Greedy cost-based operation ordering
   - Inter-group hash-probe join detection
   - NOT/NOT-JOIN binding validation

   The output is a physical plan map:
   {:ops, :consumed-preds, :classified, :group-joins, :has-passthrough?}
   consumed by execute.cljc."
  (:require
   [clojure.set]
   [datahike.db.interface :as dbi]
   [datahike.db.utils :as dbu]
   [datahike.index.interface :as di]
   [datahike.query.analyze :as analyze]
   [datahike.query.estimate :as estimate]
   [datahike.query.fixpoint.program :as program]
   [datahike.query.ir :as ir]
   [datahike.query.logical :as logical]
   [datahike.query.plan :as plan]
   [datahike.query.relation :as rel]))

#?(:clj (set! *warn-on-reflection* true))

(def ^:dynamic *expanding-rules*
  "Calls currently being lowered. Re-entering one here means that expansion
   would never finish."
  #{})

(def ^:dynamic *scalar-input-vars*
  "The root query's scalar/tuple :in vars while lowering its top-level plan.
   Cardinality alone cannot identify these: a correlated outer variable can
   also have estimated cardinality one, but it must remain relational."
  #{})

;; ---------------------------------------------------------------------------
;; IR node → classified clause-info reconstruction
;;
;; plan.cljc helpers expect classified clause maps. These converters
;; reconstruct them from IR record fields.

(defn- scan->classified
  "Convert an LScan or LOptionalScan back to a classified clause map for
   plan helpers. Shared pattern fields are read via keyword access; the
   optional-only extras (`:optional?` / `:default-value`) are attached
   only when the input is an LOptionalScan."
  [scan]
  (cond-> {:type :pattern
           :clause (:clause scan)
           :pattern (vec (:clause scan))
           :vars (:vars scan)
           :e (:e scan)
           :a (:a scan)
           :v (:v scan)
           :tx (:tx scan)}
    (instance? datahike.query.ir.LOptionalScan scan)
    (assoc :optional? true
           :default-value (:default-value scan))))

(defn- filter->classified
  "Convert an LFilter back to a classified clause map."
  [^datahike.query.ir.LFilter f]
  {:type :predicate
   :clause (.-clause f)
   :fn-sym (.-fn_sym f)
   :args (.-args f)
   :vars (.-vars f)})

(defn- bind->classified
  "Convert an LBind back to a classified clause map."
  [^datahike.query.ir.LBind b]
  {:type :function
   :clause (.-clause b)
   :fn-sym (.-fn_sym b)
   :args (.-args b)
   :binding (.-binding b)
   :vars (.-vars b)})

(defn- anti-join->classified
  "Convert an LAntiJoin back to a classified clause map."
  [^datahike.query.ir.LAntiJoin aj]
  (let [t (.-type aj)]
    (cond-> {:type t
             :clause (.-clause aj)
             :vars (.-vars aj)
             :sub-clauses (.-sub_nodes aj)}
      (= t :not-join) (assoc :join-vars (.-join_vars aj)))))

(defn- union->classified
  "Convert an LUnion back to a classified clause map."
  [^datahike.query.ir.LUnion u]
  (let [t (.-type u)
        clause (.-clause u)]
    (cond-> {:type t
             :clause clause
             :vars (.-vars u)
             :branches (case t
                         :or (rest clause)
                         :or-join (drop 2 clause))}
      (= t :or-join) (assoc :join-vars (.-join_vars u)))))

(defn- rule-call->classified
  "Convert an LRuleCall back to a classified clause map."
  [^datahike.query.ir.LRuleCall rc]
  {:type :rule-call
   :clause (.-clause rc)
   :vars (.-vars rc)
   :e (.-rule_name rc)})

(defn- passthrough->classified
  "Convert an LPassthrough back to a classified clause map."
  [^datahike.query.ir.LPassthrough p]
  {:type (.-type p)
   :clause (.-clause p)
   :vars (.-vars p)})
;; ---------------------------------------------------------------------------
;; Sub-plan factories (OR / NOT / rule expansion)
;;
;; These factories used to live in plan.cljc, but they need to call the
;; lowering pipeline recursively (for each OR branch, NOT body, or rule
;; branch the planner sees, we re-run build-logical-plan → lower so the
;; sub-plan gets the same logical recognition top-level queries get).
;; Putting them here keeps the dependency one-way (lower → plan, never
;; the reverse) and lets the sub-plan calls go straight to `lower`
;; without the `requiring-resolve` dance the previous layout required.

(declare lower)

(defn- plan-via-ir
  "Lower a sub-plan via the full IR pipeline (`build-logical-plan →
   lower`). The single point where the sub-plan factories below enter
   the lowering pipeline.

   `bound-vars` may arrive as a Set (legacy interface) or a Map
   (`{var → cardinality}` — the form lower threads through as `bvc`).
   `build-logical-plan` wants a Set; lower itself accepts either."
  [db clauses bound-vars rules]
  (let [bound-set (cond (map? bound-vars) (set (keys bound-vars))
                        (set? bound-vars) bound-vars
                        :else (set bound-vars))
        logical-plan (logical/build-logical-plan db (vec clauses) bound-set rules)]
    ;; Prepared-plan rebinding currently rewrites top-level ops only. Do not
    ;; advertise a root scalar as a nested scan constant until rebinding can
    ;; recursively and soundly rewrite OR/NOT/rule sub-plans as well.
    (binding [*scalar-input-vars* #{}]
      (lower logical-plan db rules))))

(defn- normalize-and-plan-branches
  "Normalize branch clauses and create sub-plans for each branch.
   Used by both OR and OR-JOIN planning.

   Branch forms:
   - Single data pattern:  [?e :attr ?v]       → wrap as [[?e :attr ?v]]
   - Single predicate:     [(pred ?a ?b)]       → wrap as [[(pred ?a ?b)]]
   - Multiple clauses:     [[?e :a ?v] [(> ?v 5)]] → use as-is
   - AND compound:         (and [?e :a ?v] ...)  → use as-is

   A pattern whose entity is a lookup ref is one clause, even though its
   first element is also a vector.

   Sub-plans are built via the full IR pipeline so each branch gets the
   logical pass (LOptionalScan recognition for get-else, etc.) before
   the physical lowering — same as top-level queries."
  [db branches bound-vars rules]
  (mapv (fn [branch]
          (let [branch-clauses (if (analyze/branch-group? branch) (vec branch) [branch])]
            (plan-via-ir db branch-clauses bound-vars rules)))
        branches))

(defn plan-or-op
  "Plan an OR or OR-JOIN clause. When join-vars? is true, validates and
   includes :join-vars in the op (OR-JOIN semantics)."
  ([db clause-info bound-vars rules]
   (plan-or-op db clause-info bound-vars rules false))
  ([db clause-info bound-vars rules join-vars?]
   (let [join-vars (when join-vars?
                     (let [raw (:join-vars clause-info)]
                       (when (some sequential? raw)
                         (throw (ex-info (str "Insufficient bindings: "
                                              (into #{} (mapcat analyze/extract-vars) raw)
                                              " not bound in " (:clause clause-info))
                                         {:error :query/where :form (:clause clause-info)})))
                       (set raw)))
         sub-plans (normalize-and-plan-branches db (:branches clause-info) bound-vars rules)
         total-est (reduce + 0 (keep (fn [p] (some :estimated-card (:ops p))) sub-plans))]
     (cond-> {:op (if join-vars? :or-join :or)
              :clause (:clause clause-info)
              :branches sub-plans
              :vars (:vars clause-info)
              :estimated-card (max 1 total-est)}
       join-vars? (assoc :join-vars join-vars)))))

(defn- outer-visible-vars
  "The vars a clause makes visible to the rest of its query. A negation makes
   none: a var that occurs only inside a `not` is local to it. An `or-join`
   exposes only its join vars; `or`, `and` and a source prefix expose what
   their parts do."
  [ci]
  (case (:type ci)
    (:not :not-join) #{}
    :or-join (analyze/extract-vars (:join-vars ci))
    :or (into #{} (mapcat #(outer-visible-vars (analyze/classify-clause %)))
              (:branches ci))
    :and (into #{} (mapcat #(outer-visible-vars (analyze/classify-clause %)))
               (:sub-clauses ci))
    :source-prefix (outer-visible-vars (analyze/classify-clause (:inner-clause ci)))
    (:vars ci)))

(defn- negation-bound-vars
  "The vars bound when a plain `not` runs: the query's inputs and what its
   other clauses expose — not every var the query mentions. Planning the body
   with its own locals counted as bound let `(not [?e :a ?x] [(= ?x ?l)])` run
   the predicate before the scan that binds ?x; the predicate saw no ?x column,
   the body came out empty, and the negation excluded nothing."
  [bound-vars classified]
  (into (if (map? bound-vars) (set (keys bound-vars)) (set bound-vars))
        (mapcat outer-visible-vars)
        classified))

(defn plan-not-op
  "Plan a NOT or NOT-JOIN clause. When join-vars? is true, scopes the
   sub-plan to only the join-vars (NOT-JOIN semantics)."
  ([db clause-info bound-vars rules]
   (plan-not-op db clause-info bound-vars rules false))
  ([db clause-info bound-vars rules join-vars?]
   (let [join-vars (when join-vars? (set (:join-vars clause-info)))
         sub-plan (plan-via-ir db (:sub-clauses clause-info)
                               (if join-vars? join-vars bound-vars) rules)]
     (cond-> {:op (if join-vars? :not-join :not)
              :clause (:clause clause-info)
              :sub-plan sub-plan
              :vars (:vars clause-info)
              :estimated-card nil}
       join-vars? (assoc :join-vars join-vars)))))

(defn- rename-branch-vars
  "Rename variables in a rule branch body, substituting rule-args with call-args.
   Constant call-args get synthetic variables with a binding preamble so they
   are available to function clauses in the body. Internal vars get unique suffixes.
   Returns vector of renamed clauses."
  [branch call-args seqid db]
  (let [[head & clauses] branch
        rule-args (analyze/rule-params head)
        ;; Replace constant call-args with synthetic variables
        call-args-safe (map-indexed (fn [i arg]
                                      (if (analyze/free-var? arg)
                                        arg
                                        (symbol (str "?__const__" i "__auto__" seqid))))
                                    call-args)
        ;; A scalar binding exposes the literal to cost-model provenance.
        ;; A runtime operand may be nil. Bind a one-element tuple for a
        ;; nullable operand, since a scalar nil result discards the row.
        const-bindings (into []
                             (keep (fn [[safe orig]]
                                     (when (not= safe orig)
                                       (if (or (nil? orig) (ir/literal-operand? orig))
                                         [(list 'vector orig) [safe]]
                                         [(list 'identity (if (seq? orig) (list 'quote orig) orig)) safe]))))
                             (map vector call-args-safe call-args))
        replacements (zipmap rule-args call-args-safe)
        ;; Resolve keyword attrs to entity refs in attribute-refs mode.
        ;;
        ;; The resolution must recurse through compound clause forms
        ;; (or, or-join, and, not, not-join, source-prefixed) to reach
        ;; data patterns nested inside them. Without recursion, a rule
        ;; body like `(or-join [...] [?e :attr ?v] ...)` would keep its
        ;; inner pattern's attribute as a keyword while the outer
        ;; query's clauses get resolved by substitute-consts-with-lookup-refs
        ;; — at execute-time the lookup-batch-search path then slices
        ;; AEVT for the keyword, finds zero datoms (datoms in
        ;; :attribute-refs? mode are stored with attr=eid, not keyword),
        ;; and the rule branch silently produces empty results. Surface
        ;; symptom in jobtech: 3 changelog tests on HistoricalDB return
        ;; 0 rows instead of the expected change events.
        attr-refs? (:attribute-refs? (dbi/-config db))
        data-pattern? (fn [x]
                        (and (vector? x)
                             (let [f (first x)]
                               (or (and (symbol? f) (analyze/free-var? f))
                                   (number? f)
                                   (and (vector? f) (= 2 (count f)))))
                             (or (keyword? (second x))
                                 (and (symbol? (second x)) (analyze/free-var? (second x)))
                                 (number? (second x)))))
        resolve-attr-in-pattern (fn [pat]
                                  (if (and attr-refs? (keyword? (second pat)))
                                    (assoc pat 1 (dbi/ref-for db (second pat) :no-match))
                                    pat))
        resolve-recursive (fn resolve-recursive [form]
                            (cond
                              ;; Data pattern: resolve its attr.
                              (data-pattern? form)
                              (resolve-attr-in-pattern form)

                              ;; Compound list form (or, or-join, and, not, not-join, etc.)
                              ;; — recurse into elements that look like clauses.
                              (and (sequential? form)
                                   (symbol? (first form))
                                   (#{'or 'or-join 'and 'not 'not-join} (first form)))
                              (let [head (first form)
                                    ;; or-join / not-join have a vars vector after the head
                                    [pre-rest body] (case head
                                                      (or-join not-join) [(take 2 form) (drop 2 form)]
                                                      [(take 1 form) (rest form)])]
                                (concat pre-rest (map resolve-recursive body)))

                              :else form))
        renamed (mapv (fn [c]
                        (resolve-recursive (analyze/rename-rule-vars c replacements seqid)))
                      clauses)
        ;; Drop a head obligation the caller COLLAPSED into `[(identity X) X]`
        ;; — see analyze/collapsed-identity-obligation?. Paired with the
        ;; pre-substitution clause because the collapse is what licenses the
        ;; drop; a user-written tautology is a different question.
        renamed (into [] (keep (fn [[c c']]
                                 (when-not (analyze/collapsed-identity-obligation? c c') c')))
                      (map vector clauses renamed))]
    ;; Put const-bindings first so synthetic vars are bound before body uses them
    (into const-bindings renamed)))

(defn plan-rule-op [db clause-info bound-vars rules scc-info]
  (let [[rule-name & call-args] (:clause clause-info)
        arguments (:arguments (get logical/*source-plans* logical/*implicit-source*))
        call-args (if arguments
                    (map-indexed (fn [i arg] (get arguments [rule-name i arg] arg)) call-args)
                    call-args)
        branches (get rules rule-name)]
    (if (not branches)
      (plan/plan-passthrough-op clause-info)
      (let [{:keys [scc recursive? repeating?]} (get scc-info rule-name)
            ;; nil for rules that `datahike.query.fixpoint` does not support
            required (when (or recursive? repeating?) (program/required-arguments rules rule-name))
            ;; the clauses of the rule in place of the call
            expanded
            (fn []
              (let [seqid (gensym "r")
                    expanded (for [branch branches]
                               (rename-branch-vars branch call-args seqid db))
                    ;; Seed each branch with the outer scope. The argument
                    ;; preamble produces its synthetic vars during execution.
                    ;; Adding those vars to bound-vars would make dependent
                    ;; predicates runnable before the binding. create-plan
                    ;; propagates their cardinality from the preamble itself.
                    sub-plans (mapv (fn [branch-clauses]
                                      (plan-via-ir db branch-clauses bound-vars rules))
                                    expanded)
                    total-est (reduce + 0 (keep (fn [p] (some :estimated-card (:ops p))) sub-plans))]
                {:op :or
                 :clause (:clause clause-info)
                 :branches sub-plans
                 :vars (:vars clause-info)
                 :estimated-card (max 1 total-est)}))]
        (if (or recursive? (and repeating? required))
          ;; `datahike.query.fixpoint` evaluates it when the call runs, so the
          ;; plan only says what other clauses have to bind first.
          (let [{:keys [needed passed]} required
                free (fn [positions] (into #{} (comp (map #(nth call-args % nil)) (filter analyze/free-var?)) positions))]
            (cond-> {:op :recursive-rule
                     :clause (:clause clause-info)
                     :rule-name rule-name
                     :rules rules
                     :call-args (vec call-args)
                     :required-rule-vars (free needed)
                     :passed-rule-vars (free passed)
                     :scc-rule-names scc
                     :vars (:vars clause-info)
                     :estimated-card nil}
              ;; for values that `datahike.query.fixpoint` does not support
              (not recursive?) (assoc :expanded (expanded))))
          (expanded))))))

;; ---------------------------------------------------------------------------
;; Collect all scans from logical plan (including from entity joins)

(defn- collect-all-scans
  "Extract all LScan nodes from the logical plan, including those
   nested inside LEntityJoin nodes."
  [nodes]
  (reduce
   (fn [acc node]
     (cond
       (ir/scan? node)
       (conj acc node)

       (instance? datahike.query.ir.LEntityJoin node)
       (let [^datahike.query.ir.LEntityJoin ej node]
         (into (into acc (.-scans ej)) (.-anti_scans ej)))

       :else acc))
   []
   nodes))

;; Pipeline construction and structural fusability are now in plan.cljc:
;; plan/build-pipeline, plan/structurally-fusable?

;; ---------------------------------------------------------------------------
;; Per-node output cardinality estimates for outer bound-var-cards propagation
;;
;; To make scan-vs-merge selection inside a rule body / OR branch / entity-group
;; aware of how constrained an upstream-bound var actually is, we estimate per-LP-
;; node output-var cardinalities BEFORE lowering, then for each node N feed the
;; UNION of OTHER nodes' estimates as `bound-var-cards` into N's lowering. This
;; replaces the prior "vars are either bound or free" model with "vars are
;; either bound with-known-cardinality or free", so estimate-pattern-with-bindings
;; can produce differentiated estimates instead of returning the attribute-total
;; for every pattern with the same attribute.

(defn- estimate-node-output-cards
  "Estimate output cardinality per free-var for an LP node, without lowering it.
   Returns {var-symbol → long} or nil if the estimate isn't useful.

   The node-borne half of the planner's produce-side cardinality seeding: it
   routes LScan/LOptionalScan (pattern source) and LBind (function-bind source)
   through plan/source-cards — the single definition of how each cardinality
   source seeds the {var → card} map. The :in-input source is seeded separately
   (initial-bvc in `lower`), since :in bindings are not LP nodes. Other node
   types return nil — their downstream propagation falls back to the existing
   all-vars-treated-as-free behavior; LEntityJoin / LRuleCall / LUnion arms can
   be added as follow-ups."
  ([node db provenance] (estimate-node-output-cards node db provenance nil))
  ([node db provenance bound-var-cards]
   (cond
     (and db (ir/scan? node))
     ;; `bound-var-cards` is what is already bound ENTERING this node, so the
     ;; output estimate reflects the probe rather than the attribute extent.
     (plan/source-cards {:kind :pattern :classified (scan->classified node) :db db
                         :bound-var-cards bound-var-cards})

     ;; Scalar/tuple binds preserve the cardinality of their input relation;
     ;; collection/relation binds may advertise :datahike/output-cardinality
     ;; (e.g. a graph algorithm whose result size is data-dependent). Without
     ;; either signal the bind is opaque and downstream patterns over its output
     ;; var fall back to the full attribute extent. Only the binding's own free
     ;; vars are bounded.
     (ir/bind? node)
     (plan/source-cards {:kind :bind :classified (bind->classified node) :db db
                         :provenance provenance :bound-var-cards bound-var-cards})

     :else nil)))

(defn- bind-provenance
  "Map each var bound by a scalar function bind to the form that produced it,
   e.g. {?g (attr-graph :follows)}. Lets a downstream op's
   :datahike/output-cardinality cost model resolve a graph passed by variable
   back to its constructor (and through transformer wrappers)."
  [nodes]
  (reduce (fn [m node]
            (if (ir/bind? node)
              (let [ci (bind->classified node)
                    b (:binding ci)]
                (if (symbol? b)
                  (assoc m b (first (:clause ci)))
                  m))
              m))
          {} nodes))

;; ---------------------------------------------------------------------------
;; Entity group construction from LEntityJoin

(defn- unique-projection?
  "One indexed key and one unconstrained single-valued projection. With no
   competing joins, counting either attribute cannot improve the driver choice.
   This is a cost hint only, never a limit on the rows a view may return."
  [db scans bound-vars]
  (when (and (= 2 (count scans)) (:avet db))
    (let [[x y] scans
          bound-value? (fn [v] (or (and (some? v) (not (symbol? v)))
                                   (contains? *scalar-input-vars* v)))
          [key-scan projection] (if (bound-value? (:v x)) [x y] [y x])
          e (:e key-scan)
          v (:v projection)
          a (:a key-scan)]
      (and (bound-value? (:v key-scan))
           (analyze/free-var? v) (not= v e)
           (not (contains? bound-vars v)) (not (contains? bound-vars e))
           (every? #(and (instance? datahike.query.ir.LScan %)
                         (= 3 (count (:clause %))) (keyword? (:a %))) scans)
           (dbu/is-attr? db a :db/unique) (dbu/indexing? db a)
           (not (dbu/multival? db (:a projection)))))))

(defn- lower-entity-join
  "Lower an LEntityJoin to an :entity-group physical op.
   - Builds pattern-scan ops for each scan via plan/plan-pattern-op
   - Applies DP merge ordering
   - Sorts anti-merges by selectivity
   - Computes output cardinality estimate"
  [^datahike.query.ir.LEntityJoin ej db pushdowns sole-node? bound-vars]
  (let [scans (.-scans ej)
        anti-scans (.-anti_scans ej)
        source (.-source ej)
        point? (and sole-node? (empty? anti-scans) (empty? pushdowns)
                    (unique-projection? db scans bound-vars))
        ;; No count dependencies means this plan survives snapshot growth.
        ;; A tiny initial extent would bias later scalar probes toward a scan.
        total (cond
                point? di/unknown-count-estimate
                db (estimate/estimate-total-entities db)
                :else plan/default-in-collection-card)

        ;; Build physical pattern-scan ops for each scan
        {scan-ops :ops new-consumed :consumed}
        (reduce
         (fn [acc scan]
           (let [ci (cond-> (scan->classified scan)
                      point? (assoc ::plan/point-extent total))
                 schema-info (when db (analyze/pattern-schema-info db ci))
                 preds (get pushdowns (:clause ci) [])
                 [op consumed-preds] (plan/plan-pattern-op db ci schema-info preds bound-vars)]
             (-> acc
                 (update :ops conj (cond-> op source (assoc :source source)))
                 (update :consumed into (or consumed-preds #{})))))
         {:ops [] :consumed #{}}
         scans)

        ;; Build anti-merge ops
        anti-ops
        (mapv (fn [anti-scan]
                (let [ci (scan->classified anti-scan)
                      schema-info (when db (analyze/pattern-schema-info db ci))
                      [op _] (plan/plan-pattern-op db ci schema-info [] bound-vars)]
                  (assoc op :anti? true)))
              anti-scans)

        ;; Delegate DP ordering, anti-merge sorting, cardinality estimation,
        ;; and pipeline construction to the shared primitive.
        {:keys [op merge-lost-preds]}
        (plan/assemble-entity-group db (.-entity_var ej) source
                                    scan-ops anti-ops total)]

    {:op (assoc op :merge-lost-preds merge-lost-preds)
     :consumed new-consumed}))

(defn- lower-standalone-scan
  "Lower a standalone LScan or LOptionalScan to a :pattern-scan physical op."
  [scan db pushdowns consumed-acc bound-vars]
  (let [ci (scan->classified scan)
        source (:source scan)
        schema-info (when db (analyze/pattern-schema-info db ci))
        preds (get pushdowns (:clause ci) [])
        [op consumed-preds] (plan/plan-pattern-op db ci schema-info preds bound-vars)]
    {:op (cond-> (assoc op :pipeline (plan/build-pipeline op [] db))
           source (assoc :source source))
     :consumed (or consumed-preds #{})}))

;; ---------------------------------------------------------------------------
;; Main lowering pass

(def ^:dynamic *check-plan*
  "Function of one plan, called for every plan this pass builds, or nil.

   The only production-side cost of plan checking: a nil test. The checker
   itself is `datahike.test.query-eqcheck`, which lives under `test/` and
   installs itself here on load, because it is a hand-derived MODEL of
   `datahike.query.execute` that must be updated whenever an enforcement
   mechanism there changes — a maintenance liability worth keeping out of the
   shipped jar.

   Note the check fires on plan CREATION, and `datahike.query` caches plans, so
   a caller enabling it must also clear that cache or it will silently examine
   nothing. `datahike.test.query-eqcheck/with-plan-checks` does both.

   Install through `add-plan-check!`, never by `alter-var-root` with
   `constantly`: this is ONE slot, so a second `constantly` install silently
   evicts the first and both checkers then report a clean sweep while one of
   them examines nothing."
  nil)

(def plan-check-stats
  "How many plans the installed checks have actually seen, as {:plans n}.

   A checker's failure mode is SILENCE: an install that was evicted, a warm
   plan cache, or a suite that never builds a plan all look exactly like `no
   violations`. CI asserts this counter is non-zero, which is what tells the
   two apart. Only touched when a check is installed, so production pays
   nothing for it."
  (atom {:plans 0}))

(defn add-plan-check!
  "Install `f` (a function of one plan) alongside any check already installed,
   and return the composed function now in the slot.

   Composition is folded at install time rather than kept in a list, so the
   hot path stays exactly what it was before any checker existed: one var
   deref and one nil test."
  [f]
  (let [install (fn [installed]
                  (if installed
                    (fn [plan] (installed plan) (f plan))
                    (fn [plan] (swap! plan-check-stats update :plans inc) (f plan))))]
    #?(:clj (alter-var-root #'*check-plan* install)
       :cljs (set! *check-plan* (install *check-plan*)))))

(defn clear-plan-checks!
  "Remove every installed plan check and reset the coverage counter."
  []
  #?(:clj (alter-var-root #'*check-plan* (constantly nil))
     :cljs (set! *check-plan* nil))
  (reset! plan-check-stats {:plans 0}))

(defn- maybe-check!
  "Hand `plan` to the installed checker, if any. Returns `plan` either way."
  [plan]
  (when-let [f *check-plan*]
    (f plan))
  plan)

(defn- unsupported-op [op]
  ;; Children have already been lowered. Propagate the first concrete reason
  ;; once at construction time.
  (case (:op op)
    :passthrough op
    (:or :or-join) (some :unsupported-op (:branches op))
    (:not :not-join) (:unsupported-op (:sub-plan op))
    nil))

(defn lower
  "Lower a LogicalPlan to a physical plan map.

   The output is a physical plan map:
   {:ops [ordered-physical-ops...]
    :consumed-preds #{consumed-predicate-clauses}
    :classified [classified-clause-maps...]
    :group-joins {consumer-idx → {:producer-idx :probe-vars}}
    :has-passthrough? boolean}

   `in-cards` (optional) is a value-independent {var → card} seed for :in
   collection/relation bindings (see plan/source-cards :input); it overrides the
   card-1 placeholder so a join driven by a passed collection is ordered as a
   multi-row source. nil for sub-plans / queries without relation :in bindings."
  [logical-plan db rules & [in-cards]]
  (let [nodes (.-nodes ^datahike.query.ir.LogicalPlan logical-plan)
        provenance (bind-provenance nodes)
        bound-vars (.-bound_vars ^datahike.query.ir.LogicalPlan logical-plan)
        classified (.-classified ^datahike.query.ir.LogicalPlan logical-plan)
        all-clause-vars (into bound-vars (mapcat :vars) classified)
        not-bound-vars (negation-bound-vars bound-vars classified)
        ;; :in vars seed at card 1 (placeholder), overridden by `in-cards` for
        ;; collection/relation bindings. Besides join costing, the scalar card
        ;; lets pushdown analysis retain a value-free prepared parameter as a
        ;; per-call index bound without mistaking a collection for one value.
        initial-bvc (cond (map? bound-vars) bound-vars
                          :else (merge (zipmap (or bound-vars #{}) (repeat 1))
                                       (or in-cards {})))

        ;; Pre-compute SCC info for rules
        scc-info (when rules (plan/compute-rule-sccs rules))

        ;; ---------------------------------------------------------------
        ;; Step 1: Pushdown detection
        ;; Collect all pattern + predicate classified clauses for pushdown analysis
        all-scans (collect-all-scans nodes)
        scan-classifieds (mapv scan->classified all-scans)
        filter-nodes (filterv #(instance? datahike.query.ir.LFilter %) nodes)
        filter-classifieds (mapv filter->classified filter-nodes)

        {:keys [pushdowns consumed]}
        (analyze/detect-pushdown
         (into scan-classifieds filter-classifieds)
         bound-vars *scalar-input-vars*)

        ;; ---------------------------------------------------------------
        ;; Step 2: Lower each node to physical op(s)

        ;; Per-node output-card estimates + initial bound-vars (Map form).
        ;; SOURCE-ORDER directional bvc: each node's bound-var-cards is the
        ;; union of `initial-bvc` and outputs of every node with a STRICTLY
        ;; LOWER `:source-idx` (set by build-logical-plan). This avoids the
        ;; over-binding bug where build-logical-plan groups all
        ;; entity-nodes BEFORE rule-nodes, causing the lower.cljc reduce
        ;; to add later-in-source patterns' outputs to the rule call's
        ;; bvc — making the rule body's planner treat consumed-by-later
        ;; vars (e.g. ?related-c in the edge query) as upstream-bound
        ;; probe constraints. Source order is sound (Datalog is set
        ;; semantics; correctness doesn't depend on bvc accuracy — only
        ;; estimate quality and downstream scan choice). Datalog
        ;; programmers conventionally write clauses in dependency order,
        ;; so source-idx is a reasonable proxy for "what's bound entering
        ;; this clause." The execution path itself is reordered later by
        ;; order-plan-ops based on actual cost, independent of this.
        ;; Per-node BINDING vars — the free vars a node binds for
        ;; downstream consumption. Distinct from output-cards (which
        ;; carries numeric cardinality estimates and is restricted to
        ;; scan nodes to avoid the sibling-pattern-bound regression
        ;; called out in the extend-bvc comment block in plan.cljc).
        ;; Bindedness is the contract that the post-ordering NOT
        ;; validation and op-required-vars runnability checks rely
        ;; on; without it, an or-join branch whose :not references a
        ;; var bound by an outer get-else / function clause is
        ;; rejected with `Insufficient bindings` even though the var
        ;; is bound at execute time. We add bindings as ::in-scope
        ;; sentinels — estimate-pattern-with-bindings' card-of treats
        ;; non-numeric entries as "bound but unknown card", so this
        ;; doesn't perturb cardinality estimation.
        node-binding-vars (fn [^datahike.query.ir.LogicalPlan _logical n]
                            (cond
                              (ir/scan? n)
                              (filter analyze/free-var? (:vars (scan->classified n)))
                              (instance? datahike.query.ir.LBind n)
                              (analyze/extract-vars (.-binding ^datahike.query.ir.LBind n))
                              (instance? datahike.query.ir.LEntityJoin n)
                              (let [scans (concat (.-scans ^datahike.query.ir.LEntityJoin n) [])]
                                (mapcat (fn [s] (filter analyze/free-var? (:vars (scan->classified s))))
                                        scans))
                              (instance? datahike.query.ir.LUnion n)
                              (let [jv (.-join_vars ^datahike.query.ir.LUnion n)]
                                (when jv (vec jv)))
                              (instance? datahike.query.ir.LRuleCall n)
                              (let [args (.-call_args ^datahike.query.ir.LRuleCall n)]
                                (filter analyze/free-var? args))
                              :else nil))
        node->binding-vars (zipmap nodes (map #(node-binding-vars logical-plan %) nodes))
        ;; Nodes without :source-idx (AND-flattened sub-plans, etc.) are
        ;; treated as "comes last" via a sentinel beyond any real index.
        ;; #?(:clj Long/MAX_VALUE :cljs js/Number.MAX_SAFE_INTEGER) keeps
        ;; this portable across both the JVM and the Node target.
        max-src-idx #?(:clj Long/MAX_VALUE :cljs (.-MAX_SAFE_INTEGER js/Number))
        node->src-idx (into {} (map (fn [n] [n (or (:source-idx (meta n))
                                                   max-src-idx)])) nodes)
        merge-cards (fn [acc-map outs]
                      (reduce-kv
                       (fn [m v c]
                         (let [cur (get m v)]
                           (cond
                             (and (number? cur) (number? c)) (assoc m v (long (min cur c)))
                             (number? c) (assoc m v c)
                             :else m)))
                       acc-map outs))
        merge-bindings (fn [acc-map vs]
                         (reduce (fn [m v]
                                   (if (contains? m v) m (assoc m v ::in-scope)))
                                 acc-map
                                 (or vs [])))
        ;; NOT a pre-pass. Output cards are computed in SOURCE ORDER, each node
        ;; under the bindings accumulated from the nodes before it, because an
        ;; unbound pre-pass throws away exactly the information this map exists
        ;; to carry.
        ;;
        ;; A scan cannot output more rows than it matches. `[?c :concept/id
        ;; ?from-id]` with `?from-id` bound to a one-element `:in` collection
        ;; matches one row and costed itself at one — but the pre-pass then
        ;; advertised `?c` at the full 2000-concept extent, so the next clause
        ;; `[?r :relation/concept-1 ?c]` was priced against 2000 rather than 1
        ;; and came out at the whole 8000-row relation. The planner duly drove
        ;; from the relation and hash-joined the probe in.
        ;;
        ;; The visible symptom was a plan that did not change at all between a
        ;; 1-element and a 1000-element probe — constant time in the input,
        ;; where the base engine scales with it (#973).
        ;;
        ;; Order is by `source-idx`, the same proxy the bvc propagation below
        ;; already uses, and the same caveat applies: correctness never depends
        ;; on cardinality accuracy (Datalog is set semantics), only plan
        ;; quality. `merge-cards` takes the MIN, so a bound-aware estimate can
        ;; only tighten what a later node sees, never loosen it.
        ordered-nodes (sort-by node->src-idx nodes)
        node->output-cards
        (:cards
         (reduce (fn [{:keys [bvc] :as acc} n]
                   (let [outs (estimate-node-output-cards n (logical/source-db db (:source n)) provenance bvc)]
                     (-> acc
                         (assoc-in [:cards n] outs)
                         (assoc :bvc (cond-> bvc
                                       (some? outs) (merge-cards outs)
                                       (seq (node-binding-vars logical-plan n))
                                       (merge-bindings (node-binding-vars logical-plan n)))))))
                 {:cards {} :bvc initial-bvc}
                 ordered-nodes))
        ;; Pre-compute bvc per node from PRECEDING source-idx nodes' outputs
        ;; (cardinality, scan-only) and bindings (every binder node). Also fold
        ;; in a DIRECT function-bind producer of one of this node's vars when
        ;; that producer has a numeric output estimate. Datalog clause order is
        ;; not semantic: a cheap scalar conversion may be written after the
        ;; indexed pattern that consumes its output. Restricting this
        ;; order-independent edge to an actual producer/consumer var and a
        ;; known card avoids reviving the sibling-pattern over-binding that the
        ;; directional source-order rule prevents.
        node->bvc (into {}
                        (map (fn [n]
                               (let [my-idx (node->src-idx n)
                                     prior (filter (fn [other]
                                                     (let [oi (node->src-idx other)]
                                                       (and (not (identical? other n))
                                                            (< oi my-idx))))
                                                   nodes)
                                     bvc (reduce (fn [acc o]
                                                   (cond-> acc
                                                     (some? (node->output-cards o))
                                                     (merge-cards (node->output-cards o))
                                                     (seq (node->binding-vars o))
                                                     (merge-bindings (node->binding-vars o))))
                                                 initial-bvc prior)
                                     consumed-vars (set (node->binding-vars n))
                                     direct-bind-producers
                                     (filter (fn [other]
                                               (let [outs (node->output-cards other)]
                                                 (and (not (identical? other n))
                                                      (ir/bind? other)
                                                      (seq outs)
                                                      (every? number? (vals outs))
                                                      (seq (clojure.set/intersection
                                                            consumed-vars
                                                            (set (keys outs)))))))
                                             nodes)
                                     bvc (reduce (fn [acc producer]
                                                   (merge-cards
                                                    acc (node->output-cards producer)))
                                                 bvc direct-bind-producers)]
                                 [n bvc])))
                        nodes)

        {:keys [ops actual-consumed not-ops]}
        (reduce
         (fn [acc node]
           (let [bvc (get node->bvc node initial-bvc)
                 db (logical/source-db db (:source node))]
             (cond
               ;; LEntityJoin → entity-group op
               (instance? datahike.query.ir.LEntityJoin node)
               (let [{:keys [op consumed]}
                     (lower-entity-join node db pushdowns (= 1 (count nodes)) bvc)]
                 (-> acc
                     (update :ops conj op)
                     (update :actual-consumed into consumed)))

               ;; Standalone LScan or LOptionalScan → pattern-scan op
               (ir/scan? node)
               (let [{:keys [op consumed]}
                     (lower-standalone-scan node db pushdowns (:actual-consumed acc)
                                            bvc)]
                 (-> acc
                     (update :ops conj op)
                     (update :actual-consumed into consumed)))

               ;; LFilter → deferred predicate (may be consumed by pushdown)
               (instance? datahike.query.ir.LFilter node)
               (update acc :ops conj [:maybe-pred (filter->classified node)])

               ;; LBind → function op
               (instance? datahike.query.ir.LBind node)
               (update acc :ops conj (plan/plan-function-op (bind->classified node) db provenance))

               ;; LAntiJoin → NOT/NOT-JOIN op (delegate to plan.cljc)
               (instance? datahike.query.ir.LAntiJoin node)
               (let [ci (anti-join->classified node)
                     join-vars? (= :not-join (.-type ^datahike.query.ir.LAntiJoin node))
                     op (plan-not-op db ci not-bound-vars rules join-vars?)]
                 (if join-vars?
                   (update acc :ops conj op)
                   (update acc :not-ops conj op)))

               ;; LUnion → OR/OR-JOIN op (delegate to plan.cljc)
               (instance? datahike.query.ir.LUnion node)
               (let [ci (union->classified node)
                     join-vars? (= :or-join (.-type ^datahike.query.ir.LUnion node))]
                 (update acc :ops conj (plan-or-op db ci bvc rules join-vars?)))

               ;; LRuleCall → delegate to plan-rule-op
               (instance? datahike.query.ir.LRuleCall node)
               (let [ci (rule-call->classified node)
                     source (:source node)
                     implicit (or source logical/*implicit-source*)
                     scope (get logical/*source-plans* source)
                     rule-defs (or (:rules scope) rules)
                     required (analyze/required-call-vars (get rule-defs (:rule-name node)) (:call-args node))
                     key [implicit (:rule-name node)]
                     op (if (contains? *expanding-rules* key)
                          (plan/plan-passthrough-op (assoc ci :type :unsupported-recursion))
                          (binding [logical/*implicit-source* implicit
                                    *expanding-rules* (conj *expanding-rules* key)]
                            (plan-rule-op db ci bvc
                                          rule-defs scc-info)))]
                 (update acc :ops conj (cond-> op source (assoc :source source)
                                               (seq required) (update :required-rule-vars (fnil into #{}) required))))

             ;; LPassthrough → passthrough op
               (instance? datahike.query.ir.LPassthrough node)
               (let [ci (passthrough->classified node)
                     ptype (.-type ^datahike.query.ir.LPassthrough node)]
                 (if (= :source-prefix ptype)
                 ;; Source-prefix passthrough: re-classify inner clause and delegate
                   (let [clause (.-clause ^datahike.query.ir.LPassthrough node)
                         source-sym (first clause)
                         inner-clause (vec (rest clause))
                         inner-ci (analyze/classify-clause inner-clause)
                         inner-ci (assoc inner-ci :source source-sym)
                         scope (get logical/*source-plans* source-sym)
                         db (logical/source-db db source-sym)
                         rules (or (:rules scope) rules)]
                     (binding [logical/*implicit-source* source-sym]
                       (case (:type inner-ci)
                         :not (let [op (plan-not-op db inner-ci not-bound-vars rules)]
                                (update acc :ops conj (assoc op :source source-sym)))
                         :not-join (let [op (plan-not-op db inner-ci all-clause-vars rules true)]
                                     (update acc :ops conj (assoc op :source source-sym)))
                         :or (update acc :ops conj
                                     (assoc (plan-or-op db inner-ci bvc rules) :source source-sym))
                         :or-join (update acc :ops conj
                                          (assoc (plan-or-op db inner-ci bvc rules true) :source source-sym))
                         (update acc :ops conj (plan/plan-passthrough-op ci)))))
                 ;; Regular passthrough
                   (update acc :ops conj (plan/plan-passthrough-op ci))))

               ;; Anything else → passthrough
               :else
               (update acc :ops conj (plan/plan-passthrough-op
                                      {:clause nil :type :unknown :vars #{}})))))
         {:ops [] :actual-consumed #{} :not-ops []}
         nodes)

        ;; ---------------------------------------------------------------
        ;; Step 3: Resolve deferred predicates
        ;; Collect pattern ops for predicate sampling
        raw-pattern-ops (filterv #(and (map? %) (= :pattern-scan (:op %))) ops)

        resolved-ops
        (reduce
         (fn [acc op]
           (if (and (vector? op) (= :maybe-pred (first op)))
             (let [ci (second op)]
               (if (contains? actual-consumed (:clause ci))
                 acc ;; consumed by pushdown
                 (conj acc (plan/plan-predicate-op ci db raw-pattern-ops))))
             (conj acc op)))
         []
         ops)

        ;; ---------------------------------------------------------------
        ;; Step 4: Separate entity-groups from other ops, then build entity groups
        ;; from pattern-scan ops that weren't already part of an LEntityJoin
        pattern-ops (filterv #(= :pattern-scan (:op %)) resolved-ops)
        entity-group-ops (filterv #(= :entity-group (:op %)) resolved-ops)
        other-ops (filterv #(not (#{:pattern-scan :entity-group} (:op %))) resolved-ops)

        ;; Entity groups from LEntityJoin are already built.
        ;; Standalone pattern-scan ops stay as-is (they came from standalone LScans).
        ;; We do NOT re-group them — the logical IR already decided the grouping.
        all-groups (into (vec entity-group-ops) pattern-ops)

        ;; Step 4b: Restore predicates consumed as pushdowns on merge-ops.
        ;; Merges use EAVT lookupGE, not AVET scans, so pushdowns can't be applied.
        ;; Collect them and re-emit as standalone predicate ops.
        merge-lost-pred-clauses (into #{} (comp (filter #(= :entity-group (:op %)))
                                                (mapcat :merge-lost-preds))
                                      entity-group-ops)
        restored-preds (when (seq merge-lost-pred-clauses)
                         (let [ci-by-clause (into {} (map (fn [ci] [(:clause ci) ci])) classified)]
                           (mapv (fn [pred-clause]
                                   (plan/plan-predicate-op (ci-by-clause pred-clause) db raw-pattern-ops))
                                 merge-lost-pred-clauses)))
        other-ops (if (seq restored-preds)
                    (into other-ops restored-preds)
                    other-ops)
        all-groups (mapv #(dissoc % :merge-lost-preds) all-groups)
        actual-consumed (if (seq merge-lost-pred-clauses)
                          (reduce disj actual-consumed merge-lost-pred-clauses)
                          actual-consumed)

        ;; ---------------------------------------------------------------
        ;; Step 4c: Attach single-group predicates to their entity group.
        ;; A predicate whose free-var args are a subset of exactly one group's
        ;; vars is evaluated during that group's execution, not as a post-filter.
        {:keys [all-groups other-ops]}
        (let [pred-ops   (filterv #(= :predicate (:op %)) other-ops)
              non-preds  (filterv #(not= :predicate (:op %)) other-ops)]
          (if (empty? pred-ops)
            {:all-groups all-groups :other-ops other-ops}
            (let [;; A `get-else` on its own reads its entity var and does not bind
                  ;; it. A predicate over that var decides which rows it may look at,
                  ;; so it has to run before, not with the group.
                  group-vars (mapv #(if (and (= :pattern-scan (:op %)) (:optional? %))
                                      (disj (set (:vars %)) (first (:clause %)))
                                      (or (:output-vars %) (:vars %)))
                                   all-groups)]
              (reduce
               (fn [{:keys [all-groups other-ops]} pred]
                 (let [;; A scalar :in var is a per-call constant, not a column:
                       ;; `[(>= ?payload ?floor)]` belongs to ?payload's group as
                       ;; `[(>= ?payload 250)]` does. Its value is filled in per
                       ;; call by the prepared rebinding (bind-plan-consts).
                       pred-free (into #{} (comp (filter analyze/free-var?)
                                                 (remove *scalar-input-vars*))
                                       (:args pred))
                       matching  (when (seq pred-free)
                                   (keep-indexed
                                    (fn [i gvars]
                                      (when (clojure.set/subset? pred-free gvars) i))
                                    group-vars))]
                   (if (and (= 1 (count matching))
                            (plan/post-op-direct-eligible? pred))
                     ;; Attach to the single matching group
                     (let [gi (first matching)]
                       {:all-groups (update all-groups gi
                                            update :attached-preds (fnil conj []) pred)
                        :other-ops other-ops})
                     ;; Multi-group or no-group: keep as standalone
                     {:all-groups all-groups
                      :other-ops (conj other-ops pred)})))
               {:all-groups all-groups :other-ops non-preds}
               pred-ops))))

        ;; ---------------------------------------------------------------
        ;; Step 5: Order everything (entity-groups + other ops + remaining NOTs)
        all-ops (into (into all-groups other-ops) not-ops)
        ;; Seed the orderer with the externally-bound (:in collection/tuple) vars
        ;; so a producer keyed on a bound root (e.g. a recursive rule, or/not) is
        ;; "ready" from the start and ordered by its cost, not deferred behind a
        ;; broad attribute scan. (bound-vars is every var :in binds — relation
        ;; columns AND scalar consts, matching the base engine's ctx-bound-vars;
        ;; it excludes $/% and fn-outputs. Group DP order is independent of this
        ;; seed, which only affects non-group op readiness.)
        ordered-ops (plan/order-plan-ops all-ops bound-vars db *scalar-input-vars*)

        ;; ---------------------------------------------------------------
        ;; Step 6: Detect inter-group value joins
        group-joins (plan/detect-inter-group-joins
                     (filterv #(#{:entity-group :pattern-scan} (:op %)) ordered-ops))

        ;; ---------------------------------------------------------------
        ;; Step 7 (NOT binding validation) is GONE, deliberately.
        ;;
        ;; It walked the ordered ops and raised when a NOT/NOT-JOIN had no var
        ;; bound by a prior op. Post-fold it could not tell an unbindable query
        ;; from a merely mis-ordered one, and worse, it fired
        ;; NONDETERMINISTICALLY: for `(not [?y :dead true]) [(identity ?zz) ?y]`
        ;; it raised for 28 of 60 variable NAMES and let the base engine's
        ;; "Cannot resolve any more clauses" through for the other 32, because
        ;; order-plan-ops' tie-break sorts a hash-set.
        ;;
        ;; Every query it caught is one whose real defect is a function or
        ;; predicate reading a var nothing binds, which
        ;; `datahike.query/validate-clause-bindings` now rejects BEFORE the
        ;; const fold — deterministically, and naming the offending clause.
        unsupported (some unsupported-op ordered-ops)]

    ;; Dev/test invariant gate: implied-equalities(plan) == enforced-equalities(plan).
    ;; No-op unless a checker is installed (see `*check-plan*`).
    (maybe-check!
     {:ops ordered-ops
      :consumed-preds actual-consumed
      :classified classified
      :group-joins group-joins
      :has-passthrough? (some? unsupported)
      :unsupported-op unsupported
      :structurally-fusable? (plan/structurally-fusable? ordered-ops)})))
