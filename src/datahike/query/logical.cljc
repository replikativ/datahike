(ns datahike.query.logical
  "Logical IR builder.

   Transforms where-clauses into a compositional LogicalPlan:
   - Classifies clauses (via analyze.cljc)
   - Groups patterns by entity variable into LEntityJoin nodes
   - Folds simple NOT clauses into entity groups as anti-scans
   - Preserves predicates, functions, OR, rules as separate IR nodes

   No physical decisions (index selection, merge ordering, pushdown)
   are made here — those belong in the lowering pass (lower.cljc)."
  (:require
   [datahike.query.analyze :as analyze]
   [datahike.query.ir :as ir]
   [datahike.db.interface :as dbi]
   [datahike.db #?@(:cljs [:refer [DB SinceDB AsOfDB HistoricalDB]])])
  #?(:clj (:import [datahike.db DB SinceDB AsOfDB HistoricalDB])))

#?(:clj (set! *warn-on-reflection* true))

;; ---------------------------------------------------------------------------
;; Helpers

(def ^:dynamic *implicit-source*
  "Source of unqualified scans while compiling a scoped subplan."
  '$)

#?(:cljs
   (def ^:dynamic *fuse-outer-scans?*
     "Only fuse get-else and negation when the executor supports outer and anti merges."
     true))

(def ^:dynamic *source-plans*
  "Planning databases, resolved rules and literal arguments by source symbol."
  nil)

(defn planning-db
  "For temporal wrappers, return the origin DB for plan creation (schema, indexes).
   For regular DB, return as-is. Returns nil for nested temporal wrappers
   (e.g. (d/history (d/as-of ...))) which should fall back to legacy."
  [db]
  (cond
    (instance? DB db) db
    (or (instance? SinceDB db) (instance? AsOfDB db) (instance? HistoricalDB db))
    (let [origin (dbi/-origin db)]
      (when (instance? DB origin) origin))
    :else nil))

(defn planning-sources
  ([sources] (planning-sources sources planning-db))
  ([sources basis]
   (reduce-kv (fn [m source view] (assoc m source {:db (basis view)})) {} sources)))

(defn source-db
  "An unqualified operator uses its lexical db. A qualified collection source
   has no planning database and contributes no index or schema statistics."
  [db source]
  (cond
    (nil? source) db
    *source-plans* (:db (get *source-plans* source))
    (= source '$) db))

(defn- make-scan
  "Build an LScan from a classified pattern clause."
  [ci source]
  (ir/->LScan (:clause ci) (:vars ci)
              (:e ci) (:a ci) (:v ci) (:tx ci)
              source))

(defn- rule-call?
  "Is this classified clause a rule call? A rule call looks like a pattern
   but its entity position is a rule name symbol (not a ?var, not blank)."
  [ci rules]
  (and rules
       (= :pattern (:type ci))
       (symbol? (:e ci))
       (not (analyze/free-var? (:e ci)))
       (contains? rules (:e ci))))

(defn- blank-var?
  "Blank/anonymous Datalog variable — a symbol whose name starts with `_`.
   Each occurrence should get its own group so patterns don't accidentally
   share an entity."
  [x]
  (and (symbol? x)
       #?(:clj  (.startsWith (name x) "_")
          :cljs (= "_" (subs (name x) 0 1)))))

(defn- entity-group-key
  "Grouping key for scans: [entity-var source]. Blank/anonymous vars
   each get a unique group. Works with both LScan and LOptionalScan
   since both expose :e and :source via keyword access."
  [scan blank-counter var-attr-groups]
  (let [e-var  (:e scan)
        source (:source scan)]
    (if (or (blank-var? e-var)
            ;; A merge seeks by attribute, so a pattern with a VARIABLE
            ;; attribute can only drive its group's scan. A group has one
            ;; scan: the second such pattern on an entity gets a group of its
            ;; own, joined to the first on the entity.
            (let [a (second (:clause scan))]
              (and (symbol? a)
                   (let [k [e-var source]
                         taken? (contains? @var-attr-groups k)]
                     (vswap! var-attr-groups conj k)
                     taken?))))
      [(symbol (str "_anon_" (swap! blank-counter inc))) source]
      [e-var source])))

;; ---------------------------------------------------------------------------
;; NOT → anti-scan folding

(defn- anti-fold-vars-local?
  "The anti-merge drops everything but the entity: `(not [?e :tag ?t])` folds
   to \"?e has no :tag datom\". That is only what the clause MEANS while ?t is
   local to the negation. Bind ?t outside — `:in [?t ...]`, or another clause
   — and the clause means \"?e has no :tag whose value is ?t\", a per-binding
   test the fused anti-merge cannot express: it would exclude every entity
   holding ANY value of the attribute. The merge also contributes no column
   for ?t, so the group advertises one it never writes and the all-nil column
   annihilates the join against the outer binding."
  [sub-ci not-idx bound-vars var->clause-idxs]
  (every? (fn [v]
            (and (not (contains? bound-vars v))
                 (empty? (disj (get var->clause-idxs v #{}) not-idx))))
          (->> (:vars sub-ci)
               (filter analyze/free-var?)
               (remove #{(:e sub-ci)}))))

(defn- foldable-not?
  "A NOT clause can fold into an entity group's anti-scans when:
   1. It is a plain NOT (not NOT-JOIN)
   2. It has exactly one sub-clause that is a data pattern
   3. The pattern's entity var has a scan group
   4. No source prefix (same default source)
   5. Its non-entity vars are local to the negation (see above)"
  [not-entry scan-groups bound-vars var->clause-idxs]
  (let [{:keys [ci type source source-idx]} not-entry]
    (and (= type :not)
         (nil? source)
         (= 1 (count (:sub-clauses ci)))
         (let [sub-ci (analyze/classify-clause (first (:sub-clauses ci)))]
           (and (= :pattern (:type sub-ci))
                (analyze/free-var? (:e sub-ci))
                ;; an anti-merge seeks by attribute: it needs a ground one
                (let [a (second (:clause sub-ci))]
                  (and (some? a) (not (symbol? a))))
                (contains? scan-groups [(:e sub-ci) nil])
                (anti-fold-vars-local? sub-ci source-idx bound-vars
                                       var->clause-idxs))))))

;; ---------------------------------------------------------------------------
;; Main builder

(declare build-logical-plan)

(defn build-logical-plan
  "Build a LogicalPlan from where-clauses.

   The plan contains IR nodes (LEntityJoin, LFilter, LBind, etc.)
   in no particular order — ordering is a physical decision for lower.cljc.

   Parameters:
   - db: database (for schema introspection in rule expansion)
   - where-clauses: vector of Datalog where clauses
   - bound-vars: set of externally bound variables (:in bindings)
   - rules: parsed rules map {rule-name → [branches...]} or nil
   - guarded-rules: set of rule names in current SCC (for recursive branches)"
  ([db where-clauses bound-vars rules]
   (build-logical-plan db where-clauses bound-vars rules nil))
  ([db where-clauses bound-vars rules guarded-rules]
   (let [classified (mapv analyze/classify-clause where-clauses)
         all-clause-vars (into bound-vars
                               (mapcat analyze/extract-vars)
                               where-clauses)

         ;; Walk classified clauses → accumulate IR node collections.
         ;; Each created LP node is tagged via metadata with `:source-idx` —
         ;; the position of its originating clause in the user's source order.
         ;; lower.cljc uses this to compute each node's bound-var-cards from
         ;; outputs of PRECEDING source-order nodes only, so a rule call's
         ;; planning bvc doesn't include outputs of later patterns that
         ;; consume the rule's outputs (the directional over-binding that
         ;; otherwise makes the rule body pick wrong scans). Source order is
         ;; a sound heuristic: it's the order Datalog programmers write
         ;; clauses to encode dependencies, and the engine's later
         ;; `order-plan-ops` is free to reorder execution without affecting
         ;; correctness — it only affects estimate accuracy.
         tag-src (fn [node idx]
                   (vary-meta node assoc :source-idx idx))
         {:keys [scans filters binds nots or-nodes rule-nodes passthrough-nodes and-nodes]}
         (reduce
          (fn [acc [idx ci]]
            (let [is-rule? (rule-call? ci rules)
                  lookup-mode (when is-rule?
                                (:rule-lookup-mode (meta (:clause ci))))]
              (cond
                ;; Guarded rule call (inside recursive branch plan)
                (and is-rule? guarded-rules
                     (contains? guarded-rules (:e ci)))
                (let [rule-vars (into #{} (filter analyze/free-var?) (rest (:clause ci)))
                      mode (or lookup-mode :main)]
                  (update acc :rule-nodes conj
                          (tag-src (ir/->LRuleLookup (:clause ci) (:e ci)
                                                     (vec (rest (:clause ci))) mode rule-vars)
                                   idx)))

                ;; Normal rule call — opaque node for lowering to expand
                is-rule?
                (let [rule-vars (into #{} (filter analyze/free-var?) (rest (:clause ci)))]
                  (update acc :rule-nodes conj
                          (tag-src (ir/->LRuleCall (:clause ci) (:e ci)
                                                   (vec (rest (:clause ci))) rule-vars)
                                   idx)))

                :else
                (case (:type ci)
                  ;; Data pattern → LScan
                  :pattern
                  (update acc :scans conj (tag-src (make-scan ci nil) idx))

                  ;; Predicate → LFilter
                  :predicate
                  (update acc :filters conj
                          (tag-src (ir/->LFilter (:clause ci) (:fn-sym ci) (:args ci) (:vars ci))
                                   idx))

                  ;; Function binding → LBind (or LOptionalScan for get-else)
                  :function
                  (if (and (= 'get-else (:fn-sym ci))
                           ;; A dynamic attribute must be evaluated per binding.
                           (not (analyze/free-var? (nth (:args ci) 2 nil)))
                           #?@(:cljs [*fuse-outer-scans?*])
                           (or (= '$ *implicit-source*) (= *implicit-source* (first (:args ci))))
                           ;; Preserve legacy `get-else` semantics: a nil
                           ;; default is rejected at runtime with
                           ;; "get-else: nil default value is not supported".
                           ;; Fall through to LBind so that check still fires.
                           (some? (nth (:args ci) 3 nil))
                           ;; A VARIABLE default (e.g. `[(get-else $ ?e :a ?d) ?v]`)
                           ;; is not a compile-time constant: it must be resolved
                           ;; per-row from ?d's binding. The fused LOptionalScan
                           ;; plants :default-value into result tuples VERBATIM, so
                           ;; a var default would leak as the raw symbol (the base
                           ;; engine, going through -call-fn arg resolution, returns
                           ;; the bound value — the two engines diverge). Fall
                           ;; through to LBind, whose generic fn-call path resolves
                           ;; the default var exactly like the base engine.
                           (not (analyze/free-var? (nth (:args ci) 3 nil)))
                           ;; A GROUND entity — written literally, or a var the
                           ;; :in fold replaced with its value — leaves the scan
                           ;; with no entity var, so it lowers to a STANDALONE
                           ;; pattern-scan instead of an entity-group merge. Only
                           ;; the merge path honours :optional?, so a miss emitted
                           ;; nothing where the default was due. Fall through to
                           ;; LBind, whose generic path defaults like the base
                           ;; engine.
                           (analyze/free-var? (nth (:args ci) 1 nil)))
                    ;; Recognize get-else as an optional scan:
                    ;; [(get-else $ ?e :attr default) ?v]
                    ;; args = ($ ?e :attr default), binding = ?v
                    ;;
                    ;; In :attribute-refs? mode every other data-pattern clause
                    ;; has its keyword attribute resolved to the attribute eid by
                    ;; resolve-pattern-lookup-refs before the planner sees it.
                    ;; The function form [(get-else $ ?e :attr default) ?v] is
                    ;; classified as :function, so its inner attr keyword is
                    ;; never visited by that resolution pass — we must resolve
                    ;; it here, otherwise the synthetic [?e attr ?v] clause
                    ;; carries a keyword while merge-clauses around it carry
                    ;; eids, and the index lookup returns 0 datoms (datoms are
                    ;; stored with eid attributes in this mode).
                    (let [args (:args ci)
                          ;; get-else's first arg names the SOURCE. Carry a
                          ;; named source ($data) onto the LOptionalScan so the
                          ;; lowered op resolves the right db and the executor's
                          ;; synthetic fn-clause names a resolvable source —
                          ;; dropping it ran the scan against the default db and
                          ;; (via the '$-hardcoded reconstruction) silently lost
                          ;; the left-outer semantics for named-source queries
                          ;; (issue #884).
                          src (let [s (first args)]
                                (when (and (symbol? s) (not= '$ s)
                                           (= \$ (first (name s))))
                                  s))
                          e-var (second args)
                          db (source-db db src)
                          raw-attr (nth args 2)
                          attr (if (and (keyword? raw-attr)
                                        db (:attribute-refs? (dbi/-config db)))
                                 ;; :no-match — an undeclared attribute matches nothing, as it always has without :attribute-refs?
                                 (dbi/ref-for db raw-attr :no-match)
                                 raw-attr)
                          ;; (quote x) defaults unwrap to their constant here —
                          ;; matching -call-fn's arg resolution on the legacy
                          ;; path — because the fused merge paths plant
                          ;; :default-value into tuples VERBATIM. Without this
                          ;; the engines diverge: base returns x, planner the
                          ;; literal (quote x) list. The bind-by-fn fallback
                          ;; sites re-wrap seq defaults in (quote …) when they
                          ;; reconstruct the fn-clause.
                          default-val (let [d (nth args 3)]
                                        (if (analyze/quote-form? d) (second d) d))
                          bind-var (:binding ci)
                          scan-vars (cond-> #{bind-var}
                                      (and (symbol? e-var)
                                           (analyze/free-var? e-var))
                                      (conj e-var))]
                      (update acc :scans conj
                              (tag-src (ir/->LOptionalScan
                                        [e-var attr bind-var]  ;; synthetic clause
                                        scan-vars
                                        e-var attr bind-var nil ;; e a v tx
                                        src                     ;; source (nil = default $)
                                        default-val             ;; default value
                                        bind-var)               ;; binding var
                                       idx)))
                    ;; Regular function → LBind
                    (update acc :binds conj
                            (tag-src (ir/->LBind (:clause ci) (:fn-sym ci) (:args ci)
                                                 (:binding ci) (:vars ci))
                                     idx)))

                  ;; NOT → collect for anti-merge folding
                  :not
                  (update acc :nots conj {:ci ci :type :not :source nil :source-idx idx})

                  ;; NOT-JOIN → always stays separate (has explicit join vars)
                  :not-join
                  (update acc :nots conj {:ci ci :type :not-join :source nil :source-idx idx})

                  ;; OR → LUnion (branches built by lowering)
                  :or
                  (update acc :or-nodes conj
                          (tag-src (ir/->LUnion (:clause ci) nil (:vars ci) nil :or)
                                   idx))

                  ;; OR-JOIN → LUnion with join vars
                  :or-join
                  (update acc :or-nodes conj
                          (tag-src (ir/->LUnion (:clause ci) nil (:vars ci)
                                                (set (:join-vars ci)) :or-join)
                                   idx))

                  ;; AND → flatten: build sub-plan (which does its own entity
                  ;; grouping) and merge resulting nodes into parent as-is
                  :and
                  (let [sub-plan (build-logical-plan db (vec (:sub-clauses ci))
                                                     all-clause-vars rules guarded-rules)]
                    (update acc :and-nodes into
                            (.-nodes ^datahike.query.ir.LogicalPlan sub-plan)))

                  ;; Source-prefixed clause → unwrap, tag with source
                  :source-prefix
                  (let [source-sym (:source-sym ci)
                        inner (:inner-clause ci)
                        inner-ci (analyze/classify-clause inner)]
                    (cond
                      (rule-call? inner-ci rules)
                      (update acc :rule-nodes conj
                              (tag-src (assoc (ir/->LRuleCall inner (:e inner-ci) (vec (rest inner))
                                                              (:vars inner-ci))
                                              :source source-sym) idx))

                      (= :pattern (:type inner-ci))
                      (update acc :scans conj (tag-src (make-scan inner-ci source-sym) idx))

                      ;; Lowering handles source-qualified compound operators.
                      :else (update acc :passthrough-nodes conj
                                    (tag-src (ir/->LPassthrough (:clause ci) :source-prefix (:vars ci))
                                             idx))))

                  ;; Unknown → passthrough
                  (update acc :passthrough-nodes conj
                          (tag-src (ir/->LPassthrough (:clause ci) (:type ci) (:vars ci))
                                   idx))))))
          {:scans [] :filters [] :binds [] :nots [] :or-nodes []
           :rule-nodes [] :passthrough-nodes [] :and-nodes []}
          (map-indexed vector classified))

         ;; ---------------------------------------------------------------
         ;; Group scans by entity variable
         blank-counter (atom 0)
         var-attr-groups (volatile! #{})
         scan-groups (group-by #(entity-group-key % blank-counter var-attr-groups) scans)

         ;; Group keys whose every scan is OPTIONAL (each one a `get-else`).
         ;; Such a group has nothing that may DRIVE its scan: assemble-entity-
         ;; group's DP would have to pick an optional scan as the driver, and a
         ;; driving scan walks its attribute's index — so an entity lacking that
         ;; attribute is never visited and its row disappears entirely, taking
         ;; every default in the group with it (#920, on the fused AND the
         ;; relation path). Left standalone, each optional scan runs as
         ;; bind-by-fn(get-else): left-outer with the default (#884).
         ;; A group holding at least one non-optional scan is fine — that scan
         ;; drives and the optional ones become optional MERGES, which
         ;; execute-group-direct already defaults on a lookup miss.
         undrivable-keys (into #{}
                               (comp (filter (fn [[_k group-scans]]
                                               (every? #(instance? datahike.query.ir.LOptionalScan %)
                                                       group-scans)))
                                     (map key))
                               scan-groups)

         ;; var → indices of the clauses that mention it, so a fold candidate
         ;; can tell its own local vars from ones the query shares.
         var->clause-idxs
         (reduce (fn [m [idx ci]]
                   (reduce (fn [m v] (update m v (fnil conj #{}) idx))
                           m (filter analyze/free-var? (:vars ci))))
                 {}
                 (map-indexed vector classified))

         ;; Identify foldable NOTs (single-pattern NOT on a grouped entity var)
         foldable-nots
         (reduce
          (fn [acc not-entry]
            (if (and #?@(:cljs [*fuse-outer-scans?*])
                     (nil? (:ir-node not-entry))  ;; not already an IR node from AND flattening
                     (foldable-not? not-entry scan-groups bound-vars var->clause-idxs))
              (let [sub-ci (analyze/classify-clause (first (:sub-clauses (:ci not-entry))))
                    anti-scan (make-scan sub-ci nil)]
                ;; An all-optional group is never assembled into an LEntityJoin
                ;; (see undrivable-keys), so there would be no node to hold the
                ;; anti-merge and the negation would be silently dropped. Leave
                ;; it as a standalone LAntiJoin.
                (if (contains? undrivable-keys [(:e sub-ci) nil])
                  acc
                  (update acc [(:e sub-ci) nil] (fnil conj [])
                          {:anti-scan anti-scan :not-entry not-entry})))
              acc))
          {}
          nots)

         folded-not-clauses (into #{}
                                  (mapcat (fn [[_ entries]]
                                            (map (comp :clause :ci :not-entry) entries)))
                                  foldable-nots)

         ;; Build entity join nodes from scan groups. An LEntityJoin folds
         ;; multiple scans on the same entity-var into a single node — the
         ;; node's source-idx is the MIN of its component scans' indices,
         ;; so it inherits the position of the earliest scan in user
         ;; source order. Standalone scans pass through their tag from
         ;; build above.
         entity-nodes
         (into
          []
          (mapcat
           (fn [[[e-var source :as gkey] group-scans]]
             (let [anti-entries (get foldable-nots gkey)
                   anti-scans (mapv :anti-scan anti-entries)
                   all-vars (into (into #{} (mapcat :vars) group-scans)
                                  (mapcat :vars) anti-scans)
                   min-idx (let [idxs (keep #(:source-idx (meta %)) group-scans)]
                             (if (seq idxs)
                               (apply min idxs)
                               ;; Sentinel: scans without :source-idx (e.g.
                               ;; from AND-flattening sub-plans) keep their
                               ;; existing meta — the LEntityJoin then has
                               ;; no source-idx and lower.cljc treats it as
                               ;; "process last" via the JS-portable
                               ;; max-source-idx fallback there.
                               nil))]
               (cond
                 ;; Every scan optional — no scan may drive the group, so keep
                 ;; them standalone (see undrivable-keys). foldable-nots skips
                 ;; these keys, so anti-scans is empty here.
                 (contains? undrivable-keys gkey)
                 group-scans

                 (and (= 1 (count group-scans)) (empty? anti-scans))
                 ;; Single scan, no anti-merges → standalone LScan
                 [(first group-scans)]

                 :else
                 ;; Multi-scan group → LEntityJoin (only tag if we have a
                 ;; concrete index; an absent tag is handled by lower.cljc's
                 ;; default-to-end fallback)
                 [(cond-> (ir/->LEntityJoin e-var (vec group-scans) anti-scans all-vars source)
                    min-idx (vary-meta assoc :source-idx min-idx))]))))
          scan-groups)

         ;; Remaining NOTs (not folded into entity groups). Each LAntiJoin
         ;; inherits the source-idx from the not-entry (recorded during the
         ;; classified walk above).
         remaining-nots
         (into []
               (comp
                (remove #(contains? folded-not-clauses (:clause (:ci %))))
                (map (fn [not-entry]
                       (if-let [ir-node (:ir-node not-entry)]
                         ;; Already an IR node from AND flattening
                         ir-node
                         ;; Build LAntiJoin from clause-info
                         (let [{:keys [ci type source-idx]} not-entry]
                           (cond-> (ir/->LAntiJoin (:clause ci) (:sub-clauses ci) (:vars ci)
                                                   (when (= type :not-join) (set (:join-vars ci)))
                                                   type)
                             source-idx (vary-meta assoc :source-idx source-idx)))))))
               nots)

         ;; Assemble all nodes (UNORDERED — ordering is physical)
         all-nodes (-> (vec entity-nodes)
                       (into filters)
                       (into binds)
                       (into remaining-nots)
                       (into or-nodes)
                       (into rule-nodes)
                       (into passthrough-nodes)
                       (into and-nodes))]

     (ir/->LogicalPlan all-nodes bound-vars classified))))
