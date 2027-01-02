(ns datahike.test.query-differential-test
  "Seeded generative differential testing: the base (relational) engine is the
   semantic reference; every generated query must produce the SAME result (or
   the same raised/answered outcome) under the planner.

   Rationale: the planner re-implements semantics the base engine gets by
   construction, and every re-implementation site can drift — the nested-q
   scope leaks, the get-else source/default divergences and the silent-drop
   ordering bugs were all planner-vs-base divergences that no enumerated test
   shape covered. Enumerated shapes live in query-shape-corpus-test; this
   namespace explores the composition space around them.

   CI budget: a FIXED seed keeps this deterministic; 3000 cases run in ~23s
   (the JVM/db setup dominates — marginal cost is ~5ms per case). To fuzz
   more deeply out-of-band, raise the count locally, e.g.:
     DATAHIKE_DIFF_CASES=5000 clojure -M:test --focus datahike.test.query-differential-test
   A failure prints the offending query; with the fixed seed it reproduces
   deterministically, and test.check shrinks it to a minimal spec."
  (:require
   [clojure.test :refer [is deftest testing]]
   [clojure.walk]
   [clojure.test.check.clojure-test :refer [defspec]]
   [clojure.test.check.generators :as gen]
   [clojure.test.check.properties :as prop]
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.oracle :as o]
   [datahike.query :as q]))

(def num-cases
  ;; 3000: the fixed JVM/db setup dominates the cost (100 cases ≈ 8.7s,
  ;; 3000 ≈ 23s — ~5ms marginal per case once warm), and every distinct
  ;; divergence the 30k-seed hunts found surfaced within the first ~2600
  ;; seeds — 3000 encloses the observed discovery zone with margin.
  (or (some-> (System/getenv "DATAHIKE_DIFF_CASES") parse-long) 3000))

(def seed
  "Fixed, so that a run is repeatable. DATAHIKE_DIFF_SEED gives another one, or
   \"random\" for one per run, which is printed to repeat a failure with."
  (let [given (System/getenv "DATAHIKE_DIFF_SEED")]
    (if (= "random" given)
      (doto (System/currentTimeMillis)
        (->> (println "Generated queries: repeat this run with DATAHIKE_DIFF_SEED =")))
      (or (some-> given parse-long) 1721160000042))))

;; One shared db for all cases — content exercises card-one/card-many, refs,
;; missing attributes (for get-else), keyword values (for or-branches) and a
;; retraction (so history exists and index structure isn't pristine).
(defonce ^:private test-db
  (delay
    (let [cfg {:store {:backend :memory :id (random-uuid)}
               :schema-flexibility :write}]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (d/transact conn [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                          {:db/ident :nick :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                          {:db/ident :score :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                          {:db/ident :tag :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}
                          {:db/ident :friend :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                          ;; a SECOND ref relation, so a recursive rule's step can
                          ;; traverse something other than its base case's edge
                          {:db/ident :colleague :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                          ;; unique, so an :in binding can arrive as a LOOKUP REF
                          {:db/ident :uid :db/valueType :db.type/string
                           :db/unique :db.unique/identity :db/cardinality :db.cardinality/one}])
        (d/transact conn [{:db/id 17592186050100 :uid "u100" :name "alice" :nick "al" :score 10 :tag [:red :blue] :friend 17592186050101 :colleague 17592186050102}
                          {:db/id 17592186050101 :uid "u101" :name "bob" :score 20 :tag [:blue] :colleague 17592186050103}
                          {:db/id 17592186050102 :uid "u102" :name "carol" :nick "cc" :score 30 :friend 17592186050100}
                          {:db/id 17592186050103 :uid "u103" :name "dave" :tag [:red]}
                          {:db/id 17592186050104 :uid "u104" :name "eve" :score 20 :friend 17592186050103}
                          {:db/id 17592186050105 :uid "u105" :name "frank" :nick "f" :tag [:green :red] :score 5}])
        (d/transact conn [[:db/retract 17592186050101 :score 20]])
        (d/transact conn [[:db/add 17592186050101 :score 25]])
        (d/db conn)))))

;; ---------------------------------------------------------------------------
;; Query specs: independent generator choices assembled into an always-valid
;; query by a pure builder — inapplicable choices degrade gracefully instead
;; of producing unbound-var queries, so every case tests real behavior.

(defonce ^:private test-db2
  (delay
    (let [cfg {:store {:backend :memory :id (random-uuid)}
               :schema-flexibility :write}]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (d/transact conn [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                          {:db/ident :score :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])
        ;; overlapping entity ids with db1, PARTIAL coverage (103/104 absent)
        ;; and different values — cross-db joins must discriminate sources
        (d/transact conn [{:db/id 17592186050100 :name "alice-2" :score 1}
                          {:db/id 17592186050101 :name "bob-2"}
                          {:db/id 17592186050102 :name "carol-2" :score 3}
                          {:db/id 17592186050105 :name "frank-2" :score 5}])
        (d/db conn)))))

;; ---------------------------------------------------------------------------
;; Axis: THE DATA. The generator above varies the query's shape across ~20
;; dimensions, but every case used to run against one tidy dataset — values
;; well-typed, distinct, no duplicates. Whole families of bug hid there, because
;; the specializations classify their INPUT (a sampled row, a value's shape, a
;; column's type) and tidy input makes every classification look right.

(defonce ^:private test-db-dup
  ;; Heavy duplication. An aggregate reads the FIND PROJECTION, so duplicate
  ;; values are what distinguish `count`/`sum` over a deduplicated projection
  ;; from one over raw rows — a distinction invisible when every value differs.
  (delay
    (let [cfg {:store {:backend :memory :id (random-uuid)}
               :schema-flexibility :write}]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (d/transact conn [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                          {:db/ident :nick :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                          {:db/ident :score :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                          {:db/ident :tag :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}
                          {:db/ident :friend :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                          {:db/ident :colleague :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                          {:db/ident :uid :db/valueType :db.type/string
                           :db/unique :db.unique/identity :db/cardinality :db.cardinality/one}])
        ;; ACYCLIC on :friend, deliberately. A cycle here makes the reference
        ;; engine's mutual recursion run forever (see
        ;; query-rules-test/test-mutual-recursion-over-a-cycle), and a generator
        ;; must not contain a combination known to hang — that belongs in a
        ;; pinned test, not as a landmine every future run steps on.
        (d/transact conn [{:db/id 17592186050100 :uid "u100" :name "alice" :nick "dup" :score 20 :tag [:red :blue] :friend 17592186050101 :colleague 17592186050103}
                          {:db/id 17592186050101 :uid "u101" :name "alice" :nick "dup" :score 20 :tag [:blue] :friend 17592186050102 :colleague 17592186050104}
                          {:db/id 17592186050102 :uid "u102" :name "alice" :score 20 :tag [:red :blue]}
                          {:db/id 17592186050103 :uid "u103" :name "bob" :nick "dup" :score 5 :tag [:red]}
                          {:db/id 17592186050104 :uid "u104" :name "bob" :score 5 :tag [:red :blue] :friend 17592186050103}
                          {:db/id 17592186050105 :uid "u105" :name "bob" :nick "dup" :score 5}])
        (d/transact conn [[:db/retract 17592186050101 :score 20]])
        (d/transact conn [[:db/add 17592186050101 :score 20]])
        (d/db conn)))))

(defonce ^:private test-db-loose
  ;; `:schema-flexibility :read`: :score and :name are UNDECLARED, so one
  ;; attribute holds Long, Double and String values at once. Any code that types
  ;; a whole column from one sampled row is wrong here, and a fast path that
  ;; assumes numbers must decline rather than truncate. :uid stays unique so
  ;; lookup-ref bindings still mean something, and :friend stays a ref so the
  ;; recursive rules still traverse.
  (delay
    (let [cfg {:store {:backend :memory :id (random-uuid)}
               :schema-flexibility :read}]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (d/transact conn [{:db/ident :uid :db/valueType :db.type/string
                           :db/unique :db.unique/identity :db/cardinality :db.cardinality/one}
                          {:db/ident :friend :db/valueType :db.type/ref
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :colleague :db/valueType :db.type/ref
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :tag :db/valueType :db.type/keyword
                           :db/cardinality :db.cardinality/many}])
        (d/transact conn [{:db/id 17592186050100 :uid "u100" :name "alice" :nick "al" :score 10 :tag [:red :blue] :friend 17592186050101 :colleague 17592186050102}
                          {:db/id 17592186050101 :uid "u101" :name "bob" :score 2.5 :tag [:blue] :colleague 17592186050103}
                          {:db/id 17592186050102 :uid "u102" :name "carol" :nick "cc" :score "thirty" :friend 17592186050100}
                          {:db/id 17592186050103 :uid "u103" :name "dave" :score 7 :tag [:red]}
                          {:db/id 17592186050104 :uid "u104" :name 42 :score 7 :friend 17592186050103}
                          {:db/id 17592186050105 :uid "u105" :name "frank" :nick "f" :tag [:green :red] :score 5}])
        (d/transact conn [[:db/retract 17592186050103 :score 7]])
        (d/transact conn [[:db/add 17592186050103 :score 7.5]])
        (d/db conn)))))

(defn- dataset-db [dataset]
  (case dataset
    :dup @test-db-dup
    :loose @test-db-loose
    @test-db))

(def ^:private rule-sets
  {:plain     '[[(named ?e ?n) [?e :name ?n]]]
   :fn-body   '[[(upper-name ?e ?ru) [?e :name ?rn] [(clojure.string/upper-case ?rn) ?ru]]]
   :recursive '[[(reach ?a ?b) [?a :friend ?b]]
                [(reach ?a ?b) [?a :friend ?x] (reach ?x ?b)]]
   :mutual    '[[(ehop ?a ?b) [?a :friend ?b]]
                [(ehop ?a ?b) [?a :friend ?x] (ohop ?x ?b)]
                [(ohop ?a ?b) [?a :friend ?x] (ehop ?x ?b)]]
   :with-not  '[[(unred ?e) [?e :name ?rn] (not [?e :tag :red])]]
   ;; Axis: RULE SHAPE. The five sets above are all closures of the SAME
   ;; relation their base case walks, which is the one shape the recursive fast
   ;; paths assume. The three below break that assumption in the three ways that
   ;; matter, and each has already been a wrong answer:
   ;;   - the step traverses a DIFFERENT relation than the base case;
   ;;   - the step is a SUBSET of it (filtered traversal);
   ;;   - the recursion is right-linear rather than left-linear.
   :rec-changes-edge '[[(xreach ?a ?b) [?a :friend ?b]]
                       [(xreach ?a ?b) [?a :colleague ?x] (xreach ?x ?b)]]
   :rec-filtered     '[[(freach ?a ?b) [?a :friend ?b]]
                       [(freach ?a ?b) [?a :friend ?x] [?x :tag :blue] (freach ?x ?b)]]
   :rec-right        '[[(rreach ?a ?b) [?a :friend ?b]]
                       [(rreach ?a ?b) (rreach ?a ?x) [?x :friend ?b]]]})

(def ^:private rule-clause
  {:plain     '(named ?e ?rn2)
   :fn-body   '(upper-name ?e ?ru)
   :recursive '(reach ?e ?r)
   :mutual    '(ehop ?e ?r)
   :with-not  '(unred ?e)
   :rec-changes-edge '(xreach ?e ?r)
   :rec-filtered     '(freach ?e ?r)
   :rec-right        '(rreach ?e ?r)})

(def ^:private gen-spec
  (gen/hash-map
   :score?    gen/boolean                                    ;; add [?e :score ?s]
   :tag?      gen/boolean                                    ;; add [?e :tag ?t]
   :friend?   gen/boolean                                    ;; add [?e :friend ?f] [?f :name ?fn]
   ;; 0-3 stacked modifiers — combinations are where ordering/pipeline
   ;; interactions live (a single-modifier grammar found three bugs; the
   ;; composition space is the next stratum)
   :modifiers (gen/vector-distinct
               (gen/elements [:pred-lt :pred-gt :fn-upper :fn-chain
                              :get-else :get-else-long :missing-nick
                              :not-tag :not-join-nick :or-tag :or-and
                              :pred-two-vars
                              ;; A predicate on the CONSUMER group's value var
                              ;; (?fn, from the friend join). Every other
                              ;; predicate here sits on ?s or ?n, i.e. on the
                              ;; PRODUCER — and the two are not interchangeable:
                              ;; a consumer-side predicate is attached to the
                              ;; consumer group, which makes it emit wide tuples
                              ;; while leaving has-post-ops? false, the exact
                              ;; combination under which the fused path skipped
                              ;; its projection and returned raw wide tuples.
                              :pred-consumer])
               {:min-elements 0 :max-elements 3})
   :pred-const (gen/choose -5 40)
   ;; deterministic clause permutation — both engines must tolerate ANY
   ;; user-written clause order
   :shuffle-seed (gen/choose 0 1000)
   :shuffle?  gen/boolean
   :temporal  (gen/frequency [[6 (gen/return :none)]
                              [1 (gen/return :as-of)]
                              ;; views that leave something out
                              [1 (gen/return :as-of-earlier)]
                              [1 (gen/return :since)]
                              [1 (gen/return :history)]])
   :in-coll?  gen/boolean                                    ;; bind ?e via :in [?e ...]
   ;; ---------------------------------------------------------------------
   ;; :in binding SHAPES. The generator used to bind only `[?e ...]`, `%`
   ;; and `$2`, which left the whole scalar-const dimension ungenerated —
   ;; and a scalar :in is folded into the clauses before planning, so it is
   ;; the input that makes the planner and the base engine see different
   ;; clause text. Every divergence in the #901 family needed one.
   ;; ---------------------------------------------------------------------
   ;; scalar :in for a value var — :unused binds a var no clause mentions,
   ;; the shape that proves a post-fold decision cannot be cached safely
   :in-scalar (gen/elements [:none :none :tag :score :name :unused])
   :in-tuple?  gen/boolean                                   ;; bind [?t ?s] as a tuple
   :in-rel?    gen/boolean                                   ;; bind [[?t]] as a relation
   :in-lookup? gen/boolean                                   ;; bind ?e from a lookup ref
   ;; a rule called with a GROUND argument: :in-arg drives magic-set demand
   ;; from the input side, :out-arg from the output side (opposite seeding)
   :rule-ground (gen/elements [:none :none :in-arg :out-arg])
   ;; result-shaping options. No :limit/:offset: with ties in the sort key
   ;; the row SET at a cut-off is genuinely ambiguous, so a disagreement
   ;; there would not be a bug. :order-by is compared as a multiset for the
   ;; same reason — it still catches wrong or missing rows.
   :result-mod (gen/elements [:none :none :with :order-by])
   ;; rules: a rule clause added to the body, rule set passed via :in %
   :rules     (gen/frequency [[5 (gen/return :none)]
                              [1 (gen/return :plain)]
                              [1 (gen/return :fn-body)]
                              [1 (gen/return :recursive)]
                              [1 (gen/return :mutual)]
                              [1 (gen/return :with-not)]
                              [1 (gen/return :rec-changes-edge)]
                              [1 (gen/return :rec-filtered)]])
   ;; :rec-right is DEFINED above but deliberately not generated: the reference
   ;; engine does not terminate on a rule whose body leads with the recursive
   ;; call, so it cannot serve as the oracle for that shape. Pinned instead in
   ;; query-rules-test/test-right-recursive-rule — a generator must not contain
   ;; a combination known to hang.
   ;; multi-source: a $2 clause joining ?e across databases
   :multi     (gen/frequency [[4 (gen/return :none)]
                              [1 (gen/return :join-name)]
                              [1 (gen/return :join-score)]])
   :use2?     gen/boolean                                    ;; prefer a $2/rule var as primary
   ;; :consumer-only projects ONLY the friend-join group's var (?fn): with a
   ;; predicate on ?s that leaves the producer group with an attached pred and
   ;; zero find-vars — the collect-only producer shape whose hoisted-predicate
   ;; slot mis-wiring #887 fixed. No other find variant can produce it, because
   ;; whenever ?s exists it dominates `primary`.
   :find      (gen/elements [:e :e+primary :e+modifier :primary+modifier
                             :coll-primary :agg-count :agg-min :agg-count-primary
                             :consumer-only :consumer-pair
                             ;; Axis: THE AGGREGATE. Only `count` and `min` were
                             ;; generated — the two type-PRESERVING ones, which
                             ;; is why the population-vs-sample variance split
                             ;; and the median's type both went unnoticed.
                             :agg-avg :agg-variance :agg-stddev :agg-median
                             :agg-sum :agg-count-distinct :agg-min-n
                             :agg-avg-grouped :agg-median-grouped])
   ;; Axis: THE DATA — see the dataset defs above.
   :dataset   (gen/frequency [[3 (gen/return :tidy)]
                              [2 (gen/return :dup)]
                              [2 (gen/return :loose)]])
   ;; ---------------------------------------------------------------------
   ;; Axis: OUTPUT-VAR REBINDING. A function/get-else clause writes its result
   ;; into a variable a PRECEDING pattern already bound, e.g.
   ;;   [?e :name ?n] [(clojure.string/upper-case ?n) ?n]
   ;; which asks for the entities whose name is already upper-case. Datomic
   ;; unifies here, as datahike itself does for repeated vars inside one clause
   ;; (#912/#913); overwriting instead asserts a fact the database does not
   ;; contain. Measured on this axis alone: 47% of cases answer wrongly and 19%
   ;; are wrong on BOTH engines, i.e. structurally invisible to base-vs-planner
   ;; comparison — which is exactly why the axis never existed and the bug
   ;; survived. It needs the oracle to be visible at all.
   :rebind?   (gen/frequency [[3 (gen/return false)] [1 (gen/return true)]])
   ;; ---------------------------------------------------------------------
   ;; Axis: FIND-VECTOR ORDER, varied INDEPENDENTLY of clause order. The
   ;; generator has always permuted :where clauses, but derived the :find
   ;; vector from them, so `[:find ?e ?v]` and `[:find ?v ?e]` over identical
   ;; clauses were never both generated. The fused multi-group projection is
   ;; sensitive to precisely that: with >=2 entity groups and a post-op it
   ;; emits the columns in set-iteration order rather than :find order.
   :find-perm? gen/boolean
   ;; ---------------------------------------------------------------------
   ;; Axis: VARIABLE NAMES. Alpha-renaming cannot change a query's meaning,
   ;; so an engine whose answer depends on it is wrong by construction — and
   ;; the fused path DID depend on it: a group emits its wide tuple as
   ;; `(vec :output-vars)`, i.e. in SET-ITERATION order, which is a function
   ;; of the variable symbols' hashes. `#{?e ?en}` iterates as [?en ?e] while
   ;; the alpha-equivalent `#{?f ?fn}` iterates as [?f ?fn]. With fixed names
   ;; the corpus therefore could not see the missing projection at ANY case
   ;; count — it was deterministically invisible, not merely unlikely.
   ;; Renaming is injective (a constant prefix on every var), so distinct
   ;; variables stay distinct and the meaning is untouched.
   :var-rename (gen/elements [:none :none :prefix-z :prefix-q9 :suffix-1])))

(def ^:private rule-out-vars
  "The var each rule clause BINDS — nil for the unary rule, which binds none.
   Grounding that argument removes the var from the query, so `primary` must
   not pick it."
  {:plain '?rn2 :fn-body '?ru :recursive '?r :mutual '?r :with-not nil
   :rec-changes-edge '?r :rec-filtered '?r :rec-right '?r})

(defn- ground-rule-clause
  "Rewrite a rule call to ground one argument. :out-arg grounds the rule's
   output — the direction that seeds magic-set demand from the wrong side —
   and :in-arg grounds its input. The unary rule has no output to ground."
  [clause rules ground]
  (let [args (vec (rest clause))]
    (case ground
      :none clause
      :in-arg (apply list (first clause) 17592186050100 (rest args))
      :out-arg (if (or (nil? (get rule-out-vars rules)) (< (count args) 2))
                 clause
                 (apply list (first clause) (first args)
                        (case rules
                          :plain ["alice"]
                          :fn-body ["ALICE"]
                          [17592186050103]))))))

(defn- build-query
  "Assemble a valid query + extra args from a spec.
   Returns [query args opts], where opts is the map-form extras (:order-by)."
  [{:keys [score? tag? friend? modifiers pred-const shuffle-seed shuffle?
           in-coll? rules multi use2? find
           in-scalar in-tuple? in-rel? in-lookup? rule-ground result-mod
           rebind? find-perm?]}]
  (let [;; :recursive/:mutual rule clauses walk :friend — force the pattern in
        friend? (or friend? (#{:recursive :mutual :rec-changes-edge
                               :rec-filtered :rec-right} rules))
        rule-ground (if (= :none rules) :none rule-ground)
        rule-cl (when (not= :none rules)
                  (ground-rule-clause (get rule-clause rules) rules rule-ground))
        ;; grounding the output removes that var from the query
        rule-var (when (and (not= :none rules)
                            (not= rule-cl (get rule-clause rules))
                            (= :out-arg rule-ground))
                   ::grounded)
        rule-out (when (and (not= :none rules) (nil? rule-var))
                   (get rule-out-vars rules))
        patterns (cond-> '[[?e :name ?n]]
                   score? (conj '[?e :score ?s])
                   tag? (conj '[?e :tag ?t])
                   friend? (conj '[?e :friend ?f] '[?f :name ?fn])
                   (not= :none rules) (conj rule-cl)
                   (= :join-name multi) (conj '[$2 ?e :name ?n2])
                   (= :join-score multi) (conj '[$2 ?e :score ?s2]))
        ;; modifiers that need ?s degrade when score? is absent
        modifiers (mapv (fn [m]
                          (cond
                            (and (#{:pred-lt :pred-gt :pred-two-vars} m) (not score?)) :fn-upper
                            ;; ?fn only exists when the friend join is present
                            (and (= :pred-consumer m) (not friend?)) :fn-upper
                            :else m))
                        (distinct modifiers))
        mod->clauses
        (fn [m]
          (case m
            :pred-lt       [[[(list '< '?s pred-const)]] nil]
            :pred-gt       [[[(list '> '?s pred-const)]] nil]
            :pred-two-vars [['[(< ?s 100)] '[(not= ?s 11)]] nil]
            :pred-consumer [['[(not= ?fn "zzz")]] nil]
            ;; With :rebind?, the output var is `?n` — already bound by the
            ;; always-present [?e :name ?n]. The clause then CONSTRAINS rather
            ;; than binds: `[(upper-case ?n) ?n]` selects the already-upper-case
            ;; names (none, in these datasets), and `[(get-else $ ?e :nick _) ?n]`
            ;; selects the entities whose nick equals their name. An engine that
            ;; overwrites instead answers with every row, which is the divergence
            ;; this axis exists to expose.
            :fn-upper      [(if rebind?
                              ['[(clojure.string/upper-case ?n) ?n]]
                              ['[(clojure.string/upper-case ?n) ?u]])
                            (if rebind? '?n '?u)]
            :fn-chain      [['[(clojure.string/upper-case ?n) ?u]
                             (if rebind?
                               '[(clojure.string/lower-case ?u) ?n]
                               '[(clojure.string/lower-case ?u) ?l])]
                            (if rebind? '?n '?l)]
            :get-else      [(if rebind?
                              ['[(get-else $ ?e :nick "none") ?n]]
                              ['[(get-else $ ?e :nick "none") ?v]])
                            (if rebind? '?n '?v)]
            :get-else-long [['[(get-else $ ?e :score 0) ?gs]] '?gs]
            :missing-nick  [['[(missing? $ ?e :nick)]] nil]
            :not-tag       [['(not [?e :tag :red])] nil]
            :not-join-nick [['(not-join [?e] [?e :nick _])] nil]
            :or-tag        [['(or [?e :tag :red] [?e :tag :blue])] nil]
            :or-and        [['(or (and [?e :tag :red] [?e :score ?s2])
                                  [?e :nick "al"])] nil]))
        expanded (mapv mod->clauses modifiers)
        mod-clauses (into [] (mapcat first) expanded)
        mod-var (some second expanded)
        clauses (into patterns mod-clauses)
        clauses (if shuffle?
                  ;; seeded deterministic permutation
                  (let [rng (java.util.Random. (long shuffle-seed))
                        idxs (loop [order (vec (range (count clauses))) i (dec (count clauses))]
                               (if (pos? i)
                                 (let [j (.nextInt rng (inc i))]
                                   (recur (assoc order i (order j) j (order i)) (dec i)))
                                 order))]
                    (mapv clauses idxs))
                  clauses)
        primary (cond
                  (and use2? (= :join-name multi)) '?n2
                  (and use2? (= :join-score multi)) '?s2
                  (and use2? rule-out) rule-out
                  score? '?s tag? '?t friend? '?fn :else '?n)
        find-part (case find
                    :e ['?e]
                    :e+primary (vec (distinct ['?e primary]))
                    :e+modifier (vec (distinct ['?e (or mod-var primary)]))
                    :primary+modifier (vec (distinct [primary (or mod-var '?n)]))
                    :coll-primary [[primary '...]]
                    :agg-count [(list 'count '?e)]
                    :agg-min ['?e (list 'min (if score? '?s '?n))]
                    :agg-count-primary [primary (list 'count '?e)]
                    ;; only the consumer group's var; degrades to [?n] without
                    ;; the friend join (single group — no producer/consumer split)
                    :consumer-only [(if friend? '?fn '?n)]
                    ;; BOTH vars of the consumer group, entity var first. The
                    ;; consumer emits its own wide tuple as a `vec` of its
                    ;; :output-vars SET, so this is the projection that has to
                    ;; reorder columns — and with only one consumer var
                    ;; projected (:consumer-only) a wrong layout is invisible,
                    ;; because a 1-tuple cannot be permuted.
                    :consumer-pair (if friend? '[?f ?fn] ['?e '?n])
                    ;; the value aggregates need a numeric-ish column; without
                    ;; :score they degrade to counting rather than build a query
                    ;; whose divergence would only be about the wrong column
                    :agg-avg (if score? [(list 'avg '?s)] [(list 'count '?e)])
                    :agg-variance (if score? [(list 'variance '?s)] [(list 'count '?e)])
                    :agg-stddev (if score? [(list 'stddev '?s)] [(list 'count '?e)])
                    :agg-median (if score? [(list 'median '?s)] [(list 'count '?e)])
                    :agg-sum (if score? [(list 'sum '?s)] [(list 'count '?e)])
                    :agg-count-distinct [(list 'count-distinct (if score? '?s '?n))]
                    ;; min/max with a COUNT argument returns a collection, a
                    ;; different contract from scalar min/max
                    :agg-min-n [(list 'min 2 (if score? '?s '?n))]
                    :agg-avg-grouped (if score?
                                       (vec (distinct [primary (list 'avg '?s)]))
                                       [primary (list 'count '?e)])
                    :agg-median-grouped (if score?
                                          (vec (distinct [primary (list 'median '?s)]))
                                          [primary (list 'count '?e)]))
        ;; ?e comes from a collection OR a lookup ref, never both
        e-binding (cond in-coll? ['[?e ...] [17592186050100 17592186050101 17592186050102 17592186050103 17592186050104 17592186050105]]
                        in-lookup? ['?e [:uid "u100"]])
        ;; A scalar wins over the tuple/relation shapes for the same vars, so
        ;; no var is ever bound twice.
        scalar-binding (case in-scalar
                         :tag ['?t :red]
                         :score ['?s 20]
                         :name ['?n "alice"]
                         :unused ['?unused 42]
                         nil)
        tuple-binding (when (and in-tuple? (= :none in-scalar))
                        ['[?t ?s] [:red 20]])
        rel-binding (when (and in-rel? (= :none in-scalar) (not in-tuple?))
                      ['[[?t]] [[:red] [:blue]]])
        ;; :in and args are assembled from ONE ordered list of pairs, so the
        ;; two can never drift out of correspondence.
        bindings (cond-> []
                   (not= :none multi) (conj ['$2 ::db2])
                   (not= :none rules) (conj ['% (get rule-sets rules)])
                   e-binding (conj e-binding)
                   scalar-binding (conj scalar-binding)
                   tuple-binding (conj tuple-binding)
                   rel-binding (conj rel-binding))
        in-part (when (seq bindings)
                  (into '[$] (map first) bindings))
        args (mapv second bindings)
        ;; :with needs plain-var find shapes; :order-by needs a symbol as the
        ;; first find element. Both degrade to :none rather than build an
        ;; invalid query.
        with-part (when (and (= :with result-mod) (#{:e :e+primary} find))
                    '[?n])
        ;; Vary :find ORDER independently of clause order. Reversal is enough to
        ;; separate [E V] from [V E], which is the axis the fused multi-group
        ;; projection is sensitive to, and it stays deterministic under the
        ;; fixed seed. Applied before :with/:order-by derive from find-part, so
        ;; those stay consistent with whatever order we ended up with.
        find-part (if (and find-perm? (> (count find-part) 1))
                    (vec (reverse find-part))
                    find-part)
        order-by (when (and (= :order-by result-mod) (symbol? (first find-part)))
                   [(first find-part) :asc])]
    [(vec (concat [:find] find-part
                  (when with-part (cons :with with-part))
                  (when in-part (cons :in in-part))
                  [:where] clauses))
     args
     (cond-> {} order-by (assoc :order-by order-by))]))

(defn- rename-vars
  "Alpha-rename every query variable. Injective, so the query's meaning is
   unchanged and any answer difference is a bug — see the :var-rename axis."
  [form style]
  (if (= :none style)
    form
    (let [ren (fn [sym]
                (let [n (name sym)]
                  (case style
                    :prefix-z  (symbol (str "?z" (subs n 1)))
                    :prefix-q9 (symbol (str "?q9" (subs n 1)))
                    :suffix-1  (symbol (str n "_1")))))]
      (clojure.walk/postwalk
       (fn [x] (if (and (symbol? x) (= \? (first (name x))) (> (count (name x)) 1))
                 (ren x)
                 x))
       form))))

(defn- normalize
  "Order-insensitive, duplicate-preserving comparison form: collection finds
   ([?x ...]) and aggregate rels may come back in engine-specific order.
   Engines also add up doubles in different orders, so the last digits don't count."
  [r]
  (let [rounded (fn [x]
                  (if (and (double? x) (Double/isFinite x))
                    (.doubleValue (.round (bigdec x) (java.math.MathContext. 12)))
                    x))
        row (fn [t] (if (sequential? t) (mapv rounded t) (rounded t)))]
    (cond
      (set? r) (into #{} (map row) r)
      (sequential? r) (frequencies (map row r))
      :else (rounded r))))

(def ^:private case-timeout-ms
  "Per-engine wall clock for one generated case. Generated cases are tiny — the
   whole dataset is six entities — so anything this slow is not slow, it is
   stuck, and a divergence must be REPORTED rather than hanging the run. The
   first widened-axis run found exactly that: the reference engine does not
   terminate on mutual recursion over a cyclic :friend graph, which no tidy
   (acyclic) dataset could surface."
  (or (some-> (System/getenv "DATAHIKE_DIFF_CASE_TIMEOUT_MS") parse-long) 5000))

(defn- run-engine
  ([disable? query db args opts]
   (let [thunk (fn []
                 (try
                   (with-bindings {#'q/*disable-planner* disable?}
                     (let [args' (into [db] (map (fn [a] (if (= ::db2 a) @test-db2 a))) args)]
                       (normalize
                        (if (seq opts)
                         ;; map form — the only way to pass :order-by
                          (d/q (assoc opts :query query :args args'))
                          (apply d/q query args')))))
                   (catch Exception _ ::raised)))
         fut (future (thunk))
         r (deref fut case-timeout-ms ::timeout)]
     (when (= r ::timeout)
      ;; The thread is CPU-bound and will not observe an interrupt, but the run
      ;; must proceed; the case is already reported as a divergence.
       (future-cancel fut))
     r)))

(defn- wrap-db [db temporal]
  (case temporal
    :none db
    :as-of (d/as-of db (:max-tx db))
    :as-of-earlier (d/as-of db (dec (:max-tx db)))
    :since (d/since db (dec (:max-tx db)))
    :history (d/history db)))

;; ---------------------------------------------------------------------------
;; Third engine: the naive oracle (datahike.oracle)
;;
;; base-vs-planner has a structural blind spot — when both engines share a
;; wrong assumption they AGREE, and this spec passes. Measured on one extra
;; generator axis (rebinding a function output to an already-bound var): 47% of
;; cases wrong, and 19% wrong in a way NO two-engine comparison can see. The
;; oracle is a third implementation written for obviousness, so it breaks the
;; tie. It costs ~1.1 ms/case against the planner's ~7.8, i.e. it is the
;; cheapest of the three.

(def ^:private oracle-mode
  "strict — an oracle disagreement fails the build (the goal state).
   report — collect and print disagreements without failing. Use while a known
            shared-wrong class is still being fixed, so the axis stays covered
            instead of being switched off and forgotten.
   off    — skip the oracle entirely."
  (or (System/getenv "DATAHIKE_ORACLE") "strict"))

(def ^:private oracle-reports (atom []))

(def ^:private oracle-stats
  "How many generated cases the oracle actually compared, vs skipped as a shape
   it does not cover. An oracle that skips everything reports no disagreements,
   which reads exactly like a clean sweep — so this is asserted, not logged."
  (atom {:checked 0 :skipped 0}))

(defn- run-oracle [query db args]
  (let [thunk (fn []
                (try
                  (let [args' (into [db] (map (fn [a] (if (= ::db2 a) @test-db2 a))) args)]
                    (normalize (apply o/q query args')))
                  (catch clojure.lang.ExceptionInfo e
                    ;; A shape the oracle does not cover is a SKIP, never a
                    ;; mismatch — otherwise its gaps would masquerade as bugs.
                    (if (:oracle/unsupported (ex-data e)) ::unsupported ::raised))
                  (catch Exception _ ::raised)))
        fut (future (thunk))
        r (deref fut case-timeout-ms ::timeout)]
    (when (= r ::timeout) (future-cancel fut))
    r))

(def ^:private known-shared-wrong
  "Classes where BOTH engines are known to answer wrongly, so the oracle
   disagreeing is expected until the class is fixed.

   This is an ALLOWLIST, not a mute switch: a disagreement outside these
   classes still fails the build immediately, and `known-shared-wrong-is-still-
   needed` fails when an entry stops matching — so the change that fixes a
   class is forced to delete its entry rather than leave it accumulating."
  ;; An entry may excuse ONLY the failure KIND it declares. That restriction is
  ;; not decoration: the previous entry matched the whole rebind axis with no
  ;; kind, and while it sat here it swallowed 5 SILENT wrong answers on
  ;; history/as-of that the corpus had genuinely found. A coarse entry is a hole
  ;; the size of its matcher. With `:kind :raise`, a divergence on this axis
  ;; where the planner RAISES is excused, and one where it quietly answers
  ;; differently still fails the build.
  ;; EMPTY since scalar :in values stay bindings: the one class listed here,
  ;; a constant folded into a function's output binding position, existed only
  ;; because the value was written into the clause. See the canary below, which
  ;; now asserts the law instead.
  [])

(def ^:private oracle-known (atom {}))

(defn- rounded
  "`answer` with doubles to 12 digits. The oracle sums and divides naively, so an
   average of it may miss the last digit that the engines have right."
  [answer]
  (clojure.walk/postwalk
   (fn [x]
     (if (and (double? x) (not (Double/isNaN x)) (not (Double/isInfinite x)))
       (.doubleValue (.round (bigdec x) (java.math.MathContext. 12)))
       x))
   answer))

(defn- check-oracle!
  "Compare the oracle against the engines' agreed answer. Returns true unless
   strict mode has found a real disagreement."
  [query args opts spec base planner oracle]
  (if (or (#{::unsupported ::timeout} oracle)
          ;; opts carries :order-by/:limit/:offset, which the oracle declines
          (seq opts)
          ;; when the engines already disagree, that failure is reported above
          ;; and is the one to fix first
          (not= base planner))
    (do (swap! oracle-stats update :skipped inc) true)
    (let [_ (swap! oracle-stats update :checked inc)
          agree? (or (= base oracle) (= (rounded base) (rounded oracle)))
          ;; `:kind` restricts what an allowlist entry is allowed to excuse. An
          ;; entry that documents a RAISE cannot also explain a wrong shared
          ;; ANSWER: here both engines returned values and agreed, so the
          ;; entry's stated failure mode did not occur and it must not silence
          ;; this. Honouring `:match?` alone would let one narrow entry blanket
          ;; every oracle disagreement its spec predicate happens to cover.
          known (when-not agree?
                  (first (filter (fn [e] (and (not= :raise (:kind e))
                                              ((:match? e) spec query)))
                                 known-shared-wrong)))]
      (when-not agree?
        (swap! oracle-reports conj
               {:query query :args args :spec (select-keys spec [:dataset :temporal])
                :engines base :oracle oracle :known (:id known)
                ;; the verdict that matters: both engines agree AND are wrong
                :verdict (if known :known-shared-wrong :oracle-vs-both)}))
      (when known (swap! oracle-known update (:id known) (fnil inc 0)))
      (if (and known (not agree?))
        true
        (if (= "strict" oracle-mode)
          (do (is agree?
                  (str "both engines agree but the oracle disagrees — a shared "
                       "wrong assumption is invisible to differential testing\n"
                       "  query:   " (pr-str query) "\n"
                       "  args:    " (pr-str args) "\n"
                       "  engines: " (pr-str base) "\n"
                       "  oracle:  " (pr-str oracle)))
              agree?)
          true)))))

(defspec base-and-planner-agree-on-generated-queries
  {:num-tests num-cases :seed seed}
  (prop/for-all [spec gen-spec]
                (let [;; The since view has no :uid, so a lookup ref names nothing:
                      ;; both engines raise, where the oracle finds no rows.
                      spec (cond-> spec (= :since (:temporal spec)) (assoc :in-lookup? false))
                      [query0 args opts0] (build-query spec)
                      ;; The two axes must not overlap. Rebinding is a KNOWN
                      ;; broken class whose wrong answer is itself hash-order
                      ;; dependent (an overwrite's winner depends on var order),
                      ;; so a renamed rebind case fails the metamorphic property
                      ;; for a reason we have already catalogued — and would
                      ;; mask every OTHER renaming bug in those shapes. Keep
                      ;; renaming for the shapes whose answers are meant to be
                      ;; stable; rebinding is still covered on its own.
                      rename-style (if (:rebind? spec) :none (:var-rename spec))
                      query (rename-vars query0 rename-style)
                      opts (rename-vars opts0 rename-style)
                      db (wrap-db (dataset-db (:dataset spec)) (:temporal spec))
                      base (run-engine true query db args opts)
                      planner (run-engine false query db args opts)
                      oracle (when (not= "off" oracle-mode)
                               (run-oracle query db args))
                      ;; The rebind axis violates ONE law (an output binding
                      ;; whose target is already bound must unify) and that law
                      ;; is broken in two directions at once: the planner
                      ;; ignores the obligation while the base engine
                      ;; overwrites it, so the SAME class shows up here as a
                      ;; planner-vs-base divergence and, where both overwrite,
                      ;; as an oracle-vs-both one. Both are allowlisted
                      ;; together and both disappear with the same fix — see
                      ;; known-shared-wrong.
                      ;; METAMORPHIC: alpha-renaming cannot change an answer.
                      ;; Asserted for every renamed case rather than hoping the
                      ;; rare shape/name combination is drawn — the fused path's
                      ;; wide tuple is `(vec :output-vars)`, i.e. set-iteration
                      ;; order, so renaming-sensitivity is a whole BUG CLASS and
                      ;; not one query. One extra planner run on the renamed
                      ;; fraction buys coverage no case count could.
                      orig-planner (when (not= :none rename-style)
                                     (run-engine false query0 db args opts0))
                      ;; Keyed on the SPEC, not on the divergence: the class
                      ;; shows up three ways — planner-vs-base, oracle-vs-both,
                      ;; and (because an overwrite's outcome depends on var hash
                      ;; order) alpha-renaming — and all three are the same bug.
                      known-class (first (filter (fn [e] ((:match? e) spec query))
                                                 known-shared-wrong))
                      diverged? (or (not= base planner)
                                    (and orig-planner (not= orig-planner planner)))
                      ;; …and only when the failure is the KIND the entry declares.
                      raised? (= ::raised planner)
                      known-rebind? (boolean (and known-class diverged?
                                                  (case (:kind known-class)
                                                    :raise raised?
                                                    true)))]
                  (when known-rebind?
                    (swap! oracle-known update (:id known-class) (fnil inc 0)))
                  (when orig-planner
                    (is (= orig-planner planner)
                        (str "alpha-renaming changed the planner's answer — "
                             "the query means the same thing with either set of "
                             "variable names\n"
                             "  original: " (pr-str query0) "\n"
                             "  renamed:  " (pr-str query) "\n"
                             "  original answer: " (pr-str orig-planner) "\n"
                             "  renamed answer:  " (pr-str planner))))
                  (if known-rebind?
                    true
                    (do
                      (is (= base planner)
                          (str "engines diverge on " (pr-str query)
                               " args " (pr-str args) " opts " (pr-str opts)
                               " temporal " (:temporal spec)
                               " dataset " (:dataset spec)
                               "\n  base:    " (pr-str base)
                               "\n  planner: " (pr-str planner)))
                      (and (= base planner)
                           (or (nil? oracle)
                               (check-oracle! query args opts spec base planner oracle))))))))

(deftest oracle-coverage-is-not-silent
  (testing "the oracle actually compares — a skip-everything oracle reports no
            disagreements, which is indistinguishable from a clean sweep"
    ;; SELF-CONTAINED on purpose. This used to assert on the counter the
    ;; generative spec fills in, which made it depend on TEST ORDER: locally I
    ;; always passed --no-randomize and it passed, while CI randomizes and ran
    ;; this before the spec, so `checked` was 0 and the run went red. An
    ;; order-dependent assertion is a coin flip, not a check.
    ;;
    ;; It now runs its own fixed cases, so it answers exactly one question:
    ;; is the third engine wired up and able to compare? Corpus coverage is
    ;; reported separately in target/oracle-stats.edn, which is data rather
    ;; than an assertion and cannot fail spuriously.
    (if (= "off" oracle-mode)
      (is (= "off" oracle-mode) "oracle disabled by DATAHIKE_ORACLE=off")
      (let [db @test-db
            cases '[[:find ?e ?n :where [?e :name ?n]]
                    [:find ?e :where [?e :score ?s] [(> ?s 15)]]
                    [:find ?n ?v :where [?e :name ?n] [(get-else $ ?e :nick "none") ?v]]]
            compared (reduce
                      (fn [n query]
                        (let [base (run-engine true query db [] nil)
                              oracle (run-oracle query db [])]
                          (if (#{::unsupported ::timeout ::raised} oracle)
                            n
                            (do (is (= base oracle)
                                    (str "oracle disagrees with the base engine on a "
                                         "shape it claims to support: " (pr-str query)))
                                (inc n)))))
                      0 cases)]
        (is (pos? compared)
            (str "the oracle supported none of " (count cases) " basic shapes — "
                 "it is wired in but decorative"))))))

(deftest known-shared-wrong-is-still-needed
  (testing "every allowlisted both-engines-wrong class still reproduces"
    ;; An allowlist that outlives its bug is worse than no allowlist: it keeps a
    ;; whole class of divergence permanently unreported. So a class that has
    ;; stopped diverging FAILS here, and the fix is to delete the entry.
    ;;
    ;; Checked with a DETERMINISTIC canary rather than by counting hits in the
    ;; generated corpus. The counting version passed locally and failed on CI:
    ;; a generated case that would have diverged can instead hit the per-case
    ;; timeout on a slower machine, so "no hits" meant "too slow" as often as
    ;; "fixed". A canary is a fixed query with a fixed answer — it cannot be
    ;; timed out into a false verdict.
    (let [cfg {:store {:backend :memory :id (random-uuid)}
               :schema-flexibility :write}
          _ (d/create-database cfg)
          conn (d/connect cfg)
          _ (d/transact conn [{:db/ident :name :db/valueType :db.type/string
                               :db/cardinality :db.cardinality/one}
                              {:db/ident :nick :db/valueType :db.type/string
                               :db/cardinality :db.cardinality/one}])
          _ (d/transact conn [{:db/id 17592186050001 :name "alice" :nick "al"}])
          db (d/db conn)
          ;; The canary must reproduce the class that is STILL listed: a
          ;; function output written into a variable bound by a scalar :in.
          ;; Const-folding substitutes the constant into the binding position,
          ;; so the planner raises while the base engine answers.
          canary '[:find ?e :in $ ?n :where
                   [?e :name ?n] [(clojure.string/upper-case ?n) ?n]]
          answer (try
                   (binding [q/*disable-planner* false q/*query-result-cache?* false]
                     (set (d/q canary db "alice")))
                   (catch Exception _ ::raised))]
      (if-let [entry (first known-shared-wrong)]
        ;; Something is listed: the canary must still reproduce, or the entry is
        ;; stale and is silencing a class that now works.
        (is (= ::raised answer)
            (str "the canary for known-wrong class " (:id entry) " now answers "
                 (pr-str answer) " instead of raising — DELETE the entry from "
                 "known-shared-wrong so the class is enforced again. Context: "
                 (:why entry)))
        ;; Nothing is listed, which is the goal state. Assert the law the empty
        ;; list is claiming: the canary selects only entities whose nick equals
        ;; their name, and alice's does not. This keeps the test meaningful with
        ;; an empty allowlist — a `doseq` over nothing asserts nothing, and a
        ;; test that cannot fail is the exact silence this file exists to remove.
        (is (empty? answer)
            (str "known-shared-wrong is empty, so the binding-seam law is "
                 "claimed to hold everywhere — but the canary still answers "
                 (pr-str answer)
                 ". Either re-list the class or fix the regression."))))))

;; ---------------------------------------------------------------------------
;; Axis: VALUES THAT ARE NOT SCALARS.
;;
;; Every axis above varies the query's SHAPE over scalar data. That is how a
;; whole class stayed invisible: a byte/float/double array is a VALUE in
;; datahike (`datahike.array/a=` and the index comparator both say so), but the
;; JVM and JavaScript give arrays IDENTITY semantics, so each site that hashed
;; or compared one silently answered by reference. Eight distinct wrong-answer
;; classes were found here BY REVIEWERS, one at a time, each in the fix for the
;; previous one — which is exactly the loop a generator exists to close.
;;
;; The `:find` projects ENTITIES, never the array itself: a result containing
;; an array would be compared with `=` by the harness (and by `normalize`), so
;; the comparison would inherit the very defect under test.

(defonce ^:private test-db-arrays
  (delay
    (let [cfg {:store {:backend :memory :id (random-uuid)}
               :schema-flexibility :write}]
      (d/create-database cfg)
      (let [conn (d/connect cfg)
            b (fn [& xs] (byte-array xs))
            f (fn [& xs] (float-array xs))
            dd (fn [& xs] (double-array xs))]
        (d/transact conn [{:db/ident :ba  :db/valueType :db.type/bytes :db/cardinality :db.cardinality/one}
                          {:db/ident :ba2 :db/valueType :db.type/bytes :db/cardinality :db.cardinality/one}
                          ;; indexed, so a value-position probe can drive an AVET seek
                          {:db/ident :bai :db/valueType :db.type/bytes :db/index true
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :bam :db/valueType :db.type/bytes :db/cardinality :db.cardinality/many}
                          {:db/ident :fa  :db/valueType :db.type/float-array :db/cardinality :db.cardinality/one}
                          {:db/ident :fa2 :db/valueType :db.type/float-array :db/cardinality :db.cardinality/one}
                          {:db/ident :da  :db/valueType :db.type/double-array :db/cardinality :db.cardinality/one}
                          {:db/ident :da2 :db/valueType :db.type/double-array :db/cardinality :db.cardinality/one}
                          {:db/ident :anchor :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])
        ;; Every array object is allocated separately, so nothing is equal by
        ;; identity and only value semantics can make a join match. The awkward
        ;; values are the point: bytes at and above 0x80 (which are NEGATIVE on
        ;; the JVM and were once rendered through `(char …)`), NaN (which the
        ;; JVM calls equal to itself and JavaScript's `<`/`>` call equal to
        ;; everything), and signed zero (ordered on the JVM, tied in JS).
        (d/transact conn [{:db/id 17592186050001 :anchor 1 :ba (b 1 2 3) :ba2 (b 1 2 3) :bai (b 1 2 3)
                           :bam [(b 1 2 3) (b 4 5 6)]
                           :fa (f 1.5 2.5) :fa2 (f 1.5 2.5) :da (dd 1.5) :da2 (dd 1.5)}
                          {:db/id 17592186050002 :anchor 2 :ba (b 1 2 3) :ba2 (b 9 9 9) :bai (b 9 9 9)
                           :bam [(b 9 9 9)]
                           :fa (f 1.5 2.5) :fa2 (f 9.5) :da (dd 9.5) :da2 (dd 1.5)}
                          {:db/id 17592186050003 :anchor 3 :ba (b -1 -128 0) :ba2 (b -1 -128 0) :bai (b -1 -128 0)
                           :fa (f ##NaN) :fa2 (f ##NaN) :da (dd ##NaN 1.5) :da2 (dd ##NaN 1.5)}
                          {:db/id 17592186050004 :anchor 4 :ba (b -1 -128 0) :ba2 (b 0 0 0) :bai (b 0)
                           :fa (f -0.0) :fa2 (f 0.0) :da (dd -0.0) :da2 (dd 0.0)}
                          ;; no :ba2 / :fa2 at all — the default side of get-else
                          {:db/id 17592186050005 :anchor 5 :ba (b 7) :bai (b 7) :fa (f 7.5) :da (dd 7.5)}])
        (d/db conn)))))

(def ^:private array-attr-pairs
  ;; [own paired indexed-own card-many-own]
  {:bytes  {:a :ba  :b :ba2 :indexed :bai :many :bam}
   :floats {:a :fa  :b :fa2}
   :doubles {:a :da :b :da2}})

(def ^:private gen-array-spec
  (gen/hash-map
   :kind      (gen/elements [:bytes :floats :doubles])
   :shape     (gen/elements [:same-entity :cross-group :get-else :not-join
                             :coll-in :in-const :probe-join :card-many-get-else
                             :missing-guard :or-join])
   :find      (gen/elements [:e :count])))

(defn- array-value-for
  "A concrete array value from the dataset, for the shapes that bind one as an
   argument. Allocated fresh, so an engine can only match it by VALUE."
  [kind]
  (case kind
    :bytes   (byte-array [1 2 3])
    :floats  (float-array [1.5 2.5])
    :doubles (double-array [1.5])))

(defn- build-array-query [{:keys [kind shape find]}]
  (let [{:keys [a b indexed many]} (get array-attr-pairs kind)
        find-clause (if (= find :count) '[(count ?e)] '[?e])
        q (fn [& where] (into (into [:find] find-clause) (cons :where where)))]
    (case shape
      :same-entity  [(q [(quote ?e) a (quote ?v)] [(quote ?e) b (quote ?v)]) []]
      :cross-group  [(q [(quote ?e) a (quote ?v)] [(quote ?f) b (quote ?v)]) []]
      :get-else     [(q [(quote ?e) a (quote ?v)]
                        [(list 'get-else '$ '?e b "zz") '?v]) []]
      :not-join     [(q [(quote ?e) a (quote ?v)]
                        (list 'not-join '[?v] [(quote ?f) b (quote ?v)])) []]
      :or-join      [(q [(quote ?e) :anchor (quote _)]
                        (list 'or-join '[?e]
                              [(quote ?e) a (array-value-for kind)]
                              [(quote ?e) b (array-value-for kind)])) []]
      :missing-guard [(q [(quote ?e) a (quote ?v)]
                         [(list 'missing? '$ '?e b)]) []]
      :coll-in      [(into (into [:find] find-clause)
                           (list :in '$ '[?v ...] :where [(quote ?e) a (quote ?v)]))
                     [[(array-value-for kind)]]]
      :in-const     [(into (into [:find] find-clause)
                           (list :in '$ '?v :where
                                 [(quote ?e) :anchor (quote _)]
                                 [(list 'get-else '$ '?e a "zz") '?v]))
                     [(array-value-for kind)]]
      :probe-join   (if indexed
                      [(q [(quote ?p) :anchor 1] [(quote ?p) a (quote ?v)]
                          [(quote ?e) indexed (quote ?v)]) []]
                      [(q [(quote ?e) a (quote ?v)] [(quote ?f) b (quote ?v)]) []])
      :card-many-get-else (if many
                            [(q [(quote ?e) :anchor (quote _)]
                                [(list 'get-else '$ '?e many "zz") '?v]) []]
                            [(q [(quote ?e) a (quote ?v)] [(quote ?e) b (quote ?v)]) []]))))

(defspec array-values-are-values
  {:num-tests (max 200 (quot num-cases 6)) :seed seed}
  (prop/for-all [spec gen-array-spec]
                (let [[query args] (build-array-query spec)
                      db @test-db-arrays
                      base (run-engine true query db args {})
                      planner (run-engine false query db args {})
                      oracle (run-oracle query db args)]
                  (and
                   (is (= base planner)
                       (str "engines diverge on an ARRAY value\n"
                            "  spec:    " (pr-str spec) "\n"
                            "  query:   " (pr-str query) "\n"
                            "  base:    " (pr-str base) "\n"
                            "  planner: " (pr-str planner)))
                   ;; the oracle is the reference: two engines agreeing is not
                   ;; evidence, and every class found here was a SHARED wrong
                   ;; answer at least once
                   (or (#{::unsupported ::timeout ::raised} oracle)
                       (is (= base oracle)
                           (str "both engines agree but the oracle disagrees on an ARRAY value\n"
                                "  spec:    " (pr-str spec) "\n"
                                "  query:   " (pr-str query) "\n"
                                "  engines: " (pr-str base) "\n"
                                "  oracle:  " (pr-str oracle))))))))
;; ---------------------------------------------------------------------------
;; Axis: WHICH SLOT JOINS TWO ENTITY GROUPS.
;;
;; Every join above goes through an entity or a value. A pattern has five slots,
;; and a variable shared by two groups may stand in any of them, as the driving
;; pattern of its group or as a further one: `[?p :content _ ?tx]` beside
;; `[?r :pub ?c ?tx]`, or an attribute or `added` variable. The clause order and
;; the :find vector decide which group produces the join values and whether its
;; tuples are kept, so both vary independently of the patterns.

(defonce ^:private test-dbs-slots
  (delay
    (let [cfg {:store {:backend :memory :id (random-uuid)}
               :schema-flexibility :write :keep-history? true}
          _ (d/create-database cfg)
          conn (d/connect cfg)
          tx! (fn [tx-data] (:max-tx (:db-after (d/transact conn tx-data))))
          _ (tx! [{:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                   :db/unique :db.unique/identity}
                  {:db/ident :i :db/valueType :db.type/long :db/cardinality :db.cardinality/one :db/index true}
                  {:db/ident :s :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                  {:db/ident :m :db/valueType :db.type/long :db/cardinality :db.cardinality/many}
                  {:db/ident :r :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                  ;; points at transactions, so ?tx can also be a value
                  {:db/ident :at :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                  {:db/ident :b :db/valueType :db.type/boolean :db/cardinality :db.cardinality/one}])
          t1 (tx! [{:k "a" :i 1 :s 1 :m [1 2] :b true} {:k "b" :i 2 :s 1 :b false}])
          t2 (tx! [{:k "c" :i 1 :s 3 :m [2 3] :r [:k "a"] :at t1 :b true} {:k "a" :s 2}])
          t3 (tx! [{:k "d" :i 3 :r [:k "b"] :at t2} [:db/retract [:k "a"] :m 1]
                   {:k "b" :r [:k "c"] :s 3}])
          _ (tx! [{:k "e" :i 2 :s 2 :m [1] :at t3} {:k "c" :s 1 :at t2 :b false} {:k "a" :r [:k "e"]}])
          db @conn]
      {:txs [t1 t2 t3]
       :current db
       :history (d/history db)
       :as-of (d/as-of db t3)
       :since (d/since db t1)})))

(def ^:private gen-slot-query
  (gen/let [view (gen/elements [:current :current :history :as-of :since])
            entities (gen/elements '[[?a ?b] [?a ?b ?c]])
            patterns (apply gen/tuple
                            (for [e entities]
                              (gen/vector
                               (gen/let [a (gen/frequency [[9 (gen/elements [:k :i :s :m :r :at :b])]
                                                           [1 (gen/return '?at)]])
                                         v (gen/frequency [[4 (gen/return '_)]
                                                           [2 (gen/return (symbol (str e "v")))]
                                                           [2 (gen/return '?x)]
                                                           [2 (gen/return (case a :r '?a :at '?tx :b '?op '?x))]])
                                         tx (gen/frequency [[2 (gen/return '_)]
                                                            [3 (gen/return '?tx)]
                                                            [1 (gen/return (symbol (str e "t")))]])
                                         added (gen/frequency [[5 (gen/return '_)]
                                                               [2 (gen/return '?op)]])]
                                 [e a v tx added])
                               1 2)))
            clauses (gen/shuffle (vec (distinct (apply concat patterns))))
            vars (gen/shuffle (vec (distinct (filter #(= \? (first (name %))) (apply concat clauses)))))
            n-find (gen/choose 1 2)
            input (gen/elements [nil nil nil :scalar :coll])]
    {:find (vec (take n-find vars)) :clauses clauses :view view
     :input (when (some #{'?tx} vars) input)}))

(defspec groups-join-through-any-slot
  {:num-tests (max 200 (quot num-cases 2)) :seed seed}
  (prop/for-all [{:keys [find clauses view input]} gen-slot-query]
                (let [{:keys [txs] :as dbs} @test-dbs-slots
                      db (get dbs view)
                      query (vec (concat [:find] find
                                         (case input :scalar '[:in $ ?tx] :coll '[:in $ [?tx ...]] nil)
                                         [:where] clauses))
                      args (case input :scalar [(first txs)] :coll [(subvec txs 0 2)] [])
                      oracle (run-oracle query db args)
                      planner (run-engine false query db args {})
                      base (run-engine true query db args {})]
                  (and (is (set? oracle) (str "the oracle has no answer for " (pr-str query)))
                       (is (= oracle planner)
                           (str "the planner is wrong on " (pr-str query) " args " (pr-str args)
                                " view " view
                                "\n  oracle:  " (pr-str oracle)
                                "\n  planner: " (pr-str planner)))
                       (is (= oracle base)
                           (str "the relational engine is wrong on " (pr-str query)
                                " args " (pr-str args) " view " view))))))

;; ---------------------------------------------------------------------------
;; Axis: A PREDICATE ON A JOIN VALUE, WITH THE VALUE OPTIONALLY FROM :in.
;;
;; A predicate on an indexed value changes the index and the bounds of the scan,
;; and an input takes the place of the variable the predicate is on. Neither
;; happens in the queries of `groups-join-through-any-slot`.

(def ^:private gen-slot-predicate
  (gen/let [{:keys [clauses view]} gen-slot-query
            driver (gen/elements '[[?a :i ?x _ _] [?a :i ?av _ _] [?b :i ?x _ _]])
            clauses (gen/shuffle (vec (distinct (cons driver clauses))))
            ops (gen/vector (gen/tuple (gen/elements '[> >= < <= = not=]) (gen/choose 0 4) gen/boolean) 1 2)
            input (gen/frequency [[2 (gen/return nil)] [2 (gen/choose 0 4)] [1 (gen/return [1 2 9])]])
            pick (gen/shuffle '[?a ?b ?c ?tx ?av ?bv ?x])
            n-find (gen/choose 1 2)]
    (let [v (nth driver 2)
          find (vec (take n-find (filter (set (mapcat identity clauses)) pick)))]
      {:query (vec (concat [:find] find
                           (cond (vector? input) [:in '$ [v '...]] input [:in '$ v])
                           [:where] clauses
                           (for [[op n flip?] ops] [(if flip? (list op n v) (list op v n))])))
       :args (if input [input] [])
       ;; a slot of another type holds the same variable: comparing it raises,
       ;; and which rows reach the predicate depends on the plan
       :typed? (every? (fn [[e a value tx added]]
                         (and (not-any? #{v} [e a tx added])
                              (or (not= v value) (contains? #{:i :s :m :r :at} a))))
                       clauses)
       :view view})))

(defspec predicates-and-inputs-on-a-join-value
  {:num-tests (max 200 (quot num-cases 2)) :seed seed}
  (prop/for-all [{:keys [query args view]} (gen/such-that :typed? gen-slot-predicate 100)]
                (let [db (get @test-dbs-slots view)
                      oracle (run-oracle query db args)]
                  (and (is (set? oracle) (str "the oracle has no answer for " (pr-str query)))
                       (every? (fn [[engine base?]]
                                 (let [answer (run-engine base? query db args {})]
                                   (is (= oracle answer)
                                       (str engine " is wrong on " (pr-str query) " args " (pr-str args)
                                            " view " view
                                            "\n  oracle: " (pr-str oracle)
                                            "\n  answer: " (pr-str answer)))))
                               {"the planner" false "the relational engine" true})))))

;; ---------------------------------------------------------------------------
;; Axis: AN AGGREGATE OVER PATTERNS THAT :find DOES NOT SHOW.
;;
;; An aggregate is over the distinct rows of the :find variables. The patterns
;; may match more often than that: a blank or unused value of a cardinality-many
;; attribute, an attribute variable, a transaction. The generator above never
;; aggregates, and the aggregates elsewhere are over patterns whose variables
;; are all in :find.

(def ^:private gen-slot-aggregate
  (gen/let [{:keys [clauses view]} gen-slot-query
            op (gen/elements '[count count-distinct sum min max])
            pick (gen/shuffle '[?a ?b ?c ?x ?av ?bv ?tx])
            n-group (gen/choose 0 2)]
    (let [used (set (mapcat identity clauses))
          ;; compared and added up, so numbers only
          number? (fn [v] (or (contains? '#{?a ?b ?c ?tx} v)
                              (every? (fn [[_ a value]] (or (not= v value) (contains? #{:i :s :m :r :at} a)))
                                      clauses)))
          [over & more] (filter used pick)
          over (if (and (contains? '#{sum min max} op) (not (number? over)))
                 (first (filter used '[?a ?b ?c]))
                 over)]
      {:query (vec (concat [:find] (take n-group (remove #{over} more)) [(list op over)]
                           [:where] clauses))
       :view view})))

(defspec aggregates-are-over-the-answer-set
  {:num-tests (max 200 (quot num-cases 2)) :seed seed}
  (prop/for-all [{:keys [query view]} gen-slot-aggregate]
                (let [db (get @test-dbs-slots view)
                      rows #(if (coll? %) (set %) %)
                      oracle (run-oracle query db [])
                      planner (run-engine false query db [] {})]
                  (and (is (coll? oracle) (str "the oracle has no answer for " (pr-str query)))
                       (is (= (rows oracle) (rows planner))
                           (str "the planner is wrong on " (pr-str query) " view " view
                                "\n  oracle:  " (pr-str oracle)
                                "\n  planner: " (pr-str planner)))))))

;; ---------------------------------------------------------------------------
;; Axis: IS THERE A SOLUTION.
;;
;; Questions whether there is a solution: variables that nobody reads outside of
;; the clauses that find them, and comparisons of these with the row, in negations,
;; disjunctions and the query itself. The planner stops at the first solution.

(def ^:private test-db-existence
  (delay (d/db-with (db/empty-db {:ref {:db/valueType :db.type/ref} :m {:db/cardinality :db.cardinality/many} :h {:db/index true}})
                    (for [i (range 1 13)]
                      ;; :h and :n are in the range of the entity ids, so that comparing them with entities can go either way
                      (cond-> {:db/id (+ 17592186050000 i) :g (mod i 3) :h (+ 17592186050000 (mod (* i 5) 4))
                               ;; equal, but an index tells them apart
                               :w (nth [2.5M 2.50M 3.5M 3.50M 2.5M] (mod i 5))}
                        (pos? (mod i 4)) (assoc :n (+ 17592186050000 (mod (* i 7) 5)) :ref (+ 17592186050001 (mod (* i 3) 5)))
                        (pos? (mod i 5)) (assoc :m [(mod i 4) (mod (* 3 i) 5)])
                        (odd? (quot i 2)) (assoc :flag true))))))

(def ^:private gen-scan
  (gen/tuple (gen/choose 0 2) (gen/elements [:g :g :h :m :n :ref :flag :w]) (gen/choose 0 3)))

(defn below? "A predicate that is given the database." [_ a b] (< a b))

(defn plus "A function that is given the database." [_ a b] (+ a b))

(defn- gen-body [depth]
  (gen/hash-map
   :scans (gen/vector gen-scan 1 3)
   :more (gen/vector
          (gen/tuple (if (pos? depth)
                       (gen/elements '[< > not= <= not= + made below plus peer more reach not not-join or-join])
                       (gen/elements '[< > not= <= not= + made below plus peer more reach]))
                     (gen/choose 0 5) (gen/choose 0 5)
                     (if (pos? depth) (gen/tuple (gen-body (dec depth)) (gen-body (dec depth))) (gen/return nil)))
          0 3)
   ;; where the comparisons go among the scans
   :order (gen/vector (gen/choose 0 5) 6)))

(def ^:private existence-rules
  '[[(peer ?a ?b) [?a :g ?g] [?b :g ?g] [(not= ?a ?b)]]
    [(more ?a ?b) [?a :h ?x] [?b :n ?y] [(< ?x ?y)]]
    [(more ?a ?b) [?a :flag true] [?a :ref ?b]]
    [(reach ?a ?b) [?a :ref ?b]]
    [(reach ?a ?b) [?a :ref ?c] (reach ?c ?b)]])

(defn- existence-clauses
  "The clauses of a generated body. What it reads besides its scans is in `outer`."
  [{:keys [scans more order]} outer entities values path]
  (let [scanned (for [[e a v] scans :let [e (entities e)]]
                  (case a
                    :flag [e a true]
                    :ref [e a (entities (min v 2))]
                    (:h :n) [e a (get values v 17592186050001)]
                    [e a (get values v 1)]))
        bound (vec (distinct (concat outer (filter symbol? (mapcat (juxt first peek) scanned)))))
        ;; numbers, as entities can be compared with values just as well
        chosen #(nth bound (mod % (count bound)))
        compared (map-indexed
                  (fn [i [op a b bodies]]
                    (let [path (str path i)
                          link (vec (distinct [(chosen a) (chosen b)]))
                          local (fn [names] (mapv #(symbol (str % path)) names))
                          nested (fn [body] (existence-clauses body link (assoc (local entities) 0 (if (some #{(chosen a)} entities) (chosen a) (symbol (str "?e" path))))
                                                               (assoc (local values) 0 (chosen b)) path))]
                      (case op
                        + [(list '+ (chosen a) (chosen b)) (symbol (str "?sum" path))]
                        ;; a branch that reads nothing
                        made (list 'or-join (conj link (symbol (str "?made" path)))
                                   (list 'and [(list '< (chosen a) (chosen b))] [(list 'inc (chosen a)) (symbol (str "?made" path))]))
                        below [(list `below? '$ (chosen a) (chosen b))]
                        plus [(list `plus '$ (chosen a) (chosen b)) (symbol (str "?plus" path))]
                        (peer more reach) (list op (chosen a) (if (even? b) (chosen b) (symbol (str "?out" path))))
                        not (list* 'not (nested (first bodies)))
                        not-join (list* 'not-join link (nested (first bodies)))
                        or-join (list* 'or-join link (map #(list* 'and (nested %)) bodies))
                        [(list op (chosen a) (chosen b))])))
                  more)]
    (map second (sort-by first (map vector (concat order (repeat 9)) (concat compared scanned))))))

(defspec whether-there-is-a-solution
  {:num-tests (max 200 (quot num-cases 2)) :seed seed}
  (prop/for-all [body (gen-body 2) find (gen/tuple (gen/choose 0 5) (gen/choose 0 5)) input (gen/elements [nil nil :scalar :coll])]
                (let [where (existence-clauses body [] '[?a ?b ?c] '[?x ?y ?z] "")
                      found (vec (distinct (filter symbol? (mapcat (juxt first peek) (filter #(and (vector? %) (= 3 (count %))) where)))))
                      chosen #(nth found (mod % (count found)))
                      query (vec (concat [:find] (distinct (map chosen find))
                                         (case input :scalar [:in '$ '% (chosen 1)] :coll [:in '$ '% [(chosen 1) '...]] [:in '$ '%])
                                         [:where] where))
                      args (into [existence-rules] (case input :scalar [17592186050002] :coll [[1 17592186050002 17592186050003]] []))
                      db @test-db-existence
                      [oracle base planner] [(run-oracle query db args) (run-engine true query db args {}) (run-engine false query db args {})]]
                  ;; A comparison that raises may never be reached.
                  (or (not (set? base))
                      (is (= base planner)
                          (str "the planner is wrong on " (pr-str query) " args " (pr-str args)
                               "\n  relational: " (pr-str base) "\n  planner:    " (pr-str planner)
                               "\n  oracle:     " (pr-str oracle)))))))
