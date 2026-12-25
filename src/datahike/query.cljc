(ns ^:no-doc datahike.query
  #?(:cljs (:require-macros [datahike.query :refer [basic-index-selector make-vec-lookup-ref-replacer substitution-expansion]]))
  (:require
   [#?(:cljs cljs.reader :clj clojure.edn) :as edn]
   [clojure.set :as set]
   [is.simm.partial-cps.async :as pa #?@(:cljs [:refer [await] :refer-macros [async async+sync]]
                                         :clj [:refer [async+sync]])]
   [clojure.walk :as walk]
   [datahike.datom :as datom]
   [datahike.db.interface :as dbi]
   [datahike.db.utils :as dbu]
   [datahike.index.interface :as di]
   [datahike.array :refer [a= wrap-comparable]]
   [datahike.impl.entity :as de]
   [datahike.lru]
   [datahike.metrics :as dhm]
   [datahike.pull-api :as dpa]
   [datahike.query-stats :as dqs]
   [datahike.tools :as dt]
   [datalog.parser :refer [parse]]
   [datalog.parser.impl :as dpi]
   [datalog.parser.impl.proto :as dpip]
   [datalog.parser.pull :as dpp]
   #?(:cljs [datalog.parser.type :refer [Aggregate BindColl BindIgnore BindScalar BindTuple Constant
                                         FindColl FindRel FindScalar FindTuple PlainSymbol Pull Pattern Predicate Function And Or Not
                                         RulesVar SrcVar Variable]])
   [datahike.constants :as const]
   [datahike.query.cancel :as qcancel]
   [datahike.query.resource :as resource]
   [datahike.query.rule-graph :as rule-graph]
   [datahike.query.rule-table :as rule-table]
   [datahike.query.relation :as rel]
   [datahike.query.ir :as ir]
   [datahike.query.estimate :as estimate]
   [datahike.query.plan :as plan]
   [datahike.query.analyze :as analyze]
   [datahike.query.resolve :as qr]
   #?(:clj [datahike.query.logical :as logical])
   #?(:clj [datahike.query.lower :as lower])
   [datahike.db :as ddb]
   #?(:cljs [datahike.db :refer [DB AsOfDB SinceDB HistoricalDB]])
   #?(:cljs [datahike.query.execute :as execute])
   #?(:cljs [datahike.query.logical :as logical])
   #?(:cljs [datahike.query.lower :as lower])
   #?(:clj [datahike.index.entity-set :as es])
   #?(:clj [datahike.index.secondary :as sec])
   ;; Static, not `requiring-resolve`: this namespace has no cycle with
   ;; datahike.query and is not an optional dependency, so a dynamic load only
   ;; hid it from native-image's reachability analysis. See the aggregate call
   ;; site below.
   #?(:clj [datahike.query.index-ordered-aggregate :as ioa])
   ;; NOTE: datahike.index.secondary.stratum is loaded lazily via requiring-resolve
   ;; to keep stratum as an optional dependency
   [org.replikativ.persistent-sorted-set.arrays :as da]
   [replikativ.logging :as log])
  (:refer-clojure :exclude [seqable?])

  #?(:clj (:import [clojure.lang Seqable]
                   [datahike.datom Datom]
                   [datahike.db DB AsOfDB SinceDB HistoricalDB]
                   [datahike.query.relation Relation]
                   [datalog.parser.type Aggregate BindColl BindIgnore BindScalar BindTuple Constant
                    FindColl FindRel FindScalar FindTuple PlainSymbol Pull Pattern Predicate Function And Or Not
                    RulesVar SrcVar Variable]
                   [java.util Date Map HashSet HashSet]
                   [java.util.concurrent Executors ScheduledExecutorService ThreadFactory TimeUnit])))

#?(:clj (set! *warn-on-reflection* true))

;; ----------------------------------------------------------------------------

(def ^:const lru-cache-size 100)

(def ^:dynamic *disable-planner*
  "When true, bypass the query planner and run every query through the relational
   (base) engine. The planner is the DEFAULT: it handles eligible queries and falls
   back to the relational engine for the rest (multi-source disjoint joins, nested
   temporal wrappers, stats), so the base engine is a permanent fallback, not legacy.
   Set DATAHIKE_QUERY_PLANNER=false to disable the planner globally."
  #?(:clj  (= "false" (System/getenv "DATAHIKE_QUERY_PLANNER"))
     :cljs false))

(def ^:dynamic *query-result-cache?*
  "When true (default), query results are cached by [query args db-snapshot].
   Bind to false for benchmarking raw query execution."
  true)

(def ^:dynamic *query-timeout-ms*
  "The ambient query deadline in milliseconds. nil means no limit. A query's
   own :timeout may shorten this limit but cannot extend it.

   CLJS checks elapsed time during execution and arms a timer while
   an asynchronous request may be waiting on storage."
  nil)

(def ^:dynamic ^:private *query-cancel* nil)

(declare memoized-parse-query)

#?(:clj
   (defonce ^:private ^ScheduledExecutorService query-timeout-scheduler
     (Executors/newSingleThreadScheduledExecutor
      (reify ThreadFactory
        (newThread [_ runnable]
          (doto (Thread. runnable "datahike-query-timeouts")
            (.setDaemon true)))))))

(defn- cancellation?
  "Whether an exception is this query being canceled or timing out,
   rather than an optimisation declining to apply.

   The fast paths below report \"not applicable\" for anything they
   throw and fall back to the general one. A cancellation raised inside
   them is not an inapplicability: swallowing it logs `not applicable`
   and RESTARTS the work the caller just asked to stop."
  [e]
  (let [d (ex-data e)]
    (boolean (or (:datahike/canceled d)
                 (= :datahike/query-timeout (:type d))))))

(defn- cancellation-value [cancel]
  (when cancel @cancel))

(defn- throw-cancellation! [value]
  (if (= :datahike/query-timeout (:type value))
    (throw (ex-info "query timed out" value))
    (throw (ex-info "query canceled" {:datahike/canceled true}))))

(defn- check-cancel! [cancel]
  (when-let [value (cancellation-value cancel)]
    (throw-cancellation! value)))

(defn- combined-cancel [cancels]
  (let [cancels (vec (remove nil? cancels))]
    (case (count cancels)
      0 nil
      1 (first cancels)
      #?(:clj (reify clojure.lang.IDeref
                (deref [_] (some cancellation-value cancels)))
         :cljs (reify IDeref
                 (-deref [_] (some cancellation-value cancels)))))))

(defn- effective-query-timeout [query-map]
  (let [;; `:timeout` is an `extra-ks` option now, so normalisation
        ;; lifts it out of the query and onto the map -- which is how
        ;; `:limit` and `:order-by` have always worked. `:qtimeout`
        ;; stays readable for any caller that reaches here with a query
        ;; that was not normalised.
        query-timeout (:qtimeout (memoized-parse-query (:query query-map)))
        map-timeout (:timeout query-map)
        ;; Validate here. `:timeout` is an `extra-ks` option now, so
        ;; normalisation strips it before `memoized-parse-query` and the
        ;; parser's own "Cannot parse :timeout, expected integer" never
        ;; fires -- `:timeout "abc"` reached `(long …)` and came back as
        ;; a bare ClassCastException, which the HTTP layer reports as a
        ;; 500 because it is not an ExceptionInfo.
        _ (when (and (some? map-timeout) (not (int? map-timeout)))
            (throw (ex-info "Cannot parse :timeout, expected integer"
                            {:error :parser/query :value map-timeout})))
        limits (remove nil? [*query-timeout-ms* query-timeout map-timeout])]
    (when (seq limits) (apply min limits))))

#?(:cljs
   (defn- elapsed-deadline [ms start]
     (when (some? ms)
       (let [expired (volatile! nil)]
         (reify IDeref
           (-deref [_]
             (or @expired
                 (let [elapsed (- (js/performance.now) start)]
                   (when (>= elapsed ms)
                     (vreset! expired {:type :datahike/query-timeout
                                       :timeout-ms ms :elapsed-ms (long elapsed)}))))))))))

(defn- run-with-query-timeout [query-map f]
  (let [timeout-ms (effective-query-timeout query-map)
        #?@(:clj [timeout-cell (when (some? timeout-ms) (volatile! nil))
                  started (System/nanoTime)
                  fire! (fn []
                          (vreset! timeout-cell
                                   {:type :datahike/query-timeout
                                    :timeout-ms timeout-ms
                                    :elapsed-ms (long (/ (- (System/nanoTime) started) 1000000))}))
                  scheduled (when timeout-cell
                              (.schedule query-timeout-scheduler
                                         ^Runnable fire! (long timeout-ms) TimeUnit/MILLISECONDS))]
            :cljs [timeout-cell (elapsed-deadline timeout-ms (js/performance.now))])
        cancel (combined-cancel [(:cancel query-map) timeout-cell *query-cancel*])]
    (try
      (binding [*query-cancel* cancel
                ;; …and ambiently, for the relational algebra: hash-join
                ;; is reached as `(reduce rel/hash-join (:rels ctx))`,
                ;; with no room to pass the context down.
                qcancel/*cancel* cancel]
        #?(:cljs (check-cancel! cancel))
        (let [result (f (assoc query-map :cancel cancel))]
          (check-cancel! cancel)
          result))
      (finally
        #?(:clj (when scheduled (.cancel scheduled false))
           :cljs nil)))))

(declare -collect collect -resolve-clause resolve-clause raw-q)

;; Records

;; `cancel`: optional clojure.lang.Volatile holding a boolean. When truthy,
;; query execution raises :datahike/canceled at the next check point. `nil`
;; means no cancellation (zero cost in the hot path). Protocol adapters
;; (pgwire, etc.) map :datahike/canceled to their own error codes at the
;; boundary — datahike core stays protocol-agnostic.
(defrecord Context [rels sources rules consts settings cancel])
(defrecord StatContext [rels sources rules consts stats settings cancel])

;; Relation record is defined in datahike.query.relation
;; Imported via :refer [->Relation] and (:import [datahike.query.relation Relation])

;; Main functions

(declare built-in-rule-names auto-inject-built-in-rules)

;; ---------------------------------------------------------------------------
;; Repeated-variable normalisation
;;
;; A variable mentioned TWICE inside ONE data pattern is a self-join:
;; `[?a :e ?a]` means "?a has an :e edge to itself". Neither engine unified it
;; — the planner's `build-find-source-array` projects the FIRST position that
;; mentions the var, and the base engine's `var-mapping` is an `(into {} ...)`
;; over [var index] pairs, so the LAST position wins. Both produced "every ?a
;; with any :e datom", from opposite ends of the pattern.
;;
;; Fixing it here, on the shared normalisation seam, fixes both engines at once
;; and needs no per-engine guard: `[?a :e ?a]` is rewritten to
;; `[?a :e ?a__1] [(= ?a ?a__1)]`, an ordinary two-column pattern plus an
;; ordinary predicate. The predicate also makes the clause non-fusable through
;; the existing `has-post-ops?` rule, so multi-group plans stay correct by
;; construction.
;;
;; `=` is the right test: both engines join on Clojure `=` / Java `.equals`
;; (base engine hashes tuple keys into Clojure maps, planner into a
;; java.util.HashSet), so the self-join agrees with an ordinary join on the
;; same values — scale-sensitive for BigDecimal, identity for byte arrays.
;;
;; Scope — data patterns anywhere in :where, including inside `not`, `not-join`,
;; `or` and `or-join` bodies. NOT rewritten:
;;   * function/predicate clauses `[(f ?x ?x) ?y]` — a repeated var there is an
;;     ordinary argument, not a self-join;
;;   * rule bodies — rules arrive as `:in %` arguments, not as :where clauses.
;;
;; The negation/disjunction scopes were originally excluded because the planner
;; mishandled var/var predicates inside them — it pushed the outer variable into
;; the index bounds as a literal, so an injected `(= ?a ?a__1)` made the negation
;; stop excluding anything. That was a pre-existing bug, reproducible with a
;; hand-written predicate and no rewrite at all, and it is fixed (a var-vs-var
;; comparison is never an index bound), so the rewrite can reach them now.
;;
;; A plain `or` is PROMOTED to `or-join` over the branches' original free vars
;; when a branch is rewritten: every branch of an `or` must bind the same vars,
;; and a fresh variable would break that. Declaring the ORIGINAL vars keeps the
;; scope the user wrote and confines the fresh one to its branch.

(defn- repeated-var-pattern?
  "Does `pattern` mention some free variable more than once? This runs on EVERY
   query, so the negative path allocates nothing: `symbol?` and the duplicate
   scan come first, and `free-var?` (which seqs over the symbol's name) only
   runs on the rare symbol that actually repeats — so `[_ :e _]` costs one extra
   call, not one per element."
  [pattern]
  (let [n (count pattern)]
    (loop [i 1]
      (if (>= i n)
        false
        (let [x (nth pattern i)]
          (if (and (symbol? x)
                   (loop [j 0]
                     (cond (>= j i)             false
                           (= x (nth pattern j)) true
                           :else                (recur (inc j))))
                   (analyze/free-var? x))
            true
            (recur (inc i))))))))

(defn- source-prefixed-clause?
  "`[$2 ?e :a ?v]` — a data pattern naming its source. Checked before the plain
   data-pattern test because it is also a vector."
  [clause]
  (and (sequential? clause)
       (symbol? (first clause))
       (= \$ (first (name (first clause))))))

(defn- constant-output-clause?
  "A scalar constant output is an equality constraint. Vectors remain binding
   forms; quoted collections are constants. Do not walk into call arguments."
  [clause]
  (and (sequential? clause) (= 2 (count clause)) (seq? (first clause))
       (symbol? (ffirst clause))
       (let [out (second clause)]
         (or (analyze/quote-form? out)
             (and (not (symbol? out)) (not (sequential? out)))))))

(defn- named-clause-head? [head]
  (and (symbol? head)
       (not (analyze/free-var? head))
       (not= '_ head)
       (not= \$ (first (name head)))))

(defn- source-clause-body
  "Strip a source prefix. The head determines the body syntax, regardless
   of whether the caller used a list or vector for the qualified clause."
  [clause]
  (let [body (rest clause)]
    (if (named-clause-head? (first body)) (seq body) (vec body))))

(def ^:private logical-clause-heads
  '#{not not-join or or-join and})

(defn- rule-call-args
  "The arguments of a rule call, or nil when `clause` is not one.

   A call is written `(r ?a ?b)`, or `[r ?a ?b]` — the spelling CBOR and JSON
   clients send, since those formats have no list type — and may be prefixed
   with a `$source`. A vector is a call only when a plain symbol heads it: a
   data pattern starts with a variable, `_`, a `$source`, a constant or a
   lookup ref, and a vector function clause `[[f ?x] ?y]` with a vector. This
   runs on every clause of every query, so the common data pattern leaves at
   the first test of its head."
  [clause]
  (when (sequential? clause)
    (let [call (if (source-prefixed-clause? clause) (rest clause) clause)
          head (first call)]
      (when (and (named-clause-head? head)
                 (not (logical-clause-heads head)))
        (vec (rest call))))))

(defn- blank-rule-call? [clause]
  (boolean (some #{'_} (rule-call-args clause))))

(defn- repeated-var-rule-call?
  "Does a rule call pass the same variable in two argument positions?"
  [clause]
  (let [args (rule-call-args clause)]
    (boolean (and (next args) (repeated-var-pattern? args)))))

(declare added-vars-to-separate pattern-needs-rewrite?)

(defn- where-needs-normalization?
  "Cheap pre-scan for repeated pattern vars, constant outputs and blank rule calls."
  [clauses]
  (boolean
   (or
    (some? (added-vars-to-separate clauses))
    (some (fn [clause]
            (cond
              (constant-output-clause? clause) true
              (blank-rule-call? clause) true
              (repeated-var-rule-call? clause) true
              (source-prefixed-clause? clause) (where-needs-normalization? [(source-clause-body clause)])
              (analyze/data-pattern? clause)  (pattern-needs-rewrite? clause)
              (and (seq? clause) (#{'not 'and 'or} (first clause)))
              (where-needs-normalization? (rest clause))
             ;; `(not-join [vars] body…)` / `(or-join [vars] branches…)` — the
             ;; second element is the declared var vector, not a clause.
              (and (seq? clause) (#{'not-join 'or-join} (first clause)))
              (where-needs-normalization? (drop 2 clause))
              :else false))
          clauses))))

(defn- fresh-var-fn
  "Deterministic fresh-variable generator that never collides with a symbol
   already present in the query. Deterministic so that the same query text
   always normalises to the same clauses, keeping the plan cache stable."
  [taken]
  (let [taken (volatile! taken)]
    (fn [base]
      (loop [i 1]
        (let [candidate (symbol (str base "__" i))]
          (if (contains? @taken candidate)
            (recur (inc i))
            (do (vswap! taken conj candidate) candidate)))))))

(defn- rewrite-repeated-pattern
  "Rename the 2nd..nth occurrence of every repeated var in `pattern`.
   Returns `[pattern' equality-clauses]`."
  [pattern fresh!]
  (let [n (count pattern)]
    (loop [i 0 seen #{} out [] preds []]
      (if (= i n)
        [out preds]
        (let [x (nth pattern i)]
          (cond
            (not (analyze/free-var? x)) (recur (inc i) seen (conj out x) preds)
            (contains? seen x)          (let [nv (fresh! x)]
                                          (recur (inc i) seen (conj out nv)
                                                 (conj preds [(list '= x nv)])))
            :else                       (recur (inc i) (conj seen x) (conj out x) preds)))))))

;; The fourth and fifth slots of a pattern — transaction and `added` — are
;; honoured by a pattern that DRIVES a scan, but the planner's merge of several
;; patterns on one entity only unifies VARIABLES in the transaction slot. A
;; literal transaction on a merged pattern (`[?e :k "a"] [?e :t _ 536870914]`)
;; was not compared at all, and an `added` variable shared by two patterns
;; (`[?e :a _ _ ?op] [?e :b _ _ ?op]`) was not unified, so on a history
;; database an assertion paired with a retraction. Both are restated here as a
;; variable plus an equality, a shape every path already evaluates.

(defn- literal-tx-pattern?
  [pattern]
  (and (> (count pattern) 3)
       (number? (nth pattern 3))
       ;; `[r ?a ?b ?c 5]` is a rule call spelled as a vector
       (nil? (rule-call-args pattern))))

(defn- rewrite-literal-tx
  "`[?e :a ?v 123]` → `[[?e :a ?v ?tx] [[(= ?tx 123)]]]`."
  [pattern fresh!]
  (let [v (fresh! '?__tx)]
    [(assoc (vec pattern) 3 v) [[(list '= v (nth pattern 3))]]]))

(defn- pattern-needs-rewrite? [pattern]
  (or (repeated-var-pattern? pattern) (literal-tx-pattern? pattern)))

(defn- rewrite-pattern
  "Returns `[pattern' extra-clauses]`."
  [pattern fresh!]
  (let [[p preds] (if (repeated-var-pattern? pattern)
                    (rewrite-repeated-pattern pattern fresh!)
                    [pattern []])]
    (if (literal-tx-pattern? p)
      (let [[p' tx-preds] (rewrite-literal-tx p fresh!)]
        [p' (into (vec preds) tx-preds)])
      [p preds])))

(defn- pattern-added-var
  "The free variable in the `added` slot of a data pattern clause, else nil."
  [clause]
  (when (and (vector? clause) (nil? (rule-call-args clause)))
    (let [off (if (source-prefixed-clause? clause) 1 0)]
      (when (and (analyze/data-pattern? (if (zero? off) clause (subvec clause 1)))
                 (> (count clause) (+ 4 off)))
        (let [x (nth clause (+ 4 off))]
          (when (analyze/free-var? x) x))))))

(defn- pattern-other-vars
  "Free variables in the e, a, v and tx slots of a data pattern clause."
  [clause]
  (when (and (vector? clause) (nil? (rule-call-args clause)))
    (let [off (if (source-prefixed-clause? clause) 1 0)]
      (when (analyze/data-pattern? (if (zero? off) clause (subvec clause 1)))
        (filter analyze/free-var? (take 4 (drop off clause)))))))

(defn- added-vars-to-separate
  "The `added` variables of this conjunction that a sibling pattern also
   names: in its own `added` slot, or in any other slot (`[?e :flag ?p]
   [?e :b _ _ ?p]`). Nil when there are none."
  [clauses]
  (let [added (keep pattern-added-var clauses)]
    (when (seq added)
      (let [elsewhere (into #{} (mapcat pattern-other-vars) clauses)
            repeated (into #{} (keep (fn [[v n]] (when (> n 1) v))) (frequencies added))
            vs (into #{} (filter #(or (elsewhere %) (repeated %))) added)]
        (when (seq vs) {:vars vs :elsewhere elsewhere})))))

(defn- separate-shared-added-vars
  "Give such a pattern its own `added` variable, equal to the shared one. The
   first pattern keeps the name unless another slot of a sibling binds it."
  [clauses fresh!]
  (if-let [{:keys [vars elsewhere]} (added-vars-to-separate clauses)]
    (first
     (reduce (fn [[out seen] clause]
               (let [v (pattern-added-var clause)]
                 (cond
                   (or (nil? v) (not (vars v))) [(conj out clause) seen]
                   (or (elsewhere v) (seen v))
                   (let [nv (fresh! v)
                         off (if (source-prefixed-clause? clause) 1 0)]
                     [(conj out (assoc clause (+ 4 off) nv) [(list '= v nv)]) seen])
                   :else [(conj out clause) (conj seen v)])))
             [[] #{}]
             clauses))
    clauses))

(defn- clause-free-vars
  "Free variables mentioned anywhere in `form`. Used to promote a plain `or` to
   an `or-join`: every branch of an `or` binds the same vars, so the vars it
   mentions ARE the ones that unify with the surrounding query."
  [form]
  (into #{} (comp (filter symbol?) (filter analyze/free-var?))
        (tree-seq coll? seq form)))

(defn- rewrite-rule-call
  "Rewrite the arguments of a rule call. Returns the clauses that replace it.

   Each blank argument is independent, but occurrences of its rule-head
   parameter within the body must still share one existential variable. In
   particular it must never become a constant `(identity _)` binding.

   A variable passed in two positions, `(selfie ?e ?e)`, says the two
   arguments are EQUAL. Both engines substitute the call's arguments for the
   head parameters, so the body's DISTINCT variables became one — `[?a :friend
   ?b]` turned into `[?e :friend ?e]`, a pattern that repeats a variable and
   which neither engine unifies inside a rule body (the seam that rewrites such
   patterns runs before rules are expanded). The planner answered with every
   entity that has a friend; the base engine did the same whenever `?e` was
   still unbound at the call. Every later occurrence becomes a fresh variable,
   and the equality is stated as an obligation APPENDED after the call — a
   binding clause rather than an `=` predicate, like `normalize-rule-head`'s,
   so that it binds when the call leaves the fresh variable unbound and
   filters when it does not."
  [clause fresh!]
  (let [nprefix (if (source-prefixed-clause? clause) 2 1)
        prefix (take nprefix clause)
        [args obligations]
        (reduce (fn [[out obl seen] a]
                  (cond
                    (= '_ a) [(conj out (fresh! '?__rule_blank)) obl seen]
                    (not (analyze/free-var? a)) [(conj out a) obl seen]
                    (contains? seen a) (let [v (fresh! a)]
                                         [(conj out v) (conj obl [(list 'identity a) v]) seen])
                    :else [(conj out a) obl (conj seen a)]))
                [[] [] #{}]
                (drop nprefix clause))]
    (cons (if (vector? clause)
            (into (vec prefix) args)
            (apply list (concat prefix args)))
          obligations)))

(declare normalize-where-clauses normalize-where-clause)

(defn- normalize-branch
  "Rewrite one branch of an `or` / `or-join`, keeping it a SINGLE form. A branch
   that expands into several clauses is wrapped in `and`, because the elements of
   a disjunction are alternatives, not a conjunction."
  [branch fresh!]
  (let [out (normalize-where-clause branch fresh!)]
    (if (= 1 (count out))
      (first out)
      (cons 'and out))))

(defn- normalize-where-clause
  "Returns the SEQ of clauses that replaces `clause`."
  [clause fresh!]
  (cond
    (constant-output-clause? clause)
    (let [v (fresh! '?__fn_result)]
      [[(first clause) v] [(list '= v (second clause))]])

    (or (blank-rule-call? clause) (repeated-var-rule-call? clause))
    (rewrite-rule-call clause fresh!)

    (source-prefixed-clause? clause)
    ;; Keep a logical body's fresh variables inside the named scope. For a
    ;; rewritten pattern the generated equality uses only bound values.
    (let [[body & preds] (normalize-where-clause (source-clause-body clause) fresh!)
          src (first clause)]
      (cons (if (seq? body) (cons src body) (into [src] body)) preds))

    (analyze/data-pattern? clause)
    (if (pattern-needs-rewrite? clause)
      (let [[pattern' preds] (rewrite-pattern clause fresh!)]
        (cons pattern' preds))
      [clause])

    (and (seq? clause) (= 'and (first clause)))
    [(cons 'and (normalize-where-clauses (rest clause) fresh!))]

    ;; A fresh variable occurs nowhere outside the negation, so the clause stays
    ;; a plain `not`. As a `not-join` over the body's variables it would also
    ;; join on those that are local to it, and demand a binding from outside.
    (and (seq? clause) (= 'not (first clause)))
    [(cons 'not (normalize-where-clauses (rest clause) fresh!))]

    ;; `(not-join [vars] body…)`: the body is a CONJUNCTION, so the rewritten
    ;; pattern and its equality can sit side by side. The declared var vector is
    ;; an interface, not a pattern — a fresh var is body-local and must not join
    ;; it.
    (and (seq? clause) (= 'not-join (first clause)))
    [(concat (take 2 clause)
             (normalize-where-clauses (drop 2 clause) fresh!))]

    ;; `(or-join [vars] branches…)`: every element after the vector is a separate
    ;; BRANCH, so a rewritten branch must stay ONE form — appending the equality
    ;; alongside would turn one conjunctive branch into two alternatives, which
    ;; matches strictly more than the user asked for.
    (and (seq? clause) (= 'or-join (first clause)))
    [(concat (take 2 clause)
             (map #(normalize-branch % fresh!) (drop 2 clause)))]

    ;; A plain `or` becomes an `or-join` over the free vars it already had, so
    ;; the fresh variable stays inside its branch instead of joining the set
    ;; every branch is required to bind.
    (and (seq? clause) (= 'or (first clause)))
    (let [branches (rest clause)
          rewritten (mapv #(normalize-branch % fresh!) branches)]
      (if (= (vec branches) rewritten)
        [clause]
        [(concat (list 'or-join (vec (clause-free-vars branches))) rewritten)]))

    :else [clause]))

(defn- normalize-where-clauses [clauses fresh!]
  (into [] (mapcat #(normalize-where-clause % fresh!))
        (separate-shared-added-vars clauses fresh!)))

(defn- query-var? [x]
  (and (symbol? x) (= \? (first (name x)))))

(defn- head-repeats-var?
  "True when a rule head names the same variable in two argument positions.
   The head may be a list or, as CBOR and JSON clients send it, a vector."
  [head]
  (and (sequential? head)
       (let [vs (filter query-var? (analyze/rule-params head))]
         (not= (count vs) (count (distinct vs))))))

(defn- normalize-rule-head
  "Rewrite `[(same ?a ?a) body…]` into `[(same ?a ?a__1) body… [(identity ?a) ?a__1]]`.

   A repeated head parameter says the caller's two arguments must be EQUAL —
   `(same ?x ?y)` may only answer where `?x` = `?y`. Both engines substitute
   head parameters through a `zipmap` KEYED ON THE PARAMETER LIST
   (`expand-rule` here, `rename-rule-branch` in lower.cljc), and a repeated key
   collapses last-wins, so the earlier position vanished from the substitution
   entirely and projected `nil`. Worse, a GROUND argument in that position was
   silently dropped, so `(same 20 ?y)` answered over every value.

   The obligation is emitted as a BINDING clause rather than an `=` predicate
   because it has to work in both directions: the caller may pass an unbound
   variable there (which the binding fills in) or a bound one (which it
   filters). It is APPENDED, since the body is normally what produces the
   value."
  [rule fresh!]
  (let [head (first rule)
        [params _seen extra]
        (reduce (fn [[ps seen extra] p]
                  (if (and (query-var? p) (contains? seen p))
                    (let [f (fresh! p)]
                      [(conj ps f) seen (conj extra [(list 'identity p) f])])
                    [(conj ps p) (conj seen p) extra]))
                [[] #{} []]
                (analyze/rule-params head))
        params (if-let [inputs (analyze/required-rule-params head)]
                 (cons (subvec params 0 (count inputs)) (subvec params (count inputs)))
                 params)]
    (into [(if (vector? head) (into [(first head)] params) (cons (first head) params))]
          (concat (rest rule) extra))))

(defn- normalize-rule-bodies
  "Rewrite repeated vars in rule BODIES and HEADS. Rules arrive as the argument
   bound to `%`, never as `:where` clauses, so this is the only place the seam
   can reach them — and it is the one scope where BOTH engines get a self-join
   wrong, so no differential test can flag it.

   Heads were originally excluded on the reasoning that a repeated parameter is
   a constraint between the caller's arguments which the rule-invocation
   machinery already handles. It does not: see `normalize-rule-head`.

   Also normalizes constant function outputs and blank rule-call arguments.
   Returns `rules` unchanged (identical object) when no rewrite is needed."
  [rules taken]
  (if-not (sequential? rules)
    rules
    (let [needs? (some (fn [rule]
                         (and (sequential? rule)
                              (or (where-needs-normalization? (rest rule))
                                  (head-repeats-var? (first rule)))))
                       rules)]
      (if-not needs?
        rules
        (let [fresh! (fresh-var-fn (into taken (filter symbol?) (tree-seq coll? seq rules)))]
          (mapv (fn [rule]
                  (if (sequential? rule)
                    (let [rule (if (head-repeats-var? (first rule))
                                 (normalize-rule-head rule fresh!)
                                 rule)]
                      (into [(first rule)]
                            (normalize-where-clauses (rest rule) fresh!)))
                    rule))
                rules))))))

(defn- fn-clause-written-as-list?
  "Is `clause` a function/predicate clause written with an outer LIST instead of
   a vector — `((get-else $ ?e :a \"d\") ?v)` rather than `[(get-else …) ?v]`?

   Unambiguous: every other list-shaped clause form — `(not …)`, `(not-join …)`,
   `(or …)`, `(and …)`, a rule invocation — starts with a SYMBOL. Only this one
   has a call form in head position."
  [clause]
  (and (seq? clause)
       (not (vector? clause))
       (seq? (first clause))))

(defn normalize-list-fn-clauses
  "Rewrite `((f …) out)` to `[(f …) out]` in `:where`.

   Both engines accept the list form, and they answered DIFFERENTLY: the
   relational engine honoured the clause, the planner did not recognise it and
   dropped the obligation entirely, so `[?e :anchor _] ((get-else $ ?e :anchor 0) ?v)`
   with `?v` bound returned every entity instead of the one that matches. Worse,
   the two forms share a plan-cache entry, so running the list form FIRST left
   the wrong plan cached for the ordinary vector form — one query silently
   breaking another.

   Normalising here means both engines and both cache keys see one shape.
   Returns `query` UNCHANGED (identical object) when nothing matches, so caches
   are not perturbed for queries this does not affect."
  [query]
  (let [where (:where query)]
    (if (and (seq where) (some fn-clause-written-as-list? where))
      (assoc query :where (mapv (fn [c] (if (fn-clause-written-as-list? c) (vec c) c)) where))
      query)))

(defn normalize-repeated-vars
  "Rewrite every data pattern that mentions a variable twice into a pattern of
   distinct variables plus an explicit `=` join predicate. Also expands scalar
   constant function outputs into equality constraints,
   blank rule-call arguments into fresh existential variables, and a variable
   passed twice to a rule call into a fresh one plus an equality obligation
   (see `rewrite-rule-call`). Returns `query`
   UNCHANGED (identical object) when no clause needs rewriting, so the plan
   and result caches are not perturbed for queries this does not affect."
  [query]
  (let [where (:where query)]
    (if (and (seq where) (where-needs-normalization? where))
      (let [taken  (into #{} (filter symbol?) (tree-seq coll? seq query))
            fresh! (fresh-var-fn taken)]
        (assoc query :where (normalize-where-clauses where fresh!)))
      query)))

(defn- normalize-rules-in-args
  "Apply `normalize-rule-bodies` to whichever argument is bound to `%`."
  [query args]
  (let [in (vec (:in query))
        idx (first (keep-indexed (fn [i x] (when (= '% x) i)) in))]
    ;; `args` arrives as a seq from the variadic arity, so index it through a
    ;; vector rather than requiring one.
    (if (and idx (sequential? args) (< idx (count args)))
      (let [av (vec args)
            taken (into #{} (filter symbol?) (tree-seq coll? seq query))
            rules (nth av idx)
            rules' (normalize-rule-bodies rules taken)]
        (if (identical? rules rules') args (assoc av idx rules')))
      args)))

(def ^:private form-analysis-cache
  "LRU memo for per-call work that is a pure function of the query FORM
   (normalization, component analysis, clause-binding validation,
   :in-shape seeds, BigDecimal-key checks). A parameterized workload
   repeats one form with varying args; before this cache each call
   re-ran all of it — ~25% of point-query dispatch CPU. Same
   volatile+lru discipline as query-cache/plan-cache."
  (volatile! (datahike.lru/lru lru-cache-size)))

#?(:clj (declare ^:private key-has-bigdec?))
(declare scale-sensitive-key)

(defn- same-cached-form?
  "Two equal cache keys can expose different types, metadata, or decimal scales
   to query functions. Compare the original forms, including nested data."
  [a b]
  (or #?(:clj (identical? a b) :cljs (js/Object.is a b))
      (cond
        #?(:clj (not= (class a) (class b)) :cljs (not= (type a) (type b))) false
        (let [ma (meta a) mb (meta b)]
          (and (not (identical? ma mb))
               (not (and (= ma mb) (same-cached-form? ma mb))))) false
        ;; Host equality preserves decimal scale and the sign of floating zero.
        #?@(:clj [(number? a) (.equals ^Object a b)]
            :cljs [(number? a) false]) ; Object.is already compared JS numbers.
        ;; Equal entries in the same order can still have different insertion
        ;; and lookup behavior when the collection carries a custom comparator.
        (and (sorted? a)
             (not (identical? #?(:clj (.comparator ^clojure.lang.Sorted a) :cljs (-comparator a))
                              #?(:clj (.comparator ^clojure.lang.Sorted b) :cljs (-comparator b))))) false
        (not (coll? a)) (= a b)
        ;; A function can observe the iteration order of equal maps and sets.
        :else (loop [xs (seq a) ys (seq b)]
                (cond
                  (nil? xs) (nil? ys)
                  (nil? ys) false
                  (same-cached-form? (first xs) (first ys)) (recur (next xs) (next ys))
                  :else false)))))

;; Reuse the persistent value's cached hash. Check form on an equality hit,
;; skipping shared subtrees, instead of copying a query or input on each call.
(deftype QueryFormKey [value same-operands?]
  #?(:clj Object :cljs IEquiv)
  (#?(:clj equals :cljs -equiv) [_ other]
    (and (instance? QueryFormKey other)
         (identical? same-operands? (.-same-operands? ^QueryFormKey other))
         (let [v (.-value ^QueryFormKey other)]
           (or (identical? value v)
               (and (= value v) (same-cached-form? value v)
                    (or (nil? same-operands?) (same-operands? value v)))))))
  #?@(:clj [(hashCode [_] (hash value))]
      :cljs [IHash (-hash [_] (hash value))]))

(deftype FormIdentity [value]
  #?(:clj Object :cljs IEquiv)
  (#?(:clj equals :cljs -equiv) [_ other]
    (and (instance? FormIdentity other) (identical? value (.-value ^FormIdentity other))))
  #?@(:clj [(hashCode [_] (System/identityHashCode value))]
      :cljs [IHash (-hash [_] (hash value))]))

(defn- memoized-form-analysis [k f]
  (if-some [value (get @form-analysis-cache k)]
    value
    (let [value (f)]
      (vswap! form-analysis-cache assoc k value)
      value)))

(defn- form-memo [k f]
  ;; Scale variants have the same answer to the presence check itself.
  (let [k #?(:clj (if (memoized-form-analysis [::bd-free k] #(not (key-has-bigdec? k)))
                    k (scale-sensitive-key k))
             :cljs k)]
    (memoized-form-analysis k f)))

(def ^:private extra-ks
  [:offset :limit :order-by :stats? :count-fns? :settings :cancel :timeout])

(defn- extras-in-query
  "Pick the non-Datalog options out of a normalized query map. A vector query
   collects everything following a key into a vector, so `:limit 5` arrives as
   `[5]` and `:order-by [?v :desc]` as `[[?v :desc]]`; unwrap that so options
   have the same shape as options supplied in a map query."
  [query]
  (reduce-kv (fn [m k v]
               (assoc m k (if (and (sequential? v) (= 1 (count v)))
                            (first v)
                            v)))
             {}
             (select-keys query extra-ks)))

;; ---------------------------------------------------------------------------
;; Call spelling (#1145)
;;
;; A call is a list, `[(count ?v) ?c]`, as in Datomic. The datalog parser also
;; accepts it as a vector, `[[count ?v] ?c]`, but the engine reads a vector as a
;; data pattern or lookup ref there, so a vector-spelled call raised "Invalid
;; entid" or, on the planner, answered wrongly. It is what a query looks like
;; after a codec without a list type, so refuse it by name. This runs before
;; the normalized-query memo: a list and a vector spelling are `=` and hash
;; alike, so a memo hit would hand a vector query the list query's reading.

(defn- vector-spelled-call?
  "A vector whose head is a plain symbol, not a `?var`, `_` or `$source`. In a
   clause position that is a call, rule call or not/or/and written as a vector:
   a data pattern starts with a variable, `_`, a source or a constant, and a
   lookup ref with an attribute."
  [x]
  (and (vector? x) (named-clause-head? (first x))))

(defn- vector-call-error [form clause]
  (ex-info (str "A function call, predicate, rule call or not/or/and clause must be "
                "a list, not a vector: " (pr-str form) ". Send the query as EDN, "
                "or use a client format that keeps lists.")
           {:type   :datahike.query/vector-call
            :error  :query/where
            :form   form
            :clause clause}))

(defn- check-clause-spelling!
  "Throw on a vector-spelled call anywhere a clause can stand: the clause
   itself (a rule call or not/or/and), its call position `[[f …] …]`, and
   recursively the bodies of not, not-join, and, or and or-join."
  [clause]
  (cond
    (source-prefixed-clause? clause)
    (check-clause-spelling! (source-clause-body clause))

    (vector? clause)
    (cond
      (vector-spelled-call? clause) (throw (vector-call-error clause clause))
      (vector-spelled-call? (first clause)) (throw (vector-call-error (first clause) clause)))

    (seq? clause)
    (let [[h & more] clause]
      (case h
        (not and or) (run! check-clause-spelling! more)
        (not-join or-join) (run! check-clause-spelling! (rest more))
        nil))))

(defn- check-rules-spelling!
  "Rule heads and bodies of the rule set bound to `%`."
  [rules]
  (when (sequential? rules)
    (doseq [rule rules]
      (when (sequential? rule)
        (let [[head & body] rule]
          (when (vector-spelled-call? head)
            (throw (vector-call-error head rule)))
          (run! check-clause-spelling! body))))))

(defn- raw-where-clauses
  "The `:where` clauses of an unnormalized query form, in map or vector syntax."
  [q]
  (let [q (if (and (seq? q) (= 'quote (first q))) (second q) q)]
    (cond
      (map? q) (:where q)
      (sequential? q) (->> q
                           (drop-while #(not= :where %))
                           rest
                           (take-while #(not (keyword? %))))
      :else nil)))

(defn- check-rules-in-args!
  "Refuse a vector-spelled rule head or call in the rule set bound to `%`."
  [query args]
  (let [idx (first (keep-indexed (fn [i x] (when (= '% x) i)) (:in query)))]
    (when (and idx (sequential? args) (< idx (count args)))
      (check-rules-spelling! (nth (vec args) idx)))))

(defn- normalize-query-form [form]
  (let [form (if (string? form) (edn/read-string form) form)
        form (if (= 'quote (first form)) (second form) form)
        _ (run! check-clause-spelling! (raw-where-clauses form))
        query (if (sequential? form) (dpi/query->map form) form)]
    [(-> (apply dissoc query extra-ks) normalize-list-fn-clauses normalize-repeated-vars)
     (extras-in-query query)]))

(defn normalize-q-input
  "Turns input to q into a map with :query and :args fields.
   Also normalizes the query into a map representation."
  [query-input arg-inputs]
  (let [;; Memo key is the query FORM only — map-form inputs carry :args
        ;; (including the DB value); keying on the whole input would pin
        ;; database snapshots in the memo LRU and make every lookup hash
        ;; the argument values.
        qform (if (map? query-input)
                (or (:query query-input) (dissoc query-input :args))
                query-input)
        [query extras] (memoized-form-analysis (if (string? qform) qform (FormIdentity. qform))
                                               #(normalize-query-form qform))
        args (if (and (map? query-input) (contains? query-input :args))
               (do (when (seq arg-inputs)
                     (log/warn :datahike/query-input-ignored {:query query}))
                   (:args query-input))
               arg-inputs)
        _    (check-rules-in-args! query args)]
    (-> {:query query
         ;; Rules ride in as the argument bound to `%`; normalise their
         ;; bodies too, or a self-join inside a rule stays wrong on BOTH
         ;; engines.
         :args (normalize-rules-in-args query args)}
        ;; Options may sit in the query itself, in either syntax. Explicit
        ;; options on an input envelope take precedence over nested options.
        (merge extras)
        (cond-> (map? query-input)
          (merge (select-keys query-input extra-ks)))
        ;; …except `:timeout`, where the envelope must not LOOSEN what
        ;; the query asked for. Every other option is a preference and
        ;; the envelope wins; a deadline is a limit, and
        ;; `*query-timeout-ms*` already documents that "a query's own
        ;; :timeout may shorten this limit but cannot extend it". The
        ;; plain merge let `{:query '[… :timeout 100] … :timeout 100000}`
        ;; run to completion.
        (as-> m (let [a (:timeout extras)
                      b (when (map? query-input) (:timeout query-input))]
                  (if (and a b) (assoc m :timeout (min a b)) m)))
        auto-inject-built-in-rules)))

(defn q [query & inputs]
  #?(:cljs (if (and (map? query) (contains? query :query) (false? (:sync? query)))
             (async (await (raw-q (assoc (normalize-q-input query inputs) ::async? true))))
             (raw-q (normalize-q-input query inputs)))
     :clj (raw-q (normalize-q-input query inputs))))

(defn query-stats [query & inputs]
  (-> query
      (normalize-q-input inputs)
      (assoc :stats? true)
      q))

;; ---------------------------------------------------------------------------
;; Query explain — human-readable plan visualization

#?(:clj (declare ^:private format-plan-ops))

#?(:clj
   (defn- format-op
     "Format a single plan op as a human-readable string with indentation."
     [op indent]
     (let [pad (apply str (repeat indent "  "))
           card (when-let [c (:estimated-card op)] (format " (est. %s rows)" c))]
       (case (:op op)
         :pattern-scan
         (str pad "SCAN " (name (or (:index op) :unknown))
              ;; The source, when it is not the default `$`. Without it a scan
              ;; against a foreign source is indistinguishable from one against
              ;; `$` in the plan output, which is why a multi-source `not-join`
              ;; running its sub-plan on the wrong db looked like a correct plan.
              (when-let [src (:source op)] (str " " src))
              " " (pr-str (:clause op))
              (when-let [si (:schema-info op)]
                (str " [" (when (:ref? si) "ref ")
                     (if (:card-one? si) "card-one" "card-many")
                     (when (:unique? si) " unique")
                     "]"))
              card
              (when (seq (:pushdown-preds op))
                (str "\n" pad "  PUSHDOWN " (pr-str (mapv :clause (:pushdown-preds op))))))

         :entity-group
         (let [scan (:scan-op op)
               merges (:merge-ops op)
               lines [(str pad "ENTITY-GROUP on " (:entity-var op) card)
                      (str pad "  scan: " (pr-str (:clause scan))
                           " [" (name (or (:index scan) :unknown)) "]"
                           (when-let [si (:schema-info scan)]
                             (str " " (if (:card-one? si) "card-one" "card-many")
                                  (when (:unique? si) " unique")
                                  (when (:ref? si) " ref")))
                           (when-let [c (:estimated-card scan)]
                             (format " est=%d" (long c))))]]
           (str (clojure.string/join "\n" lines)
                (when (seq merges)
                  (str "\n" (clojure.string/join "\n"
                                                 (map-indexed
                                                  (fn [i m]
                                                    (str pad "  merge[" i "]: " (pr-str (:clause m))
                                                         (when-let [si (:schema-info m)]
                                                           (str " [" (if (:card-one? si) "card-one" "card-many")
                                                                (when (:ref? si) " ref") "]"))
                                                         (when (:anti? m) " [ANTI]")
                                                         (when-let [c (:estimated-card m)]
                                                           (format " est=%d" (long c)))))
                                                  merges))))
                (when (seq (:pushdown-preds scan))
                  (str "\n" pad "  pushdown: "
                       (pr-str (mapv :clause (:pushdown-preds scan)))))))

         :predicate
         (str pad "FILTER " (pr-str (:clause op))
              (when-let [s (:estimated-selectivity op)]
                (format " (sel=%.2f)" (double s))))

         :function
         (str pad "BIND " (pr-str (:clause op)))

         :or
         (str pad "OR" card "\n"
              (clojure.string/join "\n"
                                   (map-indexed
                                    (fn [i branch]
                                      (str pad "  branch[" i "]:\n"
                                           (format-plan-ops (:ops branch) (+ indent 2))))
                                    (:branches op))))

         :or-join
         (str pad "OR-JOIN " (pr-str (:join-vars op)) card "\n"
              (clojure.string/join "\n"
                                   (map-indexed
                                    (fn [i branch]
                                      (str pad "  branch[" i "]:\n"
                                           (format-plan-ops (:ops branch) (+ indent 2))))
                                    (:branches op))))

         :not
         (str pad "NOT\n"
              (format-plan-ops (:ops (:sub-plan op)) (+ indent 1)))

         :not-join
         (str pad "NOT-JOIN " (pr-str (:join-vars op)) "\n"
              (format-plan-ops (:ops (:sub-plan op)) (+ indent 1)))

         :recursive-rule
         (let [{:keys [rule-name call-args head-vars scc-rule-names scc-rule-plans]} op
               mutual? (> (count scc-rule-names) 1)]
           (str pad "RECURSIVE-RULE " rule-name
                " call-args=" (pr-str call-args)
                (when head-vars (str " head-vars=" (pr-str head-vars)))
                (when mutual? (str " [MUTUAL SCC: " (pr-str scc-rule-names) "]"))
                "\n"
                (clojure.string/join "\n"
                                     (mapcat
                                      (fn [rn]
                                        (let [{:keys [head-vars base-plans rec-clause-versions]}
                                              (get scc-rule-plans rn)]
                                          (concat
                                           [(str pad "  " rn " head-vars=" (pr-str head-vars))]
                                           [(str pad "    base-plans: " (count base-plans))]
                                           (map-indexed
                                            (fn [i bp]
                                              (str pad "      [" i "]:\n"
                                                   (format-plan-ops (:ops bp) (+ indent 4))))
                                            base-plans)
                                           [(str pad "    clause-versions: " (count rec-clause-versions))]
                                           (map-indexed
                                            (fn [i cv]
                                              (str pad "      [" i "]:\n"
                                                   (format-plan-ops (:ops cv) (+ indent 4))))
                                            rec-clause-versions))))
                                      scc-rule-names))))

         :rule-lookup
         (str pad "RULE-LOOKUP " (:rule-name op)
              " " (pr-str (:call-args op))
              " mode=" (name (:mode op))
              card)

         :passthrough
         (str pad "PASSTHROUGH (legacy) " (pr-str (:clause op)))

         ;; default
         (str pad (name (:op op)) " " (pr-str (:clause op)) card)))))

#?(:clj
   (defn- format-plan-ops [ops indent]
     (clojure.string/join "\n"
                          (map #(format-op % indent) ops))))

;; explain is defined later in the file (after memoized-parse-query, Context, etc.)

;; Utilities

(defn- guarded-tuple-width
  "Width of one engine-copied tuple. Non-counted inputs are inspected only up
   to the structural limit, before an array or vector of that width is made."
  [operator tuple]
  (if (or (counted? tuple) (da/array? tuple))
    (let [width (count tuple)]
      (resource/check-size! operator (resource/tuple-slots width))
      width)
    (loop [xs (seq tuple), width 0]
      (if xs
        (let [width (inc width)]
          (resource/check-size! operator (resource/tuple-slots width))
          (recur (next xs) width))
        width))))

(defn- retaining-tuples-xform
  "Guard one retained output. Policy and mutable state belong to reducing-fn
   application, so a reusable xform never captures another execute's policy.
   Duplicate filtering belongs before this sink when the output is distinct."
  [operator]
  (fn [rf]
    (if-not resource/*max-intermediate-slots*
      rf
      (let [account (resource/account operator)]
        (fn
          ([] (rf))
          ([result] (rf result))
          ([result tuple]
           (resource/reserve! account
                              (resource/tuple-slots (guarded-tuple-width operator tuple)))
           (rf result tuple)))))))

(defn distinct-tuples
  "Remove tuples equal after `vec`, preserving their original representation."
  ([tuples]
   (into [] (comp (distinct-tuples)
                  (retaining-tuples-xform :distinct-tuples-output)) tuples))
  ([]
   (fn [rf]
     (if-not resource/*max-intermediate-slots*
       ;; Like a standard stateful transducer, own the set per application,
       ;; rather than letting a reusable xform retain the previous run's keys.
       (let [step ((distinct) (fn [_ _] true))]
         ((filter #(step false (vec %))) rf))
       (let [seen (volatile! #{})
             account (resource/account :distinct-tuples-seen)]
         (fn
           ([] (rf))
           ([result] (rf result))
           ([result tuple]
            (let [width (guarded-tuple-width :distinct-tuple-key tuple)
                  key (vec tuple)]
              (if (contains? @seen key)
                result
                (do (resource/reserve! account (resource/tuple-slots width))
                    (vswap! seen conj key)
                    (rf result tuple)))))))))))

(defn seqable?
  #?@(:clj [^Boolean [x]]
      :cljs [^boolean [x]])
  (and (not (string? x))
       #?(:cljs (or (cljs.core/seqable? x)
                    (da/array? x))
          :clj (or (seq? x)
                   (instance? Seqable x)
                   (nil? x)
                   (instance? Iterable x)
                   (da/array? x)
                   (instance? Map x)))))

(defn intersect-keys [attrs1 attrs2]
  (set/intersection (set (keys attrs1))
                    (set (keys attrs2))))

(defn concatv [& xs]
  (into [] cat xs))

(defn same-keys? [a b]
  (and (= (count a) (count b))
       (every? #(contains? b %) (keys a))
       (every? #(contains? b %) (keys a))))

(defn- looks-like? [pattern form]
  (cond
    (= '_ pattern)
    true
    (= '[*] pattern)
    (sequential? form)
    (symbol? pattern)
    (= form pattern)
    (sequential? pattern)
    (if (= (last pattern) '*)
      (and (sequential? form)
           (every? (fn [[pattern-el form-el]] (looks-like? pattern-el form-el))
                   (map vector (butlast pattern) form)))
      (and (sequential? form)
           (= (count form) (count pattern))
           (every? (fn [[pattern-el form-el]] (looks-like? pattern-el form-el))
                   (map vector pattern form))))
    :else ;; (predicate? pattern)
    (pattern form)))

(defn source? [sym]
  (and (symbol? sym)
       (= \$ (first (name sym)))))

(defn free-var? [sym]
  (and (symbol? sym)
       (= \? (first (name sym)))))

(defn attr? [form]
  (or (keyword? form) (string? form)))

(defn lookup-ref? [form]
  ;; Using looks-like? here is quite inefficient.
  ;; A list is a lookup ref too, as in Datomic and `dbu/entid`.
  (and (sequential? form)
       (= 2 (count form))
       (attr? (first form))))

(defn entid? [x]  ;; See `dbu/entid for all forms that are accepted
  (or (attr? x)
      (lookup-ref? x)
      (dbu/numeric-entid? x)
      (keyword? x)))

;; Relation algebra
;; ONE implementation of each, in datahike.query.relation: the planner joins
;; through that namespace and this engine through this one, and two copies drift
;; (see tuple-key-fn below). #1154 sped up the copies here while the default
;; engine kept reading tuples through reflection.
(def ^:private tget rel/tget)

(def join-tuples rel/join-tuples)

(def sum-rel rel/sum-rel)

(defn simplify-rel [rel]
  (rel/->Relation (:attrs rel) (distinct-tuples (:tuples rel))))

(defn- prod-rel-empty
  "FALSE: no columns and no tuples — annihilates any join it takes part in."
  []
  (rel/->Relation {} []))

(defn prod-rel
  ([] (rel/->Relation {} [(da/make-array 0)]))
  ([rel1 rel2]
   (let [output (resource/account :product-output)
         attrs1 (keys (:attrs rel1))
         attrs2 (keys (:attrs rel2))
         idxs1 (to-array (map (:attrs rel1) attrs1))
         idxs2 (to-array (map (:attrs rel2) attrs2))
         slots (when output (resource/tuple-slots (+ (alength idxs1) (alength idxs2))))]
     (rel/->Relation
      (zipmap (concat attrs1 attrs2) (range))
      (persistent!
       (reduce
        (fn [acc t1]
          (when *query-cancel* (check-cancel! *query-cancel*))
          (reduce (fn [acc t2]
                    (resource/reserve! output slots)
                    (conj! acc (join-tuples t1 idxs1 t2 idxs2)))
                  acc (:tuples rel2)))
        (transient []) (:tuples rel1)))))))

(defn- unify-rel-plan
  "The attr-map-derived half of `unify-rel`: nil when the two relations share no
   variable (so `prod-rel` applies), otherwise the output attr map, the two
   column-index arrays and the equality obligations.

   Separated from the tuple loop because `bind-by-fn` unifies once per tuple
   while this depends only on the two attr maps — and the binding form fixes
   rel2's, so it is identical for every tuple of a call."
  [attrs1 attrs2]
  (let [shared (filterv #(contains? attrs1 %) (keys attrs2))]
    (when (seq shared)
      (let [keys1 (vec (keys attrs1))
            only2 (filterv #(not (contains? attrs1 %)) (keys attrs2))]
        {:attrs (zipmap (concat keys1 only2) (range))
         :idxs1 (to-array (map attrs1 keys1))
         :idxs2 (to-array (map attrs2 only2))
         ;; [index in rel1, index in rel2] for every shared variable
         :obligations (mapv (fn [v] [(attrs1 v) (attrs2 v)]) shared)}))))

(defn- unify-rel-with-plan
  "The tuple loop of `unify-rel`, given the plan from `unify-rel-plan`."
  [plan rel1 rel2]
  (let [output (resource/account :unification-output)
        #?(:clj ^objects idxs1 :cljs idxs1) (:idxs1 plan)
        #?(:clj ^objects idxs2 :cljs idxs2) (:idxs2 plan)
        obligations (:obligations plan)
        tuples2 (:tuples rel2)
        slots (when output (resource/tuple-slots (+ (alength idxs1) (alength idxs2))))]
    (rel/->Relation
     (:attrs plan)
     (persistent!
      (reduce
       (fn [acc t1]
         (reduce (fn [acc t2]
                   ;; `a=`, not `=`: a byte array (or any value-array type) is a
                   ;; VALUE here, and Clojure's `=` compares those by identity —
                   ;; so an obligation between two equal-content arrays failed and
                   ;; the row was silently dropped. Every other equality in the
                   ;; engine already goes through an array-aware comparison.
                   (if (every? (fn [[i1 i2]] (a= (get t1 i1) (get t2 i2)))
                               obligations)
                     (do (resource/reserve! output slots)
                         (conj! acc (join-tuples t1 idxs1 t2 idxs2)))
                     acc))
                 acc tuples2))
       (transient []) (:tuples rel1))))))

(defn- prod-rel-plan
  "The attr-map-derived half of `prod-rel`, in the shape of the non-nil result
   of `unify-rel-plan` (without obligations)."
  [attrs1 attrs2]
  (let [k1 (keys attrs1)
        k2 (keys attrs2)]
    {:attrs (zipmap (concat k1 k2) (range))
     :idxs1 (to-array (map attrs1 k1))
     :idxs2 (to-array (map attrs2 k2))
     :obligations nil}))

(defn- join-tuples-into!
  "Join the one tuple T1 with every tuple of TUPLES2 under PLAN (from
   `unify-rel-plan` or `prod-rel-plan`), conj!-ing the survivors onto ACC."
  [acc plan t1 tuples2 output]
  (let [#?(:clj ^objects idxs1 :cljs idxs1) (:idxs1 plan)
        #?(:clj ^objects idxs2 :cljs idxs2) (:idxs2 plan)
        obligations (:obligations plan)
        slots (when output (resource/tuple-slots (+ (alength idxs1) (alength idxs2))))]
    (reduce (fn [acc t2]
              (if (every? (fn [[i1 i2]] (a= (tget t1 i1) (tget t2 i2))) obligations)
                (do (resource/reserve! output slots)
                    (conj! acc (join-tuples t1 idxs1 t2 idxs2)))
                acc))
            acc tuples2)))

(defn unify-rel
  "Like `prod-rel`, except that a variable present in BOTH relations is an
   equality obligation rather than a second column: the pair is kept only when
   the two values agree, and the result carries one column for it.

   `prod-rel` builds its attr map with `(zipmap (concat attrs1 attrs2) (range))`,
   so a repeated variable resolves to the SECOND relation's column — the later
   binding silently overwrites the earlier one. That is wrong wherever the
   variable was already bound: `[?e :name ?v] [(get-else $ ?e :nick \"zzz\") ?v]`
   asks for the entities whose nick equals their name, and overwriting answers
   with every entity instead, asserting a `?v` the database never contained.
   Datomic unifies here, and datahike already unifies for a variable repeated
   inside a single clause (#912/#913).

   Falls through to `prod-rel` when nothing is shared, which is the common case."
  [rel1 rel2]
  (if-let [plan (unify-rel-plan (:attrs rel1) (:attrs rel2))]
    (unify-rel-with-plan plan rel1 rel2)
    (prod-rel rel1 rel2)))

;; built-ins

(defn- translate-for [db a]
  (if (and (-> db dbi/-config :attribute-refs?) (keyword? a))
    (dbi/ref-for db a :no-match)
    a))

(defn- -differ? [& xs]
  (let [l (count xs)]
    (not= (take (/ l 2) xs) (drop (/ l 2) xs))))

(defn- lookup-arg? [e]
  (and (sequential? e) (= 2 (count e)) (keyword? (first e))))

(defn- resolve-entity-arg
  "Resolve an entity argument that may be a lookup ref. Every other entity
   position in a query accepts one; `get-else`/`get-some` passed it straight to
   `search`, which cast it to a number and threw a ClassCastException — both
   for a literal `[(get-else $ [:uid \"u1\"] :attr d) ?v]` and for an entity
   arriving as a scalar `:in` lookup-ref binding.

   Returns `::unresolvable` for a lookup ref naming no entity. That case MUST
   NOT reach `search`: a nil entity there matches every datom of the attribute
   and `first` wins, so a miss silently returned some other entity's value."
  [db e]
  (if (lookup-arg? e)
    (or (dbu/entid db e) ::unresolvable)
    e))

(defn- check-default! [else-val]
  (when (nil? else-val)
    (log/raise "get-else: nil default value is not supported" {:error :query/where})))

(defn- -get-else [db e a else-val]
  (check-default! else-val)
  (let [e' (resolve-entity-arg db e)]
    (if (= ::unresolvable e')
      else-val
      (if-some [datom (first (dbi/search db [e' (translate-for db a)]))]
        (:v datom)
        else-val))))

(defn- attribute-value [db datom]
  [(if (keyword? (:a datom))
     (:a datom)
     (dbi/ident-for db (:a datom) :error-on-missing))
   (:v datom)])

(defn- -get-some [db e & attrs]
  (when (seq attrs)
    (let [eid (resolve-entity-arg db e)]
      (when-not (= ::unresolvable eid)
        (loop [xs attrs]
          (when xs
            (if-some [datom (first (dbi/search db [eid (translate-for db (first xs))]))]
              (attribute-value db datom)
              (recur (next xs)))))))))

(defn- -missing?
  [db e a]
  (nil? (get (de/entity db e) a)))

(defn- and-fn [& args]
  (reduce (fn [_a b]
            (if b b (reduced b))) true args))

(defn- or-fn [& args]
  (reduce (fn [_a b]
            (if b (reduced b) b)) nil args))

(defn- if-fn
  "Select between already evaluated values, using Clojure truthiness."
  ([test then] (if test then nil))
  ([test then else] (if test then else)))

(defprotocol CollectionOrder
  (-strictly-decreasing? [x more])
  (-decreasing? [x more])
  (-strictly-increasing? [x more])
  (-increasing? [x more]))

(extend-protocol CollectionOrder

  #?(:clj Number :cljs number)
  (-strictly-decreasing? [x more] (and #?@(:cljs [(every? number? more)]) (apply < x more)))
  (-decreasing? [x more] (and #?@(:cljs [(every? number? more)]) (apply <= x more)))
  (-strictly-increasing? [x more] (and #?@(:cljs [(every? number? more)]) (apply > x more)))
  (-increasing? [x more] (and #?@(:cljs [(every? number? more)]) (apply >= x more)))

  #?(:clj Date :cljs js/Date)
  (-strictly-decreasing? [x more] #?(:clj (reduce (fn [res [d1 d2]] (if (.before ^Date d1 ^Date d2)
                                                                      res
                                                                      (reduced false)))
                                                  true (map vector (cons x more) more))
                                     :cljs (and (every? inst? more) (apply < x more))))
  (-decreasing? [x more] #?(:clj (reduce (fn [res [d1 d2]] (if (.after ^Date d1 ^Date d2)
                                                             (reduced false)
                                                             res))
                                         true (map vector (cons x more) more))
                            :cljs (and (every? inst? more) (apply <= x more))))
  (-strictly-increasing? [x more] #?(:clj (reduce (fn [res [d1 d2]] (if (.after ^Date d1 ^Date d2)
                                                                      res
                                                                      (reduced false)))
                                                  true (map vector (cons x more) more))
                                     :cljs (and (every? inst? more) (apply > x more))))
  (-increasing? [x more] #?(:clj (reduce (fn [res [d1 d2]] (if (.before ^Date d1 ^Date d2)
                                                             (reduced false)
                                                             res))
                                         true (map vector (cons x more) more))
                            :cljs (and (every? inst? more) (apply >= x more))))

  #?(:clj Object :cljs default)
  (-strictly-decreasing? [x more] (reduce (fn [res [v1 s2]] (if (neg? (compare  v1 s2))
                                                              res
                                                              (reduced false)))
                                          true (map vector (cons x more) more)))

  (-decreasing? [x more] (reduce (fn [res [v1 v2]] (if (pos? (compare v1 v2))
                                                     (reduced false)
                                                     res))
                                 true (map vector (cons x more) more)))

  (-strictly-increasing? [x more] (reduce (fn [res [v1 v2]] (if (pos? (compare v1 v2))
                                                              res
                                                              (reduced false)))
                                          true (map vector (cons x more) more)))

  (-increasing? [x more] (reduce (fn [res [v1 v2]] (if (neg? (compare v1 v2))
                                                     (reduced false)
                                                     res))
                                 true (map vector (cons x more) more))))

(defn- lesser? [& args]
  (-strictly-decreasing? (first args) (rest args)))

(defn- lesser-equal? [& args]
  (-decreasing? (first args) (rest args)))

(defn- greater? [& args]
  (-strictly-increasing? (first args) (rest args)))

(defn- greater-equal? [& args]
  (-increasing? (first args) (rest args)))

(defn -min
  ([coll] (reduce (fn [acc x]
                    (if (neg? (compare x acc))
                      x acc))
                  (first coll) (next coll)))
  ([n coll]
   (vec
    (reduce (fn [acc x]
              (cond
                (< (count acc) n)
                (sort compare (conj acc x))
                (neg? (compare x (last acc)))
                (sort compare (conj (butlast acc) x))
                :else acc))
            [] coll))))

(defn -max
  ([coll] (reduce (fn [acc x]
                    (if (pos? (compare x acc))
                      x acc))
                  (first coll) (next coll)))
  ([n coll]
   (vec
    (reduce (fn [acc x]
              (cond
                (< (count acc) n)
                (sort compare (conj acc x))
                (pos? (compare x (first acc)))
                (sort compare (conj (next acc) x))
                :else acc))
            [] coll))))

(defn- value=
  "`=` for query predicates, over datahike VALUES.

   A byte/float/double array is a value here — the index comparator says so,
   and after the binding-seam work `[?e :ba ?v] [?e :bau ?v]` correctly selects
   the entities whose two arrays hold the same bytes. Clojure's `=` compares
   arrays by IDENTITY, so the EXPLICIT spelling of that same equality,
   `[(= ?v ?w)]`, answered `#{}` for those very rows — two spellings of one
   question disagreeing. `not=` was the dangerous direction: it ADMITTED every
   row it should have excluded.

   Variadic like `=`: every argument must equal the first."
  ([_] true)
  ([x y] (a= x y))
  ([x y & more] (and (a= x y) (every? #(a= x %) more))))

(defn- value-not=
  "`not=` over datahike values — the complement of `value=`."
  ([_] false)
  ([x y] (not (a= x y)))
  ([x y & more] (not (apply value= x y more))))

(def ^:private value-built-ins
  ;; These operations depend on the keyed values and the query's database.
  {'= value=, '== ==, 'not= value-not=, '!= value-not=, '< lesser?, '> greater?, '<= lesser-equal?, '>= greater-equal?
   '+ +, '- -, '* *, '/ /, 'quot quot, 'rem rem, 'mod mod, 'inc inc, 'dec dec, 'max -max, 'min -min
   'zero? zero?, 'pos? pos?, 'neg? neg?, 'even? even?, 'odd? odd?, 'compare datom/compare-value
   'true? true?, 'false? false?, 'nil? nil?, 'some? some?, 'not not, 'and and-fn, 'or or-fn, 'if if-fn
   'identity identity, 'meta meta, 'name name, 'namespace namespace, 'type type
   'vector vector, 'list list, 'set set, 'hash-map hash-map, 'array-map array-map
   'count count, 'range range, 'not-empty not-empty, 'empty? empty, 'contains? contains?, 'subs subs
   '-differ? -differ?, 'get-else -get-else, 'get-some -get-some, 'missing? -missing?, 'ground identity
   'before? lesser?, 'after? greater?, 'tuple vector, 'untuple identity})

#?(:cljs
   (defn ^:no-doc direct-q
     "A query clause consumes values. Only the outer request selects suspension."
     [query & inputs]
     (raw-q (normalize-q-input query inputs))))

(def built-ins
  (let [read-q #?(:clj q :cljs direct-q)]
    (merge value-built-ins
           {'rand rand, 'rand-int rand-int, 'complement complement, 'identical? identical?
            'str str, 'pr-str pr-str, 'print-str print-str, 'println-str println-str, 'prn-str prn-str
            're-find re-find, 're-matches re-matches, 're-seq re-seq
            'q read-q, 'datahike.query/q read-q, #'datahike.query/q read-q})))

(def clj-core-built-ins
  "The functions a query may name without the caller binding
   `datahike.query.resolve/*symbol-resolver*`; see `datahike.query.resolve/safe-fns`."
  qr/safe-fns)

;; Register built-ins with execute module for CLJS (breaks circular dep)
#?(:cljs (execute/register-built-ins! built-ins clj-core-built-ins))

;; Aggregate contract (validated against Datomic peer 1.0.7387, see the
;; conformance test in query-aggregates-test):
;;   avg, variance, stddev  -> DOUBLE. Datomic returns 18.0 / 62.0 / 7.874…,
;;                             never a Long or a Ratio.
;;   variance, stddev       -> POPULATION (÷n). A Datalog aggregate applies to
;;                             the complete answer set, so that set IS the
;;                             population — and it is the only total choice: a
;;                             one-element group gives 0.0, where the sample
;;                             estimator gives NaN (Datomic: 0.0).
;;   median                 -> DOUBLE for numbers, whether the count is odd or
;;                             even. A DELIBERATE departure from Datomic, which
;;                             returns 2 for the median of [1 2 3 4] because it
;;                             averages the two middle values in their own
;;                             numeric type: a median is a central-tendency
;;                             statistic and real-valued in general, and
;;                             truncating it would be inconsistent with avg,
;;                             which Datomic itself returns as a double. The odd
;;                             case is a double too, so the TYPE does not depend
;;                             on how many rows happened to match — and so the
;;                             columnar delegate, which computes in doubles, can
;;                             answer it. A non-numeric median (instants, say)
;;                             has no real-valued reading and is returned as is.
;;   sum, min, max, count   -> exact / type-preserving.
;; Any fast path may only claim an aggregate it provably computes this way.
(defn- exact->double
  "The NEAREST double to `x`, which may be an exact Ratio.

   `(double ratio)` is `Ratio.doubleValue`, and that goes through
   BigDecimal with `MathContext/DECIMAL64` -- sixteen significant
   digits, not the nearest double:

     (double (/ 4615 28))  =>  164.8214285714286
     (/ 4615.0 28)         =>  164.82142857142858   <- the nearest double

   So `avg` over longs lost the last digit against every other engine:
   SQLite, PostgreSQL's float8 and IEEE division all answer the second.
   Dividing two doubles is correctly rounded by IEEE whenever both are
   exactly representable, which covers every numerator and denominator
   up to 2^53; beyond that, forty digits of decimal division make a
   wrong final rounding practically impossible."
  [x]
  #?(:clj
     (if (ratio? x)
       (let [n (numerator x) d (denominator x)]
         (if (and (<= (abs n) 9007199254740992)
                  (<= (abs d) 9007199254740992))
           (/ (double n) (double d))
           (.doubleValue (.divide (bigdec n) (bigdec d)
                                  (java.math.MathContext. 40)))))
       (double x))
     :cljs (double x)))

(defn- neumaier-sum
  "Kahan-Babuska-Neumaier summation. The running compensation covers the
   case the plain Kahan form loses, where the next term is larger in
   magnitude than the accumulator.

   Gives the same double for any permutation of `vs`, which is the
   point: a query's join order is a property of the PLAN, so a naive
   float sum makes the last digits of an answer depend on how the
   planner happened to order the work."
  ^double [vs]
  (loop [vs (seq vs) sum 0.0 c 0.0]
    (if-not vs
      (+ sum c)
      (let [v (double (first vs))
            t (+ sum v)
            c (+ c (if (>= (Math/abs sum) (Math/abs v))
                     (+ (- sum t) v)
                     (+ (- v t) sum)))]
        (recur (next vs) t c)))))

(def ^:private value-aggregates
  (letfn [(sum [coll]
            ;; Compensated for FLOATS, exact for everything else.
            ;; `(reduce + 0 coll)` over doubles loses terms that are
            ;; small beside the running total -- summing 1e16 with four
            ;; 1s answers 1e16 -- and which terms are lost depends on
            ;; the order the plan produced. Integers, ratios and
            ;; BigDecimals are already exact and must not be routed
            ;; through a double, which would lose precision past 2^53.
            (if (some double? coll)
              (neumaier-sum coll)
              (reduce + 0 coll)))
          (avg [coll] (exact->double (/ (sum coll) (count coll))))
          (median
            [coll]
            (let [terms (sort coll)
                  size (count coll)
                  med (bit-shift-right size 1)]
              (if (even? size)
                (exact->double (/ (+ (nth terms (dec med)) (nth terms med)) 2))
                (let [m (nth terms med)]
                  (if (number? m) (double m) m)))))
          (variance
            [coll]
            (let [mean (avg coll)
                  sum (sum (for [x coll
                                 :let [delta (- x mean)]]
                             (* delta delta)))]
              (exact->double (/ sum (count coll)))))
          (stddev
            [coll]
            (#?(:cljs js/Math.sqrt :clj Math/sqrt) (variance coll)))]
    {'avg            avg
     'median         median
     'variance       variance
     'stddev         stddev
     'distinct       set
     'min            -min
     'max            -max
     'sum            sum
     'count          count
     'count-distinct (fn [coll] (count (distinct coll)))}))

(def built-in-aggregates
  (assoc value-aggregates
         'rand (fn
                 ([coll] (rand-nth coll))
                 ([n coll] (vec (repeatedly n #(rand-nth coll)))))
         'sample (fn [n coll] (vec (take n (shuffle coll))))))

(defn parse-rules [rules]
  (let [rules (if (string? rules) (edn/read-string rules) rules) ;; for datahike.js interop
        groups (group-by ffirst rules)]
    (doseq [name (keys groups)
            :when (logical-clause-heads name)]
      (log/raise "Rule name " name " is reserved for a logical clause. "
                 "Rename the rule and its calls, for example to app/" name "."
                 {:error :query/rules :rule name}))
    (doseq [[name [branch & others]] groups
            other others
            :when (not= (analyze/rule-signature (first branch))
                        (analyze/rule-signature (first other)))]
      (log/raise "Inconsistent rule signature for " name
                 {:error :query/rules :rule name}))
    groups))

;; ============================================================================
;; Built-in bitemporal rules
;; ============================================================================
;;
;; Four rules that consumers can use directly in `:where` without
;; passing `:in $ %` rules. They operate over the system attrs
;; `:db.valid/from` / `:db.valid/to` (commit 1 of bitemporal-v1) and
;; degrade gracefully when `:db.valid/to` is absent (treated as +∞).
;;
;; The rules expand to:
;;   1. an AVET pattern on `:db.valid/from`,
;;   2. a `get-else` for `:db.valid/to` with a `9999-12-31` default,
;;   3. two `.compareTo` predicates against the user-provided time-points.
;;
;; *Performance note*: place the rule call EARLY in `:where`. Even
;; with the planner, clause order dominates — the rule's AVET-seek
;; pattern needs to run before downstream patterns that join on the
;; same ?tx. (A future planner pass will auto-reorder; today the
;; convention is "vt-predicate first".)

(def built-in-rules
  "Bitemporal rules pre-installed on every Context. User-supplied
   rules (via `:in $ %`) override built-ins on name collision.

   The `<` `<=` `>` `>=` predicates dispatch on Date via the
   `CollectionOrder` protocol, so the rules can use them directly —
   no `.compareTo` boilerplate."
  (parse-rules
   '[;; valid-at ?tx ?at — half-open membership: vf <= at < vt
     [(valid-at ?tx ?at)
      [?tx :db.valid/from ?vf]
      [(get-else $ ?tx :db.valid/to #inst "9999-12-31T23:59:59.999-00:00") ?vt]
      [(<= ?vf ?at)]
      [(> ?vt ?at)]]
     ;; valid-between ?tx ?from ?to — tx's window intersects [?from, ?to)
     ;; non-empty intersection iff vf < to AND vt > from
     [(valid-between ?tx ?from ?to)
      [?tx :db.valid/from ?vf]
      [(get-else $ ?tx :db.valid/to #inst "9999-12-31T23:59:59.999-00:00") ?vt]
      [(< ?vf ?to)]
      [(> ?vt ?from)]]
     ;; valid-during ?tx ?from ?to — tx's window is CONTAINED in [?from, ?to)
     [(valid-during ?tx ?from ?to)
      [?tx :db.valid/from ?vf]
      [(get-else $ ?tx :db.valid/to #inst "9999-12-31T23:59:59.999-00:00") ?vt]
      [(>= ?vf ?from)]
      [(<= ?vt ?to)]]
     ;; period-overlaps? — Allen-relation alias for valid-between
     [(period-overlaps? ?tx ?from ?to)
      (valid-between ?tx ?from ?to)]

     ;; ----- Allen interval predicates (4-arg, generic) ---------------------
     ;; Each takes two half-open intervals `[?af, ?at)` and `[?bf, ?bt)`
     ;; and asserts the Allen relation. Generic over any orderable type
     ;; the `<` / `<=` / `>` / `>=` predicates dispatch on (java.util.Date
     ;; via CollectionOrder, java.lang.Long, etc.). Use for
     ;; application-domain interval comparisons (lease vs contract dates,
     ;; not just the bitemporal axis). Mirrors stratum's 4-arg SQL
     ;; functions (OVERLAPS, EQUALS_PERIOD, CONTAINS_PERIOD, …).
     [(interval-overlaps? ?af ?at ?bf ?bt)
      [(< ?af ?bt)]
      [(< ?bf ?at)]]
     [(interval-equals? ?af ?at ?bf ?bt)
      [(= ?af ?bf)]
      [(= ?at ?bt)]]
     ;; A contains B: A.from <= B.from AND A.to >= B.to
     [(interval-contains? ?af ?at ?bf ?bt)
      [(<= ?af ?bf)]
      [(>= ?at ?bt)]]
     ;; A strictly contains B: A.from < B.from AND A.to > B.to
     [(interval-strictly-contains? ?af ?at ?bf ?bt)
      [(< ?af ?bf)]
      [(> ?at ?bt)]]
     ;; A precedes B: A's end at-or-before B's start (touching allowed)
     [(interval-precedes? ?af ?at ?bf ?bt)
      [(<= ?at ?bf)]]
     [(interval-strictly-precedes? ?af ?at ?bf ?bt)
      [(< ?at ?bf)]]
     ;; A immediately precedes B (A meets B): A.end == B.from
     [(interval-immediately-precedes? ?af ?at ?bf ?bt)
      [(= ?at ?bf)]]
     ;; A succeeds B: A's start at-or-after B's end (touching allowed)
     [(interval-succeeds? ?af ?at ?bf ?bt)
      [(>= ?af ?bt)]]
     [(interval-strictly-succeeds? ?af ?at ?bf ?bt)
      [(> ?af ?bt)]]
     ;; A immediately succeeds B: A.from == B.to
     [(interval-immediately-succeeds? ?af ?at ?bf ?bt)
      [(= ?af ?bt)]]
     ;; A meets B — alias for interval-immediately-precedes?
     [(interval-meets? ?af ?at ?bf ?bt)
      (interval-immediately-precedes? ?af ?at ?bf ?bt)]
     ;; ----- Allen "anchored-start" / "anchored-end" pairs --------------------
     ;; Allen 1983 names that complete the canonical 13. The 11 above cover
     ;; before/after, meets/met-by (via aliases), overlaps/overlapped-by,
     ;; equals, during/contains. The four below cover starts/started-by and
     ;; finishes/finished-by.
     ;; A starts B: A.from == B.from AND A.to < B.to
     [(interval-starts? ?af ?at ?bf ?bt)
      [(= ?af ?bf)]
      [(< ?at ?bt)]]
     ;; A started-by B: A.from == B.from AND A.to > B.to (inverse of starts?)
     [(interval-started-by? ?af ?at ?bf ?bt)
      [(= ?af ?bf)]
      [(> ?at ?bt)]]
     ;; A finishes B: A.to == B.to AND A.from > B.from
     [(interval-finishes? ?af ?at ?bf ?bt)
      [(= ?at ?bt)]
      [(> ?af ?bf)]]
     ;; A finished-by B: A.to == B.to AND A.from < B.from (inverse of finishes?)
     [(interval-finished-by? ?af ?at ?bf ?bt)
      [(= ?at ?bt)]
      [(< ?af ?bf)]]]))

(def ^:private built-in-rule-names
  "Set of rule-head symbols recognised as built-ins. Used by
   `auto-inject-built-in-rules` to detect when a user's query needs
   `%` injected into `:in`."
  (set (keys built-in-rules)))

(defn- where-uses-built-in-rule?
  "True iff any clause in `where-clauses` is a rule invocation whose
   head names a built-in rule. Rule invocations are SEQs (not vectors)
   whose head is a non-special-form symbol."
  [where-clauses]
  (boolean
   (some (fn [clause]
           (and (seq? clause)
                (not (vector? clause))
                (symbol? (first clause))
                (contains? built-in-rule-names (first clause))))
         where-clauses)))

(defn- auto-inject-built-in-rules
  "If the query uses a built-in rule (`valid-at` etc.) but the user
   did NOT declare `%` in `:in`, synthesise the `%` binding and pass
   `[]` as the corresponding arg — `resolve-in`'s `update :rules
   merge` then leaves built-ins available (since Context's `:rules`
   slot is pre-seeded with `built-in-rules`). Transparent to the
   caller."
  [{:keys [query args] :as input}]
  (let [where (:where query)]
    (if (and (where-uses-built-in-rule? where)
             ;; `%` inside `#(...)` is the anonymous fn's first param, so
             ;; `#(= '% %)` would compare `'%` to itself on every call;
             ;; use an explicit fn to test for the literal `%` symbol.
             (not (some (fn [x] (= '% x)) (:in query))))
      (let [in (or (:in query) '[$])
            new-in (vec (conj (vec in) '%))
            ;; Build the flat rule-defs vec from the parsed map.
            built-in-defs (vec (mapcat val built-in-rules))]
        (-> input
            (assoc-in [:query :in] new-in)
            ;; `args` may be a list (from `& varargs` in `q`); `conj` on
            ;; a list prepends — vectorize first so we always append.
            (update :args (fn [a] (conj (vec (or a [])) built-in-defs)))))
      input)))

(defn empty-rel [binding]
  (let [vars (->> (dpi/collect-vars-distinct binding)
                  (map :symbol))]
    (rel/->Relation (zipmap vars (range)) [])))

(defprotocol IBinding
  (in->rel [binding value]))

(defn- scalar-binding-syms
  "The variable symbols of BINDINGS when every one is a plain scalar binding
   with a distinct name, else nil. Such a tuple binding is one flat row."
  [bindings]
  (let [syms (mapv #(when (instance? BindScalar %) (get-in % [:variable :symbol])) bindings)]
    (when (and (every? some? syms) (= (count syms) (count (set syms))))
      syms)))

(defn- fast-coll-rel
  "Relation for a collection binding whose element is a scalar or a flat tuple
   of scalars, built in one pass: the generic path allocates one relation per
   element (and one per tuple column) and folds them with sum-rel / prod-rel.
   Returns nil when the shape or an element is not the simple case, so the
   caller falls back to the generic path (and its error messages)."
  [inner coll]
  (cond
    (instance? BindScalar inner)
    (when-let [sym (get-in inner [:variable :symbol])]
      (rel/->Relation {sym 0}
                      (persistent!
                       (reduce (fn [acc v]
                                 (let [^objects t (da/make-array 1)]
                                   (aset t 0 v)
                                   (conj! acc t)))
                               (transient []) coll))))

    (instance? BindTuple inner)
    (when-let [syms (scalar-binding-syms (:bindings inner))]
      (let [k (count syms)
            ok? (fn [x] (and (seqable? x) (>= (count x) k)))
            tuples (reduce (fn [acc x]
                             (if (ok? x)
                               (let [^objects t (da/make-array k)]
                                 (loop [i 0 s (seq x)]
                                   (when (< i k)
                                     (aset t i (first s))
                                     (recur (inc i) (next s))))
                                 (conj! acc t))
                               (reduced nil)))
                           (transient []) coll)]
        (when tuples
          (rel/->Relation (zipmap syms (range)) (persistent! tuples)))))))

(extend-protocol IBinding
  BindIgnore
  (in->rel [_ _]
    (prod-rel))

  BindScalar
  (in->rel [binding value]
    (when resource/*max-intermediate-slots*
      (resource/check-size! :input-scalar (resource/tuple-slots 1)))
    (let [^objects t (da/make-array 1)]
      (aset t 0 value)
      (rel/->Relation {(get-in binding [:variable :symbol]) 0} [t])))

  BindColl
  (in->rel [binding coll]
    (cond
      (not (seqable? coll))
      (log/raise "Cannot bind value " coll " to collection " (dpi/get-source binding)
                 {:error :query/binding, :value coll, :binding (dpi/get-source binding)})
      (empty? coll)
      (empty-rel binding)
      :else
      (if-not resource/*max-intermediate-slots*
        (or (fast-coll-rel (:binding binding) coll)
            (->> coll
                 (map #(in->rel (:binding binding) %))
                 (reduce sum-rel)))
        ;; A collection is a bag, including duplicate input rows. Append once
        ;; rather than repeatedly copying its already retained prefix via union.
        (let [account (resource/account :input-collection)
              child (:binding binding)]
          (if (instance? BindScalar child)
            ;; The common scalar collection has known width, so admission can
            ;; precede even the candidate tuple's allocation.
            (let [slots (resource/tuple-slots 1)]
              (rel/->Relation
               {(get-in child [:variable :symbol]) 0}
               (into [] (map (fn [value]
                               (resource/reserve! account slots)
                               (let [^objects t (da/make-array 1)]
                                 (aset t 0 value)
                                 t))) coll)))
            (loop [xs (seq coll), attrs nil, tuples (transient [])]
              (if xs
                (let [part (in->rel child (first xs))
                      attrs (or attrs (:attrs part))
                      part (if (= attrs (:attrs part))
                             part
                             (sum-rel (rel/->Relation attrs []) part))
                      tuples (reduce (fn [out tuple]
                                       (resource/reserve!
                                        account (resource/tuple-slots
                                                 (guarded-tuple-width :input-tuple tuple)))
                                       (conj! out tuple))
                                     tuples (:tuples part))]
                  (recur (next xs) attrs tuples))
                (rel/->Relation attrs (persistent! tuples)))))))))

  BindTuple
  (in->rel [binding coll]
    (cond
      (not (seqable? coll))
      (log/raise "Cannot bind value " coll " to tuple " (dpi/get-source binding)
                 {:error :query/binding, :value coll, :binding (dpi/get-source binding)})
      :else
      (let [bindings (:bindings binding)
            ;; Only the required prefix participates in a tuple binding. Avoid
            ;; counting an arbitrary lazy tail solely to validate its arity.
            values (if resource/*max-intermediate-slots*
                     (do (resource/check-size! :input-tuple-prefix
                                               (resource/tuple-slots (count bindings)))
                         (vec (take (count bindings) coll)))
                     coll)]
        (when (< (count values) (count bindings))
          (log/raise "Not enough elements in a collection " coll " to bind tuple " (dpi/get-source binding)
                     {:error :query/binding, :value coll, :binding (dpi/get-source binding)}))
        (reduce prod-rel
                (map #(in->rel %1 %2) bindings values))))))

(def ^:dynamic ^:private *structural-input-vars*
  "Scalar :in vars whose value is written into the clauses because it shapes the
   plan (a variable in attribute position); see resolve-ins."
  #{})

(defn resolve-in [context [binding value]]
  (cond
    (and (instance? BindScalar binding)
         (instance? SrcVar (:variable binding)))
    (update context :sources assoc (get-in binding [:variable :symbol]) value)
    (and (instance? BindScalar binding)
         (instance? RulesVar (:variable binding)))
    ;; Merge user-supplied rules over the built-ins so consumers can
    ;; redefine `valid-at` etc. if they need to.
    (let [rules (rule-graph/lift-nested-recursion (merge (:rules context) (parse-rules value)))]
      (assoc context :rules rules ::tabled-rules (rule-table/tabled-rule-predicate rules)))
    (and (instance? BindScalar binding)
         (instance? Variable (:variable binding)))
    ;; A scalar input stays a binding: a one-row relation, the clauses keep the
    ;; variable, and one cached plan serves every value; the executor seeks and
    ;; prices the pattern through the bound value (see
    ;; execute/execute-plan-prepared). Only a value that shapes the plan is
    ;; written into the clauses: a function, called in clause position, and a
    ;; variable in attribute position.
    (if (or (fn? value)
            ;; only a value that can name an attribute: anything else (nil, a
            ;; string) written into the attribute slot read as a wildcard there
            (and (contains? *structural-input-vars* (get-in binding [:variable :symbol]))
                 (or (keyword? value) (integer? value)
                     ;; an attribute named by lookup ref, e.g. [:db/ident :name]
                     (and (sequential? value) (= 2 (count value)) (keyword? (first value))))))
      (assoc-in context [:consts (get-in binding [:variable :symbol])] value)
      (update context :rels conj (in->rel binding value)))

    ;; Preserve the ordinary collection relation for complete Datalog binding
    ;; semantics, but also expose a native entity bitmap to planned primary
    ;; scans. Candidate rechecks can then seek/semijoin the requested entities
    ;; instead of scanning the full AVET/EAVT relation and joining boxed ids
    ;; afterward. This is an additive JVM fast path; ordinary collections and
    ;; the CLJS sorted-set representation keep the established behavior.
    #?(:clj (and (instance? BindColl binding)
                 (es/entity-bitset? value))
       :cljs false)
    #?(:clj
       (let [entity-var (get-in binding [:binding :variable :symbol])]
         (-> context
             (update :rels conj
                     (in->rel binding (es/entity-bitset-seq value)))
             (update :entity-filters (fnil assoc {}) entity-var value)))
       :cljs context)

    #_(instance? BindColl binding)                          ;; TODO: later
    :else
    (update context :rels conj (in->rel binding value))))

(defn- attribute-position-vars
  "The variables that stand in ATTRIBUTE position of a data pattern anywhere in
   `where`, walking clauses as clauses: into negations, disjunctions and `and`,
   never into a predicate's or function's arguments, where a vector is data
   (`[(some? [[:tag \"x\"] ?x])]` names no attribute). A variable a function
   binds is left out: folding its value into the clauses would write it into
   the function's output position too, which the parser refuses; it stays a
   binding and unifies on the relation path."
  [where]
  (let [found (volatile! #{})
        fn-bound (volatile! #{})
        src? (fn [x] (and (symbol? x) (= \$ (first (name x)))))]
    (letfn [(pattern [form]
              (let [a (second form)]
                (when (and (symbol? a) (= \? (first (name a)))) (vswap! found conj a))))
            (clause [form]
              (cond
                ;; a data pattern, its entity possibly an inline lookup ref
                (analyze/data-pattern? form)
                (pattern (if (src? (first form)) (subvec form 1) form))

                (and (seq? form) (src? (first form))) (clause (rest form))

                (and (seq? form) ('#{not or and} (first form)))
                (run! branch (rest form))

                (and (seq? form) ('#{not-join or-join} (first form)))
                (run! branch (drop 2 form))

                ;; a function binding [(f …) out]: remember what it binds
                (and (vector? form) (= 2 (count form)) (seq? (first form)))
                (vswap! fn-bound into
                        (filter #(and (symbol? %) (= \? (first (name %)))))
                        (tree-seq coll? seq (second form)))

                ;; predicates and rule calls: arguments are not clauses
                :else nil))
            (branch [form]
              ;; an `or` branch may be a vector of clauses
              (if (analyze/branch-group? form)
                (run! clause form)
                (clause form)))]
      (run! clause where))
    (reduce disj @found @fn-bound)))

(defn resolve-ins
  "Bind the :in values. With `where`, a scalar input that names an ATTRIBUTE stays part
   of the query's structure — written into the clauses, as a function-valued input is —
   because the plan depends on which attribute it is: its type, its cardinality, the
   index that serves it. Every other scalar is a value and stays a binding."
  ([context bindings values] (resolve-ins context bindings values nil))
  ([context bindings values where]
   (binding [*structural-input-vars*
             (if (seq where)
               (form-memo [::attribute-vars where] #(attribute-position-vars where))
               #{})]
     (reduce resolve-in context (zipmap bindings values)))))

;; Pattern comparison slots and the implicit source live in datahike.query.relation.

;; One implementation, in datahike.query.relation (see join-tuples).
(def getter-fn rel/getter-fn)

;; ONE implementation, in datahike.query.relation — the planner joins through
;; that namespace and this engine through this one, and when this var carried
;; its own copy the array-key fix landed on the base engine only: a
;; cross-entity-group join on an array value then answered #{} under the
;; DEFAULT engine while the base engine answered correctly.
(def tuple-key-fn rel/tuple-key-fn)

(def hash-attrs rel/hash-attrs)
(def hash-join rel/hash-join)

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

(defn var-mapping [pattern indices]
  (->> (map vector pattern indices)
       (filter (fn [[s _]] (free-var? s)))
       (into {})))

(defn map-consts [context orig-pattern datoms]
  (let [;; Create a map from free var to index
        ;; for the positions in the pattern
        attr->idx (var-mapping orig-pattern (range))
        idx->const (reduce-kv (fn [m k v]
                                (if-let [c (k (:consts context))]
                                  (if (= c (get (first datoms) v)) ;; All datoms have the same format and the same value at position v
                                    m ;; -> avoid unnecessary translations
                                    (assoc m v c))
                                  m))
                              {}
                              attr->idx)]
    (when (seq idx->const)
      (let [rewrite (fn [tuple]
                      (reduce (fn [datom [k v]] (assoc datom k v))
                              (vec (seq tuple)) idx->const))]
        (rel/->Relation attr->idx
                        (if resource/*max-intermediate-slots*
                          (eduction (map (fn [tuple]
                                           (guarded-tuple-width :constant-tuple tuple)
                                           (rewrite tuple))) datoms)
                          (map rewrite datoms)))))))

(defn replace-symbols-by-nil [pattern]
  (mapv #(if (symbol? %) nil %) pattern))

(defn resolve-pattern-eid [db search-pattern]
  (let [first-p (first search-pattern)]
    (if (and (some? first-p)
             (not (symbol? first-p)))
      (when-let [eid (dbu/entid db first-p)]
        (assoc search-pattern 0 eid))
      search-pattern)))

(defn relation-from-datoms-xform []
  (fn [rf]
    (let [convert #?(:cljs (fn [datom]
                             (if (and (some? datom)
                                      (or (instance? datahike.datom/Datom datom)
                                          (.-e datom)))
                               (let [e (.-e ^datahike.datom.Datom datom)
                                     a (.-a ^datahike.datom.Datom datom)
                                     ;; a keyword is re-made from its fqn; under
                                     ;; :attribute-refs? the attribute is a number
                                     ;; and must stay one (it became nil)
                                     a-kw (if (number? a) a (keyword (.-fqn ^clj a)))
                                     v (.-v ^datahike.datom.Datom datom)]
                            ;; tx is sign-encoded with the added flag (retraction => negative
                            ;; raw .-tx). Project the ABS tx (datom-tx) and read added from the
                            ;; sign (datom-added) — using raw .-tx would give retractions a
                            ;; negative ?t that no [?t :db/txInstant] join could ever match.
                                 #js [e a-kw v (datom/datom-tx datom) (datom/datom-added datom)])  ; JS array for goog.array/get
                               datom))
                     :clj (fn [[e a v tx added?]]
                            [e a v tx added?]))
          convert (if resource/*max-intermediate-slots*
                    (fn [datom]
                      (resource/check-size! :datom-tuple (resource/tuple-slots 5))
                      (convert datom))
                    convert)]
      ((comp (map convert) (distinct-tuples)) rf))))

(defn relation-from-datoms [context orig-pattern datoms]
  (or (map-consts context orig-pattern datoms)
      #?(:cljs (let [convert (fn [d]
                               (if (and (some? d)
                                        (or (instance? datahike.datom/Datom d)
                                            (.-e d)))
                                 (let [a (.-a ^datahike.datom.Datom d)
                                       a-kw (keyword (.-fqn ^clj a))]
                                           ;; abs tx + sign-derived added — see
                                           ;; relation-from-datoms-xform.
                                   #js [(.-e ^datahike.datom.Datom d)
                                        a-kw
                                        (.-v ^datahike.datom.Datom d)
                                        (datom/datom-tx d)
                                        (datom/datom-added d)])
                                 d))
                     converted (if-not resource/*max-intermediate-slots*
                                 (mapv convert datoms)
                                 (let [account (resource/account :relation-output)]
                                   (into []
                                         (map (fn [tuple]
                                                (let [datom? (and (some? tuple)
                                                                  (or (instance? datahike.datom/Datom tuple)
                                                                      (.-e tuple)))
                                                      width (if datom?
                                                              5
                                                              (guarded-tuple-width :relation-tuple tuple))]
                                                  ;; This copy has no duplicate candidates:
                                                  ;; admit the retained row before conversion,
                                                  ;; including its attribute-key/array creation.
                                                  (resource/reserve! account (resource/tuple-slots width))
                                                  (convert tuple))))
                                         datoms)))]
                 (rel/->Relation (var-mapping orig-pattern (range))
                                 converted))
         :clj (rel/->Relation (var-mapping orig-pattern (range))
                              datoms))))

(defn matches-pattern? [pattern tuple]
  (loop [tuple tuple
         pattern pattern]
    (if (and tuple pattern)
      (let [t (first tuple)
            p (first pattern)]
        (if (or (symbol? p) (= t p))
          (recur (next tuple) (next pattern))
          false))
      true)))

(defn lookup-pattern-coll [coll pattern orig-pattern]
  (let [attr->idx (var-mapping orig-pattern (range))
        data (filter #(matches-pattern? pattern %) coll)]
    (rel/->Relation
     attr->idx
     (if-not resource/*max-intermediate-slots*
       (mapv to-array data)
       (let [account (resource/account :collection-scan-output)]
         (into []
               (map (fn [tuple]
                      (resource/reserve!
                       account (resource/tuple-slots
                                (guarded-tuple-width :collection-scan-tuple tuple)))
                      (to-array tuple)))
               data))))))

(defn collapse-rels [rels new-rel]
  (loop [rels rels
         new-rel new-rel
         acc []]
    (if-some [rel (first rels)]
      (if (not-empty (intersect-keys (:attrs new-rel) (:attrs rel)))
        (recur (next rels) (hash-join rel new-rel) acc)
        (recur (next rels) new-rel (conj acc rel)))
      (conj acc new-rel))))

(defn- rel-with-attr [context sym]
  (some #(when (contains? (:attrs %) sym) %) (:rels context)))

(defn- context-resolve-val [context sym]
  (if-let [replacement (get (:consts context) sym)]
    replacement
    (when-some [rel (rel-with-attr context sym)]
      (when-some [tuple (first (:tuples rel))]
        (get tuple ((:attrs rel) sym))))))

(defn- rel-contains-attrs? [rel attrs]
  (some #(contains? (:attrs rel) %) attrs))

(defn- rel-prod-by-attrs [context attrs]
  (let [rels (filter #(rel-contains-attrs? % attrs) (:rels context))
        production (reduce prod-rel rels)]
    ;; Identity, not a set: a record's hash walks every tuple of the relation,
    ;; and a relation equal to a selected one has the same attrs, so it was
    ;; selected by the filter above anyway.
    [(update context :rels #(remove (fn [r] (some (fn [x] (identical? r x)) rels)) %)) production]))

(defn -call-fn [context rel f args]
  (rel/tuple-call context (:attrs rel) f args))

(defn filter-by-pred [context clause]
  (let [[[f & args]] clause
        _ (analyze/check-fn-args clause args)
        pred (or (get built-ins f)
                 (qr/*symbol-resolver* f)
                 (context-resolve-val context f)
                 (when (or (fn? f) (var? f)) f)
                 (when (nil? (rel-with-attr context f))
                   (log/raise "Unknown predicate '" f " in " clause " (see datahike.query.resolve/*symbol-resolver*)"
                              {:error :query/where, :form clause, :var f})))
        [context production] (rel-prod-by-attrs context (filter symbol? args))
        new-rel (if pred
                  (let [tuple-pred (-call-fn context production pred args)
                        safe-pred (fn [tuple]
                                    (when *query-cancel* (check-cancel! *query-cancel*))
                                    (try (tuple-pred tuple)
                                         #?(:clj (catch ClassCastException _ false)
                                            :cljs (catch :default e
                                                    (rel/predicate-failure f e)))
                                         #?(:clj (catch IllegalArgumentException _ false))))]
                    (update production :tuples #(filter safe-pred %)))
                  (assoc production :tuples []))]
    (update context :rels conj new-rel)))

#?(:cljs
   (defn- forward-attribute? [a]
     (and (keyword? a) (not= :db/id a) (not (dbu/reverse-ref? a)))))

#?(:cljs
   (defn- async-db-fn [f opts]
     ;; Resolve each entity once. A missed lookup must never become an open
     ;; EAVT bound. get-some stops at the first visible attribute, even false.
     (fn [db e a & more]
       (async
        (when (= f 'get-else) (check-default! (first more)))
        (let [eid (cond
                    (dbu/numeric-entid? e) e
                    (= f 'missing?) (when (or (number? e) (sequential? e) (keyword? e))
                                      (await (dbu/lookup-entid db e nil opts)))
                    (lookup-arg? e) (await (dbu/lookup-entid db e nil opts))
                    :else (throw (ex-info "Unsupported asynchronous entity argument"
                                          {:error :query/unsupported-async :function f})))
              attrs (if (= f 'get-some) (cons a more) [a])
              datom (when eid
                      (loop [xs (seq attrs)]
                        (when xs
                          (let [a (first xs)
                                reverse? (and (= 'missing? f) (keyword? a) (dbu/reverse-ref? a))
                                _ (when-not (or (forward-attribute? a) reverse? (and (= 'missing? f) (= :db/id a)))
                                    (throw (ex-info "Expected a query attribute"
                                                    {:error :query/unsupported-async :attribute a})))
                                attr (dbu/read-attribute db (if reverse? (dbu/reverse-ref a) a))
                                ds (cond
                                     (= :db/id a) [eid]
                                     (nil? attr) nil
                                     reverse? (await (execute/reverse-match db attr eid opts))
                                     :else (await (dbi/datoms db :eavt [eid attr] (assoc opts :limit 1))))]
                            (if (seq ds) (first ds) (recur (next xs)))))))]
          (case f
            get-else (if datom (:v datom) (first more))
            get-some (when datom (attribute-value db datom))
            ;; With an ignored binding, nil drops the row and true retains it.
            missing? (when-not datom true)))))))

(defn- finish-binding [context production binding rels]
  (let [new-rel (if (empty? rels)
                  (unify-rel production (empty-rel binding))
                  (reduce sum-rel rels))
        ;; `contains?`, not `if-let`: a folded constant of FALSE is a
        ;; constant like any other, and truthiness silently dropped the
        ;; obligation — `[(get-else $ ?e :flag false) ?v]` with `?v` bound
        ;; to false then admitted the entities whose flag is TRUE.
        idx->const (let [consts (:consts context)]
                     (reduce-kv (fn [m k v]
                                  (if (contains? consts k)
                                    (assoc m v (get consts k)) ;; different value at v for each tuple
                                    m))
                                {}
                                (:attrs new-rel)))]
    (if (empty? (:tuples new-rel))
      (update context :rels collapse-rels new-rel)
      (-> context ;; filter output binding
          (update :rels collapse-rels
                  (update new-rel
                          :tuples
                          ;; `a=`: an obligation against a CONSTANT is the same
                          ;; value equality as one against a bound variable, and
                          ;; `=` compares arrays by identity — so a byte-array
                          ;; constant never matched an equal-content value.
                          #(filter (fn [tuple]
                                     (every? (fn [[ind c]]
                                               (a= c (get tuple ind)))
                                             idx->const))
                                   %)))))))

(defn- bind-production
  "Invoke once per tuple. The JVM compiles only the direct loop. For
   suspendable calls, capture the account and cancellation before parking
   and restore query bindings for each operation that reads them."
  [context production binding tuple-fn #?@(:cljs [within])]
  (let [attrs1 (:attrs production)
        output (resource/account :function-production)
        cancel *query-cancel*]
    (async+sync #?(:clj true :cljs (nil? within))
                ;; Unify an already bound output instead of overwriting it. Reuse the
                ;; plan and accumulator as long as the binding's attribute map agrees.
                (let [rels
                      (loop [ts (seq (:tuples production))
                             plan-attrs2 nil
                             plan nil
                             acc nil
                             rels []]
                        (if-not ts
                          (if acc
                            (conj rels (rel/->Relation (:attrs plan) (persistent! acc)))
                            rels)
                          (let [_ (when cancel (check-cancel! cancel))
                                tuple (first ts)
                                val (pa/await (tuple-fn tuple))]
                            (if (nil? val)
                              (recur (next ts) plan-attrs2 plan acc rels)
                              (let [r2 #?(:clj (in->rel binding val)
                                          :cljs (if within
                                                  (within in->rel binding val)
                                                  (in->rel binding val)))
                                    attrs2 (:attrs r2)
                                    same? (= attrs2 plan-attrs2)
                                    pl (if same?
                                         plan
                                         (or (unify-rel-plan attrs1 attrs2)
                                             (prod-rel-plan attrs1 attrs2)))
                                    rels (if (and acc (not same?))
                                           (conj rels (rel/->Relation (:attrs plan) (persistent! acc)))
                                           rels)
                                    acc (if (and acc same?) acc (transient []))]
                                (recur (next ts) attrs2 pl
                                       (join-tuples-into! acc pl tuple (:tuples r2) output)
                                       rels))))))]
                  #?(:clj (finish-binding context production binding rels)
                     :cljs (if within
                             (within finish-binding context production binding rels)
                             (finish-binding context production binding rels)))))))

#?(:cljs
   (defn- nested-query [within]
     ;; Normalize once per tuple. Start the inner expression inside the
     ;; caller's deadline, resolver and resource policy, even after a wait.
     (fn [query & args]
       (fn [succeed fail]
         (within (fn []
                   ((raw-q (assoc (normalize-q-input query args) ::async? true)) succeed fail)))))))

(defn bind-by-fn [context clause]
  (let [[[f & args] out] clause
        _ (analyze/check-fn-args clause args)
        binding (dpi/parse-binding out)
        #?@(:cljs [kind (when (::scope context) (execute/call-kind f))
                   within (when (and kind (not= :local kind)) (:within (::scope context)))])
        fun (or #?@(:cljs [(when within
                             (case kind
                               :query (nested-query within)
                               (:pull :pull-many) (dpa/nested-pull (= :pull-many kind) (:read-opts (::scope context)))
                               (async-db-fn f (:read-opts (::scope context)))))])
                (get built-ins f)
                (qr/*symbol-resolver* f)
                (context-resolve-val context f)
                (when (or (fn? f) (var? f)) f)
                (when (nil? (rel-with-attr context f))
                  ;; An AGGREGATE here is a SQL habit, not a typo, and
                  ;; "Unknown function 'sum" sends the reader looking for
                  ;; a missing require or a resolver. Aggregates apply to
                  ;; the grouped result, so they belong in :find.
                  (if (contains? qr/aggregate-names f)
                    (log/raise "'" f "' is an aggregate: aggregates go in "
                               ":find, not :where -- e.g. [:find (" f " ?x) "
                               ":with ?e :where ...]. :where binds values "
                               "row by row, and an aggregate has no value "
                               "until the rows are grouped."
                               {:error :query/where, :form clause, :var f
                                :aggregate f})
                    (log/raise "Unknown function '" f " in " clause " (see datahike.query.resolve/*symbol-resolver*)"
                               {:error :query/where, :form clause, :var f}))))
        attrs (filter symbol? args)
        [context production] (rel-prod-by-attrs context attrs)
        symbols-with-values (into #{}
                                  (mapcat keys)
                                  [(:attrs production)
                                   (:consts context)
                                   (:sources context)])]
      ;; Currently, we can only evaluate this clause if all variables
      ;; in the function call are bound. If not, we return nil which
      ;; is handled by `datahike.tools/resolve-clauses`.
    (when (every? symbols-with-values attrs)
      ;; Engine-level function-invocation count (atom-free): the fn is applied
      ;; once per production tuple, so invocations = (count (:tuples production)).
      ;; Accumulated into the threaded context by fn-symbol; surfaced as result
      ;; metadata. Gated on :count-fns? so normal queries pay nothing.
      (let [context (cond-> context
                      #?(:clj (:count-fns? context)
                         :cljs (and (:count-fns? context) (not= :db-predicate kind)))
                      (update :fn-counts (fn [m] (update (or m {}) f (fnil + 0)
                                                         (count (:tuples production))))))]
        (if fun
          (bind-production context production binding (-call-fn context production fun args)
                           #?@(:cljs [within]))
          (finish-binding context (assoc production :tuples []) binding nil))))))

(defn- split-literal-bindings [clauses]
  (if-some [bindings (not-empty (filterv analyze/literal-function-binding? clauses))]
    [bindings (into [] (remove analyze/literal-function-binding?) clauses)]
    [nil clauses]))

#?(:cljs (declare resolve-async-clause read-async-pattern))

;; A plain `not` may run when one of its variables is bound; the others are
;; local to it. A variable that another clause of the same conjunction binds is
;; not local, however. The `not` has to wait for it, wherever it is written. The
;; same holds for a disjunction with such a `not` in a branch, and for one with
;; a branch that leaves a variable open that another branch binds.

(declare clause-output-vars all-bound? collect-vars branch-clauses)

(defn- not-clause? [clause]
  (and (sequential? clause)
       (= 'not (if (source? (first clause)) (second clause) (first clause)))))

(defn- outputs-of [clauses]
  (into #{} (comp (remove not-clause?) (mapcat clause-output-vars)) clauses))

(declare open-vars)

(defn- clause-open-vars
  "The variables that `clause` needs from its siblings, if they bind them: those
   that a plain `not` in it reads and that it does not bind itself, and those
   that only some branches of a disjunction bind."
  [clause]
  (let [[head & body] (if (source? (first clause)) (rest clause) clause)
        of-branches (fn [branches]
                      (let [branches (mapv branch-clauses branches)
                            outputs (mapv outputs-of branches)]
                        (into (reduce disj (into #{} cat outputs) (reduce set/intersection outputs))
                              (mapcat open-vars) branches)))]
    (case head
      not     (collect-vars body)
      and     (open-vars body)
      or      (of-branches body)
      or-join (into #{} (filter (collect-vars (first body))) (of-branches (rest body)))
      nil)))

(defn- unmet-vars
  "For each clause its `clause-open-vars`, split into those that its siblings
   bind and the others: `[awaited open]`, or nil if it has none."
  [clauses]
  (let [open (mapv clause-open-vars clauses)]
    (when (some not-empty open)
      (let [outputs (mapv #(if (not-clause? %) #{} (set (clause-output-vars %))) clauses)]
        (into []
              (map-indexed (fn [i vars]
                             (when (seq vars)
                               ;; not its own outputs: it can't wait for itself
                               (let [bound? (into #{} cat (assoc outputs i #{}))]
                                 [(into #{} (filter bound?) vars) (into #{} (remove bound?) vars)]))))
              open)))))

(defn- open-vars [clauses]
  (into #{} (mapcat second) (unmet-vars (vec clauses))))

(defn- mark-awaited
  "Note on each clause which of its `clause-open-vars` its siblings bind. The
   note stays when the clauses are later run in parts, as in a rule body."
  [clauses]
  (let [clauses (vec clauses)]
    (if-some [unmet (unmet-vars clauses)]
      (mapv (fn [clause [awaited :as vars]]
              (if (and vars (nil? (::awaits (meta clause))))
                (vary-meta clause assoc ::awaits awaited)
                clause))
            clauses unmet)
      clauses)))

(defn- awaiting?
  "True for a clause that a sibling still has to bind a variable for."
  [context clause]
  (boolean (when-some [vars (not-empty (::awaits (meta clause)))]
             (not (all-bound? context vars)))))

(defn- release-awaiting
  "For clauses of which none can run: drop the notes that hold them up, or
   return nil if there are none. Disjunctions go first, since they may bind what
   a `not` awaits. With only `not`s left, nothing can bind the awaited variables
   any more, so they are local after all."
  [context clauses]
  (let [release (fn [release?]
                  (when (some #(and (release? %) (awaiting? context %)) clauses)
                    (mapv #(if (release? %) (vary-meta % assoc ::awaits #{}) %) clauses)))]
    (or (release (complement not-clause?))
        (when (every? not-clause? clauses) (release not-clause?)))))

(defn- resolve-marked [resolver context clauses]
  (let [[bindings body] (split-literal-bindings clauses)]
    (cond
      #?@(:cljs [(::scope context)
                 (dt/resolve-available resolve-async-clause context (if bindings (into bindings body) body) false)])
      :else (dt/resolve-available (fn [context clause]
                                    (when-not (awaiting? context clause) (resolver context clause)))
                                  (reduce resolver context bindings) body))))

(defn- resolve-conjunction [resolver context clauses]
  (async+sync #?(:clj true :cljs (nil? (::scope context)))
              (loop [context context clauses (mark-awaited clauses)]
                (let [[result pending] (pa/await (resolve-marked resolver context clauses))]
                  (if-some [released (release-awaiting result pending)]
                    (recur result released)
                    [result pending])))))

;;; RULES

(defn rule? [context clause]
  (and (sequential? clause)
       (contains? (:rules context)
                  (if (source? (first clause))
                    (second clause)
                    (first clause)))))

(def rule-seqid (atom 0))

(defn expand-rule [clause context _used-args]
  (let [[rule & call-args] clause
        seqid (swap! rule-seqid inc)
        branches (get (:rules context) rule)
        call-args-new (map #(if (free-var? %) % (symbol (str "?__auto__" seqid "_" %2)))
                           call-args
                           (range))
        consts (->> (map vector call-args-new call-args)
                    (filter (fn [[new old]] (not= new old)))
                    (into {}))]
    [(for [branch branches
           :let [[head & clauses] branch
                 replacements (zipmap (analyze/rule-params head) call-args-new)]]
       (keep (fn [c]
               (let [c' (analyze/rename-rule-vars c replacements seqid)]
                 (when-not (analyze/collapsed-identity-obligation? c c') c')))
             clauses))
     consts]))

(defn remove-pairs [xs ys]
  (let [pairs (->> (map vector xs ys)
                   (remove (fn [[x y]] (= x y))))]
    [(map first pairs)
     (map second pairs)]))

(defn rule-gen-guards [rule-clause used-args]
  (let [[rule & call-args] rule-clause
        prev-call-args (get used-args rule)]
    (for [prev-args prev-call-args
          :let [[call-args prev-args] (remove-pairs call-args prev-args)]]
      [(concat ['-differ?] call-args prev-args)])))

(defn walk-collect [form pred]
  (let [res (atom [])]
    (walk/postwalk #(do (when (pred %) (swap! res conj %)) %) form)
    @res))

(defn collect-vars [clause]
  (set (walk-collect clause free-var?)))

(defn split-guards
  "Split `guards` into those whose variables are bound once `clauses` have run
   in `context`, and the others."
  [context clauses guards]
  (let [bound-vars (into (rel/context-bound-vars context) (mapcat clause-output-vars) clauses)
        pred (fn [[[_ & args]]] (every? #(or (not (free-var? %)) (bound-vars %)) args))]
    [(filter pred guards)
     (remove pred guards)]))

(defn- tabled-rule? [context clause]
  (when-let [eligible (::tabled-rules context)]
    (eligible (if (source? (first clause)) (second clause) (first clause)))))

(defn- solve-rule-prefix [context clause clauses]
  (let [run #(resolve-marked resolve-clause % clauses)]
    (if (:stats context)
      (let [result (dqs/update-ctx-with-stats
                    context clause
                    (fn [ctx]
                      (let [[result pending] (run (assoc ctx :stats []))]
                        (assoc result :stats (:stats ctx) ::pending pending
                               :tmp-stats {:type :solve :clauses clauses
                                           :branches (:stats result)}))))]
        [(dissoc result ::pending) (::pending result)])
      (run context))))

(defn- expand-rule-stack [context clause]
  (let [final-attrs (filter free-var? clause)
        final-attrs-map (zipmap final-attrs (range))
        stats? (:stats context)
        empty-rels? (fn [ctx]
                      (some #(empty? (:tuples %)) (:rels ctx)))
        collect-branch (fn [prefix-context rel]
                         (let [tuples (if resource/*max-intermediate-slots*
                                        (collect prefix-context final-attrs)
                                        (-collect prefix-context final-attrs))]
                           (sum-rel rel (rel/->Relation final-attrs-map tuples))))
        ;; Rows that differ only in variables local to the rule are now equal.
        ;; Kept, they would multiply at each join that follows.
        finish (fn [rel] (update context :rels collapse-rels (rel/distinct-rel rel)))
        #?@(:cljs [within (or (:within (::scope context)) (fn [f & args] (apply f args)))])]
    (async+sync
     #?(:clj true :cljs (nil? (::scope context)))
     (loop [stack (list {:prefix-context context
                         :clauses [clause]
                         :pending-guards {}
                         :clause clause})
            rel (rel/->Relation final-attrs-map [])
            tmp-stats []]
      ;; The relational rule solver expands subgoals top-down and had no
      ;; cancellation check, so a rule with no finite proof tree — a cycle plus
      ;; an unbounded counter, say — could not be interrupted. That matters more
      ;; now: the planner DECLINES rules whose recursion it cannot bound to this
      ;; solver, so this is where such a rule ends up.
       (check-cancel! (:cancel context))
       (if-some [frame (first stack)]
         (let [[clauses [rule-clause & next-clauses]]
               (split-with #(or (not (rule? context %)) (tabled-rule? context %)) (:clauses frame))]
           (if (nil? rule-clause)

            ;; no rules -> expand, collect, sum
             (let [[prefix-context pending] (pa/await (solve-rule-prefix (:prefix-context frame) (:clause frame) clauses))
                   released (release-awaiting prefix-context pending)]
               (cond
                 released
                 (recur (cons (assoc frame :prefix-context prefix-context :clauses released) (next stack))
                        rel tmp-stats)

                 (empty? pending)
                 (let [result #?(:clj (collect-branch prefix-context rel)
                                 :cljs (within collect-branch prefix-context rel))
                       new-stats (conj tmp-stats (last (:stats prefix-context)))]
                   (recur (next stack) result new-stats))))

            ;; has rule -> add guards -> check if dead -> expand rule -> push to stack, recur
             (let [source (when (source? (first rule-clause)) (first rule-clause))
                   call (if source (next rule-clause) rule-clause)
                   [rule & call-args] call
                  ;; The same predicate on two sources denotes two relations.
                   guard-key (if source [source rule] rule)
                  ;; Only a call nested in an equal one is redundant. An equal
                  ;; call before it in the same body is not.
                   enclosing (::enclosing-calls (meta rule-clause))
                   guards (rule-gen-guards (cons guard-key call-args) enclosing)
                   [active-gs pending-gs] (split-guards (:prefix-context frame) clauses
                                                        (concat guards (:pending-guards frame)))]
               (if (some #(= % '[(-differ?)]) active-gs)     ;; trivial always false case like [(not= [?a ?b] [?a ?b])]

                ;; this branch has no data, just drop it from stack
                 (recur (next stack) rel tmp-stats)

                 (let [prefix-clauses (concat clauses active-gs)
                       [prefix-context pending] (pa/await (solve-rule-prefix (:prefix-context frame) (:clause frame) prefix-clauses))
                       new-stats (conj tmp-stats (last (:stats prefix-context)))
                       required (analyze/required-call-vars (get (:rules context) rule) call-args)]
                   (cond
                     (empty-rels? prefix-context)

                    ;; this branch has no data, just drop it from stack
                     (recur (next stack) rel new-stats)

                    ;; Give the remaining clauses a chance to supply the inputs,
                    ;; just as resolve-clauses does outside a rule body.
                     (and (seq required) (not (all-bound? prefix-context required)))
                     (let [progress? (> (count prefix-clauses) (count pending))
                           deferred (+ (if progress? 0 (:deferred frame 0)) (count pending) 1)
                           remaining (concat next-clauses pending [rule-clause])]
                      ;; A whole pass without progress defers this call to its
                      ;; enclosing conjunction. Never project a partially solved branch.
                       (when (< deferred (count remaining))
                         (recur (cons (assoc frame :prefix-context prefix-context
                                             :clauses remaining :deferred deferred)
                                      (next stack))
                                rel new-stats)))

                     :else
                     (let [enclosing (update enclosing guard-key (fnil conj []) call-args)
                           [branches rule-consts] (expand-rule call context enclosing)]
                       (recur (concat
                               (for [branch branches]
                                 (let [[bindings body] (split-literal-bindings branch)
                                       body (if bindings (into bindings body) body)
                                      ;; Only the callee inherits the qualifier. The
                                      ;; continuation already has the caller's scope.
                                       body (if source
                                              (mapv #(if (source? (first %)) % (cons source %)) body)
                                              body)
                                       body (mapv #(if (rule? context %)
                                                     (vary-meta % assoc ::enclosing-calls enclosing)
                                                     %)
                                                  (mark-awaited body))]
                                   {:prefix-context (update prefix-context :consts merge rule-consts)
                                    :clauses (concatv body (if (seq pending) (concat pending next-clauses) next-clauses))
                                    :pending-guards pending-gs
                                    :clause branch}))
                               (next stack))
                              rel
                              new-stats))))))))
         (cond-> #?(:clj (finish rel) :cljs (within finish rel))
           stats? (assoc :tmp-stats {:type :rule
                                     :branches tmp-stats})))))))

(defn solve-rule [context clause]
  (if (tabled-rule? context clause)
    (rule-table/solve context clause
                      {:eval-clause (fn [context clause]
                                      (when-not (awaiting? context clause) (-resolve-clause context clause)))
                       :prepare-body mark-awaited
                       :collect collect})
    (expand-rule-stack context clause)))

(defn- value-lookup? [source attr v]
  (and v (rel/ref-slot? source attr) (or (lookup-ref? v) (attr? v))))

(defn- tx-lookup? [tx]
  (or (keyword? tx) (lookup-ref? tx)))

(defn resolve-pattern-lookup-entity-id
  #?(:cljs ([source e error-code] (resolve-pattern-lookup-entity-id source e error-code nil)))
  ([source e error-code #?@(:cljs [opts])]
   (async+sync #?(:clj true :cljs (nil? opts))
               (cond
                 (dbu/numeric-entid? e) e
                 (or (lookup-ref? e) (attr? e))
                 (pa/await (dbu/entid-strict source e error-code #?@(:cljs [opts])))
                 (symbol? e) e
                 :else (or error-code (log/raise "Invalid entid" {:error :entity-id/syntax :entity-id e}))))))

(defn- resolve-attribute-slot [source a error-code]
  (let [attr (rel/attribute-slot-value source a nil)]
    (if (and (nil? attr) (some? a))
      (or error-code
          (throw (ex-info "Entity id does not name an attribute" {:attribute a})))
      attr)))

(def ^:private lookup-miss #?(:clj (Object.) :cljs (js-obj)))

#?(:cljs
   (defn- read-attribute-slot [db a missing opts]
     ;; A numeric attribute on a keyword-backed index needs a page read.
     ;; Resolve it before the shared value-slot test inspects the schema.
     (async+sync (nil? opts)
                 (let [a (if (and opts (rel/lookup-ref-shape? a))
                           (or (when (dbu/is-attr? db (first a) :db/unique)
                                 (pa/await (dbu/lookup-entid db a nil opts))) missing)
                           a)]
                   (if (and opts (number? a) (not (:attribute-refs? (dbi/-config db))))
                     (or (when (and (integer? a) (<= 1 a const/emax))
                           (:v (first (pa/await (dbi/datoms db :eavt [a :db/ident] (assoc opts :limit 1))))))
                         missing)
                     (resolve-attribute-slot db a missing))))))

(defn resolve-pattern-lookup-refs
  "Translate only entity-bearing slots, preserving pattern length and wildcards."
  ([source pattern] (resolve-pattern-lookup-refs source pattern nil))
  #?(:cljs ([source pattern error-code] (resolve-pattern-lookup-refs source pattern error-code nil)))
  ([source pattern error-code #?@(:cljs [opts])]
   (async+sync #?(:clj true :cljs (nil? opts))
               (if (dbu/db? source)
                 (let [attr (when (< 1 (count pattern))
                              (let [a (second pattern) missing (or error-code lookup-miss)]
                                #?(:clj (resolve-attribute-slot source a missing)
                                   :cljs (pa/await (read-attribute-slot source a missing opts)))))]
                   (dt/with-destructured-vector pattern
                     e (pa/await (resolve-pattern-lookup-entity-id source e error-code #?@(:cljs [opts])))
                     a attr
                     v (if (value-lookup? source attr v)
                         (pa/await (dbu/entid-strict source v error-code #?@(:cljs [opts])))
                         v)
                     tx (if (tx-lookup? tx)
                          (pa/await (dbu/entid-strict source tx error-code #?@(:cljs [opts])))
                          tx)
                     added added))
                 pattern))))

(defn good-lookup-refs? [pattern]
  (if (coll? pattern)
    (not-any? #(identical? % lookup-miss) pattern)
    (not (identical? lookup-miss pattern))))

(defn resolve-pattern-lookup-refs-or-nil
  "This function works just like `resolve-pattern-lookup-refs` but if there is an error it returns `nil` instead of throwing an exception. This is used to reject patterns with variables substituted for invalid values.

  For instance, take the query

  (d/q '[:find ?e
      :in $ [?e ...]
      :where [?e :friend 3]]
     db [1 2 3 \"A\"])

  in the test `datahike.test.lookup-refs-test/test-lookup-refs-query`.

  According to this query, the variable `?e` can be either `1`, `2`, `3` or `\"A\"`
  but \"A\" is not a valid entity.

  The query engine will evaluate the pattern `[?e :friend 3]`. For the strategies
  `identity` and `select-simple`, no substitution will be performed in this pattern.
  Instead, they will ask for all tuples from the database and then filter them, so
  the fact that `?e` can be bound to an impossible entity id `\"A\"` is not a problem.

  But with the strategy `select-all`, the substituted pattern will become 

  [\"A\" :friend 3]

  and the result contains the private lookup-miss marker in its entity slot.
  The unit test is currently written to simply ignore illegal illegal entity ids
  such as \"A\" and therefore, we handle that by letting this function return nil
  in those cases.
  "
  [source pattern]
  (let [result (resolve-pattern-lookup-refs source pattern lookup-miss)]
    (when (good-lookup-refs? result)
      result)))

(defn- pattern-slots [source pattern entity-slot]
  (let [[e a v tx] pattern]
    (cond-> {}
      (free-var? e) (assoc e entity-slot)
      (free-var? tx) (assoc tx entity-slot)
      (and
       (free-var? v)
       (rel/ref-slot? source a)) (assoc v entity-slot)
      (and (free-var? a) (free-var? v) (not= a v)) (assoc v a)
      (free-var? a) (assoc a :attribute))))

(defn limit-rel [rel vars]
  (let [attrs (select-keys (:attrs rel) vars)]
    ;; An empty relation still makes a branch false after projection.
    (when (or (seq attrs) (empty? (:tuples rel)))
      (assoc rel :attrs attrs))))

(defn limit-context
  "`context` as a scope sees it that declares `vars`. A constant of another name
   is hidden as well: in the scope, that name is a local variable. A function
   from :in is called, not bound, and stays visible."
  [context vars]
  (let [declared (set vars)]
    (assoc context
           :rels (->> (:rels context)
                      (keep #(limit-rel % vars)))
           :consts (into {} (filter (fn [[v value]] (or (declared v) (fn? value))))
                         (:consts context)))))

(defn- union-branch-rels
  "Union the per-branch relations of an `or` / `or-join`.

   A branch relation with NO columns is a truth value, not a row set: one empty
   tuple means the branch holds for every row of the enclosing context, zero
   tuples means it holds for none. That happens whenever a branch constrains
   none of the disjunction's visible vars — a negation evaluated with nothing
   bound, or a branch whose last free var the :in fold consumed.

   `sum-rel` cannot express that: it refuses to union relations with different
   attrs. So decide the boolean cases here — a satisfied column-less branch
   makes the whole disjunction unconstraining (return nil, meaning \"add no
   restriction\"), an unsatisfied one contributes nothing — and only union the
   branches that actually carry columns."
  [rels]
  (let [column-less? (fn [r] (empty? (:attrs r)))
        satisfied-boolean? (fn [r] (and (column-less? r) (seq (:tuples r))))
        with-columns (remove column-less? rels)]
    (cond
      (some satisfied-boolean? rels) nil
      (seq with-columns) (reduce sum-rel with-columns)
      ;; every branch was a column-less FALSE: the disjunction holds for no row
      :else (prod-rel-empty))))

(defn- outer-values-rel
  "The values the enclosing context binds `v` to, as a one-column relation; nil when it
   binds none."
  [context v]
  (if (contains? (:consts context) v)
    (rel/->Relation {v 0} [[(get (:consts context) v)]])
    (when-some [r (some #(when (contains? (:attrs %) v) %) (:rels context))]
      (let [g (getter-fn (:attrs r) v)]
        (rel/->Relation {v 0} (into [] (comp (map g) (distinct) (map vector)) (:tuples r)))))))

(defn- align-branch-rels
  "Give every branch relation of an `or-join` the same columns before they are unioned.

   A branch need not mention every declared var: `(or-join [?e ?x] [?e :name ?x]
   [?e :group \"g1\"])` constrains `?x` in its first branch only. The second branch then
   holds for EVERY value the surrounding query binds `?x` to, so its relation is extended
   with those values. Without this the two branches had different columns and the union
   raised \"Can't sum relations with different attrs\" — while the planner and Datomic
   answer the query. A var no branch-external binding exists for is left alone and the
   union still raises: nothing says what it ranges over."
  [context rels]
  (let [with-columns (remove #(empty? (:attrs %)) rels)
        all-vars (into #{} (mapcat #(keys (:attrs %))) with-columns)]
    (if (every? #(= all-vars (set (keys (:attrs %)))) with-columns)
      rels
      (map (fn [r]
             (if (empty? (:attrs r))
               r
               (reduce (fn [r v]
                         (if-some [outer (outer-values-rel context v)]
                           (hash-join r outer)
                           r))
                       r
                       (remove (set (keys (:attrs r))) all-vars))))
           rels))))

(defn- join-rels
  "Join a set of relations into one. The unit relation (no columns, one empty
   tuple) is the identity, so an EMPTY set joins to it — which is what every
   caller means: \"nothing has been bound yet\", i.e. one empty row, not \"no
   rows\". `(reduce hash-join …)` over zero relations threw an arity-0
   ArityException instead, and the guard had been added at two of the four call
   sites — `not` and `not-join` — while `or` and `or-join` still crashed on a
   leading disjunction containing a negation."
  [rels]
  (if (seq rels) (reduce hash-join rels) (prod-rel)))

(defn- split-rels-by-vars
  "Split relations into those that bind a negated var and those that can
   pass through independently. Joining the latter would multiply every
   candidate row of the negation."
  [rels vars]
  (let [vars (set vars)
        related? (fn [rel] (boolean (some vars (keys (:attrs rel)))))]
    [(filterv related? rels) (filterv (complement related?) rels)]))

(defn all-bound?
  "True iff every var in `vars` is currently bound in `context`."
  [context vars]
  (set/subset? (set vars) (rel/context-bound-vars context)))

(defn some-bound?
  "True iff at least one var in `vars` is currently bound in `context`."
  [context vars]
  (boolean (seq (set/intersection (set vars) (rel/context-bound-vars context)))))

(def check-all-bound rel/check-all-bound)

(defn check-some-bound [context vars form]
  (when (empty? (set/intersection vars (rel/context-bound-vars context)))
    (log/raise "Insufficient bindings: none of " vars " is bound in " form
               {:error :query/where
                :form form})))

(defn resolve-context [context clauses]
  (let [[context pending] (resolve-conjunction resolve-clause context clauses)]
    (if (seq pending)
      (log/raise "Cannot resolve any more clauses" {:clauses pending})
      context)))

(defn- resolve-body [context clauses]
  (async+sync #?(:clj true :cljs (nil? (::scope context)))
              (let [[context pending] (pa/await (resolve-conjunction resolve-clause context clauses))]
                (when (empty? pending) context))))

(defn tuple-var-mapper [rel]
  (let [attrs (:attrs rel)
        key-fn-pairs (into []
                           (map (juxt identity (partial getter-fn attrs)))
                           (keys attrs))]
    (fn [tuple]
      (into {}
            (map (fn [[k f]] [k (f tuple)]))
            key-fn-pairs))))

(def rel-product-unit (rel/->Relation {} [[]]))

(defn bound-symbol-map
  "Given a sequential collection of relations, return a map where every key is a symbol of a variable and every value is a map with the keys `:relation-index` and `:tuple-element-index`. The key `:relation-index` is associated with the index of the relation where the variable occurs and the key `:tuple-element-index` is associated with the index of the location in the clause where the symbol occurs."
  [rels]
  (into {} (for [[rel-index rel] (map-indexed vector rels)
                 [sym tup-index] (:attrs rel)]
             [sym {:relation-index rel-index
                   :tuple-element-index tup-index}])))

(defn normalize-pattern
  "Takes a pattern and returns a new pattern with exactly five elements, filling in any missing ones with nil."
  [[e a v tx added?]]
  [e a v tx added?])

(defn replace-unbound-symbols-by-nil [bsm pattern]
  (normalize-pattern
   (mapv #(when-not (and (symbol? %) (not (contains? bsm %)))
            %)
         pattern)))

(defn search-index-mapping
  "Returns a sequence of maps with index-information for a subset of e, a, v, tx. The `strategy-vec` argument is a vector of four elements corresponding to e, a, v, tx respectively. Every such element can be either `:substitute`, `:filter` or `nil` depending on how the corresponding element in the pattern should be used. The `clean-pattern` is argument is a vector with the elements corresponding to e, a, v, tx. The argument `selected-strategy-symbol` can be either `:substitute`, `:filter` or `nil` and is used to filter e, a, v, tx based on the value of `:strategy-vec`."
  [{:keys [strategy-vec clean-pattern bsm]}
   selected-strategy-symbol]
  {:pre [(= 4 (count strategy-vec))]}
  (let [pattern (normalize-pattern clean-pattern)]
    (for [[pattern-element-index
           pattern-var
           strategy-symbol] (map vector (range) pattern strategy-vec)
          :when (= selected-strategy-symbol strategy-symbol)
          :let [m (bsm pattern-var)]
          :when m]
      (assoc m :pattern-element-index pattern-element-index))))

(defn substitution-relation-indices
  "Returns the set of indices of relations that have symbols that are substituted for actual values in the pattern before index lookup."
  [context]
  (into #{}
        (map :relation-index)
        (search-index-mapping context :substitute)))

(defn filtering-relation-indices
  "Returns the set of indices of relations that have symbols that will be used for filtering the datoms returned from the inex lookup."
  [context subst-inds]
  (into #{}
        (comp (map :relation-index)
              (remove subst-inds))
        (search-index-mapping context :filter)))

(defn index-feature-extractor
  "Given a set of indices referring to elements in a sequential container such as a datom or vector, construct a function that returns a value computed from such a sequential container such that two different values returned from that function are equal if and only if their corresponding values at those indices are equal. Optionally takes a function that can remap the selected elements."
  ([inds include-empty?]
   (index-feature-extractor inds include-empty? (fn [_ x] x)))
  ([inds include-empty? replacer]
   (let [first-index (first inds)]
     (case (count inds)
       0 (when include-empty?
           (fn
             ([] [nil])
             ([_] nil)))
       1 (fn
           ([] [first-index])
           ([x] (wrap-comparable (replacer first-index (nth x first-index)))))
       (fn
         ([] inds)
         ([x]
          (mapv #(wrap-comparable (replacer % (nth x %))) inds)))))))

(defn extend-predicate1 [predicate feature-extractor ref-feature]
  (if (nil? feature-extractor)
    predicate
    (if predicate
      (fn [datom]
        (let [feature (feature-extractor datom)]
          (if (= ref-feature feature)
            (predicate datom)
            false)))
      (fn [datom]
        (= ref-feature (feature-extractor datom))))))

(defn predicate-from-set [s]
  (case (count s)
    0 (fn [_] false)
    1 (let [y (first s)]
        (fn [x] (= x y)))
    (fn [x] (contains? s x))))

(defn extend-predicate [predicate feature-extractor features]
  {:pre [#?(:clj (or (set? features) (instance? HashSet features))
            :cljs (set? features))]}
  (let [this-pred (predicate-from-set features)]
    (if (nil? feature-extractor)
      predicate
      (if predicate
        (fn
          ([] (conj (predicate) [(feature-extractor) features]))
          ([datom]
           (let [feature (feature-extractor datom)]
             (if (this-pred feature)
               (predicate datom)
               false))))
        (fn
          ([] [(feature-extractor) features])
          ([datom]
           (this-pred (feature-extractor datom))))))))

(defn resolve-pattern-lookup-ref-at-index
  [source clean-attribute pattern-index pattern-value error-code]
  (let [a clean-attribute]
    (case (int pattern-index)
      0 (resolve-pattern-lookup-entity-id source pattern-value error-code)
      1 (resolve-attribute-slot source pattern-value error-code)
      2 (if (value-lookup? source a pattern-value)
          (dbu/entid-strict source pattern-value error-code)
          pattern-value)
      3 (if (tx-lookup? pattern-value)
          (dbu/entid-strict source pattern-value error-code)
          pattern-value)
      4 pattern-value
      ;; Indices 0-4 are the datom positions (e, a, v, tx, added). A larger
      ;; index reaches here only when the caller passes a `:tuple-element-index`
      ;; — a var's position in a WIDE relation tuple (e.g. a multi-source query
      ;; whose driving relation joined several entity-groups) — rather than a
      ;; pattern position. Such a position is not a datom slot, so it can never
      ;; be a resolvable pattern lookup-ref: return the value unchanged.
      ;; (Previously this threw "No matching clause: N", crashing the legacy
      ;; engine on variable-attribute cross-source patterns.)
      pattern-value)))

(defn lookup-ref-replacer
  ([context] (lookup-ref-replacer context lookup-miss))
  ([{:keys [source clean-pattern]} error-value]
   (let [[_ attribute _ _] clean-pattern]
     (if source
       (if (dbu/db? source)
         (fn [index pattern-value]
           (resolve-pattern-lookup-ref-at-index source
                                                attribute
                                                index
                                                pattern-value
                                                error-value))
         (fn [_i x] x))
       (fn [_ x] x)))))

(defn- generate-substitution-xform-code [pred-expr
                                         datom-predicate-symbol
                                         filter-feature-symbol
                                         pmask
                                         substituted-pattern-and-filter-feature-pairs]
  (let [pattern-symbols (repeatedly 5 gensym)
        substitution-value-vector (gensym "substitution-value-vector")]
    `(fn [step#]
       (fn
         ([] (step#))
         ([dst-one#] (step# dst-one#))

         ;; This is a higher-arity step function.
         ([dst# ~@pattern-symbols ~datom-predicate-symbol]

          ;; This generates the code that substitutes some of the
          ;; incomping values by values from the relation and calls
          ;; the next step function in the transducer chain.
          (reduce
           (fn [dst-inner# [~substitution-value-vector ~filter-feature-symbol]]
             (step# dst-inner#
                    ~@(map (fn [i sym]
                             (if (nil? i)
                               sym
                               `(nth ~substitution-value-vector ~i)))
                           pmask
                           pattern-symbols)
                    ~pred-expr))
           dst#
           ~substituted-pattern-and-filter-feature-pairs))))))

(defmacro substitution-expansion [substitution-pattern-element-inds
                                  filter-feature-extractor
                                  substituted-pattern-and-filter-feature-pairs]
  (let [datom-predicate-symbol (gensym)
        filter-feature-symbol (gensym)]

    ;; This code generates a tree of `if`-forms for all ordered subsets of
    ;; the sequence `(range 5)` that `substitution-pattern-element-inds`.
    ;; can take. At each leaf of the tree, code is generated for that particular
    ;; subset.
    (dt/range-subset-tree
     5
     substitution-pattern-element-inds

     ;; This function is called at each leaf of the tree.
     ;; `pmast` is a boolean sequence
     (fn [_pinds pmask]

       ;; `branch-expr` is a function that generates the actual
       ;; code given a predicate expression.
       (let [branch-expr (fn [pred-expr]

                           ;; This is the code for the transducer.
                           (generate-substitution-xform-code
                            pred-expr
                            datom-predicate-symbol
                            filter-feature-symbol
                            pmask
                            substituted-pattern-and-filter-feature-pairs))]

         ;; Generate different code depending on whether or not there is a
         ;; `filt-extractor`, meaning that the resulting datoms have to be
         ;; filtered.
         `(if (nil? ~filter-feature-extractor)
            ~(branch-expr datom-predicate-symbol)
            ~(branch-expr `(extend-predicate1 ~datom-predicate-symbol
                                              ~filter-feature-extractor
                                              ~filter-feature-symbol))))))))

#_(instantiate-substitution-xform substitution-pattern-element-inds
                                  filter-feature-extractor
                                  substituted-pattern-and-filter-feature-pairs)

(defn instantiate-substitution-xform [substitution-pattern-element-inds
                                      filter-feature-extractor
                                      substituted-pattern-and-filter-feature-pairs]

  ;; Returns a transducer based on the indices in `substitution-pattern-element-inds`
  (substitution-expansion substitution-pattern-element-inds
                          filter-feature-extractor
                          substituted-pattern-and-filter-feature-pairs))

;; The performance improvement of using this macro has been measured,
;; see comment in single-substition-xform.
(defmacro make-vec-lookup-ref-replacer [range-length]
  (let [inds (gensym)
        replacer (gensym)
        tuple (gensym)
        ex-sym# (if (get-in &env [:ns])
                  'js/Error
                  Exception)]
    `(fn tree-fn# [~replacer ~inds]
       ~(dt/range-subset-tree
         range-length inds
         (fn replacer-fn# [pinds _mask]
           `(fn [~tuple]
              (try
                ~(mapv (fn [index i] `(~replacer ~index (nth ~tuple ~i)))
                       pinds
                       (range))
                (catch ~ex-sym# e#
                  (when (or (resource/limit-exceeded? e#)
                            (:datahike/canceled (ex-data e#))
                            (= :datahike/query-timeout (:type (ex-data e#))))
                    (throw e#))
                  nil))))))))

(def vec-lookup-ref-replacer (make-vec-lookup-ref-replacer 5))

;; The performance improvement of using this macro has been measured,
;; see comment in single-substition-xform.
(defmacro basic-index-selector [max-length]
  (let [inds (gensym)

        obj (gensym)]
    `(fn [~inds]
       (case (count ~inds)
         ~@(mapcat (fn [length]
                     (let [index-symbols (vec (repeatedly length gensym))]
                       [length `(let [~index-symbols ~inds]
                                  (fn [~obj]
                                    ~(mapv
                                      (fn [sym] `(nth ~obj ~sym))
                                      index-symbols)))]))
                   (range (inc max-length)))))))

(def make-basic-index-selector (basic-index-selector 5))

(defn- tuple-filter-extractor [filtered-vars resolve-slot]
  ;; Read from the input tuple, resolve according to the consuming datom slot.
  (let [tuple->slot (into {} (map (juxt :tuple-element-index :pattern-element-index)) filtered-vars)]
    (index-feature-extractor (map :tuple-element-index filtered-vars) true
                             (fn [idx v] (resolve-slot (get tuple->slot idx) v)))))

(defn single-substitution-xform
  "Returns a transducer that substitutes the symbols for a single relation."
  [search-context
   relation-index
   substituted-vars-per-relation
   filtered-vars-per-relation]
  (let [;; This function maps the value at a pattern at a certain index to
        ;; a new value where the lookup-ref has been replaced. If there is an
        ;; error, it returns the lookup-miss marker.
        lrr (lookup-ref-replacer search-context)

        tuples (:tuples (nth (:rels search-context) relation-index))
        substituted-vars (substituted-vars-per-relation relation-index)
        filtered-vars (filtered-vars-per-relation relation-index)
        pattern-substitution-inds (map :tuple-element-index substituted-vars)
        pattern-filter-inds (map :tuple-element-index filtered-vars)

        feature-extractor (tuple-filter-extractor filtered-vars lrr)

        ;; These are the indices of the locations in the pattern that will be substituted
        ;; with values from the tuples in this relation.
        substitution-pattern-element-inds (map :pattern-element-index substituted-vars)

        ;; This function maps the value at a pattern at a certain index to
        ;; a new value where the lookup-ref has been replaced. If there is an error,
        ;; an exception is thrown.
        lrr-ex (lookup-ref-replacer search-context nil)

        ;; This constructs a new pattern given a tuple of values that will be inserted
        ;; at the `substitution-pattern-element-inds`.
        ;;
        ;; Precomputing this function moves some work out of the loop
        ;; and contributes to about 1½ seconds reduction in
        ;; https://gitlab.com/arbetsformedlingen/taxonomy-dev/backend/experimental/datahike-benchmark/
        pattern-from-tuple (vec-lookup-ref-replacer lrr-ex substitution-pattern-element-inds)

        ;; This is a function that simply picks out a subset of the elements from a sequential
        ;; collection, at the indices `pattern-subsitution-inds`.
        ;;
        ;; Precomputing this function moves some work out of the loop
        ;; and contributes to about 2 seconds reduction in
        ;; https://gitlab.com/arbetsformedlingen/taxonomy-dev/backend/experimental/datahike-benchmark/
        select-pattern-substitution-inds (make-basic-index-selector pattern-substitution-inds)

        ;; This is a list of pairs such that:
        ;;
        ;; * The first element is a pattern where variables for this relation have been substituted.
        ;; * The second element is a feature used for filtering the datoms after querying the backend
        ;;
        ;; Using a transducer here (with a transient vector under the hood)
        ;; is about ½ second faster than a doseq-loop that accumulates to
        ;; an ArrayList in the benchmark
        ;; https://gitlab.com/arbetsformedlingen/taxonomy-dev/backend/experimental/datahike-benchmark/
        ;; In other words, there is no use writing imperative code here
        ;; with Java mutable collections.
        pair-account (resource/account :substitution-pairs)
        ;; The pair retains its two references and the structural cells of the
        ;; generated pattern/filter key. Scalar value payloads are not weighed.
        pair-slots (when pair-account
                     (resource/tuple-slots
                      (resource/checked-add 2
                                            (resource/checked-add
                                             (count substitution-pattern-element-inds)
                                             (count pattern-filter-inds)))))
        make-pair (fn [tuple]
                    (let [feature (feature-extractor tuple)]
                      (when (good-lookup-refs? feature)
                        (when-let [k (-> tuple
                                         select-pattern-substitution-inds
                                         pattern-from-tuple)]
                          [k feature]))))
        substituted-pattern-and-filter-feature-pairs
        (if-not pair-account
          (into [] (keep make-pair) tuples)
          (into []
                (keep (fn [tuple]
                        (resource/check-size! :substitution-pair pair-slots)
                        (let [feature (feature-extractor tuple)]
                          (when (good-lookup-refs? feature)
                            (when-let [k (-> tuple
                                             select-pattern-substitution-inds
                                             pattern-from-tuple)]
                              (resource/reserve! pair-account pair-slots)
                              [k feature])))))
                tuples))

        filter-feature-extractor (index-feature-extractor
                                  (map :pattern-element-index filtered-vars)
                                  false
                                  lrr)]

    ;; This expression will produce an `xform` that performs the substitutions for
    ;; this relation.
    (instantiate-substitution-xform substitution-pattern-element-inds
                                    filter-feature-extractor
                                    substituted-pattern-and-filter-feature-pairs)))

(defn search-context? [x]
  (assert (map? x))
  (let [{:keys [bsm clean-pattern rels strategy-vec]} x]
    (assert bsm)
    (assert clean-pattern)
    (assert rels)
    (assert strategy-vec))
  true)

(defn compute-per-rel-map [search-context rel-inds strat-symbol]
  {:pre [(search-context? search-context)]}
  (->> strat-symbol
       (search-index-mapping search-context)
       (filter (comp rel-inds :relation-index))
       (group-by :relation-index)))

(defn clean-pattern-before-substitution [pattern subst-map]
  (let [subst-pattern-positions (into #{}
                                      (comp cat (map :pattern-element-index))
                                      (vals subst-map))]
    (into []
          (map-indexed (fn [i x]
                         (cond
                           (subst-pattern-positions i) x
                           (symbol? x) nil
                           :else x)))
          pattern)))

(defn initialization-and-substitution-xform
  "Returns a transducer that performs all subsitutions possible given the relations with indices `rel-inds`."
  [search-context substituted-relation-inds]
  {:pre [(map? search-context)
         (set? substituted-relation-inds)]}
  (let [;; We refer to relations by their index in the vector in the context.
        substituted-vars-per-relation (compute-per-rel-map search-context
                                                           substituted-relation-inds
                                                           :substitute)

        filtered-vars-per-relation (compute-per-rel-map search-context
                                                        substituted-relation-inds
                                                        :filter)

        all-substitutions-xform (apply comp
                                       (map (fn [relation-index]
                                              (single-substitution-xform
                                               search-context
                                               relation-index
                                               substituted-vars-per-relation
                                               filtered-vars-per-relation))
                                            substituted-relation-inds))
        init-coll [[;; This is the initial pattern
                    (clean-pattern-before-substitution
                     (:clean-pattern search-context)
                     substituted-vars-per-relation)

                    ;; This is the initial predicate (nil because there is no predicate)
                    nil]]]
    [init-coll all-substitutions-xform]))

(defn datom-filter-predicate [filtered-relation-inds search-context]
  (let [filtered-vars-per-relation (compute-per-rel-map search-context filtered-relation-inds :filter)
        rels (:rels search-context)]
    (reduce (fn [predicate [relation-index filtered-vars]]
              (let [tuples (:tuples (nth rels relation-index))
                    pos-inds (map :pattern-element-index filtered-vars)
                    tup-inds (map :tuple-element-index filtered-vars)
                    tuple-feature-extractor (tuple-filter-extractor filtered-vars (lookup-ref-replacer search-context))
                    features (if-not resource/*max-intermediate-slots*
                               (into #{} (map tuple-feature-extractor) tuples)
                               (let [account (resource/account :filter-features)
                                     slots (resource/tuple-slots (count tup-inds))]
                                 (persistent!
                                  (reduce (fn [features tuple]
                                            (resource/check-size! :filter-feature slots)
                                            (let [feature (tuple-feature-extractor tuple)]
                                              (if (contains? features feature)
                                                features
                                                (do (resource/reserve! account slots)
                                                    (conj! features feature)))))
                                          (transient #{}) tuples))))
                    datom-feature-extractor
                    (index-feature-extractor pos-inds false)]
                (extend-predicate predicate
                                  datom-feature-extractor
                                  features)))
            nil
            filtered-vars-per-relation)))

(defn filter-from-predicate [pred]
  (if pred
    (filter pred)
    identity))

(defn backend-xform [backend-fn]
  (fn [step]
    (fn
      ([] (step))
      ([dst] (step dst))
      ([dst e a v tx added? datom-predicate]
       (let [inner-step (if datom-predicate
                          (fn [dst datom]
                            (if (datom-predicate datom)
                              (step dst datom)
                              dst))
                          step)
             datoms (try
                      (backend-fn e a v tx added?)
                      (catch #?(:clj Exception :cljs js/Error) e
                        (throw e)))]
         (reduce inner-step
                 dst
                 datoms))))))

(defn extend-predicate-for-pattern-constants
  [predicate {:keys [strategy-vec clean-pattern] :as search-context}]
  (let [inds (for [[i strategy pattern-value] (mapv vector (range)
                                                    strategy-vec
                                                    clean-pattern)
                   :when (= :filter strategy)
                   :when (and (some? pattern-value)
                              (not (symbol? pattern-value)))]
               i)
        extractor (index-feature-extractor
                   inds
                   false
                   (lookup-ref-replacer search-context))]
    (if extractor
      (extend-predicate predicate extractor #{(extractor clean-pattern)})
      predicate)))

(defn unpack6 [step]
  (fn
    ([] (step))
    ([dst] (step dst))
    ([dst [[e a v tx added?] filt]]
     (step dst e a v tx added? filt))))

(defn search-batch-fn
  "This function constructs a \"strategy function\" that gets called by `dbi/-batch-search.`"
  [search-context]
  (fn [strategy-vec backend-fn datom-xform]
    (let [search-context (merge search-context {:strategy-vec strategy-vec
                                                :backend-fn backend-fn})

          ;; Relations with indices `substituted-relation-inds` are used for substituting variables
          ;; in the pattern.
          substituted-relation-inds (substitution-relation-indices search-context)

          ;; Relations with indices `filtered-relation-inds` are used for filtering the datoms
          ;; returned by the search backend.
          filtered-relation-inds (filtering-relation-indices search-context substituted-relation-inds)

          [init-coll substitution-xform] (initialization-and-substitution-xform
                                          search-context
                                          substituted-relation-inds)

          filter-xform (-> filtered-relation-inds
                           (datom-filter-predicate search-context)
                           (extend-predicate-for-pattern-constants search-context)
                           filter-from-predicate)

          ;; This transduction will take the initial pattern,
          ;; perform all variable substitutions for all combinations
          ;; of relations and then look up the datoms in the index.
          ;; Finally, the datoms will be filtered for the variables
          ;; that were not substituted.
          result (into []

                       ;; From the output of `unpack6`
                       ;; to the input of `backend-xform`
                       ;; the transducers are higher-arity. That is,
                       ;; instead of calling `(step acc [[e a v tx added?] pred])`,
                       ;; they call `(step acc e a v tx added? pred)`. This avoids
                       ;; the allocation of short-lived vectors and speeds up the
                       ;; process by about 0.4 seconds in
                       ;; https://gitlab.com/arbetsformedlingen/taxonomy-dev/backend/experimental/datahike-benchmark/

                       (comp

                        ;; Unpack the pattern as arguments to the next step function.
                        unpack6

                        ;; Substitute variables with values
                        ;; from tuples in the relations and accumulate the filter predicate.
                        substitution-xform

                        ;; Perform the lookup in the search backend.
                        (backend-xform backend-fn)

                        ;; Filter the datoms returned from the search backend.
                        filter-xform

                        ;; Apply the provided datom-xform on the returned datoms
                        datom-xform
                        (retaining-tuples-xform :batch-scan-output))
                       init-coll)]
      result)))

(defn- scalar-value?
  "Returns true if v is a scalar value suitable for index lookup."
  [v]
  (or (number? v) (string? v) (keyword? v)
      (boolean? v) (inst? v) (uuid? v)))

(defn- fast-lookup-type
  "Returns :ea for ground [e a ?v], :av for ground [?e a v] patterns that
   can use di/-lookup-prefix for a single point lookup instead of the full batch
   search pipeline. Only matches base DB type and cardinality-one attributes."
  [source pattern1]
  (when (and (instance? #?(:clj DB :cljs datahike.db/DB) source)
             (>= (count pattern1) 3))
    (let [[e a v] pattern1
          tx (get pattern1 3)
          a-ground? (or (keyword? a) (number? a))
          added (get pattern1 4)
          ;; The lookup reports whatever datom it finds as an assertion. A
          ;; pattern that fixes the `added` slot is left to the general search,
          ;; which compares it.
          tx-free? (and (or (nil? tx) (symbol? tx))
                        (or (nil? added) (symbol? added)))]
      (cond
        ;; [e a ?v] — lookup on EAVT with EA comparator
        (and (number? e) a-ground? (symbol? v) tx-free?
             (not (dbu/multival? source a)))
        :ea

        ;; [?e a v] — lookup on AVET with AV comparator
        ;; v must be a scalar, attr must be :db/unique (guarantees single result)
        (and (symbol? e) a-ground? tx-free?
             (scalar-value? v)
             (:avet source)
             (dbu/is-attr? source a :db/unique))
        :av))))

(defn- point-comparison-slots [context source pattern]
  (if-let [vars (::lookup-vars context)]
    (rel/input-slots (pattern-slots source pattern :entity) vars)
    (pattern-slots source pattern :ident)))

(defn- fast-ground-lookup
  "Fast path for ground point-lookup patterns.
   Uses an exact two-component index prefix instead of the full batch
   search transduction pipeline. ~3x faster for point lookups.
   pattern0 is the pre-resolution pattern (may contain lookup refs),
   pattern1 is the resolved pattern (entity ids, attr refs)."
  [lookup-type source context orig-pattern pattern0 pattern1]
  (let [var-map (var-mapping orig-pattern (range))
        [e0 a0 v0] pattern0
        found (case lookup-type
                :ea (let [[e a] pattern1]
                      (di/-lookup-prefix (:eavt source)
                                         (datom/datom (long e) a nil 0)
                                         :eavt))
                :av (let [[_ a v] pattern1]
                      (di/-lookup-prefix (:avet source)
                                         (datom/datom 0 a v 0)
                                         :avet)))
        _ (when (and found resource/*max-intermediate-slots*)
            (resource/check-size! :ground-lookup-output (resource/tuple-slots 5)))
        tuples (if found
                 (let [stable (::rule-table/datom-row context)
                       row (when stable (stable found))
                       e (if stable (rel/tget row 0) (.-e ^Datom found))
                       v (if stable (rel/tget row 2) (.-v ^Datom found))
                       tx (if stable (rel/tget row 3) (.-tx ^Datom found))]
                   (case lookup-type
                     :ea [#?(:cljs (da/array e0 a0 v tx true)
                             :clj [e0 a0 v tx true])]
                     :av [#?(:cljs (da/array e a0 v0 tx true)
                             :clj [e a0 v0 tx true])]))
                 [])
        new-rel (rel/->Relation var-map tuples)]
    (binding [rel/*implicit-source* source
              rel/*pattern-slots* (point-comparison-slots context source pattern1)]
      (cond-> (update context :rels collapse-rels new-rel)
        (:stats context) (assoc :tmp-stats {:type :lookup})))))

(defn- attribute-search-inputs [db rels [_ a v]]
  ;; Batch search consumes physical values. Keep the caller's tuples for the
  ;; final join, which also supplies the projected columns.
  (if (and (free-var? a) (free-var? v) (not= a v))
    (mapv (fn [{:keys [attrs] :as relation}]
            (if (and (contains? attrs a) (contains? attrs v))
              (let [value (rel/attribute-value-getter db attrs a v)
                    vi (get attrs v)]
                (update relation :tuples
                        (fn [tuples]
                          (eduction
                           (map (fn [tuple]
                                  (let [raw (rel/tget tuple vi)
                                        key (value tuple)]
                                    (if (identical? raw key)
                                      tuple
                                      (assoc (vec tuple) vi key)))))
                           tuples))))
              relation))
          rels)
    rels))

(defn lookup-batch-search [source context orig-pattern pattern1]
  (let [new-rel (if (dbu/db? source)
                  (let [rels (attribute-search-inputs source (vec (:rels context)) pattern1)
                        bsm (bound-symbol-map rels)
                        clean-pattern (when (good-lookup-refs? pattern1)
                                        (->> pattern1
                                             (replace-unbound-symbols-by-nil bsm)
                                             (resolve-pattern-eid source)))
                        search-context {:source source
                                        :bsm bsm
                                        :clean-pattern clean-pattern
                                        :rels rels}

                        datoms (if clean-pattern

                                 ;; Make the call to the search backend
                                 (dbi/batch-search
                                  source clean-pattern
                                  (search-batch-fn search-context)
                                  (relation-from-datoms-xform))

                                 [])

                        ;; Intern stored rows before substituting lookup refs or
                        ;; projecting any of the caller's bound values.
                        datoms (if-let [stable (::rule-table/datom-row context)]
                                 (map stable datoms)
                                 datoms)
                        new-rel (relation-from-datoms context orig-pattern datoms)]
                    new-rel)
                  (lookup-pattern-coll source pattern1 orig-pattern))]

    (binding [rel/*implicit-source* source
              rel/*pattern-slots* (when (dbu/db? source)
                                    (pattern-slots source pattern1 :entity))]
      (cond-> (update context :rels collapse-rels new-rel)
        (:stats context) (assoc :tmp-stats {:type :lookup})))))

(defn- resolve-or-branch [context branch]
  (resolve-clause context (if (analyze/branch-group? branch) (cons 'and branch) branch)))

(defn- branch-context [context]
  #?(:clj (assoc context :stats [])
     :cljs (if (::scope context) context (assoc context :stats []))))

(defn- finish-disjunction [context join-vars results]
  ;; A deferred branch can still contribute rows once its caller supplies
  ;; an input. Union is defined only after every branch has a result.
  (when (every? some? results)
    (let [results (if join-vars (mapv #(limit-context % join-vars) results) results)
          rels (map #(join-rels (:rels %)) results)
          branch-rel (union-branch-rels (if join-vars (align-branch-rels context rels) rels))]
      (cond-> context
        (and branch-rel join-vars) (update :rels collapse-rels (rel/distinct-rel branch-rel))
        (and branch-rel (nil? join-vars)) (assoc :rels [branch-rel])
        (:stats context) (assoc :tmp-stats
                                (if join-vars
                                  {:type :or-join :branches (mapv #(first (:stats %)) results)}
                                  {:type :or :branches (mapv :stats results)}))))))

(defn- resolve-disjunction [context branches join-vars]
  (let [start (cond-> (branch-context context) join-vars (limit-context join-vars))]
    (cond
      #?@(:cljs [(::scope context)
                 (async
                  (loop [xs (seq branches) results []]
                    (if xs
                      (let [branch (first xs)
                            form (if (analyze/branch-group? branch) (cons 'and branch) branch)
                            result (await (resolve-async-clause start form))]
                        (recur (next xs) (conj results result)))
                      ((:within (::scope context)) finish-disjunction context join-vars results))))])
      :else (finish-disjunction context join-vars (mapv #(resolve-or-branch start %) branches)))))

(defn- finish-negation [context vars project? outer unrelated result]
  ;; Decide satisfiability before projection. An empty relation without a
  ;; join column still makes the whole inner conjunction unsatisfiable.
  (let [empty-body? (some #(empty? (:tuples %)) (:rels result))
        result (cond-> result project? (limit-context vars))
        rows (if empty-body? outer (subtract-rel outer (join-rels (:rels result))))]
    (cond-> (assoc context :rels (conj unrelated rows))
      (:stats context) (assoc :tmp-stats {:type :not :branches (:stats result)}))))

(defn- resolve-negation [context clauses vars project?]
  (let [[related unrelated] (split-rels-by-vars (:rels context) vars)
        outer (join-rels related)
        start (cond-> (assoc (branch-context context) :rels [outer]) project? (limit-context vars))]
    (async+sync #?(:clj true :cljs (nil? (::scope context)))
                (when-let [result (pa/await (resolve-body start clauses))]
                  (let [finish #(finish-negation context vars project? outer unrelated result)]
                    #?(:clj (finish) :cljs (if-let [within (:within (::scope context))] (within finish) (finish))))))))

(defn -resolve-clause*
  ([context clause]
   (-resolve-clause* context clause clause))
  ([context clause orig-clause]
   (condp looks-like? clause
     [[symbol? '*]] ;; predicate [(pred ?a ?b ?c)]
     ;; Defer if any input var isn't bound yet — the iterative resolver
     ;; (datahike.tools/resolve-clauses) will retry once binders fire.
     ;; If the var is never bound, the resolver raises "Cannot resolve any
     ;; more clauses" with the full pending list, which is more useful
     ;; than a misleading single-clause error from this site.
     (let [vars (filter free-var? (first clause))]
       (when (all-bound? context vars)
         #?(:clj (filter-by-pred context clause)
            :cljs (if (and (::scope context) (= :db-predicate (execute/call-kind (ffirst clause))))
                    (bind-by-fn context (execute/predicate-binding clause))
                    (filter-by-pred context clause)))))

     [[symbol? '*] '_] ;; function [(fn ?a ?b) ?res]
     (bind-by-fn context clause)

     [source? '*] ;; source + anything
     (let [[source-sym & rest] clause]
       (binding [rel/*implicit-source* (get (:sources context) source-sym)]
         (-resolve-clause context rest clause)))

     '[or *]
     (resolve-disjunction context (rest clause) nil)

     '[or-join [[*] *] *]
     (let [[_ [required & vars] & branches] clause]
       (when (all-bound? context required)
         (resolve-disjunction context branches (set (concat required vars)))))

     '[or-join [*] *]
     (let [[_ vars & branches] clause]
       (resolve-disjunction context branches (set vars)))

     '[and *]
     (let [clauses (rest clause)]
       (if (:stats context)
         (when-let [result (resolve-body (assoc context :stats []) clauses)]
           (assoc result :stats (:stats context)
                  :tmp-stats {:type :and :branches (:stats result)}))
         (resolve-body context clauses)))

     '[not *]
     (let [body (rest clause)
           vars (collect-vars body)]
       (when (some-bound? context vars)
         (resolve-negation context body vars false)))

     '[not-join [*] *]
     (let [[_ vars & body] clause]
       (when (all-bound? context vars)
         (resolve-negation context body vars true)))

     '[*] ;; pattern
     (cond
       #?@(:cljs [(::scope context) (read-async-pattern context clause)])
       :else
       (let [source rel/*implicit-source*
             pattern0 (replace (:consts context) clause)
             pattern1 (resolve-pattern-lookup-refs source pattern0)
             lt (when (good-lookup-refs? pattern1)
                  (fast-lookup-type source pattern1))]
         (if lt
           (fast-ground-lookup lt source context clause pattern0 pattern1)
           (lookup-batch-search source context clause pattern1)))))))

(defn -resolve-clause
  ([context clause]
   (-resolve-clause context clause clause))
  ([context clause orig-clause]
   (dqs/update-ctx-with-stats context orig-clause
                              (fn [context]
                                (-resolve-clause* context clause orig-clause)))))

(defn resolve-clause [context clause]
  (if (rule? context clause)
    (if (source? (first clause))
      (binding [rel/*implicit-source* (get (:sources context) (first clause))]
        (resolve-clause context (next clause)))
      (let [required (analyze/required-call-vars (get (:rules context) (first clause)) (rest clause))]
        (when (or (empty? required) (all-bound? context required))
          (dqs/update-ctx-with-stats context clause
                                     (fn [context] (solve-rule context clause))))))
    (-resolve-clause context clause)))

(defn -q [context clauses]
  (binding [rel/*implicit-source* (get (:sources context) '$)]
    (resolve-context context clauses)))

(defn -collect
  ([context symbols]
   (let [rels (:rels context)
         _ (when resource/*max-intermediate-slots*
             (resource/check-size! :collection-tuple (resource/tuple-slots (count symbols))))
         start-array (to-array (map #(get (:consts context) %) symbols))]
     (-collect [start-array] rels symbols)))
  ([acc rels symbols]
   (if-some [rel (first rels)]
     (if (empty? (:tuples rel))
       ;; A zero-tuple relation means this conjunct has no satisfying bindings,
       ;; so the whole conjunctive result is empty — annihilate. This must run
       ;; before the keep-attrs test below: a const-only / no-find-var clause
       ;; (e.g. a predicate over `:in` constants like `[(= ?e 999)]`) produces
       ;; an empty-attrs eliminating relation that would otherwise be skipped,
       ;; letting the const-seeded accumulator survive unfiltered (issue #848).
       []
       (let [keep-attrs (select-keys (:attrs rel) symbols)]
         (if (empty? keep-attrs)
           (recur acc (next rels) symbols)
           (let [copy-map (to-array (map #(get keep-attrs %) symbols))
                 len (count symbols)
                 _ (when resource/*max-intermediate-slots*
                     (resource/check-size! :collection-tuple (resource/tuple-slots len)))]
             ;; THE product loop of the base engine, and the planner's
             ;; fallback whenever the cartesian split declines --
             ;; `:keys`, `:with`, aggregates, pulls. `rel/hash-join` is
             ;; never reached for DISJOINT relations, because
             ;; `collapse-rels` only joins when the attributes
             ;; intersect, so checking there left the deadline inert on
             ;; exactly the query shape that runs away: elapsed was the
             ;; same 2.1-2.8s for deadlines of 1000ms, 200ms, 50ms and
             ;; none, and the throw came from the exit check once the
             ;; product was already built.
             (recur (let [tick (qcancel/ticker)]
                      (for [#?(:cljs t1
                               :clj ^{:tag "[[Ljava.lang.Object;"} t1) acc
                            t2 (:tuples rel)]
                        (let [_ (tick)
                              res (aclone t1)]
                          (dotimes [i len]
                            (when-some [idx (aget copy-map i)]
                              (aset res i (get t2 idx))))
                          res)))
                    (next rels)
                    symbols)))))
     acc)))

(defprotocol IContextResolve
  (-context-resolve [var context]))

(extend-protocol IContextResolve
  Variable
  (-context-resolve [var context]
    (context-resolve-val context (.-symbol var)))
  SrcVar
  (-context-resolve [var context]
    (get-in context [:sources (.-symbol var)]))
  PlainSymbol
  (-context-resolve [var _]
    (let [sym (.-symbol var)]
      (or (get built-in-aggregates sym)
          (qr/*symbol-resolver* sym)
          (log/raise "Unknown aggregate '" sym " (see datahike.query.resolve/*symbol-resolver*)"
                     {:error :query/find, :var sym}))))
  Constant
  (-context-resolve [var _]
    (.-value var)))

(defn -aggregate [find-elements context tuples]
  (mapv (fn [element fixed-value i]
          (if (instance? Aggregate element)
            (let [f (-context-resolve (:fn element) context)
                  args (map #(-context-resolve % context) (butlast (:args element)))
                  vals (map #(nth % i) tuples)]
              (apply f (concat args [vals])))
            fixed-value))
        find-elements
        (first tuples)
        (range)))

(defn- idxs-of [pred coll]
  (->> (map #(when (pred %1) %2) coll (range))
       (remove nil?)))

(defn aggregate [find-elements context resultset]
  (let [group-idxs (idxs-of (complement #(instance? Aggregate %)) find-elements)
        group-fn (fn [tuple]
                   (map #(nth tuple %) group-idxs))
        grouped (group-by group-fn resultset)]
    ;; Per group. The join can finish inside the deadline and this
    ;; stage then run unbounded: the deadline was noticed only on the
    ;; way out of `run-with-query-timeout`, so a single-group aggregate
    ;; over millions of tuples reported a timeout long after it had
    ;; already done the work.
    (for [[_ tuples] grouped]
      (do (qcancel/check!)
          (-aggregate find-elements context tuples)))))

(defprotocol IPostProcess
  (-post-process [find tuples]))

(extend-protocol IPostProcess
  FindRel
  (-post-process [_ tuples]
    (if (seq? tuples) (vec tuples) tuples))
  FindColl
  (-post-process [_ tuples]
    (into [] (map first) tuples))
  FindScalar
  (-post-process [_ tuples]
    (ffirst tuples))
  FindTuple
  (-post-process [_ tuples]
    (first tuples)))

(defn- pull-columns [find-elements context]
  (for [find find-elements]
    (when (instance? Pull find)
      [(-context-resolve (:source find) context)
       (dpp/parse-pull (-context-resolve (:pattern find) context))])))

(defn- pull [find-elements context resultset]
  (let [resolved (pull-columns find-elements context)]
    ;; Per tuple. `pull` materialises a map per row, so a
    ;; `[:find (pull ?e [*])]` over a few million rows exhausts the heap
    ;; before the exit check ever runs -- 600x600 with a 1000ms deadline
    ;; took 3270ms, all of it here.
    (for [tuple resultset]
      (do
        (qcancel/check!)
        (mapv (fn [env el]
                (if env
                  (let [[src spec] env]
                    (dpa/pull-spec src spec [el] false))
                  el))
              resolved
              tuple)))))

#?(:cljs
   (defn- pull-async [find-elements context resultset]
     ;; A missing pull is a nil cell. pull-many drops such cells, so never
     ;; zip its results back onto the input tuples.
     (let [columns (when (seq resultset) (vec (pull-columns find-elements context)))
           cancel (:cancel context)
           check! #(check-cancel! cancel)
           read-opts (:read-opts (::scope context))
           ;; Force lazy aggregate groups while the query resolver is bound.
           rows (vec resultset)]
       (async
        (loop [xs (seq rows) out []]
          (if xs
            (let [tuple (first xs)
                  row (loop [i 0 acc []]
                        (if (< i (count columns))
                          (let [v (nth tuple i)
                                cell (if-let [[src spec] (nth columns i)]
                                       (do (check!)
                                           (await (dpa/pull-spec src spec [v] false read-opts)))
                                       v)]
                            (recur (inc i) (conj acc cell)))
                          acc))]
              (recur (next xs) (conj out row)))
            out))))))

(def ^:private query-cache (volatile! (datahike.lru/lru lru-cache-size)))

;; Plan cache: keyed by [where-clauses bound-vars rules-keys schema-hash]
;; The plan structure (index selection, merge ordering) is stable across
;; transactions as long as the schema hasn't changed.
(def ^:private plan-cache (volatile! (datahike.lru/lru lru-cache-size)))

;; ---------------------------------------------------------------------------
;; Query result cache with structural sharing across transactions
;;
;; Each DB snapshot (identified by max-tx) has a persistent map of cached results.
;; When a transaction creates a new DB, the new DB inherits the parent's cache
;; minus entries whose attribute-deps overlap with the transaction's modified attrs.
;; This gives O(k) cache propagation where k = invalidated entries.
;;
;; Cache structure: ConcurrentHashMap<Long(max-tx), PersistentHashMap<cache-key, {:result r :attrs deps}>>
;; Cache key: [query non-db-args]
;; ---------------------------------------------------------------------------
;; Query result cache
;;
;; Global LRU cache keyed by DB identity [hash max-tx max-eid].
;; Portable (atom + persistent maps), no metadata, survives serialization.
;; Inspectable: @datahike.query/query-result-cache
;;
;; Structure: LRU { db-key -> { cache-key -> {:result r :attrs #{...}} } }
;;
;; Propagation: on transaction, surviving entries (whose attr deps don't
;; overlap with modified-attrs) are copied from parent db-key to child db-key
;; via dissoc for structural sharing.

(def ^:dynamic *query-cache-size*
  "Maximum number of DB snapshots retained in the query result cache.
   Set DATAHIKE_QUERY_CACHE_SIZE env var or call set-query-cache-size! to change.
   Default: 64."
  (let [env-val #?(:clj (System/getenv "DATAHIKE_QUERY_CACHE_SIZE") :cljs nil)]
    (if env-val
      (let [n #?(:clj (Long/parseLong env-val) :cljs (js/parseInt env-val))]
        (if (pos? n) n 64))
      64)))

(def ^:dynamic *query-cache-weight-limit*
  "Maximum total number of cached result tuples retained across all DB snapshots
   in the query result cache. 0 disables the budget, leaving only the
   snapshot-count cap *query-cache-size*. Set DATAHIKE_QUERY_CACHE_WEIGHT_LIMIT
   env var or call set-query-cache-weight-limit! to change. Default: 1000000."
  (let [env-val #?(:clj (System/getenv "DATAHIKE_QUERY_CACHE_WEIGHT_LIMIT") :cljs nil)]
    (if env-val
      (let [n #?(:clj (Long/parseLong env-val) :cljs (js/parseInt env-val))]
        (if (nat-int? n) n 1000000))
      1000000)))

(defn- result-weight
  "Cached-tuple weight of one query result. Relation / collection finds
   return countable collections (weight = tuple count); scalar-find (`.`)
   and single-tuple / single-pull finds return a non-collection value
   that weighs 1. Computed once at cache-put time and stored on the entry
   as :weight, so the weigh path never calls `count` on a raw result
   (a scalar `:result` would otherwise throw)."
  [result]
  (cond
    (nil? result)     0
    (counted? result) (count result)
    #?@(:clj [(instance? java.util.Collection result) (count result)])
    (coll? result)    (count result)
    :else             1))

(defn- bucket-weight
  "Total cached-tuple weight of one DB-snapshot bucket. The running
   total is maintained incrementally in the bucket's metadata by
   result-cache-put! / propagate-query-cache — the weighted-lru calls
   this on EVERY assoc (both cache puts and LRU touches on hits), so a
   reduce over the bucket made each cache interaction O(bucket size):
   35% of CPU under a pgbench point-query workload, growing with every
   distinct parameter value. The reduce remains only as a fallback for
   buckets built before the metadata existed."
  [bucket]
  (or (::weight (meta bucket))
      (reduce-kv (fn [acc _ entry] (+ acc (:weight entry 0))) 0 bucket)))

(defonce ^{:doc "Global weighted LRU query result cache. Keys are [hash max-tx max-eid]
   identifying a DB snapshot. Values are maps of {cache-key -> {:result r :attrs #{...}}}.
   Bounded by *query-cache-size* snapshots and *query-cache-weight-limit* total tuples.
   Inspect with @datahike.query/query-result-cache."}
  query-result-cache
  (atom (datahike.lru/weighted-lru *query-cache-size* *query-cache-weight-limit* bucket-weight)))

(defn set-query-cache-size!
  "Set the maximum number of DB snapshots retained in the query result cache.
   Takes effect immediately by replacing the cache with a new empty LRU of the given size."
  [n]
  {:pre [(pos-int? n)]}
  #?(:clj (alter-var-root #'*query-cache-size* (constantly n))
     :cljs (set! *query-cache-size* n))
  (reset! query-result-cache
          (datahike.lru/weighted-lru n *query-cache-weight-limit* bucket-weight))
  n)

(defn clear-query-cache!
  "Clear all entries from the query result cache."
  []
  (reset! query-result-cache
          (datahike.lru/weighted-lru *query-cache-size* *query-cache-weight-limit* bucket-weight)))

(defn set-query-cache-weight-limit!
  "Set the maximum total number of cached result tuples across all DB snapshots.
   0 disables the weight budget. Takes effect immediately by replacing the cache."
  [n]
  {:pre [(nat-int? n)]}
  #?(:clj (alter-var-root #'*query-cache-weight-limit* (constantly n))
     :cljs (set! *query-cache-weight-limit* n))
  (reset! query-result-cache
          (datahike.lru/weighted-lru *query-cache-size* n bucket-weight))
  n)

(defn- db-cache-key
  "Key of a DB snapshot in the result cache. The snapshot mark decides (see
   `datahike.db/new-snapshot`): the content cannot name a value, since the
   additive `:hash` omits the tx and collides, and the commit id derives from
   it. A value without a mark (a transaction's value in progress) is not
   cached. Store, branch, the counters, the schema and the ident map only
   guard the mark. All are cheap: the maps are persistent, cache their hash,
   and are the same instance across data transactions."
  [db]
  (let [config (:config db)]
    [(ddb/snapshot-id db) (:store config) (:branch config)
     (:hash db) (:max-tx db) (:max-eid db) (:schema db) (:ident-ref-map db)]))

(defn- src-var? [x]
  (and (symbol? x) (clojure.string/starts-with? (name x) "$")))

(defn- extract-query-attr-deps
  "The attributes the where clauses read, or :all when that is not known.
   Known: a data pattern on the default source with a keyword (or, under
   `:attribute-refs?`, entity id) attribute; a predicate or function call that
   is not handed a source and binds nothing; and not/or/and over those.
   Anything else (a variable or missing attribute, another source, a rule,
   `missing?`, `get-else`, a function given `$`, a function binding an output,
   which may build a lookup ref) is :all. See `query-attr-deps` for the rest.
   Uses a work-queue loop so :all short-circuits cleanly without nested reduces."
  [where-clauses]
  (loop [clauses where-clauses
         attrs   #{}]
    (if (empty? clauses)
      attrs
      (let [[clause & rest-clauses] clauses]
        (cond
          ;; Predicate [(f arg …)]; a function call binding an output is not
          ;; on the list
          (and (vector? clause) (seq? (first clause)))
          (if (or (next clause) (some src-var? (rest (first clause))))
            :all
            (recur rest-clauses attrs))

          ;; Data pattern: [?e :attr ?v …], [[:id 1] :attr ?v], [$ ?e :attr …]
          (vector? clause)
          (let [pattern (if (src-var? (first clause))
                          (when (= '$ (first clause)) (rest clause))
                          clause)
                a (second pattern)]
            (if (or (keyword? a) (number? a))
              (recur rest-clauses (conj attrs a))
              :all))

          ;; or / not / and / or-join / not-join — add sub-clauses to work queue
          (and (seq? clause) (symbol? (first clause)))
          ;; Only the unqualified special forms: `demo/or-join` is a rule.
          (case (first clause)
            (or and not)
            (recur (into rest-clauses (rest clause)) attrs)

            (or-join not-join)
            ;; Skip the binding-var vector (second element)
            (recur (into rest-clauses (rest (rest clause))) attrs)

            ;; A rule call, or a clause on another source
            :all)

          :else :all)))))

(defn- extract-find-attr-deps
  "What the :find elements read beyond the where clauses: nothing, or :all for
   a pull (its pattern reaches here as a parsed constant, so it is not read)
   or an element given a source, such as `(aggregate ?f $ ?x)`."
  [find-form find-clause]
  (if (or (some #(instance? Pull %) (dpip/find-elements find-clause))
          (some src-var? (tree-seq coll? seq find-form)))
    :all
    #{}))

(defn- merge-attr-deps
  "Merge two attr-dep sets. :all dominates."
  [a b]
  (cond
    (= a :all) :all
    (= b :all) :all
    :else (into a b)))

(defn- data-patterns
  "The data patterns of where clauses, nested ones included, without a `$`
   source prefix. Shapes `extract-query-attr-deps` does not know make the
   query read everything, so they need not be found here."
  [clauses]
  (mapcat (fn [c]
            (cond
              (and (vector? c) (seq? (first c))) nil
              (vector? c) [(if (src-var? (first c)) (vec (rest c)) c)]
              (seq? c) (data-patterns (case (first c)
                                        (or-join not-join) (drop 2 c)
                                        (rest c)))
              :else nil))
          clauses))

(defn- may-resolve-lookup-ref?
  "Whether a query may resolve a lookup ref: the only way the datoms of a unique
   attribute it does not name reach its answer (`dbu/entid` on `[attr value]`;
   everything else consults only the `:db/unique` flag, a schema change). True
   when its clauses or inputs hold a two-element collection that does not
   start with a variable, or a variable bound in a value position also stands
   in an entity, value or transaction position of another pattern (a stored value, of any
   declared type since the direct load path does not check it, is resolved
   there). A function binding an output, a pull and rules count as reading
   everything already."
  [where-clauses inputs]
  (boolean
   (or (some #(and (sequential? %) (= 2 (count %)) (not (symbol? (first %))))
             ;; each clause and each input a root: the lists holding them
             ;; are not values
             (mapcat #(tree-seq coll? seq %) (concat where-clauses inputs)))
       (let [patterns (data-patterns where-clauses)
             var? #(and (symbol? %) (not= '_ %))
             uses (frequencies (mapcat (fn [[e _ v tx]] (filter var? [e v tx])) patterns))]
         (some (fn [[_ _ v]] (and (var? v) (< 1 (uses v)))) patterns)))))

(defn- query-attr-deps
  "The attributes a query reads, or :all. Beyond the where clauses and :find:
   `:db/ident`, since a keyword in entity or value position resolves through
   it, and every unique attribute when the query may resolve a lookup ref
   (`may-resolve-lookup-ref?`). :all when the database is bound to anything
   but `$`, or the query takes rules (they may shadow `or`, `not`, …)."
  [db query inputs]
  (let [in (:in query)
        where-attrs (extract-query-attr-deps (:where query))]
    (if (or (and (seq in) (not= '$ (first in)))
            (some #(and (symbol? %) (clojure.string/starts-with? (name %) "%")) in)
            (= :all where-attrs))
      :all
      (-> where-attrs
          (merge-attr-deps (extract-find-attr-deps
                            (:find query) (:qfind (memoized-parse-query query))))
          (merge-attr-deps (cond-> #{:db/ident}
                             (may-resolve-lookup-ref? (:where query) inputs)
                             (into (dbi/-attrs-by db :db/unique))))))))

(defn- plain-input?
  "Whether a value can be part of the result cache key: a scalar or a
   persistent vector, list, set or map of those, metadata included. Anything
   else (a database, a Datom, whose equality ignores the tx, a record, a host
   or mutable object, or a sorted collection with a callable comparator)
   makes the query uncached."
  [x]
  (cond
    (symbol? x) (plain-input? (meta x))

    (or (nil? x) (string? x) (keyword? x) (boolean? x) (char? x) (uuid? x)
        #?(:cljs (number? x)
           :clj (or (integer? x) (float? x) (ratio? x) (decimal? x))))
    true

    (and (or (vector? x) (seq? x) (set? x) (map? x))
         (not (record? x)) (not (sorted? x)) (not (dbu/db? x)))
    (and (every? plain-input? x) (plain-input? (meta x)))

    :else false))

(defn- canonical-attr-deps
  "The attributes a query depends on, by current ident. Under
   `:attribute-refs?` a query may name an attribute by an alias (the old ident
   kept by older databases after a rename) or by its entity id, while a write's modified
   attributes are named by current ident (see `propagate-query-cache`
   callers); without this a write through the new name would not invalidate
   a query through the old one."
  [db deps]
  (let [ident-ref-map (:ident-ref-map db)
        ref-ident-map (:ref-ident-map db)]
    (if (or (= :all deps) (not (:attribute-refs? (:config db))))
      deps
      (into #{}
            (map (fn [a]
                   (let [ref (if (number? a) a (get ident-ref-map a))]
                     (get ref-ident-map ref a))))
            deps))))

(defn- result-cache-get
  "Look up a cached query result for the given DB."
  [db cache-key]
  (let [dk (db-cache-key db)]
    (when-let [snapshot-cache (get @query-result-cache dk)]
      (when-let [entry (get snapshot-cache cache-key)]
        ;; Touch LRU atomically — re-assoc current value so LRU updates generation.
        ;; Use swap! which retries on CAS conflict, reading fresh state each retry.
        (swap! query-result-cache
               (fn [lru]
                 (if-let [current (get lru dk)]
                   (assoc lru dk current)
                   lru)))
        entry))))

(def ^:dynamic *result-cache-min-weight*
  "Results with tuple-weight BELOW this are executed but not cached.
   Default 0 caches everything (existing behavior). A point lookup's
   1-row result costs more to insert (key build, swap!, LRU generation
   bookkeeping — ~200us measured) than to recompute once the plan and
   form-analysis caches are warm, so parameterized OLTP callers bind
   this to a small positive value and keep the result cache for the
   queries it actually helps."
  0)

(defn- result-cache-put!
  "Store a query result in the cache for the given DB. Maintains the
   bucket's running weight total in its metadata (see bucket-weight).
   No-op for results below *result-cache-min-weight*."
  [db cache-key result attr-deps]
  (let [dk (db-cache-key db)
        w  (result-weight result)]
    (when (>= w *result-cache-min-weight*)
      (swap! query-result-cache
             (fn [lru]
               (let [existing (or (get lru dk) {})
                     old-total (or (::weight (meta existing))
                                   (bucket-weight existing))
                     replaced  (get-in existing [cache-key :weight] 0)
                     bucket (-> existing
                                (assoc cache-key {:result result :attrs attr-deps
                                                  :weight w})
                                (vary-meta assoc ::weight (+ (- old-total replaced) w)))]
                 (assoc lru dk bucket)))))))

(def ^:private purge-ops
  #{:db/purge :db.purge/entity :db.purge/attribute :db.history.purge/before})

(defn propagate-query-cache
  "Propagate query result cache from parent DB to child DB after a transaction.
   Entries whose attribute deps overlap with the attributes the transaction's
   `:tx-data` names are evicted.
   Uses dissoc for structural sharing — child cache shares most of parent's
   persistent map when few entries are invalidated.
   Parent cache is NOT removed — parent DB may still be queried (e.g. d/with).
   Called from datahike.writing/complete-db-update and datahike.core/with."
  [parent-db child-db {:keys [tx-data] :as tx-report}]
  (let [parent-key (db-cache-key parent-db)
        child-key  (db-cache-key child-db)
        rim (:ref-ident-map child-db)
        modified-attrs (into #{}
                             (comp (map :a)
                                   (filter some?)
                                   (map (fn [a] (if (and rim (number? a)) (get rim a a) a))))
                             tx-data)]
    (when (and (first child-key)
               (not= parent-key child-key)
               ;; A purge removes datoms without naming them in :tx-data.
               (not (some purge-ops (:datahike/tx-ops tx-report)))
               ;; A schema change (an ident that now names another attribute,
               ;; a rename, an old name reused, a cardinality change) changes
               ;; what a query MEANS without a datom of the queried attribute
               ;; changing, so selective invalidation cannot see it. Rare
               ;; (schema transactions only): start cold.
               (= (:schema parent-db) (:schema child-db))
               (= (:ident-ref-map parent-db) (:ident-ref-map child-db)))
      ;; Only propagate if we have user-visible modified attrs for selective invalidation.
      ;; If modified-attrs is empty or only has system attrs (e.g. purge ops where
      ;; tx-data doesn't list affected user attrs), skip propagation entirely —
      ;; the DB changed but we can't determine which queries are safe to keep.
      (let [user-attrs (disj modified-attrs :db/txInstant)]
        (when (seq user-attrs)
          (let [parent-entries (get @query-result-cache parent-key)
                ;; Selective invalidation scans every cached entry, making
                ;; each COMMIT O(cache size): after a parameterized read
                ;; burst fills a bucket with tens of thousands of entries,
                ;; write throughput collapses (measured: pgbench tpcb
                ;; 70 -> 27 tps). Above this bound, drop the cache for the
                ;; child instead of carrying it — reads re-warm, writes
                ;; stay O(write-set).
                parent-entries (when (and parent-entries
                                          (<= (count parent-entries) 4096))
                                 parent-entries)]
            (when (seq parent-entries)
              (let [removed (volatile! 0)
                    child-entries (reduce-kv
                                   (fn [m k {:keys [attrs weight]}]
                                     (if (or (= attrs :all)
                                             (some modified-attrs attrs))
                                       (do (vswap! removed + (or weight 0))
                                           (dissoc m k))
                                       m))
                                   parent-entries
                                   parent-entries)
                    ;; dissoc preserves metadata, so the inherited running
                    ;; ::weight total must drop by the evicted entries'
                    ;; weights (see bucket-weight).
                    child-entries (vary-meta child-entries assoc ::weight
                                             (- (or (::weight (meta parent-entries))
                                                    (bucket-weight parent-entries))
                                                @removed))]
                (when (seq child-entries)
                  (swap! query-result-cache assoc child-key child-entries))))))))))

(defn- result-cache-clause? [clause]
  (cond
    (instance? Pattern clause)
    (let [raw (dpi/get-source clause)
          pattern (if (source-prefixed-clause? raw) (vec (rest raw)) raw)]
      (and (analyze/data-pattern? pattern) (not (analyze/branch-group? pattern))))
    (or (instance? Predicate clause) (instance? Function clause))
    (contains? value-built-ins (:symbol (:fn clause)))
    (or (instance? And clause) (instance? Or clause) (instance? Not clause))
    (every? result-cache-clause? (:clauses clause))
    :else false))

(defn- result-cache-query? [{:keys [qfind qwhere qhaving]} query]
  (and (plain-input? query)
       (empty? qhaving)
       ;; Rule bodies arrive at execution and may call functions with observable effects.
       (not (some #{'%} (:in query)))
       (every? result-cache-clause? qwhere)
       (every? (fn [el]
                 (or (instance? Variable el) (instance? Pull el)
                     (and (instance? Aggregate el)
                          (contains? value-aggregates
                                     (:symbol (:fn el))))))
               (dpip/find-elements qfind))))

(defn- matching-items?
  "Compare corresponding items in structurally equal forms, skipping shared tails."
  [match? xs ys]
  (loop [xs xs ys ys]
    (or (identical? xs ys)
        (empty? xs)
        (and (match? (first xs) (first ys)) (recur (next xs) (next ys))))))

(defn- same-plan-operand? [x y]
  ;; Variables and operand slots are instructions. Every other argument is
  ;; held by the physical plan and can be passed verbatim to a function.
  (or #?(:clj (identical? x y) :cljs (js/Object.is x y))
      (or (free-var? x) (source? x))
      (ir/literal-operand? x)))

(defn- same-clause-operands? [x y]
  (or (identical? x y)
      (if-not (sequential? x)
        (same-plan-operand? x y)
        (let [head (first x)]
          (cond
            (source? head) (same-clause-operands? (rest x) (rest y))
            (and (sequential? head) (not (analyze/pattern-head? head)))
            (matching-items? same-plan-operand? (rest head) (rest (first y)))
            ;; Scan constants select datoms by value. Projections read the matched datom.
            (or (vector? x) (not (named-clause-head? head))) true
            :else
            (case head
              (not and) (matching-items? same-clause-operands? (rest x) (rest y))
              not-join (matching-items? same-clause-operands? (drop 2 x) (drop 2 y))
              (or or-join)
              (let [branches (if (= head 'or) rest nnext)]
                (matching-items? (fn [a b]
                                   (if (analyze/branch-group? a)
                                     (matching-items? same-clause-operands? a b)
                                     (same-clause-operands? a b)))
                                 (branches x) (branches y)))
              (matching-items? same-plan-operand? (rest x) (rest y))))))))

(defn- same-rule-operands? [rules other]
  (or (identical? rules other)
      (every? (fn [[name branches]]
                (matching-items? (fn [a b]
                                   (or (identical? a b)
                                       (matching-items? same-clause-operands? (rest a) (rest b))))
                                 branches (get other name)))
              rules)))

(defn- same-where-operands? [a b]
  (matching-items? same-clause-operands? a b))

(defn- same-find-operands? [a b]
  (cond
    (identical? a b) true
    (and (sequential? a) (named-clause-head? (first a)))
    (matching-items? same-plan-operand? (rest a) (rest b))
    (sequential? a) (matching-items? same-find-operands? a b)
    :else (same-plan-operand? a b)))

(defn- same-query-operands? [a b]
  (let [a (if (map? a) a (dpi/query->map a))
        b (if (map? b) b (dpi/query->map b))]
    (and (same-where-operands? (:where a) (:where b))
         (matching-items? same-find-operands? (:find a) (:find b))
         (matching-items? same-find-operands? (:having a) (:having b)))))

(defn memoized-parse-query [q]
  (let [k (QueryFormKey. q same-query-operands?)]
    (if-some [cached (get @query-cache k nil)]
      cached
      (let [parsed (parse q)
            qp (assoc parsed ::result-cache? (result-cache-query? parsed q))]
        (vswap! query-cache assoc k qp)
        qp))))

(defn convert-to-return-maps [{:keys [mapping-type mapping-keys]} resultset]
  (let [mapping-keys (map #(get % :mapping-key) mapping-keys)
        convert-fn (fn [mkeys]
                     ;; Per row: this builds a map per result, so it is
                     ;; as unbounded as the result set is. A `zipmap` of
                     ;; a handful of keys is cheap enough that reading
                     ;; the cancel cell for each one would show up, so
                     ;; this ticks rather than checking.
                     (let [tick (qcancel/ticker)]
                       (mapv #(do (tick) (zipmap mkeys %)) resultset)))]
    (condp = mapping-type
      :keys (convert-fn (map keyword mapping-keys))
      :strs (convert-fn (map str mapping-keys))
      :syms (convert-fn (map symbol mapping-keys)))))

(defn- collect-reducible
  "Project through nonmemoizing transducers under the internal resource policy.
   Each stage streams into the next; a duplicate product prefix cannot remain
   pinned in a lazy sequence while the checked distinct sink consumes it."
  [context symbols]
  (let [rels (:rels context)
        width (count symbols)]
    (if (some #(empty? (:tuples %)) rels)
      []
      (do
        (resource/check-size! :collection-tuple (resource/tuple-slots width))
        (let [stages (keep (fn [rel]
                             (let [attrs (select-keys (:attrs rel) symbols)]
                               (when (seq attrs)
                                 (let [copy-map (to-array (map attrs symbols))
                                       tick (qcancel/ticker)]
                                   (mapcat
                                    (fn [#?(:clj ^objects tuple :cljs tuple)]
                                      (eduction
                                       (map (fn [other]
                                              (tick)
                                              (let [out (aclone tuple)]
                                                (dotimes [i width]
                                                  (when-some [idx (aget copy-map i)]
                                                    (aset out i (get other idx))))
                                                out)))
                                       (:tuples rel))))))))
                           rels)]
          (eduction (comp (apply comp stages) (map vec))
                    [(to-array (map #(get (:consts context) %) symbols))]))))))

(defn collect [context symbols]
  (if resource/*max-intermediate-slots*
    (collect-reducible context symbols)
    (->> (-collect context symbols)
         (map vec))))

(defn- tuple-set
  "Collect distinct tuples, reserving only new retained entries. The lazy
   collection pipeline stays lazy; visiting duplicate candidates is not a
   cumulative memory charge. Each candidate's width is checked separately."
  [tuples]
  (if-not resource/*max-intermediate-slots*
    (into #{} tuples)
    (let [output (resource/account :distinct-output)]
      (persistent!
       (reduce (fn [acc tuple]
                 (if (contains? acc tuple)
                   acc
                   (do (resource/reserve! output (resource/tuple-slots (count tuple)))
                       (conj! acc tuple))))
               (transient #{}) tuples)))))

(def default-settings {})

(defn- in-card-seed
  "Value-independent {var → card} cardinality seed for :in bindings, derived
   from binding SHAPE alone (so it is safe to fold into the plan cache key).
   Collection/relation bindings ([?x ...], [[?a ?b]]) bind many rows; tuple and
   scalar bindings bind one. Routes through plan/source-cards so the planner has
   a single produce-side definition of how each cardinality source seeds the
   join-graph estimate. `qin` is the parsed :in vector of binding records."
  [qin]
  (reduce (fn [m b]
            (let [shape (cond (instance? BindColl b)  :collection
                              (instance? BindTuple b) :tuple
                              :else                   :scalar)
                  vars (map :symbol (dpi/collect-vars-distinct b))]
              (merge m (plan/source-cards {:kind :input :shape shape :vars vars}))))
          {} qin))

(defn- substitute-consts
  "Replace const-bound variables in where clauses with their values.
   E.g., [?e :name ?name] with consts {?name \"Ivan\"} → [?e :name \"Ivan\"]."
  [where-clauses consts]
  (if (empty? consts)
    where-clauses
    (mapv (fn [clause]
            (if (and (vector? clause)
                     (not (vector? (first clause)))) ;; not a pred/fn clause
              (mapv (fn [x]
                      (if (and (symbol? x) (contains? consts x))
                        (get consts x)
                        x))
                    clause)
              clause))
          where-clauses)))

(defn- lookup-ref-value?
  "A [attr value] pair — the SHAPE of a lookup ref. Shape alone never proves it
   is one: a variable pull pattern arrives the same way (`:in $ ?p` with
   `[:db/ident :name]`, whose first element is even `:db/unique`). Only resolve
   at a site that must have an entity id."
  [v]
  (and (sequential? v) (= 2 (count v)) (keyword? (first v))))

(defn- resolved-lookup-ref-eid
  "Entity id for `v` if it is a resolvable lookup ref, else nil. Never throws —
   a value that merely looks like one (a pull pattern, a two-element data
   vector) resolves to nil and the caller leaves it alone.

   The schema decides, and it is consulted BEFORE `entid`: a lookup ref on a
   non-unique attribute is an error there, and it logs at :error before raising,
   so a try/catch alone would swallow the exception while still filling the log
   with alarming noise about a value like `[:limit 5]` that was never a lookup
   ref to begin with."
  [db v]
  (when (and (lookup-ref-value? v)
             (dbu/is-attr? db (first v) :db/unique))
    (try (dbu/entid db v)
         (catch #?(:clj Exception :cljs :default) _ nil))))

(declare substitute-consts-with-lookup-refs*)

(defn- clauses-have-lookup-candidates?
  "Structure-only pre-scan: could `resolve-pattern-lookup-refs` change anything
   in these clauses? True when any data-pattern e/v/tx slot holds a keyword or
   collection (ident / lookup-ref candidate). Conservative on unknown forms.
   Schema-independent, so the answer is memoizable per clause form."
  [clauses]
  (letfn [(scan-pattern [c]
            ;; The parser strips the optional source and tags variables and
            ;; blanks separately. Only constants have a :value. This scan is
            ;; memoized by form and never resolves an ID against a database.
            (let [[e a v tx] (:pattern (dpi/parse-pattern c))
                  entity (:value e)
                  value (:value v)
                  transaction (:value tx)]
              (or (not (or (nil? entity) (symbol? entity) (number? entity)))
                  (coll? (:value a))
                  (keyword? value) (coll? value)
                  (keyword? transaction) (coll? transaction))))
          (scan-branch [b]
            (if (analyze/branch-group? b) (some scan-clause b) (scan-clause b)))
          (scan-clause [c]
            (cond
              (source-prefixed-clause? c)
              (let [body (rest c)]
                (if (named-clause-head? (first body))
                  (scan-clause body)
                  (scan-pattern c)))
              (analyze/data-pattern? c) (scan-pattern c)
              ;; predicate/function vector [(f …) …] — untouched by the walk
              (vector? c) false
              (sequential? c)
              (let [h (first c)]
                (cond
                  (not (symbol? h)) true
                  (#{'not 'and} h) (boolean (some scan-clause (rest c)))
                  (= 'not-join h) (some scan-clause (drop 2 c))
                  (= 'or-join h) (some scan-branch (drop 2 c))
                  (= 'or h) (some scan-branch (rest c))
                  ;; rule call — const substitution only, no-op with empty consts
                  :else false))
              :else true))]
    (boolean (some scan-clause clauses))))

(defn- needs-slot-resolution? [db clauses sources]
  ;; Keep both planners on the same literal-validation path, including
  ;; the single-source fast path for clauses with no lookup candidates.
  (or (next sources)
      (and (dbu/db? db) (:attribute-refs? (dbi/-config db)))
      (form-memo [::lookup-candidates clauses]
                 #(clauses-have-lookup-candidates? clauses))))

(defn- substitute-consts-with-lookup-refs
  "Like substitute-consts but also resolves lookup refs in pattern positions.
   Used by the query planner which needs patterns normalized before planning.
   Lookup refs like [:name \"Ivan\"] in e/v positions are resolved to entity IDs.
   For multi-source queries, pass sources so each source-prefixed clause resolves
   against its own db."
  ([db where-clauses consts] (substitute-consts-with-lookup-refs db where-clauses consts nil))
  ([db where-clauses consts sources]
   (if (and (empty? consts) (not (needs-slot-resolution? db where-clauses sources)))
     ;; Nothing to substitute and nothing resolvable — the walk is an identity.
     where-clauses
     (substitute-consts-with-lookup-refs* db where-clauses consts sources))))

(defn- substitute-consts-with-lookup-refs*
  [db where-clauses consts sources]
  (letfn [(resolve-clause
            ([clause] (resolve-clause db clause))
            ([resolve-db clause]
             (cond
              ;; Source-prefixed clauses ($source pattern...) — must be checked BEFORE
              ;; data patterns because [$1 ?e :attr ?v] is also a vector.
               (and (sequential? clause) (symbol? (first clause))
                    (let [s (name (first clause))]
                      (= \$ (first s))))
               (let [src-sym (first clause)
                     src-db (if sources (get sources src-sym resolve-db) resolve-db)
                     inner (source-clause-body clause)]
                 (cons src-sym (resolve-clause src-db inner)))

              ;; Data pattern: [e a v ...]
               (analyze/data-pattern? clause)
               (let [had-consts? (some #(and (symbol? %) (contains? consts %)) clause)
                     substituted (if had-consts?
                                   (mapv (fn [x]
                                           (if (and (symbol? x) (contains? consts x))
                                             (get consts x)
                                             x))
                                         clause)
                                   clause)
                    ;; Use lenient resolution when consts were substituted (values might be invalid),
                    ;; UNLESS the entity position is a lookup ref — those should throw on missing entities.
                     strict? (or (not had-consts?) (lookup-ref? (first substituted)))
                     resolved (if strict?
                                (resolve-pattern-lookup-refs resolve-db substituted)
                                (resolve-pattern-lookup-refs-or-nil resolve-db substituted))]
                 (or resolved substituted))

              ;; (not ...) / (not-join [...] ...)
               (and (sequential? clause) (symbol? (first clause))
                    (#{'not 'not-join} (first clause)))
               (if (= 'not (first clause))
                 (cons 'not (mapv (partial resolve-clause resolve-db) (rest clause)))
                 (let [[_ join-vars & body] clause]
                   (list* 'not-join join-vars (mapv (partial resolve-clause resolve-db) body))))

              ;; (or ...) / (or-join [...] ...)
               (and (sequential? clause) (symbol? (first clause))
                    (#{'or 'or-join} (first clause)))
               (if (= 'or (first clause))
                 (cons 'or (map (fn [branch]
                                  (if (analyze/branch-group? branch)
                                    (mapv (partial resolve-clause resolve-db) branch)
                                    (resolve-clause resolve-db branch)))
                                (rest clause)))
                 (let [[_ join-vars & branches] clause]
                   (list* 'or-join join-vars
                          (map (fn [branch]
                                 (if (analyze/branch-group? branch)
                                   (mapv (partial resolve-clause resolve-db) branch)
                                   (resolve-clause resolve-db branch)))
                               branches))))

              ;; (and ...)
               (and (sequential? clause) (= 'and (first clause)))
               (cons 'and (mapv (partial resolve-clause resolve-db) (rest clause)))

              ;; Source-prefixed: already handled at top of cond

              ;; Rule calls: (rule-name ?arg1 ?arg2 ...) — substitute scalar consts in args.
              ;; Only substitute data values (numbers, strings, keywords, booleans),
              ;; NOT function references (IFn), since those are used as higher-order args
              ;; in rules like (match ?pred ?x ?y) and must resolve at execution time.
               (and (sequential? clause) (not (vector? clause))
                    (symbol? (first clause))
                   ;; Not a known special form
                    (not (logical-clause-heads (first clause)))
                   ;; Not source-prefixed
                    (not (and (string? (name (first clause)))
                              (= \$ (first (name (first clause)))))))
               (let [rule-name (first clause)
                     args (rest clause)
                     scalar? (fn [v]
                               (or (number? v) (string? v) (keyword? v)
                                   (boolean? v) (nil? v) (uuid? v)
                                   (inst? v)))
                     substituted-args (map (fn [x]
                                             (if (and (symbol? x) (contains? consts x))
                                               (let [v (get consts x)]
                                                 (cond
                                                   (scalar? v) v
                                                    ;; A lookup-ref const has to arrive as
                                                    ;; the ENTITY ID here: `scalar?` rejects
                                                    ;; vectors, so the rule's parameter was
                                                    ;; left a free var with nothing to bind
                                                    ;; it and the rule matched everything.
                                                    ;; This is the only site that needs the
                                                    ;; resolved id — pattern positions
                                                    ;; resolve via resolve-pattern-lookup-refs
                                                    ;; — so resolve HERE rather than rewriting
                                                    ;; the const itself, which would also
                                                    ;; corrupt its non-entity uses.
                                                   :else (or (resolved-lookup-ref-eid resolve-db v) x)))
                                               x))
                                           args)]
                 (apply list rule-name substituted-args))

              ;; Anything else (predicates, functions): substitute consts in data args only.
              ;; Don't substitute the function/predicate name (position 0 of the call form)
              ;; since context-resolve-val already handles consts lookup at execution time.
              ;; Only substitute data-position args (non-function variables) so the plan
              ;; can use ground values for index selection.
               :else
               (if (and (vector? clause) (not (vector? (first clause))))
                 (mapv (fn [x]
                         (cond
                           (and (symbol? x) (contains? consts x))
                           (get consts x)
                          ;; Recurse into predicate/function call lists like (> ?s ?min_s)
                          ;; but don't substitute the fn name (first element)
                           (sequential? x)
                           (let [substituted (map-indexed
                                              (fn [i y]
                                                (if (and (pos? i)
                                                         (symbol? y)
                                                         (contains? consts y))
                                                  (get consts y)
                                                  y))
                                              x)]
                             (if (list? x) (apply list substituted) (vec substituted)))
                           :else x))
                       clause)
                 clause))))]
    (mapv resolve-clause where-clauses)))

;; ---------------------------------------------------------------------------
;; Pre-fold clause-binding validation (the planner's shared oracle).
;;
;; The base engine resolves clauses by fixpoint: a predicate or negation whose
;; inputs are not bound YET is deferred and retried, and when a whole pass
;; makes no progress `datahike.tools/resolve-clauses` raises "Cannot resolve
;; any more clauses". What that converges to is purely syntactic:
;;
;;   * a predicate is legal iff every free var in its args is bound by :in or
;;     produced by some other clause;
;;   * a negation is legal iff AT LEAST ONE of its vars is.
;;
;; The planner cannot re-derive this after planning starts, for two reasons:
;;   1. `substitute-consts-with-lookup-refs` folds scalar :in values into the
;;      clauses, and a plain `not` — unlike `not-join` — has no declared var
;;      vector to keep the var alive, so the evidence is destroyed.
;;   2. Plans are CACHED by [clauses bound-vars rules in-cards schema-hash],
;;      all post-fold: `(not [?e :age ?x])` with ?x=10 and `(not [?e :age 10])`
;;      with an unused ?x in :in produce an identical key, yet one is legal and
;;      the other must raise. No post-fold check can tell them apart.
;; So the check runs BEFORE the fold, on the clauses the user actually wrote.

(defn- clause-output-vars
  "Vars a where-clause can BIND. Predicates and negations only CONSTRAIN, so
   their vars have to be produced elsewhere. Permissive by construction:
   anything unrecognized contributes all of its vars, because falsely
   rejecting a legal query is far worse than missing an illegal one."
  [clause]
  (let [ci (analyze/classify-clause clause)]
    (case (:type ci)
      (:predicate :not :not-join) #{}
      :function      (analyze/extract-vars (:binding ci))
      :and           (into #{} (mapcat clause-output-vars) (:sub-clauses ci))
      :or            (into #{} (mapcat (fn [b]
                                         (if (analyze/branch-group? b)
                                           (into #{} (mapcat clause-output-vars) b)
                                           (clause-output-vars b))))
                           (:branches ci))
      :or-join       (into #{} (filter free-var?) (flatten (seq (:join-vars ci))))
      :source-prefix (clause-output-vars (:inner-clause ci))
      ;; :pattern — also rule invocations, which do bind their args — and :unknown
      (:vars ci))))

(defn- branch-clauses
  "A branch of an or/or-join is either a single clause or a seq of them."
  [b]
  (if (analyze/branch-group? b) (vec b) [b]))

(declare plan-rule-literals)

(defn- nested-planner-scope
  "Check scoped execution requirements and record rules reached from this component."
  [context clauses f]
  (let [visited (volatile! #{})
        arguments (volatile! {})
        literal-call? (volatile! false)]
    (letfn [(visit [source body]
              (or (f source body) (some #(nested? source %) body)))
            (nested? [source clause]
              (if (rule? context clause)
                (let [qualified? (source? (first clause))
                      [source call] (if qualified? [(first clause) (rest clause)] [source clause])
                      rule (first call)
                      key [source rule]]
                  (when (and (not @literal-call?) (some (complement symbol?) (rest call)))
                    (vreset! literal-call? true))
                  (cond
                    (and (not= '$ source) #?@(:cljs [(not (::scope context))])
                         (nil? (logical/planning-db (get (:sources context) source))))
                    "rule source has no planner-eligible database"

                    (plan-rule-literals context source call arguments)
                    "a literal rule argument requires slot-specific resolution"

                    (not (contains? @visited key))
                    (do (vswap! visited conj key)
                        (some #(visit source (rest %)) (get (:rules context) rule)))))
                (when (and (sequential? clause)
                           (or (named-clause-head? (first clause)) (source? (first clause))))
                  (if (source? (first clause))
                    (visit (first clause) [(if (vector? clause) (subvec clause 1) (rest clause))])
                    (let [{:keys [type sub-clauses branches]} (analyze/classify-clause clause)]
                      (case type
                        (:and :not :not-join) (visit source sub-clauses)
                        (:or :or-join) (some #(visit source (branch-clauses %)) branches)
                        nil))))))]
      (let [reason (some #(nested? '$ %) clauses)]
        (when (or reason (seq @visited))
          {:reason reason :rule-scopes @visited :arguments (not-empty @arguments)
           :literal-call? @literal-call?})))))

;; ---------------------------------------------------------------------------
;; A scalar :in var inside an or-join / not-join that does not declare it
;;
;; `(or-join [?e] …)` and `(not-join [?e] …)` unify ONLY the declared vars with
;; the surrounding query; every other var in the body is local to it. That holds
;; for a var bound by a pattern and for a collection input, and it is Datomic's
;; rule for a scalar input as well. For years it did not hold here for a scalar:
;; its value was written into the clause text before anything looked at scopes,
;; so it reached into every body regardless of the declared list —
;;
;;   [:find ?e :in $ ?x :where [?e :kind "k1"] (or-join [?e] [?e :name ?x] [?e :group ?x])]
;;
;; meant "name or group IS ?x" with the value folded, and means "has a name or a
;; group" under the rule (and in Datomic, and with the value bound as a relation).
;; The two readings give different answers, silently. So this shape is REFUSED
;; rather than quietly given either meaning: the fix is one symbol, and an answer
;; that changes without notice is worse than a query that does not run.

(defn- undeclared-scoped-inputs
  "Scalar :in vars used inside an or-join / not-join body whose declared var list
   omits them, as [{:var ?x :clause (or-join [?e] …)} …]; nil when there are none.
   `inputs` is the set of scalar input var symbols."
  [where inputs]
  (when (seq inputs)
    (let [found (volatile! [])
          join? (fn [h] (and (symbol? h) (contains? #{"or-join" "not-join"} (name h))))
          src?  (fn [x] (and (symbol? x) (= \$ (first (name x)))))]
      (letfn [(walk [form visible scope]
                (cond
                  (and (seq? form) (seq form))
                  (let [inner (if (and (src? (first form)) (join? (second form))) (rest form) form)
                        h (first inner)]
                    (cond
                      ;; a quoted form is data: its vars are its own
                      (= 'quote h) nil
                      (join? h)
                      (let [declared (into #{} (filter symbol?) (flatten (second inner)))
                            vis (into #{} (filter declared) visible)]
                        (doseq [c (nnext inner)] (walk c vis inner)))
                      :else (doseq [c form] (walk c visible scope))))

                  (or (vector? form) (seq? form) (set? form) (map? form))
                  (doseq [c form] (walk c visible scope))

                  (and scope (symbol? form) (contains? inputs form) (not (contains? visible form)))
                  (vswap! found conj {:var form :clause scope})))]
        (doseq [c where] (walk c inputs nil)))
      (not-empty (vec (distinct @found))))))

(defn- raise-undeclared-scoped-input!
  [{v :var clause :clause}]
  (let [[h vars] (if (and (symbol? (first clause)) (= \$ (first (name (first clause)))))
                   (rest clause) clause)]
    (log/raise v " is bound by :in but not declared in (" h " " vars " …). "
               "Inside that body it is a new variable, not the input. "
               "Declare it: (" h " " (conj (vec vars) v) " …)."
               {:error :query/where :form clause :vars #{v}})))

;; ---------------------------------------------------------------------------
;; A scalar :in lookup ref in ENTITY position resolves or raises
;;
;; With the value folded into the clauses, a lookup ref that names no entity raises
;; ("Nothing found for entity id …"), as it does in Datomic. Bound as a relation it
;; was resolved leniently — `resolved-lookup-ref-eid` leaves what it cannot resolve
;; alone, because a two-element vector in a relation need not be a lookup ref at all —
;; and the query quietly returned nothing. For a scalar used as an ENTITY there is no
;; such doubt, so the two ways of binding it must agree.

(defn- entity-position-sources
  "The source symbols (`$` for the default) in whose data patterns `sym` is the entity."
  [where sym]
  (let [found (volatile! #{})
        src? (fn [x] (and (symbol? x) (= \$ (first (name x)))))]
    (letfn [(walk [form src]
              (cond
                (and (vector? form) (seq form) (not (sequential? (first form))))
                (let [[src form] (if (src? (first form)) [(first form) (subvec form 1)] [src form])]
                  (when (= sym (first form)) (vswap! found conj src)))

                (and (seq? form) (seq form))
                (cond
                  (= 'quote (first form)) nil
                  (src? (first form)) (doseq [c (rest form)] (walk c (first form)))
                  :else (doseq [c (rest form)] (walk c src)))

                (sequential? form) (doseq [c form] (walk c src))))]
      (doseq [c where] (walk c '$)))
    @found))

(defn- scalar-input-shape
  "What the per-call input checks need, computed once per query form: the scalar :in
   vars with their argument positions, any that an or-join / not-join body uses without
   declaring, and for each var the sources in whose patterns it is the entity."
  [where qin]
  (let [scalars (into [] (keep-indexed
                          (fn [i b]
                            (when (and (instance? BindScalar b) (instance? Variable (:variable b)))
                              [i (get-in b [:variable :symbol])])))
                      qin)]
    {:scalars scalars
     :undeclared (when (seq scalars)
                   (vec (undeclared-scoped-inputs where (into #{} (map second) scalars))))
     :entity-sources (into {} (keep (fn [[_ sym]]
                                      (when-let [srcs (seq (entity-position-sources where sym))]
                                        [sym srcs])))
                           scalars)}))

(defn- check-scalar-inputs!
  "The two checks every scalar :in value gets, on both engines and before anything is
   folded: it is not used undeclared inside an or-join / not-join (see
   `undeclared-scoped-inputs`), and as a lookup ref in entity position it resolves, or
   raises exactly as the folded path does."
  [where qin args sources #?@(:cljs [pending])]
  (let [{:keys [scalars undeclared entity-sources]}
        (form-memo [::scalar-input-shape where qin] #(scalar-input-shape where qin))]
    (when (seq scalars)
      (let [args (vec args)]
        ;; a function-valued input is called, not unified: it stays visible everywhere
        (when (seq undeclared)
          (when-let [u (first (remove (fn [{v :var}]
                                        (some (fn [[i sym]] (and (= sym v) (fn? (nth args i nil))))
                                              scalars))
                                      undeclared))]
            (raise-undeclared-scoped-input! u)))
        ;; the fold resolves these itself, and raises
        (when (seq entity-sources)
          (doseq [[i sym] scalars
                  :let [v (nth args i nil)]
                  :when (lookup-ref-value? v)
                  src (get entity-sources sym)
                  :let [db (get sources src)]
                  :when (dbu/db? db)]
            #?(:clj (dbu/entid-strict db v)
               :cljs (if pending
                       (vswap! pending conj [src v])
                       (dbu/entid-strict db v)))))))))

(defn- validate-clause-bindings
  "Raise if a predicate references a var nothing can bind, or a negation
   references no bindable var at all — the contract the base engine's
   fixpoint resolver converges to. See the comment above."
  [clauses scope]
  (let [scope (into (set scope) (mapcat clause-output-vars) clauses)]
    (doseq [clause clauses]
      (let [ci (analyze/classify-clause clause)]
        (case (:type ci)
          ;; A predicate FILTERS on its args and a function READS its args to
          ;; produce its binding form, so for both, every arg var must be
          ;; bindable somewhere. `plan/args-free-vars` is the planner's own
          ;; definition of "input var" — it recurses into seq forms but treats
          ;; a data literal (a nested `q` query, a set, a vector) as opaque,
          ;; because vars inside one are lexically scoped there. A raw
          ;; `extract-vars` walk re-introduced exactly the phantom-input bug
          ;; that function was written for (#814), here as a hard raise.
          ;; `(quote ?x)` is a constant, not a reference — skip those args.
          (:predicate :function)
          (let [need (cond-> (into #{} (filter free-var?)
                                   (plan/args-free-vars
                                    (remove analyze/quote-form? (:args ci))))
                       ;; a higher-order call's fn var is an input as well
                       (free-var? (:fn-sym ci)) (conj (:fn-sym ci)))
                missing (set/difference need scope)]
            (when (seq missing)
              ;; Lead with the base engine's own wording: query-engine-parity-test
              ;; pins that BOTH engines report an unresolvable clause identically,
              ;; and a downstream error-string matcher should not have to know
              ;; which engine ran. The detail follows the prefix.
              (log/raise "Cannot resolve any more clauses — insufficient bindings: "
                         missing " not bound in " clause
                         {:error :query/where :form clause :vars missing})))

          (:not :not-join)
          (let [nvars (into #{} (filter free-var?) (:vars ci))]
            (when (and (seq nvars) (empty? (set/intersection nvars scope)))
              (log/raise "Cannot resolve any more clauses — insufficient bindings: none of "
                         nvars " is bound in " clause
                         {:error :query/where :form clause}))
            (validate-clause-bindings (vec (:sub-clauses ci)) scope))

          :and (validate-clause-bindings (vec (:sub-clauses ci)) scope)

          (:or :or-join)
          (doseq [b (:branches ci)]
            (validate-clause-bindings (branch-clauses b) scope))

          :source-prefix
          (validate-clause-bindings [(:inner-clause ci)] scope)

          nil)))))

(defn- tuple-val
  [t idx]
  (if (da/array? t) (aget ^objects t idx) (get t idx)))

(defn- assoc-tuple
  "Set index `idx` of an :in tuple, which is either a vector or an array.
   An array is copied to an Object[] first: a typed array (PersistentVector[],
   say) cannot hold the Long we are about to store."
  [t idx v]
  (if (da/array? t)
    #?(:clj (let [^objects new-arr (object-array (alength ^objects t))]
              (System/arraycopy ^objects t 0 new-arr 0 (alength ^objects t))
              (aset new-arr (int idx) v)
              new-arr)
       :cljs (let [new-arr (.slice t)]
               (aset new-arr idx v)
               new-arr))
    (assoc t idx v)))

(defn- foreign-source-vars
  "The :in vars that some clause may read from a source other than `$`.

   Their lookup refs cannot be resolved against the primary db — `[:uid \"u1\"]`
   denotes a different entity in a different database — so they are left alone
   for the target source to resolve at match time. Every OTHER var resolves
   normally, even in a multi-source query: the mere presence of a second source
   used to disable lookup-ref resolution for the whole query, including vars that
   only ever touch `$`, and their raw vectors then silently matched no rows.

   A clause counts as foreign if a foreign source symbol appears ANYWHERE in it,
   not just in head position. Datahike's source-taking *functions* carry it as an
   argument — `[(get-else $2 ?e :name \"x\") ?n]`, `[(missing? $2 ?e :name)]`,
   a nested `q` over `$2` — and a head-position-only test resolved `?e` against
   the primary db and handed the wrong entity id to the other source.

   Over-collecting is safe: a var that is skipped merely goes unresolved, which
   is what the whole query used to do. Under-collecting is a wrong answer. So
   when rules are in play this returns `:all` — a rule body can read a foreign
   source and never appears in `:where`, so no clause scan can see it."
  [where-clauses in-spec]
  (let [foreign? (fn [x] (and (symbol? x) (source? x) (not= '$ x)))
        parts (fn [clause] (tree-seq coll? seq (list clause)))]
    (if (some #{'%} in-spec)
      :all
      (into #{}
            (comp (filter (fn [c] (some foreign? (parts c))))
                  (mapcat (fn [c] (filter free-var? (parts c)))))
            where-clauses))))

;; ---------------------------------------------------------------------------
;; Idents passed as inputs (#75)
;;
;; Datomic resolves a keyword input to the entity it names wherever a pattern
;; expects an entity: the entity and tx positions, and the value position of a
;; ref attribute. Anywhere else — a keyword attribute's value, a predicate, an
;; attribute position — the keyword stays a keyword. The relational engine does
;; this per pattern at match time (`rel/getter-fn`). The planner fixes its plan
;; before it sees a row, so it resolves the input up front when every use of the
;; variable expects an entity, and leaves a variable used both ways to the
;; relational engine.

(defn- entity-input-vars
  "Input variables carrying a keyword or a lookup ref eligible for resolution
   against the primary source.

   It looks at EVERY tuple. Looking at the first alone skipped resolution for
   `:in [?e ...]` with `[103 [:uid \"u100\"]]`: the raw vector was then joined
   against entity ids, matched nothing, and that row silently vanished. A
   collection binding may mix entity ids, lookup refs and idents freely.
   Scalars bound as relations are covered too; a scalar folded into :consts
   is not an input relation and is resolved by the const fold."
  [context-in skip-vars]
  (reduce
   (fn [acc rel]
     (let [cols (vec (:attrs rel))
           n (count cols)]
       (reduce
        (fn [acc t]
          (let [arr? (da/array? t)]
            (loop [i 0 acc acc]
              (if (>= i n)
                acc
                (let [[sym idx] (nth cols i)
                      x (if arr? (aget ^objects t idx) (get t idx))]
                  (recur (inc i)
                         (if (or (keyword? x)
                                 (and (lookup-ref-value? x) (not (contains? skip-vars sym))))
                           (conj acc sym)
                           acc)))))))
        acc
        (:tuples rel))))
   #{}
   (:rels context-in)))

(defn- input-values
  "The values `sym` is bound to by an :in binding, or nil if it is not one."
  [context-in sym]
  (some (fn [rel]
          (when-let [idx (get (:attrs rel) sym)]
            (into #{} (map #(rel/tget % idx)) (:tuples rel))))
        (:rels context-in)))

(defn- keyword-attribute? [db attr]
  (when (and (dbu/db? db) (keyword? attr))
    (let [value-type (:db/valueType (dbu/attr-schema db attr))]
      (= :db.type/keyword
         (if (number? value-type)
           (dbi/ident-for db value-type :allow-missing)
           value-type)))))

(defn- scoped-ident-uses
  "Trace a variable through clauses and rule heads. Each pattern use carries the
   source that interprets its slots. An unqualified child inherits its caller."
  [db context-in clauses v]
  (let [rules (:rules context-in)
        seen (volatile! #{})]
    (letfn [(mentions? [form v] (some #(= v %) (tree-seq coll? seq form)))
            (value-use [db a]
              (cond
                (or (keyword? a) (number? a)) (if (dbu/ref? db a) :entity :raw)
                (symbol? a) (let [attrs (input-values context-in a)]
                              (cond
                                (and (seq attrs) (every? #(and (or (keyword? %) (number? %))
                                                               (not (dbu/ref? db %)))
                                                         attrs)) :raw
                                (and (seq attrs) (every? #(and (or (keyword? %) (number? %))
                                                               (dbu/ref? db %))
                                                         attrs)) :entity
                                :else :unknown))
                :else :unknown))
            (pattern-uses [source [e a val tx] v]
              (let [db (if source (get (:sources context-in) source) db)]
                (into #{} (map (fn [role] [source role]))
                      (cond-> #{}
                        (= e v) (conj :entity)
                        (= tx v) (conj :entity)
                        (= a v) (conj :attribute)
                        (= val v) (conj :value-slot (if (dbu/db? db) (value-use db a) :unknown))
                        (and (= val v) (keyword-attribute? db a)) (conj :keyword-output)))))
            (rule-uses [source clause v]
              (let [rule-name (first clause)
                    args (vec (rest clause))]
                (if-let [branches (get rules rule-name)]
                  (into #{}
                        (mapcat
                         (fn [i]
                           (when (and (= v (nth args i))
                                      (not (contains? @seen [source rule-name i])))
                             (vswap! seen conj [source rule-name i])
                             (mapcat (fn [[head & body]]
                                       (let [params (vec (analyze/rule-params head))]
                                         (when (< i (count params))
                                           (walk source body (nth params i)))))
                                     branches))))
                        (range (count args)))
                  #{[source :raw]})))
            (uses [source clause v]
              (cond
                (not (mentions? clause v)) #{}
                (source? (first clause))
                (let [inner (rest clause)]
                  (uses (first clause) (if (named-clause-head? (first inner)) inner (vec inner)) v))
                (analyze/data-pattern? clause) (pattern-uses source clause v)
                (and (seq? clause) ('#{not or and} (first clause)))
                (into #{} (mapcat #(branch-uses source % v)) (rest clause))
                (and (seq? clause) ('#{not-join or-join} (first clause)))
                (into #{} (mapcat #(branch-uses source % v)) (drop 2 clause))
                (and (seq? clause) (symbol? (first clause)))
                (rule-uses source clause v)
                (and (vector? clause) (sequential? (first clause)))
                (let [{:keys [type binding fn-sym args]} (analyze/classify-clause clause)]
                  (if (and (= :function type) (contains? (analyze/extract-vars binding) v))
                    (let [columns (:binding-columns (analyze/external-engine-meta fn-sym))]
                      (if (and (sequential? columns) (= :entity-id (first columns))
                               (= v (first (analyze/external-binding-vars binding))))
                        (cond-> #{[source :entity]} (mentions? args v) (conj [source :raw]))
                        #{[source :raw] [source :function-output]}))
                    #{[source :raw]}))
                :else #{[source :raw]}))
            (branch-uses [source c v]
              ;; an `or` branch may be a vector of clauses; a pattern whose
              ;; entity is a lookup ref also starts with a vector, of a keyword
              (if (analyze/branch-group? c)
                (walk source c v)
                (uses source c v)))
            (walk [source clauses v]
              (into #{} (mapcat #(uses source % v)) clauses))]
      (walk nil clauses v))))

(defn- ident-uses
  "Project scoped uses onto the input binding's database. Entity IDs and
   ref values in another database require per-pattern comparison."
  [db context clauses v]
  (into #{}
        (map (fn [[source role]]
               (if (and source (not (identical? db (get (:sources context) source)))
                        (#{:entity :value-slot} role))
                 :unknown role)))
        (scoped-ident-uses db context clauses v)))

(defn- plan-rule-literals
  "Record a source-local constant only when every consuming branch agrees on
   its representation. Return truthy when comparison or validation needs rows."
  [context source [rule & args] arguments]
  (some (fn [[i arg]]
          (when (or (attr? arg) (coll? arg))
            (let [db (get (:sources context) source)
                  uses (into #{} (mapcat (fn [[head & body]]
                                           (let [params (analyze/rule-params head)]
                                             (scoped-ident-uses db context body (nth params i nil)))))
                             (get (:rules context) rule))
                  roles (into #{} (map second) uses)
                  consumers (into #{} (keep (fn [[src role]]
                                              (when (#{:entity :attribute} role)
                                                [(or src source) role]))) uses)
                  [consumer slot] (when (and (= 1 (count consumers))
                                             (= 1 (count (disj roles :value-slot))))
                                    (first consumers))]
              (cond
                slot
                (let [db (get (:sources context) consumer)
                      value (when (dbu/db? db)
                              (case slot
                                :entity (let [v (rel/entity-slot-value db true true arg)]
                                          (when (number? v) v))
                                :attribute (let [v (rel/attribute-slot-value db arg nil)]
                                             (when (or (number? v) (keyword? v) (string? v)) v))))]
                  (if (some? value)
                    (do (vswap! arguments assoc-in [source [rule i arg]] value) false)
                    true))

                (some #{:unknown :entity :attribute} roles) true
                ;; Datom value validation depends on the attribute schema.
                (and (contains? roles :value-slot) (vector? arg) (not= 2 (count arg))) true
                :else false))))
        (map-indexed vector args)))

(defn- entity-input-plan
  "Which ident or lookup-ref :in variables the planner resolves to entities up
   front (`:resolve`), and whether some variable is used in a way only the
   relational engine resolves per pattern (`:mixed?`): both as an entity and
   as a plain value, or where the planner cannot tell before it sees rows."
  [db context-in where-clauses skip-vars input-vars]
  (if (empty? input-vars)
    {:resolve #{} :mixed? false}
    (reduce (fn [acc v]
              (let [u (ident-uses db context-in where-clauses v)]
                (cond
                  (contains? u :unknown) (assoc acc :mixed? true)
                  (not (contains? u :entity)) acc
                  (or (contains? u :raw) (contains? u :attribute)
                      (= :all skip-vars) (contains? skip-vars v))
                  (assoc acc :mixed? true)
                  :else (update acc :resolve conj v))))
            {:resolve #{} :mixed? false}
            input-vars)))

(defn- resolve-input-entities
  "Replace each input value in the columns `col?` accepts by the entity id
   `resolve` gives for it (nil: leave it). Returns [context-in' reverse-map
   ambiguous?]: the reverse map {var {eid original}} restores the caller's
   value in results; `ambiguous?` says two different inputs of one variable
   name the same entity (`:an/ident` and its id, or a lookup ref and an
   ident), which a reverse map of one original per entity cannot restore —
   it collapsed their rows into one."
  [context-in col? resolve]
  (let [reverse-map (volatile! {})
        raw (volatile! {})
        ambiguous? (volatile! false)
        context-in'
        (update context-in :rels
                (fn [rels]
                  (mapv (fn [rel]
                          (let [cols (filterv (fn [[sym _]] (col? sym)) (:attrs rel))]
                            (if (or (empty? cols) (empty? (:tuples rel)))
                              rel
                              (assoc rel :tuples
                                     (mapv (fn [tuple]
                                             (reduce
                                              (fn [t [sym idx]]
                                                (let [x (tuple-val t idx)]
                                                  (if-let [eid (resolve x)]
                                                    (let [prior (get-in @reverse-map [sym eid] ::none)]
                                                      (when-not (or (= ::none prior) (= prior x))
                                                        (vreset! ambiguous? true))
                                                      (vswap! reverse-map assoc-in [sym eid] x)
                                                      (assoc-tuple t idx eid))
                                                    (do (when (number? x)
                                                          (vswap! raw update sym (fnil conj #{}) x))
                                                        t))))
                                              tuple cols))
                                           (:tuples rel))))))
                        rels)))]
    (when (some (fn [[sym m]] (some #(contains? (get @raw sym) %) (keys m))) @reverse-map)
      (vreset! ambiguous? true))
    [context-in' (not-empty @reverse-map) @ambiguous?]))

(defn- resolve-entity-bindings
  "Only variables used as entities are eligible for input-wide resolution."
  [db context-in vars]
  (if (empty? vars)
    [context-in nil false]
    (resolve-input-entities context-in vars
                            #(if (keyword? %)
                               (dbu/entid db %)
                               (resolved-lookup-ref-eid db %)))))

(defn- row-binding [clause source]
  (when (vector? clause)
    (let [{:keys [type a v fn-sym args binding source-sym inner-clause]}
          (analyze/classify-clause clause)]
      (case type
        :source-prefix (recur inner-clause source-sym)
        :pattern (when (or (free-var? a) (number? a) (and (free-var? v) (keyword? a)))
                   {:var v :source source :attr a :pattern? true})
        :function (when (and (= 'get-else fn-sym) (free-var? binding))
                    (let [[source _ attr default] args]
                      {:var binding :source source :attr attr
                       :ident-default? (keyword? default)}))
        nil))))

(defn- planner-slot-requirement
  "Identify the slot comparison required by these row bindings."
  [db context source clauses]
  (let [bindings (form-memo
                  [::row-bindings source clauses]
                  #(into [] (keep (fn [clause]
                                    (when-let [binding (row-binding clause source)]
                                      (assoc binding :producer clause))))
                         clauses))
        ref-attribute-vars (into #{}
                                 (keep (fn [{:keys [source attr pattern?]}]
                                         (when (and pattern? (free-var? attr))
                                           (let [source-db (get (:sources context) source)]
                                             (when (and (dbu/db? source-db)
                                                        (:attribute-refs? (dbi/-config source-db)))
                                               attr)))))
                                 bindings)]
    (some (fn [{:keys [var source attr pattern? ident-default? producer]}]
            (let [source-db (get (:sources context) source)
                  refs? (when (dbu/db? source-db) (:attribute-refs? (dbi/-config source-db)))
                  needs-attribute-resolution? (fn [value]
                                                (cond
                                                  (number? value) (or (not refs?)
                                                                      (nil? (dbi/-ident-for source-db value)))
                                                  (keyword? value) refs?
                                                  :else (or (sequential? value) #?(:cljs (array? value) :clj false))))
                  other-clauses (remove #{producer} clauses)
                  produces-keyword? (and (free-var? var)
                                         (or ident-default? (keyword-attribute? source-db attr)))
                  entity-use? (fn [v]
                                (let [uses (ident-uses db context other-clauses v)]
                                  (or (contains? uses :entity) (contains? uses :unknown))))]
              (cond
                (and pattern? (dbu/db? source-db) (number? attr)
                     (needs-attribute-resolution? attr))
                :numeric-attribute

                (and pattern? (dbu/db? source-db) (free-var? attr)
                     (or (needs-attribute-resolution? (get (:consts context) attr))
                         (some needs-attribute-resolution? (input-values context attr))
                         (and (not refs?) (entity-use? attr))))
                :bound-attribute

                (and produces-keyword? (contains? ref-attribute-vars var))
                :keyword-as-attribute

                (and produces-keyword? (entity-use? var))
                :keyword-as-entity)))
          bindings)))

(def ^:private slot-requirement-reason
  {:numeric-attribute "a numeric attribute needs resolution in its source"
   :bound-attribute "an attribute binding needs a source-specific comparison"
   :keyword-as-attribute "a row-produced keyword may be matched in a reference attribute slot"
   :keyword-as-entity "a row-produced keyword may be matched in an entity slot"})

(defn- binding-order-sensitive?
  "Can a clause establish a binding whose representation another clause
   interprets by slot? The cost planner can reorder those two clauses."
  [db context clauses]
  (when (next clauses)
    (some (fn [clause]
            (let [unprefixed (if (source? (first clause)) (rest clause) clause)
                  head (first unprefixed)
                  scoped? (or (rule? context clause) (contains? '#{and or or-join} head))
                  function? (and (sequential? head) (symbol? (first head)) (= 2 (count unprefixed)))]
              (when (or scoped? function?)
                (let [others (remove #{clause} clauses)]
                  (some (fn [v]
                          (let [uses (ident-uses db context others v)
                                entity-use? (or (:entity uses) (:unknown uses))
                                attribute-use? (:attribute uses)]
                            (when (or entity-use? attribute-use?)
                              (let [producer-db (if (source? (first clause))
                                                  (get (:sources context) (first clause))
                                                  db)
                                    producer-uses (when (dbu/db? producer-db)
                                                    (ident-uses producer-db context [unprefixed] v))]
                                (or (:function-output producer-uses)
                                    (:keyword-output producer-uses)
                                    (and (:attribute producer-uses) entity-use?)
                                    (and (:entity producer-uses) attribute-use?))))))
                        (clause-output-vars clause))))))
          clauses)))

(defn- input-pattern-scan?
  "One ordinary pattern can consume an ident from the original input rows.
   Its compiled scan and relation join both compare in the pattern's slots."
  [db clauses input-vars]
  (when (and (seq input-vars) (= 1 (count clauses)) (instance? DB db))
    (let [[pattern] clauses
          [e a v] pattern]
      (and (vector? pattern) (= 3 (count pattern)) (keyword? a)
           (not= e v)
           (or (contains? input-vars e)
               (and (contains? input-vars v) (rel/ref-slot? db a)))))))

(defn- paired-input-scan? [db context clauses]
  (when (and (= 1 (count clauses)) (instance? DB db))
    (let [[pattern] clauses
          [e a v] pattern]
      (and (vector? pattern) (= 3 (count pattern))
           (free-var? a) (free-var? v) (distinct? e a v)
           (some #(and (contains? (:attrs %) a) (contains? (:attrs %) v)) (:rels context))))))

(defn- ordered-binding-scope?
  [db context clauses]
  (and (instance? DB db)
       (= #{'$} (set (keys (:sources context))))
       (every? (fn [clause]
                 (and (vector? clause)
                      (let [[head attr value] clause]
                        (if (not (analyze/pattern-head? head))
                          (and (= 2 (count clause))
                               (symbol? (first head))
                               (not (free-var? (first head)))
                               (not (analyze/external-engine-meta (first head)))
                               (free-var? attr)
                               (every? #(or (free-var? %)
                                            #?@(:cljs [(and (::scope context) (= '$ %))])
                                            (not (or (symbol? %) (seq? %))))
                                       (rest head)))
                          (and (= 3 (count clause)) (keyword? attr)
                               (not= head value)
                               (not (source? head))
                               (or (keyword? head) (integer? head) (symbol? head)
                                   (lookup-ref? head)))))))
               clauses)))

(defn- resolve-planner-inputs
  "Lookup refs and idents among the inputs become entity ids for the planner,
   with a reverse map that keeps the caller's values for the results. Returns
   {:context context-in' :reverse-map m}, or {:reason why} when only the
   relational engine, which resolves per pattern, can answer: an ident input
   used both as an entity and as a plain value (or where the planner cannot
   tell), or two different inputs of one variable naming the same entity.

   Vars a FOREIGN source reads are not resolved against the primary db — a
   lookup ref means a different entity in a different database — and are left
   for per-source resolution at match time. Scoping this per var rather than
   per query matters: any second source, used or not, used to disable
   resolution wholesale."
  [db context-in query multi-source?]
  (let [clauses (:where query)]
    (if (and #?@(:cljs [(not (::scope context-in))])
             (not multi-source?) (paired-input-scan? db context-in clauses))
      {:context (assoc context-in :input-pattern-scan? true)}
      (let [slot (planner-slot-requirement db context-in '$ clauses)
            order-sensitive? (or (= :keyword-as-entity slot)
                                 (binding-order-sensitive? db context-in clauses))
            ordered? (and order-sensitive? (ordered-binding-scope? db context-in clauses))
            local-reason (or (when (and multi-source? #?@(:cljs [(not (::scope context-in))])
                                        (some #(and (dbu/db? %) (nil? (logical/planning-db %)))
                                              (vals (:sources context-in))))
                               "a secondary view requires contextual reads")
                             (when-not (and ordered? (= :keyword-as-entity slot))
                               (slot-requirement-reason slot))
                             (when (and order-sensitive? (not ordered?))
                               "a binding's representation depends on clause order"))
            scope (when-not local-reason
                    (nested-planner-scope
                     context-in clauses
                     (fn [source body]
                       (let [source-db (get (:sources context-in) source)]
                         (or (when (some analyze/literal-function-binding? body)
                               "a nested scope has runtime literal bindings")
                             (when (dbu/db? source-db)
                               (or (slot-requirement-reason (planner-slot-requirement source-db context-in source body))
                                   (when (binding-order-sensitive? source-db context-in body)
                                     "a nested binding's representation depends on clause order"))))))))
            reason (or local-reason (:reason scope))
            context-in (cond-> context-in
                         (:rule-scopes scope) (assoc :plan-rule-scopes (:rule-scopes scope))
                         (:arguments scope) (assoc :rule-arguments (:arguments scope))
                         (:literal-call? scope) (assoc :literal-rule-call? true))]
        (cond
          reason {:reason reason}
          ordered? {:context (assoc context-in :ordered-bindings? true)}
          ;; Retain each input's representation. Each join interprets its
          ;; own keys against the database that supplied that pattern.
          #?@(:cljs [(::scope context-in)
                     {:context (cond-> context-in
                                 (seq (entity-input-vars context-in #{}))
                                 (assoc :input-pattern-scan? true))}])
          :else
          (let [skip (when multi-source? (foreign-source-vars clauses (:in query)))
                entity-vars (entity-input-vars context-in (if (= :all skip) #{} skip))
                input-plan (entity-input-plan db context-in clauses skip entity-vars)]
            (cond
              (and (not multi-source?) (input-pattern-scan? db clauses entity-vars))
              {:context (assoc context-in :input-pattern-scan? true)}

              (:mixed? input-plan)
              {:reason "an entity-valued input is used both as an entity and as a value, or where only the rows tell"}

              :else
              (let [[ctx originals ambiguous?] (resolve-entity-bindings db context-in (:resolve input-plan))]
                (if ambiguous?
                  {:reason "two inputs of one variable name the same entity"}
                  {:context ctx :reverse-map originals})))))))))

(defn- resolved-plan-rules
  "Resolve literal pattern slots before caching a plan. A rule may execute
   against a different snapshot on the next call. Include its resolved body
   in the existing plan key, and leave uncalled rules unevaluated."
  [sources rules db scopes]
  (if (empty? scopes)
    (not-empty rules)
    (reduce (fn [rules [_ name]]
              (let [resolve-body (fn [[head & body :as branch]]
                                   (let [resolved (substitute-consts-with-lookup-refs
                                                   db body {} (when (next sources) sources))]
                                     (if (identical? body resolved) branch (into [head] resolved))))]
                (update rules name #(mapv resolve-body %))))
            rules scopes)))

(defn- lower-stage [db clauses bound-vars rules in-cards]
  (lower/lower (logical/build-logical-plan db clauses bound-vars rules) db rules in-cards))

(defn- assign-binding-stage
  "Assign a runnable clause to its earliest compatible stage. A variable
   shared in entity/ref slots carries a stored eid in both scans. An
   arbitrary function or raw value can establish a different representation,
   so keep competing producers involving either in reference order."
  [db {:keys [bindings last-function-stage] :as state} clause]
  (let [[head attr value] clause
        call? (not (analyze/pattern-head? head))
        inputs (when call? (filter free-var? (rest head)))]
    (when (every? #(contains? bindings %) inputs)
      (let [outputs (if call?
                      {attr :function}
                      (cond-> {}
                        (free-var? head) (assoc head :entity)
                        (free-var? value) (assoc value (if (rel/ref-slot? db attr) :entity :value))))
            ;; Moving a late filter onto its entity scan can shrink function
            ;; input dramatically. Pulling a fan-out across that same function
            ;; repeats it once per match. Keep the latter on its original side.
            may-expand? (and (some? last-function-stage) (not call?)
                             (not (and (or (not (symbol? head)) (contains? bindings head))
                                       (or (not (symbol? value)) (not (dbu/multival? db attr))))))
            earliest (if may-expand? (inc last-function-stage) 0)
            after-inputs (reduce max earliest (map #(inc (:stage (bindings %))) inputs))
            stage (reduce-kv
                   (fn [earliest var slot]
                     (if-let [previous (bindings var)]
                       (max earliest (if (= :entity slot (:slot previous))
                                       (:stage previous)
                                       (inc (:stage previous))))
                       earliest))
                   after-inputs outputs)]
        (cond-> (-> state
                    (update-in [:stages stage] (fnil conj []) clause)
                    (update :bindings #(reduce-kv (fn [m var slot]
                                                    (assoc m var {:slot slot :stage stage}))
                                                  % outputs)))
          call? (update :last-function-stage (fnil max 0) stage))))))

(defn- create-ordered-binding-plan
  "Derive precedence before grouping scans. Each stage is an ordinary costed
   plan; fusion, predicate movement and adaptive replanning stay within it."
  [db clauses bound-vars rules in-cards]
  (let [initial {:bindings (zipmap bound-vars (repeat {:slot :input :stage -1}))
                 :stages (sorted-map)}
        {:keys [stages]} (dt/resolve-clauses (partial assign-binding-stage db) initial clauses)]
    (loop [remaining (vals stages) bound bound-vars plans []]
      (if-let [stage (first remaining)]
        (recur (next remaining)
               (into bound (mapcat clause-output-vars) stage)
               (conj plans (lower-stage db stage bound rules in-cards)))
        (let [unsupported (some :unsupported-op plans)]
          {:ordered-stages plans :ops (into [] (mapcat :ops) plans)
           :unsupported-op unsupported :has-passthrough? (some? unsupported)})))))

(defn- create-plan-via-ir
  "Build a plan using the IR pipeline: logical IR → lowering.
   `in-cards` is the value-independent :in cardinality seed (see in-card-seed)."
  [db clauses bound-vars rules in-cards ordered?]
  ;; Identify scalar inputs once, before any stage adds its own bindings.
  ;; A stage output or correlated outer var can have many rows even when
  ;; estimated at one. Recursive sub-plans clear this provenance separately.
  (let [bound-set (if (map? bound-vars) (set (keys bound-vars)) (set bound-vars))]
    (binding [lower/*scalar-input-vars* (set/difference bound-set (set (keys in-cards)))]
      ((if ordered? create-ordered-binding-plan lower-stage)
       db clauses bound-vars rules in-cards))))

#?(:clj
   (defn- key-has-bigdec?
     "Read-only scan: does `x` (a cache-key fragment) contain a BigDecimal?
   Recurses only plain Clojure collections; records and opaque values
   (Datom, DB, fns, …) are treated as leaves so we never call unsupported
   ops on them. Lets `scale-sensitive-key` skip the (allocating) rebuild for
   the overwhelmingly common BigDecimal-free key. CLJ only — ClojureScript
   has no BigDecimal."
     [x]
     (cond
       (instance? java.math.BigDecimal x) true
       (record? x)                        false
       (map? x)  (reduce-kv (fn [_ k v] (if (or (key-has-bigdec? k) (key-has-bigdec? v))
                                          (reduced true) false))
                            false x)
       ;; indexed loop for vectors (cache keys are vectors of vectors) and a
       ;; reducing scan for sets/seqs — both avoid allocating a lazy seq per node.
       (vector? x) (let [n (count x)]
                     (loop [i 0]
                       (cond (= i n) false
                             (key-has-bigdec? (nth x i)) true
                             :else (recur (unchecked-inc i)))))
       (or (set? x) (seq? x)) (reduce (fn [_ e] (if (key-has-bigdec? e) (reduced true) false))
                                      false x)
       :else                              false)))

(defn scale-sensitive-key
  "Canonicalize a value for use as (part of) a cache key.

   Clojure's `=` and `hash` for BigDecimal are scale-INSENSITIVE
   (compareTo-based): `(= 1.50M 1.500M)` => true and their hashes are equal,
   so they collide as map/vector keys (e.g. `(get {1.50M :a} 1.500M)` => :a).
   But query plans embed the substituted constant and query results carry the
   value's scale (`1.50M` and `1.500M` print differently), so two
   numerically-equal but differently-scaled values MUST map to DIFFERENT cache
   keys — otherwise whichever scale is cached first wins and later queries get
   the wrong scale. See clojure.org/guides/equality.

   Replaces every BigDecimal with a scale-sensitive surrogate
   `[::bigdec <unscaled BigInteger> <scale int>]`, recursing only plain Clojure
   collections (records and opaque values like Datom/DB are left as-is).
   Returns `x` itself when it contains no BigDecimal — no allocation on the
   common path.

   No-op in ClojureScript: JS has no BigDecimal (only doubles), so the
   scale-insensitivity collision cannot arise there."
  [x]
  #?(:cljs x
     :clj
     (if-not (key-has-bigdec? x)
       x
       (letfn [(walk [v]
                 (cond
                   (instance? java.math.BigDecimal v)
                   [::bigdec (.unscaledValue ^java.math.BigDecimal v) (.scale ^java.math.BigDecimal v)]
                   (record? v) v
                   (map? v)    (into (empty v) (map (fn [e] [(walk (key e)) (walk (val e))])) v)
                   (vector? v) (mapv walk v)
                   (set? v)    (into (empty v) (map walk) v)
                   (seq? v)    (doall (map walk v))
                   :else       v))]
         (walk x)))))

(defn- plan-counts-current? [plan db source-plans]
  (every? (fn [[source {:keys [snapshot counted? counts]}]]
            (let [source-db (if (= source '$) db (get-in source-plans [source :db]))
                  mark (ddb/snapshot-id source-db)]
              (or (and mark (identical? mark @snapshot))
                  (when (estimate/counts-current? source-db counted? counts)
                    (vreset! snapshot mark)
                    true))))
          (::statistics (meta plan))))

(defn- compile-cached-plan [db clauses bound-vars rules in-cards ordered? source-plans]
  (let [observations (volatile! {})
        ;; A single snapshot can enter the query under several source names.
        ;; Keep the lexical name on the planning view as it passes through
        ;; nested rules and estimates. Views are local to this compilation.
        planning-sources (reduce-kv (fn [m source info]
                                      (assoc m source
                                             (cond-> info
                                               (:db info) (update :db vary-meta assoc ::source source))))
                                    source-plans source-plans)
        record-count (fn [source-db request n]
                       (let [source (if planning-sources (::source (meta source-db)) '$)]
                         (vswap! observations assoc-in [source request] n)))
        plan (binding [logical/*source-plans* planning-sources
                       estimate/*record-count* record-count]
               (create-plan-via-ir (or (get-in planning-sources ['$ :db]) db)
                                   clauses bound-vars rules in-cards ordered?))
        statistics (reduce-kv (fn [m source counts]
                                (let [source-db (if (= source '$) db (get-in source-plans [source :db]))]
                                  (assoc m source {:counts counts
                                                   :counted? (estimate/counted-indices? source-db)
                                                   :snapshot (volatile! (ddb/snapshot-id source-db))})))
                              {} @observations)]
    (vary-meta plan assoc ::statistics statistics :datahike.query.execute/program-cache (atom {}))))

(defn- same-plan-operands? [[clauses rules sources] [other-clauses other-rules other-sources]]
  (and (same-where-operands? clauses other-clauses)
       (same-rule-operands? rules other-rules)
       (or (identical? sources other-sources)
           (every? (fn [[source scope]]
                     (same-rule-operands? (:rules scope) (:rules (get other-sources source))))
                   sources))))

(defn- get-or-create-plan
  "Look up a plan by query form, binding shape and source schema. When a
   source snapshot changes, validate the index counts that informed the
   original estimates before reusing its plan and compiled programs."
  ([db clauses bound-vars rules in-cards]
   (get-or-create-plan db clauses bound-vars rules in-cards false))
  ([db clauses bound-vars rules in-cards ordered-bindings?]
   (get-or-create-plan db clauses bound-vars rules in-cards ordered-bindings? nil))
  ([db clauses bound-vars rules in-cards ordered-bindings? source-plans]
   (let [started (dhm/query-timer)
         schema-hash (hash (dbi/-schema db))
        ;; `in-cards` is part of the key: it is value-independent (shape-only),
        ;; but it distinguishes bindings the bound-var SET cannot — e.g. a tuple
        ;; [?a ?b] (#{?a ?b}, card 1) from a relation [[?a ?b]] (#{?a ?b}, many)
        ;; — which would otherwise collide on identical clauses + bound-vars.
         source-keys (when source-plans
                       (reduce-kv (fn [m src {:keys [db rules arguments]}]
                                    (assoc m src {:schema (when db (dbi/-schema db))
                                                  :attribute-refs? (when db (:attribute-refs? (dbi/-config db)))
                                                  :idents (:ident-ref-map db)
                                                  :rules rules :arguments arguments}))
                                  {} source-plans))
         cache-key (QueryFormKey. [clauses rules source-keys bound-vars (not-empty in-cards)
                                   ordered-bindings? schema-hash
                                   (when (:attribute-refs? (dbi/-config db)) (:ident-ref-map db))
                                   qr/*symbol-resolver*]
                                  same-plan-operands?)
         cached (get @plan-cache cache-key)]
     (if (and cached (plan-counts-current? cached db source-plans))
       (do
         (dhm/query-planning! started :hit :success)
         cached)
       (try
         (let [plan (compile-cached-plan db clauses bound-vars rules in-cards ordered-bindings? source-plans)]
           (vswap! plan-cache assoc cache-key plan)
           (dhm/query-planning! started :miss :success)
           plan)
         (catch #?(:clj Exception :cljs :default) e
           (dhm/query-planning! started :miss :error)
           (throw e)))))))

(defn- ordinary-call? [{:keys [type fn-sym args]}]
  (and (#{:predicate :function} type)
       (nil? (namespace fn-sym))
       (not-any? source? args)))

(defn- function-rule? [branches]
  ;; All consumers in these branches are ordinary calls. A rule containing
  ;; scans, another rule, or a namespaced function with a cost model can use
  ;; the operand during planning.
  (every? (fn [[_ & body]]
            (every? #(ordinary-call? (analyze/classify-clause %))
                    body))
          branches))

(defn- planning-call? [predicate? f]
  ;; Range predicates feed bounds and estimates. Ground consumes its literal
  ;; collection's size when estimating output cardinality.
  (or (and predicate? (contains? analyze/range-ops f)) (= 'ground f)))

(defn- direct-literal-site? [clause]
  (let [head (first clause)]
    (if (sequential? head)
      (and (symbol? (first head))
           (not (planning-call? (= 1 (count clause)) (first head)))
           (some (complement symbol?) (rest head)))
      (case head
        (not and) (some direct-literal-site? (rest clause))
        not-join (some direct-literal-site? (drop 2 clause))
        false))))

(defn- direct-operand-scope? [clause]
  ;; A cost hook may inspect the arguments of an earlier producer through
  ;; provenance. Check the scope before abstracting any producer in it.
  (let [ci (analyze/classify-clause clause)]
    (case (:type ci)
      :pattern true
      (:not :not-join :and) (every? direct-operand-scope? (:sub-clauses ci))
      (ordinary-call? ci))))

(defn- prepare-operands [clauses rules scopes]
  (let [values (volatile! [])
        store-value (fn [v]
                      (let [operand (ir/->LiteralOperand (count @values))]
                        (vswap! values conj v)
                        operand))
        capture (fn [arg quoted?]
                  ;; Preserve variable dependencies visible to rule renaming
                  ;; and scheduling. The evaluator unwraps quoted data once.
                  (if (or (symbol? arg) (and (coll? arg) (some free-var? (tree-seq coll? seq arg))))
                    arg
                    (store-value (if (and quoted? (analyze/quote-form? arg)) (second arg) arg))))
        prepare-call (fn [clause]
                       (when (and (some (complement symbol?) (rest clause))
                                  (when-let [branches (get rules (first clause))]
                                    (function-rule? branches)))
                         (let [n (count @values)
                               args (mapv #(capture % false) (rest clause))]
                           (when (< n (count @values))
                             (if (vector? clause)
                               (into [(first clause)] args)
                               (apply list (first clause) args))))))
        ;; Most clauses have no operands. Copy a body only at the first
        ;; replacement, so the plan key retains the original shared subtrees.
        rewrite (fn [xs start f]
                  (loop [i start todo (seq (drop start xs)) result xs]
                    (if todo
                      (recur (inc i) (next todo)
                             (if-some [x (f (first todo))] (assoc (vec result) i x) result))
                      result)))
        direct-clause
        (fn prepare [clause]
          (let [{:keys [type fn-sym args]} (analyze/classify-clause clause)]
            (case type
              (:not :not-join :and)
              (let [prepared (rewrite clause (if (= :not-join type) 2 1) prepare)]
                (when-not (identical? prepared clause) (apply list prepared)))

              (:function :predicate)
              (when-not (planning-call? (= :predicate type) fn-sym)
                (let [n (count @values)
                      args (mapv #(capture % true) args)]
                  (when (< n (count @values))
                    (assoc (vec clause) 0 (apply list fn-sym args)))))
              nil)))
        clauses (rewrite clauses 0 (if (seq scopes) prepare-call direct-clause))
        rules (reduce (fn [rs [_ rule]]
                        (update rs rule rewrite 0
                                (fn [branch]
                                  (let [prepared (rewrite branch 1 prepare-call)]
                                    (when-not (identical? prepared branch) prepared)))))
                      rules (sort-by second scopes))]
    [clauses rules @values]))

(defn- plan-for-context
  "Return the reusable physical plan and its execution context. Resolve index
   slots against the current source snapshots before consulting the plan cache."
  [plan-db db where context qin]
  (let [{:keys [sources rules plan-rule-scopes rule-arguments]} context
        by-source (when (seq plan-rule-scopes) (group-by first plan-rule-scopes))
        primary-rules (resolved-plan-rules sources rules db (get by-source '$))
        source-plans (when (or (next sources) (not (contains? sources '$)) rule-arguments)
                       (reduce-kv (fn [m src scopes]
                                    (assoc m src {:db (get-in m [src :db])
                                                  :rules (resolved-plan-rules sources rules (get sources src) scopes)
                                                  :arguments (get rule-arguments src)}))
                                  (assoc (logical/planning-sources sources)
                                         '$ {:db plan-db :rules primary-rules :arguments (get rule-arguments '$)})
                                  (dissoc by-source '$)))
        clauses (substitute-consts-with-lookup-refs db where (:consts context)
                                                    (when (next sources) sources))
        [clauses rules values] (if (and (nil? source-plans)
                                        (or (:literal-rule-call? context)
                                            (and (empty? plan-rule-scopes)
                                                 (some direct-literal-site? clauses)
                                                 (every? direct-operand-scope? clauses))))
                                 (prepare-operands clauses primary-rules plan-rule-scopes)
                                 [clauses primary-rules nil])
        plan (get-or-create-plan plan-db clauses (rel/context-bound-vars context) rules
                                 (form-memo [::in-cards qin] #(in-card-seed qin))
                                 (boolean (:ordered-bindings? context)) source-plans)]
    [plan (cond-> context (seq values) (assoc :literal-values values))]))

(def ^:dynamic *profile?* false)

(defn- parse-order-by
  "Parse :order-by into a vector of [index direction] pairs.
   Supports: ?var, [?var], [?var :desc], [?var :asc ?var2 :desc], column-idx.
   Returns nil if no ordering, or [[idx :asc] [idx :desc] ...] with find-var indices."
  [order-by find-elements]
  (when order-by
    (let [find-vars (mapv (fn [e]
                            (cond
                              (instance? Variable e) (.-symbol ^Variable e)
                              (instance? Aggregate e) nil
                              :else nil))
                          find-elements)
          resolve-idx (fn [v]
                        (cond
                          (nat-int? v) (do (when (>= v (count find-vars))
                                             (throw (ex-info (str ":order-by column index " v " out of bounds (indices are 0-based), :find has " (count find-vars) " elements")
                                                             {:index v :find-count (count find-vars)})))
                                           v)
                          (symbol? v) (let [idx (let [fv find-vars n (count fv)]
                                                  (loop [i 0]
                                                    (cond (>= i n) -1
                                                          (= (nth fv i) v) i
                                                          :else (recur (inc i)))))]
                                        (when (neg? idx)
                                          (throw (ex-info (str ":order-by variable " v " not found in :find " find-vars)
                                                          {:var v :find-vars find-vars})))
                                        idx)
                          :else (throw (ex-info (str ":order-by element must be a symbol or column index, got: " (pr-str v))
                                                {:element v}))))
          ;; Normalize to vector
          spec (cond
                 (symbol? order-by) [[order-by :asc]]
                 (nat-int? order-by) [[order-by :asc]]
                 (vector? order-by) (loop [items (seq order-by)
                                           result []]
                                      (if-not items
                                        result
                                        (let [item (first items)]
                                          (cond
                                            (#{:asc :desc} item)
                                            (throw (ex-info ":order-by cannot start with direction" {:spec order-by}))

                                            (or (symbol? item) (nat-int? item))
                                            (let [nxt (second items)]
                                              (if (#{:asc :desc} nxt)
                                                (recur (nnext items) (conj result [item nxt]))
                                                (recur (next items) (conj result [item :asc]))))

                                            :else
                                            (throw (ex-info (str "Invalid :order-by element: " (pr-str item)) {:spec order-by}))))))
                 :else (throw (ex-info (str "Invalid :order-by format: " (pr-str order-by)) {:order-by order-by})))]
      (mapv (fn [[v dir]] [(resolve-idx v) dir]) spec))))

(defn- order-comparator
  "Build a Comparator from parsed order spec [[idx :asc] [idx :desc] ...]."
  ^java.util.Comparator [order-spec]
  ;; The sort is the other unbounded post-processing stage: a
  ;; 1200x1200 cross with `:order-by` and a 2000ms deadline spent
  ;; 3121ms here, all of it after the join had already stopped on time.
  ;; Checking every 4096th COMPARISON keeps a deref off the inner
  ;; comparison while still bounding the overshoot: n log n comparisons
  ;; means thousands of checks for any sort big enough to matter.
  (let [n (count order-spec)
        tick! (qcancel/ticker 12)]
    (if (== n 1)
      ;; Fast path: single key
      (let [[idx dir] (first order-spec)]
        (if (= dir :asc)
          (fn [a b] (tick!) (compare (nth a idx) (nth b idx)))
          (fn [a b] (tick!) (compare (nth b idx) (nth a idx)))))
      ;; Multi-key
      (fn [a b]
        (tick!)
        (loop [i 0]
          (if (>= i n)
            0
            (let [[idx dir] (nth order-spec i)
                  c (if (= dir :asc)
                      (compare (nth a idx) (nth b idx))
                      (compare (nth b idx) (nth a idx)))]
              (if (zero? c)
                (recur (inc i))
                c))))))))

#?(:clj
   (defn- bounded-order-by
     "Return the first `bound` rows under `row-cmp`, retaining only O(bound)
      entries while reading the complete input.

      The ordinal is part of the private heap key so comparator-equal rows keep
      the stable input order of the full-sort path. PriorityQueue is a min-heap;
      `worst-cmp` reverses both row order and ordinal so `.peek` is always the
      row to evict."
     [results ^java.util.Comparator row-cmp ^long bound]
     (let [worst-cmp
           (reify java.util.Comparator
             (compare [_ a b]
               (let [^objects a a
                     ^objects b b
                     c (.compare row-cmp (aget b 0) (aget a 0))]
                 (if (zero? c)
                   (Long/compare (long (aget b 1)) (long (aget a 1)))
                   c))))
           final-cmp
           (reify java.util.Comparator
             (compare [_ a b]
               (let [^objects a a
                     ^objects b b
                     c (.compare row-cmp (aget a 0) (aget b 0))]
                 (if (zero? c)
                   (Long/compare (long (aget a 1)) (long (aget b 1)))
                   c))))
           ^java.util.PriorityQueue heap
           (java.util.PriorityQueue. (int (max 1 bound)) worst-cmp)]
       (reduce (fn [^long ordinal row]
                 (let [^objects entry (object-array 2)
                       _ (aset entry 0 row)
                       _ (aset entry 1 (Long/valueOf ordinal))]
                   (if (< (.size heap) bound)
                     (.add heap entry)
                     (let [^objects worst (.peek heap)]
                       ;; A later comparator-equal row cannot improve stable
                       ;; input order, so only a strictly better row replaces.
                       (when (neg? (.compare row-cmp row (aget worst 0)))
                         (.poll heap)
                         (.add heap entry))))
                   (unchecked-inc ordinal)))
               0
               results)
       (mapv (fn [entry] (aget ^objects entry 0))
             (sort final-cmp (seq (.toArray heap)))))))

(defn- apply-order-by
  "Sort a result set by the given order spec. Returns a vector (not a set)
  since ordering is meaningful. Applies offset/limit after sorting.
  Datalog results are already deduplicated, so no set conversion needed."
  [results order-spec offset limit]
  (let [cmp (order-comparator order-spec)
        positive-limit? (and limit (pos? limit))]
    #?(:clj
       (let [bound (when positive-limit?
                     (+' (long (max 0 (or offset 0))) (long limit)))]
         (if (and bound
                  (<= bound Integer/MAX_VALUE)
                  (< bound (count results)))
           (cond->> (bounded-order-by results cmp (long bound))
             offset (drop offset)
             true vec)
           (cond->> (sort cmp results)
             offset (drop offset)
             positive-limit? (take limit)
             true vec)))
       :cljs
       (cond->> (sort cmp results)
         offset (drop offset)
         positive-limit? (take limit)
         true vec))))

(declare planner-eligible-db? connected-components)

(defn explain
  "Returns a human-readable string explaining the query plan.
   Takes the same arguments as `q`. Shows the execution path the dispatcher
   would take (legacy / cartesian-split / direct / columnar-aggregate /
   relation), index selection, scan/merge ordering, recursive rule structure,
   and estimated cardinalities.

   The plan shown is the SAME cached plan execution uses (get-or-create-plan),
   and the database source is resolved exactly like execution: `$` if present,
   else the first planner-eligible source. Caveats explain cannot see:
   a warm query result cache returns without executing at all, and the
   columnar/secondary-index paths depend on a runtime probe. Literal function
   bindings are shown without evaluation because their results can affect routing.

   Usage:
     (explain '[:find ?e2 :in $ ?e1 % :where (follow ?e1 ?e2)]
              db 1
              '[[(follow ?e1 ?e2) [?e1 :follow ?e2]]
                [(follow ?e1 ?e2) [?e1 :follow ?t] (follow ?t ?e2)]])"
  [query & inputs]
  #?(:clj
     (let [{:keys [query args]} (normalize-q-input query inputs)
           {:keys [qfind qin]} (memoized-parse-query query)
           context-in (-> (Context. [] {} built-in-rules {} default-settings nil)
                          (resolve-ins qin args (:where query)))
           [literal-bindings where] (split-literal-bindings (:where query))
           ;; SAME source resolution as raw-q*: `$` if present, else the first
           ;; planner-eligible db source. (Previously hardcoded '$, which
           ;; NPE'd for queries whose only source is named, e.g. :in $data.)
           db (let [sources (:sources context-in)]
                (or (get sources '$)
                    (some (fn [[_k v]] (when (and (dbu/db? v) (planner-eligible-db? v)) v))
                          sources)))
           eligible? (and (some? db) (dbu/db? db) (planner-eligible-db? db)
                          (some? (logical/planning-db db)))
           ;; as in raw-q*: some inputs only the relational engine resolves
           routing (when (and eligible? (empty? literal-bindings))
                     (resolve-planner-inputs db context-in query
                                             (> (count (:sources context-in)) 1)))
           use-planner? (and eligible? (some? (:context routing)))
           find-vars (mapv #(.-symbol ^Variable %) (filter #(instance? Variable %) (dpip/find-elements qfind)))
           bound-vars (rel/context-bound-vars context-in)
           ;; Mirror the execution dispatch: explain must fail where d/q fails.
           _ (when use-planner?
               (validate-clause-bindings (:where query) bound-vars))
           rules (not-empty (:rules context-in))
           header (fn [engine path]
                    (str "=== Query Plan ===\n"
                         "find: " (pr-str find-vars) "\n"
                         "bound: " (pr-str bound-vars) "\n"
                         (when rules
                           (str "rules: " (pr-str (vec (keys rules))) "\n"))
                         (when-let [c (:consts context-in)]
                           (when (seq c)
                             (str "consts: " (pr-str c) "\n")))
                         "engine: " engine "\n"
                         (when path (str "path: " path "\n"))
                         "---\n"))]
       (cond
         (seq literal-bindings)
         (str (header "determined at execution" nil)
              "runtime bindings: " (pr-str literal-bindings) "\n"
              "remaining clauses: " (pr-str where) "\n")

         (not use-planner?)
         (str (header "legacy (relational)" nil)
              (cond
                (nil? db) "no planner-eligible database source — clauses resolve via the relational fixpoint loop\n"
                (nil? (logical/planning-db db)) "nested temporal wrapper (e.g. (history (as-of …))) — planner not applicable\n"
                (:reason routing) (str (:reason routing) "\n")
                :else "database not planner-eligible\n"))

         :else
         (let [;; Temporal wrappers (HistoricalDB/AsOfDB/SinceDB) carry no own
               ;; :eavt/:avet indexes; plan against the origin, mirroring
               ;; execute-plan's (logical/planning-db …).
               plan-db (logical/planning-db db)
               ordered-bindings? (:ordered-bindings? (:context routing))
               [plan execution-context] (plan-for-context plan-db db (:where query) (:context routing) qin)
               find-elements (dpip/find-elements qfind)
               has-aggs? (some #(instance? Aggregate %) find-elements)
               has-pull? (some #(instance? Pull %) find-elements)
               find-rel? (instance? FindRel qfind)
               no-in-rels? (empty? (:rels context-in))
               split? (and (not ordered-bindings?) find-rel? (not (:with query)) (not has-aggs?) (not has-pull?)
                           (> (count (:components (connected-components
                                                   (:where query)
                                                   (set (keys (:consts context-in)))
                                                   find-vars
                                                   ;; same edges as raw-q*, so explain
                                                   ;; reports the path d/q will take
                                                   (into []
                                                         (comp (map (comp set keys :attrs))
                                                               (filter #(> (count %) 1)))
                                                         (:rels context-in)))))
                              1))
               direct? (and (not ordered-bindings?) find-rel? (not (:with query)) (not has-aggs?) (not has-pull?)
                            no-in-rels?
                            (let [cdf (requiring-resolve 'datahike.query.execute/can-direct-fuse?)]
                              (and ((requiring-resolve 'datahike.query.execute/direct-index?) plan-db)
                                   (boolean (cdf plan find-vars (:consts context-in))))))
               aggregate-fast? (and (not ordered-bindings?) has-aggs? (not has-pull?) no-in-rels?)
               path (cond
                      split?    "cartesian-split — disjoint components run as sub-queries and merge"
                      direct?   "direct — fused scans write straight to the result set"
                      aggregate-fast? "aggregate-fast-path if primary ordered/secondary/columnar execution accepts (runtime probe); else relation"
                      ordered-bindings? "relation — costed stages preserve binding order"
                      :else     "relation — execute-plan over relations")]
           (if-let [unsupported (:unsupported-op plan)]
             (str (header "legacy (relational)" nil) "unsupported clause " (pr-str (:clause unsupported)) "\n")
             (str (header "planned" path)
                  (when-let [values (:literal-values execution-context)]
                    (str "literal inputs: " (pr-str values) "\n"))
                  (format-plan-ops (:ops plan) 0) "\n")))))
     :cljs (throw (ex-info "explain is not supported in ClojureScript" {}))))

;; ---------------------------------------------------------------------------
;; Query execution paths — split into small functions for JIT optimization

(defn- apply-result-transforms
  "Apply offset/limit/order-by/return-maps to a result set."
  [result order-spec offset limit qreturnmaps]
  (let [result (cond
                 order-spec
                 (apply-order-by result order-spec offset limit)

                 (or offset (and limit (pos? limit)))
                 (into #{}
                       (comp (if offset (drop offset) identity)
                             (if (and limit (pos? limit)) (take limit) identity))
                       result)

                 :else result)]
    (cond->> result
      qreturnmaps (convert-to-return-maps qreturnmaps))))

(defn- unordered-result-demand
  "Return the number of distinct tuples an unordered executor may need in
   order to satisfy OFFSET + LIMIT, or nil when execution must remain
   unbounded.  The executor is still responsible for declining this hint when
   it cannot count final distinct tuples while scanning (post-filters,
   projection duplicates, historical results, and so on)."
  [order-spec offset limit]
  (when (and (nil? order-spec) (some? limit) (pos? limit))
    (let [n (+ (long (max 0 (or offset 0))) (long limit))]
      ;; The direct executor uses int-sized counters. A larger demand cannot
      ;; save work and narrowing it would stop too early.
      (when (<= n 2147483647) n))))

(defn- plan-sub-ops
  "Flatten plan ops into leaf sub-ops (expanding entity-groups)."
  [plan]
  (mapcat (fn [op]
            (if (= :entity-group (:op op))
              (cons (:scan-op op) (:merge-ops op))
              [op]))
          (:ops plan)))

(def ^:private secondary-index-unsupported-modifiers
  "Op attributes that CHANGE WHAT A PLAN MEANS and that the secondary-index
   aggregate path does not implement.

   That path flattens the plan (`plan-sub-ops`) and reads each sub-op's attr
   and ground value, i.e. it treats every sub-op as a positive equality
   constraint. Anything that negates, defaults, filters or re-sources a sub-op
   is therefore invisible to it, and silently changes the answer:

     :anti?          a folded negation became a POSITIVE `[:= col v]`, so
                     `(min ?s)` with `(not [?e :dept \"eng\"])` aggregated over
                     exactly the EXCLUDED rows;
     :optional?      a `get-else` lost its default;
     :default-value  ditto;
     :pushdown-preds a range predicate folded into the scan is neither a
                     standalone :predicate op nor in :attached-preds, so the
                     filter was dropped and `(min ?s)` with `[(> ?s 60000)]`
                     answered 50000;
     :source         a clause against a NAMED source was read as if it were
                     against this one;
     :join-vars      the op was dropped outright.

   Declining is free: the caller falls back to the ordinary aggregate paths,
   which implement all of these. The list is deliberately about MEANING, not
   about performance hints — an attribute that only affects HOW a sub-op is
   evaluated does not belong here."
  #{:anti? :optional? :default-value :pushdown-preds :source :join-vars})

(defn- secondary-index-plan-supported?
  "True when every op in `plan` is a shape the secondary-index aggregate path
   actually implements. See `secondary-index-unsupported-modifiers`.

   Also rejects op TYPES the flattening cannot represent at all: a negation,
   disjunction or rule op is not a positive constraint on a column, and
   `plan-sub-ops` passes it through as if it were one."
  [plan]
  (let [ops (:ops plan)
        sub-ops (plan-sub-ops plan)]
    (and (every? #(#{:entity-group :pattern-scan :predicate} (:op %)) ops)
         ;; a sub-op becomes a constraint on its attribute's column and value:
         ;; a transaction or `added` slot has no column to be compared with
         (not-any? (fn [op]
                     (let [c (:clause op)]
                       (and (vector? c)
                            (or (some? (nth c 3 nil)) (some? (nth c 4 nil))))))
                   sub-ops)
         (not-any? (fn [op]
                     (some (fn [k] (let [v (get op k)]
                                     (if (coll? v) (seq v) (some? v))))
                           secondary-index-unsupported-modifiers))
                   sub-ops))))

#?(:clj
   (def ^:private pred-sym->stratum-op
     "Map from Clojure predicate symbols to stratum WHERE operators."
     {'> :>, '< :<, '>= :>=, '<= :<=, '= :=, 'not= :!=,
      'clojure.core/> :>, 'clojure.core/< :<, 'clojure.core/>= :>=,
      'clojure.core/<= :<=, 'clojure.core/= :=, 'clojure.core/not= :!=}))

#?(:clj
   (defn- resolve-stratum-fn
     "Lazily resolve a var from datahike.index.secondary.stratum and deref it.
      Returns the value (fn or data) or nil if stratum is not on the classpath."
     [sym]
     (try
       (when-let [v (requiring-resolve (symbol "datahike.index.secondary.stratum" (name sym)))]
         @v)
       (catch Exception _ nil))))

#?(:clj
   (def ^:private max-exact-double
     "Up to here a double holds every integer. The index aggregates longs as
      doubles, so a larger one may already have lost its last digits."
     9007199254740992))

#?(:clj
   (defn- index-column-types
     "What the columns of a columnar index hold for a query, as
      `{col-key type}`, or nil if the index cannot answer it.

      The index has one row per entity with a cell per attribute, so it answers a
      single entity group whose attributes have one value each. A cell without a
      value is no proof of absence: older indexes hold 0 there.
      Each covered attribute of the query must therefore have a value in every
      row, which the counts tell. An undeclared attribute may hold anything, so
      its type is unknown."
     [db plan sub-ops indexed-attrs resolve-attr attr-col-key row-count]
     (let [sub-ops (remove #(= :predicate (:op %)) sub-ops)
           clauses (map :clause sub-ops)
           free? (fn [x] (and (symbol? x) (analyze/free-var? x)))
           value-vars (filter free? (map #(nth % 2 nil) clauses))
           attr-of (fn [op] (resolve-attr (or (:attr op) (get-in op [:schema-info :attr]))))
           declared (fn [attr] (get-in (dbi/-schema db) [attr :db/valueType]))
           holds? (fn [type v]
                    (case type
                      (:db.type/long :db.type/ref) (and (integer? v) (<= (- max-exact-double) v max-exact-double))
                      :db.type/double (double? v)
                      :db.type/string (string? v)
                      :db.type/keyword (keyword? v)
                      false))
           rows (delay (row-count))
           in-every-row? (fn [attr]
                           (= @rows
                              (di/-count-slice (get db :aevt)
                                               (dbu/components->pattern db :aevt [attr] const/e0 const/tx0)
                                               (dbu/components->pattern db :aevt [attr] const/emax const/txmax)
                                               estimate/cmp-attr-only)))]
       (when (and (= 1 (count (remove #(= :predicate (:op %)) (:ops plan))))
                  (every? #(and (vector? %) (some? (second %)) (not (symbol? (second %)))) clauses)
                  (free? (ffirst clauses))
                  ;; a variable twice is an equality the index does not check
                  (apply distinct? (ffirst clauses) value-vars)
                  ;; two attributes of one name share a column
                  (apply distinct? (map attr-col-key indexed-attrs)))
         (reduce (fn [types op]
                   (let [attr (attr-of op)
                         type (declared attr)
                         v (:v-ground op)]
                     (cond
                       (nil? attr) (reduced nil)

                       (contains? indexed-attrs attr)
                       (if (and (get-in op [:schema-info :card-one?])
                                (if (some? v)
                                  (holds? type v)
                                  (contains? #{:db.type/long :db.type/ref :db.type/double
                                               :db.type/string :db.type/keyword} type))
                                (in-every-row? attr))
                         (assoc types (attr-col-key attr) type)
                         (reduced nil))

                       ;; An attribute the index does not hold takes a scan of the
                       ;; primary index, and the ordinary path makes better use of it.
                       :else (reduced nil))))
                 {:eid :db.type/ref}
                 sub-ops)))))

#?(:clj
   (defn- index-predicate?
     "Whether a predicate on a column of `type` means the same to the index."
     [type stratum-op const]
     (case type
       (:db.type/long :db.type/ref) (and (integer? const) (<= (- max-exact-double) const max-exact-double))
       :db.type/double (and (double? const) (not (Double/isNaN const)))
       :db.type/string (and (string? const) (contains? #{:= :!=} stratum-op))
       false)))

#?(:clj
   (defn- index-aggregates-answerable?
     "Whether the index computes the :find elements to datahike's contract over
      columns of these types. It has a keyword as its string, and min, max and
      the statistics over a column that is not numeric are row numbers."
     [find-elements var->col types]
     (every? (fn [fe]
               (let [aggregate? (instance? Aggregate fe)
                     x (if aggregate? (last (.-args ^Aggregate fe)) fe)
                     type (when (instance? Variable x)
                            (get types (get var->col (.-symbol ^Variable x))))
                     op (when aggregate? (keyword (name (.-symbol ^PlainSymbol (.-fn ^Aggregate fe)))))]
                 (cond
                   (nil? type) false
                   (#{:count :count-distinct} op) true
                   aggregate? (contains? #{:db.type/long :db.type/ref :db.type/double} type)
                   :else (not= :db.type/keyword type))))
             find-elements)))

#?(:clj
   (defn- exact-index-row
     "A row of the index with the integers of integer columns as such, or nil if
      one is too large to have survived as a double."
     [row find-elements var->col types]
     (reduce (fn [out [x fe]]
               (let [aggregate? (instance? Aggregate fe)
                     v (if aggregate? (last (.-args ^Aggregate fe)) fe)
                     op (when aggregate? (keyword (name (.-symbol ^PlainSymbol (.-fn ^Aggregate fe)))))
                     integers? (and (or (not aggregate?) (#{:min :max :sum} op))
                                    (contains? #{:db.type/long :db.type/ref}
                                               (get types (get var->col (.-symbol ^Variable v)))))]
                 (cond
                   (nil? x) (reduced nil)
                   (not integers?) (conj out x)
                   (and aggregate? (<= max-exact-double (Math/abs (double x)))) (reduced nil)
                   :else (conj out (long x)))))
             []
             (map vector row find-elements))))

#?(:clj
   (defn- try-secondary-index-aggregate
     "Path 1: Push aggregate directly to a secondary index (e.g. stratum).
      The index must hold every attribute of the query. Predicates on its
      columns are translated to stratum WHERE clauses.
      Returns result tuples or nil if not applicable."
     [db plan find-elements]
     (try
       (let [sec-indices (:secondary-indices db)]
         (when (and (seq sec-indices)
                    ;; Decline any plan carrying meaning this path does not
                    ;; implement, instead of flattening it into positive
                    ;; equality constraints and answering confidently. The
                    ;; caller falls back to the ordinary aggregate paths.
                    (secondary-index-plan-supported? plan))
           (let [ref->ident (:ref-ident-map db)
                 resolve-attr (fn [a] (if (and ref->ident (number? a))
                                        (get ref->ident a a)
                                        a))
                 sub-ops (plan-sub-ops plan)
                 all-attrs (into #{}
                                 (comp (keep (fn [op]
                                               (or (:attr op)
                                                   (get-in op [:schema-info :attr]))))
                                       (map resolve-attr))
                                 sub-ops)
                 ;; Find best IColumnarAggregate index — prefer full coverage, accept partial
                 sec-agg-protocol sec/IColumnarAggregate
                 indexed-attrs-fn sec/-indexed-attrs
                 agg-indices (keep (fn [[idx-ident idx]]
                                     (when (and (satisfies? sec-agg-protocol idx)
                                                (sec/query-eligible? db idx-ident))
                                       (let [indexed (indexed-attrs-fn idx)
                                             covered (clojure.set/intersection all-attrs indexed)]
                                         {:idx idx :indexed indexed :covered covered
                                          :coverage-ratio (if (empty? all-attrs) 0
                                                              (/ (count covered) (count all-attrs)))})))
                                   sec-indices)
                 ;; Pick the index with most coverage (>0)
                 best-idx-info (when (seq agg-indices)
                                 (apply max-key :coverage-ratio agg-indices))
                 best-idx (when (and best-idx-info (pos? (:coverage-ratio best-idx-info)))
                            (:idx best-idx-info))
                 indexed-attrs (when best-idx (:indexed best-idx-info))
                 stratum-compat? (when best-idx
                                   (resolve-stratum-fn 'stratum-compatible-aggs?))
                 agg-ops (into [] (keep (fn [fe]
                                          (when (instance? Aggregate fe)
                                            [(keyword (name (.-symbol ^PlainSymbol (.-fn ^Aggregate fe))))])))
                               find-elements)
                 ;; `(min N ?x)` / `(max N ?x)` return the N smallest/largest as
                 ;; a COLLECTION — a different function from the scalar namesake
                 ;; this path computes. `agg-ops` above carries only the NAME, so
                 ;; the count argument was invisible to the compatibility check
                 ;; and the query answered a scalar. Decline and let the relation
                 ;; path, which implements both, handle it.
                 simple-arity? (every? (fn [fe]
                                         (or (not (instance? Aggregate fe))
                                             (<= (count (.-args ^Aggregate fe)) 1)))
                                       find-elements)]
             (when (and best-idx stratum-compat? simple-arity? (stratum-compat? agg-ops))
               ;; Determine which sub-ops provide values needed by :find vs which are filter-only
               (let [col-agg-fn sec/-columnar-aggregate
                     stratum-agg-ops (resolve-stratum-fn 'stratum-agg-ops)
                     attr-col-key (resolve-stratum-fn 'attr-col-key)
                     var->col (into {}
                                    (keep (fn [sub-op]
                                            (let [clause (:clause sub-op)
                                                  v-sym (when (and (sequential? clause) (>= (count clause) 3))
                                                          (nth clause 2))
                                                  a-raw (when (and (sequential? clause) (>= (count clause) 2))
                                                          (nth clause 1))]
                                              (when (and v-sym (symbol? v-sym) a-raw (not (symbol? a-raw)))
                                                [v-sym (attr-col-key (resolve-attr a-raw))]))))
                                    sub-ops)
                     entity-vars (into #{}
                                       (keep (fn [op]
                                               (when (= :entity-group (:op op))
                                                 (:entity-var op))))
                                       (:ops plan))
                     var->col (into var->col (map (fn [ev] [ev :eid])) entity-vars)
                     ;; Check that all :find vars map to columns in the index
                     find-vars (into #{}
                                     (keep (fn [fe]
                                             (cond
                                               (instance? Variable fe) (.-symbol ^Variable fe)
                                               (instance? Aggregate fe)
                                               (let [agg-args (.-args ^Aggregate fe)]
                                                 (when (and (seq agg-args) (instance? Variable (last agg-args)))
                                                   (.-symbol ^Variable (last agg-args)))))))
                                     find-elements)
                     find-col-attrs (into #{}
                                          (keep (fn [v]
                                                  (let [col (get var->col v)]
                                                    (when (and col (not= col :eid))
                                                      ;; Find the attr for this col-key
                                                      (some (fn [sub-op]
                                                              (let [a-raw (or (:attr sub-op) (get-in sub-op [:schema-info :attr]))]
                                                                (when (and a-raw (= col (attr-col-key (resolve-attr a-raw))))
                                                                  (resolve-attr a-raw))))
                                                            sub-ops)))))
                                          find-vars)
                     ;; All value-providing columns must be in the index
                     all-find-attrs-covered? (every? indexed-attrs find-col-attrs)
                     ;; A Datalog aggregate applies to the DEDUPLICATED find
                     ;; projection — the answer set — not to the raw datoms. This
                     ;; path aggregates inside the index, over columns, and so
                     ;; counts a repeated value once per datom: `(count ?x)` over
                     ;; values 10, 10, 40 answered 3 where the projection has two
                     ;; members. It may therefore only claim aggregates that are
                     ;; INSENSITIVE to duplicates, unless the projection is
                     ;; duplicate-free anyway because :find carries an entity var
                     ;; (one row per entity).
                     dup-insensitive? #{:min :max :count-distinct}
                     find-plain-vars (into #{}
                                           (keep (fn [fe]
                                                   (when (instance? Variable fe)
                                                     (.-symbol ^Variable fe))))
                                           find-elements)
                     projection-distinct? (some (fn [v] (= :eid (get var->col v)))
                                                find-plain-vars)
                     dup-safe? (or projection-distinct?
                                   (every? (fn [op] (dup-insensitive? (first op))) agg-ops))
                     types (when (and all-find-attrs-covered? dup-safe?)
                             (index-column-types
                              db plan sub-ops indexed-attrs resolve-attr attr-col-key
                              ;; a columnar index has its row count at hand
                              #(sec/-estimate best-idx nil)))]
                 (when (and types (index-aggregates-answerable? find-elements var->col types))
                   (let [group-keys (vec (keep (fn [fe]
                                                 (when-not (instance? Aggregate fe)
                                                   (get var->col (.-symbol ^Variable fe))))
                                               find-elements))
                         stratum-aggs (vec (keep (fn [fe]
                                                   (when (instance? Aggregate fe)
                                                     (let [agg-sym (keyword (name (.-symbol ^PlainSymbol (.-fn ^Aggregate fe))))
                                                           op (get stratum-agg-ops agg-sym)
                                                           agg-args (.-args ^Aggregate fe)
                                                           agg-col (when (and (seq agg-args)
                                                                              (instance? Variable (last agg-args))
                                                                              (not= agg-sym :count))
                                                                     (get var->col (.-symbol ^Variable (last agg-args))))]
                                                       (if agg-col [op agg-col] [op]))))
                                                 find-elements))
                         ;; WHERE: covered v-ground equality constraints
                         ;; Convert keyword ground values to strings to match stratum's
                         ;; dict-encoded column storage (keywords stored via str)
                         where-equality (vec (keep (fn [sub-op]
                                                     ;; `some?`: a ground `false` is a value
                                                     (when-some [v-ground (:v-ground sub-op)]
                                                       (let [a (resolve-attr (or (:attr sub-op) (get-in sub-op [:schema-info :attr])))]
                                                         (when (contains? indexed-attrs a)
                                                           [:= (attr-col-key a) (if (keyword? v-ground) (str v-ground) v-ground)]))))
                                                   sub-ops))
                         ;; WHERE: translate predicates on covered columns.
                         ;; Collect both top-level predicate ops AND attached-preds
                         ;; on scan/entity-group ops (predicates that were attached
                         ;; during pushdown and are no longer standalone ops).
                         pred-ops (into (vec (filter #(= :predicate (:op %)) (:ops plan)))
                                        (mapcat (fn [op]
                                                  (when-let [ap (:attached-preds op)]
                                                    (filter #(= :predicate (:op %)) ap)))
                                                (:ops plan)))
                         where-predicates (vec (keep (fn [pred-op]
                                                       (let [fn-sym (:fn-sym pred-op)
                                                             stratum-op (get pred-sym->stratum-op fn-sym)
                                                             args (:args pred-op)]
                                                         (when (and stratum-op (= 2 (count args)))
                                                           (let [[a b] args
                                                                 ;; One must be a var mapped to a covered column, other a constant
                                                                 ;; Returns [effective-op col-key const-val] or nil
                                                                 result
                                                                 (cond
                                                                   ;; a=var, b=const → normal direction
                                                                   (and (symbol? a) (not (symbol? b))
                                                                        (get var->col a)
                                                                        (let [col (get var->col a)]
                                                                          (some (fn [sub-op]
                                                                                  (let [attr (resolve-attr (or (:attr sub-op) (get-in sub-op [:schema-info :attr])))]
                                                                                    (when (and attr (= col (attr-col-key attr))
                                                                                               (contains? indexed-attrs attr))
                                                                                      true)))
                                                                                sub-ops)))
                                                                   [stratum-op (get var->col a) b]

                                                                   ;; b=var, a=const → flip operator direction
                                                                   (and (symbol? b) (not (symbol? a))
                                                                        (get var->col b)
                                                                        (some (fn [sub-op]
                                                                                (let [attr (resolve-attr (or (:attr sub-op) (get-in sub-op [:schema-info :attr])))]
                                                                                  (when (and attr (= (get var->col b) (attr-col-key attr))
                                                                                             (contains? indexed-attrs attr))
                                                                                    true)))
                                                                              sub-ops))
                                                                   (let [flipped (case stratum-op
                                                                                   :> :<, :< :>, :>= :<=, :<= :>=
                                                                                   stratum-op)]
                                                                     [flipped (get var->col b) a])

                                                                   :else nil)]
                                                             (when (and result
                                                                        (index-predicate? (get types (nth result 1))
                                                                                          (nth result 0) (nth result 2)))
                                                               result)))))
                                                     pred-ops))
                         ;; Guard: if any predicate couldn't be translated, bail out
                         ;; (otherwise the predicate is silently dropped → wrong results)
                         _ (when (and (seq pred-ops) (< (count where-predicates) (count pred-ops)))
                             (throw (ex-info "Not all predicates translatable to stratum WHERE"
                                             {:pred-count (count pred-ops)
                                              :translated (count where-predicates)})))
                         where-constraints (into where-equality where-predicates)
                         query-spec (cond-> {:agg stratum-aggs}
                                      (seq group-keys) (assoc :group group-keys)
                                      (seq where-constraints) (assoc :where where-constraints))
                         result-maps (col-agg-fn best-idx query-spec nil)
                         col-agg-adapter (resolve-stratum-fn 'columnar-aggregate-from-maps)
                         ;; without a group the index answers for no rows too;
                         ;; a grouped count-distinct has no row count
                         result-maps (if (empty? group-keys)
                                       (remove #(= 0 (:_count %)) result-maps)
                                       result-maps)
                         rows (mapv #(exact-index-row % find-elements var->col types)
                                    (col-agg-adapter result-maps group-keys stratum-aggs find-elements))]
                     (when (every? some? rows) rows))))))))
       (catch Exception e
         (when (or (cancellation? e) (resource/limit-exceeded? e)) (throw e))
         (log/warn "secondary-idx-agg not applicable:" (.getMessage e) (pr-str (type e)))
         nil))))

#?(:clj
   (defn- try-columnar-aggregate
     "Path 2: Aggregate via PSS scan + column extraction → stratum.
      Returns result tuples or nil if not applicable."
     [plan db find-elements context]
     (try
       (let [agg-ops (vec (keep (fn [fe]
                                  (when (instance? Aggregate fe)
                                    [(keyword (name (.-symbol ^PlainSymbol (.-fn ^Aggregate fe))))]))
                                find-elements))]
         (when-let [compat-fn (resolve-stratum-fn 'stratum-compatible-aggs?)]
           (when (compat-fn agg-ops)
             (when-let [col-agg-fn (resolve-stratum-fn 'columnar-aggregate)]
               (let [exec-col-agg (requiring-resolve 'datahike.query.execute/execute-columnar-aggregate)]
                 (exec-col-agg plan db find-elements
                               (fn [column-map group-keys agg-specs]
                                 (col-agg-fn column-map group-keys agg-specs find-elements))
                               (:cancel context) context))))))
       (catch Exception e
         (when (or (cancellation? e) (resource/limit-exceeded? e)) (throw e))
         (log/debug "columnar-aggregate not applicable:" (.getMessage e))
         nil))))

;; ============================================================================
;; Component partitioning — Cartesian-product detection
;; ============================================================================
;;
;; A query whose where-clauses form two-or-more sub-sets sharing no free
;; variables is semantically a Cartesian product of those sub-queries.
;; The planner+executor assume a connected join graph, so we detect this
;; case at the dispatch level and recursively delegate each component to
;; the existing pipeline, Cartesian-merging the results.
;;
;; Connectivity rule
;;   - Free vars in NON-predicate clauses are unioned together (every
;;     free var in the clause joins every other free var).
;;   - Pure :predicate clauses do not contribute to unions. After all
;;     joiners are processed, a predicate whose vars span more than one
;;     component becomes a post-Cartesian filter.
;;   - Externally bound vars (:in bindings) are constants — they do not
;;     connect clauses.
;;   - Anonymous vars (symbols starting with _) are not free vars and do
;;     not contribute.

(defn- negation-clause?
  "True for the clause types that only CONSTRAIN: they bind nothing, their
   vars have to be produced elsewhere in the query."
  [classified]
  (contains? #{:not :not-join} (:type classified)))

(defn- clause-meaningful-vars
  "Free vars in a classified clause that participate in connectivity.
   Excludes externally bound vars (treated as constants).

   A not-join's / or-join's non-declared vars are LOCAL to it — only the
   declared join vars can correlate it with the rest of the query, and a
   same-named var outside is a different var. Counting the local ones as
   connectivity vars put them in a component's :vars, where the split path
   could hand one to a sub-query's :find and ask for a value nothing binds.

   The declared vector is filtered to free vars and flattened so Datomic's
   `(or-join [[?required] ?optional] …)` form cannot leak a vector into the
   union-find — note `plan-or-op` rejects that form outright today, so this
   branch is defensive rather than reachable on the planner path."
  [classified bound-vars]
  (let [args-vars (fn [ci]
                    ;; The FN POSITION can itself be a var — `[(?pred ?a)]` with
                    ;; ?pred bound by a pattern (issue #180). It is an input like
                    ;; any other, and dropping it from connectivity let the
                    ;; predicate land in a component without its producer.
                    (cond-> (into #{} (filter free-var?) (plan/args-free-vars (:args ci)))
                      (free-var? (:fn-sym ci)) (conj (:fn-sym ci))))
        vs (case (:type classified)
             (:not-join :or-join)
             (into #{} (filter free-var?) (flatten (seq (:join-vars classified))))
             ;; A var inside a DATA LITERAL argument is lexically scoped THERE,
             ;; not a reference to this query's scope — the canonical case being
             ;; a nested `q` query, `[(datahike.api/q [:find ?x …] $)]`. Counting
             ;; it as a connectivity var gave it its own component, and the split
             ;; pass then asked a sub-query to :find a var nothing can bind
             ;; ("Query for unknown vars"). `plan/args-free-vars` is the
             ;; planner's own input-var walk: into seq forms, never into literals.
             :predicate (args-vars classified)
             :function (into (args-vars classified)
                             (filter free-var?)
                             (analyze/extract-vars (:binding classified)))
             (:vars classified))]
    (if (seq bound-vars)
      (into #{} (remove bound-vars) vs)
      vs)))

(defn- joiner-clause?
  "True if this clause contributes its free vars to the connectivity
   union. Pure predicates do not — they apply as filters and can span
   components without merging them."
  [classified]
  (not= :predicate (:type classified)))

(defn- uf-find
  "Path-compressed find on a parent map. Returns [updated-parent root]."
  [parent x]
  (loop [trail [] x x]
    (let [p (get parent x x)]
      (if (= p x)
        [(reduce (fn [m n] (assoc m n x)) parent trail) x]
        (recur (conj trail x) p)))))

(defn- uf-union
  "Union two elements in a parent map."
  [parent a b]
  (let [[p1 ra] (uf-find parent a)
        [p2 rb] (uf-find p1 b)]
    (if (= ra rb) p2 (assoc p2 ra rb))))

(defn- connected-components
  "Partition where-clauses into connected components by shared free vars.

   Returns {:components [{:indices [...], :find-vars [...]}, ...]
            :post-filters [clause-index ...]}.

   `bound-vars` is the set of externally bound vars (from :in).
   `find-vars` is the original ordered seq of result-projection vars.
   `in-rel-var-sets` is one var-set per MULTI-COLUMN :in relation binding
   (`[[?e ?f]]`, `[?a ?b]`); each is a connectivity edge — see step 1b.

   Component order is stable: components appear in the order their
   first source clause appears. Each component's :find-vars preserves
   the original find order, filtered to vars produced by that
   component's clauses."
  [clauses bound-vars find-vars in-rel-var-sets]
  (let [classified  (mapv analyze/classify-clause clauses)
        clause-vars (mapv #(clause-meaningful-vars % bound-vars) classified)
        all-vars    (into (into #{} cat clause-vars) cat in-rel-var-sets)
        ;; Step 1: union vars within each joiner clause.
        uf (reduce
            (fn [uf [ci vs]]
              (if (and (joiner-clause? ci) (> (count vs) 1))
                (let [[v0 & rest-vs] (vec vs)]
                  (reduce (fn [p v] (uf-union p v0 v)) uf rest-vs))
                uf))
            (into {} (map (fn [v] [v v])) all-vars)
            (map vector classified clause-vars))
        ;; Step 1b: a multi-column :in relation CORRELATES its vars — the caller
        ;; supplied tuples, so `[[?e ?f]]` with [[7 5] [8 6]] means (7,5) and
        ;; (8,6), never (7,6). That makes its var-set an edge exactly like a
        ;; pattern's. Without it, two patterns sharing no free var split into
        ;; components, each ran as its own sub-query, and the Cartesian merge
        ;; reassembled every combination — silently inventing rows. A
        ;; single-var binding (`[?e ...]`) carries no correlation and needs no
        ;; edge, which is why this went unnoticed.
        uf (reduce (fn [uf vs]
                     (if (> (count vs) 1)
                       (let [[v0 & rest-vs] (vec vs)]
                         (reduce (fn [p v] (uf-union p v0 v)) uf rest-vs))
                       uf))
                   uf
                   (or in-rel-var-sets []))
        ;; Vars some clause actually BINDS. Negations and predicates only
        ;; constrain, so they produce nothing. A function binds its binding
        ;; form alone — its whole-clause vars would also count the args it
        ;; merely READS, the same distinction can-direct-fuse? draws for
        ;; find-var coverage.
        producer-vars (into #{}
                            (comp (map (fn [[ci vs]]
                                         (case (:type ci)
                                           (:not :not-join :predicate) #{}
                                           :function (into #{} (filter free-var?)
                                                           (analyze/extract-vars (:binding ci)))
                                           vs)))
                                  cat)
                            (map vector classified clause-vars))
        ;; Step 2: assign each clause a representative root (or a
        ;; sentinel for clauses with no meaningful vars — those become
        ;; global gates attached to the first component).
        ;;
        ;; A negation none of whose vars is produced anywhere is such a
        ;; gate too: it either has a solution, which empties the whole
        ;; result, or it has none and is a no-op — it cannot be a component
        ;; of its own, because a component has to project something and a
        ;; negation binds nothing. Rooting it separately made the split
        ;; path give the sub-query a :find var no clause can bind, raising
        ;; "Query for unknown vars" where the base engine answers fine.
        no-var-root   ::no-vars
        gate?         (mapv (fn [ci vs]
                              (and (negation-clause? ci)
                                   (not-any? producer-vars vs)))
                            classified clause-vars)
        clause-roots  (vec (map-indexed
                            (fn [i vs]
                              (if (or (empty? vs) (nth gate? i))
                                no-var-root
                                (second (uf-find uf (first vs)))))
                            clause-vars))
        ;; Step 3: identify post-filter predicates (those that touch >1 root).
        post-filter? (mapv
                      (fn [ci vs]
                        (and (= :predicate (:type ci))
                             (> (count (into #{} (map #(second (uf-find uf %))) vs)) 1)))
                      classified clause-vars)
        ;; Step 4: build components in source order. Component roots are
        ;; encountered in first-clause order (skipping post-filters).
        roots-in-order (vec (distinct
                             (keep-indexed
                              (fn [i root]
                                (when-not (nth post-filter? i) root))
                              clause-roots)))
        ;; Special handling: no-var clauses (e.g. fully-bound patterns)
        ;; attach to the first non-sentinel component if any exist.
        primary-root  (first (remove #(= no-var-root %) roots-in-order))
        components
        (mapv
         (fn [root]
           (let [own-idxs (vec (keep-indexed
                                (fn [i r]
                                  (when (and (not (nth post-filter? i))
                                             (or (= r root)
                                                 (and (= primary-root root)
                                                      (= r no-var-root))))
                                    i))
                                clause-roots))
                 ;; :vars is read as "what this component can project" — by
                 ;; find-var assignment, post-filter var placement and the
                 ;; existence-component fallback below. Drop only the vars NO
                 ;; clause here except a negation mentions: a negation binds
                 ;; nothing, so such a var is projectable by none of them.
                 ;;
                 ;; Filtering against the global `producer-vars` instead was far
                 ;; too broad — an :in collection/tuple var constrained only by
                 ;; a predicate (`:in $ [?a ...]` + `[(> ?a 30)]`, with ?a in
                 ;; :find) produces nothing, so it vanished from every
                 ;; component and the projection raised "Query for unknown
                 ;; vars". That shape is common and used to work.
                 vs (let [own-cis (map #(nth classified %) own-idxs)
                          own-vars (map #(nth clause-vars %) own-idxs)
                          pairs (map vector own-cis own-vars)
                          positive (into #{}
                                         (comp (remove (comp negation-clause? first))
                                               (mapcat second))
                                         pairs)]
                      positive)
                 fvs (vec (filter vs find-vars))]
             {:indices own-idxs :vars vs :find-vars fvs}))
         (remove #(= no-var-root %) roots-in-order))
        ;; If there are ONLY no-var clauses (no real components), keep
        ;; them as one degenerate component so the user's query still runs.
        components (if (and (empty? components) (some #(= no-var-root %) roots-in-order))
                     [{:indices (range (count clauses)) :vars #{} :find-vars (vec find-vars)}]
                     components)
        post-filters (vec (keep-indexed
                           (fn [i _] (when (nth post-filter? i) i))
                           clauses))]
    {:components components
     :post-filters post-filters}))

;; ============================================================================
;; Cartesian merge and post-filter evaluation
;; ============================================================================

(defn- cartesian-product-seq
  "Lazy seq of all combinations across N collections. Each result is a
   vector of one element per input collection. Empty input → singleton
   empty combination; any empty collection → empty seq."
  [colls]
  (if (empty? colls)
    (list [])
    (for [x (first colls)
          xs (cartesian-product-seq (rest colls))]
      (into [x] xs))))

(defn- cartesian-product-reducible
  "Stream combinations without memoizing previously visited product prefixes."
  [colls]
  (resource/check-size! :cartesian-combination (resource/tuple-slots (count colls)))
  (eduction
   (apply comp
          (map (fn [coll]
                 (mapcat (fn [prefix]
                           (eduction (map #(conj prefix %)) coll))))
               colls))
   [[]]))

(defn- cartesian-merge
  "Build wide result tuples in `target-vars` order from a vector of
   `{:tuples seq-of-vectors :vars [var ...]}` component results.

   For each combination of one tuple per component, project to
   target-vars by looking up each target-var in the per-component
   variable layout."
  [component-results target-vars]
  (let [;; var → [component-idx position-in-component]
        var-locator (into {}
                          (for [[ci {:keys [vars]}] (map-indexed vector component-results)
                                [pos v] (map-indexed vector vars)]
                            [v [ci pos]]))
        component-tuples (mapv :tuples component-results)]
    (if (some empty? component-tuples)
      #{}
      ;; The deadline is checked HERE, per combination. A query whose
      ;; components share no variable produces the product of their
      ;; sizes, and this loop built all of it without ever looking:
      ;; 3000 x 3000 with `:timeout 2000` ran 45 seconds and returned
      ;; nine million rows.
      ;;
      ;; One tick per combination, so the deadline is noticed within
      ;; ~512 of them. A tick is a volatile increment and a compare,
      ;; against the `mapv` over `var-locator` this already runs for
      ;; every combination -- and it only reads the cancel cell, which
      ;; is arbitrary caller-supplied code, once per 512.
      (let [tick (qcancel/ticker)
            project (fn [combo]
                      (tick)
                      (mapv (fn [v]
                              (let [[ci pos] (var-locator v)]
                                (nth (nth combo ci) pos)))
                            target-vars))]
        (if-not resource/*max-intermediate-slots*
          (into #{} (map project) (cartesian-product-seq component-tuples))
          (let [output (resource/account :cartesian-output)
                slots (when output (resource/tuple-slots (count target-vars)))
            ;; A distinct candidate needs bounded scratch even if it is a
            ;; duplicate. Only a new retained tuple grows the output account.
                _ (when output
                    (resource/check-size! :cartesian-tuple slots))]
            (persistent!
             (reduce (fn [acc combo]
                       (let [tuple (project combo)]
                         (if (contains? acc tuple)
                           acc
                           (do (resource/reserve! output slots)
                               (conj! acc tuple)))))
                     (transient #{})
                     (cartesian-product-reducible component-tuples)))))))))

(defn- resolve-pred-symbol
  "Resolve a predicate symbol used in a post-filter clause.

   Predicates that are not built in go through `qr/*symbol-resolver*`
   (permissive embedded, the curated safe functions under the server);
   `eval-post-filter` raises a targeted error for an unresolved one."
  [sym]
  (or (get built-ins sym)
      (qr/*symbol-resolver* sym)))

(defn- eval-post-filter
  "Apply a single predicate post-filter to a set of wide tuples.
   `pred-clause` is [(fn-sym arg ...)]; each arg is either a free var
   (looked up in `var->idx`) or a constant value.
   `consts` is the {:in var → value} binding map: when the predicate
   position is itself a variable bound there (e.g. `:in $ ?pred` +
   `[(?pred ?a)]`), it resolves to the supplied function value."
  [tuples var->idx pred-clause consts]
  ;; No tuples to test → nothing to resolve or apply. Short-circuits the
  ;; case where an upstream component matched nothing (so the predicate,
  ;; whose function may be unresolvable, is never actually invoked).
  (if (empty? tuples)
    tuples
    (let [call    (first pred-clause)
          fn-sym  (first call)
          args    (rest call)
          pred-fn (or (when (and (symbol? fn-sym)
                                 (analyze/free-var? fn-sym)
                                 (contains? consts fn-sym))
                        (get consts fn-sym))
                      (resolve-pred-symbol fn-sym))]
      (when-not pred-fn
        (throw (ex-info (str "Cannot resolve predicate in cross-component post-filter: " fn-sym
                             #?(:cljs
                                " (CLJS-only limitation: user-defined predicate functions are not resolvable at runtime — use a built-in comparison or restructure the query to avoid the cross-component span)"
                                :clj nil))
                        {:clause pred-clause})))
      (let [arg-readers (mapv (fn [a]
                                (if (and (symbol? a)
                                         (analyze/free-var? a))
                                  (let [idx (get var->idx a)]
                                    (cond
                                      idx (fn [t] (nth t idx))
                                      (contains? consts a) (constantly (get consts a))
                                      :else
                                      (throw (ex-info (str "Post-filter references unknown var: " a)
                                                      {:clause pred-clause}))))
                                  (constantly a)))
                              args)]
        (into #{} (filter (fn [t]
                            (apply pred-fn (map #(% t) arg-readers))))
              tuples)))))

(defn- apply-post-filters
  "Apply each post-filter clause in sequence to the merged tuple set.
   `consts` is the {:in var → value} binding map, threaded to
   `eval-post-filter` so a predicate passed as an :in parameter resolves."
  [tuples target-vars post-filters consts]
  (if (empty? post-filters)
    tuples
    (let [var->idx (into {} (map-indexed (fn [i v] [v i])) target-vars)]
      (reduce (fn [ts pf] (eval-post-filter ts var->idx pf consts))
              tuples
              post-filters))))

;; ============================================================================

(defn- planner-eligible-db?
  "Check if db is eligible for the query planner.
   Accepts regular DB and all temporal wrappers (AsOfDB, SinceDB, HistoricalDB)."
  [db]
  (or (instance? DB db)
      (instance? SinceDB db)
      (instance? AsOfDB db)
      (instance? HistoricalDB db)))

(defn- execute-planned-direct
  "Direct HashSet path: write tuples directly, no Relations.
   Returns result set or nil if not eligible."
  [plan db qfind find-elements context-in query stats? qreturnmaps max-results]
  (let [direct-eligible? (and (nil? resource/*max-intermediate-slots*)
                              (instance? FindRel qfind)
                              (not stats?)
                              ;; the fused HashSet path applies fns via post-apply-fns,
                              ;; which doesn't accumulate :fn-counts — route counting
                              ;; queries through the relation path (bind-by-fn) instead.
                              (not (:count-fns? context-in))
                              (not qreturnmaps)
                              (not (:with query))
                              (not-any? #(instance? Aggregate %) find-elements)
                              (not-any? #(instance? Pull %) find-elements))]
    (when direct-eligible?
      ;; requiring-resolve is cheap after first call: just a ns-map lookup via resolve,
      ;; since the namespace is already loaded. No need to cache the resolved var.
      (let [find-var-syms (mapv (fn [^Variable el] (.-symbol el)) (:elements qfind))]
        ;; Scalar/tuple :in bindings kept as single-tuple rels (so the plan
        ;; cache key stays value-free) are absorbed as per-call consts inside
        ;; execute-plan-prepared: one cached plan (and one compiled program),
        ;; any parameter value, still direct.
        (let [exec-prepared #?(:clj (requiring-resolve 'datahike.query.execute/execute-plan-prepared)
                               :cljs execute/execute-plan-prepared)]
          ;; pass the context so a NOT-JOIN sub-plan keeps its sources and cancel flag
          (exec-prepared plan db find-var-syms (:rels context-in) (:consts context-in)
                         max-results (:cancel context-in) context-in))))))

(defn- shape-result
  [tuples context-out query qfind order-spec offset limit stats? qreturnmaps]
  (cond->> (-post-process qfind tuples)
    qreturnmaps                                   (convert-to-return-maps qreturnmaps)
    order-spec                                    (#(apply-order-by % order-spec offset limit))
    (and (not order-spec) (or offset (and limit (pos? limit))))
    (into #{}
          (comp (if offset (drop offset) identity)
                (if (and limit (pos? limit)) (take limit) identity)))
    ;; Only expose diagnostic fields. Execution context also contains private lookup and rule state.
    stats?                                        (#(-> context-out
                                                        (select-keys [:consts :rules :stats :count-fns? :fn-counts])
                                                        (update :rules
                                                                (fn [rs]
                                                                  ;; Subtract built-ins; stats only show user-supplied rules.
                                                                  (apply dissoc rs (keys built-in-rules))))
                                                        (assoc :ret % :query query)))))

(defn- post-process-result
  "Aggregate before pulling, and shape only after all pull cells settle."
  [deduped context-in context-out query qfind find-elements
   result-arity order-spec offset limit stats? qreturnmaps]
  (let [rows (cond->> deduped
               (:with query) (mapv #(subvec % 0 result-arity))
               (some #(instance? Aggregate %) find-elements) (aggregate find-elements context-in))
        pull? (some #(instance? Pull %) find-elements)]
    (cond
      #?@(:cljs
          [(and pull? (::scope context-in))
           (let [rows (if (or (instance? FindScalar qfind) (instance? FindTuple qfind))
                        (take 1 rows)
                        rows)
                 expr (pull-async find-elements context-in rows)
                 within (:within (::scope context-in))]
             (async
              (within shape-result (await expr) context-out query qfind order-spec offset limit stats? qreturnmaps)))])
      :else (shape-result (if pull? (pull find-elements context-in rows) rows)
                          context-out query qfind order-spec offset limit stats? qreturnmaps))))

(defn- with-fn-counts
  "Surface the engine-collected {fn-sym → invocations} map (accumulated in the
   threaded context by bind-by-fn under :count-fns?) as :fn-counts metadata on
   `result`, when present and the result supports metadata."
  [context-out result]
  (if-let [fc (:fn-counts context-out)]
    (cond-> result (coll? result) (vary-meta assoc :fn-counts fc))
    result))

(defn- finish-planned-relation
  [context-in context-out query qfind find-elements all-vars
   result-arity lookup-ref-reverse-map order-spec offset limit stats? qreturnmaps]
  (let [resultset (collect context-out all-vars)
        deduped (tuple-set resultset)
        deduped (if lookup-ref-reverse-map
                  (let [var-vec (vec all-vars)
                        idx-maps (keep-indexed
                                  (fn [i v]
                                    (when-let [rm (get lookup-ref-reverse-map v)]
                                      [i rm]))
                                  var-vec)]
                    (if (seq idx-maps)
                      (into #{}
                            (map (fn [tuple]
                                   (reduce (fn [t [idx rm]]
                                             (let [eid (nth t idx)]
                                               (if-let [orig (get rm eid)]
                                                 (assoc t idx orig)
                                                 t)))
                                           tuple
                                           idx-maps)))
                            deduped)
                      deduped))
                  deduped)]
    (with-fn-counts context-out
      (post-process-result deduped context-in context-out query qfind find-elements
                           result-arity order-spec offset limit stats? qreturnmaps))))

(defn- bind-relation-plan [plan context-in]
  (let [ordered-bindings? (boolean (:ordered-stages plan))
        ;; Prepared scalar/tuple inputs remain one-tuple relations so the
        ;; cached plan is value-free. The direct prepared executor rebinds its
        ;; copy before opening an index slice; do the same when a predicate,
        ;; aggregate, pull, or another unsupported shape routes that plan to
        ;; the relation executor. Keep the input relation in the context — it
        ;; still supplies ordinary joins and projected input variables.
        rel-consts (when (and (not ordered-bindings?)
                              (not (:input-pattern-scan? context-in))
                              (seq (:rels context-in)))
                     (#?(:clj (requiring-resolve
                               'datahike.query.execute/singleton-rel-consts)
                         :cljs execute/singleton-rel-consts)
                      (:rels context-in)))]
    (if (seq rel-consts)
      (let [bind #?(:clj (requiring-resolve
                          'datahike.query.execute/bind-plan-consts)
                    :cljs execute/bind-plan-consts)]
        ;; The relations stay in the context below, so the patterns
        ;; keep their variables: the fused scan seeks and prices a
        ;; bound pattern through its variable (see bind-plan-consts).
        ;; CLJS still substitutes literals when sound, including values
        ;; that drive AVET. When substitution would lose a variable, the
        ;; ordinary scan can seek bound numeric entities from the relations.
        #?(:clj (bind plan rel-consts {:patterns? false})
           :cljs (or (bind plan rel-consts nil)
                     (bind plan rel-consts {:patterns? false}))))
      plan)))

(defn- execute-planned-relation
  "Relation path: fused scan → collect → dedup → aggregate/pull.
   Returns final result."
  [plan db qfind find-elements context-in query all-vars
   result-arity lookup-ref-reverse-map order-spec offset limit
   stats? qreturnmaps]
  (let [ordered-bindings? (boolean (:ordered-stages plan))
        plan (bind-relation-plan plan context-in)
        exec-direct-rel #?(:clj (requiring-resolve 'datahike.query.execute/execute-plan-direct-rel)
                           :cljs execute/execute-plan-direct-rel)
        ;; Only take the direct-rel fast path when there are NO input relations.
        ;; That path executes the plan from scratch and `collapse-rels`-joins the
        ;; result with the :in rels AFTERWARD, which defeats sideways-information-
        ;; passing: a pattern whose value/entity var is bound by an :in binding
        ;; would scan its whole attribute instead of probing the bound values.
        ;; execute-plan threads context-in into execute-fused-scan-rel, whose SIP
        ;; extracts a probe-set from the input rels and uses AVET/EAVT seeks
        ;; (jobtech batched lookups: 43ms -> 0.26ms at small batch sizes). This
        ;; mirrors the `(empty? (:rels context-in))` gate already in
        ;; execute-planned-direct.
        fused-rel (when (and (not ordered-bindings?)
                             (nil? resource/*max-intermediate-slots*)
                             (empty? (:rels context-in)))
                    (exec-direct-rel plan db (:cancel context-in) context-in))
        context-out (if fused-rel
                      (update context-in :rels collapse-rels fused-rel)
                      (#?(:clj (requiring-resolve 'datahike.query.execute/execute-plan)
                          :cljs execute/execute-plan) plan context-in db))]
    (finish-planned-relation context-in context-out query qfind find-elements all-vars
                             result-arity lookup-ref-reverse-map order-spec offset limit stats? qreturnmaps)))

(defn- execute-legacy
  "Legacy engine path: -q → collect → dedup → aggregate/pull."
  [context-in query qfind find-elements all-vars result-arity
   order-spec offset limit stats? qreturnmaps]
  (let [context-in (cond-> context-in
                     (seq (:rels context-in)) (assoc ::lookup-vars (rel/context-bound-vars context-in)))
        context-out (-q context-in (:where query))
        resultset (collect context-out all-vars)
        deduped (tuple-set resultset)]
    (with-fn-counts context-out
      (post-process-result deduped context-in context-out query qfind find-elements
                           result-arity order-spec offset limit stats? qreturnmaps))))

(defn- symbol-valued-input?
  "Does any input carry a symbol as data: as a scalar, in a collection, or in a
   tuple or relation row?"
  [args]
  (let [in? (fn in? [depth x]
              (cond
                (symbol? x) true
                (and (pos? (long depth)) (or (sequential? x) (set? x)))
                (reduce (fn [_ y] (if (in? (dec (long depth)) y) (reduced true) false)) false x)
                :else false))]
    (boolean (some #(in? 2 %) args))))

(defn- literal-inputs-need-relational? [context clauses]
  (let [pattern-vars (into #{}
                           (mapcat (fn [clause]
                                     (let [info (analyze/classify-clause clause)
                                           info (if (= :source-prefix (:type info))
                                                  (analyze/classify-clause (:inner-clause info))
                                                  info)]
                                       (when (= :pattern (:type info)) (:vars info)))))
                           (filter vector? clauses))]
    (some (fn [{:keys [attrs tuples]}]
            ;; Empty inputs annihilate the result. A multirow binding with
            ;; columns outside scans needs the relational product and projection.
            (or (empty? tuples)
                (and (next tuples) (some #(not (contains? pattern-vars %)) (keys attrs)))
                (symbol-valued-input? (eduction (mapcat (fn [tuple]
                                                          (map #(rel/tget tuple %) (vals attrs))))
                                                tuples))))
          (:rels context))))

#?(:cljs
   (defn- scope-prefix [clause]
     (when (seq? clause)
       (case (first clause)
         (or not and) 1
         (or-join not-join) 2
         nil))))

#?(:cljs
   (defn- resolve-scan-ids [sources implicit clauses read-opts]
     ;; Resolve only entity-bearing positions. A keyword in an ordinary
     ;; value slot is data. Keep the original clause arity and wildcards.
     (async
      (loop [remaining (seq clauses) out []]
        (if-let [clause (first remaining)]
          (let [src (when (source-prefixed-clause? clause) (first clause))
                db (get sources (or src implicit))
                clause (if src (source-clause-body clause) clause)
                prefix (scope-prefix clause)
                clause (if prefix
                         (let [body (await (resolve-scan-ids sources (or src implicit) (drop prefix clause) read-opts))]
                           (apply list (concat (take prefix clause) body)))
                         clause)
                clause (if (analyze/data-pattern? clause)
                         (await (resolve-pattern-lookup-refs db clause nil read-opts))
                         clause)]
            (recur (next remaining) (conj out (if src (if (seq? clause) (cons src clause) (into [src] clause)) clause))))
          out)))))

#?(:cljs
   (def ^:dynamic ^:no-doc *on-read-route*
     "Diagnostic hook captured at request start. Called once at physical dispatch."
     nil))

#?(:cljs
   (defn- request-scope [cancel]
     ;; Dynamic bindings in CLJS last only until the current callback
     ;; returns. Bind each synchronous segment without leaking to its caller.
     (let [resolver qr/*symbol-resolver*
           observe *on-read-route*
           disabled? *disable-planner*
           slots resource/*max-intermediate-slots*]
       ;; Scope lives on the query context. Only the storage options cross
       ;; into database operations, never the resolver or application policy.
       {:observe observe
        :read-opts (cond-> {:sync? false}
                     cancel (assoc :check! #(check-cancel! cancel)))
        :within (fn [f & args]
                  (binding [qr/*symbol-resolver* resolver
                            *on-read-route* observe
                            *disable-planner* disabled?
                            resource/*max-intermediate-slots* slots
                            qcancel/*cancel* cancel
                            *query-cancel* cancel]
                    (check-cancel! cancel)
                    (apply f args)))})))

#?(:cljs
   (defn- validate-lookup-inputs [sources inputs opts]
     (async
      (loop [xs (seq inputs)]
        (when xs
          (let [[src value] (first xs)]
            (await (dbu/entid-strict (get sources src) value nil opts))
            (recur (next xs))))))))

#?(:cljs
   (defn- resolve-rule-scans [ctx plans opts]
     ;; A rule can be called on several snapshots. Resolve its literals
     ;; once per reached source, preserving the original definitions.
     (async
      (loop [xs (seq (for [[src rule] (:plan-rule-scopes ctx)
                           [i branch] (map-indexed vector (get (:rules ctx) rule))]
                       [src rule i branch]))
             plans plans]
        (if-let [[src rule i [head & body]] (first xs)]
          (let [body (await (resolve-scan-ids (:sources ctx) src body opts))
                rules (get-in plans [src :rules] (:rules ctx))]
            (recur (next xs) (assoc-in plans [src :rules] (assoc-in rules [rule i] (into [head] body)))))
          plans)))))

#?(:cljs
   (defn- read-basis
     "Only schema and statistics may bypass a view. The read driver keeps
      the original source for every scan, lookup, function and pull."
     [source]
     (cond
       (instance? DB source) source
       (instance? ddb/FilteredDB source) (recur (.-unfiltered-db source))
       (planner-eligible-db? source) (recur (dbi/-origin source)))))

#?(:cljs
   (defn read-async-pattern [ctx clause]
     ;; The rule table may supply a memoized collection of stable rows.
     (let [db rel/*implicit-source*
           within (:within (::scope ctx))
           opts (:read-opts (::scope ctx))
           pattern (replace (:consts ctx) (vec clause))]
       (if (dbu/db? db)
         (async
          (let [pattern (await (resolve-pattern-lookup-refs db pattern nil opts))
                slots (if (fast-lookup-type db pattern)
                        (point-comparison-slots ctx db pattern)
                        (pattern-slots db pattern :entity))]
            (if (identical? lookup-miss (second pattern))
              (within update ctx :rels collapse-rels (rel/->Relation (var-mapping pattern (range)) []))
              (await (within execute/read-pattern ctx db pattern slots (::rule-table/datom-row ctx))))))
         (lookup-batch-search db ctx (vec clause) pattern)))))

#?(:cljs
   (defn resolve-async-clause
     "Drive the ordinary relational resolver. Keep the source lexical through
      a parked clause, restoring the caller's source before the next one."
     [ctx clause]
     (let [src (when (source? (first clause)) (first clause))
           form (if src (source-clause-body clause) clause)
           local (if src (assoc ctx ::implicit src) ctx)
           db (get (:sources ctx) (::implicit local))
           within (:within (::scope ctx))]
       (async
        (let [step (within (fn []
                             (binding [rel/*implicit-source* db]
                               (when-not (awaiting? ctx clause)
                                 (resolve-clause local form)))))
              result (if (pa/async-expr? step) (await step) step)]
          (when result
            (cond-> result
              src (assoc ::implicit (::implicit ctx)))))))))

#?(:cljs
   (defn- async-reference [ctx clauses]
     (let [ctx (cond-> (assoc ctx ::implicit '$)
                 (seq (:rels ctx)) (assoc ::lookup-vars (rel/context-bound-vars ctx)))]
       (async
        (let [[result pending] (await (resolve-conjunction resolve-clause ctx clauses))]
          (when (seq pending)
            (log/raise "Cannot resolve any more clauses" {:clauses pending}))
          result)))))

#?(:cljs
   (defn- async-relation
     [planned? db context query qin qfind find-elements all-vars result-arity order-spec
      offset limit qreturnmaps result-demand]
     (let [{:keys [within read-opts observe]} (::scope context)
           disabled? *disable-planner*
           demand (when (and (instance? FindRel qfind) (not (:with query))
                             (empty? (:rels context)) (not qreturnmaps)
                             (every? #(instance? Variable %) find-elements))
                    result-demand)
           plan! (fn [clauses ctx plans]
                   (binding [estimate/*metadata-only?* true
                             logical/*fuse-outer-scans?* false
                             logical/*source-plans* plans]
                     (-> (create-plan-via-ir (read-basis db) clauses (rel/context-bound-vars ctx)
                                             (get-in plans ['$ :rules] (:rules ctx)) (in-card-seed qin)
                                             (:ordered-bindings? ctx))
                         (bind-relation-plan ctx))))]
       (async
        (let [ctx context
              _ (await (validate-lookup-inputs (:sources ctx) (::strict-inputs ctx) read-opts))
              where (:where query)
              where (if (and planned? (needs-slot-resolution? db where (:sources ctx)))
                      (await (resolve-scan-ids (:sources ctx) '$ where read-opts))
                      where)
              plans (when planned? (logical/planning-sources (:sources ctx) read-basis))
              plans (if (and planned? (seq (:plan-rule-scopes ctx)))
                      (await (resolve-rule-scans ctx plans read-opts)) plans)
              steps (when planned?
                      (within execute/prepare-async (within plan! where ctx plans) (:sources ctx)))
              execution (assoc ctx
                               ;; Lowering can encode a named call as a vector.
                               ;; Recover rule syntax before tracing its arguments.
                               ::rule-slots (fn [source-db clause]
                                              (let [call (seq clause)]
                                                (into {} (for [v (rest call)
                                                               :when (and (free-var? v)
                                                                          (contains? (ident-uses source-db ctx [call] v) :entity))]
                                                           [v :entity])))))
              _ (when observe
                  (observe (cond steps :planned
                                 disabled? :planner-disabled
                                 planned? :unsupported-plan
                                 :else :relational)))
              out (if steps
                    (await (execute/execute-plan-async steps execution db all-vars demand))
                    (await (async-reference execution (:where query))))
              result (within finish-planned-relation ctx out query qfind find-elements all-vars
                             result-arity nil order-spec offset limit false qreturnmaps)]
          (if (some #(instance? Pull %) find-elements) (with-fn-counts out (await result)) result))))))

#?(:cljs
   (defn- async-call? [sources clause kind]
     (let [[f source _ & attrs] (first clause)
           binding? (= 2 (count clause))
           forward? #(or (free-var? %) (forward-attribute? %))]
       (case kind
         :query (and binding? (some? source))
         (:pull :pull-many) (and binding? (contains? sources source) (<= 3 (count (first clause)) 4))
         :local (and (<= 1 (count clause) 2) (not-any? source? (rest (first clause))))
         :db-function (and binding? (contains? sources source)
                           (case f
                             get-else (and (= 2 (count attrs)) (forward? (first attrs)))
                             get-some (and (seq attrs) (every? forward? attrs))))
         :db-predicate (and (= 1 (count clause)) (contains? sources source) (= 1 (count attrs))
                            (or (keyword? (first attrs)) (free-var? (first attrs))))
         false))))

#?(:cljs
   (defn- validate-async-query!
     "Check the complete clause and rule trees before evaluating literal
      bindings or reading storage."
     [{:keys [where in]} context]
     (let [sources (if in (set (filter source? in)) #{'$})
           reference? (volatile! (empty? where))
           lookup-inputs (delay (entity-input-vars context #{}))
           visited (volatile! #{})
           supported? (fn supported? [implicit c]
                        (if-let [prefix (scope-prefix c)]
                          (let [body (drop prefix c)]
                            (and (seq body) (every? #(supported? implicit %) body)))
                          (let [src (when (source-prefixed-clause? c) (first c))
                                source (or src implicit '$)
                                body (if src (source-clause-body c) c)]
                            (when (and implicit src) (vreset! reference? true))
                            (cond
                              (and src (not (contains? sources src))) false
                              (and (vector? body) (not (analyze/data-pattern? body)))
                              (let [[f & args] (first body)
                                    kind (execute/call-kind f)]
                                (when (or src (#{:query :pull :pull-many} kind)) (vreset! reference? true))
                                (or (async-call? sources body kind)
                                    (and (fn? (get (:consts context) f))
                                         (not-any? source? args))))
                              (not (contains? sources source)) false
                              (and src (scope-prefix body))
                              (do (vreset! reference? true)
                                  (supported? source body))
                              (and (seq? body) (rule? context body))
                              (let [rule (first body) key [source rule]]
                                (when (some #(or (keyword? %) (coll? %)) (rest body))
                                  (vreset! reference? true))
                                (when (and (nil? implicit)
                                           (:mixed? (entity-input-plan (get (:sources context) source)
                                                                       context [body] #{}
                                                                       (filter @lookup-inputs (rest body)))))
                                  (vreset! reference? true))
                                (or (contains? @visited key)
                                    (do (vswap! visited conj key)
                                        (every? #(supported? source %)
                                                (mapcat rest (get (:rules context) rule))))))
                              :else
                              (and (analyze/data-pattern? body)
                                   (<= 1 (count body) 5)
                                   (let [a (second body)]
                                     (or (= 1 (count body)) (keyword? a) (symbol? a)
                                         (and (or (entid? a) (rel/lookup-ref-shape? a)) (vreset! reference? true)))))))))]
       (when-not (and (= (count sources) (count (filter source? (or in ['$]))))
                      (every? #(supported? nil %) where))
         (throw (ex-info "Unsupported asynchronous input or clause"
                         {:error :query/unsupported-async})))
       @reference?)))

(defn- raw-q* [{:keys [query args offset limit order-by stats? count-fns? settings cancel] :as query-map}
               realized-inputs]
  (let [t0 (when *profile?* #?(:clj (System/nanoTime) :cljs (* 1000 (.getTime (js/Date.)))))
        settings (merge default-settings settings)
        {:keys [qfind qwith qreturnmaps qin]} (memoized-parse-query query)
        t1 (when *profile?* #?(:clj (System/nanoTime) :cljs (* 1000 (.getTime (js/Date.)))))
        context-in (or realized-inputs
                       (-> (if stats?
                             (StatContext. [] {} built-in-rules {} [] settings cancel)
                             (Context. [] {} built-in-rules {} settings cancel))
                           (resolve-ins qin args (:where query))
                           (cond-> count-fns? (assoc :count-fns? true))))
        #?@(:cljs [reference? (when (::async? query-map)
                                (or (validate-async-query! query context-in)
                                    (seq (:consts context-in))
                                    (not-every? read-basis (vals (:sources context-in)))))])
        user-where (:where query)
        [bindings where] (if (or stats? #?@(:cljs [reference?]) (and limit (zero? limit)))
                           [nil user-where]
                           (split-literal-bindings user-where))
        context-in (reduce -resolve-clause context-in bindings)
        #?@(:cljs [context-in (cond-> context-in
                                (::async? query-map) (assoc ::scope (request-scope cancel)))])
        ;; Split components start with the same raw bindings. Each component
        ;; can choose its own slot normalization and keep the original values.
        carried-inputs (when (or realized-inputs (seq bindings)) context-in)
        query (assoc query :where where)
        t2 (when *profile?* #?(:clj (System/nanoTime) :cljs (* 1000 (.getTime (js/Date.)))))

        all-vars      (concat (dpi/find-vars qfind) (map :symbol qwith))
        find-elements (dpip/find-elements qfind)
        result-arity  (count find-elements)
        order-spec    (when (and order-by (instance? FindRel qfind))
                        (parse-order-by order-by find-elements))
        result-demand (unordered-result-demand order-spec offset limit)

        ;; Find the primary db for planning: $ if available, else first eligible source
        #?@(:cljs [eligible-source? (if (::async? query-map) read-basis planner-eligible-db?)])
        primary-db (let [sources (:sources context-in)]
                     (or (get sources '$)
                         (some (fn [[_k v]] (when (and (dbu/db? v) (#?(:clj planner-eligible-db? :cljs eligible-source?) v)) v))
                               sources)))
        multi-source? (> (count (:sources context-in)) 1)
        planner-eligible? (and (not *disable-planner*)
                               #?@(:cljs [(not reference?)])
                               (not stats?)
                          ;; A symbol passed as DATA (a :db.type/symbol value) is
                          ;; left to the reference engine. The planner writes
                          ;; input values into clauses when it rebinds a plan, and
                          ;; in a clause a symbol is a variable or a blank: `_x`
                          ;; as a value matched everything, `?q` became a
                          ;; variable.
                               (not (symbol-valued-input? args))
                               (not (and carried-inputs
                                         (literal-inputs-need-relational? context-in where)))
                               (some? primary-db)
                               (dbu/db? primary-db)
                               (#?(:clj planner-eligible-db? :cljs eligible-source?) primary-db))
        resolved (when planner-eligible?
                   (resolve-planner-inputs primary-db context-in query multi-source?))
        use-planner? (some? (:context resolved))
        relational-context context-in
        [context-in lookup-ref-reverse-map] (if use-planner?
                                              [(:context resolved) (:reverse-map resolved)]
                                              [context-in nil])
        ;; Before the const fold and before the Cartesian split, so the whole
        ;; query is judged once with the bindings the user supplied.
        ;; Memoized on [where bound-var-set]: the check either raises or
        ;; passes, and both are pure functions of form + binding shape.
        ;; Both engines, and before anything is folded: see `undeclared-scoped-inputs`.
        #?@(:cljs [strict-inputs (when (::async? query-map) (volatile! #{}))])
        _ (check-scalar-inputs! user-where qin args (:sources context-in) #?@(:cljs [strict-inputs]))
        _ (when use-planner?
            (let [bv (rel/context-bound-vars context-in)]
              (form-memo [::validated (:where query) bv]
                         #(do (validate-clause-bindings (:where query) bv) true))))]

    (cond
      #?@(:cljs
          [(::async? query-map)
           (cond
             (or stats? (not-every? #(or (read-basis %) (sequential? %) (set? %)) (vals (:sources context-in))))
             (throw (ex-info "Unsupported asynchronous query" {:error :query/unsupported-async}))
             (and limit (zero? limit))
             (async
              ;; LIMIT 0 skips execution, but scalar lookup validation is
              ;; part of input admission on both engines.
              (await (validate-lookup-inputs (:sources context-in) @strict-inputs (:read-opts (::scope context-in))))
              #{})
             :else
             (async-relation use-planner? primary-db (assoc context-in ::strict-inputs @strict-inputs) query qin qfind find-elements all-vars
                             result-arity order-spec offset limit qreturnmaps result-demand))])

      (and limit (zero? limit)) #{}

      :else
      ;; Cartesian-product detection: if the where-clauses split into
      ;; two-or-more components sharing no free vars, the executor's
      ;; assumption of a connected join graph is violated. Recursively
      ;; run each component as its own query and Cartesian-merge.
      ;;
      ;; The check is gated on the planner being eligible at all — when
      ;; we're heading for the legacy engine anyway, the existing
      ;; relation pipeline handles disjoint components correctly via
      ;; collapse-rels / -collect, so no special-casing needed.
      (if-let [split-result
               (when (and use-planner?
                          (not (:ordered-bindings? context-in))
                          (logical/planning-db primary-db)
                          (instance? FindRel qfind)
                          (not qreturnmaps)
                          (not (:with query))
                          (not-any? #(instance? Aggregate %) find-elements)
                          (not-any? #(instance? Pull %) find-elements))
                 (let [find-var-syms (mapv (fn [^Variable el] (.-symbol el))
                                           (:elements qfind))
                       ;; Only scalar :in bindings (stored in :consts) are
                       ;; constants. Collection / tuple bindings end up in
                       ;; :rels — those are JOIN dimensions across patterns,
                       ;; not constants. Excluding them would incorrectly
                       ;; treat e.g. `[?e ...]` as disconnecting two
                       ;; patterns that share ?e.
                       in-bound-vars (set (keys (:consts context-in)))
                       ;; …but a MULTI-COLUMN :in relation correlates its vars,
                       ;; so hand those var-sets over as connectivity edges.
                       in-rel-var-sets (into []
                                             (comp (map (comp set keys :attrs))
                                                   (filter #(> (count %) 1)))
                                             (:rels context-in))
                       {:keys [components post-filters]}
                       ;; Pure function of form + binding SHAPE — memoized:
                       ;; ran on every call before (12% of point-query CPU).
                       (form-memo [::components (QueryFormKey. (:where query) nil) in-bound-vars
                                   find-var-syms in-rel-var-sets]
                                  #(connected-components (:where query) in-bound-vars
                                                         find-var-syms in-rel-var-sets))]
                   (when (> (count components) 1)
                     ;; Recursively run each component as its own query.
                     ;; Sub-queries with one component will fall through to
                     ;; the existing dispatch below (no further split).
                     ;;
                     ;; Post-filter clauses may reference vars NOT in the
                     ;; user's :find — we extend each sub-query's :find
                     ;; with any post-filter vars it provides, so the
                     ;; merged wide tuples carry every value the
                     ;; post-filter evaluator needs. After filtering, we
                     ;; project back down to the user's find layout.
                     (let [where (vec (:where query))
                           post-filters (mapv where post-filters)
                           post-filter-vars (into #{}
                                                  (mapcat (comp :vars analyze/classify-clause))
                                                  post-filters)
                           extended-find
                           (mapv (fn [{:keys [vars find-vars]}]
                                   (let [pf-here (filter vars post-filter-vars)
                                         seen (into #{} find-vars)
                                         ef (vec (concat find-vars (remove seen pf-here)))]
                                     ;; A component that projects NO var is a pure
                                     ;; existence/liveness constraint (e.g. `[?e _ _]`
                                     ;; sharing no var with the rest of the query). Running
                                     ;; it with `:find []` returns #{} even when the
                                     ;; component is satisfiable, which would wrongly
                                     ;; collapse the whole cartesian-merge to #{}. Give it
                                     ;; one of its own free vars so the sub-query yields
                                     ;; ≥1 row iff the component matches; the extra var is
                                     ;; dropped by the final projection to the user's
                                     ;; find-vars.
                                     (if (and (empty? ef) (seq vars))
                                       [(first vars)]
                                       ef)))
                                 components)
                           component-inputs (some-> carried-inputs (dissoc :fn-counts))
                           sub-results
                           (mapv
                            (fn [{:keys [indices]} sub-find]
                              (let [sub-q (-> query
                                              (assoc :find sub-find)
                                              (assoc :where (mapv where indices)))
                                    sub-input (-> query-map
                                                  (assoc :query sub-q)
                                                  ;; offset/limit/order-by apply to
                                                  ;; the merged result only.
                                                  (dissoc :offset :limit :order-by)
                                                  ;; stats? applies to the top-level
                                                  ;; query only.
                                                  (dissoc :stats?))]
                                {:tuples (raw-q* sub-input component-inputs)
                                 :vars   sub-find}))
                            components extended-find)
                           wide-vars (vec (mapcat :vars sub-results))
                           merged    (cartesian-merge sub-results wide-vars)
                           ;; A scalar :in is a constant here whichever way it is
                           ;; bound: folded into :consts, or kept as a one-row
                           ;; relation. No component produces it, so a post-filter or
                           ;; a find var naming it reads its value from this map.
                           projection-context (or carried-inputs context-in)
                           input-consts
                           (if (seq (:rels projection-context))
                             (merge (#?(:clj (requiring-resolve
                                              'datahike.query.execute/singleton-rel-consts)
                                        :cljs execute/singleton-rel-consts)
                                     (:rels projection-context))
                                    (:consts projection-context))
                             (:consts projection-context))
                           filtered  (apply-post-filters merged wide-vars post-filters
                                                         input-consts)
                           ;; Project wide tuples back to the user's find-var order.
                           ;; A find var bound by a scalar :in is produced by NO
                           ;; component — the components are exactly the clause
                           ;; groups, and a const is why they came apart in the
                           ;; first place. Its value is the constant, not a tuple
                           ;; slot; indexing with the absent slot threw an NPE out
                           ;; of `nth`.
                           wide->find
                           (let [idx (into {} (map-indexed (fn [i v] [v i])) wide-vars)
                                 consts input-consts]
                             (mapv (fn [v]
                                     (if-let [i (get idx v)]
                                       [::slot i]
                                       (do (when-not (contains? consts v)
                                             (log/raise "Query for unknown vars: " [v]
                                                        {:error :query/where :vars [v]}))
                                           [::const (get consts v)])))
                                   find-var-syms))
                           projected (into #{}
                                           (map (fn [t]
                                                  (mapv (fn [[kind x]]
                                                          ;; `=`, not `identical?`: a cljs dev build does
                                                          ;; not guarantee that two occurrences of the same
                                                          ;; keyword LITERAL are one object, and comparing
                                                          ;; by identity there silently projected the slot
                                                          ;; INDEX instead of the tuple value.
                                                          (if (= ::slot kind) (nth t x) x))
                                                        wide->find)))
                                           filtered)]
                       (with-fn-counts
                         {:fn-counts (apply merge-with + (:fn-counts context-in)
                                            (map (comp :fn-counts meta :tuples) sub-results))}
                         (apply-result-transforms projected order-spec offset limit qreturnmaps))))))]
        (do
          (dhm/query-engine! :planner :cartesian)
          split-result)

        (if-let [[plan context-in]
                 (when-let [plan-db (when use-planner? (logical/planning-db primary-db))]
                   (let [[plan :as prepared] (plan-for-context plan-db primary-db (:where query) context-in qin)]
                     (when-not (:unsupported-op plan) prepared)))]
          (let [db primary-db
                ordered-bindings? (:ordered-bindings? context-in)]

          ;; Try paths in order of preference:
          ;; 1. Direct HashSet (non-aggregate simple queries)
            ;; Lookup-ref :in bindings were rewritten to eids in the rels
            ;; (resolve-entity-bindings); only the relation path knows to
            ;; project the ORIGINAL lookup-ref value back out via
            ;; lookup-ref-reverse-map. The direct paths would leak raw eids.
            (if-let [direct-result (when-not (or ordered-bindings? lookup-ref-reverse-map (:input-pattern-scan? context-in))
                                     (execute-planned-direct
                                      plan db qfind find-elements context-in query stats? qreturnmaps
                                      result-demand))]
              (let [result (apply-result-transforms direct-result order-spec offset limit qreturnmaps)]
                (dhm/query-engine! :planner :direct)
                #?(:clj
                   (when *profile?*
                     (let [t3 (System/nanoTime)]
                       (println (format "parse=%.3f resolve=%.3f direct=%.3f total=%.3f ms"
                                        (/ (- t1 t0) 1e6) (/ (- t2 t1) 1e6) (/ (- t3 t2) 1e6)
                                        (/ (- t3 t0) 1e6))))))
                result)

            ;; 2. Aggregate fast paths (ordered primary, secondary, or PSS scan)
              (let [ta (when *profile?* #?(:clj (System/nanoTime) :cljs 0))
                    has-aggs? (some #(instance? Aggregate %) find-elements)
                    ;; The aggregate fast paths read every grounding from the plan
                    ;; itself and take no input relation. A scalar :in kept as a
                    ;; one-row relation is rebound into the plan for them — the same
                    ;; per-call rebinding the prepared executor does; a collection
                    ;; input, an input that is also a find var, or a plan the
                    ;; rebinding cannot reach soundly, leaves the query to the
                    ;; relation path as before.
                    agg-plan (when (and (nil? resource/*max-intermediate-slots*)
                                        has-aggs?
                                        (not (some #(instance? Pull %) find-elements))
                                        (not lookup-ref-reverse-map)
                                        (not (:input-pattern-scan? context-in))
                                        (not ordered-bindings?))
                               (if (empty? (:rels context-in))
                                 plan
                                 (when-some [rc (not-empty
                                                 (#?(:clj (requiring-resolve
                                                           'datahike.query.execute/single-tuple-rel-consts)
                                                     :cljs execute/single-tuple-rel-consts)
                                                  (:rels context-in)))]
                                   ;; an input the query RETURNS must stay a column
                                   (when-not (some #(contains? rc %) all-vars)
                                     (#?(:clj (requiring-resolve
                                               'datahike.query.execute/bind-plan-consts)
                                         :cljs execute/bind-plan-consts)
                                      plan rc)))))
                    aggregate-fast-eligible? (some? agg-plan)
                    columnar-eligible? (and aggregate-fast-eligible?
                                            (instance? FindRel qfind)
                                            (not qwith))
                    tb (when *profile?* #?(:clj (System/nanoTime) :cljs 0))
                    ordered-result
                    (when aggregate-fast-eligible?
                      #?(:clj (when-not stats?
                                (ioa/execute
                                 agg-plan db find-elements qwith (:cancel context-in)))
                         :cljs nil))
                    columnar-result
                    (or ordered-result
                        (when columnar-eligible?
                          #?(:clj (or (try-secondary-index-aggregate db agg-plan find-elements)
                                      (try-columnar-aggregate agg-plan db find-elements context-in))
                             :cljs nil)))
                    tc (when *profile?* #?(:clj (System/nanoTime) :cljs 0))]
                (if columnar-result
                  (let [result (-post-process qfind columnar-result)
                        result (apply-result-transforms result order-spec offset limit qreturnmaps)]
                    (dhm/query-engine! :planner :aggregate)
                    #?(:clj
                       (when *profile?*
                         (let [t3 (System/nanoTime)]
                           (println (format "parse=%.3f resolve=%.3f plan=%.3f elig=%.3f agg-fast=%.3f post=%.3f total=%.3f ms"
                                            (/ (- t1 t0) 1e6) (/ (- t2 t1) 1e6) (/ (- ta t2) 1e6)
                                            (/ (- tb ta) 1e6) (/ (- tc tb) 1e6) (/ (- t3 tc) 1e6)
                                            (/ (- t3 t0) 1e6))))))
                    (with-fn-counts context-in result))

                ;; 3. Standard Relation path
                  (let [result (execute-planned-relation
                                plan db qfind find-elements context-in query all-vars
                                result-arity lookup-ref-reverse-map order-spec offset limit
                                stats? qreturnmaps)]
                    (dhm/query-engine! :planner :relation)
                    #?(:clj
                       (when *profile?*
                         (let [t3 (System/nanoTime)]
                           (println (format "parse=%.3f resolve=%.3f relation=%.3f total=%.3f ms"
                                            (/ (- t1 t0) 1e6) (/ (- t2 t1) 1e6) (/ (- t3 t2) 1e6)
                                            (/ (- t3 t0) 1e6))))))
                    result)))))

        ;; Legacy engine
          (let [result (execute-legacy relational-context query qfind find-elements all-vars result-arity
                                       order-spec offset limit stats? qreturnmaps)]
            (dhm/query-engine! :base :relation)
            #?(:clj
               (when *profile?*
                 (let [t3 (System/nanoTime)]
                   (println (format "parse=%.3f resolve=%.3f legacy=%.3f total=%.3f ms"
                                    (/ (- t1 t0) 1e6) (/ (- t2 t1) 1e6) (/ (- t3 t2) 1e6)
                                    (/ (- t3 t0) 1e6))))))
            result))))))

#?(:clj
   (defn- try-secondary-index-aggregate-fast
     "Fast-path: check if query is a simple aggregate that a secondary index can handle.
      Called before raw-q* to avoid the large method body's JIT deoptimization.
      Returns result or nil.
      Note: the nested when/when-let forms correctly propagate the result — each
      returns nil when its condition is false, or the body's last expression when true.
      The innermost when-let binds the result and returns (-post-process qfind result)."
     [{:keys [query args offset limit order-by stats?]}]
     (when (and (not *disable-planner*)
                (not stats?)
                (not order-by)
                (not offset)
                (not (and limit (pos? limit)))
                (= 1 (count args))
                (not-any? analyze/literal-function-binding? (:where query)))
       (let [db (first args)]
         (when (and (dbu/db? db) (instance? DB db)
                    (seq (:secondary-indices db)))
           (let [{:keys [qfind qwith qreturnmaps qin]} (memoized-parse-query query)]
             (when (and (instance? FindRel qfind)
                        (not qwith)
                        (not qreturnmaps)
                        (<= (count (:bindings qin)) 1))
               (let [find-elements (dpip/find-elements qfind)]
                 (when (and (some #(instance? Aggregate %) find-elements)
                            (not (some #(instance? Pull %) find-elements)))
                   (let [;; The ambient cell, not a hard-wired nil. This
                         ;; path runs BEFORE `raw-q*` for every aggregate
                         ;; query on a db with secondary indices, and it
                         ;; scans an attribute per uncovered filter --
                         ;; seconds to minutes on a large db, with
                         ;; nothing to interrupt it.
                         context-in (-> (Context. [] {} built-in-rules {}
                                                  (merge default-settings nil)
                                                  qcancel/*cancel*)
                                        (resolve-ins qin args (:where query)))
                         _ (qcancel/check!)
                         clauses (substitute-consts-with-lookup-refs db (:where query) (:consts context-in))
                         bound-vars (rel/context-bound-vars context-in)
                         plan (get-or-create-plan db clauses bound-vars nil
                                                  (form-memo [::in-cards qin] #(in-card-seed qin)) false)]
                     (when (and (nil? (:unsupported-op plan))
                                (empty? (:rels context-in))
                                (seq (:ops plan)))
                       (when-let [result (try-secondary-index-aggregate db plan find-elements)]
                         (dhm/query-engine! :secondary-index :aggregate)
                         (-post-process qfind result)))))))))))))

(defn- query-failed! [started cache-status sampled? error]
  (dhm/query! started cache-status :error sampled?)
  (throw error))

(defn- raw-q-unbounded [{:keys [query args stats? count-fns? offset limit order-by] :as query-map}]
  (let [sampled? (dhm/sample-query?)
        started (dhm/query-timer sampled?)
        recorded (fn [result-cache f]
                   (try
                     (let [result (f)]
                       (dhm/query! started result-cache :success sampled?)
                       result)
                     (catch #?(:clj Exception :cljs :default) e
                       (query-failed! started result-cache sampled? e))))
        uncached (fn []
                   (binding [dhm/*record-query-metrics?* sampled?]
                     #?(:clj (or (when-not resource/*max-intermediate-slots*
                                   (try-secondary-index-aggregate-fast query-map))
                                 (raw-q* query-map nil))
                        :cljs (raw-q* query-map nil))))]
    (if (or resource/*max-intermediate-slots*
            (not *query-result-cache?*)
            stats?
            count-fns?                         ;; counting needs re-execution; a cache hit wouldn't re-run the fn
            #?(:clj *profile?* :cljs false))
      (recorded :bypass uncached)
      ;; Try result cache
      (let [db (first args)
            ;; One database input only: the key names that one by its mark,
            ;; and propagation follows writes to it alone.
            cacheable? (and (dbu/db? db) (instance? DB db) (ddb/snapshot-id db)
                            (try (::result-cache? (memoized-parse-query query))
                                 (catch #?(:clj Exception :cljs :default) e
                                   (query-failed! started :miss sampled? e)))
                            (every? plain-input? (rest args)))]
        (if-not cacheable?
          (recorded :bypass uncached)
          (let [non-db-args (vec (rest args))
                cache-key (QueryFormKey. [query non-db-args offset limit order-by
                                          *disable-planner* qr/*symbol-resolver*] nil)
                entry (result-cache-get db cache-key)]
            (if entry
              (recorded :hit (fn [] (:result entry)))
              (recorded
               :miss
               (fn []
                 (let [result (uncached)
                       ;; BEFORE the put, because `:timeout` is not part
                       ;; of the cache key: a query that ran past its
                       ;; deadline, completed anyway and cached its result
                       ;; would leave that result in the LRU to be served,
                       ;; instantly and without an error, to the next
                       ;; caller -- from a query that had been REPORTED as
                       ;; timed out.
                       ;;
                       ;; Defence in depth, not a fix for an observed
                       ;; case. Every shape tried so far throws from
                       ;; inside `uncached` well before here: the
                       ;; per-datom check in `execute-pattern-scan`
                       ;; covers scan-dominated plans, and the in-loop
                       ;; checks added alongside this one cover the join,
                       ;; sort and projection phases that it does not.
                       ;; This closes the window for whatever neither
                       ;; reaches.
                       _ (qcancel/check!)
                       attr-deps  (canonical-attr-deps db (query-attr-deps db query non-db-args))]
                   (result-cache-put! db cache-key result attr-deps)
                   result))))))))))

#?(:cljs
   (defn- run-async-query
     "Fresh state on every invocation. A parked read can outlive the timer.
      Check elapsed time in CPU loops too, where a JS timer cannot run."
     [query-map]
     (fn [resolve reject]
       (let [ms (effective-query-timeout query-map)
             start (js/performance.now)
             deadline (elapsed-deadline ms start)
             cancel (combined-cancel [(:cancel query-map) deadline *query-cancel*])
             done? (volatile! false)
             timer (volatile! nil)
             finish (fn [f value]
                      (when-not @done?
                        (vreset! done? true)
                        (when @timer (js/clearTimeout @timer))
                        (pa/invoke-continuation f value)))
             fail #(finish reject %)
             succeed (fn [result]
                       (check-cancel! cancel)
                       (finish resolve result))]
         (try
           (check-cancel! cancel)
           (when ms
             ;; JS timers have a signed 32-bit delay and may fire early.
             (letfn [(arm! []
                       (if-let [reason @deadline]
                         (fail (ex-info "query timed out" reason))
                         (let [left (- ms (- (js/performance.now) start))]
                           (vreset! timer (js/setTimeout arm! (min 2147483647 (max 1 left)))))))]
               (arm!)))
           (let [expr (binding [*query-cancel* cancel qcancel/*cancel* cancel]
                        (raw-q* (assoc query-map :cancel cancel) nil))]
             (check-cancel! cancel)
             (expr succeed fail))
           (catch :default e (fail e)))))))

(defn raw-q [query-map]
  (cond
    #?@(:cljs [(::async? query-map) (run-async-query query-map)])
    (or *query-cancel* *query-timeout-ms*
          ;; BOTH spellings. `:timeout` was read only from inside the
          ;; query, so `{:query '[…] :args [db] :timeout 3000}` never
          ;; entered the timeout path -- no deadline, no error, and a
          ;; runaway query. Every other option here works in either
          ;; place (see `extra-ks`), and this one now does too.
        (some? (:timeout query-map))
        (some? (:timeout (:query query-map)))
          ;; …and a caller's own `:cancel` cell, which had the same
          ;; problem for the same reason: setting it did nothing unless
          ;; a timeout happened to be set too, because this is what
          ;; binds the cell the query actually reads.
          ;; `some?`, not `contains?`. pg-datahike passes `:cancel` on
          ;; every query and it is nil outside a live connection, so
          ;; `contains?` sent every such query down the timeout path for
          ;; a cell that can never fire: +2.3us, +30% on a cached point
          ;; query. `combined-cancel` drops nil cells anyway, so there
          ;; was nothing to gain.
        (some? (:cancel query-map))
        (some? (:cancel (:query query-map))))
    (run-with-query-timeout query-map raw-q-unbounded)
    :else (raw-q-unbounded query-map)))

;; ---------------------------------------------------------------------------
;; Register legacy functions for CLJS execute.cljc (breaks circular dep)
;; In CLJ, execute.cljc requires datahike.query directly.
;; In CLJS, execute.cljc uses rel/get-legacy-fn to access these.
(rel/register-legacy-fns!
 {:solve-rule         solve-rule
  :filter-by-pred     filter-by-pred
  :bind-by-fn         bind-by-fn
  :lookup-batch-search lookup-batch-search
  :lookup-pattern-coll lookup-pattern-coll})
