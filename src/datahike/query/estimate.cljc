(ns datahike.query.estimate
  "Cardinality estimation for the query planner.
   Uses PSS count-slice for O(log n) cardinality estimates per pattern."
  (:require
   [datahike.constants :refer [e0 tx0 emax txmax]]
   [datahike.datom :as datom :refer [datom]]
   [datahike.db.interface :as dbi]
   [datahike.db.utils :as dbu]
   [datahike.index.interface :as di]
   [datahike.query.analyze :as analyze]
   [replikativ.logging :as log]))

#?(:clj (set! *warn-on-reflection* true))

;; ---------------------------------------------------------------------------
;; Comparators for count-slice

(defn cmp-entity-only
  "Compare datoms by entity field only."
  [^datahike.datom.Datom d1 ^datahike.datom.Datom d2]
  (compare (.-e d1) (.-e d2)))

(defn cmp-attr-only
  "Compare datoms by attribute field only."
  [^datahike.datom.Datom d1 ^datahike.datom.Datom d2]
  (datom/cmp-attr-quick (.-a d1) (.-a d2)))

(def ^:private ^:const sample-size 64)

(def ^:private heuristic-warned? (atom false))

(def ^:dynamic *record-count*
  "Bound during plan creation to record the index counts used by the estimator."
  nil)

#?(:cljs
   (def ^:dynamic *metadata-only?*
     "During synchronous lowering for a suspendable read, even a counted
      index can have a cold root. Never open it for planning statistics."
     false))

(defn- slice-count
  ([db index from to cmp] (slice-count db index from to cmp true))
  ([db index from to cmp track?]
   (let [n (di/-count-slice (get db index) from to cmp)]
     (when (and track? *record-count*) (*record-count* db [index from to cmp] n))
     n)))

(defn- total-count [db]
  (let [n (if #?(:cljs *metadata-only?* :clj false)
            di/unknown-count-estimate
            (di/estimated-count (:index (dbi/-config db)) (:eavt db)))]
    (when *record-count* (*record-count* db [:eavt] n))
    n))

;; ---------------------------------------------------------------------------
;; Heuristic fallback estimation (no subtree counts available)

(defn- estimate-pattern-heuristic
  "Heuristic cardinality estimation for indices without precomputed subtree counts.
   Uses total datom count (O(1)) divided by pattern-specific factors.
   Rough but gives differential estimates so the planner can still order joins."
  [db pattern-info schema-info]
  (when-not (or #?(:cljs *metadata-only?* :clj false) @heuristic-warned?)
    (reset! heuristic-warned? true)
    (log/info :datahike/estimate-heuristic-fallback
              "An index root has no element count (#1108); planning from heuristics. For a persistent-set database, (datahike.index.recount/recount! conn) stores the counts."))
  (let [{:keys [e a v]} pattern-info
        ground? (fn [x] (and (some? x) (not (symbol? x))))
        e-ground? (ground? e)
        a-ground? (ground? a)
        v-ground? (ground? v)
        ;; O(1) only where the index knows its count. A root that lost it
        ;; (#1108) answers `-count` by reading every child of every branch
        ;; that lost it too -- minutes on a remote store, paid by the first
        ;; query that got here. The factors below only need a common scale to
        ;; order joins by, so a fixed one serves.
        total (max 1 (total-count db))]
    (cond
      ;; [e a ?v] — single datom for card-one, small fan-out for card-many
      (and e-ground? a-ground? (not v-ground?))
      (if (:card-one? schema-info) 1 5)

      ;; [e a v] — exact point
      (and e-ground? a-ground? v-ground?)
      1

      ;; [?e a v] — ~1% of attribute datoms
      (and (not e-ground?) a-ground? v-ground?)
      (max 1 (quot total 1000))

      ;; [?e a ?v] — assume ~20 attributes, so attribute has ~1/20 of total
      (and (not e-ground?) a-ground? (not v-ground?))
      (max 1 (quot total 20))

      ;; [e ?a ?v] — typical entity width
      (and e-ground? (not a-ground?) (not v-ground?))
      20

      ;; [?e ?a ?v] — full scan
      :else
      total)))

;; ---------------------------------------------------------------------------
;; Pattern cardinality estimation

(defn- estimate-pattern-counted
  "Estimate cardinality using O(log n) count-slice on indices with subtree counts."
  [db pattern-info schema-info]
  (let [{:keys [e a v tx]} pattern-info
        ground? (fn [x] (and (some? x) (not (symbol? x))))
        e-ground? (ground? e)
        a-ground? (ground? a)
        v-ground? (ground? v)
        ;; `:allow-missing`, not `:no-match`, and the difference matters HERE
        ;; rather than in the search: this namespace compares the attribute with
        ;; `cmp-attr-only` -> `datom/cmp-attr-quick`, which is `.compareTo` and
        ;; casts. An unresolved KEYWORD against stored Long attributes throws
        ;; ClassCastException there, where a search would simply have found
        ;; nothing. So the estimator answers the question directly: an attribute
        ;; this database has never installed has ZERO datoms, and that needs no
        ;; index access at all.
        resolved-a (when a-ground?
                     (if (and (:attribute-refs? (dbi/-config db)) (keyword? a))
                       (dbi/ref-for db a :allow-missing)
                       a))
        unknown-attr? (and a-ground? (nil? resolved-a))]
    (cond
      ;; nothing carries an attribute that was never installed
      unknown-attr? 0

;; [e a ?v] — single datom for card-one, count EA range for card-many
      (and e-ground? a-ground? (not v-ground?))
      (if (:card-one? schema-info)
        1
        (slice-count db :eavt
                     (datom (long e) resolved-a nil tx0)
                     (datom (long e) resolved-a nil txmax)
                     (datom/index-type->cmp-replace :eavt)))

      ;; [e a v] — exact point, 0 or 1
      (and e-ground? a-ground? v-ground?)
      1

      ;; [?e a v] — count on AVET if indexed, otherwise sample from AEVT
      (and (not e-ground?) a-ground? v-ground?)
      (if (:indexed? schema-info)
        (slice-count db :avet
                     (datom e0 resolved-a v tx0)
                     (datom emax resolved-a v txmax)
                     datom/cmp-datoms-av-only
                     (not (:unique? schema-info)))
        ;; Without AVET, sample datoms from the attribute slice to estimate
        ;; what fraction have this value. More accurate than fixed 10% heuristic.
        (let [attr-count (slice-count db :aevt
                                      (datom e0 resolved-a nil tx0)
                                      (datom emax resolved-a nil txmax)
                                      cmp-attr-only)]
          (if (<= attr-count sample-size)
            ;; Small enough to count exactly via sampling the whole slice
            (let [datoms (di/-slice (:aevt db)
                                    (datom e0 resolved-a nil tx0)
                                    (datom emax resolved-a nil txmax) :aevt)
                  matching (count (filter #(= (.-v ^datahike.datom.Datom %) v) datoms))]
              (max 1 matching))
            ;; Sample first N datoms and extrapolate
            (let [datoms (into [] (take sample-size)
                               (di/-slice (:aevt db)
                                          (datom e0 resolved-a nil tx0)
                                          (datom emax resolved-a nil txmax) :aevt))
                  n-sampled (count datoms)]
              (if (zero? n-sampled)
                (max 1 (quot attr-count 10))
                (let [matching (count (filter #(= (.-v ^datahike.datom.Datom %) v) datoms))
                      rate (/ (double matching) n-sampled)]
                  (max 1 (long (* attr-count (max 0.01 rate))))))))))

      ;; [?e a ?v] — all datoms for attribute
      (and (not e-ground?) a-ground? (not v-ground?))
      (slice-count db :aevt
                   (datom e0 resolved-a nil tx0)
                   (datom emax resolved-a nil txmax)
                   cmp-attr-only)

      ;; [e ?a ?v] — all datoms for entity
      (and e-ground? (not a-ground?) (not v-ground?))
      (slice-count db :eavt
                   (datom (long e) nil nil tx0)
                   (datom (long e) nil nil txmax)
                   cmp-entity-only)

      ;; [?e ?a ?v] — full scan (worst case)
      :else
      (total-count db))))

(defn counted-indices?
  "Do all of `db`'s current indices know their counts? The counted estimator picks
   the index by pattern shape, so one counted index says nothing about the next:
   `(count db)` gives EAVT its count and leaves AEVT and AVET as they were, and a
   `-count-slice` over an uncounted one reads its way down (#1108)."
  [db]
  (and #?@(:cljs [(not *metadata-only?*)])
       (di/-has-subtree-counts? (:eavt db))
       (di/-has-subtree-counts? (:aevt db))
       (or (nil? (:avet db)) (di/-has-subtree-counts? (:avet db)))))

(defn counts-current?
  "Compare the inexpensive counts behind a plan with the current snapshot.
   Allow small fluctuations while detecting accumulated growth or shrinkage
   against the original observations."
  [db counted? observations]
  (and (= counted? (counted-indices? db))
       (every? (fn [[[index from to cmp] previous]]
                 (let [current (if from
                                 (di/-count-slice (get db index) from to cmp)
                                 (di/estimated-count (:index (dbi/-config db)) (:eavt db)))
                       lo (min previous current)
                       hi (max previous current)]
                   (< hi (max 16 (* 4.0 lo)))))
               observations)))

(defn estimate-pattern
  "Estimate the cardinality (number of matching datoms) for a pattern clause.
   Uses count-slice on the appropriate index with partial comparators when
   subtree counts are available, otherwise falls back to O(1) heuristics.
   Returns a long estimate, or nil if estimation is not possible."
  [db pattern-info schema-info]
  (if (counted-indices? db)
    (estimate-pattern-counted db pattern-info schema-info)
    (estimate-pattern-heuristic db pattern-info schema-info)))

;; ---------------------------------------------------------------------------
;; Distinct-value sampling for fan-out estimation
;;
;; When a pattern's value position is a free var that's bound from upstream,
;; the effective per-call cardinality is the AVERAGE matches per value, not
;; the total attribute count. We approximate this as
;;     attr-total-count / distinct-value-count
;; sampling distinct values from the AVET / AEVT slice.

(defn- sample-distinct-v-count
  "Estimate the number of distinct values for a ground attribute.
   For unique attrs, returns attr-count (1:1). For others, samples up to
   `sample-size` datoms from AVET (preferred) or AEVT and counts distinct vals,
   extrapolating against the total slice count.
   Returns a positive long, or nil if estimation isn't possible."
  [db pattern-info schema-info]
  (let [{:keys [a]} pattern-info
        ground? (fn [x] (and (some? x) (not (symbol? x))))]
    ;; Only where the index roots know their counts, the same test
    ;; `estimate-pattern` uses. `-count-slice` over an attribute counts every
    ;; fully covered branch that lost its count by reading its children (#1108),
    ;; and in the heuristic regime that is most of them; the caller has a
    ;; fallback for nil.
    (when (and (ground? a) (counted-indices? db))
      (let [;; see `estimate-pattern-counted` on why this is `:allow-missing`
            resolved-a (if (and (:attribute-refs? (dbi/-config db)) (keyword? a))
                         (dbi/ref-for db a :allow-missing)
                         a)
            attr-count (when (some? resolved-a)
                         (slice-count db :aevt
                                      (datom e0 resolved-a nil tx0)
                                      (datom emax resolved-a nil txmax)
                                      cmp-attr-only))]
        (cond
          ;; an attribute that was never installed selects nothing; 1 is this
          ;; function's own floor for an empty slice, so it is the same answer
          (nil? attr-count) 1
          (zero? attr-count) 1
          (:unique? schema-info) attr-count
          :else
          (let [;; Prefer AVET (already sorted by value) — distinct values appear in runs
                index-key (if (:indexed? schema-info) :avet :aevt)
                index (get db index-key)]
            (if (or (not index) (<= attr-count sample-size))
              ;; Small enough to count exactly via the full slice
              (let [datoms (di/-slice (or index (:aevt db))
                                      (datom e0 resolved-a nil tx0)
                                      (datom emax resolved-a nil txmax)
                                      (or index-key :aevt))]
                (max 1 (count (into #{} (map (fn [^datahike.datom.Datom d] (.-v d))) datoms))))
              ;; Sample first N datoms; count distinct, extrapolate.
              (let [datoms (into [] (take sample-size)
                                 (di/-slice index
                                            (datom e0 resolved-a nil tx0)
                                            (datom emax resolved-a nil txmax)
                                            index-key))
                    n-sampled (count datoms)
                    n-distinct (count (into #{} (map (fn [^datahike.datom.Datom d] (.-v d))) datoms))]
                (if (zero? n-sampled)
                  attr-count
                  (max 1 (long (* attr-count
                                  (/ (double n-distinct) (double n-sampled))))))))))))))

;; ---------------------------------------------------------------------------
;; Bound-aware pattern cardinality estimation
;;
;; A free-var position whose var is bound from upstream context is effectively
;; a probe constraint, not a free position: at execution time the lookup is
;; per-bound-value, not a full attribute scan. The CARDINALITY OF THE BOUND VAR
;; is the deciding factor:
;;   - Bound var with N values × per-value fan-out = effective scan size
;;   - Free var → attr-total-count (the existing estimator's answer)
;;
;; `bound-var-cards` is a {var-symbol → cardinality-upper-bound} map. Vars not
;; in the map are treated as free.

(defn estimate-pattern-with-bindings
  "Estimate cardinality for a pattern clause, factoring in upstream-bound
   free variables. `bound-var-cards` maps each bound var symbol to its known
   cardinality upper bound (output rel size of the producing op). Vars not in
   the map are treated as free (pre-existing behavior).

   Semantics:
     - Both e and v positions bound (or one bound + the other ground):
         min(bound-card, base) — at most this many matches across all probes.
     - Only e bound (free or ground v):
         For card-one: e-card (each entity has at most 1 match for this attr).
         For card-many: e-card × (attr-total / entities) approximation.
     - Only v bound (free e), attr indexed:
         v-card × (attr-total / distinct-v) — per-value fan-out from AVET.
     - Only v bound, attr not indexed: v-card × small-factor (capped by base).
     - Neither bound: existing estimate-pattern result.

   When `bound-var-cards` is empty, returns the same value as the 3-arity
   `estimate-pattern`. Defensive: if a caller still passes a plain set
   instead of a map (legacy interface), entries are treated as bound with
   unknown cardinality — fall back to 3-arity behavior for those vars."
  ([db pattern-info schema-info bound-var-cards]
   (estimate-pattern-with-bindings
    db pattern-info schema-info bound-var-cards
    (estimate-pattern db pattern-info schema-info)))
  ([db pattern-info schema-info bound-var-cards base]
   ;; `base` is the unconstrained estimate; callers in a hot loop (the group DP)
   ;; precompute it once per pattern to avoid re-sampling the index per probe.
   (let [;; Tolerate both map (var → card) and set (legacy) forms.
         card-of (fn [m k]
                   (when (contains? m k)
                     (let [v (get m k)]
                       (when (number? v) (long v)))))]
     (if (or (empty? bound-var-cards) (nil? base))
       base
       (let [{:keys [e v]} pattern-info
             free-var? analyze/free-var?
             e-card (when (free-var? e) (card-of bound-var-cards e))
             v-card (when (free-var? v) (card-of bound-var-cards v))]
         (cond
           ;; No bound free vars in this pattern — base estimate stands.
           (and (nil? e-card) (nil? v-card))
           base

           ;; Both bound — point lookup; matches ≤ min(both cards, base).
           (and e-card v-card)
           (max 1 (long (min e-card v-card (or base 1))))

           ;; Entity bound: per-entity probes.
           e-card
           (if (:card-one? schema-info)
             ;; Each bound entity contributes at most 1 datom for this attr.
             (max 1 (long (min e-card base)))
             ;; Cardinality-many: rough per-entity fan-out.
             (let [entities (max 1 (long (dbi/-entity-count db)))
                   fan-out (max 1 (long (/ base entities)))]
               (max 1 (long (min base (* e-card fan-out))))))

           ;; Value bound: per-value probes via AVET (or non-indexed fallback).
           v-card
           (if (:indexed? schema-info)
             (let [distinct-v (or (sample-distinct-v-count db pattern-info schema-info)
                                  (max 1 (long (/ base 10))))
                   per-v (max 1 (long (/ base (max 1 distinct-v))))]
               (max 1 (long (min base (* v-card per-v)))))
             ;; Non-indexed attr: lacking AVET, use a softer reduction.
             ;; The existing legacy/temporal path will scan AEVT, so we still
             ;; pay attribute-count cost; cap at attr-count to avoid false
             ;; over-estimates of selectivity.
             (max 1 (long (min base (* v-card 10)))))))))))

(defn estimate-predicate-selectivity-heuristic
  "Heuristic selectivity estimate for a predicate operator.
   Used as fallback when sampling is not possible."
  [op]
  (case op
    (= ==) 0.1
    (not= !=) 0.9
    (> < >= <=) 0.33
    0.5))

(defn- sample-index-selectivity
  "Sample datoms from the index and apply the predicate to estimate
   actual selectivity. Returns a double in (0.01, 1.0].

   Uses prefix sampling: takes the first N datoms from the index slice.

   Parameters:
   - db: the database
   - scan-op: the pattern-scan op that provides the values
   - pred-op: symbol of the comparison operator (e.g. '> '< '>=)
   - pred-var: the variable in the pattern that the predicate filters
   - const-val: the constant value the predicate compares against

   Falls back to heuristic if sampling fails or yields no datoms."
  [db scan-op pred-op pred-var const-val]
  (try
    (let [clause (:clause scan-op)
          ;; Determine which datom field pred-var maps to in the scan clause
          var-field (some (fn [[i sym]]
                            (when (= sym pred-var) i))
                          (map-indexed vector clause))
          _ (when-not var-field
              (throw (ex-info "predicate var not found in scan clause"
                              {:pred-var pred-var :clause clause})))
          a-val (nth clause 1)
          resolved-a (if (and a-val (not (symbol? a-val)))
                       (if (:attribute-refs? (dbi/-config db))
                         (if (keyword? a-val)
                           ;; see `estimate-pattern-counted`; nil flows on as
                           ;; "no attribute to sample", which the callers below
                           ;; already handle as an absent estimate
                           (dbi/ref-for db a-val :allow-missing)
                           a-val) ;; already numeric, don't re-resolve
                         a-val)
                       nil)
          ;; Use AEVT for attribute-scoped sampling (ordered by entity)
          index-key (or (:index scan-op) :aevt)
          index (get db index-key)
          _ (when-not index
              (throw (ex-info "index not available for selectivity sampling"
                              {:index-key index-key})))
          ;; Build from/to datoms
          from-d (case index-key
                   :eavt (datom e0 nil nil tx0)
                   :aevt (if resolved-a
                           (datom e0 resolved-a nil tx0)
                           (datom e0 nil nil tx0))
                   :avet (if resolved-a
                           (datom e0 resolved-a nil tx0)
                           (datom e0 nil nil tx0)))
          to-d (case index-key
                 :eavt (datom emax nil nil txmax)
                 :aevt (if resolved-a
                         (datom emax resolved-a nil txmax)
                         (datom emax nil nil txmax))
                 :avet (if resolved-a
                         (datom emax resolved-a nil txmax)
                         (datom emax nil nil txmax)))
          index-type (case index-key :eavt :eavt :aevt :aevt :avet :avet :eavt)
          ;; Sample first N datoms from the slice. For randomly distributed
          ;; attribute values this gives representative selectivity estimates.
          ;; Cost: ~64 datom reads = ~3µs (negligible vs execution).
          datoms (into [] (take sample-size) (di/-slice index from-d to-d index-type))
          n-sampled (count datoms)]
      (if (zero? n-sampled)
        (estimate-predicate-selectivity-heuristic pred-op)
        (let [;; Extract the value from each datom based on var-field position
              extract-fn (case (int var-field)
                           0 (fn [^datahike.datom.Datom d] (.-e d))
                           1 (fn [^datahike.datom.Datom d] (.-a d))
                           2 (fn [^datahike.datom.Datom d] (.-v d))
                           3 (fn [^datahike.datom.Datom d] (.-tx d)))
              ;; Resolve the comparison fn
              cmp-fn (case pred-op
                       >  #(> (compare %1 %2) 0)
                       <  #(< (compare %1 %2) 0)
                       >= #(>= (compare %1 %2) 0)
                       <= #(<= (compare %1 %2) 0)
                       =  #(= %1 %2)
                       == #(== %1 %2)
                       not= #(not= %1 %2)
                       nil)
              _ (when-not cmp-fn
                  (throw (ex-info "unsupported predicate operator for sampling"
                                  {:pred-op pred-op
                                   :supported '(> < >= <= = == not=)})))
              passing (count (filter (fn [d]
                                       (let [v (extract-fn d)]
                                         (try (cmp-fn v const-val)
                                              (catch #?(:clj Exception :cljs :default) e
                                                (log/debug :datahike/selectivity-sample-failed "selectivity sample comparison failed"
                                                           {:value v :const const-val :error #?(:clj (.getMessage ^Exception e) :cljs (str e))})
                                                false))))
                                     datoms))
              rate (/ (double passing) n-sampled)]
          (min 1.0 (max 0.01 rate)))))
    (catch #?(:clj Exception :cljs :default) e
      (log/debug :datahike/selectivity-heuristic "predicate selectivity sampling failed, using heuristic"
                 {:pred-op pred-op :error #?(:clj (.getMessage ^Exception e) :cljs (str e))})
      (estimate-predicate-selectivity-heuristic pred-op))))

(defn sample-predicate-selectivity [db scan-op pred-op pred-var const-val]
  (if #?(:cljs *metadata-only?* :clj false)
    (estimate-predicate-selectivity-heuristic pred-op)
    (sample-index-selectivity db scan-op pred-op pred-var const-val)))

(defn estimate-range
  "How many datoms of the indexed attribute `a`, as it is stored, have a value from
   `from` to `to`, nil for no limit. `n` have the attribute."
  [db a from to n]
  (if (and #?(:cljs (not *metadata-only?*) :clj true) (di/-has-subtree-counts? (:avet db)))
    (slice-count db :avet (datom e0 a from tx0) (datom emax a to txmax)
                 (fn [^datahike.datom.Datom x ^datahike.datom.Datom y]
                   (let [c (cmp-attr-only x y) v (.-v x) w (.-v y)]
                     (if (and (zero? c) (some? v) (some? w)) (datom/compare-value v w) c))))
    (max 1 (quot n 3))))

(defn estimate-pushdown-range
  "Estimate cardinality after applying pushdown predicates to a pattern.
   Uses sampled predicate selectivity when db and scan-op are provided,
   falls back to heuristic otherwise."
  ([base-estimate pushdown-preds]
   (reduce (fn [est pred]
             (long (* est (estimate-predicate-selectivity-heuristic (:op pred)))))
           base-estimate
           pushdown-preds))
  ([base-estimate pushdown-preds db scan-op]
   (reduce (fn [est pred]
             (let [sel (if (and db scan-op (:var pred) (:const-val pred)
                                (not (symbol? (:const-val pred))))
                         (sample-predicate-selectivity db scan-op (:op pred)
                                                       (:var pred) (:const-val pred))
                         (estimate-predicate-selectivity-heuristic (:op pred)))]
               (long (* est sel))))
           base-estimate
           pushdown-preds)))

;; ---------------------------------------------------------------------------
;; Conditional pass-rate estimation for merge ordering

(defn estimate-conditional-pass-rate
  "P(entity passes merge | entity from scan). Returns double in (0.001, 1.0].
   merge-count = estimated cardinality for the merge pattern.
   total-entities = total entity count in the DB."
  [merge-card total-entities]
  (let [total (max 1 (long total-entities))
        rate (/ (double merge-card) total)]
    (min 1.0 (max 0.001 rate))))

(defn estimate-total-entities
  "Estimate total distinct entities in the database.
   NOTE: counts total datoms, not distinct entities. This overestimates
   for entities with many attributes but is acceptable for merge ordering."
  [db]
  (if #?(:cljs *metadata-only?* :clj false)
    di/unknown-count-estimate
    (max 1 (di/estimated-count (:index (dbi/-config db)) (:eavt db)))))
