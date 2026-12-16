(ns datahike.bitemporal.predicate
  "Valid-time predicate factories — the semantically-correct read-side
   filter for `d/valid-at` / `d/valid-between` / `d/valid-during`.

   Lifted out of `datahike.api.impl` to a leaf namespace so vt-aware
   secondary indices (`datahike.index.secondary` and downstream impls
   like stratum) can require this directly without creating a cycle
   back through the heavyweight `api.impl` → `query` → `writing` chain.

   The factories return per-call predicate closures with their own
   per-predicate memoisation caches; see
   `datahike.bitemporal.platform/mutable-map` for the JVM/CLJS caching
   story and `mk-vt-pred`'s docstring for the supersession algorithm."
  (:require [datahike.db.interface :as dbi]
            [datahike.bitemporal.platform :as bp]
            [datahike.datom :refer [datom-tx]]
            [is.simm.partial-cps.async :as pa #?@(:cljs [:refer-macros [async+sync]]
                                                  :clj [:refer [async+sync]])]))

(defn- vt-meta-attrs
  "On an attribute-refs DB the schema attrs are stored as ref-eids;
   resolve them up-front so the predicate's inner loop compares ints,
   not keywords."
  [db]
  (if (:attribute-refs? (dbi/-config db))
    {:vf (dbi/-ref-for db :db.valid/from)
     :vt (dbi/-ref-for db :db.valid/to)}
    {:vf :db.valid/from
     :vt :db.valid/to}))

(defn- tx-matches?
  "Cache the window decision only after the metadata read succeeds."
  [db tx match? cache opts]
  (async+sync #?(:clj true :cljs (nil? opts))
              (if-some [hit (bp/mget cache tx)]
                hit
                (let [{:keys [vf vt]} (vt-meta-attrs db)
                      rows (pa/await (dbi/datoms db :eavt [tx] #?@(:cljs [opts])))
                      value (fn [a] (some (fn [^datahike.datom.Datom d]
                                            (when (= a (.-a d)) (.-v d))) rows))
                      ok? (match? (value vf) (value vt))]
                  (bp/mput! cache tx ok?)
                  ok?))))

(defn- winner-tx
  "Greatest visible transaction covering the point for this exact EAV.
   Use the captured source so a transaction-time bound is respected."
  [db ^datahike.datom.Datom d match? windows winners opts]
  (async+sync #?(:clj true :cljs (nil? opts))
              (let [key [(.-e d) (.-a d) (.-v d)]]
                (if-some [hit (bp/mget winners key)]
                  hit
                  (let [rows (pa/await (dbi/datoms db :eavt key #?@(:cljs [opts])))
                        winner (loop [xs (seq rows) best nil]
                                 (if-let [row (first xs)]
                                   (let [tx (datom-tx row)]
                                     (recur (next xs)
                                            (if (and (or (nil? best) (> tx best))
                                                     (pa/await (tx-matches? db tx match? windows opts)))
                                              tx best)))
                                   best))]
                    (bp/mput! winners key (or winner ::miss))
                    winner)))))

(defn- window-predicate [match? point?]
  (let [windows (bp/mutable-map)
        winners (when point? (bp/mutable-map))
        test-row (fn [db d opts]
                   (async+sync #?(:clj true :cljs (nil? opts))
                               (let [tx (datom-tx d)]
                                 (and (pa/await (tx-matches? db tx match? windows opts))
                                      ;; A current scan already yielded the only live EAV.
                                      ;; The outer scan decides this, including nested history.
                                      (or (nil? winners)
                                          #?@(:cljs [(::dbi/current-only? opts)])
                                          (= tx (pa/await (winner-tx db d match? windows winners opts))))))))
        pred (fn [db d] (test-row db d nil))]
    #?(:clj pred :cljs (with-meta pred {::dbi/async-pred test-row}))))

(defn mk-vt-pred
  "Build a `d/filter` predicate `(fn [db datom])` implementing
   supersession-aware valid-time filtering at point `at`. Algorithm
   implements bitemporal supersession at read time:

     for each datom D = (e, a, v, tx, op):
       1. require tx's vt-window covers `at`;
       2. among ALL historical datoms about (e, a, v), find the one
          whose tx is the greatest AND whose tx-vt covers `at` — the
          'winner';
       3. admit D iff D is the winner.

   On current-view (no history) the (e, a, v) scan returns the single
   live datom; the algorithm degrades to today's single-axis
   filter. On `(d/history db)` it gives back-correction-correct
   semantics: a later tx with overlapping vt supersedes an earlier
   one at the relevant vt-points.

   Two caches:
     * `cover-cache` (tx-id → Boolean): one EAVT seek per unique tx.
     * `winner-cache` ([e a v] → tx): one EAVT seek per unique fact.

   The fast path for high-throughput vt queries is the
   `:datahike/valid-at` meta marker → `IValidTimeAware/-search-at-vt`
   on a vt-aware secondary index (e.g. stratum), which precomputes
   the polygon at write time. This predicate is the
   semantically-correct fallback for paths that don't route through
   a secondary."
  [at]
  (window-predicate (fn [vf vt]
                      (and (or (nil? vf) (not (bp/date-after? vf at)))
                           (or (nil? vt) (bp/date-after? vt at))))
                    true))

(defn mk-vt-overlap-pred
  "Pred that admits a datom iff its tx's vt-window *overlaps*
   `[from, to)`. Open-ended `vt = nil` is treated as `+∞`; missing
   `vf` is `-∞`. The overlap condition is `(vf < to) AND (vt > from)`."
  [from to]
  (window-predicate (fn [vf vt]
                      (and (or (nil? vf) (bp/date-before? vf to))
                           (or (nil? vt) (bp/date-after? vt from))))
                    false))

(defn mk-vt-during-pred
  "Pred that admits a datom iff its tx's vt-window is *fully
   contained* in `[from, to)`. Strict containment: missing `vf` or
   `vt` fail (an unbounded interval can't be fully contained in a
   bounded one)."
  [from to]
  (window-predicate (fn [vf vt]
                      (and (some? vf) (some? vt)
                           (not (bp/date-before? vf from))
                           (not (bp/date-after? vt to))))
                    false))
