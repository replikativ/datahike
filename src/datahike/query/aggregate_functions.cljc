(ns ^:no-doc datahike.query.aggregate-functions
  "The aggregate functions of queries and of rule heads."
  (:require [datahike.value :as value]))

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

(defn -min
  ([coll] (reduce (fn [acc x]
                    (if (neg? (value/compare-values x acc))
                      x acc))
                  (first coll) (next coll)))
  ([n coll]
   (vec
    (reduce (fn [acc x]
              (cond
                (< (count acc) n)
                (sort value/compare-values (conj acc x))
                (neg? (value/compare-values x (last acc)))
                (sort value/compare-values (conj (butlast acc) x))
                :else acc))
            [] coll))))

(defn -max
  ([coll] (reduce (fn [acc x]
                    (if (pos? (value/compare-values x acc))
                      x acc))
                  (first coll) (next coll)))
  ([n coll]
   (vec
    (reduce (fn [acc x]
              (cond
                (< (count acc) n)
                (sort value/compare-values (conj acc x))
                (pos? (value/compare-values x (first acc)))
                (sort value/compare-values (conj (next acc) x))
                :else acc))
            [] coll))))

(def functions
  "Aggregates of one collection of values, by name."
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
            (let [terms (sort value/compare-values coll)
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
