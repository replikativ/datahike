(ns ^:no-doc datahike.value
  "Values: when two are the same one, which comes first, and a key to hash them
   by. The three agree, so an index, a join, a predicate and a unique attribute
   answer alike. Every stored tree holds this order, on every runtime.

   The same value:
   - numbers that are the same number: 1, 1N, 1.0 and 1.00M, also 0.0 and -0.0.
     A JavaScript reader could not tell them apart. The comparison is exact:
     0.1 and 0.1M differ.
   - NaN and NaN
   - arrays of one kind with the same elements
   - moments of the same time, whatever their class
   - collections whose elements are

   The order. Kinds first, by `rank`:
   nil, booleans, numbers, moments, calendar dates, strings, keywords, symbols,
   uuids, bytes, arrays of floats, arrays of doubles, tuples, sets, maps.
   Within a kind:
   - false before true
   - numbers by size, NaN after all others
   - strings by code point, which is the order of their UTF-8 bytes
   - keywords and symbols without a namespace first, then by namespace and name
   - uuids and bytes as unsigned bytes
   - arrays and tuples element by element, a prefix before what it is a prefix
     of, and nil before any other element
   - sets as the tuple of their sorted elements, maps as that of their sorted
     entries"
  (:require [clojure.string :as str]
            [datahike.array :as arr]
            [datahike.time :as time]
            #?@(:cljs [[boring.data :as bdata]
                       [fress.impl.bigdec :as fbd]]))
  #?(:clj (:import [clojure.lang Keyword Ratio]
                   [java.time Instant]
                   [java.util Arrays Date UUID])))

#?(:clj (set! *warn-on-reflection* true))

(declare compare-values)

;; ------------------------------------------------------------------- numbers

#?(:cljs (defn- bigint? [x] (identical? "bigint" (js* "typeof ~{}" x))))

(defn a-number?
  "Is `x` a number, in any class that an attribute can hold?"
  [x]
  #?(:clj  (instance? Number x)
     :cljs (or (number? x) (bigint? x) (fbd/bigdec? x) (bdata/rational? x))))

#?(:clj
   (defn- compare-doubles ^long [^double a ^double b]
     (cond (< a b) -1
           (> a b) 1
           (== a b) 0
           ;; a NaN
           :else (Long/compare (if (Double/isNaN a) 1 0) (if (Double/isNaN b) 1 0)))))

#?(:clj
   (defn- small-integer? [x]
     (or (instance? Long x) (instance? Integer x) (instance? Short x) (instance? Byte x))))

#?(:clj
   (defn- exact-decimal ^BigDecimal [x]
     (if (float? x) (BigDecimal. (double x)) (bigdec x))))

#?(:clj
   (defn- over-one
     "The ratio as decimals `[numerator denominator]`, the latter positive."
     [^Ratio x]
     (let [n (BigDecimal. (.numerator x)) d (BigDecimal. (.denominator x))]
       (if (neg? (.signum d)) [(.negate n) (.negate d)] [n d]))))

#?(:clj
   (defn- compare-numbers ^long [a b]
     (let [fa (float? a) fb (float? b)
           special? (fn [x] (let [d (double x)] (or (Double/isNaN d) (Double/isInfinite d))))]
       (cond
         (and (small-integer? a) (small-integer? b)) (Long/compare (long a) (long b))
         (and fa fb)                                 (compare-doubles (double a) (double b))
         ;; beyond every number of the other classes
         (and fa (special? a)) (if (== Double/NEGATIVE_INFINITY (double a)) -1 1)
         (and fb (special? b)) (if (== Double/NEGATIVE_INFINITY (double b)) 1 -1)
         (or (ratio? a) (ratio? b))
         (let [part (fn [x] (if (ratio? x) (over-one x) [(exact-decimal x) 1M]))
               [na da] (part a) [nb db] (part b)]
           (long (.compareTo (.multiply ^BigDecimal na ^BigDecimal db) (.multiply ^BigDecimal nb ^BigDecimal da))))
         (and (integer? a) (integer? b)) (long (.compareTo (biginteger a) (biginteger b)))
         :else (long (.compareTo (exact-decimal a) (exact-decimal b))))))

   :cljs
   (defn- exact-parts
     "The finite number `x` as `[unscaled scale denominator]`: two BigInts and a
      number, with unscaled * 10^-scale / denominator = x. The denominator is
      positive, and 1 for all but a rational. An exponent is never written out."
     [x]
     (let [one (js/BigInt 1)]
       (cond
         (bigint? x)     [x 0 one]
         (number? x)     (loop [n x k 0]
                           (if (js/Number.isInteger n)
                             [(js* "(~{} * (5n ** BigInt(~{})))" (js/BigInt n) k) k one]
                             (recur (* 2 n) (inc k))))
         (fbd/bigdec? x) [(fbd/->unscaled x) (fbd/->scale x) one]
         :else           (let [n (js/BigInt (:numerator x)) d (js/BigInt (:denominator x))]
                           (if (js* "(~{} < 0n)" d) [(js* "(-~{})" n) 0 (js* "(-~{})" d)] [n 0 d]))))))

#?(:cljs
   (defn- compare-decimals
     "u1 * 10^-s1 with u2 * 10^-s2. Numbers of another magnitude need no common
      scale, and for the others it is no longer than they are."
     [u1 s1 u2 s2]
     (let [sign   (fn [u] (cond (js* "(~{} < 0n)" u) -1 (js* "(~{} > 0n)" u) 1 :else 0))
           order  (fn [x y] (cond (js* "(~{} < ~{})" x y) -1 (js* "(~{} > ~{})" x y) 1 :else 0))
           size   (fn [u s] (- (count (.toString (if (neg? (sign u)) (js* "(-~{})" u) u))) s))
           scaled (fn [u n] (js* "(~{} * (10n ** BigInt(~{})))" u n))
           g1 (sign u1) g2 (sign u2)]
       (cond
         (not= g1 g2) (if (< g1 g2) -1 1)
         (or (zero? g1) (== s1 s2)) (order u1 u2)
         :else
         (let [m1 (size u1 s1) m2 (size u2 s2)]
           (cond
             (not (== m1 m2)) (if (< m1 m2) (- g1) g1)
             (< s1 s2)        (order (scaled u1 (- s2 s1)) u2)
             :else            (order u1 (scaled u2 (- s1 s2)))))))))

#?(:cljs
   (defn- compare-numbers [a b]
     (if (or (and (number? a) (or (number? b) (bigint? b)))
             (and (bigint? a) (or (number? b) (bigint? b))))
       ;; JavaScript compares a BigInt with a number exactly
       (cond (js* "(~{} < ~{})" a b) -1
             (js* "(~{} > ~{})" a b) 1
             :else (let [na (if (and (number? a) (js/isNaN a)) 1 0)
                         nb (if (and (number? b) (js/isNaN b)) 1 0)]
                     (- na nb)))
       (let [special? #(and (number? %) (not (js/isFinite %)))]
         (cond
           (special? a) (if (== a js/Number.NEGATIVE_INFINITY) -1 1)
           (special? b) (if (== b js/Number.NEGATIVE_INFINITY) 1 -1)
           :else (let [[ua sa da] (exact-parts a) [ub sb db] (exact-parts b)]
                   (compare-decimals (js* "(~{} * ~{})" ua db) sa (js* "(~{} * ~{})" ub da) sb)))))))

;; A key of one of these starts with an object that no value can hold.
(defn- mark [] #?(:clj (Object.) :cljs (js-obj)))
(def ^:private a-nan (mark))
(def ^:private a-decimal (mark))
#?(:cljs (def ^:private a-fraction (mark)))
(def ^:private a-set (mark))
(def ^:private a-map (mark))
(def ^:private a-record (mark))

;; One number has one key: a Long (in JavaScript a number) if it is whole and
;; fits, else a double if that is exactly this number, else a decimal without
;; trailing zeros, else a fraction. Huge exponents are never written out.

#?(:clj
   (defn- decimal-key [^BigDecimal x]
     (if-let [^BigDecimal x (try (.stripTrailingZeros x) (catch ArithmeticException _ nil))]
       (if (and (<= (.scale x) 0) (<= (- (.precision x) (.scale x)) 19) (< (.bitLength (.toBigInteger x)) 64))
         (.longValue x)
         (let [d (.doubleValue x)]
           (if (and (not (Double/isInfinite d)) (not (zero? d)) (zero? (.compareTo (BigDecimal. d) x)))
             d
             x)))
       ;; without its zeros the scale of this one would not fit into an int
       (let [digits (str (.unscaledValue x)) stripped (str/replace digits #"0+$" "")]
         [a-decimal stripped (- (.scale x) (- (count digits) (count stripped)))])))

   :cljs
   (defn- decimal-key [unscaled scale]
     (let [digits   (.toString unscaled)
           stripped (if (= "0" digits) "0" (.replace digits (js/RegExp. "0+$") ""))
           scale    (if (= "0" stripped) 0 (- scale (- (count digits) (count stripped))))
           n        (js/Number (str stripped "e" (- scale)))]
       (if (and (js/isFinite n)
                (or (not (zero? n)) (= "0" stripped))
                (zero? (compare-numbers n (fbd/bigdec (js/BigInt stripped) scale))))
         n
         [a-decimal stripped scale]))))

#?(:cljs
   (defn- gcd [a b]
     (let [zero (js/BigInt 0)]
       (loop [a (if (js* "(~{} < 0n)" a) (js* "(-~{})" a) a) b b]
         (if (js* "(~{} === ~{})" b zero) a (recur b (js* "(~{} % ~{})" a b)))))))

(defn- fraction-key
  "A fraction whose denominator has no factors but 2 and 5 is also a decimal."
  [x]
  #?(:clj
     (let [[^BigDecimal num ^BigDecimal den] (over-one x)]
       (if-some [d (try (.divide num den) (catch ArithmeticException _ nil))]
         (decimal-key d)
         ;; in lowest terms, which one made by hand may not be
         (/ (bigint num) (bigint den))))
     :cljs
     (let [[n _ d] (exact-parts x)
           g (gcd n d)
           n (js* "(~{} / ~{})" n g) d (js* "(~{} / ~{})" d g)
           factors (fn [d p] (loop [d d i 0]
                               (if (js* "(~{} % ~{} === 0n)" d p) (recur (js* "(~{} / ~{})" d p) (inc i)) [d i])))
           [rest2 twos]  (factors d (js/BigInt 2))
           [rest5 fives] (factors rest2 (js/BigInt 5))]
       (if (js* "(~{} === 1n)" rest5)
         (let [scale (max twos fives)]
           (decimal-key (js* "(~{} * (10n ** BigInt(~{})) / ~{})" n scale d) scale))
         [a-fraction (.toString n) (.toString d)]))))

(defn- number-key [x]
  #?(:clj
     (cond
       (instance? Long x)  x
       (small-integer? x)  (long x)
       (float? x)          (let [d (double x)]
                             (cond (Double/isNaN d) a-nan
                                   (and (== d (Math/rint d)) (< -9.223372036854775808E18 d 9.223372036854775807E18)) (long d)
                                   (== d -9.223372036854775808E18) Long/MIN_VALUE
                                   :else d))
       (integer? x)        (let [n (biginteger x)]
                             (if (< (.bitLength n) 64) (.longValue n) (decimal-key (BigDecimal. n))))
       (decimal? x)        (decimal-key x)
       (ratio? x)          (fraction-key x)
       :else               x)
     :cljs
     (cond
       (number? x)         (cond (js/isNaN x) a-nan (zero? x) 0 :else x)
       (bigint? x)         (decimal-key x 0)
       (fbd/bigdec? x)     (decimal-key (fbd/->unscaled x) (fbd/->scale x))
       :else               (fraction-key x))))

;; ---------------------------------------------------------------- the others

#?(:clj
   (defn- equal-until
     "An index up to which the strings are equal, from `start`, where they are so."
     ^long [^String a ^String b ^long start ^long end]
     (loop [i start step 64]
       (cond
         (and (<= (+ i step) end) (.regionMatches a i b i step)) (recur (+ i step) (* 2 step))
         (> step 16)                                             (recur i (quot step 4))
         :else                                                   i))))

(defn- compare-strings
  "By code point. UTF-16 units differ from it only where a surrogate, the half of
   a character beyond U+FFFF, meets a unit above the surrogates."
  #?(:clj ^long [^String a ^String b] :cljs [a b])
  (let [la #?(:clj (.length a) :cljs (.-length a))
        lb #?(:clj (.length b) :cljs (.-length b))
        n  (min la lb)]
    (loop [i 0]
      (if (< i n)
        (let [x #?(:clj (long (int (.charAt a i))) :cljs (.charCodeAt a i))
              y #?(:clj (long (int (.charAt b i))) :cljs (.charCodeAt b i))]
          (if (== x y)
            (recur #?(:clj  (if (== i 32) (equal-until a b 33 n) (inc i))
                      :cljs (inc i)))
            (if (and (>= x 0xD800) (>= y 0xD800))
              (let [rank (fn #?(:clj ^long [^long c] :cljs [c]) (if (<= c 0xDFFF) (+ c 0x10000) c))]
                (if (< (rank x) (rank y)) -1 1))
              (if (< x y) -1 1))))
        (cond (< la lb) -1 (> la lb) 1 :else 0)))))

(defn- compare-names
  "Keywords or symbols."
  #?(:clj ^long [a b] :cljs [a b])
  (let [na (namespace a) nb (namespace b)
        c  (cond (identical? na nb) 0
                 (nil? na) -1
                 (nil? nb) 1
                 :else (compare-strings na nb))]
    (if (zero? c) (compare-strings (name a) (name b)) c)))

(defn- compare-uuids #?(:clj ^long [^UUID a ^UUID b] :cljs [a b])
  #?(:clj  (let [c (Long/compareUnsigned (.getMostSignificantBits a) (.getMostSignificantBits b))]
             (if (zero? c)
               (long (Long/compareUnsigned (.getLeastSignificantBits a) (.getLeastSignificantBits b)))
               (long c)))
     :cljs (compare-strings (str a) (str b))))

(defn- compare-arrays
  "Two arrays of one kind."
  #?(:clj ^long [a b] :cljs [a b])
  #?(:clj
     (cond
       (arr/bytes? a) (long (Arrays/compareUnsigned ^bytes a ^bytes b))
       (arr/float-array? a)
       (let [^floats a a ^floats b b n (min (alength a) (alength b))]
         (loop [i 0]
           (if (< i n)
             (let [c (compare-doubles (aget a i) (aget b i))] (if (zero? c) (recur (inc i)) c))
             (Long/compare (alength a) (alength b)))))
       :else
       (let [^doubles a a ^doubles b b n (min (alength a) (alength b))]
         (loop [i 0]
           (if (< i n)
             (let [c (compare-doubles (aget a i) (aget b i))] (if (zero? c) (recur (inc i)) c))
             (Long/compare (alength a) (alength b))))))
     :cljs
     (let [a (arr/plain-bytes a) b (arr/plain-bytes b)
           la (.-length a) lb (.-length b) n (min la lb)]
       (loop [i 0]
         (if (< i n)
           (let [c (compare-numbers (aget a i) (aget b i))] (if (zero? c) (recur (inc i)) c))
           (compare-numbers la lb))))))

(defn- compare-elements
  "Two sequences of values."
  #?(:clj ^long [a b] :cljs [a b])
  (loop [xs (seq a) ys (seq b)]
    (cond
      (nil? xs) (if (nil? ys) 0 -1)
      (nil? ys) 1
      :else (let [c #?(:clj (long (compare-values (first xs) (first ys)))
                       :cljs (compare-values (first xs) (first ys)))]
              (if (zero? c) (recur (next xs) (next ys)) c)))))

(defn- elements
  "The elements of a set, or the entries of a map, in order. Entries are ordered by
   their values too: a map can have both 1 and 1.0 as keys."
  [x]
  (sort compare-values (if (record? x) (into {} x) x)))

(defn moment?
  "Is `x` a point in time?"
  [x]
  #?(:clj  (or (instance? Date x) (instance? Instant x))
     :cljs (or (instance? js/Date x) (time/timestamp? x))))

(defn- moment [x]
  (or (time/->timestamp x)
      ;; a `java.sql.Date`, which has milliseconds only
      #?(:clj (Instant/ofEpochMilli (.getTime ^Date x)) :cljs x)))

(defn- compare-moments #?(:clj ^long [a b] :cljs [a b])
  (if #?(:clj  (and (identical? Date (class a)) (identical? Date (class b)))
         :cljs (and (instance? js/Date a) (instance? js/Date b)))
    #?(:clj  (Long/compare (.getTime ^Date a) (.getTime ^Date b))
       :cljs (compare-numbers (.getTime a) (.getTime b)))
    #?(:clj (long (.compareTo ^Instant (moment a) (moment b)))
       :cljs (compare (moment a) (moment b)))))

(defn- rank
  "The place of a kind of value. Others can be added between them: for local
   times, times of day, durations and zoned times at 33 to 39."
  #?(:clj ^long [x] :cljs [x])
  (cond
    (nil? x)              0
    (boolean? x)          10
    (a-number? x)         20
    (moment? x)           30
    (time/date? x)        32
    (string? x)           40
    #?@(:clj [(char? x)   40])
    (keyword? x)          50
    (symbol? x)           60
    (uuid? x)             70
    (arr/bytes? x)        80
    (arr/float-array? x)  82
    (arr/double-array? x) 84
    (sequential? x)       90
    (set? x)              92
    (record? x)           96
    (map? x)              94
    :else                 100))

(defn- type-name [x]
  #?(:clj (.getName (class x)) :cljs (str (type x))))

(defn- compare-others
  "Two values of a class that no attribute type has and that a store cannot hold
   without the help of a handler. They have at least an order in this process.

   A hash never decides that two are equal. Where it cannot tell two values
   apart that are not, answering 0 would drop one of them."
  #?(:clj ^long [a b] :cljs [a b])
  (let [c #?(:clj (long (compare (type-name a) (type-name b))) :cljs (compare (type-name a) (type-name b)))]
    (cond
      (not (zero? c)) c
      (= a b) 0
      (and #?(:clj (instance? Comparable a) :cljs (satisfies? IComparable a))
           (identical? (type a) (type b)))
      #?(:clj (long (compare a b)) :cljs (compare a b))
      :else
      (let [ha (hash a) hb (hash b)]
        (cond
          (< ha hb) -1
          (> ha hb) 1
          :else (throw (ex-info (str "Cannot order two distinct values of type " (type-name a) ": they are not"
                                     " comparable and their hashes collide. Give this attribute a comparable"
                                     " :db/valueType.")
                                {:error :datahike/incomparable-values
                                 :type (type-name a)
                                 :hash ha})))))))

(defn- compare-by-kind #?(:clj ^long [a b] :cljs [a b])
  (let [ra (rank a) rb (rank b)]
    (if-not (== ra rb)
      (if (< ra rb) -1 1)
      (case (int ra)
        0  0
        10 (cond (= a b) 0 (false? a) -1 :else 1)
        20 (compare-numbers a b)
        30 (compare-moments a b)
        32 (let [x (time/epoch-day a) y (time/epoch-day b)] (cond (< x y) -1 (> x y) 1 :else 0))
        40 (compare-strings (str a) (str b))
        (50 60) (compare-names a b)
        70 (compare-uuids a b)
        (80 82 84) (compare-arrays a b)
        90 (compare-elements a b)
        (92 94) (compare-elements (elements a) (elements b))
        96 (let [c (compare-strings (type-name a) (type-name b))]
             (if (zero? c) (compare-elements (elements a) (elements b)) c))
        (compare-others a b)))))

(defn compare-values
  "Negative, 0 or positive, as `a` comes before `b`, is the same value, or comes
   after it. For any two values."
  #?(:clj ^long [a b] :cljs [a b])
  #?(:clj
     (cond
       (identical? a b)     0
       (instance? Long a)   (if (instance? Long b)
                              (Long/compare (.longValue ^Long a) (.longValue ^Long b))
                              (compare-by-kind a b))
       (instance? String a) (if (instance? String b) (compare-strings a b) (compare-by-kind a b))
       (and (instance? Double a) (instance? Double b)) (compare-doubles (.doubleValue ^Double a) (.doubleValue ^Double b))
       (and (instance? Keyword a) (instance? Keyword b)) (compare-names a b)
       :else                (compare-by-kind a b))
     :cljs
     (cond
       (identical? a b)     0
       (and (string? a) (string? b)) (compare-strings a b)
       :else                (compare-by-kind a b))))

(defn kind
  "A number for the kind of `x`, like number or string. A query compares values of
   one kind only."
  [x]
  (rank x))

(defn- one-kind? [a b]
  (or #?@(:clj [(and (instance? Long a) (instance? Long b))
                (and (instance? Double a) (instance? Double b))
                (and (instance? String a) (instance? String b))]
          :cljs [(and (number? a) (number? b))
                 (and (string? a) (string? b))])
      (and (some? a) (some? b) (== (rank a) (rank b)))))

;; The comparisons of a query. None holds for values of different kinds, nor for nil.
(defn before?     [a b] (and (one-kind? a b) (neg? (compare-values a b))))
(defn after?      [a b] (and (one-kind? a b) (pos? (compare-values a b))))
(defn not-after?  [a b] (and (one-kind? a b) (not (pos? (compare-values a b)))))
(defn not-before? [a b] (and (one-kind? a b) (not (neg? (compare-values a b)))))

;; ------------------------------------------------------------ equality, keys

(defn same?
  "Are `a` and `b` the same value? That is when `compare-values` gives 0."
  [a b]
  ;; Not `=` first: it also holds for a `Date` and a later `java.sql.Timestamp`,
  ;; or two sorted maps whose comparators see no difference.
  #?(:clj
     (cond
       (identical? a b)      true
       (instance? Long a)    (if (instance? Long b)
                               (== (.longValue ^Long a) (.longValue ^Long b))
                               (and (instance? Number b) (zero? (compare-values a b))))
       (instance? String a)  (or (.equals ^String a b) (and (char? b) (.equals ^String a (str b))))
       (instance? Keyword a) false
       (or (nil? a) (nil? b)) false
       (or (instance? UUID a) (instance? Boolean a)) (.equals ^Object a b)
       :else                 (zero? (compare-values a b)))
     :cljs
     ;; `=` compares typed arrays without their kind
     (cond
       (identical? a b)                  true
       (or (string? a) (keyword? a))     (= a b)
       (or (nil? a) (nil? b))            false
       :else (zero? (compare-values a b)))))

#?(:clj
   (defn- its-own-key? [x]
     (or (instance? Long x) (instance? String x) (instance? Keyword x) (nil? x) (instance? Boolean x)
         (instance? UUID x))))

(defn value-key
  "Equal, for `=` and for `equals`, if and only if `same?` holds. To hash by, never
   to seek or to return."
  [x]
  (cond
    #?(:clj (its-own-key? x) :cljs (or (string? x) (keyword? x) (nil? x) (boolean? x))) x
    (a-number? x)        (number-key x)
    (arr/value-array? x) (arr/wrap-comparable x)
    (moment? x)          (moment x)
    #?@(:clj [(char? x)  (str x)])
    (sequential? x)      #?(:clj (if (every? its-own-key? x) x (mapv value-key x)) :cljs (mapv value-key x))
    (set? x)             [a-set (mapv value-key (elements x))]
    (record? x)          [a-record (type-name x) (mapv value-key (elements x))]
    (map? x)             [a-map (mapv value-key (elements x))]
    :else                x))

(defn whole-number
  "The entity that the number `x` names, as the indexes hold it, or nil if `x` is
   nothing of the kind: 5 for 5, 5.0 and 5N."
  [x]
  (if #?(:clj (instance? Long x) :cljs false)
    x
    (when (a-number? x)
      (let [k (number-key x)]
        (when #?(:clj (instance? Long k) :cljs (js/Number.isInteger k)) k)))))

(defn hash-form
  "Data to hash instead of `x`: equal for values that are the same, and alike on
   every runtime. A tuple becomes a vector, which hashes unlike a list, so none is
   taken for another kind of value."
  [x]
  (cond
    ;; hasch does not tell [nil] from []
    (nil? x)             (list ::nil)
    (a-number? x)
    (let [k (number-key x)
          stripped (fn [digits scale]
                     (let [s (str/replace digits #"0+$" "")]
                       (list ::decimal s (- scale (- (count digits) (count s))))))]
      (cond
        (identical? a-nan k) (list ::number "NaN")
        (vector? k)          (if (identical? a-decimal (k 0)) (list ::decimal (k 1) (k 2)) (list ::fraction (k 1) (k 2)))
        #?@(:clj  [(and (instance? Long k) (<= -9007199254740991 (long k) 9007199254740991)) k
                   (ratio? k) (list ::fraction (str (.numerator ^Ratio k)) (str (.denominator ^Ratio k)))
                   (and (float? k) (Double/isInfinite (double k))) (list ::number (str k))
                   :else (let [d (exact-decimal k)] (stripped (str (.unscaledValue d)) (.scale d)))]
            :cljs [(js/Number.isSafeInteger k) k
                   (not (js/isFinite k)) (list ::number (str k))
                   :else (let [[u scale] (exact-parts k)] (stripped (.toString u) scale))])))
    (arr/value-array? x) (arr/without-signed-zeros x)
    (moment? x)          (or (time/->instant x)
                             (let [t (moment x)] (list ::moment (time/epoch-seconds t) (time/epoch-nanos t))))
    (time/date? x)       (list ::date (time/epoch-day x))
    (sequential? x)      (mapv hash-form x)
    (set? x)             (list ::set (mapv hash-form (elements x)))
    (record? x)          (list ::record (type-name x) (mapv hash-form (elements x)))
    (map? x)             (list ::map (mapv hash-form (elements x)))
    :else                x))

(defn exact-key
  "Equal only for values that nothing can tell apart: not for equal numbers of
   different types, scales or signs of zero, or for a vector and a list with the
   same elements. To leave out rows that say the same as another one."
  [x]
  (cond
    (or (nil? x) (string? x) (keyword? x) (boolean? x) (uuid? x) (symbol? x)
        #?(:clj (instance? Long x))) x
    (map? x) [(type x) (into #{} (map (fn [[k v]] [(exact-key k) (exact-key v)])) x)]
    (set? x) [(type x) (into #{} (map exact-key) x)]
    (sequential? x) [(type x) (mapv exact-key x)]
    (arr/value-array? x) (arr/exact-array-key x)
    #?@(:clj [(instance? Double x) [Double (Double/doubleToLongBits x)]
              (instance? Float x) [Float (Float/floatToIntBits x)]
              (decimal? x) [BigDecimal (.unscaledValue ^BigDecimal x) (.scale ^BigDecimal x)]
              :else [(class x) x]]
        :cljs [(number? x) (cond (js/Object.is x -0.0) [::negative-zero] (js/isNaN x) [::nan] :else x)
               :else [(type x) x]])))

(defn written-alike?
  "Are `a` and `b`, which are the same value, also written alike? 1 and 1.0 are
   not, nor are 1.0M and 1.00M. An attribute with one value takes the new form."
  [a b]
  (cond
    (and (a-number? a) (a-number? b))
    #?(:clj  (let [form (fn [x] (cond (small-integer? x) (long x)
                                      (integer? x)       (bigint x)
                                      :else              x))
                   x (form a) y (form b)]
               (and (identical? (class x) (class y)) (.equals ^Object x y)))
       :cljs (if (and (number? a) (number? b)) (js/Object.is a b) (and (identical? (type a) (type b)) (= (exact-key a) (exact-key b)))))
    (and (moment? a) (moment? b)) (identical? (type a) (type b))
    (and (sequential? a) (sequential? b)) (every? true? (map written-alike? a b))
    (or (and (set? a) (set? b)) (and (map? a) (map? b)))
    (every? true? (map written-alike? (elements a) (elements b)))
    :else true))

(defn well-formed?
  "Can the text in `x` be stored? Half of a UTF-16 surrogate pair has no UTF-8
   form."
  [x]
  (letfn [(text? [s]
            #?(:clj (let [^String s s n (.length s)]
                      (loop [i 0]
                        (if (< i n)
                          (let [c (.charAt s i)]
                            (cond
                              (not (Character/isSurrogate c)) (recur (inc i))
                              (and (Character/isHighSurrogate c) (< (inc i) n) (Character/isLowSurrogate (.charAt s (inc i))))
                              (recur (+ i 2))
                              :else false))
                          true)))
               :cljs (not (.test (js/RegExp. "[\\uD800-\\uDFFF]" "u") s))))]
    (cond
      (string? x) (text? x)
      #?@(:clj [(or (instance? Number x) (boolean? x)) true]
          :cljs [(or (number? x) (boolean? x)) true])
      (or (keyword? x) (symbol? x)) (and (text? (name x)) (or (nil? (namespace x)) (text? (namespace x))))
      (map? x)  (every? (fn [[k v]] (and (well-formed? k) (well-formed? v))) x)
      (coll? x) (every? well-formed? x)
      #?@(:clj [(char? x) (not (Character/isSurrogate (char x)))])
      :else true)))

(defn- same-number? [a b]
  (and (a-number? a) (a-number? b) (same? a b)))

(defn comparison
  "The test that `op` names in a query, or nil."
  [op]
  (case op
    <    before?
    >    after?
    <=   not-after?
    >=   not-before?
    =    same?
    ==   same-number?
    (not= !=) (complement same?)
    nil))
