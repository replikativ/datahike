(ns datahike.test.value-test
  "Order, equality and keys of values agree, and are the same on every runtime."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [are is deftest testing]]
      :clj [clojure.test :as t :refer [are is deftest testing]])
   [datahike.time :as time]
   [datahike.value :as value]
   #?(:cljs [boring.data :as bdata])
   #?(:cljs [fress.impl.bigdec :as fbd]))
  #?(:clj (:import [java.util Date])))

(defn- big [s] #?(:clj (bigint (java.math.BigInteger. s)) :cljs (js/BigInt s)))
(defn- decimal [s]
  #?(:clj  (java.math.BigDecimal. ^String s)
     :cljs (let [[_ digits fraction] (re-matches #"(-?\d+)(?:\.(\d+))?" s)]
             (fbd/bigdec (js/BigInt (str digits fraction)) (count fraction)))))
(defn- fraction [n d] #?(:clj (/ n d) :cljs (bdata/rational n d)))
(defn- bytes-of [& xs] #?(:clj (byte-array (map unchecked-byte xs)) :cljs (js/Uint8Array. (into-array xs))))
(defn- float-values [& xs] #?(:clj (float-array xs) :cljs (js/Float32Array. (into-array xs))))
(defn- double-values [& xs] #?(:clj (double-array xs) :cljs (js/Float64Array. (into-array xs))))
(defn- date [ms] #?(:clj (Date. (long ms)) :cljs (js/Date. ms)))

(def ^:private inf #?(:clj Double/POSITIVE_INFINITY :cljs js/Infinity))
(def ^:private nan #?(:clj Double/NaN :cljs js/NaN))

(def ^:private groups
  "Values in order. Those in one vector are the same value."
  [[nil]
   [false] [true]
   ;; numbers
   [(- inf)]
   [(big "-100000000000000000000")]
   [-3.5 (decimal "-3.5") (fraction -7 2)]
   [-1 -1.0 (big "-1")]
   [0 0.0 -0.0 (big "0") (decimal "0") (decimal "0.00")]
   [4.9E-324]
   [(decimal "0.1")]
   [0.1]
   [(fraction 1 3)]
   [0.5 (decimal "0.5") (decimal "0.500") (fraction 1 2)]
   [1 1.0 (big "1") (decimal "1") (decimal "1.000") #?(:clj (int 1)) #?(:clj (float 1))]
   [(decimal "1.00000000000000000000001")]
   [9007199254740991 (big "9007199254740991")]
   [9007199254740992.0 (big "9007199254740992") (decimal "9007199254740992.0")]
   [(big "9007199254740993") #?(:clj 9007199254740993)]
   [9007199254740994.0]
   [(big "9223372036854775807") #?(:clj Long/MAX_VALUE)]
   [(big "9223372036854775808") 9223372036854775808.0]
   [(big "100000000000000000000") 1.0E20 (decimal "100000000000000000000.0")]
   [1.7976931348623157E308]
   [inf]
   [nan #?(:clj Float/NaN)]
   ;; moments
   [(date -1)]
   [(date 0) (time/->timestamp (date 0))]
   [(time/of-epoch 0 1)]
   [(date 1) (time/of-epoch 0 1000000)]
   [(time/of-epoch-day -1)] [(time/of-epoch-day 20000)]
   ;; strings: U+FFFF is before U+1F600, though its UTF-16 unit is after
   [""] ["a"] ["a\u0000"] ["ab"] ["b"] ["é"] ["\uD7FF"] ["\uE000"] ["\uFFFF"] ["\uD83D\uDE00"] ["\uD83D\uDE00a"]
   [:b] [:c] [:a/b] [:a/c] [:a.b/a]
   ['b] ['a/a]
   [#uuid "00000000-0000-0000-0000-000000000001"]
   [#uuid "00000000-0000-0000-8000-000000000000"]
   [#uuid "7fffffff-0000-0000-0000-000000000000"]
   [#uuid "80000000-0000-0000-0000-000000000000"]
   [#uuid "ffffffff-ffff-ffff-ffff-ffffffffffff"]
   [(bytes-of)] [(bytes-of 1)] [(bytes-of 1 0)] [(bytes-of 127)] [(bytes-of 128)
                                                                  #?(:cljs (js/Int8Array. #js [-128]))] [(bytes-of 255)]
   [(float-values 0.0) (float-values -0.0)] [(float-values 0.0 1.0)] [(float-values 1.0)] [(float-values nan)]
   [(double-values -1.0)] [(double-values 0.0) (double-values -0.0)] [(double-values inf)] [(double-values nan)]
   ;; tuples
   [[]] [[nil]] [[nil nil]] [[nil 1]] [[0 9 9]] [[1] [1.0] '(1)] [[1 nil]] [[1 2] (list 1 (big "2"))] [[1 "a"]]
   [[nan]] [[[1] 0]]
   [#{}] [#{1} #{1.0}] [#{1 2} #{2 1}] [#{2}]
   [{}] [{:a 1} {:a 1.0}] [{:a 1 :b 2}] [{:b 0}]])

(def ^:private placed
  (for [[i group] (map-indexed vector (map #(remove (fn [x] #?(:clj false :cljs (undefined? x))) %) groups))
        v (if (= [nil] group) group (remove nil? group))]
    [i v]))

(defn- sign [n] (cond (neg? n) -1 (pos? n) 1 :else 0))

(deftest any-two-values
  (doseq [[i a] placed [j b] placed
          :let [expected (sign (- i j))]]
    (when-not (= expected (sign (value/compare-values a b)))
      (is (= expected (value/compare-values a b)) (pr-str a b)))
    (when-not (= (= i j) (value/same? a b))
      (is (= (= i j) (value/same? a b)) (str "same? " (pr-str a b))))
    (let [ka (value/value-key a) kb (value/value-key b)]
      (when-not (= (= i j) (= ka kb))
        (is (= (= i j) (= ka kb)) (str "value-key " (pr-str a b))))
      (when (and (= i j) (not= (hash ka) (hash kb)))
        (is (= (hash ka) (hash kb)) (str "hash " (pr-str a b))))
      #?(:clj (when-not (or (nil? ka) (= (= i j) (and (.equals ^Object ka kb) (= (.hashCode ^Object ka) (.hashCode ^Object kb)))))
                (is (= i j) (str "equals " (pr-str a b)))))))
  (is (< 100 (count placed))))

(deftest sorting
  (let [shuffled (shuffle placed)]
    (is (= (sort (map first placed))
           (map first (sort (fn [x y] (value/compare-values (second x) (second y))) shuffled))))))

(defn- code-points [s]
  #?(:clj (vec (.toArray (.codePoints ^String s)))
     :cljs (mapv #(.codePointAt % 0) (js/Array.from s))))

(deftest strings-by-code-point
  (let [chars ["a" "b" "\u00e9" "\uD7FF" "\uE000" "\uFFFF" "\uD83D\uDE00" "\uDBFF\uDFFF"]
        text  (fn [n] (apply str (repeatedly n #(rand-nth chars))))
        order (fn [a b] (or (first (remove zero? (map compare a b))) (compare (count a) (count b))))]
    (dotimes [_ 3000]
      (let [prefix (text (rand-nth [0 1 30 33 60 100 400]))
            a (str prefix (text (rand-int 4)) (rand-nth ["" prefix]))
            b (str prefix (text (rand-int 4)) (rand-nth ["" prefix]))]
        (when-not (= (sign (order (code-points a) (code-points b))) (sign (value/compare-values a b)))
          (is (= (code-points a) (code-points b))))))
    (is (zero? (value/compare-values (text 0) "")))))

(deftest comparing-in-a-query
  (let [holding (fn [a b] (filter #((value/comparison %) a b) '[< <= = >= > not=]))]
    (is (= '[< <= not=] (holding 1 1.5)))
    (is (= '[>= > not=] (holding nan inf)))
    (is (= '[<= = >=] (holding (date 0) (time/of-epoch 0 0))))
    (testing "values of different kinds have no order"
      (are [a b] (= '[not=] (holding a b)) 1 "1", nil 1, 1 nil, :a "a", (date 0) 0, [1] #{1}))))

(deftest written-alike
  (are [a b] (value/written-alike? a b) 1 1, 1.0 1.0, nan nan, (decimal "1.0") (decimal "1.0"), [1 "a"] [1 "a"], "a" "a")
  (are [a b] (not (value/written-alike? a b))
    (decimal "1.0") (decimal "1.00"), 0.0 -0.0, [(date 0)] [(time/of-epoch 0 0)], 1 (decimal "1"))
  #?(:clj (are [a b] (not (value/written-alike? a b)) 1 1.0, 1 1N, [1] [1.0], (float 1) 1.0)))

(deftest text-that-can-be-stored
  (are [x] (value/well-formed? x) "" "é" "\uD83D\uDE00" :a/b 'a nil 1 [1 "a" {:b #{"c"}}])
  (are [x] (not (value/well-formed? x))
    "\uD83D" "a\uDE00" "\uDE00\uD83D" ["\uD83D"] {:a "\uD83D"} {"\uD83D" 1} #{"\uD83D"} (keyword "\uD83D") (symbol "\uD83D" "a")))

#?(:clj
   (deftest huge-exponents-are-not-written-out
     (let [huge (java.math.BigDecimal. java.math.BigInteger/ONE -2000000000)
           tiny (java.math.BigDecimal. java.math.BigInteger/ONE 2000000000)]
       (is (neg? (value/compare-values 1 huge)))
       (is (neg? (value/compare-values 1.5 huge)))
       (is (neg? (value/compare-values tiny 4.9E-324)))
       (is (= huge (value/value-key huge)))
       (is (= tiny (value/value-key tiny))))))
