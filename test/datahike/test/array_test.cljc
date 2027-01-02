(ns datahike.test.array-test
  (:refer-clojure :exclude [byte-array float-array double-array])
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer [is deftest testing]])
   #?(:clj [clojure.core :refer [byte-array float-array double-array]])
   [datahike.array :refer [wrap-comparable float-array? double-array? value-array?]]
   [datahike.value :refer [compare-values same?]]))

;; ClojureScript has no byte-array/float-array/double-array; datahike's own
;; array values are typed arrays there. Shimmed so this namespace runs on BOTH
;; platforms — it asserts the contract `wrap-comparable` states, and half of
;; that contract is platform-specific, so a JVM-only run cannot check it.
#?(:cljs (def byte-array #(js/Int8Array. (clj->js %))))
#?(:cljs (def float-array #(js/Float32Array. (clj->js %))))
#?(:cljs (def double-array #(js/Float64Array. (clj->js %))))

(deftest test-array-ordering
  (testing "Array value indexing support."

    ;; empty arrays
    (is (zero? (compare-values (byte-array []) (byte-array []))))

    ;; a prefix comes first
    (is (neg? (compare-values (byte-array []) (byte-array [5 2 3 5]))))
    (is (pos? (compare-values (byte-array [5 2 3 5]) (byte-array []))))
    (is (neg? (compare-values (byte-array [5 2 3]) (byte-array [5 2 3 5]))))
    (is (pos? (compare-values (byte-array [5 2 3 5]) (byte-array [5 2 3]))))

    ;; else the first element that differs decides
    (is (zero? (compare-values (byte-array [5 2 3 5]) (byte-array [5 2 3 5]))))
    (is (neg?  (compare-values (byte-array [5 2 2 5]) (byte-array [5 2 3 1]))))
    (is (pos?  (compare-values (byte-array [6 2 2 5]) (byte-array [5 2 3 5]))))))

(defn a2= [a b]
  (= (wrap-comparable a)
     (wrap-comparable b)))

(deftest test-extended-equality
  (testing "Testing extended equality with support for arrays."
    (doseq [cmp [same? a2=]]
      ;; some Clojure semantics safety checks
      (is (cmp 0 0))
      (is (cmp "foo" "foo"))
      (is (not (cmp "foo" "bar")))
      (is (cmp [{:a 5} 4 "bar"] [{:a 5} 4 "bar"]))
      (is (cmp (byte-array [5 2 3])
               (byte-array [5 2 3])))
      (is (not (cmp (byte-array [5 2 3])
                    (byte-array [5 2 4]))))
      ;; float/double arrays get the same value semantics
      (is (cmp (float-array [1.5 2.5 3.5]) (float-array [1.5 2.5 3.5])))
      (is (not (cmp (float-array [1.5 2.5 3.5]) (float-array [1.5 2.5 9.0]))))
      (is (cmp (double-array [1.5 2.5]) (double-array [1.5 2.5])))
      (is (not (cmp (double-array [1.5 2.5]) (double-array [9.0 2.5]))))
      ;; a float[] and a double[] with the same numbers are NOT equal
      (is (not (cmp (float-array [1.5 2.5]) (double-array [1.5 2.5]))))

      ;; bytes above 0x7F
      (is (cmp (byte-array [-1]) (byte-array [-1])))
      (is (cmp (byte-array [-1 -128 0 127]) (byte-array [-1 -128 0 127])))
      (is (not (cmp (byte-array [-1]) (byte-array [-2]))))
      ;; a NaN is equal to itself and to nothing else
      (is (cmp (float-array [##NaN]) (float-array [##NaN])))
      (is (cmp (double-array [##NaN]) (double-array [##NaN])))
      (is (cmp (float-array [##NaN 1.5]) (float-array [##NaN 1.5])))

      (is (not (cmp (double-array [##NaN]) (double-array [1.5]))))
      (is (not (cmp (float-array [##NaN]) (float-array [0.0]))))
      (is (not (cmp (double-array [1.5 ##NaN]) (double-array [1.5 2.5]))))

      ;; the two zeros are one number
      (is (cmp (float-array [-0.0]) (float-array [0.0])))
      (is (cmp (double-array [1.5 -0.0]) (double-array [1.5 0.0])))

      ;; Zero-length arrays are equal within a kind and never across one
      (is (cmp (byte-array []) (byte-array [])))
      (is (cmp (float-array []) (float-array [])))
      (is (not (cmp (float-array []) (double-array []))))
      (is (not (cmp (byte-array []) (float-array []))))
      (is (not (cmp (byte-array [1]) (float-array [1])))))))

(deftest test-primitive-array-predicates
  (testing "value-array type predicates"
    (is (float-array? (float-array [1.0])))
    (is (double-array? (double-array [1.0])))
    (is (not (float-array? (double-array [1.0]))))
    (is (not (double-array? (float-array [1.0]))))
    (is (value-array? (float-array [1.0])))
    (is (value-array? (double-array [1.0])))
    (is (value-array? (byte-array [1])))
    (is (not (value-array? [1.0 2.0])))
    (is (not (value-array? "foo")))))

(deftest test-float-double-array-ordering
  (testing "float[] / double[] compare element by element"
    (is (zero? (compare-values (float-array [1.5 2.5]) (float-array [1.5 2.5]))))
    (is (neg?  (compare-values (float-array [1.5 2.0]) (float-array [1.5 2.5]))))
    (is (pos?  (compare-values (float-array [1.5 2.5]) (float-array [1.5 2.0]))))
    (is (neg?  (compare-values (float-array [1.5]) (float-array [1.5 2.5]))))
    (is (zero? (compare-values (double-array [1.5 2.5]) (double-array [1.5 2.5]))))
    (is (neg?  (compare-values (double-array [1.0 2.5]) (double-array [1.5 2.5]))))
    ;; distinct array kinds stay totally ordered (no throw)
    (is (not (zero? (compare-values (float-array [1.5]) (double-array [1.5])))))))
