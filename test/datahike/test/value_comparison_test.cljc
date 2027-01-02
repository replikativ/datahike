(ns datahike.test.value-comparison-test
  "Values that Clojure's `compare` has no answer for: tuples that hold arrays,
   maps, sets, values of different types in one attribute. Each is kept, found
   and removed like any other. The order itself is in `value-test`."
  (:require #?(:clj [clojure.test :refer [deftest testing is]]
               :cljs [cljs.test :refer-macros [deftest testing is]])
            #?(:clj [datahike.api :as d])
            [datahike.datom :as dd]
            [datahike.value :as value]))

(defn- ba [& xs]
  #?(:clj (byte-array (map unchecked-byte xs))
     :cljs (js/Uint8Array.from (clj->js (map #(bit-and % 0xff) xs)))))

#?(:clj
   (defn- conn-with [attr]
     (let [cfg {:store {:backend :memory :id (java.util.UUID/randomUUID)}
                :keep-history? false :schema-flexibility :write}]
       (d/create-database cfg)
       (let [c (d/connect cfg)]
         (d/transact c [attr])
         c))))

#?(:clj
   (deftest a-tuple-holding-an-array-is-usable
     (testing "each of these was measured on the released implementation; three
            threw ClassCastException and one silently stored one datom of eight."

       (testing "card-many keeps every value — this is the silent one"
         (let [c (conn-with {:db/ident :m/sig :db/valueType :db.type/tuple
                             :db/tupleTypes [:db.type/bytes :db.type/string]
                             :db/cardinality :db.cardinality/many})]
           (d/transact c [{:db/id 17592186050100 :m/sig (vec (for [i (range 8)]
                                                               [(ba i (inc i)) (str "v" i)]))}])
           (is (= 8 (count (d/datoms @c {:index :eavt :components [17592186050100 :m/sig]})))
               "8 transacted, 8 stored; it used to store 1")
           (d/release c)))

       (testing "card-one updates rather than throwing"
         (let [c (conn-with {:db/ident :o/sig :db/valueType :db.type/tuple
                             :db/tupleTypes [:db.type/bytes :db.type/string]
                             :db/cardinality :db.cardinality/one})]
           (d/transact c [{:db/id 17592186050100 :o/sig [(ba 1 1) "first"]}])
           (d/transact c [{:db/id 17592186050100 :o/sig [(ba 9 9) "second"]}])
           (let [ds (vec (d/datoms @c {:index :eavt :components [17592186050100 :o/sig]}))]
             (is (= 1 (count ds)) "the update replaced, it did not accumulate")
             (is (= "second" (second (nth (first ds) 2)))
                 "and the surviving value is the new one"))
           (d/release c)))

       (testing "an indexed attribute builds an AVET entry and is findable BY VALUE
              — this one failed inside `cmp-datoms-avet-quick`, i.e. in the
              index itself rather than in the transaction"
         (let [c (conn-with {:db/ident :i/sig :db/valueType :db.type/tuple
                             :db/tupleTypes [:db.type/bytes :db.type/string]
                             :db/cardinality :db.cardinality/one
                             :db/index true})]
           (d/transact c (vec (for [i (range 5)]
                                {:db/id (+ 17592186050100 i) :i/sig [(ba i) (str "v" i)]})))
           (is (= 5 (count (d/datoms @c {:index :avet :components [:i/sig]}))))
           (is (= 1 (count (d/q '[:find ?e :in $ ?v :where [?e :i/sig ?v]]
                                @c [(ba 3) "v3"])))
               "looked up by a byte array with the same CONTENT, not the same object")
           (d/release c)))

       (testing "unique identity keeps two distinct entities distinct — the failure
              mode to fear here is not the exception but two entities merging"
         (let [c (conn-with {:db/ident :u/sig :db/valueType :db.type/tuple
                             :db/tupleTypes [:db.type/bytes :db.type/string]
                             :db/cardinality :db.cardinality/one
                             :db/unique :db.unique/identity})]
           (d/transact c [{:u/sig [(ba 1) "a"] :db/doc "one"}
                          {:u/sig [(ba 2) "b"] :db/doc "two"}])
           (is (= 2 (count (d/q '[:find ?e :where [?e :u/sig _]] @c))))
           (is (= ["one" "two"] (sort (map first (d/q '[:find ?doc :where [?e :db/doc ?doc] [(<= 17592186044416 ?e)]] @c)))))
           (d/release c)))

       (testing "retracting one tuple value still removes exactly that datom"
         (let [c (conn-with {:db/ident :r/sig :db/valueType :db.type/tuple
                             :db/tupleTypes [:db.type/bytes :db.type/string]
                             :db/cardinality :db.cardinality/many})]
           (d/transact c [{:db/id 17592186050100 :r/sig [[(ba 1) "a"] [(ba 2) "b"]]}])
           (d/transact c [[:db/retract 17592186050100 :r/sig [(ba 1) "a"]]])
           (is (= 1 (count (d/datoms @c {:index :eavt :components [17592186050100 :r/sig]}))))
           (d/release c))))))

(deftest a-tuple-holding-an-array-orders-by-content
  (testing "the property the index needs: two tuples with equal bytes are ONE
            value, two with different bytes are ordered and never equal. The old
            behaviour had both wrong at once — equal content compared unequal
            (different objects), and different content compared EQUAL (class
            names)."
    (is (zero? (value/compare-values [(ba 1 2) "a"] [(ba 1 2) "a"]))
        "equal content, distinct objects")
    (is (not (zero? (value/compare-values [(ba 1 2) "a"] [(ba 9 9) "a"])))
        "different content must not collapse")
    (is (= (- (value/compare-values [(ba 1) "a"] [(ba 2) "a"]))
           (value/compare-values [(ba 2) "a"] [(ba 1) "a"]))
        "antisymmetric, which a sorted set relies on")

    (testing "transitivity, over a shuffled corpus — a comparator that violates
              it corrupts a sorted set silently rather than throwing"
      (let [vs (vec (for [i (range 25)] [(ba (mod i 7) i) (str "v" (mod i 3))]))
            sorted (sort value/compare-values vs)]
        (is (every? (fn [[a b]] (not (pos? (value/compare-values a b))))
                    (partition 2 1 sorted))
            "the sorted sequence is non-decreasing under the comparator")))))

;; ---------------------------------------------------------------------------
;; Values with no order of their own.
;;
;; DataScript settles these with `(int-compare (ihash x) (ihash y))` and has for
;; years — `value-compare` in `datascript.db`. datahike inherited the shape of
;; that function but not its last two arms, so where DataScript ranks two
;; incomparable values, datahike compared CLASS NAMES: equal for two values of
;; one type, hence 0, hence one datom where the user wrote four.

#?(:clj
   (defn- many-conn
     "Schema-on-read, with `:obj` DECLARED cardinality-many.

   The declaration matters and is easy to get wrong: without it the attribute is
   cardinality-ONE, so four values legitimately become one datom and a test that
   omits it measures nothing. A first version of this measurement did exactly
   that and reported data loss for `:db.type/long`."
     []
     (let [cfg {:store {:backend :memory :id (java.util.UUID/randomUUID)}
                :keep-history? false :schema-flexibility :read}]
       (d/create-database cfg)
       (let [c (d/connect cfg)]
         (d/transact c [{:db/ident :obj :db/cardinality :db.cardinality/many}])
         c))))

#?(:clj
   (defn- stored [vals]
     (let [c (many-conn)]
       (try
         (d/transact c [{:db/id 17592186050100 :obj vals}])
         (count (d/datoms @c {:index :eavt :components [17592186050100 :obj]}))
         (finally (d/release c))))))

#?(:clj
   (deftest values-without-an-order-are-ranked-not-merged
     (testing "each of these stored ONE datom before: the comparator had no answer
            and said 0, which a sorted set reads as a duplicate."
       (is (= 4 (stored [{:a 1} {:b 2} {:c 3} {:d 4}])) "maps")
       (is (= 4 (stored [#{1} #{2} #{3} #{4}])) "sets")
       (is (= 4 (stored (vec (repeatedly 4 #(Object.))))) "opaque java objects")
       (is (= 4 (stored (vec (map atom (range 4))))) "atoms — an in-memory cache of
                                                   mutable cells is a real use
                                                   for schema-on-read + :memory")

       (testing "and mixed types in one attribute, which schema-on-read permits.
              `(compare 1 \"x\")` throws, and only `cmp-nil` caught it — so the
              same pair ordered fine through a slice and crashed through
              `cmp-datoms-avet-quick`."
         (is (= 4 (stored [1 "x" :k {:a 1}]))))

       (testing "controls: types that always worked must be unaffected"
         (is (= 4 (stored [1 2 3 4])))
         (is (= 4 (stored ["a" "b" "c" "d"])))))))

(deftest equality-is-decided-by-equality-never-by-a-hash
  (testing "a hash only ranks values already known to be unequal. It never
            decides that two are the same."
    #?(:clj (is (= 2 (stored [{:a 1} {:b 2} {:a 1} {:b 2}]))
                "four values, two distinct: equal maps still deduplicate"))
    (is (zero? (value/compare-values {:a 1} {:a 1})) "distinct but equal maps")
    (is (zero? (value/compare-values #{1 2} #{2 1})) "sets ignore insertion order")
    (is (not (zero? (value/compare-values {:a 1} {:b 2}))))

    ;; A bare `Object` has no cljs equivalent — `js/Object` is a constructor
    ;; with value-ish semantics rather than the opaque identity this asserts.
    #?(:clj
       (testing "an opaque object is equal to itself and ordered against another"
         (let [a (Object.) b (Object.)]
           (is (zero? (value/compare-values a a)))
           (is (not (zero? (value/compare-values a b)))))))

    (testing "different types are ordered by type name — a tie-break that is
              only valid BECAUSE the types differ"
      (is (not (zero? (value/compare-values {:a 1} 5))))
      (is (= (- (value/compare-values {:a 1} 5)) (value/compare-values 5 {:a 1}))))))

#?(:clj
   (deftest a-hash-collision-refuses-rather-than-dropping-a-value
     (testing "32 bits collide somewhere in a few tens of thousands of values, and
            returning 0 there would silently drop one.

            Forced with two objects whose `hash` is equal by construction but
            which are not `=`."
       (let [fixed (fn [] (reify Object (hashCode [_] 42)))
             a (fixed) b (fixed)]
         (is (= 42 (hash a) (hash b)) "precondition: the hashes really do collide")
         (is (not (= a b)) "and the values really are distinct")
         (is (zero? (value/compare-values a a)) "self is still equal")
         (is (= :datahike/incomparable-values
                (try (value/compare-values a b) ::no-throw
                     (catch clojure.lang.ExceptionInfo e (:error (ex-data e)))))
             "distinct values with colliding hashes are refused, not merged")))))

#?(:cljs
   (deftest a-bigint-orders-by-value
     (testing "`cljs.core/compare` has no order for a BigInt, and `cljs.core/hash`
            gives a new number on every call"
       (let [b js/BigInt
             values [(b 3) 2 (b "12345678901234567890") (b -10) 5 (b 5) -1.5]]
         (is (= ["-10" "-1.5" "2" "3" "5" "5" "12345678901234567890"]
                (map str (sort value/compare-values values))))
         (is (= 6 (count (into (sorted-set-by value/compare-values) values)))
             "5 and 5n are one value")))

     (testing "a datom holding a BigInt hashes by its value"
       (let [d #(dd/datom 17592186050001 :n (js/BigInt "12345678901234567890") 536870913)]
         (is (= (hash (d)) (hash (d))))))))
