(ns datahike.test.value-types-test
  "An attribute stores one representation of its type."
  (:require #?(:cljs [cljs.test :refer-macros [deftest is testing]]
               :clj  [clojure.test :refer [deftest is testing]])
            [datahike.schema :as ds]
            [datahike.api :as d]))

(deftest float-attributes-refuse-what-a-float-cannot-hold
  (is (= 0.5 #?(:clj (double (ds/conform-value :db.type/float 0.5))
                :cljs (ds/conform-value :db.type/float 0.5))))
  (is (nil? (ds/conform-value :db.type/float 0.1)))
  (is (nil? (ds/conform-value :db.type/float 1e300))))

#?(:clj
   (deftest conversions
     (doseq [[value-type v expected]
             [[:db.type/long   (int 5) 5]
              [:db.type/long   5N 5]
              [:db.type/long   9223372036854775808N nil]
              [:db.type/long   1.0 nil]
              [:db.type/double (float 0.5) 0.5]
              [:db.type/double 7 7.0]
              [:db.type/double 9007199254740993 nil]
              [:db.type/double 1M nil]
              [:db.type/float  0.5 (float 0.5)]
              [:db.type/float  ##Inf Float/POSITIVE_INFINITY]
              [:db.type/float  16777217 nil]
              [:db.type/bigint 5 5N]
              [:db.type/bigint (biginteger 5) 5N]
              [:db.type/bigdec 5 5M]
              [:db.type/bigdec 1.10M 1.10M]
              [:db.type/bigdec 0.5 nil]
              [:db.type/number (int 5) 5]
              [:db.type/number 0.1 0.1]
              [:db.type/number 1/3 1/3]
              [:db.type/boolean false false]
              [:db.type/string 5 nil]]]
       (testing [value-type v]
         (let [stored (ds/conform-value value-type v)]
           (is (= expected stored))
           (is (= (class expected) (class stored))))))
     (is (Float/isNaN (ds/conform-value :db.type/float ##NaN)))
     (is (= "-0.0" (str (ds/conform-value :db.type/float -0.0))))))

#?(:clj
   (deftest every-operation-stores-and-finds-the-declared-representation
     (let [cfg  {:store {:backend :memory :id (random-uuid)} :schema-flexibility :write}
           _    (d/create-database cfg)
           conn (d/connect cfg)
           v    (fn [e a] (get (d/pull @conn [a] e) a))]
       (try
         (d/transact conn [{:db/ident :x/name :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}
                           {:db/ident :x/double :db/valueType :db.type/double
                            :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                           {:db/ident :x/floats :db/valueType :db.type/float
                            :db/cardinality :db.cardinality/many}
                           {:db/ident :x/pair :db/valueType :db.type/tuple
                            :db/tupleTypes [:db.type/double :db.type/bigint]
                            :db/cardinality :db.cardinality/one :db/index true}
                           {:db/ident :x/point :db/valueType :db.type/tuple
                            :db/tupleType :db.type/float
                            :db/cardinality :db.cardinality/one}
                           {:db/ident :x/big :db/valueType :db.type/bigint
                            :db/cardinality :db.cardinality/one}])
         (d/transact conn [{:db/id 5000 :x/double 7 :x/floats [0.5 (float 0.25)] :x/big 1}])
         (is (instance? Double (v 5000 :x/double)))
         (is (every? #(instance? Float %) (v 5000 :x/floats)))
         (is (instance? clojure.lang.BigInt (v 5000 :x/big)))
         (testing "an upsert finds the entity by an equal number"
           (d/transact conn [{:x/double (float 7.0) :x/name "seven"}])
           (is (= "seven" (v 5000 :x/name))))
         (testing "the same value again changes nothing"
           (is (= 1 (count (:tx-data (d/transact conn [{:db/id 5000 :x/big (int 1)}]))))))
         (testing "compare-and-swap and retraction"
           (d/transact conn [[:db/cas 5000 :x/big (int 1) 2]])
           (is (= 2N (v 5000 :x/big)))
           (d/transact conn [[:db/retract 5000 :x/floats 0.5]])
           (is (= [(float 0.25)] (v 5000 :x/floats))))
         (testing "slots of a tuple"
           (d/transact conn [{:db/id 5000 :x/pair [1 2] :x/point [0.5 1]}])
           (is (= [Double clojure.lang.BigInt] (map class (v 5000 :x/pair))))
           (is (= [Float Float] (map class (v 5000 :x/point))))
           (is (= 1 (count (d/datoms @conn :avet :x/pair [1.0 2N]))))
           (is (thrown? Exception (d/transact conn [{:db/id 5000 :x/point [0.5 0.1]}])))
           (is (thrown? Exception (d/transact conn [{:db/id 5000 :x/pair [1.0 2.5]}]))))
         (testing "a refused value says what to do"
           (is (thrown-with-msg? Exception #"declare the attribute :db.type/double"
                                 (d/transact conn [{:db/id 5000 :x/floats 0.1}]))))
         (finally (d/release conn) (d/delete-database cfg))))))
