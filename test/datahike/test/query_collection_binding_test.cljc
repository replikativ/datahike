(ns datahike.test.query-collection-binding-test
  "Pins the result of collection and relation bindings, for `:in` inputs and
   for the output of a function clause. The values are fixed here, so a change
   to how these bindings are built must keep them."
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer        [is deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]))

(defn- thrown-msg [f]
  (try (f) nil
       (catch #?(:clj Exception :cljs :default) e
         (ex-message e))))

(deftest test-in-collection-binding
  (testing "scalar collection"
    (is (= #{[17592186050001] [17592186050002] [17592186050003]} (d/q '[:find ?x :in [?x ...]] [17592186050001 17592186050002 17592186050003])))
    (is (= #{[17592186050001] [17592186050002]} (d/q '[:find ?x :in [?x ...]] [17592186050001 17592186050002 17592186050002 17592186050001]))
        "duplicate values give one row in a set result")
    (is (= #{[nil] [17592186050001]} (d/q '[:find ?x :in [?x ...]] [nil 17592186050001]))
        "a nil value is a value")
    (is (= #{} (d/q '[:find ?x :in [?x ...]] []))))
  (testing "tuple collection"
    (is (= #{[17592186050001 :a] [17592186050002 :b]} (d/q '[:find ?a ?b :in [[?a ?b] ...]] [[17592186050001 :a] [17592186050002 :b]])))
    (is (= #{[17592186050001 :a]} (d/q '[:find ?a ?b :in [[?a ?b] ...]] [[17592186050001 :a] [17592186050001 :a]])))
    (is (= #{[17592186050001 :a] [17592186050002 nil]} (d/q '[:find ?a ?b :in [[?a ?b] ...]] [[17592186050001 :a] [17592186050002 nil]])))
    (is (= #{[17592186050001 :a]} (d/q '[:find ?a ?b :in [[?a ?b] ...]] [[17592186050001 :a :extra]]))
        "extra items of a tuple are ignored")
    (is (= #{[17592186050001 :a] [17592186050002 :b]} (d/q '[:find ?a ?b :in [[?a ?b] ...]] (list [17592186050001 :a] (list 17592186050002 :b))))
        "a tuple can be any sequence")
    (is (= #{[17592186050001] [17592186050002]} (d/q '[:find ?a :in [[?a _] ...]] [[17592186050001 :a] [17592186050002 :b]]))
        "an ignored column")
    (is (= #{[17592186050001 17592186050002 17592186050003]} (d/q '[:find ?a ?b ?c :in [[?a ?b ?c] ...]] [[17592186050001 17592186050002 17592186050003]]))))
  (testing "nested and mixed shapes"
    (is (= #{[17592186050001 :a] [17592186050001 :b] [17592186050002 :c]}
           (d/q '[:find ?a ?b :in [[?a [?b ...]] ...]] [[17592186050001 [:a :b]] [17592186050002 [:c]]])))
    (is (= #{[17592186050001]} (d/q '[:find ?x :in [[?x ...] ...]] [[17592186050001] [17592186050001]]))))
  (testing "tuple of the wrong length"
    (is (some? (thrown-msg #(d/q '[:find ?a ?b :in [[?a ?b] ...]] [[17592186050001 :a] [17592186050002]])))
        "a short tuple is an error")
    (is (re-find #"Not enough elements"
                 (thrown-msg #(d/q '[:find ?a ?b :in [[?a ?b] ...]] [[17592186050001 :a] [17592186050002]])))))
  (testing "a value that is not a collection"
    (is (re-find #"Cannot bind value"
                 (thrown-msg #(d/q '[:find ?x :in [?x ...]] 17592186050001))))
    (is (re-find #"Cannot bind value"
                 (thrown-msg #(d/q '[:find ?a ?b :in [[?a ?b] ...]] [17592186050001 17592186050002])))))
  (testing "a bound variable is unified"
    (is (= #{[17592186050002 17592186050002]} (d/q '[:find ?x ?y :in [?x ...] [?y ...] :where [(= ?x ?y)]] [17592186050001 17592186050002] [17592186050002 17592186050003])))))

(deftest test-in-tuple-and-relation-binding
  (is (= #{[17592186050001 :a]} (d/q '[:find ?a ?b :in [?a ?b]] [17592186050001 :a])))
  (is (= #{[17592186050001 :a] [17592186050002 :b]} (d/q '[:find ?a ?b :in [[?a ?b]]] [[17592186050001 :a] [17592186050002 :b]])))
  (is (= #{[17592186050001 :a] [17592186050002 :b]} (d/q '[:find ?a ?b :in [[?a ?b] ...]] [[17592186050001 :a] [17592186050002 :b]]))))

(deftest test-function-output-binding
  (testing "collection of scalars"
    (is (= #{[17592186050001] [17592186050002] [17592186050003]} (d/q '[:find ?x :in ?c :where [(identity ?c) [?x ...]]] [17592186050001 17592186050002 17592186050003])))
    (is (= #{[nil] [17592186050001]} (d/q '[:find ?x :in ?c :where [(identity ?c) [?x ...]]] [nil 17592186050001]))))
  (testing "collection of tuples, one function call per row"
    (is (= #{[17592186050001 :a] [17592186050002 :b]}
           (d/q '[:find ?a ?b :in [?c ...] :where [(identity ?c) [[?a ?b] ...]]]
                [[[17592186050001 :a]] [[17592186050002 :b]]])))
    (is (= #{[17592186050001 :a] [17592186050002 :b] [17592186050002 :c]}
           (d/q '[:find ?a ?b :in [?k ...] :where [(identity ?k) [[?a ?b] ...]]]
                [[[17592186050001 :a] [17592186050002 :b]] [[17592186050002 :c] [17592186050001 :a]]])))
    (is (= #{[0 17592186050001 :a] [0 17592186050002 :b] [17592186050001 17592186050003 :c]}
           (d/q '[:find ?i ?a ?b :in [[?i ?c] ...]
                  :where [(identity ?c) [[?a ?b] ...]]]
                [[0 [[17592186050001 :a] [17592186050002 :b]]] [17592186050001 [[17592186050003 :c]]]]))
        "the output joins each input row with its own results"))
  (testing "a nil result drops the row; an empty result drops the row"
    (is (= #{[17592186050001 :a]}
           (d/q '[:find ?i ?a :in [[?i ?c] ...] :where [(identity ?c) [?a ...]]]
                [[17592186050001 [:a]] [17592186050002 nil] [17592186050003 []]])))
    (is (= #{} (d/q '[:find ?x :in ?c :where [(identity ?c) [?x ...]]] []))))
  (testing "a tuple of the wrong length"
    (is (re-find #"Not enough elements"
                 (thrown-msg #(d/q '[:find ?a ?b :in ?c :where [(identity ?c) [[?a ?b] ...]]]
                                   [[17592186050001 :a] [17592186050002]])))))
  (testing "the output names a variable that the row binds: unification"
    (is (= #{[17592186050002]}
           (d/q '[:find ?x :in [?x ...] ?c :where [(identity ?c) [?x ...]]] [17592186050001 17592186050002] [17592186050002 17592186050003])))
    (is (= #{[17592186050001 :a]}
           (d/q '[:find ?a ?b :in [[?a ?b] ...] ?c
                  :where [(identity ?c) [[?a ?b] ...]]]
                [[17592186050001 :a] [17592186050003 :z]] [[17592186050001 :a] [17592186050002 :b]]))))
  (testing "a binding that is a scalar, a tuple, a relation"
    (is (= #{[17592186050001 :a]} (d/q '[:find ?a ?b :in ?c :where [(identity ?c) [?a ?b]]] [17592186050001 :a])))
    (is (= #{[17592186050001 :a] [17592186050002 :b]} (d/q '[:find ?a ?b :in ?c :where [(identity ?c) [[?a ?b]]]] [[17592186050001 :a] [17592186050002 :b]])))
    (is (= #{[17592186050003]} (d/q '[:find ?x :in ?c :where [(identity ?c) ?x]] 17592186050003)))))

(deftest test-function-output-binding-over-data
  (let [db (-> (db/empty-db {})
               (d/db-with [{:db/id 17592186050001 :name "a" :age 10}
                           {:db/id 17592186050002 :name "b" :age 20}
                           {:db/id 17592186050003 :name "c" :age 20}]))]
    (is (= #{[17592186050001 10 10] [17592186050001 10 17592186050001] [17592186050002 20 20] [17592186050002 20 17592186050002] [17592186050003 20 20] [17592186050003 20 17592186050003]}
           (d/q '[:find ?e ?age ?x :in $ :where
                  [?e :age ?age]
                  [(vector ?age ?e) [?x ...]]]
                db))
        "a collection output per data row")
    (is (= #{[17592186050001 10 :a] [17592186050002 20 :b] [17592186050003 20 :b]}
           (d/q '[:find ?e ?age ?k :in $ :where
                  [?e :age ?age]
                  [(identity [[10 :a] [20 :b]]) [[?age ?k] ...]]]
                db))
        "a tuple output that joins on a variable the data row binds")))
