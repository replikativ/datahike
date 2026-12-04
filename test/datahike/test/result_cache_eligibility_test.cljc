(ns datahike.test.result-cache-eligibility-test
  (:require
   #?(:cljs [cljs.test :refer-macros [is deftest]]
      :clj [clojure.test :refer [is deftest]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as dq]))

(defn- test-db []
  (d/db-with (db/empty-db) [[:db/add 1 :c/id "t1"]]))

(deftest functions-can-observe-equal-inputs-separately
  (let [database (test-db)
        a (vector 1234) b (vector 1234)
        f #(identical? a %)
        q '[:find ?r . :in $ ?f ?x :where [_ :c/id "t1"] [(?f ?x) ?r]]
        same '[:find ?r . :in $ ?a ?b :where [_ :c/id "t1"] [(identical? ?a ?b) ?r]]]
    (doseq [legacy? [true false]]
      (binding [dq/*disable-planner* legacy?]
        (is (= [true false] (mapv #(d/q q database f %) [a b])))
        (is (= [true false] (mapv #(d/q same database a %) [a b])))))))

(deftest only-value-based-query-forms-populate-the-result-cache
  (let [database (test-db)]
    (doseq [[query args] [['[:find ?v :where [_ :c/id _] [(rand) ?v]] []]
                          ['[:find (sample 1 ?id) :where [_ :c/id ?id]] []]
                          ['[:find ?id :in $ ?p :where [_ :c/id ?id] (not [(?p ?id)])]
                           [(constantly false)]]
                          ['[:find ?id :in $ % :where (chosen ?id)]
                           ['[[(chosen ?id) [_ :c/id ?id] [(some? ?id)]]]]]]]
      (let [before @dq/query-result-cache]
        (apply d/q query database args)
        (is (identical? before @dq/query-result-cache) (pr-str query))))))

#?(:clj
   (deftest mutable-number-input-is-evaluated-again
     (let [database (test-db)
           n (java.util.concurrent.atomic.AtomicInteger. 0)
           query '[:find ?zero . :in $ ?n :where [(zero? ?n) ?zero]]]
       (is (true? (d/q query database n)))
       (.incrementAndGet n)
       (is (false? (d/q query database n))))))

(deftest a-source-qualified-callback-executes-on-every-call
  (let [database (test-db)
        query '[:find ?x . :in $ ?f :where [_ :c/id ?id] [$ (?f ?id) ?x]]]
    (doseq [legacy? [true false]]
      (let [calls (atom 0)
            callback (fn [_] (swap! calls inc))]
        (binding [dq/*disable-planner* legacy?]
          (is (= [1 2] (repeatedly 2 #(d/q query database callback)))))))))
