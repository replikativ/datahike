(ns datahike.test.result-cache-eligibility-test
  (:require
   #?(:cljs [cljs.test :refer-macros [is deftest]]
      :clj [clojure.test :refer [is deftest]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.metrics :as metrics]
   [datahike.query :as dq]))

(defn- test-db []
  (d/db-with (db/empty-db) [[:db/add 17592186050001 :c/id "t1"]]))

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

(deftest reconstructed-forms-deliver-the-current-literal
  (let [database (test-db)
        a (vector 4321) b (vector 4321)
        observe (fn [_ x] (identical? a x))
        via-call (fn [x] {:find '[?r .] :in '[$ ?f]
                          :where ['[_ :c/id ?n] [(list '?f '?n x) '?r]]})
        via-rule (fn [x] {:find '[?r .] :in '[$ % ?f]
                          :where ['[_ :c/id ?n] (list 'check '?f '?n x '?r)]})
        rules '[[(check ?f ?n ?x ?r) [(?f ?n ?x) ?r]]]
        via-aggregate (fn [x] {:find [(list 'aggregate '?f x '?n) '.]
                               :in '[$ ?f] :where '[[_ :c/id ?n]]})]
    (doseq [legacy? [true false] cache? [true false]]
      (binding [dq/*disable-planner* legacy? dq/*query-result-cache?* cache?]
        (doseq [[form args] [[via-call [observe]] [via-rule [rules observe]]
                             [via-aggregate [(fn [x _] (identical? a x))]]]]
          (let [plans (atom [])]
            (with-redefs [metrics/query-planning! (fn [_ event _] (swap! plans conj event))]
              (is (= [true false true]
                     (mapv #(apply d/q (form %) database args) [a b a]))))
            (when (and (not legacy?) (or (identical? form via-call) (identical? form via-rule)))
              (is (= [:hit :hit] (vec (rest @plans)))))))))))

(deftest parsed-aggregate-preserves-fixed-arguments
  (let [database (test-db)
        query (fn [x] {:find [['aggregate '?f x '?n] '.]
                       :in '[$ ?f] :where '[[_ :c/id ?n]]})]
    (doseq [allocate [#(vector 1234) #(symbol "_")]]
      (let [a (allocate) b (allocate)
            observe (fn [x _] (identical? a x))]
        (is (= [true false] (mapv #(d/q (query %) database observe) [a b])))))))

(deftest independent-components-read-the-current-clauses
  (let [database (d/db-with (test-db) [[:db/add 17592186050002 :c/other "other"]])
        a (vector 4321) b (vector 4321)
        observe (fn [_ x] (identical? a x))
        query (fn [x] {:find '[?id ?r] :in '[$ ?f]
                       :where ['[_ :c/id ?id] '[_ :c/other ?n] [(list '?f '?n x) '?r]]})]
    (binding [dq/*disable-planner* false dq/*query-result-cache?* false]
      (is (= [#{["t1" true]} #{["t1" false]}]
             (mapv #(d/q (query %) database observe) [a b]))))))
