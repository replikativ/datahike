(ns datahike.test.query-prepared-rebind-test
  "A cached plan is rebound per call with the values of one-row input
   relations (execute/bind-plan-consts). A value it cannot bind soundly must
   leave the query to the relation path, never change the answer. Found by the
   :in binding differential harness."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [deftest is testing]]
      :clj  [clojure.test :as t :refer [deftest is testing]])
   [datahike.api :as d]
   [datahike.query :as dq]))

(defn- test-db []
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :schema-flexibility :write}]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (d/transact conn [{:db/ident :uid :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                        {:db/ident :name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}
                        {:db/ident :nick :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}
                        {:db/ident :age :db/valueType :db.type/long
                         :db/cardinality :db.cardinality/one}])
      (d/transact conn [{:uid "u0" :name "alice" :nick "al" :age 30}
                        {:uid "u1" :name "bob" :age 40}])
      @conn)))

(defn- answers [query & args]
  (let [run (fn [planner?]
              (binding [dq/*disable-planner* (not planner?)
                        dq/*query-result-cache?* false]
                (apply d/q query args)))]
    {:planner (run true) :base (run false)}))

(defn- same [x] {:planner x :base x})

(deftest an-attribute-variable-bound-by-a-one-row-input
  ;; The plan scans every attribute for a variable one; writing the one value
  ;; into the clause afterwards did not narrow the scan, so the planner
  ;; returned every attribute value of the entity.
  (let [db (test-db)]
    (is (= (same #{["alice"]})
           (answers '[:find ?v :in $ [?a ...] :where [?e ?a ?v] [?e :uid "u0"]] db [:name])))
    (is (= (same #{["alice"]})
           (answers '[:find ?v :in $ [?a ?w] :where [?e ?a ?v] [?e :uid ?w]] db [:name "u0"])))
    (is (= (same #{["alice"]})
           (answers '[:find ?v :in $ [[?a]] :where [?e ?a ?v] [?e :uid "u0"]] db [[:name]])))
    (is (= (same #{[:name "alice"]})
           (answers '[:find ?a ?v :in $ [?a ...] :where [?e ?a ?v] [?e :uid "u0"]] db [:name])))
    (testing "two values and a scalar were already right"
      (is (= (same #{["alice"] ["al"]})
             (answers '[:find ?v :in $ [?a ...] :where [?e ?a ?v] [?e :uid "u0"]] db [:name :nick])))
      (is (= (same #{["alice"]})
             (answers '[:find ?v :in $ ?a :where [?e ?a ?v] [?e :uid "u0"]] db :name))))))

(deftest a-non-integral-number-is-no-entity-id
  ;; The seek coerced any number to a long, so 1.0 and 1.50M found entity 1.
  (let [db (test-db)
        q '[:find ?i :in $ ?x :where [?x :db/ident ?i]]
        one (:planner (answers q db 1))]
    (is (seq one) "entity 1 has an ident, for reference")
    ;; in JavaScript 1.0 and 1 are the same number
    (doseq [x #?(:clj [1.0 1.50M 1.5] :cljs [1.5])]
      (is (= (same #{}) (answers q db x)) (pr-str x)))))

(deftest an-attribute-input-beside-an-inline-lookup-ref-is-folded
  ;; written into the clause before planning, like any scalar attribute input,
  ;; so the plan seeks the entity's one attribute
  (let [db (test-db)]
    (is (= (same #{["alice"]})
           (answers '[:find ?v :in $ ?a :where [[:uid "u0"] ?a ?v]] db :name)))))

(deftest a-transaction-input-constrains-a-merge
  ;; the merge checked the tx only while it was a variable
  (let [db (test-db)
        tx (d/q '[:find ?t . :where [?e :uid "u0"] [?e :nick _ ?t]] db)]
    (is (= (same #{["al"]})
           (answers '[:find ?v :in $ ?t :where [?e :uid "u0"] [?e :nick ?v ?t]] db tx)))
    (is (= (same #{})
           (answers '[:find ?v :in $ ?t :where [?e :uid "u0"] [?e :nick ?v ?t]] db (inc tx))))))
