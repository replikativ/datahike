(ns datahike.integration-test.return-map-test
  (:require [clojure.test :refer [deftest is use-fixtures]]
            [datahike.api :as d]))

(def config {:store {:backend :memory :id #uuid "0e7000a9-0000-0000-0000-000000000001"}})

(defn return-map-test-fixture [f]
  (d/delete-database config)
  (d/create-database config)
  (def conn (d/connect config))
  ;; the first transaction will be the schema we are using
  (d/transact conn [{:db/ident :name
                     :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one}
                    {:db/ident :age
                     :db/valueType :db.type/long
                     :db/cardinality :db.cardinality/one}])

  ;; lets add some data and wait for the transaction
  (d/transact conn [{:name  "Alice", :age   20}
                    {:name  "Bob", :age   30}
                    {:name  "Charlie", :age   40}])

  (f))

(use-fixtures :once return-map-test-fixture)

(defn- id [name]
  (d/q '[:find ?e . :in $ ?n :where [?e :name ?n]] @conn name))

(deftest return-keys-test
  ;; search the data
  (is (= #{{:entity (id "Bob") :name "Bob" :age 30}
           {:entity (id "Charlie") :name "Charlie" :age 40}
           {:entity (id "Alice") :name "Alice" :age 20}}
         (set (d/q '[:find ?e ?n ?a
                     :keys entity name age
                     :where
                     [?e :name ?n]
                     [?e :age ?a]]
                   @conn)))))

(deftest return-syms-test
  ;; search the data
  (is (= #{{'entity (id "Bob") 'name "Bob" 'age 30}
           {'entity (id "Charlie") 'name "Charlie" 'age 40}
           {'entity (id "Alice") 'name "Alice" 'age 20}}
         (set (d/q '[:find ?e ?n ?a
                     :syms entity name age
                     :where
                     [?e :name ?n]
                     [?e :age ?a]]
                   @conn)))))

(deftest return-strs-test
  ;; search the data
  (is (= #{{"entity" (id "Bob") "name" "Bob" "age" 30}
           {"entity" (id "Charlie") "name" "Charlie" "age" 40}
           {"entity" (id "Alice") "name" "Alice" "age" 20}}
         (set (d/q '[:find ?e ?n ?a
                     :strs entity name age
                     :where
                     [?e :name ?n]
                     [?e :age ?a]]
                   @conn)))))
