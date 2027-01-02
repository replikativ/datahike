(ns ^:no-doc datahike.integration-test
  "This namespace is the minimum test a Datahike backend needs to pass for compatibility assessment."
  (:require [clojure.test :refer [is]]
            [datahike.api :as d]))

(defn integration-test-fixture [config]
  (d/delete-database config)
  (d/create-database config)
  (let [conn (d/connect config)]
    (try
      (d/transact conn [{:db/ident :name
                         :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}
                        {:db/ident :age
                         :db/valueType :db.type/long
                         :db/cardinality :db.cardinality/one}])

    ;; lets add some data and wait for the transaction
      (d/transact conn [{:name  "Alice", :age   20}
                        {:name  "Bob", :age   30}
                        {:name  "Charlie", :age   40}
                        {:age 15}])
      (finally (d/release conn)))))

(defn integration-test [config]
  (let [conn (d/connect config)
        id   (into {} (d/q '[:find ?n ?e :where [?e :name ?n]] @conn))]
    ;; search the data
    (is (= #{[(id "Alice") "Alice" 20] [(id "Bob") "Bob" 30] [(id "Charlie") "Charlie" 40]}
           (d/q '[:find ?e ?n ?a
                  :where
                  [?e :name ?n]
                  [?e :age ?a]]
                @conn)))

    ;; add new entity data using a hash map
    (d/transact conn {:tx-data [{:db/id (id "Alice") :age 25}]})

    ;; if you want to work with queries like in
    ;; https://grishaev.me/en/datomic-query/,
    ;; you may use a hashmap
    (is (= #{[(id "Charlie") "Charlie" 40] [(id "Bob") "Bob" 30] [(id "Alice") "Alice" 25]}
           (d/q {:query '{:find [?e ?n ?a]
                          :where [[?e :name ?n]
                                  [?e :age ?a]]}
                 :args [@conn]})))

    ;; query the history of the data
    (is (= #{[20] [25]}
           (d/q '[:find ?a
                  :where
                  [?e :name "Alice"]
                  [?e :age ?a]]
                (d/history @conn))))

    ;; you might need to release the connection, e.g. for leveldb
    (is (= nil (d/release conn)))

    ;; database should exist
    (is (d/database-exists? config))

    ;; clean up the database if it is not needed any more
    (d/delete-database config)

    ;; database should not exist
    (is (not (d/database-exists? config)))))

