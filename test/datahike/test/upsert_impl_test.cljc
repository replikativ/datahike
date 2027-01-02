(ns datahike.test.upsert-impl-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer        [is deftest testing]])
   [datahike.test.utils :refer [setup-db conn-id] :as utils]
   [datahike.constants :as const]
   [datahike.db :as db]
   [datahike.migrate.fs :as fs]
   [datahike.api :as d]))

(defn connect []
  (let [cfg  {:schema-flexibility :read
              :store {:backend :memory :id (random-uuid)}
              :initial-tx         []}
        _    (d/delete-database cfg)
        _    (d/create-database cfg)]
    (d/connect cfg)))

(deftest datahike-upsert
  (testing "IndexNode"
    (let [txs  (vec (for [i (range 1000)]
                      {:name (str "Peter" i)
                       :age  i}))
          conn (connect)]
      (is (d/transact conn txs))
      (d/release conn)))

  (testing "simple upsert and history"
    (let [conn (connect)]
      ;; two transactions: within one, only the last value would be recorded
      (is (d/transact conn [[:db/add 17592186050199 :name "Peter"]]))
      (is (d/transact conn [[:db/add 17592186050199 :name "Ptr"]]))
      (is (not (d/datoms @conn :eavt 17592186050199 :name "Peter"))) ;; no history
      (is (d/datoms (d/history @conn) :eavt 17592186050199 :name "Peter"))
      (d/release conn)))

  (testing "transacting the same datoms twice should work with :avet"
    (let [txs [[:db/add 17592186050001 :age 44]
               [:db/add 17592186050002 :age 25]
               [:db/add 17592186050003 :age 11]]
          db (-> (db/empty-db {:age {:db/index true}})
                 (d/db-with txs)
                 ;; transacting again
                 (d/db-with txs))]
      (is (= [[17592186050003 :age 11]
              [17592186050002 :age 25]
              [17592186050001 :age 44]]
             (map #(utils/eav db %) (d/datoms db :avet :age)))))))

(deftest temporal-upsert
  (let [schema [{:db/ident       :name
                 :db/valueType   :db.type/string
                 :db/unique      :db.unique/identity
                 :db/index       true
                 :db/cardinality :db.cardinality/one}
                {:db/ident       :age
                 :db/valueType   :db.type/long
                 :db/cardinality :db.cardinality/one}]
        initial-tx (conj schema
                         {:name "Alice"
                          :age  25}
                         {:name "Bob"
                          :age  35})
        cfg {:store {:backend :memory
                     :id #uuid "70000000-0000-0000-0000-000000000007"}
             :schema-flexibility :read
             :initial-tx initial-tx}
        conn (setup-db cfg)
        query '[:find ?a ?t ?op
                :where
                [?e :name "Alice"]
                [?e :age ?a ?t ?op]]]
    (testing "when multiple transactions"
      (d/transact conn [[:db/add [:name "Alice"] :age 20]
                        [:db/add [:name "Bob"] :age 15]])
      (d/transact conn [[:db/add [:name "Alice"] :age 10]])
      (d/transact conn [[:db/add [:name "Alice"] :age 1]])
      (is (= #{[25 (+ const/tx0 1) true]
               [25 (+ const/tx0 4) false]
               [20 (+ const/tx0 4) true]
               [20 (+ const/tx0 5) false]
               [10 (+ const/tx0 5) true]
               [10 (+ const/tx0 6) false]
               [1 (+ const/tx0 6) true]}
             (d/q query (d/history @conn))))
      (d/release conn))
    (testing "when only one transaction"
      (let [conn (setup-db cfg)]
        (d/transact conn [[:db/add [:name "Alice"] :age 20]
                          [:db/add [:name "Bob"] :age 15]
                          [:db/add [:name "Alice"] :age 10]
                          [:db/add [:name "Alice"] :age 1]])
        ;; the transaction's net effect: 20 and 10 only passed through
        (is (= #{[25 (+ const/tx0 1) true]
                 [25 (+ const/tx0 4) false]
                 [1 (+ const/tx0 4) true]}
               (d/q query (d/history @conn))))
        (d/release conn)))))

(deftest upsert-read-handlers
  (let [config {:store {:backend :file :path (fs/temp-store-path! "dh-upsert-read-handlers") :id #uuid "ab1d0000-0000-0000-0000-000000000001"}
                :schema-flexibility :write
                :keep-history? false}
        schema [{:db/ident       :block/string
                 :db/valueType   :db.type/string
                 :db/cardinality :db.cardinality/one}
                {:db/ident       :block/children
                 :db/valueType   :db.type/ref
                 :db/index       true
                 :db/cardinality :db.cardinality/one}]
        _      (d/delete-database config)
        _      (d/create-database config)
        conn   (d/connect config)]
    (d/transact conn schema)
    (d/transact conn (vec (for [i (range 1000)]
                            {:db/id (+ 17592186050001 i) :block/children (+ 17592186050001 i)})))
    (d/release conn)

    (let [conn (d/connect config)]
      ;; Would fail if upsert read handlers are not present
      (is (d/datoms @conn :eavt))
      (d/release conn))

    (d/delete-database config)))
