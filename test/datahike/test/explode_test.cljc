(ns datahike.test.explode-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is are deftest testing]]
      :clj  [clojure.test :as t :refer        [is are deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.test.utils :as dtu]
   [datahike.test.core-test]))

#?(:cljs
   (def Throwable js/Error))

;; JVM-only: written against the synchronous API. On cljs create-database
;; returns a channel (and d/transact throws), so this needs an async port.
#?(:clj
   (deftest test-explode
     (doseq [coll [["Devil" "Tupen"]
                   #{"Devil" "Tupen"}
                   '("Devil" "Tupen")
                   (to-array ["Devil" "Tupen"])]]
       (testing coll
         (let [conn (dtu/setup-db {:initial-tx [{:db/ident :aka
                                                 :db/valueType :db.type/string
                                                 :db/cardinality :db.cardinality/many}
                                                {:db/ident :also
                                                 :db/valueType :db.type/string
                                                 :db/cardinality :db.cardinality/many}]})]
           (d/transact conn {:tx-data [{:name  "Ivan"
                                        :age   16
                                        :aka   coll
                                        :also  "ok"}]})
           (is (= (d/q '[:find  ?n ?a
                         :where
                         [?e :name ?n]
                         [?e :age ?a]]
                       @conn)
                  #{["Ivan" 16]}))
           (is (= (d/q '[:find  ?v
                         :where [_ :also ?v]]
                       @conn)
                  #{["ok"]}))
           (is (= (d/q '[:find  ?v
                         :where [_ :aka ?v]]
                       @conn)
                  #{["Devil"] ["Tupen"]})))))))

(deftest test-explode-ref
  (let [db0 (db/empty-db {:children {:db/valueType :db.type/ref
                                     :db/cardinality :db.cardinality/many}})]
    (let [db (d/db-with db0 [{:db/id -1, :name "Ivan", :children [-2 -3]}
                             {:db/id -2, :name "Petr"}
                             {:db/id -3, :name "Evgeny"}])]
      (is (= (d/q '[:find ?n
                    :where [_ :children ?e]
                    [?e :name ?n]] db)
             #{["Petr"] ["Evgeny"]})))

    (let [db (d/db-with db0 [{:db/id -1, :name "Ivan"}
                             {:db/id -2, :name "Petr", :_children -1}
                             {:db/id -3, :name "Evgeny", :_children -1}])]
      (is (= (d/q '[:find ?n
                    :where [_ :children ?e]
                    [?e :name ?n]] db)
             #{["Petr"] ["Evgeny"]})))

    (is (thrown-with-msg? Throwable
                          #"Bad attribute :_parent: reverse attribute name requires \{:db/valueType :db.type/ref\} in schema"
                          (d/db-with db0 [{:name "Sergey" :_parent 1}])))))

(deftest test-explode-nested-maps
  (let [schema {:profile {:db/valueType :db.type/ref}}
        db     (db/empty-db schema)]
    (are [tx res] (= (dtu/short-ids (d/q '[:find ?e ?a ?v
                                           :where [?e ?a ?v]]
                                         (d/db-with db tx))) res)
      [{:db/id 5 :name "Ivan" :profile {:db/id 7 :email "@2"}}]
      #{[5 :name "Ivan"] [5 :profile 7] [7 :email "@2"]}

      [{:name "Ivan" :profile {:email "@2"}}]
      #{[2 :name "Ivan"] [2 :profile 3] [3 :email "@2"]}

      [{:profile {:email "@2"}}] ;; issue #59
      #{[2 :profile 3] [3 :email "@2"]}

      [{:email "@2" :_profile {:name "Ivan"}}]
      #{[2 :email "@2"] [3 :name "Ivan"] [3 :profile 2]}))

  (testing "multi-valued"
    (let [schema {:profile {:db/valueType :db.type/ref
                            :db/cardinality :db.cardinality/many}}
          db     (db/empty-db schema)]
      (are [tx res] (= (dtu/short-ids (d/q '[:find ?e ?a ?v
                                             :where [?e ?a ?v]]
                                           (d/db-with db tx))) res)
        [{:db/id 5 :name "Ivan" :profile {:db/id 7 :email "@2"}}]
        #{[5 :name "Ivan"] [5 :profile 7] [7 :email "@2"]}

        [{:db/id 5 :name "Ivan" :profile [{:db/id 7 :email "@2"} {:db/id 8 :email "@3"}]}]
        #{[5 :name "Ivan"] [5 :profile 7] [7 :email "@2"] [5 :profile 8] [8 :email "@3"]}

        [{:name "Ivan" :profile {:email "@2"}}]
        #{[2 :name "Ivan"] [2 :profile 3] [3 :email "@2"]}

        [{:name "Ivan" :profile [{:email "@2"} {:email "@3"}]}]
        #{[2 :name "Ivan"] [2 :profile 3] [3 :email "@2"] [2 :profile 4] [4 :email "@3"]}

        [{:email "@2" :_profile {:name "Ivan"}}]
        #{[2 :email "@2"] [3 :name "Ivan"] [3 :profile 2]}

        [{:email "@2" :_profile [{:name "Ivan"} {:name "Petr"}]}]
        #{[2 :email "@2"] [3 :name "Ivan"] [3 :profile 2] [4 :name "Petr"] [4 :profile 2]}))))

(deftest test-circular-refs
  (let [schema {:comp {:db/valueType   :db.type/ref
                       :db/cardinality :db.cardinality/many
                       :db/isComponent true}}
        db     (d/db-with (db/empty-db schema)
                          [{:db/id 1, :comp [{:name "C"}]}])]
    (is (= (dtu/short-ids (mapv (juxt :e :a :v) (d/datoms db :eavt)))
           [[1 :comp 2]
            [2 :name "C"]])))

  (let [schema {:comp {:db/valueType   :db.type/ref
                       :db/cardinality :db.cardinality/many}}
        db     (d/db-with (db/empty-db schema)
                          [{:db/id 1, :comp [{:name "C"}]}])]
    (is (= (dtu/short-ids (mapv (juxt :e :a :v) (d/datoms db :eavt)))
           [[1 :comp 2]
            [2 :name "C"]])))

  (let [schema {:comp {:db/valueType   :db.type/ref
                       :db/isComponent true}}
        db     (d/db-with (db/empty-db schema)
                          [{:db/id 1, :comp {:name "C"}}])]
    (is (= (dtu/short-ids (mapv (juxt :e :a :v) (d/datoms db :eavt)))
           [[1 :comp 2]
            [2 :name "C"]])))

  (let [schema {:comp {:db/valueType   :db.type/ref}}
        db     (d/db-with (db/empty-db schema)
                          [{:db/id 1, :comp {:name "C"}}])]
    (is (= (dtu/short-ids (mapv (juxt :e :a :v) (d/datoms db :eavt)))
           [[1 :comp 2]
            [2 :name "C"]]))))

