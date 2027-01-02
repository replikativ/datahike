(ns datahike.test.query-pull-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is are deftest testing]]
      :clj  [clojure.test :as t :refer        [is are deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]))

(def test-db (d/db-with (db/empty-db)
                        [{:db/id 17592186050001 :name "Petr" :age 44}
                         {:db/id 17592186050002 :name "Ivan" :age 25}
                         {:db/id 17592186050003 :name "Oleg" :age 11}]))

(deftest test-basics
  (are [find res] (= (set (d/q {:find find
                                :where '[[?e :age ?a]
                                         [(>= ?a 18)]]}
                               test-db))
                     res)
    '[(pull ?e [:name])]
    #{[{:name "Ivan"}] [{:name "Petr"}]}

    '[(pull ?e [*])]
    #{[{:db/id 17592186050002 :age 25 :name "Ivan"}] [{:db/id 17592186050001 :age 44 :name "Petr"}]}

    '[?e (pull ?e [:name])]
    #{[17592186050002 {:name "Ivan"}] [17592186050001 {:name "Petr"}]}

    '[?e ?a (pull ?e [:name])]
    #{[17592186050002 25 {:name "Ivan"}] [17592186050001 44 {:name "Petr"}]}

    '[?e ?a (pull ?e #{:name})]
    #{[17592186050002 25 {:name "Ivan"}] [17592186050001 44 {:name "Petr"}]}

    '[?e (pull ?e [:name]) ?a]
    #{[17592186050002 {:name "Ivan"} 25] [17592186050001 {:name "Petr"} 44]}))

(deftest test-var-pattern
  (are [find pattern res] (= (set (d/q {:find find
                                        :in   '[$ ?pattern]
                                        :where '[[?e :age ?a]
                                                 [(>= ?a 18)]]}
                                       test-db pattern))
                             res)
    '[(pull ?e ?pattern)] [:name]
    #{[{:name "Ivan"}] [{:name "Petr"}]}

    '[(pull ?e ?pattern)] #{:name}
    #{[{:name "Ivan"}] [{:name "Petr"}]}

    '[?e ?a ?pattern (pull ?e ?pattern)] [:name]
    #{[17592186050002 25 [:name] {:name "Ivan"}] [17592186050001 44 [:name] {:name "Petr"}]}))

;; not supported
#_(deftest test-multi-pattern
    (is (= (set (d/q '[:find ?e ?p (pull ?e ?p)
                       :in $ [?p ...]
                       :where [?e :age ?a]
                       [>= ?a 18]]
                     test-db [[:name] [:age]]))
           #{[17592186050002 [:name] {:name "Ivan"}]
             [17592186050002 [:age]  {:age 25}]
             [17592186050001 [:name] {:name "Petr"}]
             [17592186050001 [:age]  {:age 44}]})))

(deftest test-multiple-sources
  (let [db1 (d/db-with (db/empty-db) [{:db/id 17592186050001 :name "Ivan" :age 25}])
        db2 (d/db-with (db/empty-db) [{:db/id 17592186050001 :name "Petr" :age 25}])]
    (is (= (set (d/q '[:find ?e (pull $1 ?e [:name])
                       :in $1 $2
                       :where [$1 ?e :age 25]]
                     db1 db2))
           #{[17592186050001 {:name "Ivan"}]}))

    (is (= (set (d/q '[:find ?e (pull $2 ?e [:name])
                       :in $1 $2
                       :where [$2 ?e :age 25]]
                     db1 db2))
           #{[17592186050001 {:name "Petr"}]}))

    (testing "$ is default source"
      (is (= (set (d/q '[:find ?e (pull ?e [:name])
                         :in $1 $
                         :where [$ ?e :age 25]]
                       db1 db2))
             #{[17592186050001 {:name "Petr"}]})))))

(deftest test-find-spec
  (is (= (d/q '[:find (pull ?e [:name]) .
                :where [?e :age 25]]
              test-db)
         {:name "Ivan"}))
  (is (= (d/q '[:find (pull ?e #{:name}) .
                :where [?e :age 25]]
              test-db)
         {:name "Ivan"}))

  (is (= (set (d/q '[:find [(pull ?e [:name]) ...]
                     :where [?e :age ?a]]
                   test-db))
         #{{:name "Ivan"} {:name "Petr"} {:name "Oleg"}}))

  (is (= (d/q '[:find [?e (pull ?e [:name])]
                :where [?e :age 25]]
              test-db)
         [17592186050002 {:name "Ivan"}])))

(deftest test-find-spec-input
  (is (= (d/q '[:find (pull ?e ?p) .
                :in $ ?p
                :where [(ground 17592186050002) ?e]]
              test-db [:name])
         {:name "Ivan"}))
  (is (= (d/q '[:find (pull ?e ?p) .
                :in $ ?p
                :where [(ground 17592186050002) ?e]]
              test-db #{:name})
         {:name "Ivan"}))
  (is (= (d/q '[:find (pull ?e p) .
                :in $ p
                :where [(ground 17592186050002) ?e]]
              test-db [:name])
         {:name "Ivan"})))

(deftest test-aggregates
  (let [db (d/db-with (db/empty-db {:value {:db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :name "Petr" :value [10 20 30 40]}
                       {:db/id 17592186050002 :name "Ivan" :value [14 16]}
                       {:db/id 17592186050003 :name "Oleg" :value 1}])]
    (is (= (set (d/q '[:find ?e (pull ?e [:name]) (min ?v) (max ?v)
                       :where [?e :value ?v]]
                     db))
           #{[17592186050001 {:name "Petr"} 10 40]
             [17592186050002 {:name "Ivan"} 14 16]
             [17592186050003 {:name "Oleg"} 1 1]}))))

(deftest test-lookup-refs
  (let [db (d/db-with (db/empty-db {:name {:db/unique :db.unique/identity}})
                      [{:db/id 17592186050001 :name "Petr" :age 44}
                       {:db/id 17592186050002 :name "Ivan" :age 25}
                       {:db/id 17592186050003 :name "Oleg" :age 11}])]
    (is (= (set (d/q '[:find ?ref ?a (pull ?ref [:db/id :name])
                       :in   $ [?ref ...]
                       :where [?ref :age ?a]
                       [(>= ?a 18)]]
                     db [[:name "Ivan"] [:name "Oleg"] [:name "Petr"]]))
           #{[[:name "Petr"] 44 {:db/id 17592186050001 :name "Petr"}]
             [[:name "Ivan"] 25 {:db/id 17592186050002 :name "Ivan"}]}))))

;; JVM-only: written against the synchronous API. On cljs create-database
;; returns a channel (and d/transact throws), so this needs an async port.
#?(:clj
   (deftest test-pull-retract-cache-invalidation
     (testing "Retracting an attr only referenced in pull invalidates the cache"
       (let [cfg {:store {:backend :memory :id (random-uuid)}
                  :schema-flexibility :write}
             _ (d/create-database cfg)
             conn (d/connect cfg)]
         (try
           (d/transact conn [{:db/ident :c/id
                              :db/valueType :db.type/string
                              :db/unique :db.unique/identity
                              :db/cardinality :db.cardinality/one}
                             {:db/ident :c/labels
                              :db/valueType :db.type/string
                              :db/cardinality :db.cardinality/many}])
           (d/transact conn [{:c/id "t1" :c/labels ["a" "b"]}])
           ;; Populate cache — :c/labels only in pull, not in :where
           (d/q '[:find [(pull ?c [:c/id :c/labels]) ...]
                  :where [?c :c/id]]
                @conn)
           ;; Retract one label
           (let [tx (d/transact conn [[:db/retract [:c/id "t1"] :c/labels "a"]])]
             (is (= ["b"]
                    (:c/labels (first (d/q '[:find [(pull ?c [:c/id :c/labels]) ...]
                                             :where [?c :c/id]]
                                           (:db-after tx)))))))
           (finally
             (d/release conn)
             (d/delete-database cfg)))))))
