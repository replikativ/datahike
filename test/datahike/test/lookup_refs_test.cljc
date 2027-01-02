(ns datahike.test.lookup-refs-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is are deftest testing]]
      :clj  [clojure.test :as t :refer        [is are deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as dq]
   [datahike.test.core-test :as tdc]
   [datahike.test.utils :as utils]))

#?(:cljs (def Throwable js/Error))

(deftest test-lookup-refs
  (let [db (d/db-with (db/empty-db {:name  {:db/unique :db.unique/identity}
                                    :email {:db/unique :db.unique/value}})
                      [{:db/id 17592186050001 :name "Ivan" :email "@1" :age 35}
                       {:db/id 17592186050002 :name "Petr" :email "@2" :age 22}])]

    (are [eid res] (= (tdc/entity-map db eid) res)
      [:name "Ivan"]   {:db/id 17592186050001 :name "Ivan" :email "@1" :age 35}
      [:email "@1"]    {:db/id 17592186050001 :name "Ivan" :email "@1" :age 35}
      [:name "Sergey"] nil
      [:name nil]      nil)

    (are [eid msg] (thrown-with-msg? Throwable msg (d/entity db eid))
      [:name]     #"Lookup ref should contain 2 elements"
      [:name 17592186050001 17592186050002] #"Lookup ref should contain 2 elements"
      [:age 10]   #"Lookup ref attribute should be marked as :db/unique")))

(deftest test-lookup-refs-transact
  (let [db (d/db-with (db/empty-db {:name    {:db/unique :db.unique/identity}
                                    :friend  {:db/valueType :db.type/ref}})
                      [{:db/id 17592186050001 :name "Ivan"}
                       {:db/id 17592186050002 :name "Petr"}])]
    (are [tx res] (= res (tdc/entity-map (d/db-with db tx) 17592186050001))
      ;; Additions
      [[:db/add [:name "Ivan"] :age 35]]
      {:db/id 17592186050001 :name "Ivan" :age 35}

      [{:db/id [:name "Ivan"] :age 35}]
      {:db/id 17592186050001 :name "Ivan" :age 35}

      [[:db/add 17592186050001 :friend [:name "Petr"]]]
      {:db/id 17592186050001 :name "Ivan" :friend {:db/id 17592186050002}}

      [[:db/add 17592186050001 :friend [:name "Petr"]]]
      {:db/id 17592186050001 :name "Ivan" :friend {:db/id 17592186050002}}

      [{:db/id 17592186050001 :friend [:name "Petr"]}]
      {:db/id 17592186050001 :name "Ivan" :friend {:db/id 17592186050002}}

      [{:db/id 17592186050002 :_friend [:name "Ivan"]}]
      {:db/id 17592186050001 :name "Ivan" :friend {:db/id 17592186050002}}

      ;; lookup refs are resolved at intermediate DB value
      [[:db/add 17592186050003 :name "Oleg"]
       [:db/add 17592186050001 :friend [:name "Oleg"]]]
      {:db/id 17592186050001 :name "Ivan" :friend {:db/id 17592186050003}}

      ;; CAS
      [[:db.fn/cas [:name "Ivan"] :name "Ivan" "Oleg"]]
      {:db/id 17592186050001 :name "Oleg"}

      [[:db/add 17592186050001 :friend 17592186050001]
       [:db.fn/cas 17592186050001 :friend [:name "Ivan"] 17592186050002]]
      {:db/id 17592186050001 :name "Ivan" :friend {:db/id 17592186050002}}

      [[:db/add 17592186050001 :friend 17592186050001]
       [:db.fn/cas 17592186050001 :friend 17592186050001 [:name "Petr"]]]
      {:db/id 17592186050001 :name "Ivan" :friend {:db/id 17592186050002}}

      ;; Retractions
      [[:db/add 17592186050001 :age 35]
       [:db/retract [:name "Ivan"] :age 35]]
      {:db/id 17592186050001 :name "Ivan"}

      [[:db/add 17592186050001 :friend 17592186050002]
       [:db/retract 17592186050001 :friend [:name "Petr"]]]
      {:db/id 17592186050001 :name "Ivan"}

      [[:db/add 17592186050001 :age 35]
       [:db.fn/retractAttribute [:name "Ivan"] :age]]
      {:db/id 17592186050001 :name "Ivan"}

      [[:db.fn/retractEntity [:name "Ivan"]]]
      {:db/id 17592186050001})

    (are [tx msg] (thrown-with-msg? Throwable msg (d/db-with db tx))
      [{:db/id [:name "Oleg"], :age 10}]
      #"Nothing found for entity id"

      [[:db/add [:name "Oleg"] :age 10]]
      #"Nothing found for entity id")))

(deftest test-lookup-refs-transact-multi
  (let [db (d/db-with (db/empty-db {:name    {:db/unique :db.unique/identity}
                                    :friends {:db/valueType :db.type/ref
                                              :db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :name "Ivan"}
                       {:db/id 17592186050002 :name "Petr"}
                       {:db/id 17592186050003 :name "Oleg"}
                       {:db/id 17592186050004 :name "Sergey"}])]
    (are [tx res] (= (tdc/entity-map (d/db-with db tx) 17592186050001) res)
      ;; Additions
      [[:db/add 17592186050001 :friends [:name "Petr"]]]
      {:db/id 17592186050001 :name "Ivan" :friends #{{:db/id 17592186050002}}}

      [[:db/add 17592186050001 :friends [:name "Petr"]]
       [:db/add 17592186050001 :friends [:name "Oleg"]]]
      {:db/id 17592186050001 :name "Ivan" :friends #{{:db/id 17592186050002} {:db/id 17592186050003}}}

      [{:db/id 17592186050001 :friends [:name "Petr"]}]
      {:db/id 17592186050001 :name "Ivan" :friends #{{:db/id 17592186050002}}}

      [{:db/id 17592186050001 :friends [[:name "Petr"]]}]
      {:db/id 17592186050001 :name "Ivan" :friends #{{:db/id 17592186050002}}}

      [{:db/id 17592186050001 :friends [[:name "Petr"] [:name "Oleg"]]}]
      {:db/id 17592186050001 :name "Ivan" :friends #{{:db/id 17592186050002} {:db/id 17592186050003}}}

      [{:db/id 17592186050001 :friends [17592186050002 [:name "Oleg"]]}]
      {:db/id 17592186050001 :name "Ivan" :friends #{{:db/id 17592186050002} {:db/id 17592186050003}}}

      [{:db/id 17592186050001 :friends [[:name "Petr"] 17592186050003]}]
      {:db/id 17592186050001 :name "Ivan" :friends #{{:db/id 17592186050002} {:db/id 17592186050003}}}

      ;; reverse refs
      [{:db/id 17592186050002 :_friends [:name "Ivan"]}]
      {:db/id 17592186050001 :name "Ivan" :friends #{{:db/id 17592186050002}}}

      [{:db/id 17592186050002 :_friends [[:name "Ivan"]]}]
      {:db/id 17592186050001 :name "Ivan" :friends #{{:db/id 17592186050002}}}

      [{:db/id 17592186050002 :_friends [[:name "Ivan"] [:name "Oleg"]]}]
      {:db/id 17592186050001 :name "Ivan" :friends #{{:db/id 17592186050002}}})))

;; A pair of values looks like a lookup ref when its first keyword happens to
;; name a unique attribute.
(deftest pairs-of-keywords-are-not-lookup-refs
  (let [db (d/db-with (db/empty-db {:name    {:db/unique :db.unique/identity}
                                    :tags    {:db/cardinality :db.cardinality/many}
                                    :friends {:db/valueType   :db.type/ref
                                              :db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :name "Ivan"}])
        tags (fn [value] (:tags (d/entity (d/db-with db [{:db/id 17592186050002 :tags value}]) 17592186050002)))]
    (doseq [value [[:name :age] #{:name :age} (list :name :age) [:name :age :name]]]
      (is (= #{:name :age} (tags value))))
    (is (= #{:name} (tags [:name]) (tags :name)))
    (testing "unlike in a ref, in either direction"
      (is (= [17592186050001] (map :v (d/datoms (d/db-with db [{:db/id 17592186050002 :friends [:name "Ivan"]}])
                                                :eavt 17592186050002 :friends))))
      (is (= [17592186050002] (map :v (d/datoms (d/db-with db [{:db/id 17592186050002 :_friends [:name "Ivan"]}])
                                                :eavt 17592186050001 :friends)))))))

(deftest lookup-refs-index-access
  (let [db (d/db-with (db/empty-db {:name    {:db/unique :db.unique/identity}
                                    :friends {:db/valueType :db.type/ref
                                              :db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :name "Ivan" :friends [17592186050002 17592186050003]}
                       {:db/id 17592186050002 :name "Petr" :friends 17592186050003}
                       {:db/id 17592186050003 :name "Oleg"}])]
    (are [index attrs datoms] (= (map (partial utils/eav db) (apply d/datoms db index attrs)) datoms)
      :eavt [[:name "Ivan"]]
      [[17592186050001 :friends 17592186050002] [17592186050001 :friends 17592186050003] [17592186050001 :name "Ivan"]]

      :eavt [[:name "Ivan"] :friends]
      [[17592186050001 :friends 17592186050002] [17592186050001 :friends 17592186050003]]

      :eavt [[:name "Ivan"] :friends [:name "Petr"]]
      [[17592186050001 :friends 17592186050002]]

      :aevt [:friends [:name "Ivan"]]
      [[17592186050001 :friends 17592186050002] [17592186050001 :friends 17592186050003]]

      :aevt [:friends [:name "Ivan"] [:name "Petr"]]
      [[17592186050001 :friends 17592186050002]]

      :avet [:friends [:name "Oleg"]]
      [[17592186050001 :friends 17592186050003] [17592186050002 :friends 17592186050003]]

      :avet [:friends [:name "Oleg"] [:name "Ivan"]]
      [[17592186050001 :friends 17592186050003]])

    (are [index attrs resolved-attrs] (= (vec (apply d/seek-datoms db index attrs))
                                         (vec (apply d/seek-datoms db index resolved-attrs)))
      :eavt [[:name "Ivan"]] [17592186050001]
      :eavt [[:name "Ivan"] :name] [17592186050001 :name]
      :eavt [[:name "Ivan"] :friends [:name "Oleg"]] [17592186050001 :friends 17592186050003]

      :aevt [:friends [:name "Petr"]] [:friends 17592186050002]
      :aevt [:friends [:name "Ivan"] [:name "Oleg"]] [:friends 17592186050001 17592186050003]

      :avet [:friends [:name "Oleg"]] [:friends 17592186050003]
      :avet [:friends [:name "Oleg"] [:name "Petr"]] [:friends 17592186050003 17592186050002])

    (are [attr start end datoms] (= (map (partial utils/eav db) (d/index-range db {:attrid attr :start start :end end})) datoms)
      :friends [:name "Oleg"] [:name "Oleg"]
      [[17592186050001 :friends 17592186050003] [17592186050002 :friends 17592186050003]]

      :friends [:name "Petr"] [:name "Petr"]
      [[17592186050001 :friends 17592186050002]]

      :friends [:name "Petr"] [:name "Oleg"]
      [[17592186050001 :friends 17592186050002] [17592186050001 :friends 17592186050003] [17592186050002 :friends 17592186050003]])))

(deftest test-lookup-refs-query
  (let [schema {:name   {:db/unique :db.unique/identity}
                :friend {:db/valueType :db.type/ref}}
        db (d/db-with (db/empty-db schema)
                      [{:db/id 17592186050001 :id 1 :name "Ivan" :age 11 :friend 17592186050002}
                       {:db/id 17592186050002 :id 2 :name "Petr" :age 22 :friend 17592186050003}
                       {:db/id 17592186050003 :id 3 :name "Oleg" :age 33}])]
    (is (= (set (d/q '[:find ?e ?v
                       :in $ ?e
                       :where [?e :age ?v]]
                     db [:name "Ivan"]))
           #{[[:name "Ivan"] 11]}))

    (is (= (set (d/q '[:find [?v ...]
                       :in $ [?e ...]
                       :where [?e :age ?v]]
                     db [[:name "Ivan"] [:name "Petr"]]))
           #{11 22}))

    (is (= (set (d/q '[:find [?e ...]
                       :in $ ?v
                       :where [?e :friend ?v]]
                     db [:name "Petr"]))
           #{17592186050001}))

    (is (= (set (d/q '[:find [?e ...]
                       :in $ [?v ...]
                       :where [?e :friend ?v]]
                     db [[:name "Petr"] [:name "Oleg"]]))
           #{17592186050001 17592186050002}))

    (is (= (d/q '[:find ?e ?v
                  :in $ ?e ?v
                  :where [?e :friend ?v]]
                db [:name "Ivan"] [:name "Petr"])
           #{[[:name "Ivan"] [:name "Petr"]]}))

    (is (= (d/q '[:find ?e ?v
                  :in $ [?e ...] [?v ...]
                  :where [?e :friend ?v]]
                db [[:name "Ivan"] [:name "Petr"] [:name "Oleg"]]
                [[:name "Ivan"] [:name "Petr"] [:name "Oleg"]])
           #{[[:name "Ivan"] [:name "Petr"]]
             [[:name "Petr"] [:name "Oleg"]]}))

    (is (= (d/q '[:find ?e
                  :in $ [?e ...]
                  :where [?e :friend 17592186050003]]
                db [17592186050001 17592186050002 17592186050003 "A"])
           #{[17592186050002]}))

    (let [db2 (d/db-with (db/empty-db schema)
                         [{:db/id 17592186050003 :name "Ivan" :id 3}
                          {:db/id 17592186050001 :name "Petr" :id 1}
                          {:db/id 17592186050002 :name "Oleg" :id 2}])]
      (is (= (d/q '[:find ?e ?e1 ?e2
                    :in $1 $2 [?e ...]
                    :where [$1 ?e :id ?e1]
                    [$2 ?e :id ?e2]]
                  db db2 [[:name "Ivan"] [:name "Petr"] [:name "Oleg"]])
             #{[[:name "Ivan"] 1 3]
               [[:name "Petr"] 2 1]
               [[:name "Oleg"] 3 2]})))

    (testing "inline refs"
      (is (= (d/q '[:find ?v
                    :where [[:name "Ivan"] :friend ?v]]
                  db)
             #{[17592186050002]}))

      (is (= (d/q '[:find ?e
                    :where [?e :friend [:name "Petr"]]]
                  db)
             #{[17592186050001]}))

      (is (thrown-with-msg? Throwable #"Nothing found for entity id"
                            (d/q '[:find ?e
                                   :where [[:name "Valery"] :friend ?e]]
                                 db))))))

(deftest a-list-is-a-lookup-ref
  ;; As in Datomic: a lookup ref may be a list as well as a vector, as a query
  ;; input, on both query engines.
  (let [db (d/db-with (db/empty-db {:name   {:db/unique :db.unique/identity}
                                    :friend {:db/valueType :db.type/ref}})
                      [{:db/id 17592186050001 :name "Ivan" :age 35}
                       {:db/id 17592186050002 :name "Petr" :friend 17592186050001}])
        by-entity '[:find ?a :in $ ?e :where [?e :age ?a]]
        by-value  '[:find ?n :in $ ?f :where [?e :friend ?f] [?e :name ?n]]]
    (doseq [planner-off? [false true]]
      (testing (str "disable-planner " planner-off?)
        (binding [dq/*disable-planner* planner-off?]
          (is (= #{[35]} (d/q by-entity db (list :name "Ivan"))))
          (is (= #{[35]} (d/q by-entity db [:name "Ivan"])))
          (is (= #{["Petr"]} (d/q by-value db (list :name "Ivan")))))))))
