(ns datahike.test.attribute-refs.transact-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer        [is deftest testing]])
   [datahike.api :as d]
   #?(:cljs [clojure.core.async])
   [datahike.test.writer-fixture :as tx #?@(:cljs [:include-macros true])]
   [datahike.test.utils]
   [datahike.test.attribute-refs.utils :refer [ref-db ref-e0
                                               ref-config test-schema
                                               wrap-direct-datoms]]))

#?(:cljs (def Throwable js/Error))

(deftest test-with
  (let [datoms  [[1 :name "Ivan"]
                 [1 :name "Petr"]
                 [1 :aka  "Devil"]
                 [1 :aka  "Tupen"]]
        db  (d/db-with ref-db (wrap-direct-datoms ref-db ref-e0 :db/add datoms))]
    (is (= (d/q '[:find ?v
                  :in $ ?e
                  :where [?e :name ?v]]
                db (+ ref-e0 1))
           #{["Petr"]}))
    (is (= (d/q '[:find ?v
                  :in $ ?e
                  :where [?e :aka ?v]]
                db (+ ref-e0 1))
           #{["Devil"] ["Tupen"]}))

    (testing "Retract"
      (let [datoms2 [[1 :name "Petr"]
                     [1 :aka "Devil"]]
            db2 (d/db-with db (wrap-direct-datoms ref-db ref-e0 :db/retract datoms2))]
        (is (= (d/q '[:find ?v
                      :in $ ?e
                      :where [?e :name ?v]]
                    db2 (+ ref-e0 1))
               #{}))
        (is (= (d/q '[:find ?v
                      :in $ ?e
                      :where [?e :aka ?v]]
                    db2 (+ ref-e0 1))
               #{["Tupen"]}))

        (is (= (into {} (d/entity db2 (+ ref-e0 1)))
               {:aka #{"Tupen"}}))))

    (testing "Cannot retract what's not there"
      (let [datoms3 [[1 :name "Ivan"]]
            db3 (d/db-with db (wrap-direct-datoms ref-db ref-e0 :db/retract datoms3))]
        (is (= (d/q '[:find ?v
                      :in $ ?e
                      :where [?e :name ?v]]
                    db3 (+ ref-e0 1))
               #{["Petr"]}))))))

(deftest test-retract-fns
  (let [db (d/db-with ref-db
                      [{:db/id (+ ref-e0 1), :name "Ivan", :age 15,
                        :aka ["X" "Y" "Z"], :friend (+ ref-e0 2)}
                       {:db/id (+ ref-e0 2), :name  "Petr", :age 37}])]
    (let [db (d/db-with db [[:db.fn/retractEntity (+ ref-e0 1)]])]
      (is (= (d/q '[:find ?a ?v
                    :in $ ?e
                    :where [?e ?a ?v]]
                  db (+ ref-e0 1))
             #{}))
      (is (= (d/q '[:find ?a ?v
                    :in $ ?e
                    :where [?e ?r ?v]
                    [?r :db/ident ?a]]
                  db (+ ref-e0 2))
             #{[:name "Petr"] [:age 37]})))

    (is (= (d/db-with db [[:db.fn/retractEntity (+ ref-e0 1)]])
           (d/db-with db [[:db/retractEntity (+ ref-e0 1)]])))

    (testing "Retract entity with incoming refs"
      (is (= (d/q '[:find ?e
                    :in $ ?e1
                    :where [?e1 :friend ?e]]
                  db (+ ref-e0 1))
             #{[(+ ref-e0 2)]}))

      (let [db2 (d/db-with db [[:db.fn/retractEntity (+ ref-e0 2)]])]
        (is (= (d/q '[:find ?e
                      :in $ ?e1
                      :where [?e1 :friend ?e]]
                    db2 (+ ref-e0 1))
               #{}))))

    (let [name-ref (get-in db [:ident-ref-map :name])
          db2 (d/db-with db [[:db.fn/retractAttribute (+ ref-e0 1) name-ref]])]
      (is (= (d/q '[:find ?a ?v
                    :in $ ?e
                    :where [?e ?r ?v]
                    [?r :db/ident ?a]]
                  db2 (+ ref-e0 1))
             #{[:age 15] [:aka "X"] [:aka "Y"] [:aka "Z"] [:friend (+ ref-e0 2)]}))
      (is (= (d/q '[:find ?a ?v
                    :in $ ?e
                    :where [?e ?r ?v]
                    [?r :db/ident ?a]]
                  db2 (+ ref-e0 2))
             #{[:name "Petr"] [:age 37]})))

    (let [aka-ref (get-in db [:ident-ref-map :aka])
          db2 (d/db-with db [[:db.fn/retractAttribute (+ ref-e0 1) aka-ref]])]
      (is (= (d/q '[:find ?a ?v
                    :in $ ?e
                    :where [?e ?r ?v]
                    [?r :db/ident ?a]]
                  db2 (+ ref-e0 1))
             #{[:name "Ivan"] [:age 15] [:friend (+ ref-e0 2)]}))
      (is (= (d/q '[:find ?a ?v
                    :in $ ?e
                    :where [?e ?r ?v]
                    [?r :db/ident ?a]]
                  db2 (+ ref-e0 2))
             #{[:name "Petr"] [:age 37]})))))

(defn- config []
  (assoc (dissoc ref-config :store) :initial-tx test-schema))

(tx/deftest test-db-fn-cas
  (let [conn (tx/connect (config))
        e0 (:max-eid @conn)
        weight-ref (get-in @conn [:ident-ref-map :weight])]
    (tx/transact conn [[:db/cas (+ e0 1) weight-ref nil 100]])
    (is (= (:weight (d/entity @conn (+ e0 1))) 100))
    (tx/transact conn [[:db/add (+ e0 1) weight-ref 200]])
    (tx/transact conn [[:db.fn/cas (+ e0 1) weight-ref 200 300]])
    (is (= (:weight (d/entity @conn (+ e0 1))) 300))
    (tx/transact conn [[:db/cas (+ e0 1) weight-ref 300 400]])
    (is (= (:weight (d/entity @conn (+ e0 1))) 400))
    (is (thrown-with-msg? Throwable
                          (re-pattern (str ":db\\.fn/cas failed on datom \\[" (+ ref-e0 1) " " weight-ref " 400\\], expected 200"))
                          (tx/transact conn [[:db.fn/cas (+ ref-e0 1) weight-ref 200 210]])))
    (d/release conn))

  (let [conn (tx/connect (config))
        e0 (:max-eid @conn)
        label-ref (get-in @conn [:ident-ref-map :label])]
    (tx/transact conn [[:db/add (+ e0 1) label-ref :x]])
    (tx/transact conn [[:db/add (+ e0 1) label-ref :y]])
    (tx/transact conn [[:db.fn/cas (+ e0 1) label-ref :y :z]])
    (is (= (:label (d/entity @conn (+ e0 1))) #{:x :y :z}))
    (is (thrown-with-msg? Throwable
                          (re-pattern (str ":db\\.fn/cas failed on datom \\[" (+ ref-e0 1) " " label-ref " \\(:x :y :z\\)\\], expected :s"))
                          (tx/transact conn [[:db.fn/cas (+ ref-e0 1) label-ref :s :t]])))
    (d/release conn))

  (let [conn (tx/connect (config))
        e0 (:max-eid @conn)
        name-ref (get-in @conn [:ident-ref-map :name])
        age-ref (get-in @conn [:ident-ref-map :age])]
    (tx/transact conn [[:db.fn/retractEntity (+ e0 1)]])
    (tx/transact conn [[:db/add (+ e0 1) name-ref "Ivan"]])
    (tx/transact conn [[:db.fn/cas (+ e0 1) age-ref nil 42]])
    (is (= (:age (d/entity @conn (+ e0 1))) 42))
    (is (thrown-with-msg? Throwable (re-pattern (str ":db\\.fn/cas failed on datom \\[" (+ ref-e0 1) " " age-ref " 42\\], expected nil"))
                          (tx/transact conn [[:db.fn/cas (+ ref-e0 1) age-ref nil 4711]])))
    (d/release conn)))

(tx/deftest test-db-fn
  (let [conn (tx/connect (config))
        e0 (:max-eid @conn)
        had-birthday-ref (get-in @conn [:ident-ref-map :had-birthday])
        inc-age (fn [db name]
                  (if-let [[eid age] (first (d/q '{:find [?e ?age]
                                                   :in [$ ?name]
                                                   :where [[?e :name ?name]
                                                           [?e :age ?age]]}
                                                 db name))]
                    [{:db/id eid :age (inc age)} [:db/add eid had-birthday-ref true]]
                    (throw (ex-info (str "No entity with name: " name) {}))))]
    (tx/transact conn [{:db/id (+ e0 1) :name "Ivan" :age 31}
                       {:db/id (+ e0 1) :name "Petr"}
                       {:db/id (+ e0 1) :aka "Devil"}
                       {:db/id (+ e0 1) :aka "Tupen"}])

    (is (= (d/q '[:find ?v ?a
                  :where [?e :name ?v]
                  [?e :age ?a]] @conn)
           #{["Petr" 31]}))
    (is (= (d/q '[:find ?v
                  :where [?e :aka ?v]] @conn)
           #{["Devil"] ["Tupen"]}))
    (is (thrown-with-msg? Throwable #"No entity with name: Bob"
                          (tx/transact conn [[:db.fn/call inc-age "Bob"]])))
    (let [{:keys [db-after]} (tx/transact conn [[:db.fn/call inc-age "Petr"]])
          e (d/entity db-after (+ e0 1))]
      (is (= (:age e) 32))
      (is (:had-birthday e)))
    (d/release conn)))

(tx/deftest transact-with-ident-attrs
  (let [conn (tx/connect (config))
        e0 (:max-eid @conn)
        i (inc e0)]
    (tx/transact conn [[:db/add i :aka "Devil"]])
    (tx/transact conn [[:db/add i :aka "Tupen"]])
    (is (= #{["Devil"] ["Tupen"]}
           (d/q `[:find ?v
                  :where [~i :aka ?v]] @conn)))
    (tx/transact conn [[:db/retract i :aka  "Tupen"]])
    (is (= #{["Devil"]}
           (d/q `[:find ?v
                  :where [~i :aka ?v]] @conn)))
    (d/release conn)))

(tx/deftest test-tuples
  (let [conn (tx/connect (config))]
    (tx/transact conn [#:db{:ident :mapping/attributes,
                            :valueType :db.type/tuple,
                            :tupleTypes
                            [:db.type/keyword :db.type/keyword :db.type/keyword],
                            :cardinality :db.cardinality/many}])
    (tx/transact conn [{:mapping/attributes [[:mapping :mapped-id :remote-id]]}])
    (is (= #{[[:mapping :mapped-id :remote-id]]}
           (d/q '[:find ?v
                  :where [?e :mapping/attributes ?v]]
                @conn)))
    (d/release conn)))
