(ns datahike.test.purge-test
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [is are deftest testing]]
      :clj  [clojure.test :as t :refer [is are deftest testing]])
   [clojure.core.async :refer [<!]]
   [datahike.api :as d]
   [datahike.datom :as dd]
   [datahike.test.async #?(:clj :refer :cljs :refer-macros) [deftest-async]]
   #?(:clj [datahike.tx-preds :as txp])
   [datahike.test.utils :as tu]))

#?(:cljs (def Throwable js/Error))

(def schema-tx [{:db/ident       :name
                 :db/valueType   :db.type/string
                 :db/unique      :db.unique/identity
                 :db/index       true
                 :db/cardinality :db.cardinality/one}
                {:db/ident       :age
                 :db/valueType   :db.type/long
                 :db/cardinality :db.cardinality/one}
                {:name "Alice"
                 :age  25}
                {:name "Bob"
                 :age  35}])

(def cfg-template {:store {:backend :memory
                           :id #uuid "001b0000-0000-0000-0000-00000000001b"}
                   :keep-history? true
                   :schema-flexibility :write
                   :initial-tx schema-tx})

(defn find-age [db name]
  (d/q '[:find ?a . :in $ ?n :where [?e :name ?n] [?e :age ?a]] db name))

(defn find-entity [db name]
  (d/q '[:find (pull ?e [:name :age]) :in $ ?n :where [?e :name ?n]] db name))

(defn find-entities [db]
  (into #{}
        (d/q '[:find [(pull ?e [:name :age]) ...] :where [?e :name _]] db)))

(deftest-async test-purge
  (let [cfg (assoc-in cfg-template [:store :id] #uuid "09000000-0000-0000-0000-000000000001")
        conn (<! (tu/setup-db-async cfg))]
    (testing "retract datom, data is removed from current db and found in history"
      (let [name "Alice"]
        (<! (d/transact! conn [[:db/retract [:name name] :age 25]]))
        (are [x y] (= x y)
          true (nil? (find-age @conn name))
          25 (find-age (d/history @conn) name))))
    (testing "purge datom from current index and from history"
      (let [name "Bob"]
        (let [report (<! (d/transact! conn [[:db/purge [:name name] :age 35]]))]
          (is (not (contains? report :datahike/tx-ops)))
          (is (not (contains? report :tx-ops))))
        (are [x y] (= x y)
          true (nil? (find-age @conn name))
          true (nil? (find-age (d/history @conn) name)))))
    (testing "purge retracted datom"
      (let [name "Alice"]
        (<! (d/transact! conn [[:db/purge [:name name] :age 25]]))
        (are [x y] (= x y)
          nil (find-age @conn name)
          nil (find-age (d/history @conn) name))))
    (d/release conn)))

#?(:clj
   (deftest transaction-predicate-sees-expanded-operation-kinds
     (let [store-id #uuid "09000000-0000-0000-0000-000000000006"
           conn (tu/setup-db (assoc-in cfg-template [:store :id] store-id))
           observed (atom nil)]
       (txp/register-tx-pred!
        store-id
        #(reset! observed (:datahike/tx-ops %)))
       (try
         (let [report (d/transact
                       conn
                       [[:db.fn/call
                         (fn [_]
                           [[:db/add [:name "Alice"] :age 26]
                            [:db.purge/entity [:name "Bob"]]])]])]
           (is (= #{:db.fn/call :db/add :db.purge/entity} @observed))
           (is (not (contains? report :datahike/tx-ops)))
           (is (not (contains? report :tx-ops)))
           (is (= 26 (find-age @conn "Alice")))
           (is (empty? (find-entity (d/history @conn) "Bob"))))
         (finally
           (txp/unregister-tx-pred! store-id)
           (d/release conn))))))

#?(:clj
   (deftest operation-provenance-is-internal-on-empty-and-raw-datom-reports
     (let [conn (tu/setup-db
                 (-> cfg-template
                     (assoc-in [:store :id]
                               #uuid "09000000-0000-0000-0000-000000000007")
                     (assoc :keep-history? false)))
           bob-eid (d/q '[:find ?e . :where [?e :name "Bob"]] @conn)
           age (first (d/datoms @conn :eavt bob-eid :age))
           raw-retraction (dd/datom (:e age) (:a age) (:v age)
                                    (inc (:max-tx @conn)) false)]
       (is (not (contains? (d/with @conn []) :datahike/tx-ops)))
       (is (not (contains? (d/with @conn [raw-retraction]) :datahike/tx-ops)))
       (d/release conn))))

(deftest-async test-purge-attribute
  (let [cfg (assoc-in cfg-template [:store :id] #uuid "09000000-0000-0000-0000-000000000002")
        conn (<! (tu/setup-db-async cfg))]
    (testing "purge attribute from current index"
      (let [name "Alice"]
        (<! (d/transact! conn [[:db.purge/attribute [:name name] :age]]))
        (are [x y] (= x y)
          true (nil? (find-age @conn name))
          true (nil? (find-age (d/history @conn) name))
          #{["Alice"] ["Bob"]} (d/q '[:find ?n :where [_ :name ?n]] @conn))))
    (testing "retract attribute from current index and purge from history"
      (let [name "Bob"]
        (testing "retracting from current index"
          (<! (d/transact! conn [[:db.fn/retractAttribute [:name name] :age]]))
          (are [x y] (= x y)
            true (nil? (find-age @conn name))
            35 (find-age (d/history @conn) name)))
        (testing "purging from history"
          (<! (d/transact! conn [[:db.purge/entity [:name name] :age]]))
          (are [x y] (= x y)
            true (nil? (find-age @conn name))
            true (nil? (find-age (d/history @conn) name))))))
    (d/release conn)))

(deftest-async test-purge-entity
  (let [cfg (assoc-in cfg-template [:store :id] #uuid "09000000-0000-0000-0000-000000000003")
        conn (<! (tu/setup-db-async cfg))]
    (testing "purge entity from current index"
      (is (= #{{:name "Alice" :age 25} {:name "Bob" :age 35}} (find-entities @conn)))
      (<! (d/transact! conn [[:db.purge/entity [:name "Alice"]]]))
      (is (= #{{:name "Bob" :age 35}} (find-entities @conn)))
      (is (= #{{:name "Bob" :age 35}} (find-entities (d/history @conn)))))
    (testing "retract entity from current index and purge from history"
      (let [name "Bob"]
        (testing "retracting from current index"
          (<! (d/transact! conn [[:db/retractEntity [:name name]]]))
          (is (= #{} (find-entities @conn)))
          (is (= #{{:name "Bob" :age 35}} (find-entities (d/history @conn)))))
        (testing "purging from history"
          (<! (d/transact! conn [[:db.purge/entity [:name name]]]))
          (is (= #{} (find-entities @conn)))
          (is (= #{} (find-entities (d/history @conn)))))))

    (testing "purge something that is not present in the database"
      (is (tu/error-msg-satisfies?
           #(re-find #"Can't find entity with ID \[:name \"Alice\"\] to be purged" %)
           (<! (d/transact! conn [[:db.purge/entity [:name "Alice"]]])))))
    (when conn (d/release conn))))

(deftest-async test-purge-non-temporal-database
  (let [cfg (-> (assoc-in cfg-template [:store :id] #uuid "09000000-0000-0000-0000-000000000004")
                (assoc :keep-history? false))
        conn (<! (tu/setup-db-async cfg))]
    (testing "an attribute, a value and an entity can be purged without history"
      (<! (d/transact! conn [[:db.purge/attribute [:name "Bob"] :age]]))
      (is (nil? (find-age @conn "Bob")))
      (<! (d/transact! conn [[:db/purge [:name "Alice"] :age 25]]))
      (is (nil? (find-age @conn "Alice")))
      (<! (d/transact! conn [[:db.purge/entity [:name "Alice"]]]))
      (is (= #{["Bob"]} (d/q '[:find ?n :where [_ :name ?n]] @conn))))
    (testing "there is no history to purge"
      (is (tu/error-msg-satisfies?
           #(re-find #"Purging history is only available in temporal databases\." %)
           (<! (d/transact! conn [[:db.history.purge/before #?(:clj (java.util.Date.) :cljs (js/Date.))]])))))
    (when conn (d/release conn))))

(defn find-ages [db name]
  (d/q '[:find ?a ?op
         :in $ ?n
         :where
         [?e :name ?n]
         [?e :age ?a ?t ?op]]
       db
       name))

(deftest-async test-history-purge-before
  (let [cfg (assoc-in cfg-template [:store :id] #uuid "09000000-0000-0000-0000-000000000005")
        conn (<! (tu/setup-db-async cfg))
        name "Alice"]
    (testing "remove all historical data before date"
      (is (= #{[25 true]}
             (find-ages @conn name)))
      (let [upsert-date #?(:clj (java.util.Date.) :cljs (js/Date.))]
        (<! (d/transact! conn [{:db/id [:name name] :age 30}]))
        (is (= #{[30 true]}
               (find-ages @conn name)))
        (is (= #{[25 true] [25 false] [30 true]}
               (find-ages (d/history @conn) name)))
        (<! (d/transact! conn [[:db.history.purge/before upsert-date]]))
        (is (= #{[30 true]}
               (find-ages @conn name)))
        (is (= #{[25 false] [30 true]}
               (find-ages (d/history @conn) name)))
        (<! (d/transact! conn [[:db.history.purge/before #?(:clj (java.util.Date.) :cljs (js/Date.))]]))
        (is (= #{[30 true]}
               (find-ages (d/history @conn) name)))))
    (d/release conn)))

#?(:clj
   (deftest history-purge-before-keeps-a-reasserted-current-datom
     ;; A value asserted, retracted and asserted again is current through its
     ;; reassertion. Purging the history before the reassertion removes the old
     ;; assertion and its retraction, never the current datom with the same
     ;; [e a v].
     (doseq [attribute-refs? [false true]]
       (testing (str ":attribute-refs? " attribute-refs?)
         (let [conn (tu/setup-db (-> cfg-template
                                     (assoc-in [:store :id] (random-uuid))
                                     (assoc :attribute-refs? attribute-refs?)
                                     (assoc :initial-tx
                                            (conj schema-tx
                                                  {:db/ident :person/guard
                                                   :db.entity/attrs [:name]}))))
               tx-instant (fn [db]
                            (d/q '[:find ?inst . :in $ ?tx :where [?tx :db/txInstant ?inst]]
                                 db (:max-tx db)))
               guard-attrs (fn [db]
                             (set (:db.entity/attrs
                                   (d/pull db '[:db.entity/attrs] [:db/ident :person/guard]))))]
           (d/transact conn [[:db/retract [:name "Alice"] :age 25]
                             [:db/retract :person/guard :db.entity/attrs :name]])
           (d/transact conn [[:db/add [:name "Alice"] :age 25]
                             [:db/add :person/guard :db.entity/attrs :name]])
           (let [reasserted (tx-instant @conn)
                 reassert-tx (:max-tx @conn)
                 alice (:db/id (d/entity @conn [:name "Alice"]))
                 ages (fn [db] (mapv (juxt :v :tx :added) (d/datoms db :eavt alice :age)))]
             (d/transact conn [[:db.history.purge/before reasserted]])
             (testing "the current data value survives; only its reassertion remains in history"
               (is (= [[25 reassert-tx true]] (ages @conn)))
               (is (= [[25 reassert-tx true]] (ages (d/history @conn))))))
           (testing "the current spec requirement survives and is enforced"
             (is (= #{:name} (guard-attrs @conn)))
             (is (thrown-with-msg? Throwable #"missing attributes"
                                   (d/transact conn [{:age 40 :db/ensure :person/guard}]))))
           (d/release conn))))))

#?(:clj
   (deftest history-purge-before-keeps-the-child-of-a-reasserted-component-link
     (doseq [attribute-refs? [false true]]
       (testing (str ":attribute-refs? " attribute-refs?)
         (let [conn (tu/setup-db (-> cfg-template
                                     (assoc-in [:store :id] (random-uuid))
                                     (assoc :attribute-refs? attribute-refs?)
                                     (assoc :initial-tx
                                            [{:db/ident :name
                                              :db/valueType :db.type/string
                                              :db/unique :db.unique/identity
                                              :db/cardinality :db.cardinality/one}
                                             {:db/ident :part
                                              :db/valueType :db.type/ref
                                              :db/isComponent true
                                              :db/cardinality :db.cardinality/one}
                                             {:name "parent" :part {:name "child"}}])))
               child (:db/id (d/entity @conn [:name "child"]))
               parts (fn [db]
                       (d/q '[:find ?c . :where [?p :name "parent"] [?p :part ?x] [?x :name ?c]] db))]
           (d/transact conn [[:db/retract [:name "parent"] :part child]])
           (d/transact conn [[:db/add [:name "parent"] :part child]])
           (let [reasserted (d/q '[:find ?inst . :in $ ?tx :where [?tx :db/txInstant ?inst]]
                                 @conn (:max-tx @conn))]
             (d/transact conn [[:db.history.purge/before reasserted]]))
           (is (= "child" (parts @conn)))
           (d/release conn))))))
