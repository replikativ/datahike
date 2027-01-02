(ns datahike.test.transact-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is are deftest testing]]
      :clj  [clojure.test :as t :refer        [is are deftest testing]])
   [datahike.api :as d]
   #?(:cljs [clojure.core.async])
   [datahike.test.writer-fixture :as tx #?@(:cljs [:include-macros true])]
   [datahike.db :as db]
   [datahike.datom :as dd]
   [datahike.db.utils :as dbu]
   [datahike.constants :as const]
   [datahike.tools :as tools]
   [datahike.test.utils :as utils]
   [datahike.test.core-test]
   [clojure.spec.alpha :as s]
   [clojure.spec.gen.alpha :as gen]))

#?(:cljs (def Throwable js/Error))

(deftest test-with
  (let [db  (-> (db/empty-db {:aka {:db/cardinality :db.cardinality/many}})
                (d/db-with [[:db/add 17592186050001 :name "Ivan"]])
                (d/db-with [[:db/add 17592186050001 :name "Petr"]])
                (d/db-with [[:db/add 17592186050001 :aka  "Devil"]])
                (d/db-with [[:db/add 17592186050001 :aka  "Tupen"]]))]

    (is (= (d/q '[:find ?v
                  :where [17592186050001 :name ?v]] db)
           #{["Petr"]}))
    (is (= (d/q '[:find ?v
                  :where [17592186050001 :aka ?v]] db)
           #{["Devil"] ["Tupen"]}))

    (testing "Retract"
      (let [db  (-> db
                    (d/db-with [[:db/retract 17592186050001 :name "Petr"]])
                    (d/db-with [[:db/retract 17592186050001 :aka  "Devil"]]))]

        (is (= (d/q '[:find ?v
                      :where [17592186050001 :name ?v]] db)
               #{}))
        (is (= (d/q '[:find ?v
                      :where [17592186050001 :aka ?v]] db)
               #{["Tupen"]}))

        (is (= (into {} (d/entity db 17592186050001)) {:aka #{"Tupen"}}))))

    (testing "Cannot retract what's not there"
      (let [db  (-> db
                    (d/db-with [[:db/retract 17592186050001 :name "Ivan"]]))]
        (is (= (d/q '[:find ?v
                      :where [17592186050001 :name ?v]] db)
               #{["Petr"]})))))

  (testing "Skipping nils in tx"
    (let [db (-> (db/empty-db)
                 (d/db-with [[:db/add 17592186050001 :attr 2]
                             nil
                             [:db/add 17592186050003 :attr 4]]))]
      (is (= [[17592186050001 :attr 2], [17592186050003 :attr 4]]
             (utils/data db))))))

(deftest test-reassert-datom-is-noop
  ;; Issue #457: re-asserting an identical [:db/add e a v] must be a no-op — the
  ;; unchanged datom must NOT reappear in :tx-data. Historically (<=0.2.1, like
  ;; DataScript) an unchanged re-assert produced no data datom, which let :tx-data
  ;; be read as a diff of what actually changed. The upsert refactor (e9d55972)
  ;; dropped that guard, so unchanged values started leaking back into :tx-data.
  (let [dvec (fn [db d] (conj (utils/eav db d) (:added d)))]
    (testing "cardinality-one: re-asserting the same value produces no tx-data"
      (let [db (d/db-with (db/empty-db) [[:db/add 17592186050001 :name "Ivan"]])
            tx (d/with db [[:db/add 17592186050001 :name "Ivan"]])]
        (is (= [] (:tx-data tx)))))

    (testing "cardinality-one: changing the value still asserts the new datom"
      (let [db (d/db-with (db/empty-db) [[:db/add 17592186050001 :name "Ivan"]])
            tx (d/with db [[:db/add 17592186050001 :name "Petr"]])]
        (is (= [[17592186050001 :name "Petr" true]]
               (->> (:tx-data tx) (filterv :added) (mapv (partial dvec db)))))))

    (testing "cardinality-many: re-asserting an existing value produces no tx-data"
      (let [db (d/db-with (db/empty-db {:aka {:db/cardinality :db.cardinality/many}})
                          [[:db/add 17592186050001 :aka "Devil"]])
            tx (d/with db [[:db/add 17592186050001 :aka "Devil"]])]
        (is (= [] (:tx-data tx)))))

    (testing "cardinality-many: asserting a new value still asserts the new datom"
      (let [db (d/db-with (db/empty-db {:aka {:db/cardinality :db.cardinality/many}})
                          [[:db/add 17592186050001 :aka "Devil"]])
            tx (d/with db [[:db/add 17592186050001 :aka "Tupen"]])]
        (is (= [[17592186050001 :aka "Tupen" true]]
               (->> (:tx-data tx) (filterv :added) (mapv (partial dvec db)))))))

    (testing "cardinality-many: re-asserting one of many existing values is a no-op and disturbs none"
      (let [db (d/db-with (db/empty-db {:aka {:db/cardinality :db.cardinality/many}})
                          [[:db/add 17592186050001 :aka "a"] [:db/add 17592186050001 :aka "b"] [:db/add 17592186050001 :aka "c"]])
            tx (d/with db [[:db/add 17592186050001 :aka "b"]])]
        (is (= [] (:tx-data tx)))
        (is (= #{"a" "b" "c"} (:aka (into {} (d/entity (:db-after tx) 17592186050001)))))))

    ;; Tuple/collection values: the existence probe must compare via the index's
    ;; datom comparator, not the search-pattern parser (which reads a vector value
    ;; as a [start end] range and throws).
    (testing "tuple-valued (cardinality-one) attribute: re-asserting the same value is a no-op"
      (let [schema {:coord {:db/valueType :db.type/tuple
                            :db/tupleTypes [:db.type/long :db.type/keyword]
                            :db/cardinality :db.cardinality/one}}
            db (d/db-with (db/empty-db schema) [[:db/add 17592186050001 :coord [100 :west]]])
            tx (d/with db [[:db/add 17592186050001 :coord [100 :west]]])]
        (is (= [] (:tx-data tx)))))

    (testing "tuple-valued (cardinality-one) attribute: changing the value still asserts the new datom"
      (let [schema {:coord {:db/valueType :db.type/tuple
                            :db/tupleTypes [:db.type/long :db.type/keyword]
                            :db/cardinality :db.cardinality/one}}
            db (d/db-with (db/empty-db schema) [[:db/add 17592186050001 :coord [100 :west]]])
            tx (d/with db [[:db/add 17592186050001 :coord [200 :east]]])]
        (is (= [[17592186050001 :coord [200 :east] true]]
               (->> (:tx-data tx) (filterv :added) (mapv (partial dvec db)))))))

    ;; :db.type/bytes must be compared by CONTENT: Clojure `=` on byte-arrays is
    ;; object identity, so the existence probe has to go through the index's datom
    ;; comparator or an identical-content re-assert would leak back into :tx-data.
    (testing "bytes-valued (cardinality-one) attribute: re-asserting identical content is a no-op"
      (let [db (d/db-with (db/empty-db) [[:db/add 17592186050001 :blob #?(:clj (byte-array [1 2 3]) :cljs (js/Int8Array. #js [1 2 3]))]])
            ;; a DISTINCT byte-array object with the same content
            tx (d/with db [[:db/add 17592186050001 :blob #?(:clj (byte-array [1 2 3]) :cljs (js/Int8Array. #js [1 2 3]))]])]
        (is (= [] (:tx-data tx)))))))

(defn- user-datoms [db]
  (filterv #(< const/user0 (:e %)) (d/datoms db :eavt)))

(deftest test-with-datoms
  (testing "keeps tx number"
    (let [db (-> (db/empty-db)
                 (d/db-with [(dd/datom 17592186050001 :name "Oleg")
                             (dd/datom 17592186050001 :age  17 (+ 1 const/tx0))
                             [:db/add 17592186050001 :aka  "x" (+ 2 const/tx0)]]))]
      (is (= [[17592186050001 :name "Oleg" const/tx0]
              [17592186050001 :age  17     (+ 1 const/tx0)]
              [17592186050001 :aka  "x"    (+ 2 const/tx0)]]
             (map #(conj (utils/eav db %) (:tx %))
                  (user-datoms db))))))

  (testing "retraction"
    (let [db (-> (db/empty-db)
                 (d/db-with [(dd/datom 17592186050001 :name "Oleg")
                             (dd/datom 17592186050001 :age  17)
                             (dd/datom 17592186050001 :name "Oleg" const/tx0 false)]))]
      (is (= [[17592186050001 :age 17 const/tx0]]
             (map #(conj (utils/eav db %) (:tx %))
                  (user-datoms db)))))))

(deftest test-retract-fns
  (let [db (-> (db/empty-db {:aka    {:db/cardinality :db.cardinality/many}
                             :friend {:db/valueType :db.type/ref}})
               (d/db-with [{:db/id 17592186050001, :name  "Ivan", :age 15, :aka ["X" "Y" "Z"], :friend 17592186050002}
                           {:db/id 17592186050002, :name  "Petr", :age 37}]))]
    (let [db (d/db-with db [[:db.fn/retractEntity 17592186050001]])]
      (is (= (d/q '[:find ?name ?v
                    :where [17592186050001 ?a ?v] [?a :db/ident ?name]] db)
             #{}))
      (is (= (d/q '[:find ?name ?v
                    :where [17592186050002 ?a ?v] [?a :db/ident ?name]] db)
             #{[:name "Petr"] [:age 37]})))

    (is (= (d/db-with db [[:db.fn/retractEntity 17592186050001]])
           (d/db-with db [[:db/retractEntity 17592186050001]])))

    (testing "Retract entitiy with incoming refs"
      (is (= (d/q '[:find ?e :where [17592186050001 :friend ?e]] db)
             #{[17592186050002]}))

      (let [db (d/db-with db [[:db.fn/retractEntity 17592186050002]])]
        (is (= (d/q '[:find ?e :where [17592186050001 :friend ?e]] db)
               #{}))))

    (let [db (d/db-with db [[:db.fn/retractAttribute 17592186050001 :name]])]
      (is (= (d/q '[:find ?name ?v
                    :where [17592186050001 ?a ?v] [?a :db/ident ?name]] db)
             #{[:age 15] [:aka "X"] [:aka "Y"] [:aka "Z"] [:friend 17592186050002]}))
      (is (= (d/q '[:find ?name ?v
                    :where [17592186050002 ?a ?v] [?a :db/ident ?name]] db)
             #{[:name "Petr"] [:age 37]})))

    (let [db (d/db-with db [[:db.fn/retractAttribute 17592186050001 :aka]])]
      (is (= (d/q '[:find ?name ?v
                    :where [17592186050001 ?a ?v] [?a :db/ident ?name]] db)
             #{[:name "Ivan"] [:age 15] [:friend 17592186050002]}))
      (is (= (d/q '[:find ?name ?v
                    :where [17592186050002 ?a ?v] [?a :db/ident ?name]] db)
             #{[:name "Petr"] [:age 37]})))

    (is (= (d/db-with db [[:db.fn/retractAttribute 17592186050001 :name]])
           (d/db-with db [[:db/retract 17592186050001 :name]])))
    (is (= (d/db-with db [[:db.fn/retractAttribute 17592186050001 :aka]])
           (d/db-with db [[:db/retract 17592186050001 :aka]])))))

(deftest test-retract-resolved-tempids
  (let [db (db/empty-db {:person/friend {:db/valueType :db.type/ref}})]
    (doseq [tempid [-1 "person"]
            op [:db/retractEntity :db.fn/retractEntity]]
      (let [result (d/db-with db [{:db/id tempid :person/name "Temporary"}
                                  {:db/id "other" :person/name "Other" :person/friend tempid}
                                  [op tempid]])]
        (is (= #{["Other"]} (d/q '[:find ?name :where [_ :person/name ?name]] result)))
        (is (empty? (d/datoms result :aevt :person/friend)))))
    (let [result (d/db-with db [[:db.fn/call (fn [_] [{:db/id "person" :person/name "Temporary"
                                                       :person/friend "other"}
                                                      {:db/id "other" :person/name "Other"}])]
                                [:db/retract "person" :person/friend "other"]
                                [:db.fn/retractAttribute "person" :person/name]])]
      (is (= #{["Other"]} (d/q '[:find ?name :where [_ :person/name ?name]] result)))
      (is (empty? (d/datoms result :aevt :person/friend))))
    (is (thrown-with-msg? Throwable #"Cannot retract an unresolved tempid"
                          (d/db-with db [[:db/retractEntity "missing"]
                                         {:db/id "missing" :person/name "Later"}])))))

(deftest test-call-with-allocated-tempids
  (let [db (db/empty-db {:person/friend {:db/valueType :db.type/ref}})
        tx [{:db/id "target" :person/name "Target"}
            [:db.fn/call-with-tempids
             (fn [tx-db tempids name]
               (let [target (get tempids "target")]
                 (is (nil? (get tempids "source")))
                 (is (= ["Target"] (mapv :v (d/datoms tx-db :eavt target :person/name))))
                 [{:db/id "source" :person/name name :person/friend target}]))
             "Source"]]
        base-with-row (d/db-with db [{:person/name "Unrelated"}])]
    (doseq [base [db base-with-row]]
      (let [result (d/db-with base tx)]
        (is (= #{["Source" "Target"]}
               (d/q '[:find ?source-name ?target-name
                      :where [?source :person/name ?source-name]
                      [?source :person/friend ?target]
                      [?target :person/name ?target-name]]
                    result)))))))

(deftest test-retract-fns-not-found
  (let [db  (-> (db/empty-db {:name {:db/unique :db.unique/identity}})
                (d/db-with  [[:db/add 17592186050001 :name "Ivan"]]))
        all user-datoms
        tx0 (inc const/tx0)]
    (are [op] (= [(dd/datom 17592186050001 (d/entid db :name) "Ivan" tx0)]
                 (all (d/db-with db [op])))
      [:db/retract             17592186050002 :name "Petr"]
      [:db.fn/retractAttribute 17592186050002 :name]
      [:db.fn/retractEntity    17592186050002]
      [:db/retractEntity       17592186050002]
      [:db/retract             [:name "Petr"] :name "Petr"]
      [:db.fn/retractAttribute [:name "Petr"] :name]
      [:db.fn/retractEntity    [:name "Petr"]])

    (are [op] (= [[] []]
                 [(all (d/db-with db [op]))
                  (all (d/db-with db [op op]))]) ;; idempotency
      [:db/retract             17592186050001 :name "Ivan"]
      [:db.fn/retractAttribute 17592186050001 :name]
      [:db.fn/retractEntity    17592186050001]
      [:db/retractEntity       17592186050001]
      [:db/retract             [:name "Ivan"] :name "Ivan"]
      [:db.fn/retractAttribute [:name "Ivan"] :name]
      [:db.fn/retractEntity    [:name "Ivan"]])))

(deftest test-retract-component
  (let [db  (-> (db/empty-db {:name {:db/unique :db.unique/identity}
                              :room {:db/valueType :db.type/ref
                                     :db/cardinality :db.cardinality/many
                                     :db/isComponent true}})
                (d/db-with  [{:name :house1 :room [{:name :kitchen} {:name :bath}]}
                             {:name :house2 :room [{:name :office} {:name :attic}]}]))
        names (fn [db]
                (set (d/q '[:find [?name ...]
                            :where [_ :name ?name]]
                          db)))]

    (is (= (names (d/db-with db [[:db.fn/retractEntity [:name :house1]]]))
           #{:house2 :office :attic}))

    (testing ":db.fn/retractAttribute retracts components"
      (let [db (d/db-with db [[:db.fn/retractAttribute [:name :house1] :room]])]
        (is (nil? (:room (d/entity db [:name :house1]))))
        (is (= (names db)
               #{:house1 :house2 :office :attic}))))

    (testing ":db/retract only retracts reference to components"
      (let [db (d/db-with db [[:db/retract [:name :house1] :room [:name :kitchen]]])]
        (is (= (map :name (:room (d/entity db [:name :house1])))
               [:bath]))
        (is (d/entity db [:name :kitchen])))

      (let [db (d/db-with db [[:db/retract [:name :house1] :room]])]
        (is (nil? (:room (d/entity db [:name :house1]))))
        (is (= (names db)
               #{:house1 :kitchen :bath :house2 :office :attic}))))))

(tx/deftest test-transact!
  (let [conn (tx/connect {:initial-tx [{:db/ident :aka :db/cardinality :db.cardinality/many}]})]
    (tx/transact conn [[:db/add 17592186050001 :name "Ivan"]])
    (tx/transact conn [[:db/add 17592186050001 :name "Petr"]])
    (tx/transact conn [[:db/add 17592186050001 :aka  "Devil"]])
    (tx/transact conn [[:db/add 17592186050001 :aka  "Tupen"]])

    (is (= (d/q '[:find ?v
                  :where [17592186050001 :name ?v]] @conn)
           #{["Petr"]}))
    (is (= (d/q '[:find ?v
                  :where [17592186050001 :aka ?v]] @conn)
           #{["Devil"] ["Tupen"]}))
    (d/release conn)))

(tx/deftest test-db-fn-cas
  (let [conn (tx/connect)]
    (tx/transact conn {:tx-data [[:db/cas 17592186050001 :weight nil 100]]})
    (is (= (:weight (d/entity @conn 17592186050001)) 100))
    (tx/transact conn {:tx-data [[:db/add 17592186050001 :weight 200]]})
    (tx/transact conn {:tx-data [[:db.fn/cas 17592186050001 :weight 200 300]]})
    (is (= (:weight (d/entity @conn 17592186050001)) 300))
    (tx/transact conn {:tx-data [[:db/cas 17592186050001 :weight 300 400]]})
    (is (= (:weight (d/entity @conn 17592186050001)) 400))
    (is (thrown-with-msg? Throwable #":db.fn/cas failed on datom \[17592186050001 :weight 400\], expected 200"
                          (tx/transact conn {:tx-data [[:db.fn/cas 17592186050001 :weight 200 210]]})))
    (d/release conn))

  (let [conn  (tx/connect {:initial-tx [{:db/ident :label :db/cardinality :db.cardinality/many}]})]
    (tx/transact conn {:tx-data [[:db/add 17592186050001 :label :x]]})
    (tx/transact conn {:tx-data [[:db/add 17592186050001 :label :y]]})
    (tx/transact conn {:tx-data [[:db.fn/cas 17592186050001 :label :y :z]]})
    (is (= (:label (d/entity @conn 17592186050001)) #{:x :y :z}))
    (is (thrown-with-msg? Throwable #":db.fn/cas failed on datom \[17592186050001 :label \(:x :y :z\)\], expected :s"
                          (tx/transact conn {:tx-data [[:db.fn/cas 17592186050001 :label :s :t]]})))
    (d/release conn))

  (let [conn (tx/connect)]
    (tx/transact conn {:tx-data [[:db/add 17592186050001 :name "Ivan"]]})
    (tx/transact conn {:tx-data [[:db.fn/cas 17592186050001 :age nil 42]]})
    (is (= (:age (d/entity @conn 17592186050001)) 42))
    (is (thrown-with-msg? Throwable #":db.fn/cas failed on datom \[17592186050001 :age 42\], expected nil"
                          (tx/transact conn {:tx-data [[:db.fn/cas 17592186050001 :age nil 4711]]})))
    (d/release conn))

  (let [conn (tx/connect)]
    (is (thrown-with-msg? Throwable #"Can't use tempid in '\[:db.fn/cas -1 :attr nil :val\]'. Tempids are allowed in :db/add only"
                          (tx/transact conn {:tx-data [[:db/add    -1 :name "Ivan"]
                                                       [:db.fn/cas -1 :attr nil :val]]})))
    (d/release conn)))

(tx/deftest test-db-fn
  (let [conn (tx/connect {:initial-tx [{:db/ident :aka :db/cardinality :db.cardinality/many}]})
        inc-age (fn [db name]
                  (if-let [[eid age] (first (d/q '{:find [?e ?age]
                                                   :in [$ ?name]
                                                   :where [[?e :name ?name]
                                                           [?e :age ?age]]}
                                                 db name))]
                    [{:db/id eid :age (inc age)} [:db/add eid :had-birthday true]]
                    (throw (ex-info (str "No entity with name: " name) {}))))]
    (tx/transact conn {:tx-data [{:db/id 17592186050001 :name "Ivan" :age 31}]})
    (tx/transact conn {:tx-data [[:db/add 17592186050001 :name "Petr"]]})
    (tx/transact conn {:tx-data [[:db/add 17592186050001 :aka  "Devil"]]})
    (tx/transact conn {:tx-data [[:db/add 17592186050001 :aka  "Tupen"]]})
    (is (= (d/q '[:find ?v ?a
                  :where [?e :name ?v]
                  [?e :age ?a]] @conn)
           #{["Petr" 31]}))
    (is (= (d/q '[:find ?v
                  :where [?e :aka ?v]] @conn)
           #{["Devil"] ["Tupen"]}))
    (is (thrown-with-msg? Throwable #"No entity with name: Bob"
                          (tx/transact conn {:tx-data [[:db.fn/call inc-age "Bob"]]})))
    (let [{:keys [db-after]} (tx/transact conn {:tx-data [[:db.fn/call inc-age "Petr"]]})
          e (d/entity db-after 17592186050001)]
      (is (= (:age e) 32))
      (is (:had-birthday e)))
    (d/release conn)))

#_(deftest test-db-ident-fn ;; TODO: check for :db/ident support within hhtree
    (let [conn    (datahike.test.utils/setup-db {:initial-tx [{:name {:db/unique :db.unique/identity}}]})
          inc-age (fn [db name]
                    (if-some [ent (d/entity db [:name name])]
                      [{:db/id (:db/id ent)
                        :age   (inc (:age ent))}
                       [:db/add (:db/id ent) :had-birthday true]]
                      (throw (ex-info (str "No entity with name: " name) {}))))]
      (d/transact conn {:tx-data [{:db/id    17592186050001
                                   :name     "Petr"
                                   :age      31
                                   :db/ident :Petr}
                                  {:db/ident :inc-age
                                   :db/fn    inc-age}]})
      (is (thrown-with-msg? "Can’t find entity for transaction fn :unknown-fn"
                            (d/transact conn {:tx-data [[:unknown-fn]]})))
      (is (thrown-with-msg? "Entity :Petr expected to have :db/fn attribute with fn? value"
                            (d/transact conn {:tx-data [[:Petr]]})))
      (is (thrown-with-msg? "No entity with name: Bob"
                            (d/transact conn {:tx-data [[:inc-age "Bob"]]})))
      (d/transact conn {:tx-data [[:inc-age "Petr"]]})
      (let [e (d/entity @conn 17592186050001)]
        (is (= (:age e) 32))
        (is (:had-birthday e)))))

(tx/deftest test-resolve-eid
  (let [conn (tx/connect)
        t1   (tx/transact conn {:tx-data [[:db/add -1 :name "Ivan"]
                                          [:db/add -1 :age 19]
                                          [:db/add -2 :name "Petr"]
                                          [:db/add -2 :age 22]]})
        t2   (tx/transact conn {:tx-data [[:db/add "Serg" :name "Sergey"]
                                          [:db/add "Serg" :age 30]]})
        [ivan petr serg] (map #(+ const/user0 %) [2 3 5])]
    (is (= (:tempids t1) {-1 ivan, -2 petr, :db/current-tx (+ const/tx0 1)}))
    (is (= (:tempids t2) {"Serg" serg, :db/current-tx (+ const/tx0 4)}))
    (is (= #{[ivan "Ivan" 19   (+ const/tx0 1)]
             [petr "Petr" 22   (+ const/tx0 1)]
             [serg "Sergey" 30 (+ const/tx0 4)]}
           (d/q '[:find  ?e ?n ?a ?t
                  :where [?e :name ?n ?t]
                  [?e :age ?a]] @conn)))
    (d/release conn)))

(tx/deftest test-resolve-eid-refs
  (let [conn (tx/connect {:initial-tx [{:db/ident :friend
                                        :db/valueType :db.type/ref
                                        :db/cardinality :db.cardinality/many}]})
        tx   (tx/transact conn {:tx-data [{:name "Sergey"
                                           :friend [-1 -2]}
                                          [:db/add -1  :name "Ivan"]
                                          [:db/add -2  :name "Petr"]
                                          [:db/add "B" :name "Boris"]
                                          [:db/add "B" :friend -3]
                                          [:db/add -3  :name "Oleg"]
                                          [:db/add -3  :friend "B"]]})
        q '[:find ?fn
            :in $ ?n
            :where [?e :name ?n]
            [?e :friend ?fe]
            [?fe :name ?fn]]]
    (is (= {-1 4, -2 5, "B" 6, -3 7, :db/current-tx (+ const/tx0 2)}
           (utils/short-ids (:tempids tx))))
    (is (= (d/q {:query q :args [@conn "Sergey"]}) #{["Ivan"] ["Petr"]}))
    (is (= (d/q {:query q :args [@conn "Boris"]}) #{["Oleg"]}))
    (is (= (d/q {:query q :args [@conn "Oleg"]}) #{["Boris"]}))
    (d/release conn))

  (testing "Resolve eid for unique attributes with temporary reference value"
    (let [cfg {:initial-tx [{:db/ident       :foo/match
                             :db/valueType   :db.type/ref
                             :db/cardinality :db.cardinality/one
                             :db/unique      :db.unique/identity}]}
          query '[:find ?e ?name ?v
                  :where [?e ?a ?v]
                  [?a :db/ident ?name]
                  [(= ?name :foo/match)]]]
      (testing "with maps"
        (testing "temp-eid first"
          (let [conn (tx/connect cfg)
                report (tx/transact conn [{:db/id 17592186050016
                                           :foo/match -1000001}
                                          {:db/id -1000001
                                           :foo/match 17592186050016}])
                id (get-in report [:tempids -1000001])]
            (is (= (d/q query (:db-after report))
                   #{[17592186050016 :foo/match id] [id :foo/match 17592186050016]}))
            (d/release conn)))
        (testing "temp-vid first"
          (let [conn (tx/connect cfg)
                report (tx/transact conn [{:db/id -1000001
                                           :foo/match 17592186050016}
                                          {:db/id 17592186050016
                                           :foo/match -1000001}])
                id (get-in report [:tempids -1000001])]
            (is (= (d/q query (:db-after report))
                   #{[17592186050016 :foo/match id] [id :foo/match 17592186050016]}))
            (d/release conn))))
      (testing "with vectors"
        (testing "temp-eid first"
          (let [conn (tx/connect cfg)
                report (tx/transact conn [[:db/add 17592186050016 :foo/match -1000001]
                                          [:db/add -1000001 :foo/match 17592186050016]])
                id (get-in report [:tempids -1000001])]
            (is (= (d/q query (:db-after report))
                   #{[17592186050016 :foo/match id] [id :foo/match 17592186050016]}))
            (d/release conn)))
        (testing "temp-vid first"
          (let [conn (tx/connect cfg)
                report (tx/transact conn [[:db/add -1000001 :foo/match 17592186050016]
                                          [:db/add 17592186050016 :foo/match -1000001]])
                id (get-in report [:tempids -1000001])]
            (is (= (d/q query (:db-after report))
                   #{[17592186050016 :foo/match id] [id :foo/match 17592186050016]}))
            (d/release conn)))))))

(tx/deftest test-resolve-current-tx
  (doseq [tx-tempid [:db/current-tx "datomic.tx" "datahike.tx"]]
    (testing tx-tempid
      (let [conn (tx/connect {:keep-history? false})
            tx1  (tx/transact conn {:tx-data [{:db/ident :created-at :db/valueType :db.type/ref}
                                              {:name "X", :created-at tx-tempid}
                                              {:db/id tx-tempid, :prop1 "prop1"}
                                              [:db/add tx-tempid :prop2 "prop2"]
                                              [:db/add -1 :name "Y"]
                                              [:db/add -1 :created-at tx-tempid]]})
            [x y] (map #(+ const/user0 %) [2 3])]
        (is (= #{[const/tx0 :db/txInstant #inst "1970-01-01"]
                 [const/first-schema-id :db/ident :created-at]
                 [const/first-schema-id :db/valueType (d/entid @conn :db.type/ref)]
                 [(+ const/first-schema-id 1) :db/ident :name]
                 [(+ const/first-schema-id 2) :db/ident :prop1]
                 [(+ const/first-schema-id 3) :db/ident :prop2]
                 [x :name "X"]
                 [x :created-at (+ const/tx0 1)]
                 [(+ const/tx0 1) :prop1 "prop1"]
                 [(+ const/tx0 1) :prop2 "prop2"]
                 [y :name "Y"]
                 [y :created-at (+ const/tx0 1)]}
               (d/q '[:find ?e ?name ?v
                      :in $ ?first
                      :where [?e ?a ?v] [?a :db/ident ?name] [(<= ?first ?e)]]
                    @conn const/first-schema-id)))
        (is (= (assoc {-1 y, :db/current-tx (+ const/tx0 1)}
                      tx-tempid (+ const/tx0 1))
               (:tempids tx1)))
        (let [tx2   (tx/transact conn {:tx-data [[:db/add tx-tempid :prop3 "prop3"]]})
              tx-id (get-in tx2 [:tempids tx-tempid])]
          (is (= (into {} (d/entity @conn tx-id))
                 {:prop3 "prop3"})))
        (let [tx3   (tx/transact conn {:tx-data [{:db/id tx-tempid, :prop4 "prop4"}]})
              tx-id (get-in tx3 [:tempids tx-tempid])]
          (is (= tx-id (+ const/tx0 5)))
          (is (= (into {} (d/entity @conn tx-id))
                 {:prop4 "prop4"})))
        (d/release conn)))))

(def ^:private tx1 (inc const/tx0))

(tx/deftest test-tx-meta
  (testing "simple test"
    (let [conn (tx/connect)
          tx   (tx/transact conn {:tx-data [{:name "Sergey"
                                             :age  5}]
                                  :tx-meta {:foo "bar"}})]
      (is (= (dissoc (:tx-meta tx) :db/txInstant :db/commitId)
             {:foo "bar"}))
      (d/release conn)))
  (testing "generative test"
    (let [conn (tx/connect)
          Metadata (s/map-of keyword? (s/or :int int?
                                            :str string?
                                            :inst inst?
                                            :kw keyword?
                                            :sym symbol?))
          generated (into {} (remove (fn [[k]] (dbu/reverse-ref? k))) ; `:_x` is no attribute of its own
                          (gen/generate (s/gen Metadata)))
          tx-report (tx/transact conn {:tx-data [{:name "Sergey"
                                                  :age  5}]
                                       :tx-meta generated})]
      (is (= (dissoc (:tx-meta tx-report) :db/txInstant :db/commitId)
             generated))
      (d/release conn)))
  (testing "manual txInstant is the same as auto-generated"
    (let [conn (tx/connect)
          date (tools/get-date)
          _    (tx/transact conn {:tx-data [{:name "Sergey"
                                             :age  5}]
                                  :tx-meta {:db/txInstant date}})]
      (is (= #{[tx1 :db/txInstant date tx1 true]
               [(+ const/user0 2) :name "Sergey" tx1 true]
               [(+ const/user0 2) :age 5 tx1 true]}
             (into #{}
                   (map #(conj (utils/eav @conn %) (:tx %) (:added %)))
                   (filter #(<= tx1 (:e %)) (d/datoms @conn :eavt)))))
      (d/release conn)))
  (testing "missing schema definition"
    (let [schema [{:db/ident       :name
                   :db/cardinality :db.cardinality/one
                   :db/index       true
                   :db/unique      :db.unique/identity
                   :db/valueType   :db.type/string}
                  {:db/ident       :age
                   :db/cardinality :db.cardinality/one
                   :db/valueType   :db.type/long}]
          conn (tx/connect {:initial-tx schema
                            :schema-flexibility :write})]
      (is (thrown-with-msg? Throwable #"Bad transaction meta attribute :foo at .*, not defined in system or current schema"
                            (tx/transact conn {:tx-data [{:name "Sergey"
                                                          :age  5}]
                                               :tx-meta {:foo :bar}})))
      (d/release conn)))
  (testing "meta-data is available on the indices"
    (let [conn (tx/connect)
          _    (tx/transact conn {:tx-data [{:name "Sergey"
                                             :age  5}]
                                  :tx-meta {:foo :bar}})]
      (is (= #{[tx1 :bar]}
             (d/q '[:find ?e ?v
                    :where [?e :foo ?v]]
                  @conn)))
      (d/release conn)))
  (testing "retracting metadata"
    (let [conn (tx/connect)
          _    (tx/transact conn {:tx-data [{:name "Sergey"
                                             :age  5}]
                                  :tx-meta {:foo :bar}})
          _    (tx/transact conn {:tx-data [[:db/retract tx1 :foo :bar]]})]
      (is (= #{}
             (d/q '[:find ?e ?v
                    :where [?e :foo ?v]]
                  @conn)))
      (d/release conn)))
  (testing "overwrite metadata"
    (let [conn (tx/connect)
          _    (tx/transact conn {:tx-data [{:name "Sergey"
                                             :age  5}]
                                  :tx-meta {:foo :bar}})
          _    (tx/transact conn {:tx-data [{:db/id tx1 :foo :baz}]})]
      (is (= #{[tx1 :baz]}
             (d/q '[:find ?e ?v
                    :where [?e :foo ?v]]
                  @conn)))
      (d/release conn)))
  (testing "metadata has txInstant"
    (let [conn (tx/connect)
          {:keys [tempids]} (tx/transact conn {:tx-data [{:name "Sergey"
                                                          :age  5}]
                                               :tx-meta {:foo :bar}})]
      (is (-> (d/pull @conn
                      '[:db/txInstant]
                      (:db/current-tx tempids))
              :db/txInstant
              inst?))
      (d/release conn))))

(deftest test-db-id-ident-keyword
  (testing "Using :db/ident keyword directly in :db/id (Datomic compatibility)"
    (let [db (-> (db/empty-db {:name {:db/cardinality :db.cardinality/one}})
                 (d/db-with [{:db/ident :my.entity
                              :name "Initial"}]))]
      (is (= "Initial" (-> (d/entity db :my.entity) :name)))
      (let [db (d/db-with db [{:db/id :my.entity
                               :name "Updated"}])]
        (is (= "Updated" (-> (d/entity db :my.entity) :name)))
        (is (= "Updated" (-> (d/entity db [:db/ident :my.entity]) :name)))))))

;; ---------------------------------------------------------------------------
;; `:db.fn/cas` asks "is the stored value the one I expected", and the INDEX
;; says two equal-content arrays are one value. Comparing with `=` meant the
;; answer was yes only when the caller passed back the very object it had read
;; out of the database — a value reconstructed from the wire, a file, or
;; another process failed the compare-and-swap with nothing wrong.

(tx/deftest test-cas-on-array-values
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :schema-flexibility :write}
        conn (tx/connect cfg)]
    (tx/transact conn [{:db/ident :ba :db/valueType :db.type/bytes
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :bam :db/valueType :db.type/bytes
                        :db/cardinality :db.cardinality/many}])
    (tx/transact conn [{:db/id 17592186050001
                        :ba #?(:clj (byte-array [1 2 3]) :cljs (js/Int8Array. #js [1 2 3]))
                        :bam [#?(:clj (byte-array [1 2 3]) :cljs (js/Int8Array. #js [1 2 3]))]}])
    (testing "a RECONSTRUCTED expected value compares by content, not identity"
      (is (some? (tx/transact conn [[:db.fn/cas 17592186050001 :ba
                                     #?(:clj (byte-array [1 2 3]) :cljs (js/Int8Array. #js [1 2 3]))
                                     #?(:clj (byte-array [9]) :cljs (js/Int8Array. #js [9]))]])))
      (is (some? (tx/transact conn [[:db.fn/cas 17592186050001 :bam
                                     #?(:clj (byte-array [1 2 3]) :cljs (js/Int8Array. #js [1 2 3]))
                                     #?(:clj (byte-array [8]) :cljs (js/Int8Array. #js [8]))]]))))
    (testing "and a genuinely wrong expected value still fails"
      (is (thrown? #?(:clj Exception :cljs js/Error)
                   (tx/transact conn [[:db.fn/cas 17592186050001 :ba
                                       #?(:clj (byte-array [7 7]) :cljs (js/Int8Array. #js [7 7]))
                                       #?(:clj (byte-array [1]) :cljs (js/Int8Array. #js [1]))]]))))
    (d/release conn)))
