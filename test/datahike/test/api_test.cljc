(ns datahike.test.api-test
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [is are deftest testing]]
      :clj  [clojure.test :as t :refer [is are deftest testing]])
   [datahike.test.utils :as utils]
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as dq]
   [datahike.db.interface :as dbi]
   [datahike.index.interface :as di]
   [datahike.constants :refer [tx0 user0]]))

(deftest test-transact-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "ba5b1000-0000-0000-0000-000000000001"}
             :keep-history? false
             :schema-flexibility :read}
        conn (utils/setup-db cfg)
        dvec #(utils/short-ids (utils/eav @conn %))
        ;; Carries `added` too. Used where a cardinality-one write supersedes a
        ;; previous value: the retraction is now reported alongside the
        ;; assertion, and `dvec` alone cannot tell the two apart.
        dvec+ #(conj (dvec %) (:added %))
        ivan (+ user0 1)
        oleg (+ user0 296)
        petr (+ user0 297)]
    ;; add a single datom to an existing entity; the first datom of an attribute
    ;; that is not declared declares it
    (is (= [[2048 :db/ident :name] [1 :name "Ivan"]]
           (map dvec (:tx-data (d/transact conn {:tx-data [[:db/add ivan :name "Ivan"]]})))))

    ;; retract a single datom
    (is (= [[1 :name "Ivan"]]
           (map dvec (:tx-data (d/transact conn {:tx-data [[:db/retract ivan :name "Ivan"]]})))))

    ;; retract single entity attribute
    (is (= []
           (map dvec (:tx-data (d/transact conn {:tx-data [[:db.fn/retractAttribute ivan :name]]})))))

    ;; retract all entity attributes (effectively deletes entity)
    (is (= []
           (map dvec (:tx-data (d/transact conn {:tx-data [[:db.fn/retractEntity ivan]]})))))

    ;; create a new entity (`-1`, as any other negative value, is a tempid
    ;; that will be replaced with DataScript to a next unused eid)
    (is (= '([6 :name "Ivan"])
           (map dvec (:tx-data (d/transact conn {:tx-data [[:db/add -1 :name "Ivan"]]})))))

    ;; check assigned id (here `*1` is a result returned from previous `transact` call)
    (is (= {-1 (+ user0 8), :db/current-tx (+ tx0 7)}
           (:tempids (d/transact conn {:tx-data [[:db/add -1 :name "Ivan"]]}))))

    ;; check actual datoms inserted
    (is (= '([10 :name "Ivan"])
           (map dvec (:tx-data (d/transact conn {:tx-data [[:db/add -1 :name "Ivan"]]}))))) ; => [#datahike/Datom [296 :name "Ivan"]]

    ;; tempid can also be a string
    (is (= {"ivan" (+ user0 12), :db/current-tx (+ tx0 11)}
           (:tempids (d/transact conn {:tx-data [[:db/add "ivan" :name "Ivan"]]}))))

    ;; reference another entity (must exist)
    (is (= '([2049 :db/ident :friend] [14 :friend 296])
           (map dvec (:tx-data (d/transact conn {:tx-data [[:db/add -1 :friend oleg]]})))))

    ;; create an entity and set multiple attributes (in a single transaction
    ;; equal tempids will be replaced with the same unused yet entid)
    ;; `:likes` has no schema here, so it is cardinality-one: "pizza"
    ;; supersedes "fries". The report is the transaction's net effect, so
    ;; "fries", which was never in the database, is not part of it.
    (is (= '([16 :name "Ivan" true] [2050 :db/ident :likes true] [16 :likes "pizza" true] [16 :friend 296 true])
           (map dvec+ (:tx-data (d/transact conn {:tx-data [[:db/add -1 :name "Ivan"]
                                                            [:db/add -1 :likes "fries"]
                                                            [:db/add -1 :likes "pizza"]
                                                            [:db/add -1 :friend oleg]]})))))

    ;; create an entity and set multiple attributes (alternative map form)
    (is (= '([18 :name "Ivan"] [18 :likes ["fries" "pizza"]] [18 :friend 296])
           (map dvec (:tx-data (d/transact conn {:tx-data [{:db/id  -1
                                                            :name   "Ivan"
                                                            :likes  ["fries" "pizza"]
                                                            :friend oleg}]})))))

    ;; update an entity (alternative map form). Can’t retract attributes in
    ;; map form. For cardinality many attrs, value (fish in this example)
    ;; will be added to the list of existing values
    (is (= '([296 :name "Oleg"] [296 :likes ["fish"]])
           (map dvec (:tx-data (d/transact conn {:tx-data [{:db/id  oleg
                                                            :name   "Oleg"
                                                            :likes  ["fish"]}]})))))

    ;; schema is needed for references in nested maps and for reverse attributes
    (is (= '([2049 :db/valueType :db.type/ref] [2049 :db/cardinality :db.cardinality/one])
           (map #(update (dvec %) 2 (partial d/ident @conn))
                (:tx-data (d/transact conn {:tx-data [{:db/valueType :db.type/ref
                                                       :db/cardinality :db.cardinality/one
                                                       :db/ident :friend}]})))))

    ;; ref attributes can be specified as nested map, that will create netsed entity as well
    (is (= '([299 :name "Oleg"] [300 :name "Sergey"] [299 :friend 300])
           (map dvec (:tx-data (d/transact conn {:tx-data [{:db/id  -1
                                                            :name   "Oleg"
                                                            :friend {:db/id -2
                                                                     :name "Sergey"}}]})))))

    ;; reverse attribute name can be used if you want created entity to become
    ;; a value in another entity reference
    (is (= '([302 :name "Oleg"] [296 :friend 302])
           (map dvec (:tx-data (d/transact conn {:tx-data [{:db/id  -1
                                                            :name   "Oleg"
                                                            :_friend oleg}]})))))

    ;; equivalent to
    (is (= '([304 :name "Oleg" true] [296 :friend 302 false] [296 :friend 304 true])
           (map dvec+ (:tx-data (d/transact conn {:tx-data [{:db/id  -1, :name   "Oleg"}
                                                            {:db/id oleg, :friend -1}]})))))

    ;; deprecated api
    (is (= '([306 :name "Oleg" true] [306 :likes "dates" true] [306 :friend 297 true])
           (map dvec+ (:tx-data (d/transact conn [[:db/add -1 :name "Oleg"]
                                                  [:db/add -1 :likes "pie"]
                                                  [:db/add -1 :likes "dates"]
                                                  [:db/add -1 :friend petr]])))))

    ;; lazy sequence
    (is (= '([308 :name "Oleg" true] [308 :likes "dates" true] [308 :friend 297 true])
           (map dvec+ (:tx-data (d/transact conn (take 4 [[:db/add -1 :name "Oleg"]
                                                          [:db/add -1 :likes "pie"]
                                                          [:db/add -1 :likes "dates"]
                                                          [:db/add -1 :friend petr]]))))))

    ;; incorrect arguments
    (is (thrown? clojure.lang.ExceptionInfo (d/transact conn nil)))
    (is (thrown? clojure.lang.ExceptionInfo (d/transact conn :foo)))
    (is (thrown? clojure.lang.ExceptionInfo (d/transact conn 1)))
    (is (thrown? clojure.lang.ExceptionInfo (d/transact conn {:foo "bar"})))
    (d/release conn)))

(deftest test-transact!-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "ba5b1000-0000-0000-0000-000000000001"}
             :keep-history? false
             :schema-flexibility :read}
        conn (utils/setup-db cfg)]
    ;; add a single datom to an existing entity (1)
    (is (d/transact! conn [[:db/add 17592186050001 :name "Ivan"]]))
    (d/release conn)))

    ;; retract a single datom

(deftest test-pull-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "0011aaaa-0000-0000-0000-000000000001"}
             :initial-tx [{:db/ident :likes
                           :db/cardinality :db.cardinality/many}
                          {:db/ident :friends
                           :db/cardinality :db.cardinality/many}]
             :keep-history? false
             :schema-flexibility :read}
        conn (utils/setup-db cfg)
        dvec #(vector (:e %) (:a %) (:v %))
        ;; Carries `added` too. Used where a cardinality-one write supersedes a
        ;; previous value: the retraction is now reported alongside the
        ;; assertion, and `dvec` alone cannot tell the two apart.
        dvec+ #(conj (dvec %) (:added %))]
    (is (d/transact conn [{:db/id 17592186050001
                           :name "Ivan"
                           :likes :pizza
                           :friends 17592186050002}
                          {:db/id 17592186050002
                           :name "Oleg"}]))

    (is (= {:db/id   17592186050001,
            :name    "Ivan"
            :likes   [:pizza]
            :friends [{:db/id 17592186050002, :name "Oleg"}]}
           (d/pull @conn '{:selector [:db/id :name :likes {:friends [:db/id :name]}] :eid 17592186050001})))

    (is (= {:db/id   17592186050001,
            :name    "Ivan"
            :likes   [:pizza]
            :friends [{:db/id 17592186050002, :name "Oleg"}]}
           (d/pull @conn '[:db/id :name :likes {:friends [:db/id :name]}] 17592186050001)))
    (d/release conn)))

(deftest test-pull-many-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "ba5b1000-0000-0000-0000-000000000001"}
             :initial-tx [[:db/add 17592186050001 :name "Ivan"]
                          [:db/add 17592186050002 :name "Oleg"]]
             :keep-history? false
             :schema-flexibility :read}
        conn (utils/setup-db cfg)]
    (is (= (d/pull-many @conn [:db/id :name] [17592186050001 17592186050002])
           [{:db/id 17592186050001, :name "Ivan"}
            {:db/id 17592186050002, :name "Oleg"}]))
    (d/release conn)))

(deftest test-q-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "00000000-0000-0000-0000-00000000000a"}
             :initial-tx [[:db/add -1 :name "Ivan"]
                          [:db/add -1 :likes "fries"]
                          [:db/add -1 :likes "pizza"]
                          [:db/add -1 :friend 17592186050296]]
             :keep-history? false
             :schema-flexibility :read}
        conn (utils/setup-db cfg)]
    (is (= #{["fries"] ["candy"] ["pie"] ["pizza"]}
           (d/q '[:find ?value :where [_ :likes ?value]]
                #{[17592186050001 :likes "fries"]
                  [17592186050002 :likes "candy"]
                  [17592186050003 :likes "pie"]
                  [17592186050004 :likes "pizza"]})))

    (is (= #{["fries"] ["candy"] ["pie"] ["pizza"]}
           (d/q {:query '[:find ?value :where [_ :likes ?value]]
                 :args [#{[17592186050001 :likes "fries"]
                          [17592186050002 :likes "candy"]
                          [17592186050003 :likes "pie"]
                          [17592186050004 :likes "pizza"]}]})))

    (is (= 1
           (count (d/q {:query '[:find ?value :where [_ :likes ?value]]
                        :offset 2
                        :limit 1
                        :args [#{[17592186050001 :likes "fries"]
                                 [17592186050002 :likes "candy"]
                                 [17592186050003 :likes "pie"]
                                 [17592186050004 :likes "pizza"]}]}))))

    (is (= #{["fries"] ["pie"] ["candy"] ["pizza"]}
           (d/q {:query '[:find ?value :where [_ :likes ?value]]
                 :offset 0
                 :timeout 50
                 :args [#{[17592186050001 :likes "fries"]
                          [17592186050002 :likes "candy"]
                          [17592186050003 :likes "pie"]
                          [17592186050004 :likes "pizza"]}]})))

    (is (= 2
           (count (d/q {:query '[:find ?value :where [_ :likes ?value]]
                        :offset 2
                        :timeout 50
                        :args [#{[17592186050001 :likes "fries"]
                                 [17592186050002 :likes "candy"]
                                 [17592186050003 :likes "pie"]
                                 [17592186050004 :likes "pizza"]}]}))))

    (is (= #{["fries"] ["candy"] ["pie"] ["pizza"]}
           (d/q '{:find [?value] :where [[_ :likes ?value]]}
                #{[17592186050001 :likes "fries"]
                  [17592186050002 :likes "candy"]
                  [17592186050003 :likes "pie"]
                  [17592186050004 :likes "pizza"]})))

    (is (= #{["fries"] ["candy"] ["pie"] ["pizza"]}
           (d/q {:query '{:find [?value] :where [[_ :likes ?value]]}
                 :args [#{[17592186050001 :likes "fries"]
                          [17592186050002 :likes "candy"]
                          [17592186050003 :likes "pie"]
                          [17592186050004 :likes "pizza"]}]})))

    (is (= #{["fries"] ["candy"] ["pie"] ["pizza"]}
           (d/q {:query "[:find ?value :where [_ :likes ?value]]"
                 :args [#{[17592186050001 :likes "fries"]
                          [17592186050002 :likes "candy"]
                          [17592186050003 :likes "pie"]
                          [17592186050004 :likes "pizza"]}]})))

    ;; TODO better testing
    (is (= [{:db/id (+ user0 2), :friend 17592186050296, :likes "pizza", :name "Ivan"}]
           (d/q '[:find [(pull ?e [*]) ...]
                  :where [?e :name _] [?e ?a ?v]]
                @conn)))
    (d/release conn)))

(deftest test-with-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "00000111-7bbb-0000-0000-000000000001"}
             :keep-history? false
             :schema-flexibility :read}
        conn (utils/setup-db cfg)
        data (fn [res] (map #(utils/eav (:db-after res) %) (:tx-data res)))]
    ;; add a single datom to an existing entity (1)
    (let [res (d/with @conn {:tx-data [[:db/add 17592186050001 :name "Ivan"]]})]
      (is (= #{:db/txInstant}
             (set (keys (:tx-meta res)))))
      (is (= [[2048 :db/ident :name] [17592186050001 :name "Ivan"]] (data res))))
    (let [res (d/with @conn {:tx-data [[:db/add 17592186050001 :name "Ivan"]]
                             :tx-meta {:foo :bar}})]
      (is (= {:foo :bar}
             (dissoc (:tx-meta res) :db/txInstant)))
      (is (= [[2048 :db/ident :name] [17592186050001 :name "Ivan"]] (data res))))
    (d/release conn)))

;; TODO testing properly on what?
(deftest test-db-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "00000dbb-0000-0000-0000-000000000001"}
             :keep-history? false
             :schema-flexibility :read}
        conn (utils/setup-db cfg)]
    (is (= datahike.db.DB
           (type (d/db conn))))
    (is (= datahike.db.DB
           (type @conn)))
    (d/release conn)))

(deftest test-history-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "b15700ee-0000-0000-0000-000000000001"}
             :initial-tx [{:db/ident :name
                           :db/valueType :db.type/string
                           :db/unique :db.unique/identity
                           :db/index true
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :age
                           :db/valueType :db.type/long
                           :db/cardinality :db.cardinality/one}]
             :keep-history? true
             :schema-flexibility :read}
        conn (utils/setup-db cfg)]

    (d/transact conn {:tx-data [{:name "Alice" :age 25} {:name "Bob" :age 30}]})

    (is (= #{["Alice" 25] ["Bob" 30]}
           (d/q {:query '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]
                 :args [(d/history (d/db conn))]})))

    (d/transact conn {:tx-data [{:db/id [:name "Alice"] :age 35}]})

    (is (= #{["Alice" 35] ["Bob" 30]}
           (d/q {:query '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]
                 :args [(d/db conn)]})))

    (is (= #{["Alice" 25] ["Alice" 35] ["Bob" 30]}
           (d/q {:query '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]
                 :args [(d/history (d/db conn))]})))
    (d/release conn)))

(deftest test-as-of-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "a500ffff-0000-0000-0000-000000000001"}
             :initial-tx [{:db/ident :name
                           :db/valueType :db.type/string
                           :db/unique :db.unique/identity
                           :db/index true
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :age
                           :db/valueType :db.type/long
                           :db/cardinality :db.cardinality/one}]
             :keep-history? true
             :schema-flexibility :read}
        conn (utils/setup-db cfg)]

    (d/transact conn {:tx-data [{:name "Alice" :age 25} {:name "Bob" :age 30}]})

    (Thread/sleep 100)

    (def date (java.util.Date.))

    (Thread/sleep 100)

    (d/transact conn {:tx-data [{:db/id [:name "Alice"] :age 35}]})

    (is (= #{["Alice" 25] ["Bob" 30]}
           (d/q {:query '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]
                 :args [(d/as-of (d/db conn) date)]})))

    (is (= #{["Alice" 35] ["Bob" 30]}
           (d/q {:query '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]
                 :args [(d/db conn)]})))
    (d/release conn)))

(deftest test-since-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "051ceeee-0000-0000-0000-000000000001"}
             :initial-tx [{:db/ident :name
                           :db/valueType :db.type/string
                           :db/unique :db.unique/identity
                           :db/index true
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :age
                           :db/valueType :db.type/long
                           :db/cardinality :db.cardinality/one}]
             :keep-history? true
             :schema-flexibility :read}
        conn (utils/setup-db cfg)]
    (d/transact conn {:tx-data [{:name "Alice" :age 25} {:name "Bob" :age 30}]})

    (Thread/sleep 100)

    (def date (java.util.Date.))

    (Thread/sleep 100)

    (d/transact conn [{:db/id [:name "Alice"] :age 30}])

    (is (= #{["Alice" 30]}
           (d/q '[:find ?n ?a
                  :in $ $since
                  :where
                  [$ ?e :name ?n]
                  [$since ?e :age ?a]]
                @conn
                (d/since @conn date))))

    (is (= #{["Alice" 30] ["Bob" 30]}
           (d/q {:query '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]
                 :args [(d/db conn)]})))
    (d/release conn)))

(deftest test-datoms-docs
  (let [cfg {:store {:backend :memory
                     :id #uuid "da7000aa-0000-0000-0000-000000000001"}
             :initial-tx [{:db/ident :name
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :likes
                           :db/valueType :db.type/string
                           :db/index true
                           :db/cardinality :db.cardinality/many}
                          {:db/ident :friends
                           :db/valueType :db.type/ref
                           :db/cardinality :db.cardinality/many}]
             :keep-history? false
             :schema-flexibility :read}
        db (utils/setup-db cfg)
        _ (d/transact db [{:db/id 17592186055004 :name "Ivan"}
                          {:db/id 17592186055004 :likes "fries"}
                          {:db/id 17592186055004 :likes "pizza"}
                          {:db/id 17592186055004 :friends 17592186055005}])
        _ (d/transact db [{:db/id 17592186055005 :name "Oleg"}
                          {:db/id 17592186055005 :likes "candy"}
                          {:db/id 17592186055005 :likes "pie"}
                          {:db/id 17592186055005 :likes "pizza"}])
        dvec #(utils/eav @db %)
        ;; Carries `added` too. Used where a cardinality-one write supersedes a
        ;; previous value: the retraction is now reported alongside the
        ;; assertion, and `dvec` alone cannot tell the two apart.
        dvec+ #(conj (dvec %) (:added %))]

    ;; find all datoms for entity id == 1 (any attrs and values)
    ;; sorted by attribute, in the order the attributes were declared, then value
    (is (= '([17592186055004 :name "Ivan"]
             [17592186055004 :likes "fries"]
             [17592186055004 :likes "pizza"]
             [17592186055004 :friends 17592186055005])
           (map dvec (d/datoms @db {:index :eavt :components [17592186055004]}))))
          ;; => (#datahike/Datom [1 :friends 2]
          ;;     #datahike/Datom [1 :likes \"fries\"]
          ;;     #datahike/Datom [1 :likes \"pizza\"]
          ;;     #datahike/Datom [1 :name \"Ivan\"])

    ;; find all datoms for entity id == 1 and attribute == :likes (any values)
    ;; sorted by value
    (is (= '([17592186055004 :likes "fries"]
             [17592186055004 :likes "pizza"])
           (map dvec (d/datoms @db {:index :eavt :components [17592186055004 :likes]}))))
    ;; => (#datahike/Datom [1 :likes \"fries\"]
    ;;     #datahike/Datom [1 :likes \"pizza\"])

    ;; find all datoms for entity id == 1, attribute == :likes and value == \"pizza\"
    (is (= '([17592186055004 :likes "pizza"])
           (map dvec (d/datoms @db {:index :eavt :components [17592186055004 :likes "pizza"]}))))
    ;; => (#datahike/Datom [1 :likes \"pizza\"])

    ;; find all datoms for attribute == :likes (any entity ids and values)
    ;; sorted by entity id, then value
    (is (= '([17592186055004 :likes "fries"]
             [17592186055004 :likes "pizza"]
             [17592186055005 :likes "candy"]
             [17592186055005 :likes "pie"]
             [17592186055005 :likes "pizza"])
           (map dvec (d/datoms @db {:index :aevt :components [:likes]}))))
      ;; => (#datahike/Datom [1 :likes \"fries\"]
      ;;     #datahike/Datom [1 :likes \"pizza\"]
      ;;     #datahike/Datom [2 :likes \"candy\"]
      ;;     #datahike/Datom [2 :likes \"pie\"]
      ;;     #datahike/Datom [2 :likes \"pizza\"])

    ;; find all datoms that have attribute == `:likes` and value == `\"pizza\"` (any entity id)
    ;; `:likes` must be a unique attr, reference or marked as `:db/index true`
    (is (= '([17592186055004 :likes "pizza"]
             [17592186055005 :likes "pizza"])
           (map dvec (d/datoms @db {:index :avet :components [:likes "pizza"]}))))
    ;; => (#datahike/Datom [1 :likes \"pizza\"]
    ;;     #datahike/Datom [2 :likes \"pizza\"])

    ;; find all datoms sorted by entity id, then attribute, then value
    (is (= '([17592186055004 :name "Ivan"]
             [17592186055004 :likes "fries"]
             [17592186055004 :likes "pizza"]
             [17592186055004 :friends 17592186055005]
             [17592186055005 :name "Oleg"]
             [17592186055005 :likes "candy"]
             [17592186055005 :likes "pie"]
             [17592186055005 :likes "pizza"])
           (into [] (comp (filter #(< user0 (:e %))) (map dvec)) (d/datoms @db {:index :eavt})))
        "after the system entities and the attributes")

    ;; get all values of :db.cardinality/many attribute
    (is (= '("fries" "pizza")
           (->> (d/datoms @db {:index :eavt :components [17592186055004 :likes]})
                (map :v))))

    ;; lookup entity ids by attribute value
    (is (= '(17592186055004 17592186055005)
           (->> (d/datoms @db {:index :avet :components [:likes "pizza"]})
                (map :e))))

    ;; find all entities with a specific attribute
    (is (= '(17592186055004 17592186055005)
           (->> (d/datoms @db {:index :aevt :components [:name]})
                (map :e))))

    ;; find “singleton” entity by its attr
    (is (= 17592186055004
           (->> (d/datoms @db {:index :aevt :components [:name]})
                first :e)))

    ;; find N entities with lowest attr value (e.g. 10 earliest posts)
    #_(is (= "fail"
             (->> (d/datoms @db {:index :avet :components [:name]})
                  (take 2))))

    ;; find N entities with highest attr value (e.g. 10 latest posts)
    #_(is (= "fail"
             (->> (d/datoms @db {:index :avet :components [:name]})
                  (reverse)
                  (take 2))
             (map dvec (d/datoms @db {:index :eavt})))) ; => (...)))

    ;; get all values of :db.cardinality/many attribute
    (is (= '("fries" "pizza")
           (->> (d/datoms @db {:index :eavt :components [17592186055004 :likes]})
                (map :v))))

    ;; lookup entity ids by attribute value
    (is (= '(17592186055004 17592186055005)
           (->> (d/datoms @db {:index :avet :components [:likes "pizza"]})
                (map :e))))

    ;; find all entities with a specific attribute
    (is (= '(17592186055004 17592186055005)
           (->> (d/datoms @db {:index :aevt :components [:name]})
                (map :e))))

    ;; find “singleton” entity by its attr
    (is (= 17592186055004
           (->> (d/datoms @db {:index :aevt :components [:name]})
                first :e)))

    ;; find N entities with lowest attr value (e.g. 10 earliest posts)
    #_(is (= "fail"
             (->> (d/datoms @db {:index :avet :components [:name]})
                  (take 2))))

    ;; find N entities with highest attr value (e.g. 10 latest posts)
    #_(is (= "fail"
             (->> (d/datoms @db {:index :avet :components [:name]})
                  (reverse)
                  (take 2))))
    (d/release db)))

(deftest test-seek-datoms-doc
  (let [cfg {:store {:backend :memory
                     :id #uuid "5eeeeeee-da70-00aa-0000-000000000001"}
             :initial-tx  [{:db/ident :name
                            :db/valueType :db.type/string
                            :db/index true
                            :db/cardinality :db.cardinality/one}
                           {:db/ident :likes
                            :db/valueType :db.type/string
                            :db/index true
                            :db/cardinality :db.cardinality/many}
                           {:db/ident :friends
                            :db/valueType :db.type/ref
                            :db/index true
                            :db/cardinality :db.cardinality/many}]
             :keep-history? false
             :schema-flexibility :read}
        db (utils/setup-db cfg)
        dvec #(utils/eav @db %)
        _ (d/transact db {:tx-data [{:db/id 17592186055004 :name "Ivan"}
                                    {:db/id 17592186055004 :likes "fries"}
                                    {:db/id 17592186055004 :likes "pizza"}
                                    {:db/id 17592186055004 :friends 17592186055005}
                                    {:db/id 17592186055005 :likes "candy"}
                                    {:db/id 17592186055005 :likes "pie"}
                                    {:db/id 17592186055005 :likes "pizza"}]})]

    (is (= '([17592186055004 :name "Ivan"]
             [17592186055004 :likes "fries"]
             [17592186055004 :likes "pizza"]
             [17592186055004 :friends 17592186055005]
             [17592186055005 :likes "candy"]
             [17592186055005 :likes "pie"]
             [17592186055005 :likes "pizza"])
           (map dvec (d/seek-datoms @db {:index :eavt :components [17592186055004]}))))

    (is (= '([17592186055004 :likes "fries"]
             [17592186055004 :likes "pizza"]
             [17592186055004 :friends 17592186055005]
             [17592186055005 :likes "candy"]
             [17592186055005 :likes "pie"]
             [17592186055005 :likes "pizza"])
           (map dvec (d/seek-datoms @db {:index :eavt :components [17592186055004 :likes]}))))

    (is (= '([17592186055005 :likes "candy"]
             [17592186055005 :likes "pie"]
             [17592186055005 :likes "pizza"])
           (map dvec (d/seek-datoms @db {:index :eavt :components [17592186055005]}))))

    (is (= '([17592186055005 :likes "pie"]
             [17592186055005 :likes "pizza"])
           (map dvec (d/seek-datoms @db {:index :eavt :components [17592186055005 :likes "fish"]}))))
    (d/release db)))

(deftest test-index-range-doc
  (let [cfg {:store {:backend :memory
                     :id #uuid "5eeeeeee-da70-00aa-0000-000000000001"}
             :initial-tx [{:db/ident :name
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :likes
                           :db/index true
                           :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/many}
                          {:db/ident :age
                           :db/unique :db.unique/identity
                           :db/valueType :db.type/long
                           :db/cardinality :db.cardinality/many}]
             :keep-history? false
             :schema-flexibility :read}
        db (utils/setup-db cfg)
        dvec #(utils/short-ids (utils/eav @db %))
        _ (d/transact db {:tx-data [{:name "Ivan"}
                                    {:likes "fries"}
                                    {:likes "pizza"}
                                    {:age 19}
                                    {:likes "candy"}
                                    {:likes "pie"}
                                    {:likes "pizza"}]})]
    (is (= '([7 :likes "candy"] [4 :likes "fries"] [8 :likes "pie"] [5 :likes "pizza"] [9 :likes "pizza"])
           (map dvec (d/index-range @db {:attrid :likes :start "a" :end "zzzzzzzzz"}))))

    (is (= '([4 :likes "fries"] [8 :likes "pie"])
           (map dvec (d/index-range @db {:attrid :likes :start "egg" :end "pineapple"}))))
    (d/release db)))

(deftest test-database-hash
  (testing "Hashing without history"
    (let [cfg {:store {:backend :memory
                       :id #uuid "ba5b1000-0000-0000-0000-000000000001"}
               :keep-history? false
               :schema-flexibility :read}
          conn (utils/setup-db cfg false)
          _ (d/transact conn [{:db/ident :name}])
          hash-0 (hash @conn)]
      (testing "hash remains after reconnecting"
        (is (= hash-0 (-> (d/connect cfg) deref hash))))
      (testing "add entity to database"
        (let [_ (d/transact conn [{:db/id 17592186050001 :name "Max Mustermann"}])
              hash-1 (hash @conn)]
          (is (= hash-1 (-> (d/connect cfg) deref hash)))
          (testing "remove entity again"
            (let [_ (d/transact conn [[:db/retractEntity 17592186050001]])
                  hash-2 (hash @conn)]
              (is (not= hash-2 hash-1))
              (is (= hash-0 hash-2))))))
      (d/release conn)))
  (testing "Hashing with history"
    (let [cfg {:store {:backend :memory
                       :id #uuid "ba5b1001-0000-0000-0000-000000000001"}
               :keep-history? true
               :schema-flexibility :read}
          conn (utils/setup-db cfg false)
          _ (d/transact conn [{:db/ident :name}])
          hash-0 (hash @conn)]
      (testing "hash remains after reconnecting"
        (is (= hash-0 (-> (d/connect cfg) deref hash))))
      (testing "add entity to database"
        (let [_ (d/transact conn [{:db/id 17592186050001 :name "Max Mustermann"}])
              hash-1 (hash @conn)]
          (is (= hash-1 (-> (d/connect cfg) deref hash)))
          (testing "retract entity again"
            (let [_ (d/transact conn [[:db/retractEntity 17592186050001]])
                  hash-2 (hash @conn)]
              (is (not= hash-1 hash-2))
              (is (not= hash-0 hash-2))))))
      (d/release conn))))

(deftest test-database-schema
  (letfn [(test-schema [cfg]
            (let [conn                      (utils/setup-db cfg)
                  name-schema               {:db/ident       :name
                                             :db/valueType   :db.type/string
                                             :db/cardinality :db.cardinality/one
                                             :db/unique      :db.unique/identity}
                  related-to-schema         {:db/ident       :related-to
                                             :db/valueType   :db.type/ref
                                             :db/cardinality :db.cardinality/many}
                  age-schema                {:db/ident       :age
                                             :db/valueType   :db.type/long
                                             :db/cardinality :db.cardinality/one
                                             :db/noHistory   true}
                  coerced-schema            (fn [db]
                                              (reduce-kv
                                               (fn [m k v]
                                                 (assoc m k (dissoc v :db/id)))
                                               {}
                                               (d/schema db)))
                  name-reverse-schema       {:db/ident           #{:name}
                                             :db/index           #{:name}
                                             :db.unique/identity #{:name}
                                             :db/unique          #{:name}
                                             ;; :name is a string → subject to the value-size model
                                             :db.attr/constrained #{:name}}
                  age-reverse-schema        (-> name-reverse-schema
                                                (update :db/ident conj :age)
                                                (assoc :db/noHistory #{:age}))
                  related-to-reverse-schema (-> age-reverse-schema
                                                (update :db/ident conj :related-to)
                                                (update :db/index conj :related-to)
                                                (assoc :db.cardinality/many #{:related-to})
                                                (assoc :db.type/ref #{:related-to}))]
              (d/transact conn {:tx-data [name-schema]})
              (is (= {:name name-schema}
                     (coerced-schema @conn)))
              (is (= name-reverse-schema (d/reverse-schema @conn)))

              (d/transact conn {:tx-data [age-schema]})
              (is (= {:name name-schema
                      :age  age-schema}
                     (coerced-schema @conn)))
              (is (= age-reverse-schema
                     (d/reverse-schema @conn)))

              (d/transact conn {:tx-data [related-to-schema]})
              (is (= {:name       name-schema
                      :age        age-schema
                      :related-to related-to-schema}
                     (coerced-schema @conn)))
              (is (= related-to-reverse-schema
                     (d/reverse-schema @conn)))
              (d/release conn)))]
    (let [base-cfg {:store              {:backend :memory
                                         :id      #uuid "a0100000-0000-0000-0000-000000000001"}
                    :keep-history?      false
                    :schema-flexibility :write}]
      (testing "Empty database without any schema"
        (let [conn (do
                     (d/delete-database base-cfg)
                     (d/create-database base-cfg)
                     (d/connect base-cfg))]
          (is (= {}
                 (d/schema @conn)))
          (is (= {}
                 (d/reverse-schema @conn)))
          (d/release conn)))
      (testing "Empty database with write flexibility"
        (test-schema base-cfg))
      (testing "Empty database with read flexibility"
        (test-schema (assoc base-cfg :schema-flexibility :read))))))

(deftest test-db-meta
  (let [cfg {:store              {:backend :memory
                                  :id      #uuid "a0100000-0000-0000-0000-000000000002"}
             :keep-history?      false
             :schema-flexibility :write}
        conn (utils/setup-db cfg)]
    (is (= #{:datahike/version :datahike/id :datahike/created-at :konserve/version :persistent.set/version :datahike/commit-id
             :datahike/updated-at :datahike/incarnation}
           (-> @conn :meta keys set)))
    (d/release conn)))

(defn- recounted
  "What `d/metrics` reports, from the datoms."
  [db]
  (let [n #(count (seq (get db %)))
        datoms (d/datoms db :eavt)]
    (cond-> {:count             (count datoms)
             :avet-count        (n :avet)
             :per-attr-counts   (frequencies (map #(d/ident db (:a %)) datoms))
             :per-entity-counts (frequencies (map :e datoms))}
      (dbi/-keep-history? db) (assoc :temporal-count (n :temporal-eavt)
                                     :temporal-avet-count (n :temporal-avet)))))

(deftest test-metrics
  (doseq [flexibility [:write :read]
          history?    [true false]
          :let [write? (= :write flexibility)
                conn   (utils/setup-db {:keep-history? history? :schema-flexibility flexibility})
                start  (d/metrics @conn)]]
    (testing (str flexibility ", history " history?)
      (when write?
        (d/transact conn [{:db/ident       :name
                           :db/cardinality :db.cardinality/one
                           :db/index       true
                           :db/unique      :db.unique/identity
                           :db/valueType   :db.type/string}
                          {:db/ident       :parents
                           :db/cardinality :db.cardinality/many
                           :db/valueType   :db.type/ref}
                          {:db/ident       :age
                           :db/cardinality :db.cardinality/one
                           :db/valueType   :db.type/long}]))
      (let [{donald "donald" daisy "daisy"}
            (:tempids (d/transact conn [{:db/id "donald" :name "Donald" :age 35}
                                        {:db/id "daisy" :name "Daisy" :age 35}]))
            {dinky "dinky"} (:tempids (d/transact conn [{:db/id "dinky" :name "Dinky" :age 5}]))]
        (d/transact conn [[:db/add dinky :parents daisy]])
        (when write? (d/transact conn [[:db/add dinky :parents donald]]))
        (d/transact conn [[:db/retractEntity donald]])
        (is (not (contains? (d/metrics @conn) :per-entity-counts))
            "per-entity counts are a full walk, so only on request")
        (let [metrics (d/metrics @conn {:per-entity-counts? true})
              grown   (fn [k] (- (k metrics) (k start)))]
          (is (= (recounted @conn) (select-keys metrics (keys (recounted @conn)))))
          (is (= {:name 2 :age 2 :parents 1} (select-keys (:per-attr-counts metrics) [:name :age :parents])))
          (is (= {daisy 2 dinky 3} (select-keys (:per-entity-counts metrics) [donald daisy dinky])))
          (is (= (+ 5
                    (if write? 11 3)
                    (if history? (if write? 6 4) 0))
                 (grown :count))
              "the entities, the attributes and the transactions")
          (when history?
            ;; the retracted entity: its name and age, and with the schema the
            ;; reference to it, asserted and retracted
            (is (= (if write? 6 4) (grown :temporal-count)))
            (is (= (if write? 4 0) (grown :temporal-avet-count))))))
      (d/release conn))))

(deftest test-no-history-datoms-in-empty-db
  (let [conn (utils/setup-db {:keep-history? true :schema-flexibility :write})]
    (is (= (count db/ref-datoms) (count (d/datoms (d/history @conn) :eavt)))
        "only the system entities")
    (d/release conn)))
