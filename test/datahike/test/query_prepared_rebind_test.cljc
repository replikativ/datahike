(ns datahike.test.query-prepared-rebind-test
  "A cached plan is rebound per call with the values of one-row input
   relations (execute/bind-plan-consts). A value it cannot bind soundly must
   leave the query to the relation path, never change the answer. Found by the
   :in binding differential harness."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [deftest is testing]]
      :clj  [clojure.test :as t :refer [deftest is testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as dq]
   [datahike.query.resolve :as qr]))

(defn- test-db []
  ;; built in memory with db-with: synchronous on both platforms
  (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}
                           :friend {:db/valueType :db.type/ref}})
             [{:db/id 1 :uid "u0" :name "alice" :nick "al" :age 30 :friend 3}
              {:db/id 2 :uid "u1" :name "bob" :age 40}
              {:db/id 3 :db/ident :person/carol}]))

(defn- answers [query & args]
  (let [run (fn [planner?]
              (binding [dq/*disable-planner* (not planner?)
                        dq/*query-result-cache?* false]
                (apply d/q query args)))]
    {:planner (run true) :base (run false)}))

(defn- same [x] {:planner x :base x})

(deftest an-attribute-variable-bound-by-a-one-row-input
  ;; The plan scans every attribute for a variable one; writing the one value
  ;; into the clause afterwards did not narrow the scan, so the planner
  ;; returned every attribute value of the entity.
  (let [db (test-db)]
    (is (= (same #{["alice"]})
           (answers '[:find ?v :in $ [?a ...] :where [?e ?a ?v] [?e :uid "u0"]] db [:name])))
    (is (= (same #{["alice"]})
           (answers '[:find ?v :in $ [?a ?w] :where [?e ?a ?v] [?e :uid ?w]] db [:name "u0"])))
    (is (= (same #{["alice"]})
           (answers '[:find ?v :in $ [[?a]] :where [?e ?a ?v] [?e :uid "u0"]] db [[:name]])))
    (is (= (same #{[:name "alice"]})
           (answers '[:find ?a ?v :in $ [?a ...] :where [?e ?a ?v] [?e :uid "u0"]] db [:name])))
    (testing "two values and a scalar were already right"
      (is (= (same #{["alice"] ["al"]})
             (answers '[:find ?v :in $ [?a ...] :where [?e ?a ?v] [?e :uid "u0"]] db [:name :nick])))
      (is (= (same #{["alice"]})
             (answers '[:find ?v :in $ ?a :where [?e ?a ?v] [?e :uid "u0"]] db :name))))))

(deftest a-non-integral-number-is-no-entity-id
  ;; The seek coerced any number to a long, so 1.0 and 1.50M found entity 1.
  (let [db (test-db)
        q '[:find ?n :in $ ?x :where [?x :name ?n]]]
    (is (= (same #{["alice"]}) (answers q db 1)) "entity 1, for reference")
    ;; in JavaScript 1.0 and 1 are the same number
    (doseq [x #?(:clj [1.0 1.50M 1.5] :cljs [1.5])]
      (is (= (same #{}) (answers q db x)) (pr-str x)))))

(deftest an-attribute-input-beside-an-inline-lookup-ref-is-folded
  ;; written into the clause before planning, like any scalar attribute input,
  ;; so the plan seeks the entity's one attribute
  (let [db (test-db)]
    (is (= (same #{["alice"]})
           (answers '[:find ?v :in $ ?a :where [[:uid "u0"] ?a ?v]] db :name)))))

(deftest a-transaction-input-constrains-a-merge
  ;; the merge checked the tx only while it was a variable
  (let [db (test-db)
        tx (d/q '[:find ?t . :where [?e :uid "u0"] [?e :nick _ ?t]] db)]
    (is (= (same #{["al"]})
           (answers '[:find ?v :in $ ?t :where [?e :uid "u0"] [?e :nick ?v ?t]] db tx)))
    (is (= (same #{})
           (answers '[:find ?v :in $ ?t :where [?e :uid "u0"] [?e :nick ?v ?t]] db (inc tx))))))

(deftest an-attribute-input-that-names-no-attribute-matches-nothing
  ;; written into the attribute slot, nil read as a wildcard there
  (let [db (test-db)]
    (doseq [q '[[:find ?v :in $ ?a :where [[:uid "u0"] ?a ?v]]
                [:find ?v :in $ ?a :where [?e ?a ?v] [?e :uid "u0"]]]]
      (is (= (same #{}) (answers q db nil)) (pr-str q)))))

(deftest a-vector-in-a-predicate-argument-is-data
  ;; `[[:tag "x"] ?x]` inside a predicate is not a pattern: ?x stays a value
  (let [db (test-db)
        q '[:find ?e :in $ ?x :where [?e :age ?x] [(some? [[:tag "x"] ?x])]]]
    (is (= (same #{[1]}) (answers q db 30)))
    (is (= (same #{[2]}) (answers q db 40)))))

(deftest attribute-keywords-name-their-entities
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/ident :name :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}])
               (d/db-with [{:name "Alice"} {:name "Bob"}]))]
    (is (= (same #{["Alice"] ["Bob"]}) (answers '[:find ?n :where [_ ?a ?n] [?a :db/ident :name]] db)))
    (is (= (same #{["Alice" :name] ["Bob" :name]}) (answers '[:find ?n ?x :where [_ ?a ?n] [?a :db/ident ?x]] db)))
    (is (= (same #{[:name]}) (answers '[:find ?x :in $ ?a :where [?a :db/ident ?x]] db :name)))))

(deftest a-tuple-value-in-a-ref-column-is-data
  ;; the join resolved any vector in an entity column, and [1 2 3] made entid
  ;; throw; only a real lookup ref is resolved
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/ident :item/attr :db/valueType :db.type/ref
                            :db/cardinality :db.cardinality/one}])
               (d/db-with [{:db/id 100 :item/attr 100}]))]
    (is (= (same #{})
           (answers '[:find ?x :where [(ground [1 2 3]) ?x] [100 :item/attr ?x]] db)))))

(deftest attributes-with-an-ident-join-as-entities-under-schema-on-read
  (let [db (-> (db/empty-db nil {:schema-flexibility :read})
               (d/db-with [{:db/id 1 :db/ident :name}])
               (d/db-with [{:db/id 2 :name "Alice"}]))]
    (is (= (same #{["Alice"]}) (answers '[:find ?n :where [_ ?a ?n] [?a :db/ident :name]] db)))))

(deftest stored-values-are-not-reinterpreted-as-lookup-refs
  ;; a tuple stored as data is no lookup ref of the ref attribute it is
  ;; compared with, and one that does not resolve must not throw
  (let [db (-> (db/empty-db {:uid {:db/unique :db.unique/identity}
                             :owner {:db/valueType :db.type/ref
                                     :db/unique :db.unique/identity}
                             :friend {:db/valueType :db.type/ref}})
               (d/db-with [{:db/id 100 :uid "u0" :friend 200}
                           {:db/id 200 :uid "u1"}]))]
    (is (= (same #{})
           (answers '[:find ?x :in $ ?x :where [100 :friend ?x]] db [:owner "external"])))
    (is (= (same #{[200]})
           (answers '[:find ?x :where [100 :friend ?x]] db))))
  (testing "a stored tuple joined with a ref is not resolved as a lookup ref"
    (let [db (-> (db/empty-db {:uid {:db/unique :db.unique/identity}
                               :payload {:db/valueType :db.type/tuple
                                         :db/tupleTypes [:db.type/keyword :db.type/string]}
                               :friend {:db/valueType :db.type/ref}})
                 (d/db-with [{:db/id 100 :uid "u0" :payload [:uid "u1"] :friend 200}
                             {:db/id 200 :uid "u1"}]))]
      (is (= (same #{})
             (answers '[:find ?x :where [100 :payload ?x] [100 :friend ?x]] db))))))

(deftest an-enum-ident-input-that-is-also-a-schemaless-attribute
  ;; under schema-on-read a keyword can be an ident and an attribute at once;
  ;; an input naming it in entity position still resolves
  (let [db (-> (db/empty-db nil {:schema-flexibility :read})
               (d/db-with [{:db/id 1 :db/ident :status/ready}])
               (d/db-with [{:db/id 2 :status/ready true}]))]
    (is (= (same #{[:status/ready]})
           (answers '[:find ?x :in $ ?i :where [?i :db/ident ?x]] db :status/ready)))))

(deftest a-numeric-attribute-survives-the-relation-path-on-history
  ;; an attribute variable bound by a one-row input takes the relation path;
  ;; on ClojureScript its tuples turned a numeric attribute id into nil
  (let [db (-> (db/empty-db nil {:attribute-refs? true :keep-history? true
                                 :schema-flexibility :write})
               (d/db-with [{:db/ident :name :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}])
               (d/db-with [{:db/id 10000 :name "Alice"}]))
        aid (d/q '[:find ?a . :where [?a :db/ident :name]] db)]
    (is (= (same #{["Alice"]})
           (answers '[:find ?v :in $ [?a ...] :where [10000 ?a ?v]] (d/history db) [aid])))))

(deftest an-attribute-input-a-function-also-binds-stays-a-binding
  ;; folded, its value would be written into the function's output position
  (let [db (test-db)]
    (is (= (same #{["alice"]})
           (answers '[:find ?v :in $ ?a :where [[:uid "u0"] ?a ?v] [(identity :name) ?a]]
                    db :name)))))

(deftest lookup-ref-inputs-keep-their-value-outside-entity-slots
  (let [db (test-db)
        x [:db/ident :person/carol]]
    (is (= (same #{[x]}) (answers '[:find ?y :in $ ?x :where [(identity ?x) ?y]] db x)))
    (is (= (same #{}) (answers '[:find ?e :in $ ?x :where [?e :friend ?f] [(= ?f ?x)]] db x)))
    (is (= (same #{}) (answers '[:find ?e ?a :in $ ?x :where [?e ?a ?x]] db x)))
    (is (= (same #{[1 x]})
           (answers '[:find ?e ?y :in $ ?x :where [?e :friend ?x] [(identity ?x) ?y]] db x)))
    ;; A single column can contain two different representations of one eid.
    (is (= (same #{[x] [3]})
           (answers '[:find ?y :in $ [?x ...] :where [(identity ?x) ?y]] db [x 3])))))

(deftest lookup-ref-inputs-name-attributes-in-the-consuming-source
  (let [lookup [:db/ident :uid]
        schema [{:db/ident :uid :db/valueType :db.type/string
                 :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}]]
    (doseq [refs? [false true]]
      (let [db (-> (db/empty-db nil {:schema-flexibility :write :attribute-refs? refs?})
                   (d/db-with schema)
                   (d/db-with [{:uid "a"}]))]
        (doseq [missing [[:db/ident :absent] [:uid "a"]]]
          (is (= (same #{}) (answers '[:find ?v :in $ ?a :where [?e ?a ?v]] db missing))))
        (doseq [[form input] [['?a lookup]
                              ['[?a ...] [lookup]]
                              ['[?a _] [lookup :unused]]
                              ['[[?a]] [[lookup]]]]]
          (let [query [:find '?a '?v :in '$ form :where '[?e ?a ?v]]]
            (is (= (same #{[lookup "a"]}) (answers query db input)) (pr-str [refs? form]))
            (is (= (same #{[lookup "a"]})
                   (answers (conj query '[?e :uid "a"]) db input)) (pr-str [refs? form :join]))))))))

(deftest source-qualified-patterns-accept-list-and-vector-spellings
  (let [db (test-db)]
    (doseq [pattern [#(apply list %) vec]]
      (is (= (same #{[1]})
             (answers [:find '?e :in '$ '$b :where (pattern '[$b ?e :friend [:db/ident :person/carol]])]
                      db db)))
      (is (= (same #{["alice"]})
             (answers [:find '?name :in '$ '$b :where (pattern '[$b [:uid "u0"] :name ?name])]
                      db db))))))

(deftest ident-and-eid-inputs-retain-separate-rows
  (let [db (test-db)
        query '[:find ?k ?e :in $ [?k ...] :where [?e :friend ?k]]]
    (doseq [alias [:person/carol [:db/ident :person/carol]]]
      (is (= (same #{[alias 1] [3 1]})
             (answers query db [alias 3 :person/missing]))))))

(deftest transaction-inputs-resolve-before-filtering
  (let [db (d/db-with (test-db) [{:db/id 104 :name "target"}
                                 [:db/add :db/current-tx :db/ident :tx/target]])
        query '[:find ?e ?tx :in $ ?tx :where [?e :name "target" ?tx]]]
    (doseq [tx [:tx/target [:db/ident :tx/target]]]
      (is (= (same #{[104 tx]}) (answers query db tx))))))

(deftest a-paired-input-uses-each-attributes-value-type
  (let [db (test-db)
        query '[:find ?e ?a ?v :in $ [[?a ?v]] :where [?e ?a ?v]]
        inputs [[:friend :person/carol] [:db/ident :person/carol]]
        expected #{[1 :friend :person/carol] [3 :db/ident :person/carol]}]
    (is (= (same expected) (answers query db inputs)))))

(deftest a-runtime-function-and-scan-can-both-bind-the-ident
  (let [db (d/db-with (test-db) [{:db/id 3 :name "carol"}])
        source '[3 :name ?text]
        binder '[(person/ident ?text) ?k]
        consumer '[?k :db/ident ?ident]]
    (binding [qr/*symbol-resolver* {'person/ident #(keyword "person" %)}]
      (doseq [[clauses result] [[[source binder consumer] #{[:person/carol :person/carol]}]
                                [[source consumer binder] #{}]
                                [[binder consumer source] #{}]]]
        (is (= (same result) (answers (into '[:find ?k ?ident :where] clauses) db)))))))

(deftest literal-representations-survive-warm-query-caches
  (let [db (test-db)
        query '[:find ?v :in $ % :where (wrapper ?v)]
        representation (fn [v] (if (seq? v) (list? v) (#?(:clj class :cljs type) v)))]
    (doseq [cache? [false true] base? [false true]
            arg [[:key 1] (list :key 1) [:key 1]
                 #?@(:clj [(with-meta [:x] {:type :tagged}) (with-meta (list :x) {:type :tagged})])
                 (with-meta [:x] {:tag :a}) (with-meta [:x] {:tag :b})
                 (array-map :a 1 :b 2) (array-map :b 2 :a 1)
                 #?@(:clj [1 1N (seq [:key 1.50M]) (list :key 1.50M) (seq [:key 1.50M])])]]
      (let [clause [(list 'identity [arg]) '?v]
            rules [[(list 'wrapper '?v) clause]]]
        (binding [dq/*query-result-cache?* cache? dq/*disable-planner* base?]
          (doseq [rows [(d/q query db rules)
                        (d/q [:find '?v :where clause] db)
                        (d/q '[:find ?v :in $ ?v] db [arg])]]
            (is (= #{[[arg]]} rows))
            (is (= (representation arg) (-> rows ffirst first representation)))
            (when (map? arg) (is (= (seq arg) (-> rows ffirst first seq))))
            (is (= (meta arg) (-> rows ffirst first meta)))))))))
