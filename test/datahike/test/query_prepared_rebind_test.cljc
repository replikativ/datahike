(ns datahike.test.query-prepared-rebind-test
  "A cached plan is rebound per call with the values of one-row input
   relations (execute/bind-plan-consts). A value it cannot bind soundly must
   leave the query to the relation path, never change the answer. Found by the
   :in binding differential harness."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [deftest is testing]]
      :clj  [clojure.test :as t :refer [deftest is testing]])
   [org.replikativ.persistent-sorted-set :as pss]
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.metrics :as metrics]
   [datahike.query :as dq]
   [datahike.query.plan :as plan]
   [datahike.query.resolve :as qr]
   [datahike.writing :as writing]))

(deftest relation-operation-order
  (let [scan {:op :pattern-scan :source '$old}
        merge-op {:op :pattern-scan :source '$old :optional? true}
        pred {:op :predicate :fn-sym 'some?}
        group {:op :entity-group :scan-op scan :merge-ops [merge-op]}
        ops [(assoc group :attached-preds [pred]) scan]]
    (is (= [group pred scan] (plan/relation-ops ops true)))
    (is (= [scan merge-op pred scan] (plan/relation-ops ops false)))
    (let [ready [group pred]]
      (is (identical? ready (plan/relation-ops ready true))))))

(defn- test-db []
  ;; built in memory with db-with: synchronous on both platforms
  (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}
                           :friend {:db/valueType :db.type/ref}})
             [{:db/id 17592186050001 :uid "u0" :name "alice" :nick "al" :age 30 :friend 17592186050003}
              {:db/id 17592186050002 :uid "u1" :name "bob" :age 40}
              {:db/id 17592186050003 :db/ident :person/carol}]))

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
    (is (= (same #{["alice"]}) (answers q db 17592186050001)) "entity 1, for reference")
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
    (is (= (same #{[17592186050001]}) (answers q db 30)))
    (is (= (same #{[17592186050002]}) (answers q db 40)))))

(deftest attribute-keywords-name-their-entities
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/ident :name :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}])
               (d/db-with [{:name "Alice"} {:name "Bob"}]))]
    (is (= (same #{["Alice"] ["Bob"]}) (answers '[:find ?n :where [_ ?a ?n] [?a :db/ident :name]] db)))
    (is (= (same #{["Alice" :name] ["Bob" :name]}) (answers '[:find ?n ?x :where [?e :name _] [?e ?a ?n] [?a :db/ident ?x]] db)))
    (is (= (same #{[:name]}) (answers '[:find ?x :in $ ?a :where [?a :db/ident ?x]] db :name)))))

(deftest a-tuple-value-in-a-ref-column-is-data
  ;; the join resolved any vector in an entity column, and [1 2 3] made entid
  ;; throw; only a real lookup ref is resolved
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/ident :item/attr :db/valueType :db.type/ref
                            :db/cardinality :db.cardinality/one}])
               (d/db-with [{:db/id 17592186050100 :item/attr 17592186050100}]))]
    (is (= (same #{})
           (answers '[:find ?x :where [(ground [1 2 3]) ?x] [17592186050100 :item/attr ?x]] db)))))

(deftest attributes-with-an-ident-join-as-entities-under-schema-on-read
  (let [db (-> (db/empty-db nil {:schema-flexibility :read})
               (d/db-with [{:db/id 17592186050001 :db/ident :name}])
               (d/db-with [{:db/id 17592186050002 :name "Alice"}]))]
    (is (= (same #{["Alice"]}) (answers '[:find ?n :where [_ ?a ?n] [?a :db/ident :name]] db)))))

(deftest stored-values-are-not-reinterpreted-as-lookup-refs
  ;; a tuple stored as data is no lookup ref of the ref attribute it is
  ;; compared with, and one that does not resolve must not throw
  (let [db (-> (db/empty-db {:uid {:db/unique :db.unique/identity}
                             :owner {:db/valueType :db.type/ref
                                     :db/unique :db.unique/identity}
                             :friend {:db/valueType :db.type/ref}})
               (d/db-with [{:db/id 17592186050100 :uid "u0" :friend 17592186050200}
                           {:db/id 17592186050200 :uid "u1"}]))]
    (is (= (same #{})
           (answers '[:find ?x :in $ ?x :where [17592186050100 :friend ?x]] db [:owner "external"])))
    (is (= (same #{[17592186050200]})
           (answers '[:find ?x :where [17592186050100 :friend ?x]] db))))
  (testing "a stored tuple joined with a ref is not resolved as a lookup ref"
    (let [db (-> (db/empty-db {:uid {:db/unique :db.unique/identity}
                               :payload {:db/valueType :db.type/tuple
                                         :db/tupleTypes [:db.type/keyword :db.type/string]}
                               :friend {:db/valueType :db.type/ref}})
                 (d/db-with [{:db/id 17592186050100 :uid "u0" :payload [:uid "u1"] :friend 17592186050200}
                             {:db/id 17592186050200 :uid "u1"}]))]
      (is (= (same #{})
             (answers '[:find ?x :where [17592186050100 :payload ?x] [17592186050100 :friend ?x]] db))))))

(deftest an-enum-ident-input-that-is-also-a-schemaless-attribute
  ;; under schema-on-read a keyword can be an ident and an attribute at once;
  ;; an input naming it in entity position still resolves
  (let [db (-> (db/empty-db nil {:schema-flexibility :read})
               (d/db-with [{:db/id 17592186050001 :db/ident :status/ready}])
               (d/db-with [{:db/id 17592186050002 :status/ready true}]))]
    (is (= (same #{[:status/ready]})
           (answers '[:find ?x :in $ ?i :where [?i :db/ident ?x]] db :status/ready)))))

(deftest a-numeric-attribute-survives-the-relation-path-on-history
  ;; an attribute variable bound by a one-row input takes the relation path;
  ;; on ClojureScript its tuples turned a numeric attribute id into nil
  (let [db (-> (db/empty-db nil {:keep-history? true
                                 :schema-flexibility :write})
               (d/db-with [{:db/ident :name :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}])
               (d/db-with [{:db/id 17592186060000 :name "Alice"}]))
        aid (d/q '[:find ?a . :where [?a :db/ident :name]] db)]
    (is (= (same #{["Alice"]})
           (answers '[:find ?v :in $ [?a ...] :where [17592186060000 ?a ?v]] (d/history db) [aid])))))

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
    (is (= (same #{[17592186050001 x]})
           (answers '[:find ?e ?y :in $ ?x :where [?e :friend ?x] [(identity ?x) ?y]] db x)))
    ;; A single column can contain two different representations of one eid.
    (is (= (same #{[x] [17592186050003]})
           (answers '[:find ?y :in $ [?x ...] :where [(identity ?x) ?y]] db [x 17592186050003])))))

(deftest lookup-ref-inputs-name-attributes-in-the-consuming-source
  (let [lookup [:db/ident :uid]
        schema [{:db/ident :uid :db/valueType :db.type/string
                 :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}]]
    (let [db (-> (db/empty-db nil {:schema-flexibility :write})
                 (d/db-with schema)
                 (d/db-with [{:uid "a"}]))]
      (doseq [missing [[:db/ident :absent] [:uid "a"]]]
        (is (= (same #{}) (answers '[:find ?v :in $ ?a :where [?e ?a ?v]] db missing))))
      (doseq [[form input] [['?a lookup]
                            ['[?a ...] [lookup]]
                            ['[?a _] [lookup :unused]]
                            ['[[?a]] [[lookup]]]]]
        (let [query [:find '?a '?v :in '$ form :where '[?e ?a ?v]]]
          (is (= (same #{[lookup "a"]}) (answers query db input)) (pr-str form))
          (is (= (same #{[lookup "a"]})
                 (answers (conj query '[?e :uid "a"]) db input)) (pr-str [form :join])))))))

(deftest source-qualified-patterns-accept-list-and-vector-spellings
  (let [db (test-db)]
    (doseq [pattern [#(apply list %) vec]]
      (is (= (same #{[17592186050001]})
             (answers [:find '?e :in '$ '$b :where (pattern '[$b ?e :friend [:db/ident :person/carol]])]
                      db db)))
      (is (= (same #{["alice"]})
             (answers [:find '?name :in '$ '$b :where (pattern '[$b [:uid "u0"] :name ?name])]
                      db db))))))

(deftest inline-lookup-refs-in-named-rule-and-disjunction-scopes
  (let [source (fn [offset label]
                 (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}})
                            [{:db/id (+ offset 1) :uid "a" :name label}
                             {:db/id (+ offset 2) :uid "b" :name "other"}]))
        primary (source 17592186050010 "primary")
        secondary (source 17592186050040 "secondary")
        rules '[[(named ?n) [[:uid "a"] :name ?n]]]]
    (doseq [[a b label] [[primary secondary "secondary"] [secondary primary "primary"]]]
      (doseq [definition [rules '[[(named ?n) [?e :uid "a"] [?e :name ?n]]]]]
        (is (= (same #{[label]})
               (answers '[:find ?n :in $ $b % :where ($b named ?n)] a b definition))))
      (is (= (same #{[label] ["other"]})
             (answers '[:find ?n :in $ $b :where
                        ($b or-join [?n] [[:uid "a"] :name ?n] [[:uid "b"] :name ?n])] a b)))
      (is (= (same #{[label] ["other"]})
             (answers '[:find ?n :in $ $b % :where
                        (or-join [?n] ($b named ?n) [$b [:uid "b"] :name ?n])] a b rules))))))

(deftest named-rule-in-either-spelling-of-a-source-qualified-disjunction
  (let [source (fn [label] (d/db-with (db/empty-db) [{:name label}]))
        rules '[[(named ?label) [?e :name ?label]]]]
    (doseq [as-clause [vec #(apply list %)]]
      (let [branch (as-clause '[$archive or-join [?label] (named ?label) [?e :other ?label]])
            query (conj '[:find ?label :in $ $archive % :where] branch)]
        (is (= (same #{["archive"]}) (answers query (source "live") (source "archive") rules)))))))

(deftest implicit-conjunction-can-start-with-a-two-position-pattern
  (let [db (d/db-with (db/empty-db) [{:db/ident :joe :name "Joe"}])
        query '[:find ?v :where
                (or-join [?v] [[:joe :db/ident] [(ground "C") ?v]] [?e :name ?v])]]
    (is (= (same #{["C"] ["Joe"]}) (answers query db)))))

(deftest disjunction-pattern-with-entity-and-attribute-lookup-refs
  (let [db (-> (db/empty-db nil {:schema-flexibility :write})
               (d/db-with [{:db/ident :uid :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                           {:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])
               (d/db-with [{:uid "a" :name "Alice"}]))
        query '[:find ?p :in $ ?p :where
                (or-join [?p] [[:uid "a"] [:db/ident :name]] [?e :uid ?p])]]
    (is (= (same #{["carried"]}) (answers query db "carried")))))

(deftest ident-and-eid-inputs-retain-separate-rows
  (let [db (test-db)
        query '[:find ?k ?e :in $ [?k ...] :where [?e :friend ?k]]]
    (doseq [alias [:person/carol [:db/ident :person/carol]]]
      (is (= (same #{[alias 17592186050001] [17592186050003 17592186050001]})
             (answers query db [alias 17592186050003 :person/missing]))))))

(deftest transaction-inputs-resolve-before-filtering
  (let [db (d/db-with (test-db) [{:db/id 17592186050104 :name "target"}
                                 [:db/add :db/current-tx :db/ident :tx/target]])
        query '[:find ?e ?tx :in $ ?tx :where [?e :name "target" ?tx]]]
    (doseq [tx [:tx/target [:db/ident :tx/target]]]
      (is (= (same #{[17592186050104 tx]}) (answers query db tx))))))

(deftest a-paired-input-uses-each-attributes-value-type
  (let [db (test-db)
        query '[:find ?e ?a ?v :in $ [[?a ?v]] :where [?e ?a ?v]]
        inputs [[:friend :person/carol] [:db/ident :person/carol]]
        expected #{[17592186050001 :friend :person/carol] [17592186050003 :db/ident :person/carol]}]
    (is (= (same expected) (answers query db inputs)))))

(deftest a-runtime-function-and-scan-can-both-bind-the-ident
  (let [db (d/db-with (test-db) [{:db/id 17592186050003 :name "carol"}])
        source '[17592186050003 :name ?text]
        binder '[(person/ident ?text) ?k]
        consumer '[?k :db/ident ?ident]]
    (binding [qr/*symbol-resolver* {'person/ident #(keyword "person" %)}]
      (doseq [[clauses result] [[[source binder consumer] #{[:person/carol :person/carol]}]
                                [[source consumer binder] #{}]
                                [[binder consumer source] #{}]]]
        (is (= (same result) (answers (into '[:find ?k ?ident :where] clauses) db)))))))

(deftest literal-lookup-refs-in-disjunctions
  (let [mk-db (fn [a b label]
                (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}})
                           [{:db/id a :uid "red" :name label}
                            {:db/id b :uid "blue" :name "blue"}]))
        source (mk-db 17592186050100 17592186050101 "red")
        other (mk-db 17592186050101 17592186050100 "other red")]
    (binding [dq/*query-result-cache?* false]
      ;; Distinct variables give each order its own cold query form.
      (doseq [[v constructors] [['?list-first [list vector]]
                                ['?vector-first [vector list]]]
              pair constructors]
        (let [red (pair :uid "red")
              branch (list 'or-join [v] [red :name v] [(pair :uid "blue") :name v])
              query [:find v :where branch]
              engines (atom [])]
          (with-redefs [metrics/query-engine! (fn [engine _] (swap! engines conj engine))]
            (binding [dq/*disable-planner* false]
              (is (= #{["red"] ["blue"]} (d/q query source)))
              (is (= [:planner] @engines))))
          (let [rule-query [:find v :in '$ '% :where (list 'red-name v)]
                rules [[(list 'red-name v) [red :name v]]
                       ;; A rule that is never invoked must not resolve its literals.
                       [(list 'unused v) [[:uid "absent"] :name v]]]]
            (doseq [[db label] [[source "red"] [other "other red"] [source "red"]]]
              (reset! engines [])
              (with-redefs [metrics/query-engine! (fn [engine _] (swap! engines conj engine))]
                (binding [dq/*disable-planner* false]
                  (is (= #{[label]} (d/q rule-query db rules)))
                  (is (= [:planner] @engines))))))
          (doseq [relational? [false true]]
            (binding [dq/*disable-planner* relational?]
              (is (= #{["red"] ["blue"]} (d/q query source)))
              (is (= #{["other red"] ["blue"]}
                     (d/q [:find v :in '$ '$other :where (list* '$other branch)] source other)))
              (let [rows (d/q '[:find ?raw ?name :in $ ?x
                                :where [(identity ?x) ?raw] [?x :name ?name]]
                              source red)]
                (is (= #{[red "red"]} rows))
                (is (= (list? red) (list? (ffirst rows))))))))))))

(deftest compiled-rules-inherit-the-invoking-source
  (let [source (fn [id label]
                 (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}
                                          :next {:db/valueType :db.type/ref}})
                            [{:db/id id :uid "a" :name label :next (+ id 1)}
                             {:db/id (+ id 1) :name "only in the invoking source" :next (+ id 2)}]))
        live (source 17592186050010 "live")
        archive (source 17592186050020 "archive")
        rules '[[(named ?n) [(:uid "a") :name ?n]]
                [(wrapper ?n) (named ?n)]
                [(explicit-db ?n) [[:uid "a"] :next ?e]
                 [(get-else $ ?e :name "absent") ?n]]
                [(path ?x ?y) [?x :next ?y]]
                [(path ?x ?y) [?x :next ?z] (path ?z ?y)]]]
    (doseq [[a b n m start] [[live archive "live" "archive" 17592186050020]
                             [archive live "archive" "live" 17592186050010]
                             [live archive "live" "archive" 17592186050020]]
            [clause expected]
            [['($other wrapper ?v) #{[m]}]
             ['(or-join [?v] (wrapper ?v) ($other wrapper ?v)) #{[n] [m]}]
             ['($other or-join [?v] (wrapper ?v) [?e :missing ?v]) #{[m]}]
             ['($other explicit-db ?v) #{["absent"]}]
             [(list '$other 'path start '?v) #{[(inc start)] [(+ start 2)]}]]]
      (let [query [:find '?v :in '$ '$other '% :where clause]
            engines (atom [])]
        (binding [dq/*query-result-cache?* false dq/*disable-planner* true]
          (is (= expected (d/q query a b rules)) (pr-str clause)))
        (binding [dq/*query-result-cache?* false dq/*disable-planner* false]
          (with-redefs [metrics/query-engine! (fn [engine _] (swap! engines conj engine))]
            (is (= expected (d/q query a b rules)) (pr-str clause))
            (is (= [:planner] @engines) (pr-str clause))))))))

(deftest rule-arguments-keep-their-consuming-slot
  (let [db (test-db)
        rules '[[(by-entity ?e ?v) [?e :name ?v]]
                [(as-data ?e ?v) [(identity ?e) ?v]]]]
    (doseq [arg ['(:uid "u0") [:uid "u0"]]]
      (is (= (same #{["alice"]})
             (answers [:find '?v :in '$ '$b '% :where (list '$b 'by-entity arg '?v)] db db rules)))
      (is (= (same #{[arg]})
             (answers [:find '?v :in '$ '$b '% :where (list '$b 'as-data arg '?v)] db db rules))))))

(deftest named-rule-plan-cache-observes-source-schema
  (let [with-index (d/db-with (db/empty-db {:label {:db/index true}})
                              [{:db/id 17592186050010 :label "hit"}])
        without-index (d/db-with (db/empty-db) [{:db/id 17592186050020 :label "hit"}])
        rules '[[(matches ?e) [?e :label "hit"]]]
        query '[:find ?e :in $ $other % :where ($other matches ?e)]]
    (doseq [[source eid] [[with-index 17592186050010] [without-index 17592186050020] [with-index 17592186050010]]]
      (is (= (same #{[eid]}) (answers query with-index source rules))))))

(deftest explicit-nested-rule-source-is-lexical
  (let [source (fn [id label]
                 (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}})
                            [{:db/id id :uid "a" :label label}]))
        live (source 17592186050010 "live")
        archive (source 17592186050020 "archive")
        rules '[[(named ?label) [[:uid "a"] :label ?label]]
                [(inner ?label) (named ?label)]
                [(both ?outside ?inside) ($ inner ?inside) (named ?outside)]]]
    (is (= (same #{["archive" "live"]})
           (answers '[:find ?a ?b :in $ $archive % :where ($archive both ?a ?b)]
                    live archive rules)))
    (is (= (same #{["live" "archive"]})
           (answers '[:find ?a ?b :in $ $archive % :where ($archive both ?a ?b)]
                    archive live rules)))))

(deftest recursion-under-disjunction-is-decided-before-execution
  (let [db (d/db-with (db/empty-db {:next {:db/valueType :db.type/ref}})
                      [{:db/id 17592186050010 :next 17592186050011} {:db/id 17592186050011 :end true}])
        query '[:find ?x :in $ $b % :where ($b reachable ?x)]
        rules '[[(reachable ?x)
                 (or-join [?x] [?x :end true] (and [?x :next ?y] (reachable ?y)))]]]
    (is (= (same #{[17592186050010] [17592186050011]}) (answers query db db rules)))))

(deftest literal-rule-arguments-are-data-until-consumed
  (let [source (fn [id label] (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}})
                                         [{:db/id id :uid "x" :name label}]))
        a (source 17592186050010 "live")
        b (source 17592186050020 "archive")
        rules '[[(as-data ?x ?v) [(identity ?x) ?v]]
                [(by-id ?x ?v) [?x :name ?v]]]]
    (doseq [[source expected] [[a "live"] [b "archive"] [a "live"]]
            [call value] (concat (map (fn [x] [(list '$b 'as-data x '?v) x])
                                      [[1 2 3] [1] [] {:a 1} #{1 2}])
                                 [[(list '$b 'by-id '(:uid "x") '?v) expected]])]
      (let [query [:find '?v :in '$ '$b '% :where call]
            routes (atom [])]
        (is (= (same #{[value]}) (answers query a source rules)))
        (binding [dq/*disable-planner* false dq/*query-result-cache?* false]
          (with-redefs [metrics/query-engine! (fn [engine _] (swap! routes conj engine))]
            (d/q query a source rules)))
        (is (= [:planner] @routes))))))

(deftest rule-literal-resolution-follows-the-consuming-source
  (let [source (fn [id label] (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}})
                                         [{:db/id id :uid "x" :name label}]))
        live (source 17592186050010 "live")
        archive (source 17592186050020 "archive")
        rules '[[(wrapper ?e ?v) ($ inner ?e ?v)]
                [(inner ?e ?v) [?e :name ?v]]]]
    (is (= (same #{["live"]})
           (answers '[:find ?v :in $ $archive % :where ($archive wrapper [:uid "x"] ?v)]
                    live archive rules)))))

(deftest rule-literals-name-attributes
  (let [db (-> (db/empty-db nil {:schema-flexibility :write})
               (d/db-with [{:db/ident :a :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}])
               (d/db-with [{:db/id 17592186060000 :a "value"}]))
        rules '[[(read-attr ?a ?v) [17592186060000 ?a ?v]]]]
    (is (= (same #{["value"]})
           (answers '[:find ?v :in $ % :where (read-attr [:db/ident :a] ?v)] db rules)))))

(deftest variable-renaming-preserves-literal-subtrees
  (let [db (test-db)
        query '[:find ?v :in $ % :where (wrapper ?v)]
        kind '[(kind ?x ?v) [(identity ?x) ?v]]]
    (doseq [base? [false true]
            arg [(with-meta (list :x) {:type :tagged}) (seq [:x :y])]]
      (let [rules [[(list 'wrapper '?v) (list 'kind [arg] '?v)] kind]]
        (binding [dq/*query-result-cache?* false dq/*disable-planner* base?]
          (let [actual (-> (d/q query db rules) ffirst first)]
            (is (= arg actual))
            (is (= (#?(:clj class :cljs type) arg) (#?(:clj class :cljs type) actual)))
            (is (= (meta arg) (meta actual)))))))))

(deftest rule-literal-representations-survive-warm-caches
  (let [db (test-db)
        kind '[(kind ?x ?v) [(identity ?x) ?v]]
        query '[:find ?v :in $ % :where (wrapper ?v)]
        representation (fn [v] (if (seq? v) (list? v) (#?(:clj class :cljs type) v)))]
    (doseq [cache? [false true] base? [false true]
            arg [[:key 1] (list :key 1) [:key 1]
                 #?@(:clj [(with-meta [:x] {:type :tagged}) (with-meta (list :x) {:type :tagged})])
                 (with-meta [:x] {:tag :a}) (with-meta [:x] {:tag :b})
                 (array-map :a 1 :b 2) (array-map :b 2 :a 1)
                 #?@(:clj [1 1N (seq [:key 1.50M]) (list :key 1.50M) (seq [:key 1.50M])])]]
      (let [call (list 'kind [arg] '?v)
            rules [[(list 'wrapper '?v) call] kind]]
        (binding [dq/*query-result-cache?* cache? dq/*disable-planner* base?]
          (doseq [rows [(d/q query db rules)
                        (d/q [:find '?v :in '$ '% :where call] db [kind])]]
            (is (= #{[[arg]]} rows))
            (is (= (representation arg) (-> rows ffirst first representation)))
            (when (map? arg) (is (= (seq arg) (-> rows ffirst first seq))))
            (is (= (meta arg) (-> rows ffirst first meta)))))))))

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

#?(:clj
   (deftest rule-function-observes-the-current-integer-on-a-plan-hit
     (let [db (test-db)
           kind '[(kind ?n ?x ?v) [(int? ?x) ?v]]
           input (fn [x] (d/q '[:find ?v . :in $ % ?x :where [?e :age ?n] (outer ?n ?x ?v)]
                              db ['[(outer ?n ?x ?v) (kind ?n ?x ?v)] kind] x))
           embedded (fn [x] (d/q '[:find ?v . :in $ % :where [?e :age ?n] (outer ?n ?v)]
                                 db [[(list 'outer '?n '?v) (list 'kind '?n x '?v)] kind]))]
       (doseq [run [input embedded] xs [[1 1N] [1N 1]]]
         (let [events (atom [])]
           (binding [dq/*query-result-cache?* false dq/*disable-planner* false]
             (with-redefs [metrics/query-planning! (fn [_ status _] (swap! events conj status))]
               (is (= (mapv int? xs) (mapv run xs)))
               (is (= 2 (count @events)))
               (is (= :hit (last @events))))))))))

(deftest rule-call-literals-are-bound-per-execution
  (let [db (test-db)
        kind '[(capture ?n ?x ?y ?o) [(vector ?x ?y) ?o]]
        run (fn [nested? x y]
              (let [call (list 'capture '?n x y '?o)]
                (if nested?
                  (d/q '[:find ?o . :in $ % :where [?e :age ?n] (wrapper ?n ?o)]
                       db [[(list 'wrapper '?n '?o) call] kind])
                  (d/q [:find '?o '. :in '$ '% :where '[?e :age ?n] call] db [kind]))))]
    (doseq [nested? [true false]
            [a b] [[nil false]
                   [(with-meta [:a] {:tag :v}) (with-meta (list :a) {:tag :l})]
                   #?@(:clj [[1 1N] [1N 1]])]]
      (let [events (atom [])
            engines (atom [])]
        (binding [dq/*disable-planner* false dq/*query-result-cache?* false]
          (with-redefs [metrics/query-planning! (fn [_ status _] (swap! events conj status))
                        metrics/query-engine! (fn [engine _] (swap! engines conj engine))]
            (doseq [[x y] [[a b] [b a] [a b]]]
              (let [values (run nested? x y)]
                (is (= [x y] values))
                (is (= (mapv #?(:clj class :cljs type) [x y]) (mapv #?(:clj class :cljs type) values)))
                (is (= (mapv meta [x y]) (mapv meta values)))))
            (is (= [:hit :hit] (vec (rest @events))))
            (is (= [:planner :planner :planner] @engines))))))))

(deftest a-negated-subplan-inherits-rule-literal-inputs
  (let [db (test-db)
        query '[:find ?e :in $ % :where [?e :age ?a] (not-join [?a] (blocked ?a))]
        candidate '[(candidate ?x ?y) [(identity ?x) ?y]]]
    (doseq [[age expected] [[30 #{[17592186050002]}] [40 #{[17592186050001]}] [50 #{[17592186050001] [17592186050002]}]]]
      (let [rules [[(list 'blocked '?a) (list 'candidate age '?a)] candidate]]
        (is (= (same expected) (answers query db rules)))))))

(deftest direct-call-literals-follow-the-current-execution
  (let [db (test-db)
        run (fn [forms check]
              (let [events (atom [])]
                (binding [dq/*query-result-cache?* false dq/*disable-planner* false]
                  (with-redefs [metrics/query-planning! (fn [_ status _] (swap! events conj status))]
                    (doseq [[q expected] forms] (check expected (d/q q db)))))
                (is (= (count forms) (count @events)))
                (is (every? #{:hit} (rest @events)))))]
    ;; A relation find takes the fused path; a scalar find uses execute-plan.
    (doseq [scalar? [false true]]
      (run (for [x [[:x] (list :x) #?@(:clj [1 1N 1])]]
             [(into (if scalar? [:find '?out '.] [:find '?out])
                    [:where '[17592186050001 :age ?age] [(list 'vector '?age (if (seq? x) (list 'quote x) x)) '?out]]) x])
           (fn [expected rows]
             (let [[age x] (if scalar? rows (ffirst rows))]
               (is (= 30 age))
               (is (= expected x))
               (is (= (#?(:clj class :cljs type) expected) (#?(:clj class :cljs type) x)))))))
    (doseq [mode [:predicate :correlated :anti-probe]]
      (run (for [[ages matches excluded] [[#{30} #{[17592186050001]} #{[17592186050002]}] [#{40} #{[17592186050002]} #{[17592186050001]}]]]
             (let [pred [(list 'contains? ages '?age)]
                   clause (case mode
                            :predicate pred
                            :correlated (list 'not-join '[?age] pred)
                            :anti-probe (list 'not-join '[?age] '[_ :age ?age] pred))]
               [[:find '?e :where '[?e :age ?age] clause]
                (if (= :predicate mode) matches excluded)]))
           (fn [expected actual] (is (= expected actual)))))))

(deftest point-query-predicates-read-current-inputs
  (let [db (test-db)
        q '[:find ?e ?n :in $ ?names :where [?e :uid "u0"] [?e :name ?n] [(contains? ?names ?n)]]]
    (doseq [[names expected] [[#{"alice"} #{[17592186050001 "alice"]}] [#{"bob"} #{}] [#{"alice"} #{[17592186050001 "alice"]}]]]
      (is (= (same expected) (answers q db names)))
      (is (= (same expected)
             (answers [:find '?e '?n :where '[?e :uid "u0"] '[?e :name ?n] [(list 'contains? names '?n)]] db))))))

#?(:clj
   (deftest a-cost-model-can-inspect-the-literal-in-a-producer
     (let [db (test-db)
           cost plan/resolve-fn-exec-cost]
       (binding [dq/*disable-planner* false
                 dq/*query-result-cache?* false
                 qr/*symbol-resolver* {'cost/consume identity}]
         (doseq [x [1 1N]]
           (let [observed (atom [])
                 query [:find '?out :where '[17592186050001 :age ?age]
                        [(list 'vector '?age x) '?v] '[(cost/consume ?v) ?out]]]
             (with-redefs [plan/resolve-fn-exec-cost
                           (fn [f args source provenance]
                             (when (= f 'cost/consume) (swap! observed conj (get provenance '?v)))
                             (cost f args source provenance))]
               (is (= #{[[30 x]]} (d/q query db)))
               (is (seq @observed))
               (is (every? #(= (class x) (class (last %))) @observed)))))))))

(deftest indexed-range-bounds-remain-specialized
  (let [db (d/db-with (db/empty-db {:score {:db/index true}})
                      [{:db/id 17592186050001 :score 10} {:db/id 17592186050002 :score 20}])
        query (fn [bound] [:find '?e :where '[?e :score ?v] [(list '< '?v bound)]])]
    (doseq [[bound expected] [[11 #{[17592186050001]}] [21 #{[17592186050001] [17592186050002]}] [11 #{[17592186050001]}]]]
      (is (= (same expected) (answers (query bound) db)))
      #?(:clj (let [plan (dq/explain (query bound) db)]
                (is (re-find #"SCAN avet" plan))
                (is (re-find #"PUSHDOWN" plan)))))))

(deftest cached-literals-preserve-signed-zero-and-sorted-comparators
  (let [db (test-db)
        inline (fn [x] [:find '?v '. :where '[?e :age ?age] [(list 'vector '?age x) '?v]])
        input '[:find ?v . :in $ ?x :where [?e :age ?age] [(vector ?age ?x) ?v]]]
    (doseq [cache? [false true] base? [false true]]
      (binding [dq/*query-result-cache?* cache? dq/*disable-planner* base?]
        (doseq [run [(fn [x] (second (d/q (inline x) db)))
                     (fn [x] (second (d/q input db x)))]]
          (doseq [x [0.0 -0.0 0.0 #?@(:clj [(float -0.0) (float 0.0)])]]
            (is (= (/ 1.0 (double x)) (/ 1.0 (double (run x))))))
          (doseq [x [(sorted-set 1) (sorted-set-by > 1) (sorted-set 1)]]
            (is (= (seq (conj x 2)) (seq (conj (run x) 2))))))))))

(deftest planning-uses-the-database-of-each-pattern
  (let [source (fn [offset label]
                 (-> (db/empty-db nil {:schema-flexibility :write})
                     ;; `offset` attributes before the others give them other ids in each source
                     (d/db-with (mapv (fn [i] {:db/ident (keyword (str "before" i)) :db/valueType :db.type/string :db/cardinality :db.cardinality/one})
                                      (range offset)))
                     (d/db-with [{:db/ident :label :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                                 {:db/ident :other :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                                 {:db/ident :uid :db/valueType :db.type/string :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                                 {:db/ident :friend :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}])
                     (d/db-with [{:db/id 17592186060000 :label label :other "wrong attribute" :uid "a" :friend 17592186060001}
                                 {:db/id 17592186060001 :uid "b"}])))
        live (source 2 "live")
        archive (source 1 "archive")
        third (source 0 "third")
        rules '[[(read-attr ?a ?v) [$c 17592186060000 ?a ?v]]
                [(forward ?a ?v) (read-attr ?a ?v)]
                [(plain ?v) [$c 17592186060000 :label ?v]]
                [(compound ?v) ($c or-join [?v] [17592186060000 :label ?v])]
                [(optional ?v) ($c or-join [?v] (and [?e :uid "a"] [(get-else $c ?e :label "absent") ?v]))]]]
    ;; Repeat the same plans with different assignments of the same schemas.
    (doseq [[b c label] [[archive third "third"] [third archive "archive"] [archive third "third"]]
            clause ['($b forward :label ?v) '($b forward [:db/ident :label] ?v)
                    '($b plain ?v) '($b compound ?v) '($b optional ?v)
                    '($c or-join [?v] [17592186060000 :label ?v])]]
      (let [query [:find '?v :in '$ '$b '$c '% :where clause]
            routes (atom [])]
        (binding [dq/*disable-planner* true dq/*query-result-cache?* false]
          (is (= #{[label]} (d/q query live b c rules))))
        (binding [dq/*disable-planner* false dq/*query-result-cache?* false]
          (with-redefs [metrics/query-engine! (fn [engine _] (swap! routes conj engine))]
            (is (= #{[label]} (d/q query live b c rules)) (pr-str clause))
            (is (some #{:planner} @routes) (pr-str clause))))))
    (testing "one argument used in two databases retains its original value for each consumer"
      (let [q '[:find ?left ?right :in $ $c % :where (both :label ?left ?right)]
            rules '[[(both ?a ?left ?right) [17592186060000 ?a ?left] [$c 17592186060000 ?a ?right]]]]
        (is (= (same #{["live" "third"]}) (answers q live third rules)))))
    (testing "a collection source can contain attributes absent from the primary schema"
      (is (= (same #{["from collection"]})
             (answers '[:find ?v :in $ $rows :where [$rows 1 98765 ?v]]
                      live [[1 98765 "from collection"]]))))
    (testing "the resolved attribute determines whether the value slot is a reference"
      (let [q '[:find ?v :in $ $c ?v :where
                ($c or-join [?v] [[:uid "a"] [:db/ident :friend] [:uid "b"]])]]
        (is (= (same #{["hit"]}) (answers q live third "hit")))))))

(deftest cached-plans-follow-accumulated-cardinality-changes
  (let [add (fn [db attr ids]
              (d/db-with db (mapv (fn [id] [:db/add (+ 17592186050000 id) attr "x"]) ids)))
        small (-> (db/empty-db {:refresh/rare {} :refresh/common {} :refresh/other {}}) ; a new attribute changes the schema, which is a miss
                  (add :refresh/rare (range 100 105))
                  (add :refresh/common (range 100 105)))
        unrelated (add small :refresh/other (range 200 300))
        medium (add unrelated :refresh/rare (range 105 115))
        large (add medium :refresh/rare (range 115 125))
        expected (set (map vector (range 17592186050100 17592186050105)))
        query '[:find ?e :where [?e :refresh/rare "x"] [?e :refresh/common ?v]]
        named '[:find ?e :in $ $b :where [$b ?e :refresh/rare "x"] [$b ?e :refresh/common ?v]]]
    (doseq [run [(fn [db] (d/q query db)) (fn [db] (d/q named small db))]]
      (let [events (atom [])]
        (binding [dq/*disable-planner* false dq/*query-result-cache?* false]
          (with-redefs [metrics/query-planning! (fn [_ status _] (swap! events conj status))]
            (doseq [db [small unrelated medium large large small]]
              (is (= expected (run db))))
            (is (= [:hit :hit :miss :hit :miss] (vec (rest @events))))))))
    (testing "only the named source supplies these patterns, even when both initially share a snapshot"
      (let [events (atom [])]
        (binding [dq/*disable-planner* false dq/*query-result-cache?* false]
          (with-redefs [metrics/query-planning! (fn [_ status _] (swap! events conj status))]
            (is (= expected (d/q named small small)))
            (is (= expected (d/q named large small)))
            (is (= :hit (last @events)))))))
    #?(:clj
       (testing "explain picks the same driver as a fresh plan after growth"
         (dq/explain query small)
         (is (re-find #"scan: \[\?e :refresh/common" (dq/explain query large)))))))

(deftest bulk-publication-revalidates-a-plan-on-the-empty-target
  (let [empty-target (db/new-snapshot (db/empty-db))
        built (d/db-with empty-target (mapv (fn [id] [:db/add (+ 17592186050000 id) :bulk/size id]) (range 100 125)))
        query '[:find ?v :where [?e :bulk/size ?v]]
        events (atom [])]
    (binding [dq/*disable-planner* false dq/*query-result-cache?* false]
      (with-redefs [metrics/query-planning! (fn [_ status _] (swap! events conj status))]
        (is (empty? (d/q query empty-target)))
        (let [fields (select-keys built [:eavt :avet :aevt :max-t :max-tx :hash :op-count
                                         :schema :rschema :ident-ref-map :ref-ident-map :max-schema-id])
              published (:db-after (writing/publish-built-db! empty-target fields))]
          (is (not= (db/snapshot-id empty-target) (db/snapshot-id published)))
          (is (= 25 (count (d/q query published))))
          (is (= :miss (last @events))))))))

#?(:clj
   (deftest scalar-probe-survives-snapshot-growth
     ;; Pull forces the relation path. A cached estimate based on the empty
     ;; snapshot made the JVM scan all serials even after the database grew.
     (let [empty (db/empty-db {:serial {:db/unique :db.unique/value}})
           grown (d/db-with empty (mapv (fn [i] {:db/id (+ 17592186050000 i) :serial i :title (str "T" i)})
                                        (range 1 4100)))
           query '[:find (pull ?e [:title]) ?n :in $ ?key
                   :where [?e :title ?n] [?e :serial ?key]]
           slice pss/slice
           seen (atom [])]
       (binding [dq/*disable-planner* false dq/*query-result-cache?* false]
         (is (empty? (d/q query empty 3999)))
         (with-redefs [pss/slice (fn [index from to cmp]
                                   (when (= :aevt (:index-type (meta index)))
                                     (swap! seen conj (:a from)))
                                   (slice index from to cmp))]
           (is (= [[{:title "T3999"} "T3999"]] (d/q query grown 3999)))
           (is (empty? @seen)))))))
