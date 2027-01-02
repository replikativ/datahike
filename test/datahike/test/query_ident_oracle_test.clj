(ns datahike.test.query-ident-oracle-test
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.metrics :as metrics]
            [datahike.oracle :as oracle]
            [datahike.query :as q]
            [datahike.query.execute :as execute]
            [datahike.query.plan :as plan]
            [datahike.query.resolve :as qr]))

(def ^:private schema
  [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :keyword :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
   {:db/ident :color :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}])

(defn- fixture [datoms]
  (-> (db/empty-db nil {:schema-flexibility :write})
      (d/db-with schema)
      (d/db-with datoms)))

(defn- answers [query args]
  (for [relational? [true false]]
    (binding [q/*disable-planner* relational?
              q/*query-result-cache?* false]
      (apply d/q query args))))

(defn- route [query & args]
  (let [paths (atom [])]
    (binding [q/*disable-planner* false
              q/*query-result-cache?* false]
      (with-redefs [metrics/query-engine! (fn [engine path] (swap! paths conj [engine path]))]
        (apply d/q query args)))
    (last @paths)))

(def ^:dynamic *literal-calls* nil)

(defn literal-ident [name]
  (when *literal-calls* (swap! *literal-calls* inc))
  (keyword "color" name))

(defn literal-pair [name]
  [(literal-ident name) name])

(defn invoke-ident-function [f text]
  (f text))

(deftest ident-bindings-resolve-in-the-consuming-slot
  (let [db (fixture [{:db/id 17592186050100 :db/ident :color/red :name "red"}
                     {:db/id 17592186050101 :name "item" :keyword :color/red :color 17592186050100}
                     {:db/id 17592186050102 :name "dangling" :keyword :color/unknown}])]
    (testing "stored keywords name entities without changing the binding"
      (is (= #{[:color/red "red"]}
             (oracle/q '[:find ?k ?name
                         :where [?e :keyword ?k] [?k :name ?name] [(keyword? ?k)]]
                       db))))
    (testing "ref and ordinary keyword slots use different comparisons"
      (is (= #{[:color/red "item"]}
             (oracle/q '[:find ?k ?name :in $ ?k
                         :where [?e :color ?k] [?e :name ?name]]
                       db :color/red)))
      (is (= #{["item"]}
             (oracle/q '[:find ?name :in $ ?k
                         :where [?e :keyword ?k] [?e :name ?name]]
                       db :color/red)))
      (is (= #{}
             (oracle/q '[:find ?name :in $ ?k
                         :where [?e :keyword ?k] [?e :name ?name]]
                       db 17592186050100))))
    (testing "attributes are schema entities, and a binding keeps their ids"
      (is (= #{[(d/entid db :name)]}
             (oracle/q '[:find ?a :where [_ ?a "item"] [?a :db/ident :name]] db)))
      (is (= #{["item"]}
             (oracle/q '[:find ?name
                         :where [?a :db/ident :name] [?e ?a ?name]
                         [?e :keyword :color/red]]
                       db))))
    (testing "a missing ident still matches as ordinary data"
      (is (= #{[:color/unknown]}
             (oracle/q '[:find ?k :where [?e :name "dangling"] [?e :keyword ?k]] db)))
      (is (= #{}
             (oracle/q '[:find ?name :in $ ?k :where [?k :name ?name]]
                       db :color/unknown))))
    (testing "a literal binding can be projected and used in both kinds of slot"
      (let [query '[:find ?k ?name
                    :where [?e :keyword ?k] [?k :name ?name]
                    [(ground :color/red) ?k]]
            expected #{[:color/red "red"]}]
        (is (= expected (oracle/q query db)))
        (is (= [expected expected] (answers query [db])))))
    (testing "a conjunction can consist of just the literal binding"
      (is (= [#{[:color/red]} #{[:color/red]}]
             (answers '[:find ?k :where [(ground :color/red) ?k]] [db]))))
    (testing "a single-source lookup can still use the planner"
      (let [query '[:find ?k ?name :where [?k :name ?name] [(ground :color/red) ?k]]
            expected #{[:color/red "red"]}]
        (is (= :planner (first (route query db))))
        (is (= [expected expected] (answers query [db])))))
    (testing "compiled components retain the literal binding when split"
      (let [query '[:find ?k ?name ?item
                    :where [?k :name ?name] [?e :keyword :color/red] [?e :name ?item]
                    [(ground :color/red) ?k]]
            expected #{[:color/red "red" "item"]}]
        (is (= expected (oracle/q query db)))
        (is (= [:planner :cartesian] (route query db)))
        (is (= [expected expected] (answers query [db])))))))

(deftest a-literal-ident-uses-each-named-source
  (let [left (fixture [{:db/id 17592186050100 :db/ident :color/red :name "left red"}])
        right (fixture [{:db/id 17592186050100 :name "unrelated"}
                        {:db/id 17592186050200 :db/ident :color/red :name "right red"}])
        missing (fixture [{:db/id 17592186050100 :name "unrelated"}])
        prefix '[:find ?k ?left ?right :in $ $2 :where]
        scans '[[$ ?k :name ?left] [$2 ?k :name ?right]]
        binding '[(ground :color/red) ?k]
        expected #{[:color/red "left red" "right red"]}
        clauses (conj scans binding)]
    (doseq [start clauses
            middle (remove #{start} clauses)
            :let [end (first (remove #{start middle} clauses))
                  query (into prefix [start middle end])]]
      (testing (pr-str [start middle end])
        (is (= expected (oracle/q query left right)))
        (is (= #{} (oracle/q query left missing)))
        (is (= [expected expected] (answers query [left right])))
        (is (= [#{} #{}] (answers query [left missing])))))
    (testing "the planner delegates a named-source comparison"
      (is (= [:base :relation] (route (into prefix clauses) left right))))
    (testing "an explicitly numeric binding still compares numerically"
      (let [query (into '[:find ?k ?left ?right :in $ $2 ?k :where] scans)
            numeric #{[17592186050100 "left red" "unrelated"]}]
        (is (= numeric (oracle/q query left right 17592186050100)))
        (is (= [numeric numeric] (answers query [left right 17592186050100])))))
    (testing "a rule consuming the binding resolves it in its named source"
      (let [query '[:find ?k ?left ?right :in $ $2 %
                    :where [$ ?k :name ?left] (right-name ?k ?right)
                    [(ground :color/red) ?k]]
            rules '[[(right-name ?k ?name) [$2 ?k :name ?name]]]]
        (is (= [expected expected] (answers query [left right rules])))))))

(deftest row-dependent-bindings-use-the-value-established-by-the-first-clause
  (let [db (fixture [{:db/id 17592186050100 :db/ident :color/red}
                     {:db/id 17592186050101 :keyword :color/red}])
        prefix '[:find ?k ?ident :in $ ?e :where]
        entity '[?k :db/ident ?ident]
        success #{[:color/red :color/red]}]
    (doseq [producer '[[?e :keyword ?k]
                       [(get-else $ ?e :keyword :color/unknown) ?k]]
            [clauses expected] [[[producer entity] success]
                                [[entity producer] #{}]]]
      (testing (pr-str clauses)
        ;; Datomic rejects the entity-first stored-value clause on the
        ;; keyword-typed attribute. Datahike treats that comparison as a miss.
        (let [query (into prefix clauses)]
          (is (= expected (oracle/q query db 17592186050101)))
          (is (= [expected expected] (answers query [db 17592186050101])))
          (is (= (if (= producer '[?e :keyword ?k]) :planner :base)
                 (first (route query db 17592186050101)))))))
    (testing "ordinary keyword and numeric joins remain compiled"
      (let [keyword-query '[:find ?e ?k :where [?e :keyword ?k] [(keyword? ?k)]]
            entity-query '[:find ?e ?k :where [?e :db/ident ?k] [(pos? ?e)]]]
        (is (re-find #"engine: planned" (d/explain keyword-query db)))
        (is (re-find #"engine: planned" (d/explain entity-query db)))
        (is (= [#{[17592186050101 :color/red]} #{[17592186050101 :color/red]}] (answers keyword-query [db])))
        (is (every? #(contains? % [17592186050100 :color/red]) (answers entity-query [db])))))))

(deftest planner-checks-the-schema-of-the-keyword-producer
  (let [primary (db/empty-db nil {:schema-flexibility :read})
        primary (d/db-with primary [{:db/id 17592186050100 :db/ident :color/red}])
        other (fixture [{:db/id 17592186050200 :keyword :color/red}])
        query '[:find ?k ?ident :in $ $2
                :where [$2 ?e :keyword ?k] [$ ?k :db/ident ?ident]]
        expected #{[:color/red :color/red]}]
    (is (= expected (oracle/q query primary other)))
    (is (= [expected expected] (answers query [primary other])))
    (is (re-find #"a row-produced keyword may be matched in an entity slot"
                 (d/explain query primary other)))))

(deftest runtime-function-outputs-follow-binding-order
  (let [db (fixture [{:db/id 17592186050100 :db/ident :color/red :name "red"}
                     {:db/id 17592186050101 :db/ident :item :color 17592186050100}])
        source '[?e :name ?text]
        consumer '[?k :db/ident ?ident]
        expected #{[:color/red :color/red]}]
    (doseq [producer '[[(keyword "color" ?text) ?k]
                       [(datahike.test.query-ident-oracle-test/literal-ident ?text) ?k]]
            [clauses result] [[[source producer consumer] expected]
                              [[source consumer producer] #{}]
                              [[producer consumer source] #{}]]]
      (let [query (into '[:find ?k ?ident :where] clauses)]
        (testing (pr-str clauses)
          (is (= [:planner :relation] (route query db)))
          (let [cache-events (atom [])]
            (with-redefs [metrics/query-planning! (fn [_ cache-event _]
                                                    (swap! cache-events conj cache-event))]
              (is (= [result result] (vec (answers query [db]))))
              (is (= [:hit] @cache-events)))))))
    (testing "the consuming ref slot can belong to an entity named by a lookup ref"
      (let [producer '[(keyword "color" ?text) ?k]
            ref-slot '[[:db/ident :item] :color ?k]]
        (doseq [[clauses result] [[[source producer ref-slot] #{[:color/red]}]
                                  [[source ref-slot producer] #{}]]]
          (let [query (into '[:find ?k :where] clauses)]
            (is (= [:planner :relation] (route query db)))
            (is (= [result result] (answers query [db])))))))
    (testing "folded inputs leave the function at its position in the conjunction"
      (let [producer '[(datahike.test.query-ident-oracle-test/invoke-ident-function ?f "red") ?k]]
        (doseq [[clauses result] [[[producer consumer] expected]
                                  [[consumer producer] #{}]]]
          (let [query (into '[:find ?k ?ident :in $ ?f :where] clauses)]
            (is (= [:planner :relation] (route query db literal-ident)))
            (is (= [result result] (answers query [db literal-ident])))))))
    (testing "neighbors may fuse while competing binders retain their order"
      (let [producer '[(keyword "color" ?text) ?k]
            neighbors '[[?k :name ?text] [?k :db/ident :color/red]]]
        (with-redefs [execute/should-replan? (constantly true)]
          (doseq [[clauses result] [[[source producer consumer] expected]
                                    [[source consumer producer] #{}]
                                    [[producer consumer source] #{}]]]
            (let [query (into '[:find ?k ?ident :where] (into clauses neighbors))]
              (is (= [:planner :relation] (route query db)))
              (is (= [result result] (answers query [db]))))))))
    (testing "the same comparison retains its order inside a rule"
      (let [query '[:find ?k ?ident :in $ % :where (named ?k ?ident)]
            rules '[[(named ?k ?ident)
                     [?e :name ?text]
                     [(keyword "color" ?text) ?k]
                     [?k :db/ident ?ident]]]]
        (is (= [:base :relation] (route query db rules)))
        (is (= [expected expected] (answers query [db rules])))))
    (testing "a runtime function can still be planned for an ordinary value"
      (let [query '[:find ?upper :where [?e :name ?text]
                    [(clojure.string/upper-case ?text) ?upper]]]
        (is (= [#{["RED"]} #{["RED"]}] (answers query [db])))
        (is (= :planner (first (route query db))))))))

(deftest binding-order-at-rule-and-disjunction-boundaries
  (let [source '[?e :name ?text]
        produce '[(keyword "color" ?text) ?k]
        consume '[?k :db/ident ?ident]
        branch (list 'and source produce)
        prefix '[:find ?k ?ident :where]
        rule-prefix '[:find ?k ?ident :in $ % :where]
        hit #{[:color/red :color/red]}]
    (doseq [:let [db (fixture [{:db/id 17592186050100 :name "red" :db/ident :color/red}
                               {:db/id 17592186050101 :keyword :color/red}])]
            [query args engine expected]
            [[(into prefix ['[?e :keyword ?k] consume]) [] :planner hit]
             [(into prefix [consume '[?e :keyword ?k]]) [] :planner #{}]
             [(conj rule-prefix '(named ?k ?ident))
              [[(vector '(named ?k ?ident) source produce consume)]] :base hit]
             [(into rule-prefix ['(named ?k) consume])
              [[(vector '(named ?k) source produce)]] :base hit]
             [(conj prefix (list 'or (list 'and source produce consume)
                                 (list 'and source produce consume))) [] :base hit]
             [(into prefix [(list 'or-join '[?k] branch) consume]) [] :base hit]
             [(into prefix [source produce '[?k ?a ?ident] '[?a :db/ident ?n] '[(= ?n :db/ident)]])
              [] :base hit]
             ['[:find ?e :in $ % :where (named ?e)] ['[[(named ?e) [?e :name "red"]]]]
              :planner #{[17592186050100]}]
             ['[:find ?e :where (or [?e :name "red"] [?e :name "yellow"])]
              [] :planner #{[17592186050100]}]]
            :let [args (into [db] args)]]
      (testing (pr-str query)
        (is (= expected (apply oracle/q query args)))
        (is (= [expected expected] (answers query args)))
        (is (= engine (first (apply route query args))))))))

(deftest a-late-selective-scan-can-reduce-the-functions-input
  (let [db (fixture (into [{:db/id 17592186050100 :name "red" :db/ident :color/red :keyword :start :color 17592186050101}
                           {:db/id 17592186050101 :color 17592186050102} {:db/id 17592186050102 :color 17592186050103}
                           {:db/id 17592186050103 :keyword :end}]
                          (for [i (range 200 400)] {:db/id (+ 17592186050000 i) :name (str i)})))
        query '[:find ?k ?ident :where
                [?e :name ?text] [(datahike.test.query-ident-oracle-test/literal-ident ?text) ?k]
                [?k :db/ident ?ident]
                [?e :keyword :start] [?e :color ?x] [?x :color ?y] [?y :color ?z] [?z :keyword :end]]
        expected #{[:color/red :color/red]}
        calls (atom 0)
        replans (atom 0)
        replan plan/replan]
    (is (= expected (oracle/q query db)))
    (binding [q/*disable-planner* false q/*query-result-cache?* false *literal-calls* calls]
      (with-redefs [execute/should-replan? (constantly true)
                    plan/replan (fn [& args]
                                  (swap! replans inc)
                                  (apply replan args))]
        (is (= expected (d/q query db)))
        (is (= 1 @calls))
        (when (= :datahike.index/persistent-set (:index (:config db)))
          (is (pos? @replans) "exercise adaptive replanning in the fused scan executor"))))))

(deftest a-late-fan-out-does-not-multiply-function-calls
  (let [db (-> (fixture [{:db/id 17592186050100 :name "red" :db/ident :color/red}])
               (d/db-with [{:db/ident :tag :db/valueType :db.type/long
                            :db/cardinality :db.cardinality/many}])
               (d/db-with [{:db/id 17592186050100 :tag (vec (range 40))}]))
        query '[:find ?tag ?ident :where [?e :name ?text]
                [(datahike.test.query-ident-oracle-test/literal-ident ?text) ?k]
                [?k :db/ident ?ident] [?e :tag ?tag]]
        calls (atom 0)]
    (is (= [:planner :relation] (route query db)))
    (binding [q/*disable-planner* false q/*query-result-cache?* false *literal-calls* calls]
      (is (= (set (map #(vector % :color/red) (range 40))) (d/q query db)))
      (is (= 1 @calls)))))

(deftest attribute-bindings-cross-rule-and-disjunction-boundaries
  (let [db (fixture [{:db/id 17592186050100 :name "alice"}])
        expected #{[(d/entid db :name) :name]}
        consumer '[?a :db/ident ?ident]
        branch '(and [?e :name "alice"] [?e ?a "alice"])
        rules '[[(attrs ?e ?a) [?e ?a "alice"]]]]
    (doseq [[query args]
            [[(into '[:find ?a ?ident :where] [(list 'or branch branch) consumer]) [db]]
             [(into '[:find ?a ?ident :where]
                    ['[?e :name "alice"] (list 'or-join '[?e ?a] '[?e ?a "alice"]) consumer]) [db]]
             [(into '[:find ?a ?ident :in $ % :where]
                    ['[?e :name "alice"] '(attrs ?e ?a) consumer]) [db rules]]]]
      (testing (pr-str query)
        (is (= [expected expected] (answers query args)))))))

(deftest declared-keyword-values-flow-through-disjunctions
  (let [db (fixture [{:db/id 17592186050100 :db/ident :color/red :keyword :color/red}])
        producer '[?e :keyword ?k]
        consumer '[?k :db/ident ?ident]
        branch (list 'and producer consumer)
        expected #{[:color/red :color/red]}]
    (doseq [clauses [[(list 'or producer producer) consumer] [(list 'or branch branch)]]]
      (let [query (into '[:find ?k ?ident :where] clauses)]
        (testing (pr-str query)
          (is (= [expected expected] (answers query [db]))))))))

(deftest a-rule-uses-the-schema-of-its-invoking-source
  (let [primary (-> (db/empty-db nil {:schema-flexibility :write})
                    (d/db-with [{:db/ident :color :db/valueType :db.type/keyword
                                 :db/cardinality :db.cardinality/one}]))
        other (fixture [{:db/id 17592186050100 :db/ident :color/red}
                        {:db/id 17592186050101 :color 17592186050100 :name "item"}])
        query '[:find ?k ?name :in $ $2 ?text % :where ($2 named ?text ?k ?name)]
        rules '[[(named ?text ?k ?name)
                 [(keyword "color" ?text) ?k]
                 [?e :color ?k]
                 [?e :name ?name]]]
        expected #{[:color/red "item"]}]
    (is (= [expected expected] (answers query [primary other "red" rules])))))

(deftest attribute-comparison-preserves-the-value-that-was-bound
  (let [db (fixture [{:db/id 17592186050100 :name "item"} {:db/id 17592186050101 :db/ident :color/red}])
        aid (:db/id (d/pull db [:db/id] :name))
        scan '[17592186050100 ?a "item"]
        entity '[?a :db/ident :name]
        prefix '[:find ?a :where]
        input-query '[:find ?a ?v :in $ ?a :where [17592186050100 ?a ?v]]
        collection-query '[:find ?a ?v :in $ [?a ...] :where [17592186050100 ?a ?v]]]
    (doseq [[query args expected]
            [[(conj prefix scan) [db] #{[aid]}]
             [(into prefix [scan entity]) [db] #{[aid]}]
             [(into prefix [entity scan]) [db] #{[aid]}]
             [input-query [db aid] #{[aid "item"]}]
             [input-query [db :name] #{[:name "item"]}]
             [collection-query [db [17592186050101 999 aid]] #{[aid "item"]}]
             [input-query [db 17592186050101] #{}]
             [input-query [db 999] #{}]
             ['[:find ?a ?v :where [?e :db/ident ?a] [(= ?a :name)] [17592186050100 ?a ?v]]
              [db] #{[:name "item"]}]
             ['[:find ?i :in $ ?a :where [?a :db/ident ?i]] [db :name] #{[:name]}]]]
      (testing (pr-str query)
        (is (= expected (apply oracle/q query args)))
        (is (= [expected expected] (answers query args)))))))

(deftest a-numeric-attribute-is-resolved-in-the-consuming-source
  (let [left (fixture [{:db/id 17592186050100 :name "left"}])
        right (-> (db/empty-db nil {:schema-flexibility :write})
                  (d/db-with (reverse schema))
                  (d/db-with [{:db/id 17592186050100 :name "right"}]))
        aid (:db/id (d/pull right [:db/id] :name))
        query '[:find ?a ?v :in $ $2 [?a ...] :where [$2 17592186050100 ?a ?v]]
        args [left right [aid]]
        expected #{[aid "right"]}]
    (is (not= (:db/id (d/pull left [:db/id] :name)) aid))
    (is (= expected (apply oracle/q query args)))
    (is (= [expected expected] (answers query args)))))

(deftest named-literal-calls-use-the-normal-binding-forms
  (let [left (fixture [{:db/id 17592186050100 :db/ident :color/red :name "left"}])
        right (fixture [{:db/id 17592186050100 :name "unrelated"}
                        {:db/id 17592186050200 :db/ident :color/red :name "right"}])
        query '[:find ?k ?left ?right ?label :in $ $2
                :where [$ ?k :name ?left] [$2 ?k :name ?right]
                [(datahike.test.query-ident-oracle-test/literal-pair "red") [?k ?label]]]
        result #{[:color/red "left" "right" "red"]}]
    (is (= result (oracle/q query left right)))
    (is (= [result result] (answers query [left right])))
    (testing "input variables remain runtime arguments in written order"
      (is (= [#{} #{}] (answers '[:find ?k ?i :in $ ?arg
                                  :where [?k :db/ident ?i]
                                  [(datahike.test.query-ident-oracle-test/literal-ident ?arg) ?k]]
                                [left "red"]))))
    (testing "rules seed literal bindings in the rule body"
      (let [query '[:find ?k ?i :in $ % :where (named ?k ?i)]
            rules '[[(named ?k ?i)
                     [?k :db/ident ?i]
                     [(datahike.test.query-ident-oracle-test/literal-ident "red") ?k]]]
            expected #{[:color/red :color/red]}]
        (is (= [expected expected] (answers query [left rules])))))
    (testing "disjunctions evaluate their own literal calls before matching"
      (let [query '[:find ?k ?i
                    :where (or (and [?k :db/ident ?i]
                                    [(datahike.test.query-ident-oracle-test/literal-ident "red") ?k])
                               (and [?k :db/ident ?i]
                                    [(datahike.test.query-ident-oracle-test/literal-ident "missing") ?k]))]
            expected #{[:color/red :color/red]}]
        (is (= [expected expected] (answers query [left])))))))

(deftest literal-bindings-are-realized-once-and-only-by-execution
  (let [db (fixture [{:db/id 17592186050100 :db/ident :color/red :name "red"}
                     {:db/id 17592186050101 :name "item" :keyword :color/red}])
        query '[:find ?k ?name ?item
                :where [?k :name ?name] [?e :keyword :color/red] [?e :name ?item]
                [(datahike.test.query-ident-oracle-test/literal-ident "red") ?k]]
        calls (atom 0)]
    (binding [*literal-calls* calls
              q/*query-result-cache?* false]
      (is (re-find #"runtime bindings" (d/explain query db)))
      (is (zero? @calls))
      (is (= [:planner :cartesian] (route query db)))
      (is (= 1 @calls))
      (reset! calls 0)
      (let [rows (d/q {:query query :args [db] :count-fns? true})]
        (is (= #{[:color/red "red" "item"]} rows))
        (is (= 1 @calls))
        (is (= {'datahike.test.query-ident-oracle-test/literal-ident 1}
               (:fn-counts (meta rows))))))))

(deftest literal-relations-retain-independent-and-empty-bindings
  (let [db (fixture [{:db/id 17592186050100 :name "left"}
                     {:db/id 17592186050101 :keyword :right}])
        q '[:find ?left ?right ?k
            :where [?e :name ?left] [?f :keyword ?right]
            [(ground [:a :b]) [?k ...]]]
        expected #{["left" :right :a] ["left" :right :b]}]
    (is (= [expected expected] (answers q [db])))
    (is (= [#{} #{}] (answers (conj (pop q) '[(ground []) [?k ...]]) [db])))
    (let [query '[:find ?left ?k ?i
                  :where [?e :name ?left] [?f :keyword ?k]
                  [(ground [[:right 1] [:right 2]]) [[?k ?i]]]]
          correlated #{["left" :right 1] ["left" :right 2]}]
      (is (= [correlated correlated] (answers query [db]))))))

(deftest literal-call-counts-survive-a-compiled-aggregate
  (let [db (-> (db/empty-db nil {:schema-flexibility :write})
               (d/db-with [{:db/ident :score :db/valueType :db.type/long
                            :db/cardinality :db.cardinality/one :db/index true}])
               (d/db-with [{:score 10} {:score 20}]))
        query '[:find (min ?score)
                :where [?e :score ?score]
                [(datahike.test.query-ident-oracle-test/literal-ident "red") ?unused]]
        result (binding [q/*disable-planner* false]
                 (d/q {:query query :args [db] :count-fns? true}))]
    (is (= [:planner :aggregate] (route query db)))
    (is (= [[10]] result))
    (is (= {'datahike.test.query-ident-oracle-test/literal-ident 1}
           (:fn-counts (meta result))))))

(deftest a-literal-symbol-result-is-data
  (let [db (-> (db/empty-db nil {:schema-flexibility :write})
               (d/db-with [{:db/ident :tag :db/valueType :db.type/symbol
                            :db/cardinality :db.cardinality/one}])
               (d/db-with [{:db/id 17592186050100 :tag '?key} {:db/id 17592186050101 :tag 'other}]))
        query '[:find ?e :where [?e :tag ?tag] [(identity (quote ?key)) ?tag]]]
    (is (= [#{[17592186050100]} #{[17592186050100]}] (answers query [db])))))

(deftest compiled-input-probes-preserve-the-original-rows
  (doseq [n [150 3000]]
    (let [db (fixture (into [{:db/id 17592186050100 :name "red" :db/ident :color/red}
                             {:db/id 17592186050101 :name "item" :color 17592186050100}]
                            (for [i (range 3000 (+ 3000 n))]
                              {:db/id (+ 17592186050000 i) :name (str i) :color 17592186050101})))
          inputs [[:color/red "keyword"] [17592186050100 "number"] [:color/missing "missing"]]
          prefix '[:find ?k ?label ?v :in $ [[?k ?label]] :where]]
      (doseq [[clause value] [['[?k :name ?v] "red"] ['[?v :color ?k] 17592186050101]]
              :let [query (conj prefix clause)
                    expected #{[:color/red "keyword" value] [17592186050100 "number" value]}]]
        (is (= expected (oracle/q query db inputs)))
        (is (= [expected expected] (answers query [db inputs])))
        (is (= [:planner :relation] (route query db inputs)))))))

(deftest input-attribute-determines-the-value-comparison
  (let [db (fixture [{:db/id 17592186050100 :db/ident :color/red}
                     {:db/id 17592186050101 :color 17592186050100}
                     {:db/id 17592186050102 :keyword :color/red}
                     {:db/id 17592186050103 :keyword :color/missing}])
        aid (d/q '[:find ?a . :where [?a :db/ident :color]] db)
        inputs [[:numeric-attr aid :color/red] [:ref :color :color/red] [:data :keyword :color/red]
                [:absent-ref :color :color/missing] [:present-data :keyword :color/missing]]
        query '[:find ?label ?e ?a ?v :in $ [[?label ?a ?v]] :where [?e ?a ?v]]
        expected #{[:numeric-attr 17592186050101 aid :color/red] [:ref 17592186050101 :color :color/red] [:data 17592186050102 :keyword :color/red]
                   [:present-data 17592186050103 :keyword :color/missing]}]
    (doseq [rows (cons inputs (map vector inputs))
            :let [labels (set (map first rows))
                  wanted (set (filter #(contains? labels (first %)) expected))]]
      (is (= wanted (oracle/q query db rows)))
      (is (= [wanted wanted] (answers query [db rows])))
      (is (= [:planner :relation] (route query db rows))))))

(deftest selective-attribute-value-seeks-use-the-physical-pair
  (let [db (fixture [{:db/id 17592186050100 :db/ident :color/red}
                     {:db/id 17592186050101 :color 17592186050100}])
        scan (requiring-resolve 'datahike.query.execute/execute-pattern-scan)
        relation {:attrs {'?a 0 '?v 1}
                  :tuples [[:color :color/red] [:color 17592186050100] [:db/ident :color/red]]}
        result (scan db {:clause '[?e ?a ?v] :index :eavt :estimated-card 100000}
                     nil [relation])]
    (is (= [[17592186050100 :color/red] [17592186050101 17592186050100]]
           (sort-by first (map (juxt first #(nth % 2)) (:tuples result)))))))

(deftest unsupported-child-selects-relational-before-any-branch-runs
  (let [db (fixture [{:db/id 17592186050100 :name "red"}])
        lower-function plan/plan-function-op
        resolver qr/*symbol-resolver*
        engines (atom [])]
    ;; Simulate a function that only the relational evaluator implements.
    ;; Isolate the plan cache so this exercise also works on repeated runs.
    (binding [qr/*symbol-resolver* (fn [s] (resolver s))
              q/*query-result-cache?* false
              *literal-calls* (atom 0)]
      (with-redefs [plan/plan-function-op
                    (fn [ci db provenance]
                      (if (= 'str (:fn-sym ci))
                        (plan/plan-passthrough-op ci)
                        (lower-function ci db provenance)))
                    metrics/query-engine! (fn [engine _] (swap! engines conj engine))]
        (doseq [[id expected] [[17592186050100 #{[:color/red] ["red"]}] [17592186050101 #{}]]]
          (reset! *literal-calls* 0)
          (let [query '[:find ?out :in $ ?id :where
                        (or-join [?id ?out]
                                 (and [?id :name ?n]
                                      [(datahike.test.query-ident-oracle-test/literal-ident ?n) ?out])
                                 (and [?id :name ?n] [(str ?n) ?out]))]]
            (is (= expected (d/q query db id)))
            (is (= (if (= id 17592186050100) 1 0) @*literal-calls*))
            (is (= :base (last @engines)))
            (is (re-find #"unsupported clause" (d/explain query db id)))))))))
