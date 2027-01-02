(ns datahike.test.query-fns-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is are deftest testing]]
      :clj  [clojure.test :as t :refer        [is are deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.db.utils :as dbu]
   [datahike.query :as dq]
   [datahike.query.resolve :as qr])
  #?(:clj
     (:import [java.util UUID Date]
              [clojure.lang ExceptionInfo])))

(deftest test-query-fns
  (testing "predicate without free variables"
    (is (= (d/q '[:find ?x
                  :in [?x ...]
                  :where [(> 2 1)]] [:a :b :c])
           #{[:a] [:b] [:c]})))

  (let [db (-> (db/empty-db {:parent {:db/valueType :db.type/ref}})
               (d/db-with [{:db/id 17592186050001, :name  "Ivan",  :age   15}
                           {:db/id 17592186050002, :name  "Petr",  :age   22, :height 240, :parent 17592186050001}
                           {:db/id 17592186050003, :name  "Slava", :age   37, :parent 17592186050002}
                           {:db/id 17592186050004, :name  "Ivan",  :age   22}]))]

    (testing "ground"
      (is (= (d/q '[:find ?vowel
                    :where [(ground [:a :e :i :o :u]) [?vowel ...]]])
             #{[:a] [:e] [:i] [:o] [:u]})))

    (testing "get-else"
      (is (= #{[17592186050001 15 300] [17592186050002 22 240] [17592186050003 37 300] [17592186050004 22 300]}
             (d/q '[:find ?e ?age ?height
                    :where [?e :age ?age]
                    [(get-else $ ?e :height 300) ?height]] db)))
      (is (= #{[17592186050001 15 300] [17592186050002 22 240] [17592186050003 37 300] [17592186050004 22 300]}
             (d/q '[:find ?e ?age ?height
                    :where
                    [(get-else $ ?e :height 300) ?height]
                    [?e :age ?age]] db)))

      (is (thrown-with-msg? ExceptionInfo #"get-else: nil default value is not supported"
                            (d/q '[:find ?e ?height
                                   :where [?e :age]
                                   [(get-else $ ?e :height nil) ?height]] db))))

    (testing "get-else with a VARIABLE default resolves the binding, not the symbol"
      ;; Regression: the query planner recognized get-else as a fused optional
      ;; scan and planted the default into result tuples verbatim, so a variable
      ;; default (here ?age) leaked as the raw symbol '?age instead of its bound
      ;; value — diverging from the base engine, which resolves it via -call-fn.
      ;; entities 1/3/4 have no :height -> default to their ?age; entity 2 -> 240.
      (is (= #{[17592186050001 15] [17592186050002 240] [17592186050003 37] [17592186050004 22]}
             (d/q '[:find ?e ?height
                    :where [?e :age ?age]
                    [(get-else $ ?e :height ?age) ?height]] db))))

    (testing "get-some"
      (is (= #{[17592186050001 :age 15]
               [17592186050002 :height 240]
               [17592186050003 :age 37]
               [17592186050004 :age 22]}
             (d/q '[:find ?e ?a ?v
                    :where [?e :name _]
                    [(get-some $ ?e :height :age) [?a ?v]]] db))))

    (testing "q"
      (is (= #{[17592186050001 "Ivan"]}
             (d/q '[:find ?e ?n
                    :where
                    [(q '[:find (min ?age) :where [_ :age ?age]] $) [[?a]]]
                    [?e :age ?a]
                    [?e :name ?n]]
                  db))))

    (testing "q with rules"
      (is (thrown-with-msg? ExceptionInfo #"Missing rules var '%' in :in"
                            (d/q '[:find ?n ?a
                                   :in $ %
                                   :where
                                   [(q [:find ?name (min ?age)
                                        :where (has-age ?name ?age)])
                                    [[?n ?a]]]
                                   (has-age ?n ?a)]
                                 db
                                 '[[(has-age ?n ?a) [?e :age ?a] [?e :name ?n]]])))
      (is (= #{}
             (d/q '[:find ?n ?a
                    :in $ %
                    :where
                    [(q [:find ?name (min ?age)
                         :in $ %
                         :where (has-age ?name ?age)])
                     [[?n ?a]]]
                    (has-age ?n ?a)]
                  db
                  '[[(has-age ?n ?a) [?e :age ?a] [?e :name ?n]]])))
      (is (= #{["Petr" 22] ["Ivan" 15] ["Slava" 37]}
             (d/q '[:find ?n ?a
                    :in $ %
                    :where
                    [(q [:find ?name (min ?age)
                         :in $ %
                         :where (has-age ?name ?age)]
                        $
                        [[(has-age ?n ?a) [?e :age ?a] [?e :name ?n]]])
                     [[?n ?a]]]
                    (has-age ?n ?a)]
                  db
                  '[[(has-age ?n ?a) [?e :age ?a] [?e :name ?n]]]))))

    (testing "q without quotes"
      (is (= #{[17592186050001 "Ivan"]}
             (d/q '[:find ?e ?n
                    :where
                    [(q [:find (min ?age) :where [_ :age ?age]] $) [[?a]]]
                    [?e :age ?a]
                    [?e :name ?n]]
                  db))))

    (testing "missing?"
      (is (= #{[17592186050001 15] [17592186050003 37] [17592186050004 22]}
             (d/q '[:find ?e ?age
                    :in $
                    :where [?e :age ?age]
                    [(missing? $ ?e :height)]] db))))

    (testing "missing? back-ref"
      (is (= #{[17592186050003] [17592186050004]}
             (d/q '[:find ?e
                    :in $
                    :where [?e :age ?age]
                    [(missing? $ ?e :_parent)]] db))))

    (testing "Built-ins"
      (is (= #{[17592186050001 17592186050002] [17592186050001 17592186050003] [17592186050001 17592186050004]}
             (d/q '[:find  ?e1 ?e2
                    :where [?e1 :age ?a1]
                    [?e2 :age ?a2]
                    [(< ?a1 18 ?a2)]] db)))

      (is (= (d/q '[:find  ?x ?c
                    :in    [?x ...]
                    :where [(count ?x) ?c]]
                  ["a" "abc"])
             #{["a" 1] ["abc" 3]})))

    (testing "Clojure core built-ins"
      ;; JVM-only: `int?` and `keyword` are not query built-ins; only the
      ;; permissive resolver (the JVM default) falls back to clojure.core.
      #?(:clj
         (is (= #{[:age] [:parent] [:height]}
                (d/q '[:find ?attr
                       :where
                       [?e :name _]
                       [?e ?attr-id ?a]
                       [(int? ?a)]
                       [?attr-id :db/ident ?attr]]
                     db))))
      #?(:clj
         (is (= #{[:Ivan] [:Petr] [:Slava]}
                (d/q '[:find ?k
                       :where
                       [_ :name ?n]
                       [(keyword ?n) ?k]]
                     db))))

      (is (= #{[16] [23] [38]}
             (d/q '[:find ?na
                    :where
                    [_ :age ?a]
                    [(inc ?a) ?na]]
                  db))))

    (testing "Function binding filtered by input argument"
      (is (= (d/q '[:find  ?x
                    :in    [?x ...] ?c
                    :where [(count ?x) ?c]]
                  ["a" "abc"]
                  3)
             #{["abc"]})))

    (testing "Built-in vector, hashmap"
      (is (= (d/q '[:find [?tx-data ...]
                    :where
                    [(ground :db/add) ?op]
                    [(vector ?op -1 :attr 12) ?tx-data]])
             [[:db/add -1 :attr 12]]))

      (is (= (d/q '[:find [?tx-data ...]
                    :where
                    [(hash-map :db/id -1 :age 92 :name "Aaron") ?tx-data]])
             [{:db/id -1 :age 92 :name "Aaron"}])))

    (testing "Passing predicate as source"
      (is (= #{[17592186050002] [17592186050003] [17592186050004]}
             (d/q '[:find  ?e
                    :in    $ ?adult
                    :where [?e :age ?a]
                    [(?adult ?a)]]
                  db
                  #(> % 18)))))

    (testing "Calling a function"
      (is (= #{[17592186050001 17592186050002 17592186050003] [17592186050002 17592186050001 17592186050003] [17592186050001 17592186050004 17592186050003] [17592186050004 17592186050001 17592186050003]}
             (d/q '[:find  ?e1 ?e2 ?e3
                    :where [?e1 :age ?a1]
                    [?e2 :age ?a2]
                    [?e3 :age ?a3]
                    [(+ ?a1 ?a2) ?a12]
                    [(= ?a12 ?a3)]]
                  db))))

    (testing "Two conflicting function values for one binding."
      (is (= (d/q '[:find  ?n
                    :where [(identity 1) ?n]
                    [(identity 2) ?n]]
                  db)
             #{})))

    (testing "Destructured conflicting function values for two bindings."
      (is (= (d/q '[:find  ?n ?x
                    :where [(identity [3 4]) [?n ?x]]
                    [(identity [1 2]) [?n ?x]]]
                  db)
             #{})))

    (testing "Rule bindings interacting with function binding. (fn, rule)"
      (is (= (d/q '[:find  ?n
                    :in $ %
                    :where [(identity 2) ?n]
                    (my-vals ?n)]
                  db
                  '[[(my-vals ?x)
                     [(identity 1) ?x]]
                    [(my-vals ?x)
                     [(identity 2) ?x]]
                    [(my-vals ?x)
                     [(identity 3) ?x]]])
             #{[2]})))

    (testing "Rule bindings interacting with function binding. (rule, fn)"
      (is (= (d/q '[:find  ?n
                    :in $ %
                    :where (my-vals ?n)
                    [(identity 2) ?n]]
                  db
                  '[[(my-vals ?x)
                     [(identity 1) ?x]]
                    [(my-vals ?x)
                     [(identity 2) ?x]]
                    [(my-vals ?x)
                     [(identity 3) ?x]]])
             #{[2]})))

    (testing "Conflicting relational bindings with function binding. (rel, fn)"
      (is (= (d/q '[:find  ?age
                    :where [_ :age ?age]
                    [(identity 100) ?age]]
                  db)
             #{})))

    (testing "Conflicting relational bindings with function binding. (fn, rel)"
      (is (= (d/q '[:find  ?age
                    :where [(identity 100) ?age]
                    [_ :age ?age]]
                  db)
             #{})))

    (testing "Function on empty rel"
      (is (= (d/q '[:find  ?e ?y
                    :where [?e :salary ?x]
                    [(+ ?x 100) ?y]]
                  [[0 :age 15] [1 :age 35]])
             #{})))

    (testing "Returning nil from function filters out tuple from result"
      (is (= (d/q '[:find ?x
                    :in    [?in ...] ?f
                    :where [(?f ?in) ?x]]
                  [1 2 3 4]
                  #(when (even? %) %))
             #{[2] [4]})))

    #?(:clj
       (testing "A Var supplied as a function input remains callable"
         (is (= (d/q '[:find ?x
                       :in ?in ?f
                       :where [(?f ?in) ?x]]
                     41 #'inc)
                #{[42]}))))

    (testing "Result bindings"
      (is (= (d/q '[:find ?a ?c
                    :in ?in
                    :where [(ground ?in) [?a _ ?c]]]
                  [:a :b :c])
             #{[:a :c]}))

      (is (= (d/q '[:find ?in
                    :in ?in
                    :where [(ground ?in) _]]
                  :a)
             #{[:a]}))

      (is (= (d/q '[:find ?x ?z
                    :in ?in
                    :where [(ground ?in) [[?x _ ?z] ...]]]
                  [[:a :b :c] [:d :e :f]])
             #{[:a :c] [:d :f]}))

      (is (= (d/q '[:find ?in
                    :in [?in ...]
                    :where [(ground ?in) _]]
                  [])
             #{})))))

(deftest test-predicate-over-bound-vars
  ;; Issue #848: a predicate/function clause whose vars are all bound by `:in`
  ;; constants (no relation in context) was never allowed to eliminate those
  ;; bindings — the const passed through unfiltered. Root cause was in -collect:
  ;; a zero-tuple eliminating relation with no find-var attrs was skipped instead
  ;; of annihilating the const-seeded accumulator. Datomic semantics: a predicate
  ;; that returns false/nil removes the binding (present->drop, absent->keep,
  ;; false->drop), including when every input is an `:in` const. (CI runs the
  ;; whole suite under both the compiled planner and the legacy engine, so these
  ;; plain assertions cover both.)
  (let [db (-> (db/empty-db) (d/db-with [{:db/id 17592186050100 :a "v" :b "v"}]))]

    (testing "const-only predicate over :in binding filters that binding"
      ;; present attribute -> missing? false -> binding dropped
      (is (= nil (d/q '[:find ?e . :in $ ?e
                        :where [(missing? $ ?e :a)]] db 17592186050100)))
      ;; absent attribute -> missing? true -> binding kept
      (is (= 17592186050100 (d/q '[:find ?e . :in $ ?e
                                   :where [(missing? $ ?e :c)]] db 17592186050100)))
      ;; plain predicate, false / true over a const
      (is (= nil (d/q '[:find ?e . :in $ ?e :where [(= ?e 17592186050999)]] db 17592186050100)))
      (is (= 17592186050100 (d/q '[:find ?e . :in $ ?e :where [(= ?e 17592186050100)]] db 17592186050100))))

    (testing "const-only predicate with no var args"
      (is (= 17592186050100 (d/q '[:find ?e . :in $ ?e :where [(= 1 1)]] db 17592186050100)))
      (is (= nil (d/q '[:find ?e . :in $ ?e :where [(= 1 2)]] db 17592186050100))))

    (testing "multiple const-only predicates compose"
      (is (= 17592186050100 (d/q '[:find ?e . :in $ ?e
                                   :where [(= ?e 17592186050100)] [(missing? $ ?e :c)]] db 17592186050100)))
      (is (= nil (d/q '[:find ?e . :in $ ?e
                        :where [(= ?e 17592186050100)] [(missing? $ ?e :a)]] db 17592186050100))))

    (testing "a where-clause with no matches and a const find-var annihilates"
      (is (= nil (d/q '[:find ?e . :in $ ?e
                        :where [?x :nope ?y]] db 17592186050100))))

    (testing "pattern-bound predicates are unaffected (no regression)"
      ;; present -> missing? false -> []
      (is (= [] (d/q '[:find [?e ...] :where
                       [?e :b ?v] [(missing? $ ?e :a)]] db)))
      ;; absent -> missing? true -> [100]  (the case a stale REPL mis-reported)
      (is (= [17592186050100] (d/q '[:find [?e ...] :where
                                     [?e :a ?v] [(missing? $ ?e :c)]] db)))
      (is (= [] (d/q '[:find [?e ...] :where
                       [?e :a ?v] [(= ?e 17592186050999)]] db)))
      (is (= [17592186050100] (d/q '[:find [?e ...] :where
                                     [?e :a ?v] [(> ?e 0)]] db))))

    (testing "mixed const+pattern predicate"
      (is (= [] (d/q '[:find [?x ...] :in $ ?e
                       :where [?e :a ?x] [(= ?e 17592186050999)]] db 17592186050100)))
      (is (= ["v"] (d/q '[:find [?x ...] :in $ ?e
                          :where [?e :a ?x] [(= ?e 17592186050100)]] db 17592186050100))))

    (testing "const-only predicate alongside a db-bound pattern"
      ;; The empty eliminating relation produced by a false const-only predicate
      ;; must annihilate even when a separate, non-empty pattern relation is also
      ;; in context (it is conj'd onto :rels and -collect honors it). A true one
      ;; is a no-op. Before the fix this diverged: the legacy engine kept all
      ;; tuples for the false case while the planner correctly dropped them.
      (let [ndb (-> (db/empty-db) (d/db-with [{:db/id 17592186050001 :v 10}
                                              {:db/id 17592186050002 :v 20}]))]
        (is (= [] (d/q '[:find [?v ...] :in $ ?lim
                         :where [?e :v ?v] [(< 1 ?lim)]] ndb 0)))
        (is (= #{10 20} (set (d/q '[:find [?v ...] :in $ ?lim
                                    :where [?e :v ?v] [(< 1 ?lim)]] ndb 99))))
        ;; mixed within a single predicate: db var + :in const, all/some filtered
        (is (= [] (d/q '[:find [?v ...] :in $ ?lim
                         :where [?e :v ?v] [(< ?v ?lim)]] ndb 5)))
        (is (= #{10} (set (d/q '[:find [?v ...] :in $ ?lim
                                 :where [?e :v ?v] [(< ?v ?lim)]] ndb 15))))))

    (testing "binding fns and negation unaffected"
      (is (= ["def"] (d/q '[:find [?x ...] :where
                            [?e :a ?v] [(get-else $ ?e :c "def") ?x]] db)))
      (is (= [17592186050100] (d/q '[:find [?e ...] :where
                                     [?e :a ?v] (not [?e :c ?z])] db))))

    (testing "empty-result aggregates agree across const and pattern paths"
      ;; const-false path and empty-pattern path now both yield nil (they
      ;; disagreed before the fix: const-false wrongly counted 1)
      (is (= nil (d/q '[:find (count ?e) . :in $ ?e
                        :where [(= ?e 17592186050999)]] db 17592186050100)))
      (is (= nil (d/q '[:find (count ?e) . :where [?e :nope ?v]] db)))
      (is (= 1 (d/q '[:find (count ?e) . :where [?e :a ?v]] db))))))

(deftest test-predicates
  (let [entities [{:db/id 17592186050001 :name "Ivan" :age 10}
                  {:db/id 17592186050002 :name "Ivan" :age 20}
                  {:db/id 17592186050003 :name "Oleg" :age 10}
                  {:db/id 17592186050004 :name "Oleg" :age 20}]
        db (d/db-with (db/empty-db) entities)]
    (are [q res] (= (d/q (quote q) db) res)
      ;; plain predicate
      [:find  ?e ?a
       :where [?e :age ?a]
       [(> ?a 10)]]
      #{[17592186050002 20] [17592186050004 20]}

      ;; join in predicate
      [:find  ?e ?e2
       :where [?e  :name]
       [?e2 :name]
       [(< ?e ?e2)]]
      #{[17592186050001 17592186050002] [17592186050001 17592186050003] [17592186050001 17592186050004] [17592186050002 17592186050003] [17592186050002 17592186050004] [17592186050003 17592186050004]}

      ;; join with extra symbols
      [:find  ?e ?e2
       :where [?e  :age ?a]
       [?e2 :age ?a2]
       [(< ?e ?e2)]]
      #{[17592186050001 17592186050002] [17592186050001 17592186050003] [17592186050001 17592186050004] [17592186050002 17592186050003] [17592186050002 17592186050004] [17592186050003 17592186050004]}

      ;; empty result
      [:find  ?e ?e2
       :where [?e  :name "Ivan"]
       [?e2 :name "Oleg"]
       [(= ?e ?e2)]]
      #{}

      ;; pred over const, true
      [:find  ?e
       :where [?e :name "Ivan"]
       [?e :age 20]
       [(= ?e 17592186050002)]]
      #{[17592186050002]}

      ;; pred over const, false
      [:find  ?e
       :where [?e :name "Ivan"]
       [?e :age 20]
       [(= ?e 17592186050001)]]
      #{})
    (let [pred (fn [db e a]
                 (= a (:age (d/entity db e))))]
      (is (= (d/q '[:find ?e
                    :in $ ?pred
                    :where [?e :age ?a]
                    [(?pred $ ?e 10)]]
                  db pred)
             #{[17592186050001] [17592186050003]})))))

(deftest test-exceptions
  (is (thrown-with-msg? ExceptionInfo #"Unknown predicate 'fun in \[\(fun \?e\)\]"
                        (d/q '[:find ?e
                               :in   [?e ...]
                               :where [(fun ?e)]]
                             [1])))

  (is (thrown-with-msg? ExceptionInfo #"Unknown function 'fun in \[\(fun \?e\) \?x\]"
                        (d/q '[:find ?e ?x
                               :in   [?e ...]
                               :where [(fun ?e) ?x]]
                             [1]))))

(deftest test-get-else-lookup-ref-entity
  ;; Every other entity position in a query accepts a lookup ref; get-else and
  ;; get-some passed theirs straight to `search`, which cast it to a number —
  ;; a ClassCastException on BOTH engines for a literal, and on the base engine
  ;; for an entity arriving as a scalar :in binding.
  (let [db (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity
                                          :db/cardinality :db.cardinality/one}})
                      [{:db/id 17592186050100 :uid "u100" :name "alice" :nick "al"}
                       {:db/id 17592186050101 :uid "u101" :name "bob"}])]
    (testing "literal lookup ref"
      (is (= #{["al"]} (d/q '[:find ?v :where [(get-else $ [:uid "u100"] :nick "none") ?v]] db)))
      (is (= #{["none"]} (d/q '[:find ?v :where [(get-else $ [:uid "u101"] :nick "none") ?v]] db)))
      (is (= #{[[:nick "al"]]} (d/q '[:find ?v :where [(get-some $ [:uid "u100"] :nick) ?v]] db))))

    (testing "get-some resolves each entity once across multiple attributes"
      (let [lookup dbu/entid
            calls (atom [])
            get-some (get dq/built-ins 'get-some)]
        (with-redefs [dbu/entid (fn
                                  ([source eid]
                                   (when (vector? eid) (swap! calls conj eid))
                                   (lookup source eid nil))
                                  ([source eid error-code] (lookup source eid error-code)))]
          (is (= [:name "bob"] (get-some db [:uid "u101"] :nick :name :uid)))
          (is (nil? (get-some db [:uid "unknown"] :nick :name)))
          (is (= [[:uid "u101"] [:uid "unknown"]] @calls)))))

    (testing "lookup ref through :in"
      (is (= #{[[:uid "u100"] "al"]}
             (d/q '[:find ?e ?v :in $ ?e
                    :where [?e :name ?n] [(get-else $ ?e :nick "none") ?v]]
                  db [:uid "u100"])))
      (is (= #{[[:uid "u101"] "none"]}
             (d/q '[:find ?e ?v :in $ ?e
                    :where [?e :name ?n] [(get-else $ ?e :nick "none") ?v]]
                  db [:uid "u101"]))))))

(deftest test-get-else-ground-entity
  ;; `get-else` on a GROUND entity — written literally, or a var the planner
  ;; replaced with its :in value. The planner recognizes get-else as a fused
  ;; optional scan, but with no entity var that scan is standalone rather than
  ;; an entity-group merge, and only the merge path honours the left-outer
  ;; semantics: a miss emitted nothing instead of the default.
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050100 :name "alice" :nick "al"}
                       {:db/id 17592186050101 :name "bob"}])]
    (testing "literal entity"
      (is (= #{["al"]} (d/q '[:find ?v :where [(get-else $ 17592186050100 :nick "none") ?v]] db)))
      (is (= #{["none"]} (d/q '[:find ?v :where [(get-else $ 17592186050101 :nick "none") ?v]] db)))
      (is (= #{["none"]} (d/q '[:find ?v :where [(get-else $ 17592186050999 :nick "none") ?v]] db))))

    (testing "entity supplied through :in"
      (is (= #{["al"]}
             (d/q '[:find ?v :in $ ?E :where [(get-else $ ?E :nick "none") ?v]] db 17592186050100)))
      (is (= #{["none"]}
             (d/q '[:find ?v :in $ ?E :where [(get-else $ ?E :nick "none") ?v]] db 17592186050101))))

    (testing "a free entity var still fuses as an optional scan"
      (is (= #{[17592186050100 "al"] [17592186050101 "none"]}
             (d/q '[:find ?e ?v
                    :where [?e :name _] [(get-else $ ?e :nick "none") ?v]]
                  db))))))

(deftest test-predicate-on-unbindable-var
  ;; A predicate over a var no clause can bind is unresolvable. The base
  ;; engine's fixpoint resolver raises "Cannot resolve any more clauses";
  ;; the planner used to return #{} silently — its executors feed the
  ;; predicate a nil, the resulting IllegalArgumentException is swallowed
  ;; as "false", and every row is filtered away. Silently dropping an
  ;; unresolvable clause is what caused #814 and #815; both engines raise.
  (let [db (d/db-with (db/empty-db) [{:db/id 17592186050001 :name "Ivan"}])]
    (is (thrown-with-msg? ExceptionInfo #"Cannot resolve any more clauses|Insufficient bindings"
                          (d/q '[:find ?n :where [?e :name ?n] [(> ?x 1)]] db)))
    (is (thrown-with-msg? ExceptionInfo #"Cannot resolve any more clauses|Insufficient bindings"
                          (d/q '[:find ?x :where [(> ?x 1)]] db)))
    (testing "a predicate whose var IS bound later still resolves"
      (is (= #{["Ivan"]}
             (d/q '[:find ?n :where [(= ?n "Ivan")] [?e :name ?n]] db))))))

(deftest test-issue-180
  (is (= #{}
         (d/q '[:find ?e ?a
                :where [_ :pred ?pred]
                [?e :age ?a]
                [(?pred ?a)]]
              (d/db-with (db/empty-db) [[:db/add 17592186050001 :age 20]])))))

(defn sample-query-fn [] 42)

#?(:clj
   (deftest test-symbol-resolution
     (is (= 42 (d/q '[:find ?x .
                      :where [(datahike.test.query-fns-test/sample-query-fn) ?x]])))))

(deftest test-built-in-predicates-types
  (let [uuids (sort-by str (repeatedly 3 #?(:clj #(UUID/randomUUID) :cljs random-uuid)))
        dates (map #(-> #?(:clj (Date.) :cljs (js/Date.)) .getTime (+ (* % 86400 1000))
                        #?(:clj Date. :cljs js/Date.))
                   (range 3))
        entities [{:db/id 17592186050001 :uuid (nth uuids 0) :birthday (nth dates 0) :symbol 'a :name "Alek" :age 20
                   :group :a :collegues [17592186050001 17592186050002] :married? false}
                  {:db/id 17592186050002 :uuid (nth uuids 1) :birthday (nth dates 1) :symbol 'i :name "Ivan" :age 30
                   :group :b :collegues [17592186050002 17592186050003] :married? true}
                  {:db/id 17592186050003 :uuid (nth uuids 2) :birthday (nth dates 2) :symbol 'o :name "Oleg" :age 40
                   :group :c :collegues [17592186050003 17592186050004] :married? true}
                  {:db/id 17592186050004 :uuid (nth uuids 2) :birthday (nth dates 2) :symbol 'o :name "Oleg" :age 40
                   :group :c :collegues [17592186050003 17592186050004] :married? true}]
        db (d/db-with (db/empty-db) entities)]

    (testing "lesser"
      (are [attr] (=  #{[17592186050001 17592186050002] [17592186050001 17592186050003] [17592186050001 17592186050004] [17592186050002 17592186050003] [17592186050002 17592186050004]}
                      (d/q (into '[:find  ?e1 ?e2 :where]
                                 [['?e1 attr '?a1]
                                  ['?e2 attr '?a2]
                                  ['(< ?a1 ?a2)]])
                           db))
        :uuid :birthday :symbol :name :age :group :collegues)
      (is (=  #{[17592186050001 17592186050002] [17592186050001 17592186050003] [17592186050001 17592186050004]}
              (d/q (into '[:find  ?e1 ?e2 :where]
                         [['?e1 :married? '?a1]
                          ['?e2 :married? '?a2]
                          ['(< ?a1 ?a2)]])
                   db)))
      (are [attr] (=  #{[17592186050001 17592186050002 17592186050003] [17592186050001 17592186050002 17592186050004]}
                      (d/q (into '[:find  ?e1 ?e2 ?e3 :where]
                                 [['?e1 attr '?a1]
                                  ['?e2 attr '?a2]
                                  ['?e3 attr '?a3]
                                  ['(< ?a1 ?a2 ?a3)]])

                           db))
        :uuid :birthday :symbol :name :age :group :collegues)
      (is (=  #{}
              (d/q (into '[:find  ?e1 ?e2 ?e3 :where]
                         [['?e1 :married? '?a1]
                          ['?e2 :married? '?a2]
                          ['?e3 :married? '?a3]
                          ['(< ?a1 ?a2 ?a3)]])

                   db)))

      (testing "greater"
        (are [attr] (=  #{[17592186050004 17592186050001] [17592186050003 17592186050001] [17592186050002 17592186050001] [17592186050004 17592186050002] [17592186050003 17592186050002]}
                        (d/q (into '[:find  ?e1 ?e2 :where]
                                   [['?e1 attr '?a1]
                                    ['?e2 attr '?a2]
                                    ['(> ?a1 ?a2)]])
                             db))
          :uuid :birthday :symbol :name :age :group :collegues)
        (is (=  #{[17592186050004 17592186050001] [17592186050003 17592186050001] [17592186050002 17592186050001]}
                (d/q (into '[:find  ?e1 ?e2 :where]
                           [['?e1 :married? '?a1]
                            ['?e2 :married? '?a2]
                            ['(> ?a1 ?a2)]])
                     db)))
        (are [attr] (=  #{[17592186050003 17592186050002 17592186050001] [17592186050004 17592186050002 17592186050001]}
                        (d/q (into '[:find  ?e1 ?e2 ?e3 :where]
                                   [['?e1 attr '?a1]
                                    ['?e2 attr '?a2]
                                    ['?e3 attr '?a3]
                                    ['(> ?a1 ?a2 ?a3)]])
                             db))
          :uuid :birthday :symbol :name :age :group :collegues)
        (is (=  #{}
                (d/q (into '[:find  ?e1 ?e2 ?e3 :where]
                           [['?e1 :married? '?a1]
                            ['?e2 :married? '?a2]
                            ['?e3 :married? '?a3]
                            ['(> ?a1 ?a2 ?a3)]])
                     db))))

      (testing "lesser-equal"
        (are [attr] (=  #{[17592186050001 17592186050002] [17592186050001 17592186050003] [17592186050001 17592186050004] [17592186050002 17592186050003] [17592186050002 17592186050004] [17592186050001 17592186050001] [17592186050002 17592186050002] [17592186050003 17592186050003] [17592186050003 17592186050004] [17592186050004 17592186050003] [17592186050004 17592186050004]}
                        (d/q (into '[:find  ?e1 ?e2 :where]
                                   [['?e1 attr '?a1]
                                    ['?e2 attr '?a2]
                                    ['(<= ?a1 ?a2)]])
                             db))
          :uuid :birthday :symbol :name :age :group :collegues)
        (is (=  #{[17592186050004 17592186050003] [17592186050002 17592186050002] [17592186050002 17592186050003] [17592186050003 17592186050003] [17592186050001 17592186050001] [17592186050003 17592186050004] [17592186050004 17592186050002] [17592186050001 17592186050004] [17592186050001 17592186050003] [17592186050002 17592186050004] [17592186050004 17592186050004] [17592186050001 17592186050002] [17592186050003 17592186050002]}
                (d/q (into '[:find  ?e1 ?e2 :where]
                           [['?e1 :married? '?a1]
                            ['?e2 :married? '?a2]
                            ['(<= ?a1 ?a2)]])
                     db)))
        (are [attr] (=  #{[17592186050001 17592186050001 17592186050001] [17592186050001 17592186050001 17592186050002] [17592186050001 17592186050001 17592186050003] [17592186050001 17592186050001 17592186050004] [17592186050001 17592186050002 17592186050002] [17592186050001 17592186050002 17592186050003] [17592186050001 17592186050002 17592186050004] [17592186050001 17592186050003 17592186050003]
                          [17592186050001 17592186050003 17592186050004] [17592186050001 17592186050004 17592186050003] [17592186050001 17592186050004 17592186050004] [17592186050002 17592186050002 17592186050002] [17592186050002 17592186050002 17592186050003] [17592186050002 17592186050002 17592186050004] [17592186050002 17592186050003 17592186050003] [17592186050002 17592186050003 17592186050004]
                          [17592186050002 17592186050004 17592186050003] [17592186050002 17592186050004 17592186050004] [17592186050003 17592186050003 17592186050003] [17592186050003 17592186050003 17592186050004] [17592186050003 17592186050004 17592186050003] [17592186050003 17592186050004 17592186050004] [17592186050004 17592186050003 17592186050003] [17592186050004 17592186050003 17592186050004]
                          [17592186050004 17592186050004 17592186050003] [17592186050004 17592186050004 17592186050004]}
                        (d/q (into '[:find  ?e1 ?e2 ?e3 :where]
                                   [['?e1 attr '?a1]
                                    ['?e2 attr '?a2]
                                    ['?e3 attr '?a3]
                                    ['(<= ?a1 ?a2 ?a3)]])
                             db))
          :uuid :birthday :symbol :name :age :group :collegues)
        (is (=  #{[17592186050002 17592186050004 17592186050004] [17592186050003 17592186050002 17592186050004] [17592186050004 17592186050004 17592186050002] [17592186050001 17592186050004 17592186050003] [17592186050002 17592186050004 17592186050002] [17592186050002 17592186050002 17592186050004] [17592186050001 17592186050003 17592186050002] [17592186050004 17592186050003 17592186050002]
                  [17592186050003 17592186050004 17592186050003] [17592186050004 17592186050004 17592186050003] [17592186050004 17592186050002 17592186050004] [17592186050003 17592186050004 17592186050002] [17592186050001 17592186050001 17592186050003] [17592186050001 17592186050003 17592186050004] [17592186050001 17592186050004 17592186050004] [17592186050002 17592186050003 17592186050002]
                  [17592186050001 17592186050001 17592186050001] [17592186050002 17592186050002 17592186050002] [17592186050003 17592186050002 17592186050002] [17592186050003 17592186050003 17592186050003] [17592186050001 17592186050003 17592186050003] [17592186050003 17592186050002 17592186050003] [17592186050002 17592186050003 17592186050004] [17592186050004 17592186050003 17592186050004]
                  [17592186050002 17592186050002 17592186050003] [17592186050004 17592186050003 17592186050003] [17592186050004 17592186050004 17592186050004] [17592186050001 17592186050002 17592186050003] [17592186050001 17592186050001 17592186050004] [17592186050002 17592186050003 17592186050003] [17592186050003 17592186050004 17592186050004] [17592186050001 17592186050001 17592186050002]
                  [17592186050002 17592186050004 17592186050003] [17592186050003 17592186050003 17592186050004] [17592186050001 17592186050002 17592186050002] [17592186050001 17592186050002 17592186050004] [17592186050004 17592186050002 17592186050002] [17592186050004 17592186050002 17592186050003] [17592186050001 17592186050004 17592186050002] [17592186050003 17592186050003 17592186050002]}
                (d/q (into '[:find  ?e1 ?e2 ?e3 :where]
                           [['?e1 :married? '?a1]
                            ['?e2 :married? '?a2]
                            ['?e3 :married? '?a3]
                            ['(<= ?a1 ?a2 ?a3)]])
                     db))))

      (testing "greater-equal"
        (are [attr] (=  #{[17592186050004 17592186050001] [17592186050003 17592186050001] [17592186050002 17592186050001] [17592186050004 17592186050002] [17592186050003 17592186050002] [17592186050001 17592186050001] [17592186050002 17592186050002] [17592186050003 17592186050003] [17592186050003 17592186050004] [17592186050004 17592186050003] [17592186050004 17592186050004]}
                        (d/q (into '[:find  ?e1 ?e2 :where]
                                   [['?e1 attr '?a1]
                                    ['?e2 attr '?a2]
                                    ['(>= ?a1 ?a2)]])
                             db))
          :uuid :birthday :symbol :name :age :group :collegues)
        (is (=  #{[17592186050004 17592186050003] [17592186050002 17592186050002] [17592186050002 17592186050003] [17592186050003 17592186050003] [17592186050001 17592186050001] [17592186050003 17592186050004] [17592186050004 17592186050002] [17592186050004 17592186050001] [17592186050002 17592186050004] [17592186050003 17592186050001] [17592186050002 17592186050001] [17592186050004 17592186050004] [17592186050003 17592186050002]}
                (d/q (into '[:find  ?e1 ?e2 :where]
                           [['?e1 :married? '?a1]
                            ['?e2 :married? '?a2]
                            ['(>= ?a1 ?a2)]])
                     db)))
        (are [attr] (=  #{[17592186050003 17592186050002 17592186050001] [17592186050004 17592186050002 17592186050001] [17592186050004 17592186050003 17592186050001] [17592186050004 17592186050003 17592186050002] [17592186050001 17592186050001 17592186050001] [17592186050002 17592186050001 17592186050001] [17592186050002 17592186050002 17592186050001] [17592186050002 17592186050002 17592186050002]
                          [17592186050003 17592186050001 17592186050001] [17592186050003 17592186050002 17592186050002] [17592186050003 17592186050003 17592186050001] [17592186050003 17592186050003 17592186050002] [17592186050003 17592186050003 17592186050003] [17592186050003 17592186050003 17592186050004] [17592186050003 17592186050004 17592186050001] [17592186050003 17592186050004 17592186050002]
                          [17592186050003 17592186050004 17592186050003] [17592186050003 17592186050004 17592186050004] [17592186050004 17592186050001 17592186050001] [17592186050004 17592186050002 17592186050002] [17592186050004 17592186050003 17592186050003] [17592186050004 17592186050003 17592186050004] [17592186050004 17592186050004 17592186050001] [17592186050004 17592186050004 17592186050002]
                          [17592186050004 17592186050004 17592186050003] [17592186050004 17592186050004 17592186050004]}
                        (d/q (into '[:find  ?e1 ?e2 ?e3 :where]
                                   [['?e1 attr '?a1]
                                    ['?e2 attr '?a2]
                                    ['?e3 attr '?a3]
                                    ['(>= ?a1 ?a2 ?a3)]])
                             db))
          :uuid :birthday :symbol :name :age :group :collegues)
        (is (=  #{[17592186050002 17592186050004 17592186050004] [17592186050002 17592186050003 17592186050001] [17592186050002 17592186050004 17592186050001] [17592186050003 17592186050002 17592186050004] [17592186050004 17592186050004 17592186050002] [17592186050003 17592186050004 17592186050001] [17592186050002 17592186050004 17592186050002] [17592186050002 17592186050002 17592186050004]
                  [17592186050003 17592186050001 17592186050001] [17592186050004 17592186050003 17592186050002] [17592186050003 17592186050004 17592186050003] [17592186050004 17592186050004 17592186050003] [17592186050004 17592186050002 17592186050004] [17592186050003 17592186050004 17592186050002] [17592186050002 17592186050003 17592186050002] [17592186050004 17592186050004 17592186050001]
                  [17592186050001 17592186050001 17592186050001] [17592186050002 17592186050002 17592186050002] [17592186050003 17592186050002 17592186050002] [17592186050003 17592186050003 17592186050003] [17592186050003 17592186050002 17592186050003] [17592186050004 17592186050002 17592186050001] [17592186050002 17592186050002 17592186050001] [17592186050004 17592186050003 17592186050001]
                  [17592186050002 17592186050003 17592186050004] [17592186050004 17592186050003 17592186050004] [17592186050002 17592186050002 17592186050003] [17592186050003 17592186050003 17592186050001] [17592186050004 17592186050003 17592186050003] [17592186050004 17592186050004 17592186050004] [17592186050002 17592186050001 17592186050001] [17592186050004 17592186050001 17592186050001]
                  [17592186050002 17592186050003 17592186050003] [17592186050003 17592186050004 17592186050004] [17592186050003 17592186050002 17592186050001] [17592186050002 17592186050004 17592186050003] [17592186050003 17592186050003 17592186050004] [17592186050004 17592186050002 17592186050002] [17592186050004 17592186050002 17592186050003] [17592186050003 17592186050003 17592186050002]}
                (d/q (into '[:find  ?e1 ?e2 ?e3 :where]
                           [['?e1 :married? '?a1]
                            ['?e2 :married? '?a2]
                            ['?e3 :married? '?a3]
                            ['(>= ?a1 ?a2 ?a3)]])
                     db)))))))

(deftest test-var-vs-var-predicate-not-pushed-into-index
  ;; A range/equality predicate over TWO variables is not an index bound. The
  ;; pushdown analysis used to treat an already-bound variable as a constant and
  ;; hand the SYMBOL to the index: an AVET slice from '?y to '?y matches nothing,
  ;; and a range operator casts it to Number and throws.
  ;;
  ;; Nothing is lost by declining — one-off scalar inputs are const-folded and
  ;; value-free prepared scalar inputs carry explicit root-input provenance. A
  ;; variable that survives without that provenance holds a different value per
  ;; row, which is exactly what one index bound cannot express.
  (let [db (d/db-with (db/empty-db {:e {:db/valueType :db.type/ref
                                        :db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050100 :e [17592186050101]}
                       {:db/id 17592186050101 :e [17592186050102]}
                       {:db/id 17592186050102 :e [17592186050102]}])]   ;; only 102 links to itself
    (testing "= against a collection-bound :in var"
      (is (= #{[17592186050100] [17592186050101] [17592186050102]}
             (d/q '[:find ?x :in $ [?y ...] :where [?x :e ?v] [(= ?y ?v)]]
                  db [17592186050101 17592186050102]))))

    (testing "a var/var predicate inside a negation still constrains"
      ;; 102 is excluded because it DOES have a self-edge
      (is (= #{[17592186050100] [17592186050101]}
             (d/q '[:find ?a :where [?a :e _] (not-join [?a] [?a :e ?b] [(= ?a ?b)])] db))))

    (testing "a var/var predicate inside a disjunction still matches"
      (is (= #{[17592186050102]}
             (d/q '[:find ?a :where [?a :e _]
                    (or-join [?a] (and [?a :e ?b] [(= ?a ?b)]))] db))))

    (testing "a RANGE predicate over two vars inside a negation does not throw"
      ;; used to be: ClassCastException, Symbol cannot be cast to Number
      (is (= #{[17592186050102]}
             (d/q '[:find ?a :where [?a :e _] (not-join [?a] [?a :e ?b] [(> ?b ?a)])] db))))

    (testing "the same predicate at top level was always correct"
      (is (= #{[17592186050102]} (d/q '[:find ?a :where [?a :e ?b] [(= ?a ?b)]] db)))))

  (testing "a scalar :in var is const-folded, so its pushdown is preserved"
    (let [db (d/db-with (db/empty-db {:salary {:db/index true}})
                        (vec (for [i (range 1 50)] {:db/id (+ 17592186050000 i) :salary (* i 100)})))]
      (is (= (d/q '[:find ?e :where [?e :salary ?s] [(> ?s 2000)]] db)
             (d/q '[:find ?e :in $ ?min :where [?e :salary ?s] [(> ?s ?min)]] db 2000)))
      #?(:clj
         (is (re-find #"(?i)pushdown|from-v|>="
                      (str (d/explain '[:find ?e :in $ ?min
                                        :where [?e :salary ?s] [(> ?s ?min)]] db 2000)))
             "scalar :in predicate must still reach the index")))))

#?(:clj
   (defn shout [s] (clojure.string/upper-case s)))

#?(:clj
   (deftest test-safe-function-resolution
     (let [db (-> (db/empty-db)
                  (d/db-with [{:db/id 17592186050001 :name "ivan" :age 15}
                              {:db/id 17592186050002 :name "petr" :age 22}]))
           unknown? (fn [q & inputs]
                      (try (apply d/q q db inputs) false
                           (catch ExceptionInfo e
                             (and (= :query/where (:error (ex-data e)))
                                  (boolean (re-find #"Unknown (function|predicate)" (ex-message e)))))))]
       (binding [qr/*symbol-resolver* qr/safe-symbol-resolver]
         (testing "under the safe resolver the curated core functions and clojure.string resolve"
           (is (= #{["IVAN"] ["PETR"]}
                  (d/q '[:find ?u :where [_ :name ?n] [(clojure.string/upper-case ?n) ?u]] db)))
           (is (= #{[16] [23]}
                  (d/q '[:find ?a1 :where [_ :age ?a] [(clojure.core/inc ?a) ?a1]] db)))
           (is (= #{["petr"]}
                  (d/q '[:find ?n :where [?e :name ?n] [?e :age ?a] [(even? ?a)]] db)))
           (is (= #{["ivan"]}
                  (d/q '[:find ?n :where [?e :name ?n] [(re-find #"^i" ?n)]] db))))
         (testing "evaluation, I/O and namespace access are refused"
           (is (unknown? '[:find ?x :where [(load-string "(+ 1 2)") ?x]]))
           (is (unknown? '[:find ?x :where [(clojure.core/load-string "(+ 1 2)") ?x]]))
           (is (unknown? '[:find ?x :where [(slurp "/etc/hostname") ?x]]))
           (is (unknown? '[:find ?x :where [(requiring-resolve (quote clojure.core/inc)) ?x]]))
           (is (unknown? '[:find ?x :where [(eval 1) ?x]]))
           (is (unknown? '[:find ?x :where [(read-string "1") ?x]]))
           (is (unknown? '[:find ?x :where [(deref 1) ?x]])))
         (testing "vars are not loaded by name, and methods are not called by reflection"
           (is (unknown? '[:find ?x :where [_ :name ?n] [(datahike.test.query-fns-test/shout ?n) ?x]]))
           (is (unknown? '[:find ?x :where [_ :name ?n] [(.getBytes ?n) ?x]]))
           (is (unknown? '[:find ?x :where [_ :name ?n] [(.toUpperCase ?n) ?x]])))
         (testing "the database itself is not data a curated function may look into"
           (is (thrown-with-msg? ExceptionInfo #"may not receive a database"
                                 (d/q '[:find ?c . :where [(get $ :config) ?c]] db)))
           (is (not (re-find #":config|:backend|:path" (d/q '[:find ?c . :where [(pr-str $) ?c]] db)))
               "the built-in printer shows a database's identity, not its configuration")
           (is (thrown? ExceptionInfo (d/q '[:find ?c . :where [(apply get $ [:config]) ?c]] db)))
           (is (thrown? ExceptionInfo (d/q '[:find ?c . :where [(apply get [$ :config]) ?c]] db))
               "a literal vector is not substituted, so `$` never reaches the function"))
         (testing "a subquery and a pull are Datahike functions a client may call"
           (is (= #{[2]} (d/q '[:find ?c :where [(datahike.api/q [:find (count ?e) . :where [?e :name _]] $) ?c]] db)))
           (is (= #{[{:name "ivan"}]}
                  (d/q '[:find ?p :where [?e :name "ivan"] [(datahike.api/pull $ [:name] ?e) ?p]] db))))
         (testing "an aggregate is resolved the same way"
           (is (thrown-with-msg? ExceptionInfo #"Unknown aggregate"
                                 (d/q '[:find (datahike.test.query-fns-test/shout ?n) :where [_ :name ?n]] db)))))
       (testing "embedded, every bare clojure.core function still resolves"
         (is (= #{[1] [0]} (d/q '[:find ?b :where [_ :age ?a] [(bit-and ?a 1) ?b]] db)))
         (is (= #{[15] [23]} (d/q '[:find ?b :where [_ :age ?a] [(bit-or ?a 1) ?b]] db))))
       (testing "embedded, the resolver is permissive: vars and methods resolve (after the safe run, since compiled plans are cached per query)"
         (is (= #{["IVAN"] ["PETR"]}
                (d/q '[:find ?x :where [_ :name ?n] [(datahike.test.query-fns-test/shout ?n) ?x]] db)))
         (is (= #{["IVAN"] ["PETR"]}
                (d/q '[:find ?x :where [_ :name ?n] [(.toUpperCase ?n) ?x]] db))))
       (testing "a registered function resolves under the safe resolver too"
         (qr/register-fn! 'app/shout shout)
         (try
           (binding [qr/*symbol-resolver* qr/safe-symbol-resolver]
             (is (= #{["IVAN"] ["PETR"]}
                    (d/q '[:find ?x :where [_ :name ?n] [(app/shout ?n) ?x]] db))))
           (finally (qr/unregister-fn! 'app/shout)))
         (is (thrown-with-msg? ExceptionInfo #"qualified symbol" (qr/register-fn! 'shout shout))))
       (testing "a whole namespace can be registered, optionally under an alias"
         (let [syms (qr/register-ns! 'datahike.test.query-fns-test 'qf)]
           (try
             (is (some #{'datahike.test.query-fns-test/shout 'qf/shout} syms))
             (binding [qr/*symbol-resolver* qr/safe-symbol-resolver]
               (is (= #{["IVAN"] ["PETR"]}
                      (d/q '[:find ?x :where [_ :name ?n] [(qf/shout ?n) ?x]] db))))
             (finally (run! qr/unregister-fn! syms)))))
       (testing "a resolver over the process's own registry"
         (binding [qr/*symbol-resolver* {'app/shout shout}]
           (is (= #{["IVAN"] ["PETR"]}
                  (d/q '[:find ?x :where [_ :name ?n] [(app/shout ?n) ?x]] db)))
           (is (unknown? '[:find ?x :where [(load-string "1") ?x]])))))))

#?(:clj
   (deftest an-outer-deadline-cancels-a-nested-query
     (let [query '{:find [?result]
                   :in [?values]
                   :where [[(datahike.api/q
                             {:find [?x ?y]
                              :in [[?x ...] [?y ...]]
                              :where [[(not= ?x ?y)]]}
                             ?values ?values) ?result]]
                   :timeout 5}
           e (try
               (d/q query (range 10000))
               nil
               (catch ExceptionInfo e e))]
       (is (= :datahike/query-timeout (:type (ex-data e))))
       (is (= 5 (:timeout-ms (ex-data e)))))))

(deftest join-tuples-reads-array-and-vector-tuples
  ;; Relation tuples are arrays in the engine and vectors where a caller
  ;; builds a relation by hand. Both must read the same.
  (let [idxs (to-array [1 0])]
    (is (= [:b :a :y :x]
           (vec (dq/join-tuples (to-array [:a :b]) idxs (to-array [:x :y]) idxs))))
    (is (= [:b :a :y :x]
           (vec (dq/join-tuples [:a :b] idxs [:x :y] idxs))))
    (is (= [:b :a :y :x]
           (vec (dq/join-tuples (to-array [:a :b]) idxs [:x :y] idxs))))))
