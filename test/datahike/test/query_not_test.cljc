(ns datahike.test.query-not-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [are deftest is testing]]
      :clj  [clojure.test :as t :refer        [are deftest is testing]])
   [datahike.api :as d]
   #?(:cljs [datahike.cljs :refer [Throwable]])
   [datahike.db :as db]
   [datahike.query :as dq]
   [datahike.query.resolve :as qr]
   [datahike.query.resource :as resource]
   [datahike.test.core-test]))

(def test-db
  (delay
    (d/db-with (db/empty-db)
               [{:db/id 17592186050001 :name "Ivan" :age 10}
                {:db/id 17592186050002 :name "Ivan" :age 20}
                {:db/id 17592186050003 :name "Oleg" :age 10}
                {:db/id 17592186050004 :name "Oleg" :age 20}
                {:db/id 17592186050005 :name "Ivan" :age 10}
                {:db/id 17592186050006 :name "Ivan" :age 20}])))

(deftest test-not
  (are [q res] (= (set (d/q (into '[:find [?e ...] :where] (quote q)) @test-db))
                  res)
    [[?e :name]
     (not [?e :name "Ivan"])]
    #{17592186050003 17592186050004}

    [[?e :name]
     (not
      [?e :name "Ivan"]
      [?e :age  10])]
    #{17592186050002 17592186050003 17592186050004 17592186050006}

    [[?e :name]
     (not [?e :name "Ivan"])
     (not [?e :age 10])]
    #{17592186050004}

    ;; full exclude
    [[?e :name]
     (not [?e :age])]
    #{}

    ;; not-intersecting rels
    [[?e :name "Ivan"]
     (not [?e :name "Oleg"])]
    #{17592186050001 17592186050002 17592186050005 17592186050006}

    ;; exclude empty set
    [[?e :name]
     (not [?e :name "Ivan"]
          [?e :name "Oleg"])]
    #{17592186050001 17592186050002 17592186050003 17592186050004 17592186050005 17592186050006}

    ;; nested excludes
    [[?e :name]
     (not [?e :name "Ivan"]
          (not [?e :age 10]))]
    #{17592186050001 17592186050003 17592186050004 17592186050005}

    ;; extra binding in not
    [[?e :name ?a]
     (not [?e :age ?f]
          [?e :age 10])]
    #{17592186050002 17592186050004 17592186050006}))

(deftest test-not-join
  (are [q res] (= (d/q (into '[:find ?e ?a :where] (quote q)) @test-db)
                  res)
    [[?e :name]
     [?e :age  ?a]
     (not-join [?e]
               [?e :name "Oleg"]
               [?e :age ?a])]
    #{[17592186050001 10] [17592186050002 20] [17592186050005 10] [17592186050006 20]}

    [[?e :age  ?a]
     [?e :age  10]
     (not-join [?e]
               [?e :name "Oleg"]
               [?e :age  ?a]
               [?e :age  10])]
    #{[17592186050001 10] [17592186050005 10]}))

(deftest test-not-join-in-bound-join-vars
  ;; Regression for #901: a not-join whose join vars include one supplied
  ;; through :in. Scalar :in bindings are constants, not columns of the
  ;; fused wide tuple, so the planner's anti-join post-filter has to take
  ;; their value from the const map — it used to read a missing column and
  ;; throw an NPE.
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050001 :name "Ivan" :age 10}
                       {:db/id 17592186050002 :name "Ivan" :age 20}
                       {:db/id 17592186050003 :name "Oleg" :age 20}
                       {:db/id 17592186050004 :name "Petr" :age 30}])]
    (testing "one :in-bound join var next to a where-bound one"
      (are [age res] (= res
                        (d/q '[:find ?n
                               :in $ ?age
                               :where
                               [?e :name ?n]
                               (not-join [?n ?age]
                                         [?e2 :name ?n]
                                         [?e2 :age ?age])]
                             db age))
        10 #{["Oleg"] ["Petr"]}
        20 #{["Petr"]}
        40 #{["Ivan"] ["Oleg"] ["Petr"]}))

    (testing "several :in-bound join vars"
      (are [name age res] (= res
                             (d/q '[:find ?n
                                    :in $ ?name ?age
                                    :where
                                    [?e :name ?n]
                                    (not-join [?n ?name ?age]
                                              [?e2 :name ?name]
                                              [?e2 :age ?age]
                                              [?e2 :name ?n])]
                                  db name age))
        "Ivan" 10 #{["Oleg"] ["Petr"]}
        "Ivan" 30 #{["Ivan"] ["Oleg"] ["Petr"]}))))

(deftest test-negation-over-only-constants
  ;; When every var a negation mentions is supplied through :in, the fold turns
  ;; its body fully ground and the clause becomes a BOOLEAN over every row.
  ;; Three separate places lost that: the base engine reduced hash-join over
  ;; zero relations (arity exception) when such a negation came first; the
  ;; temporal fused scan emitted nothing for a column-less group, so the
  ;; negation could not tell "exists" from "doesn't" under as-of/history; and
  ;; not-join limited the negation to its join vars, which discarded a
  ;; column-less relation entirely and left the clause constraining nothing.
  (let [db (d/db-with (db/empty-db {:tag {:db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050100 :name "alice" :nick "al" :tag [:red]}
                       {:db/id 17592186050101 :name "bob" :tag [:blue]}])]
    (testing "negation first, all vars from :in"
      (are [eid res] (= res (d/q '[:find ?e ?n
                                   :in $ ?e
                                   :where (not [?e :tag :red]) [?e :name ?n]]
                                 db eid))
        17592186050100 #{}
        17592186050101 #{[17592186050101 "bob"]}))

    (testing "not-join whose join var is a constant"
      (are [eid res] (= res (d/q '[:find ?n
                                   :in $ ?e
                                   :where [?e :name ?n] (not-join [?e] [?e :nick _])]
                                 db eid))
        17592186050100 #{}
        17592186050101 #{["bob"]}))

    (testing "with an aggregate in :find"
      (is (= [] (d/q '[:find ?n (count ?e)
                       :in $ ?e
                       :where [?e :name ?n] (not-join [?e] [?e :nick _])]
                     db 17592186050100)))
      (is (= [["bob" 1]]
             (d/q '[:find ?n (count ?e)
                    :in $ ?e
                    :where [?e :name ?n] (not-join [?e] [?e :nick _])]
                  db 17592186050101))))))

;; The as-of / history side of this lives in query-planner-temporal-test, which
;; has the history-enabled connection fixtures.

(deftest test-not-value-var-bound-outside
  ;; A single-pattern `not` folds into an entity group as an anti-merge, which
  ;; drops everything but the entity: `(not [?e :tag ?t])` becomes "?e has no
  ;; :tag datom". That is the clause's meaning only while ?t is LOCAL to the
  ;; negation. Bind ?t outside and the clause means "?e has no :tag valued ?t"
  ;; — a per-binding test the anti-merge cannot express. It also contributes
  ;; no column for ?t, so the group advertised one it never wrote and the
  ;; all-nil column annihilated the join against the outer binding: every
  ;; shape below returned #{}.
  (let [db (d/db-with (db/empty-db {:tag {:db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :name "a" :tag [:red :green]}
                       {:db/id 17592186050002 :name "b" :tag [:blue]}
                       {:db/id 17592186050003 :name "c"}])]
    (testing "value var bound by :in"
      (are [binding-form arg res]
           (= res (d/q {:query {:find '[?e]
                                :in ['$ binding-form]
                                :where '[[?e :name _] (not [?e :tag ?T])]}
                        :args [db arg]}))
        '[?T ...] [:red]   #{[17592186050002] [17592186050003]}
        '[?T ?U]  [:red :x] #{[17592186050002] [17592186050003]}
        '?T       :red      #{[17592186050002] [17592186050003]}))

    (testing "value var bound by another clause"
      (is (= #{[17592186050001 :blue] [17592186050002 :red] [17592186050002 :green] [17592186050003 :red] [17592186050003 :green] [17592186050003 :blue]}
             (d/q '[:find ?e ?T
                    :where [?x :tag ?T] [?e :name _] (not [?e :tag ?T])]
                  db))))

    (testing "value var bound by a function"
      (is (= #{[17592186050002] [17592186050003]}
             (d/q '[:find ?e
                    :where [(ground :red) ?T] [?e :name _] (not [?e :tag ?T])]
                  db))))

    (testing "value var supplied as a rule argument"
      (is (= #{[17592186050002] [17592186050003]}
             (d/q '[:find ?e :in $ % :where (untagged ?e :red)]
                  db '[[(untagged ?e ?t) [?e :name _] (not [?e :tag ?t])]]))))

    (testing "a genuinely local value var still folds to the anti-merge"
      (is (= #{[17592186050003]}
             (d/q '[:find ?e :where [?e :name _] (not [?e :tag ?t])] db))
          "means: ?e has no :tag at all")
      (is (= #{[17592186050002] [17592186050003]}
             (d/q '[:find ?e :where [?e :name _] (not [?e :tag :red])] db))))))

(deftest test-not-in-bound-var-only
  ;; A plain `not` whose only bound var is a scalar :in binding. The planner
  ;; folds const VALUES into clause bodies, and `not` — unlike `not-join` —
  ;; has no declared var vector to keep the var alive, so by planning time
  ;; the clause read as a negation with nothing bound and was rejected. The
  ;; binding check now runs before the fold, on the clauses as written.
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050001 :name "Ivan" :age 10}
                       {:db/id 17592186050002 :name "Oleg" :age 20}])]
    (testing "the negation's body has a solution — the gate empties the result"
      (is (= #{}
             (d/q '[:find ?n
                    :in $ ?age
                    :where [?e :name ?n] (not [?e2 :age ?age])]
                  db 10))))

    (testing "the negation's body has no solution — the gate is a no-op"
      (is (= #{["Ivan"] ["Oleg"]}
             (d/q '[:find ?n
                    :in $ ?age
                    :where [?e :name ?n] (not [?e2 :age ?age])]
                  db 99))))))

(deftest test-not-predicate-over-outer-var
  ;; #938: a plain `not` whose body compares a local var with one bound
  ;; outside it. The planner planned the body as if every var the query
  ;; mentions were bound, the local ?v included, so the predicate ran before
  ;; the scan that binds ?v, the body came out empty, and the negation
  ;; excluded nothing.
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050001 :x/val 10 :x/lim 10}
                       {:db/id 17592186050002 :x/val 50 :x/lim 10}
                       {:db/id 17592186050003 :x/lim 10}])
        answer (fn [planner? query args]
                 (binding [dq/*disable-planner* (not planner?)
                           dq/*query-result-cache?* false]
                   (set (apply d/q query db args))))]
    (are [query args res]
         (= {:planner res :base res}
            {:planner (answer true query args) :base (answer false query args)})
      '[:find ?e :where [?e :x/lim ?l] (not [?e :x/val ?v] [(= ?v ?l)])]
      [] #{[17592186050002] [17592186050003]}

      '[:find ?e :where [?e :x/lim ?l] (not [?e :x/val ?v] [(> ?v ?l)])]
      [] #{[17592186050001] [17592186050003]}

      '[:find ?e :in $ ?l :where [?e :x/lim _] (not [?e :x/val ?v] [(= ?v ?l)])]
      [50] #{[17592186050001] [17592186050003]}

      '[:find ?e ?l :in $ [?l ...] :where [?e :x/lim _] (not [?e :x/val ?v] [(= ?v ?l)])]
      [[10 50]] #{[17592186050002 10] [17592186050003 10] [17592186050001 50] [17592186050003 50]}

      '[:find ?e :where [?e :x/lim ?l0] [(* 5 ?l0) ?l] (not [?e :x/val ?v] [(= ?v ?l)])]
      [] #{[17592186050001] [17592186050003]}

      '[:find ?e :where [?e :x/lim ?l] (not [?e :x/val ?v] [(- ?v ?l) ?d] [(zero? ?d)])]
      [] #{[17592186050002] [17592186050003]}

      '[:find ?e :where [?e :x/lim ?l] (not [?e :x/val ?v] (not [(= ?v ?l)]))]
      [] #{[17592186050001] [17592186050003]}

      '[:find ?e :where [?e :x/lim ?l] (not [?e :x/val ?v] [(= ?v ?l)]) (not [?e :x/val ?v] [(> ?v 40)])]
      [] #{[17592186050003]}

      '[:find ?e :where [?e :x/lim ?l] (or-join [?e ?l] (and [?e :x/lim ?l] (not [?e :x/val ?v] [(= ?v ?l)])))]
      [] #{[17592186050002] [17592186050003]}

      '[:find ?e :in $ % :where [?e :x/lim ?l] (ok ?e ?l)]
      ['[[(ok ?e ?l) (not [?e :x/val ?v] [(= ?v ?l)])]]] #{[17592186050002] [17592186050003]}

      '[:find ?e :in $ :where [?e :x/lim ?l] ($ not [?e :x/val ?v] [(= ?v ?l)])]
      [] #{[17592186050002] [17592186050003]}

      ;; a source-prefixed or/or-join planned its branches with every query
      ;; var bound, so a `not` inside one inherited ?v as bound
      '[:find ?e :where [?e :x/lim ?l] ($ or-join [?e ?l] (and [?e :x/lim _] (not [?e :x/val ?v] [(= ?v ?l)])))]
      [] #{[17592186050002] [17592186050003]}

      '[:find ?e :where [?e :x/lim ?l] ($ or (and [?e :x/lim ?l] (not [?e :x/val ?v] [(= ?v ?l)])))]
      [] #{[17592186050002] [17592186050003]}

      '[:find ?e :where [?e :x/lim _] ($ or-join [?e] (and [?e :x/lim ?l] (not [?e :x/val ?v] [(= ?v ?l)])))]
      [] #{[17592186050002] [17592186050003]})))

(deftest test-not-join-join-var-not-bound-by-body
  ;; The fused anti-join runs the negation's sub-plan with NO outer bindings,
  ;; so the sub-plan has to bind every join var itself. Here it only READS
  ;; ?a, in a body predicate: the sub-plan came back empty, the anti-join
  ;; excluded nothing, and the query silently returned every row. Such plans
  ;; belong to the Relation engine, which threads the outer context in.
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050001 :name "a" :age 10 :color "red"}
                       {:db/id 17592186050002 :name "b" :age 20 :color "blue"}
                       {:db/id 17592186050003 :name "c" :age 10 :color "red"}
                       {:db/id 17592186050004 :name "d" :age 30}])]
    (testing "join var used only by a body predicate"
      (is (= #{["d" 30]}
             (d/q '[:find ?n ?a
                    :where
                    [?e :name ?n] [?e :age ?a]
                    (not-join [?e ?a]
                              [?e :color ?c]
                              [(< ?a 25)])]
                  db))))

    (testing "join var used only as a body function argument"
      (is (= #{["d" 30]}
             (d/q '[:find ?n ?a
                    :where
                    [?e :name ?n] [?e :age ?a]
                    (not-join [?e ?a]
                              [?e :color ?c]
                              [(str ?a) ?s])]
                  db))))))

(deftest test-not-join-disconnected-gate
  ;; A not-join whose declared vars all come from :in shares no free var
  ;; with the rest of the query, which makes it a global gate: its body
  ;; either has a solution — and the whole result is empty — or it has
  ;; none and the clause is a no-op. The planner used to treat it as its
  ;; own Cartesian component, hand the resulting sub-query a :find var
  ;; only the negation mentions, and raise "Query for unknown vars".
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050001 :name "Ivan" :age 10}
                       {:db/id 17592186050002 :name "Oleg" :age 20}])]
    (testing "gate with a solution empties the result"
      (is (= #{}
             (d/q '[:find ?n
                    :in $ ?age
                    :where
                    [?e :name ?n]
                    (not-join [?age] [?e2 :age ?age])]
                  db 10))))

    (testing "gate without a solution is a no-op"
      (is (= #{["Ivan"] ["Oleg"]}
             (d/q '[:find ?n
                    :in $ ?age
                    :where
                    [?e :name ?n]
                    (not-join [?age] [?e2 :age ?age])]
                  db 99))))

    (testing "genuinely disjoint patterns still split and Cartesian-merge"
      (is (= #{["Ivan" 10] ["Ivan" 20] ["Oleg" 10] ["Oleg" 20]}
             (d/q '[:find ?n ?a
                    :where
                    [?e :name ?n]
                    [?x :age ?a]]
                  db))))))

(deftest test-default-source
  (let [db1 (d/db-with (db/empty-db)
                       [[:db/add 17592186050001 :name "Ivan"]
                        [:db/add 17592186050002 :name "Oleg"]])
        db2 (d/db-with (db/empty-db)
                       [[:db/add 17592186050001 :age 10]
                        [:db/add 17592186050002 :age 20]])]
    (are [q res] (= (set (d/q (into '[:find [?e ...]
                                      :in   $ $2
                                      :where]
                                    (quote q))
                              db1 db2))
                    res)
      ;; NOT inherits default source
      [[?e :name]
       (not [?e :name "Ivan"])]
      #{17592186050002}

      ;; NOT can reference any source
      [[?e :name]
       (not [$2 ?e :age 10])]
      #{17592186050002}

      ;; NOT can change default source
      [[?e :name]
       ($2 not [?e :age 10])]
      #{17592186050002}

      ;; even with another default source, it can reference any other source explicitly
      [[?e :name]
       ($2 not [$ ?e :name "Ivan"])]
      #{17592186050002}

      ;; nested NOT keeps the default source
      [[?e :name]
       ($2 not (not [?e :age 10]))]
      #{17592186050001}

      ;; can override nested NOT source
      [[?e :name]
       ($2 not ($ not [?e :name "Ivan"]))]
      #{17592186050001})))

(deftest test-impl-edge-cases
  (are [q res] (= (d/q (quote q) @test-db)
                  res)
    ;; const \ empty
    [:find ?e
     :where [?e :name "Oleg"]
     [?e :age  10]
     (not [?e :age 20])]
    #{[17592186050003]}

    ;; const \ const
    [:find ?e
     :where [?e :name "Oleg"]
     [?e :age  10]
     (not [?e :age 10])]
    #{}

    ;; rel \ const
    [:find ?e
     :where [?e :name "Oleg"]
     (not [?e :age 10])]
    #{[17592186050004]}

    ;; 2 rels \ 2 rels
    [:find ?e ?e2
     :where [?e  :name "Ivan"]
     [?e2 :name "Ivan"]
     (not [?e :age 10]
          [?e2 :age 20])]
    #{[17592186050002 17592186050001] [17592186050006 17592186050005] [17592186050001 17592186050001] [17592186050002 17592186050002] [17592186050005 17592186050005] [17592186050006 17592186050006] [17592186050002 17592186050005] [17592186050001 17592186050005] [17592186050002 17592186050006] [17592186050006 17592186050001] [17592186050005 17592186050001] [17592186050006 17592186050002]}

    ;; 2 rels \ rel + const
    [:find ?e ?e2
     :where [?e  :name "Ivan"]
     [?e2 :name "Oleg"]
     (not [?e :age 10]
          [?e2 :age 20])]
    #{[17592186050002 17592186050003] [17592186050001 17592186050003] [17592186050002 17592186050004] [17592186050006 17592186050003] [17592186050005 17592186050003] [17592186050006 17592186050004]}

    ;; 2 rels \ 2 consts
    [:find ?e ?e2
     :where [?e  :name "Oleg"]
     [?e2 :name "Oleg"]
     (not [?e :age 10]
          [?e2 :age 20])]
    #{[17592186050004 17592186050003] [17592186050003 17592186050003] [17592186050004 17592186050004]}))

(deftest test-not-local-var-repeated
  ;; A variable that occurs only inside a `not` and twice in one clause there.
  ;; Restating the repetition turned the `not` into a `not-join` over every
  ;; variable of its body, the local one included, so it demanded a binding
  ;; from outside that nothing could give: "Cannot resolve any more clauses",
  ;; or wrong rows from a `not` inside it.
  (let [db (d/db-with (db/empty-db)
                      (map-indexed (fn [i [from to]] {:db/id (+ 17592186050001 i) :from from :to to})
                                   [[17592186050001 17592186050001] [17592186050001 17592186050002] [17592186050002 17592186050003] [17592186050003 17592186050001] [17592186050004 17592186050005]]))
        rules '[[(edge ?a ?b) [?e :from ?a] [?e :to ?b]]]
        answer (fn [planner? where]
                 (binding [dq/*disable-planner* (not planner?)
                           dq/*query-result-cache?* false]
                   (d/q {:find '[?a ?b] :in '[$ %] :where where} db rules)))]
    (are [where res] (= {:planner res :base res}
                        {:planner (answer true where) :base (answer false where)})
      ;; ?k is local: drop the edges from a node that leads to a loop
      '[(edge ?a ?b) (not (edge ?a ?k) (edge ?k ?k))]
      #{[17592186050002 17592186050003] [17592186050004 17592186050005]}

      ;; the same with the variable repeated in a pattern
      '[(edge ?a ?b) (not (edge ?a ?k) [?k :from ?k])]
      #{[17592186050002 17592186050003] [17592186050004 17592186050005]}

      ;; the repeated variable comes from outside, the local one does not repeat
      '[(edge ?a ?b) (not (edge ?a ?a) (edge ?k ?a))]
      #{[17592186050002 17592186050003] [17592186050003 17592186050001] [17592186050004 17592186050005]}

      ;; the local variable is in a `not` inside the `not`
      '[(edge ?a ?b) (not (edge ?a ?a) (not (edge ?k ?a) [(< ?a ?k)]))]
      #{[17592186050001 17592186050001] [17592186050001 17592186050002] [17592186050002 17592186050003] [17592186050003 17592186050001] [17592186050004 17592186050005]}

      '[(edge ?a ?b) (not (edge ?b ?b) (not (edge ?k ?b) [(< ?k ?b)]))]
      #{[17592186050001 17592186050002] [17592186050002 17592186050003] [17592186050004 17592186050005]})

    (testing "a `not` that shares no variable with the query is still refused"
      (doseq [planner? [true false]]
        (is (thrown-with-msg? Throwable #"Cannot resolve any more clauses|Insufficient bindings"
                              (answer planner? '[(edge ?a ?b) (not (edge ?k ?k))])))))))

(deftest test-not-before-a-clause-that-binds-its-variable
  ;; `?q` is not local to the `not` here, because another clause of the same
  ;; conjunction binds it. The relational engine ran the `not` before that
  ;; clause and treated `?q` as local.
  (let [db (d/db-with (db/empty-db)
                      (map-indexed (fn [i [from to]] {:db/id (+ 17592186050001 i) :from from :to to})
                                   [[4 3] [3 1] [1 2] [2 9] [2 3]]))
        rules '[[(edge ?a ?b) [?e :from ?a] [?e :to ?b]]
                [(late ?a) (edge ?k ?a) (not (edge ?a ?m)) [(inc ?k) ?m]]
                [(later ?a) (edge ?k ?a) (not (edge ?a ?q) (edge ?q ?a)) (edge ?a ?q)]]
        q (fn [disable? where]
            (binding [dq/*disable-planner* disable?
                      dq/*query-result-cache?* false]
              (set (d/q {:find '[[?a ...]] :in '[$ %] :where where} db rules))))]
    (are [where res] (= {:planner res :base res}
                        {:planner (q false where) :base (q true where)})
      '[(edge ?k ?a) (not [?e :from ?a] [?e :to ?q]) [(inc ?a) ?m] [(inc ?m) ?q]]
      #{1 2 3 9}

      '[($ not [?e :from ?a] [?e :to ?q]) (edge ?k ?a) [(inc ?a) ?m] [(inc ?m) ?q]]
      #{1 2 3 9}

      '[(edge ?k ?a) (not (edge ?a ?q)) (or-join [?a ?q] (edge ?a ?q) (edge ?q ?a))]
      #{1 2 3 9}

      ;; the variable is inside a second `not`
      '[(edge ?k ?a) (not (edge ?a ?x) (not (edge ?x ?y))) (edge ?a ?y)]
      #{}

      ;; with a repeated variable (#1309)
      '[(edge ?k ?a) (not (edge ?a ?q) (edge ?q ?q)) (edge ?a ?q)]
      #{1 2 3}

      ;; in a rule, where the clause that binds it comes in a later step
      '[(late ?a)] #{1 2 3 9}
      '[(later ?a)] #{1 2 3}

      ;; nothing else binds it, or only locally: it stays local
      '[(edge ?k ?a) (not (edge ?a ?q))]
      #{9}
      '[(edge ?k ?a) (not (edge ?a ?q)) (or-join [?a] (edge ?a ?q))]
      #{})))

(deftest test-insufficient-bindings
  ;; Both engines now accept NOT before its binder — the legacy engine's
  ;; iterative resolver defers an unresolvable NOT and retries it after
  ;; binders fire (datahike/tools.cljc:resolve-clauses), matching the
  ;; compiled engine's plan-time topological reordering. Previously the
  ;; legacy engine raised "Insufficient bindings" eagerly.
  (testing "reorderable NOT — both engines handle correctly"
    (is (= #{[17592186050003] [17592186050004]}
           (d/q '[:find ?e :where (not [?e :name "Ivan"]) [?e :name]] @test-db))))
  (testing "NOT-JOIN with inner vars bound within body"
    (is (= #{[17592186050001] [17592186050003] [17592186050005]}
           (d/q '[:find ?e :where [?e :name]
                  (not-join [?e] (not [17592186050001 :age ?a]) [?e :age ?a])]
                @test-db))))

  ;; Truly unbound vars must still error — the iterative resolver gives
  ;; up after a fixed-point pass with no progress, raising
  ;; "Cannot resolve any more clauses" with the failed-clauses list.
  (testing "truly unbound vars throw"
    (is (thrown-with-msg? Throwable #"Cannot resolve any more clauses|Insufficient bindings"
                          (d/q '[:find ?e :where [?e :name] (not [?a :name "Ivan"])]
                               @test-db)))))

(deftest test-deferred-clause-binding
  ;; Regression test for a planner gap: clauses that gate on bound vars
  ;; (predicates, NOT, NOT-JOIN, OR-JOIN-with-required-vars) used to
  ;; raise "Insufficient bindings" on the first pass instead of deferring
  ;; like bind-by-fn does. When their inputs traced back to a deferred
  ;; binder (e.g. a get-else whose entity var was itself bound by a
  ;; later pattern), the eager raise masked perfectly resolvable queries.
  ;;
  ;; The user-facing repro lives in pgwire-datahike: a SQL `WHERE
  ;; format_type(a.atttypid, a.atttypmod) NOT IN (…)` translated to:
  ;;   [?e :pg_attribute/db-row-exists true]      ; row marker — last
  ;;   [(get-else $ ?e :…/atttypid :__null__) ?a] ; deferred until ?e bound
  ;;   [(get-else $ ?e :…/atttypmod :__null__) ?b]
  ;;   [(?fmt ?a ?b) ?v1]                          ; deferred until ?a ?b bound
  ;;   (not [(contains? #{…} ?v1)])               ; deferred until ?v1 bound
  ;; Old planner: raised on the (not …) before the chain could fire.
  ;; New: each clause defers, the resolver iterates, all clauses resolve.
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050001 :name "Ivan"}
                       {:db/id 17592186050002 :name "Oleg"}
                       {:db/id 17592186050003 :name "Ivan"}])]
    (testing "predicate before its binder defers"
      (is (= #{[17592186050001] [17592186050003]}
             (d/q '[:find ?e
                    :where [(= ?n "Ivan")]
                    [?e :name ?n]]
                  db))))

    (testing "NOT before its binder defers"
      (is (= #{[17592186050002]}
             (d/q '[:find ?e
                    :where (not [?e :name "Ivan"])
                    [?e :name]]
                  db))))

    (testing "fn-call deferred chain feeding (not [pred])"
      ;; ?upper resolves only after both the binder and the deferred
      ;; fn-call run; the NOT clause must wait through the cascade.
      ;; Tests both engines:
      ;;  - Legacy: iterative resolver retries the deferred clauses.
      ;;  - New planner: relies on lower.cljc's NOT validation reading
      ;;    :function ops' :binding (was :bind-vars — wrong key, never set).
      (is (= #{[17592186050002]}
             (d/q '[:find ?e
                    :in $ ?up
                    :where (not [(contains? #{"IVAN"} ?upper)])
                    [(?up ?n) ?upper]
                    [?e :name ?n]]
                  db (fn [^String s] (.toUpperCase s))))))))

;; A negation whose body has NO solution excludes nothing. NOT-JOIN has to
;; decide that on the FULL body, before projecting to the join vars: the empty
;; relation that makes the body unsolvable is usually one the join vars do not
;; reach -- a scan over an unrelated entity -- and `limit-context` drops every
;; relation without a join-var column. With it gone the body looked satisfiable
;; and the clause excluded EVERY row.
;;
;; The base engine has guarded this since `(not-join [?g] [?g :name "a"] [999
;; :city ?c])`; the planner grew its own NOT-JOIN executors and did not. It
;; showed up where the body is a cross product by construction: lowering a SQL
;; outer join whose ON condition is not an equality (pg-datahike) asks "is there
;; ANY row of the right table satisfying the condition", a body that mentions
;; the left row only through the join var.
(defn- not-join-unsat-db []
  (d/db-with (db/empty-db)
             [{:db/id 17592186050001 :name "Ivan"}
              {:db/id 17592186050002 :name "Oleg"}
              {:db/id 17592186050003 :city "Kyiv"}]))

(deftest test-not-join-unsatisfiable-body
  (let [db (not-join-unsat-db)
        answer (fn [query planner?]
                 (binding [dq/*disable-planner* (not planner?)
                           dq/*query-result-cache?* false]
                   (set (d/q query db))))
        both (fn [query] {:planner (answer query true) :base (answer query false)})]

    (testing "an unsatisfiable body excludes nothing, nested in an or-join"
      (is (= {:planner #{[17592186050001] [17592186050002]} :base #{[17592186050001] [17592186050002]}}
             (both '[:find ?e
                     :where [?e :name]
                     (or-join [?e]
                              (not-join [?e] [?e :name] [?o :city "nowhere"]))]))))

    (testing "a satisfiable body still excludes, nested in an or-join"
      (is (= {:planner #{} :base #{}}
             (both '[:find ?e
                     :where [?e :name]
                     (or-join [?e]
                              (not-join [?e] [?e :name] [?o :city "Kyiv"]))]))))

    (testing "an unsatisfiable body excludes nothing at the top level"
      (is (= {:planner #{[17592186050001] [17592186050002]} :base #{[17592186050001] [17592186050002]}}
             (both '[:find ?e
                     :where [?e :name]
                     (not-join [?e] [?e :name] [?o :city "nowhere"])]))))

    (testing "a join var bound by a function rather than a pattern"
      (is (= {:planner #{[17592186050001 false] [17592186050002 false]} :base #{[17592186050001 false] [17592186050002 false]}}
             (both '[:find ?e ?m
                     :where [?e :name]
                     [(ground false) ?m]
                     (not-join [?e ?m]
                               [(= ?m false)]
                               [?e :name]
                               [?o :city "nowhere"])]))))

    (testing "the same, with a body that does have a solution"
      (is (= {:planner #{} :base #{}}
             (both '[:find ?e ?m
                     :where [?e :name]
                     [(ground false) ?m]
                     (not-join [?e ?m]
                               [(= ?m false)]
                               [?e :name]
                               [?o :city "Kyiv"])]))))))

#?(:clj
   (deftest numeric-not-join-uses-clojure-equality
     (let [db (d/db-with (db/empty-db)
                         (mapv #(hash-map :number % :label (str %)) (range 150)))
           scalar '[:find ?n :in $ $rows :where [$rows ?n ?label]
                    (not-join [?n] [_ :number ?n])]
           composite '[:find ?n :in $ $rows :where [$rows ?n ?label]
                       (not-join [?n ?label] [?e :number ?n] [?e :label ?label])]]
       (binding [dq/*query-result-cache?* false]
         (doseq [box [int long bigint]
                 query [scalar composite]]
           (let [rows [[(box 23) "23"] [(box 151) "151"]]
                 expected #{[151]}]
             (is (= expected (binding [dq/*disable-planner* true] (d/q query db rows))))
             (is (= expected (binding [dq/*disable-planner* false] (d/q query db rows))))))))))

;; #1273: a `not` inside a rule joined EVERY relation of the calling context,
;; not just the ones that bind its variables. A relation the `not` has nothing
;; to do with (here `stored`, from a rule whose body is a `ground`) was
;; multiplied into the rule's own rows. The rule's result then carried each
;; row once per row of the unrelated relation, and the next joins multiplied
;; those copies again, until the query ran out of memory.

(def ^:private not-in-rule-rules
  '[[(current ?s) [?s :stmt/id] (not [?s :stmt/rank :deprecated])]
    [(claim ?s ?p ?a ?b) [?s :stmt/pred ?p] [?s :stmt/subj ?a] [?s :stmt/obj-item ?b] (current ?s)]
    [(label ?i ?text) [?t :term/item ?i] [?t :term/text ?text]]
    [(group ?p ?name) [?g :stmt/pred :group-member] [?g :stmt/obj-kw ?p] [?g :stmt/subj ?f] (current ?g)
     [?t :term/item ?f] [?t :term/text ?name]]
    [(stored ?a ?row) [(ground [[1 0] [2 1] [3 2] [4 3] [5 4] [6 5] [7 6] [8 7] [9 8] [10 9]
                                [11 10] [12 11] [13 12] [14 13] [15 14] [16 15] [17 16] [18 17] [19 18] [20 19]
                                [21 20] [22 21] [23 22] [24 23] [25 24] [26 25] [27 26] [28 27] [29 28] [30 29]])
                       [[?a ?row]]]]])

(def ^:private not-in-rule-preds (mapv #(keyword (str "p" %)) (range 10)))

(def ^:private not-in-rule-data
  (let [preds not-in-rule-preds]
    (concat
     ;; 30 items, each with a label
     (for [i (range 1 31)] {:db/id (+ 17592186051000 i) :term/item i :term/text (str "name of " i)})
     ;; 100 statements; every tenth one is deprecated
     (for [k (range 100)]
       (cond-> {:db/id (+ 17592186052000 k) :stmt/id (str "s" k)
                :stmt/pred (preds (mod (* 7 k) 10))
                :stmt/subj (inc (mod (* 3 k) 30))
                :stmt/obj-item (inc (mod (* 11 k) 30))}
         (zero? (mod k 10)) (assoc :stmt/rank :deprecated)))
     ;; each predicate belongs to a group; a group is an item with a label
     (for [p (range 10)]
       {:db/id (+ 17592186053000 p) :stmt/id (str "f" p) :stmt/pred :group-member
        :stmt/subj (+ 21 (mod p 5)) :stmt/obj-kw (preds p)}))))

(defn- not-in-rule-expected
  "The answer, computed from the data with plain sequence functions."
  [group-name]
  (let [stmts (filter #(and (:stmt/pred %) (not= :group-member (:stmt/pred %))
                            (not= :deprecated (:stmt/rank %)))
                      not-in-rule-data)
        groups (filter #(= :group-member (:stmt/pred %)) not-in-rule-data)
        label-of (into {} (for [t not-in-rule-data :when (:term/item t)]
                            [(:term/item t) (:term/text t)]))]
    (set (for [g groups
               :when (= group-name (label-of (:stmt/subj g)))
               s stmts
               :when (= (:stmt/obj-kw g) (:stmt/pred s))
               :let [m (:stmt/subj s)]
               :when (<= 1 m 30)
               :let [o (:stmt/obj-item s)]]
           [(label-of o) (dec m)]))))

(def ^:private not-in-rule-query
  '[:find ?n ?row :in $ % [?g ...]
    :where (stored ?m ?row) (group ?p ?g) (claim ?s ?p ?m ?o) (label ?o ?n)])

#?(:clj
   (defn- not-in-rule-run
     "Return the base engine's answer and its largest hash join result."
     [query args]
     (let [largest (atom 0)
           hash-join dq/hash-join]
       (with-redefs [dq/hash-join (fn [r1 r2]
                                    (let [res (hash-join r1 r2)]
                                      (swap! largest max (count (:tuples res)))
                                      res))]
         (binding [dq/*disable-planner* true
                   dq/*query-result-cache?* false]
           {:answer (set (d/q {:query query :args args}))
            :largest @largest})))))

#?(:clj
   (deftest test-not-in-rule-leaves-unrelated-relations-alone
     (let [db (d/db-with (db/empty-db) not-in-rule-data)
           expected (not-in-rule-expected "name of 21")
           {:keys [answer largest]} (not-in-rule-run not-in-rule-query
                                                     [db not-in-rule-rules ["name of 21"]])]
       (is (seq expected) "the fixture has an answer")
       (is (= expected answer))
       ;; Before the fix `not` crossed `stored` (30 rows) with the rule's rows,
       ;; and the joins that followed built relations of millions of rows.
       (is (< largest 200) "no join builds a relation larger than the data needs"))))

#?(:clj
   (deftest test-not-join-in-rule-leaves-unrelated-relations-alone
     (let [db (d/db-with (db/empty-db) not-in-rule-data)
           rules (assoc not-in-rule-rules 0
                        '[(current ?s) [?s :stmt/id] (not-join [?s] [?s :stmt/rank :deprecated])])
           {:keys [answer largest]} (not-in-rule-run not-in-rule-query [db rules ["name of 21"]])]
       (is (= (not-in-rule-expected "name of 21") answer))
       (is (< largest 200) "no join builds a relation larger than the data needs"))))

#?(:clj
   (deftest test-not-in-rule-planner-answer
     (let [db (d/db-with (db/empty-db) not-in-rule-data)]
       (binding [dq/*query-result-cache?* false]
         (is (= (not-in-rule-expected "name of 21")
                (set (d/q {:query not-in-rule-query
                           :args [db not-in-rule-rules ["name of 21"]]}))))))))

#?(:clj
   (deftest test-nested-negation-join-shapes
     ;; Small inputs keep the unchecked Cartesian products small enough to
     ;; report a test failure even if the regression returns.
     (let [db (d/db-with (db/empty-db) not-in-rule-data)
           rows (mapv #(vector % (dec %)) (range 1 17 3))
           row-ids (set (map second rows))
           ground-clause [(list 'ground rows) '[[?m ?row]]]
           [group-call claim-call] '[(group ?p ?g) (claim ?s ?p ?m ?o)]
           expected (into {}
                          (for [group-name ["name of 21" "name of 22"]]
                            [group-name (into #{} (filter #(row-ids (second %)))
                                              (not-in-rule-expected group-name))]))]
       (is (every? seq (vals expected)))
       (doseq [negation ['(not [?s :stmt/rank :deprecated])
                         '(not-join [?s] [?s :stmt/rank :deprecated])]
               relation-source [:rule :ground :input]
               claim-first? [false true]
               label-rule? [false true]
               [group-name answer] expected]
         (testing (pr-str [negation relation-source claim-first? label-rule? group-name])
           (let [rules (assoc not-in-rule-rules
                              0 (conj '[(current ?s) [?s :stmt/id]] negation)
                              4 ['(stored ?m ?row) ground-clause])
                 inputs (cond-> '[$ % [?g ...]] (= :input relation-source) (conj '[[?m ?row]]))
                 relation-clause (case relation-source
                                   :rule '[(stored ?m ?row)]
                                   :ground [ground-clause]
                                   :input [])
                 ordered-calls (if claim-first? [claim-call group-call] [group-call claim-call])
                 label-clauses (if label-rule?
                                 '[(label ?o ?n)]
                                 '[[?t :term/item ?o] [?t :term/text ?n]])
                 query {:find '[?n ?row]
                        :in inputs
                        :where (into relation-clause (concat ordered-calls label-clauses))}
                 args (cond-> [db rules [group-name]] (= :input relation-source) (conj rows))
                 base (not-in-rule-run query args)]
             (is (= answer (:answer base)))
             ;; With group first, the stored rows are still in an independent
             ;; relation when the nested negation runs.
             (when-not claim-first?
               (is (< (:largest base) 200) "negation does not amplify unrelated bindings"))
             (binding [dq/*disable-planner* false
                       dq/*query-result-cache?* false]
               (is (= answer (set (d/q {:query query :args args})))))))))))

(deftest test-or-join-with-scalar-negation
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050001 :name "alice" :age 10}
                       {:db/id 17592186050002 :name "bob" :weight 10}])]
    ;; An attribute-position input is kept as a constant, so the negation
    ;; has no input relation and its empty result has no columns.
    (doseq [negation ['(not [?other ?attr 10])
                      '(not-join [?attr] [?other ?attr 10])]
            disable-planner? [false true]]
      (testing (str negation " with *disable-planner* " disable-planner?)
        (let [branch (list 'and '[?e :name _] negation)
              query (conj '[:find ?e :in $ ?attr :where [?e :name _]]
                          (list 'or-join '[?e ?attr]
                                branch
                                '(and [?e :name "bob"] [(= ?attr :age)])))]
          (binding [dq/*disable-planner* disable-planner?
                    dq/*query-result-cache?* false]
            (is (= #{[17592186050002]} (d/q query db :age)))
            (is (= #{} (d/q query db :weight)))
            (is (= #{[17592186050001] [17592186050002]} (d/q query db :height)))))))))

(deftest test-not-compared-with-the-row
  ;; What a negation compares with the row must not change what it means,
  ;; wherever in the body the comparison is.
  (let [db (d/db-with (db/empty-db {:tag {:db/cardinality :db.cardinality/many}})
                      (for [i (range 1 41)]
                        (cond-> {:db/id (+ 17592186050000 i) :group (mod i 7) :at (mod (* i 13) 11)}
                          (zero? (mod i 3)) (assoc :name (str "n" (mod i 4)))
                          (zero? (mod i 5)) (assoc :done true :tag [(mod i 2) (mod i 3)]))))
        rows '[[?e :group ?g] [?e :at ?t]]]
    (doseq [negation '[;; no other one, the latest, the latest with ties decided
                       (not-join [?e ?g] [?o :group ?g] [(not= ?o ?e)])
                       (not-join [?g ?t] [?o :group ?g] [?o :at ?u] [(> ?u ?t)])
                       (not-join [?e ?g ?t] [?o :group ?g] [?o :at ?u] [(>= ?u ?t)] [(not= ?o ?e)])
                       (not [?o :group ?g] [?o :at ?u] [(> ?u ?t)])
                       ;; the comparison isn't last
                       (not-join [?e ?g] [?o :group ?g] [(> ?o ?e)] [?o :done true] [?o :tag ?tag])
                       (not-join [?t ?g] [?o :group ?g] [?o :at ?u] [(< ?u ?t)] [(- ?t ?u) ?d] [(> ?d 5)])
                       (not-join [?t ?g] [?o :group ?g] [?o :at ?u] [(- ?u 3) ?d] [(> ?d ?t)])
                       ;; nothing links the body, or the row, or nothing is compared
                       (not-join [?t] [?o :done true] [?o :at ?u] [(< ?u ?t)])
                       (not-join [?t] [?o :done true] [(< 40 ?t)])
                       (not [?o :group ?g] [?o :done true])
                       (not [?o :group ?g] [?p :at ?t] [?p :name ?n] [(< ?o ?p)])
                       (not [(< ?g ?t)])
                       (not [(< ?g ?t)] [(< ?g 3)])
                       ;; parts without a value for the row
                       (not-join [?e ?g] [?o :group ?g] [?p :missing _] [(not= ?o ?e)])
                       (not-join [?e ?g] [?o :group ?g] [?p :done true] [(not= ?o ?e)])
                       ;; values that can't be compared exclude nothing
                       (not-join [?g ?t] [?o :group ?g] [?o :name ?n] [(< ?n ?t)])
                       ;; nested
                       (not-join [?e ?g ?t] [?o :group ?g] [(not= ?o ?e)] (not [?o :at ?t]))
                       (not-join [?e ?g ?t] [?o :group ?g] [(not= ?o ?e)]
                                 (not-join [?o ?t] [?o :at ?u] [(> ?u ?t)]))
                       (not-join [?e ?g ?t] (or [?o :group ?g] [?o :at ?t]) [(> ?o ?e)] [?o :done true])]]
      (testing (str negation)
        (let [query (into '[:find ?e ?g ?t :where] (conj rows negation))
              answer (fn [relational?]
                       (binding [dq/*disable-planner* relational?
                                 dq/*query-result-cache?* false]
                         (try (set (d/q query db))
                              (catch #?(:clj Exception :cljs :default) e (ex-message e)))))]
          (is (= (answer true) (answer false))))))
    (testing "the function is an input"
      (doseq [relational? [true false]]
        (binding [dq/*disable-planner* relational? dq/*query-result-cache?* false]
          (is (= (set (map vector (range 17592186050034 17592186050041)))
                 (d/q '[:find ?e :in $ ?after :where [?e :group ?g]
                        (not-join [?e ?g] [?o :group ?g] [(?after ?o ?e)])]
                      db >))))))))

(def ^:private calls (atom 0))

(defn slow "A function that counts its calls." [x] (swap! calls inc) x)

(defn later? "A predicate that is given the database." [_ a b] (> a b))

(def ^:private functions
  "ClojureScript can't find them by their name."
  {'datahike.test.query-not-test/slow slow
   'datahike.test.query-not-test/later? later?})

(deftest test-one-solution-is-enough
  (let [n 2000
        db (d/db-with (db/empty-db) (for [i (range 1 (inc n))] {:db/id (+ 17592186050000 i) :group 1 :at i :kind (mod i 3) :flag (even? i)}))
        rules '[[(peer ?a ?b) [?a :group ?g] [?b :group ?g] [(not= ?a ?b)]]]]
    (doseq [[clauses expected]
            '[;; there is no other one, or none like it
              [[(not-join [?e ?g] [?o :group ?g] [(not= ?o ?e)])] 0]
              [[(not-join [?g ?t] [?o :group ?g] [?o :at ?u] [(> ?u ?t)])] 1]
              [[(not-join [?g ?t] [?o :group ?g] [?o :at ?u] [(- ?u ?t) ?d] [(> ?d 0)])] 1]
              [[(not-join [?g ?t] [?o :group ?g] [?o :at ?u] (not [(<= ?u ?t)]))] 1]
              [[(not [?o :group ?g] [?o :at 7])] 0]
              [[(not (peer ?e ?o))] 0]
              ;; the predicate is given the database, another clause follows it
              [[(not-join [?e ?g] [?o :group ?g] [(datahike.test.query-not-test/later? $ ?o ?e)])] 1]
              [[(not-join [?e ?g] [?o :group ?g] [(datahike.test.query-not-test/later? $ ?o ?e)] [?o :kind 0])] 3]
              ;; a chain: only those selected so far are joined with the next
              [[[?e :at 4] (or-join [?g ?t] (and [?o :group ?g] [?o :at ?u] [(< ?u ?t)] [?p :group ?g] [?p :at ?v] [(< ?v ?u)]))] 1]
              [[[?e :at 4] (not-join [?g ?t] [?o :group ?g] [?o :at ?u] [(- ?t ?u) ?d] [(= ?d 1)] [?p :group ?g] [?p :at ?v] [(+ ?v ?d) ?w] [(= ?w ?u)])] 0]
              [[[?e :at 4] [?o :group ?g] [?o :at ?u] [(< ?u ?t)] [?p :group ?g] [?p :at ?v] [(< ?v ?u)]] 1]
              ;; there is one
              [[[?o :group ?g] [(not= ?o ?e)]] 2000]
              [[(or-join [?e ?g] (and [?o :group ?g] [(not= ?o ?e)]))] 2000]
              [[(peer ?e ?o)] 2000]
              [[[?o :group ?g] [?o :kind ?k] [?p :kind ?k]] 2000]
              [[[?o :flag true] [?o :group ?g] [(not= ?o ?e)]] 2000]
              [[[?o :kind 1]] 2000]]]
      (testing (str clauses)
        ;; All pairs would be 4 million rows.
        (binding [qr/*symbol-resolver* functions
                  resource/*max-intermediate-slots* 200000
                  dq/*disable-planner* false
                  dq/*query-result-cache?* false]
          (is (= expected
                 (count (d/q (into '[:find ?e :in $ % :where [?e :group ?g] [?e :at ?t]] clauses) db rules)))))))))

(deftest test-branches-that-only-compute
  (let [db (d/db-with (db/empty-db) (for [i (range 1 11)] {:db/id (+ 17592186050000 i) :x i}))]
    (doseq [[clauses expected] '[[[(or-join [?x ?y] (and [(> ?x 5)] [(inc ?x) ?y]))] 5]
                                 [[(or-join [?x ?y] (and [(> ?x 5)] [(inc ?x) ?y]) (and [(< ?x 2)] [(dec ?x) ?y]))] 6]
                                 [[(not (or-join [?x ?y] (and [(> ?x 5)] [(inc ?x) ?y])))] 5]]
            relational? [false true]]
      (binding [dq/*disable-planner* relational?, dq/*query-result-cache?* false]
        (is (= expected (count (d/q (into '[:find ?e :where [?e :x ?x]] clauses) db)))
            (pr-str clauses relational?))))))

(deftest test-functions-of-the-row-run-once
  (let [n 100
        db (d/db-with (db/empty-db) (for [i (range 1 (inc n))] {:db/id (+ 17592186050000 i) :group 1 :at i}))]
    (doseq [[clauses expected]
            '[[[(not-join [?g ?t] [?o :group ?g] [?o :at ?u] [(datahike.test.query-not-test/slow ?t) ?d] [(> ?u ?d)])] 1]
              [[(not-join [?g ?t] [?o :group ?g] [?o :at ?u] [(datahike.test.query-not-test/slow ?t) ?d] [(+ ?u ?d) ?z] [(> 0 ?z)])] 100]
              [[(or-join [?g ?t] (and [?o :group ?g] [?o :at ?u] [(datahike.test.query-not-test/slow ?t) ?d] [(> ?u ?d)]))] 99]
              [[[?o :group ?g] [?o :at ?u] [(datahike.test.query-not-test/slow ?u) ?d] [(> ?d ?t)]] 99]]]
      (binding [qr/*symbol-resolver* functions, dq/*disable-planner* false, dq/*query-result-cache?* false]
        (reset! calls 0)
        (is (= expected (count (d/q (into '[:find ?e :where [?e :group ?g] [?e :at ?t]] clauses) db))))
        (is (= n @calls) (pr-str clauses))))))
