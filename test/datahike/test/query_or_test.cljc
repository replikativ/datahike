(ns datahike.test.query-or-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is are deftest testing]]
      :clj  [clojure.test :as t :refer        [is are deftest testing]])
   [clojure.walk :as walk]
   [datahike.api :as d]
   #?(:cljs [datahike.cljs :refer [Throwable]])
   [datahike.db :as db]
   [datahike.query :as dq]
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

(deftest test-or
  (are [q res] (= (d/q (into '[:find ?e :where] (quote q)) @test-db)
                  (into #{} (map vector) res))

    ;; intersecting results
    [(or [?e :name "Oleg"]
         [?e :age 10])]
    #{17592186050001 17592186050003 17592186050004 17592186050005}

    ;; one branch empty
    [(or [?e :name "Oleg"]
         [?e :age 30])]
    #{17592186050003 17592186050004}

    ;; both empty
    [(or [?e :name "Petr"]
         [?e :age 30])]
    #{}

    ;; join with 1 var
    [[?e :name "Ivan"]
     (or [?e :name "Oleg"]
         [?e :age 10])]
    #{17592186050001 17592186050005}

    ;; join with 2 vars
    [[?e :age ?a]
     (or (and [?e :name "Ivan"]
              [17592186050001  :age  ?a])
         (and [?e :name "Oleg"]
              [17592186050002  :age  ?a]))]
    #{17592186050001 17592186050005 17592186050004}

    ;; OR introduces vars
    [(or (and [?e :name "Ivan"]
              [17592186050001  :age  ?a])
         (and [?e :name "Oleg"]
              [17592186050002  :age  ?a]))
     [?e :age ?a]]
    #{17592186050001 17592186050005 17592186050004}

    ;; OR introduces vars in different order
    [(or (and [?e :name "Ivan"]
              [17592186050001  :age  ?a])
         (and [17592186050002  :age  ?a]
              [?e :name "Oleg"]))
     [?e :age ?a]]
    #{17592186050001 17592186050005 17592186050004}))

(deftest test-or-join
  (are [q res] (= (d/q (into '[:find ?e :where] (quote q)) @test-db)
                  (into #{} (map vector) res))
    [(or-join [?e]
              [?e :name ?n]
              (and [?e :age ?a]
                   [?e :name ?n]))]
    #{17592186050001 17592186050002 17592186050003 17592186050004 17592186050005 17592186050006}

    [[?e  :name ?a]
     [?e2 :name ?a]
     (or-join [?e]
              (and [?e  :age ?a]
                   [?e2 :age ?a]))]
    #{17592186050001 17592186050002 17592186050003 17592186050004 17592186050005 17592186050006})

  (is (= #{[:a1 :b1 :c1]
           [:a2 :b2 :c2]}
         (d/q '[:find ?a ?b ?c
                :in $xs $ys
                :where [$xs ?a ?b ?c] ;; check join by ?a, ignoring ?b, dropping ?c ?d
                (or-join [?a]
                         [$ys ?a ?b ?d])]
              [[:a1 :b1 :c1]
               [:a2 :b2 :c2]
               [:a3 :b3 :c3]]
              [[:a1 :b1  :d1] ;; same ?a, same ?b
               [:a2 :b2* :d2] ;; same ?a, different ?b. Should still be joined
               [:a4 :b4 :c4]]))) ;; different ?a, should be dropped

  (is (= #{[:a1 :c1] [:a2 :c2]}
         (d/q '[:find ?a ?c
                :in $xs $ys
                :where (or-join [?a ?c]
                                [$xs ?a ?b ?c] ; rel with hole (?b gets dropped, leaving {?a 0 ?c 2} and 3-element tuples)
                                [$ys ?a ?c])]
              [[:a1 :b1 :c1]]
              [[:a2 :c2]]))))

(deftest test-or-join-predicate-branches
  ;; or-join / or where branches contain only predicates (no data patterns).
  ;; Regression: these were misclassified as patterns in the query planner
  ;; because (= ?a 10) is a list that classify-clause treated as [entity attr val].
  (is (= #{[10]}
         (d/q '[:find ?a
                :where [?e :age ?a]
                (or-join [?a] [(= ?a 10)])]
              @test-db))
      "or-join with single predicate branch")
  (is (= #{[10] [20]}
         (d/q '[:find ?a
                :where [?e :age ?a]
                (or-join [?a] [(= ?a 10)] [(= ?a 20)])]
              @test-db))
      "or-join with two predicate branches")
  (is (= #{[10]}
         (d/q '[:find ?a
                :where [?e :age ?a]
                (or [(= ?a 10)])]
              @test-db))
      "or with single predicate branch")
  ;; NOT wrapping predicate-only or-join
  (is (= #{[20]}
         (d/q '[:find ?a
                :where [?e :age ?a]
                (not (or-join [?a] [(= ?a 10)]))]
              @test-db))
      "not wrapping predicate-only or-join"))

(deftest test-or-join-output-var-predicate
  ;; Predicate on a variable produced by or-join branches (not pre-bound).
  ;; Regression: or-join required ALL join-vars bound, so when a join-var
  ;; was an output (produced by branches, not the outer context), the or-join
  ;; was deferred to force-emit and scheduled after the predicate.
  (let [db (d/db-with (db/empty-db)
                      [{:db/ident :j/i :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                       {:db/ident :j/k :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                       {:db/ident :t/i :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                       {:t/i 1} {:t/i 2} {:t/i 4}
                       {:j/i 1 :j/k 10} {:j/i 2 :j/k 20}])]
    (is (= #{[2 20]}
           (d/q '[:find ?i ?k
                  :where [?e :t/i ?i]
                  (or-join [?i ?k]
                           (and [?e2 :j/i ?i] [?e2 :j/k ?k])
                           (and (not-join [?i] [?e2 :j/i ?i])
                                [(ground -1) ?k]))
                  [(= ?k 20)]]
                db))
        "predicate on or-join output var filters correctly")))

(deftest test-or-branch-with-no-free-vars
  ;; A branch whose last free var is folded away — `(or-join [?E] [?E :tag
  ;; :green])` with ?E supplied through :in becomes the fully-ground
  ;; `[101 :tag :green]` — produces a relation with no columns. That
  ;; relation still carries a truth value in its tuple count, but
  ;; rel/limit-rel maps both outcomes to nil, and nil read as "no such
  ;; branch": an UNSATISFIED branch made the whole disjunction true.
  (let [db (d/db-with (db/empty-db {:tag {:db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050100 :name "alice" :age 30 :tag [:red]}
                       {:db/id 17592186050101 :name "bob" :age 10 :tag [:blue]}])]
    (are [eid res] (= res
                      (d/q '[:find ?n
                             :in $ ?E
                             :where
                             [?E :name ?n]
                             (or-join [?E] [?E :tag :green])]
                           db eid))
      17592186050100 #{}                                ;; alice has no :green — false
      17592186050101 #{})                               ;; bob has no :green — false

    (is (= #{["alice"]}
           (d/q '[:find ?n
                  :in $ ?E
                  :where [?E :name ?n] (or-join [?E] [?E :tag :red])]
                db 17592186050100))
        "a satisfied column-less branch holds for every row")

    (is (= #{}
           (d/q '[:find ?n
                  :in $ ?E
                  :where [?E :name ?n] (or [?E :tag :green])]
                db 17592186050100))
        "plain or takes the same path")

    (testing "a column-less branch that is a rule call"
      (are [eid res] (= res
                        (d/q '[:find ?n
                               :in $ % ?E
                               :where
                               [?E :name ?n]
                               (or-join [?E] (adult ?E))]
                             db '[[(adult ?e) [?e :age ?a] [(> ?a 15)]]] eid))
        17592186050100 #{["alice"]}
        17592186050101 #{}))))

(deftest test-or-join-branch-local-var
  ;; An or-join's branch-local vars are LOCAL to it — only the declared join
  ;; vars correlate it with the rest of the query. Counting a branch-local as
  ;; a connectivity var made the Cartesian-split pass put it in a component's
  ;; :vars and then hand it to that sub-query's :find, raising "Query for
  ;; unknown vars" for a var no clause outside the or-join can bind.
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050001 :name "Ivan" :age 10 :color "red"}
                       {:db/id 17592186050002 :name "Oleg" :age 20 :color "blue"}])]
    (is (= #{["Ivan"] ["Oleg"]}
           (d/q '[:find ?n
                  :where
                  [?e :name ?n]
                  (or-join [?z] [?z :age ?local] [?z :color ?local])]
                db))
        "branch-local ?local does not leak into the outer component")

    (is (= #{["Ivan"] ["Oleg"]}
           (d/q '[:find ?n
                  :where
                  [?e :name ?n]
                  (or-join [?z] [?z :age 10] [?z :color "red"])]
                db))
        "or-join with no branch-local var is unaffected")))

(deftest test-default-source
  (let [db1 (d/db-with (db/empty-db)
                       [[:db/add 17592186050001 :name "Ivan"]
                        [:db/add 17592186050002 :name "Oleg"]])
        db2 (d/db-with (db/empty-db)
                       [[:db/add 17592186050001 :age 10]
                        [:db/add 17592186050002 :age 20]])]
    (are [q res] (= (d/q (into '[:find ?e :in $ $2 :where] (quote q)) db1 db2)
                    (into #{} (map vector) res))
      ;; OR inherits default source
      [[?e :name]
       (or [?e :name "Ivan"])]
      #{17592186050001}

      ;; OR can reference any source
      [[?e :name]
       (or [$2 ?e :age 10])]
      #{17592186050001}

      ;; OR can change default source
      [[?e :name]
       ($2 or [?e :age 10])]
      #{17592186050001}

      ;; even with another default source, it can reference any other source explicitly
      [[?e :name]
       ($2 or [$ ?e :name "Ivan"])]
      #{17592186050001}

      ;; nested OR keeps the default source
      [[?e :name]
       ($2 or (or [?e :age 10]))]
      #{17592186050001}

      ;; can override nested OR source
      [[?e :name]
       ($2 or ($ or [?e :name "Ivan"]))]
      #{17592186050001})))

(deftest test-branch-order-follows-plan-order
  ;; The branches of a disjunction, and of a rule call, are planned with the
  ;; variables of the clauses written before it taken as bound. The planner
  ;; could then run the disjunction before the clause that binds one of them.
  ;; The branch read the variable before its own pattern had bound it: wrong
  ;; rows, or "Cannot resolve any more clauses". Steps of equal cost were taken
  ;; in the iteration order of a hash set, so the outcome depended on the names
  ;; of the variables. Each query therefore runs under several names for ?k.
  (let [db (d/db-with (db/empty-db)
                      (map-indexed (fn [i [from to]] {:db/id (+ 17592186050001 i) :from from :to to})
                                   [[0 0] [0 1] [1 2] [2 2] [2 0]
                                    [3 1] [1 3] [4 4] [4 0] [3 4]]))
        rules '[[(edge ?a ?b) [?e :from ?a] [?e :to ?b]]
                [(step ?a ?b) (edge ?a ?b) [(not= ?a ?b)]]
                [(back ?a ?b) (edge ?a ?k) (step ?k ?b)]]
        rename (fn [i form]
                 (walk/postwalk #(if (= '?k %) (symbol (str "?k" i)) %) form))
        answers (fn [planner? where]
                  (binding [dq/*disable-planner* (not planner?)
                            dq/*query-result-cache?* false]
                    (into #{}
                          (map (fn [i]
                                 (d/q {:find '[?a ?b] :in '[$ %] :where (rename i where)}
                                      db (rename i rules))))
                          (range 30))))]
    (are [where res] (= {:planner #{res} :base #{res}}
                        {:planner (answers true where) :base (answers false where)})
      ;; a rule that calls a rule with a filter
      '[(edge ?a ?b) (back ?b ?a)]
      #{[0 1] [1 2] [2 0]}

      ;; the same in a negation
      '[(edge ?a ?b) (not (back ?b ?a))]
      #{[0 0] [1 3] [2 2] [3 1] [3 4] [4 0] [4 4]}

      ;; the same with an or-join in place of the rules
      '[(edge ?a ?b)
        (not-join [?a ?b]
                  (edge ?b ?k)
                  (or-join [?k ?a] (and (edge ?k ?a) [(not= ?k ?a)])))]
      #{[0 0] [1 3] [2 2] [3 1] [3 4] [4 0] [4 4]}

      ;; no negation: the disjunction alone gave wrong rows
      '[(edge ?a ?b) (or-join [?a] (edge ?k ?a)) (back ?k ?a) (edge ?b ?k)]
      #{[0 0] [0 1] [1 2] [1 3] [2 0] [2 2] [3 1] [3 4] [4 0]}

      ;; a function in the branch, from a variable passed twice to a rule
      '[(edge ?k ?a) (or-join [?k ?b] (and (edge ?k ?k) (edge ?b ?k)))]
      #{[0 0] [0 1] [0 2] [0 3] [0 4] [1 0] [1 2] [1 4] [2 1] [2 2] [4 3] [4 4]}

      '[(edge ?a ?b) (or-join [?a] (edge ?a ?a))]
      #{[0 0] [0 1] [2 0] [2 2] [4 0] [4 4]}

      ;; a `not` with a variable of its own in the branch
      '[(edge ?a ?b)
        (or-join [?a ?b] (and (not (step ?k ?b) (back ?b ?k)) (edge ?b ?a) (step ?b ?a)))
        (edge ?b ?z)]
      #{[1 3]})))

(deftest test-or-join-local-var-with-an-outer-name
  ;; A variable that an `or-join` does not declare is local to it. The planner
  ;; took it for bound after the `or-join`, so a predicate on an outer variable
  ;; of the same name could run before that one had a value, and passed
  ;; everything. It depended on the names, hence the renaming.
  (let [graph (fn [edges]
                (d/db-with (db/empty-db)
                           (map-indexed (fn [i [from to]] {:db/id (+ 17592186050001 i) :from from :to to}) edges)))
        rules '[[(edge ?a ?b) [?e :from ?a] [?e :to ?b]]]
        rename (fn [i form]
                 (walk/postwalk #(if (and (symbol? %) (= \? (first (name %)))) (symbol (str % i)) %) form))
        answers (fn [planner? db find where]
                  (binding [dq/*disable-planner* (not planner?)
                            dq/*query-result-cache?* false]
                    (into #{}
                          (map (fn [i]
                                 (d/q {:find (rename i find) :in '[$ %] :where (rename i where)} db rules)))
                          (range 40))))]
    (are [edges find where res] (= {:planner #{res} :base #{res}}
                                   {:planner (answers true (graph edges) find where)
                                    :base (answers false (graph edges) find where)})
      [[4 1] [1 4] [3 1]] '[?x]
      '[(or (edge ?z ?x)) [(< ?z ?n)] (edge ?x ?n) (or-join [?x ?n] (and (edge ?n ?z)))]
      #{[1]}

      ;; in a nested `or-join`
      [[4 3] [3 1]] '[?n]
      '[(edge ?n ?m) (edge ?m ?c)
        (or-join [?n] (and (edge ?n ?c) (or-join [?c ?a] (edge ?a ?c))))
        [(= ?a ?c)] (edge ?a ?c)]
      #{})))

(deftest test-or-join-that-reads-a-variable-it-binds
  ;; `[(identity ?c) ?c]` binds ?c, but from a ?c that comes from outside. The
  ;; planner took such an `or-join` for a producer and could place it before
  ;; the clause that binds ?c, which refused the query. Whether it did depended
  ;; on the names, hence the renaming.
  (let [db (d/db-with (db/empty-db)
                      (map-indexed (fn [i [from to]] {:db/id (+ 17592186050001 i) :from from :to to})
                                   [[1 2] [2 3] [3 1] [2 4]]))
        rules '[[(edge ?a ?b) [?e :from ?a] [?e :to ?b]]
                [(same ?a) [(identity ?a) ?a]]]
        rename (fn [i form]
                 (walk/postwalk #(if (and (symbol? %) (= \? (first (name %)))) (symbol (str % i)) %) form))
        answers (fn [planner? find where]
                  (binding [dq/*disable-planner* (not planner?)
                            dq/*query-result-cache?* false]
                    (into #{}
                          (map (fn [i]
                                 (d/q {:find (rename i find) :in '[$ %] :where (rename i where)} db rules)))
                          (range 24))))]
    (are [find where res] (= {:planner #{res} :base #{res}}
                             {:planner (answers true find where)
                              :base (answers false find where)})
      '[?a ?c]
      '[(edge ?a ?b) (edge ?b ?c) (or-join [?a ?c] [(identity ?c) ?c])]
      #{[1 3] [1 4] [2 1] [3 2]}

      '[?a]
      '[(or-join [?b] [(identity ?b) ?b]) (edge ?a ?b)]
      #{[1] [2] [3]}

      ;; either variable is enough to start from
      '[?a ?b]
      '[(or-join [?a ?b] (and [(inc ?a) ?b] [(dec ?b) ?a])) (edge ?a ?b)]
      #{[1 2] [2 3]}

      ;; only one of the branches reads it
      '[?a ?b]
      '[(or-join [?a ?b] (and (edge ?a ?b) [(< ?b ?a)]) (and [(inc ?a) ?b])) (edge ?a ?b)]
      #{[1 2] [2 3] [3 1]}

      ;; nested, and in a rule
      '[?a ?b]
      '[(or-join [?a ?b] (and (or-join [?a] [(identity ?a) ?a]) [(inc ?a) ?b])) (edge ?a ?b)]
      #{[1 2] [2 3]}
      '[?b]
      '[(same ?b) (edge 2 ?b)]
      #{[3] [4]})))

(deftest test-or-join-waits-for-an-open-variable
  ;; The relational engine ran these before the clause that binds ?q or ?b.
  (let [db (d/db-with (db/empty-db)
                      (map-indexed (fn [i [from to]] {:db/id (+ 17592186050001 i) :from from :to to})
                                   [[1 2] [2 1] [2 3] [3 3]]))
        rules '[[(edge ?a ?b) [?e :from ?a] [?e :to ?b]]]]
    (are [where res] (= {:planner res :base res}
                        (into {}
                              (map (fn [[engine disable?]]
                                     [engine (binding [dq/*disable-planner* disable?
                                                       dq/*query-result-cache?* false]
                                               (set (d/q {:find '[?q ?b] :in '[$ %] :where where} db rules)))]))
                              {:planner false :base true}))
      '[(edge ?b ?x) (or-join [?b ?q] (not (edge ?b ?q))) (edge ?q ?b)]
      #{[2 3]}
      '[(edge ?b ?x) (or-join [?b ?q] (and (not (edge ?b ?q)) (edge ?b 3))) (edge ?q ?b)]
      #{[2 3]}
      ;; the second branch leaves ?q open
      '[(or-join [?b ?q] (edge ?b ?q) (edge ?b 3)) (edge ?q ?b)]
      #{[1 2] [2 1] [2 3] [3 3]}
      ;; the same inside another `or-join`
      '[(or-join [?b ?q] (and (or-join [?q ?b] (edge ?b ?q) (edge ?b 3)))) (edge ?q ?b)]
      #{[1 2] [2 1] [2 3] [3 3]})))

(deftest test-errors
  (is (thrown-with-msg? Throwable #"Join variable not declared inside clauses"
                        (d/q '[:find ?e
                               :where (or [?e :name _]
                                          [?e :age ?a])]
                             @test-db)))

  ;; or-join with required vars defers if those vars aren't bound.
  ;; When no other clause can bind them, the iterative resolver raises
  ;; "Cannot resolve any more clauses" instead of the previous eager
  ;; "Insufficient bindings" — same semantics, less misleading message.
  (is (thrown-with-msg? Throwable #"Cannot resolve any more clauses|Insufficient bindings"
                        (d/q '[:find ?e
                               :where (or-join [[?e]]
                                               [?e :name "Ivan"])]
                             @test-db))))
