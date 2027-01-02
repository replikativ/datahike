(ns datahike.test.query-rules-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [are is deftest testing]]
      :clj  [clojure.test :as t :refer        [are is deftest testing]])
   [clojure.core.async :refer [<!]]
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as dq]
   [datahike.query.resource :as resource]
   [datahike.test.utils :as du]
   [datahike.test.async #?(:clj :refer :cljs :refer-macros) [deftest-async]]))

#?(:cljs (def Throwable js/Error))

(deftest test-rules
  (let [db [[5 :follow 3]
            [1 :follow 2] [2 :follow 3] [3 :follow 4] [4 :follow 6]
            [2         :follow           4]]]
    (is (= (d/q '[:find  ?e1 ?e2
                  :in    $ %
                  :where (follow ?e1 ?e2)]
                db
                '[[(follow ?x ?y)
                   [?x :follow ?y]]])
           #{[1 2] [2 3] [3 4] [2 4] [5 3] [4 6]}))

    (testing "Joining regular clauses with rule"
      (is (= (d/q '[:find ?y ?x
                    :in $ %
                    :where [_ _ ?x]
                    (rule ?x ?y)
                    [(even? ?x)]]
                  db
                  '[[(rule ?a ?b)
                     [?a :follow ?b]]])
             #{[3 2] [6 4] [4 2]})))

    (testing "Rule context is isolated from outer context"
      (is (= (d/q '[:find ?x
                    :in $ %
                    :where [?e _ _]
                    (rule ?x)]
                  db
                  '[[(rule ?e)
                     [_ ?e _]]])
             #{[:follow]})))

    (testing "Rule with branches"
      (is (= (d/q '[:find  ?e2
                    :in    $ ?e1 %
                    :where (follow ?e1 ?e2)]
                  db
                  1
                  '[[(follow ?e2 ?e1)
                     [?e2 :follow ?e1]]
                    [(follow ?e2 ?e1)
                     [?e2 :follow ?t]
                     [?t  :follow ?e1]]])
             #{[2] [3] [4]})))

    (testing "Recursive rules"
      (is (= (d/q '[:find  ?e2
                    :in    $ ?e1 %
                    :where (follow ?e1 ?e2)]
                  db
                  1
                  '[[(follow ?e1 ?e2)
                     [?e1 :follow ?e2]]
                    [(follow ?e1 ?e2)
                     [?e1 :follow ?t]
                     (follow ?t ?e2)]])
             #{[2] [3] [4] [6]}))

      (is (= (d/q '[:find ?e1 ?e2
                    :in $ %
                    :where (follow ?e1 ?e2)]
                  [[1 :follow 2] [2 :follow 3]]
                  '[[(follow ?e1 ?e2)
                     [?e1 :follow ?e2]]
                    [(follow ?e1 ?e2)
                     (follow ?e2 ?e1)]])
             #{[1 2] [2 3] [2 1] [3 2]}))

      (is (= (d/q '[:find ?e1 ?e2
                    :in $ %
                    :where (follow ?e1 ?e2)]
                  [[1 :follow 2] [2 :follow 3] [3 :follow 1]]
                  '[[(follow ?e1 ?e2)
                     [?e1 :follow ?e2]]
                    [(follow ?e1 ?e2)
                     (follow ?e2 ?e1)]])
             #{[1 2] [2 3] [3 1] [2 1] [3 2] [1 3]})))

    (testing "Mutually recursive rules"
      (is (= (d/q '[:find  ?e1 ?e2
                    :in    $ %
                    :where (f1 ?e1 ?e2)]
                  [[0 :f1 1]
                   [1 :f2 2]
                   [2 :f1 3]
                   [3 :f2 4]
                   [4 :f1 5]
                   [5 :f2 6]]
                  '[[(f1 ?e1 ?e2)
                     [?e1 :f1 ?e2]]
                    [(f1 ?e1 ?e2)
                     [?t :f1 ?e2]
                     (f2 ?e1 ?t)]
                    [(f2 ?e1 ?e2)
                     [?e1 :f2 ?e2]]
                    [(f2 ?e1 ?e2)
                     [?t :f2 ?e2]
                     (f1 ?e1 ?t)]])
             #{[0 1] [0 3] [0 5]
               [1 3] [1 5]
               [2 3] [2 5]
               [3 5]
               [4 5]})))

    (testing "Passing ins to rule"
      (is (= (d/q '[:find ?x ?y
                    :in $ % ?even
                    :where
                    (match ?even ?x ?y)]
                  db
                  '[[(match ?pred ?e ?e2)
                     [?e :follow ?e2]
                     [(?pred ?e)]
                     [(?pred ?e2)]]]
                  even?)
             #{[4 6] [2 4]})))

    (testing "Using built-ins inside rule"
      (is (= (d/q '[:find ?x ?y
                    :in $ %
                    :where (match ?x ?y)]
                  db
                  '[[(match ?e ?e2)
                     [?e :follow ?e2]
                     [(even? ?e)]
                     [(even? ?e2)]]])
             #{[4 6] [2 4]})))
    (testing "Calling rule twice (#44)"
      (d/q '[:find ?p
             :in $ % ?fn
             :where (rule ?p ?fn "a")
             (rule ?p ?fn "b")]
           [[1 :attr "a"]]
           '[[(rule ?p ?fn ?x)
              [?p :attr ?x]
              [(?fn ?x)]]]
           (constantly true))))

  (testing "Specifying db to rule"
    (is (= (d/q '[:find ?n
                  :in   $sexes $ages %
                  :where ($sexes male ?n)
                  ($ages adult ?n)]
                [["Ivan" :male] ["Darya" :female] ["Oleg" :male] ["Igor" :male]]
                [["Ivan" 15] ["Oleg" 66] ["Darya" 32]]
                '[[(male ?x)
                   [?x :male]]
                  [(adult ?y)
                   [?y ?a]
                   [(>= ?a 18)]]])
           #{["Oleg"]}))))

(deftest test-get-else-inside-rule-body
  ;; Regression for plan-rule-op routing branch bodies through the
  ;; logical IR pipeline. Top-level queries get `[(get-else $ ?e :a v)
  ;; ?x]` promoted to an LOptionalScan that binds ?e via an attribute
  ;; scan; previously rule body planning skipped that pass and ?e was
  ;; left unbound, so the same body returned `#{[nil …]}` instead of
  ;; actual matches.
  (let [db (d/db-with (db/empty-db {:concept/id         {:db/unique :db.unique/identity}
                                    :concept/preferred  {}
                                    :concept/deprecated {}})
                      [{:db/id 17592186050001 :concept/id "c1" :concept/preferred "Alice"}
                       {:db/id 17592186050002 :concept/id "c2" :concept/preferred "Bob" :concept/deprecated true}
                       {:db/id 17592186050003 :concept/id "c3" :concept/preferred "Carol"}])]
    (testing "scalar get-else binds the entity through the optional scan"
      (is (= (d/q '{:find [?id ?dep]
                    :in [$ %]
                    :where [(maybe-dep ?id ?dep)]}
                  db
                  '[[(maybe-dep ?id ?dep)
                     [(get-else $ ?e :concept/deprecated false) ?dep]
                     [?e :concept/id ?id]]])
             #{["c1" false] ["c2" true] ["c3" false]})))

    (testing "predicate on get-else output inside a rule"
      (is (= (d/q '{:find [?id]
                    :in [$ %]
                    :where [(active? ?id)]}
                  db
                  '[[(active? ?id)
                     [?e :concept/id ?id]
                     [(get-else $ ?e :concept/deprecated false) ?dep]
                     [(not ?dep)]]])
             #{["c1"] ["c3"]})))))

;; https://github.com/tonsky/datahike/issues/218

(deftest test-false-arguments
  (let [db    (d/db-with (db/empty-db)
                         [[:db/add 17592186050001 :attr true]
                          [:db/add 17592186050002 :attr false]])
        rules '[[(is ?id ?val)
                 [?id :attr ?val]]]]
    (is (= (d/q '[:find ?id :in $ %
                  :where (is ?id true)]
                db rules)
           #{[17592186050001]}))
    (is (= (d/q '[:find ?id :in $ %
                  :where (is ?id false)] db rules)
           #{[17592186050002]}))))

;; Indexed-attr magic-set path over a CONNECTION — runs on
;; both platforms (cljs via deftest-async + the async setup-db).
(deftest-async test-rule-arguments
  (let [cfg {:store {:backend :memory
                     :id #uuid "a0000000-0000-0000-0000-00000000000a"}
             :name "rule-test"
             :keep-history? true
             :schema-flexibility :write}
        schema [{:db/ident       :name
                 :db/cardinality :db.cardinality/one
                 :db/index       true
                 :db/unique      :db.unique/identity
                 :db/valueType   :db.type/string}
                {:db/ident       :parents
                 :db/cardinality :db.cardinality/many
                 :db/valueType   :db.type/ref}
                {:db/ident       :age
                 :db/cardinality :db.cardinality/one
                 :db/valueType   :db.type/long}]
        rules '[[(parent-info ?child ?name ?age)
                 [?child :parents ?p]
                 [(ground ["Alice" "Bob"]) [?name ...]]
                 [?p :name ?name]
                 [?p :age ?age]]]
        conn (<! (du/setup-db-async cfg))]

    (<! (d/transact! conn {:tx-data schema}))
    (<! (d/transact! conn {:tx-data [{:name "Alice"
                                      :age  25}
                                     {:name "Bob"
                                      :age 30}]}))
    (<! (d/transact! conn {:tx-data [{:name    "Charlie"
                                      :age     5
                                      :parents [[:name "Alice"]
                                                [:name "Bob"]]}]}))

    (is (= #{[25]}
           (d/q {:query '{:find [?age]
                          :in [$ ?n ?pn %]
                          :where
                          [[?child :name ?n]
                           (parent-info ?child ?pn ?age)]}
                 :args [@conn "Charlie" "Alice" rules]})))

    (is (= #{[25]}
           (d/q {:query '{:find [?age]
                          :in [$ ?n [?pn ...] %]
                          :where
                          [[?child :name ?n]
                           (parent-info ?child ?pn ?age)]}
                 :args [@conn "Charlie" ["Alice"] rules]})))

    (is (= #{[25]}
           (d/q {:query '{:find [?age]
                          :in [$ ?n %]
                          :where
                          [[?child :name ?n]
                           (parent-info ?child "Alice" ?age)]}
                 :args [@conn "Charlie" rules]})))

    (is (thrown-with-msg? Throwable
                          #"Bad format for value in pattern, must be a scalar, nil or a vector of two elements."
                          (d/q {:query '{:find [?age]
                                         :in [$ ?n %]
                                         :where
                                         [[?child :name ?n]
                                          (parent-info ?child ["Alice"] ?age)]}
                                :args [@conn "Charlie" rules]})))
    (d/release conn)))

(deftest test-deep-bound-recursive-rule
  ;; A ground argument routes the recursive fixpoint through the magic-set
  ;; (demand) restriction. This regression pins the properties that restriction
  ;; must preserve:
  ;; 1. depth — closures deeper than any internal batching stay complete (an
  ;;    earlier demand-set threshold silently truncated results at 999);
  ;; 2. the demand guard drops derivations arriving from undemanded sources
  ;;    without losing any tuple of the ground row;
  ;; 3. demand stays timely when short and long paths rejoin (uneven diamond).
  (let [depth 1200
        anc-rule '[[(anc ?c ?a) [?c :parent ?a]]
                   [(anc ?c ?a) [?c :parent ?m] (anc ?m ?a)]]
        chain-db (d/db-with (db/empty-db {:parent {:db/valueType :db.type/ref
                                                   :db/cardinality :db.cardinality/one}})
                            (for [i (range 1 depth)] {:db/id (+ 17592186050000 i) :parent (+ 17592186050001 i)}))]
    (testing "ancestors of the head of a deep chain are complete"
      (is (= (dec depth)
             (count (d/q '[:find [?a ...] :in $ % ?h :where (anc ?h ?a)]
                         chain-db anc-rule 17592186050001)))))
    (testing "a ground argument bound deep inside the chain"
      (is (= 200
             (count (d/q '[:find [?a ...] :in $ % ?h :where (anc ?h ?a)]
                         chain-db anc-rule 17592186051000)))))
    (testing "derivations from undemanded side entities are guarded without loss"
      (let [noisy-db (d/db-with chain-db
                                (for [i (range 1 51)]
                                  {:db/id (+ 17592186060000 i) :parent (+ 17592186050000 i)}))]
        (is (= (dec depth)
               (count (d/q '[:find [?a ...] :in $ % ?h :where (anc ?h ?a)]
                           noisy-db anc-rule 17592186050001))))))
    (testing "uneven diamond: short and long paths to the same ancestor"
      (let [dia-db (d/db-with (db/empty-db {:parent {:db/valueType :db.type/ref
                                                     :db/cardinality :db.cardinality/many}})
                              [{:db/id 17592186050001 :parent [17592186050002 17592186050010]}
                               {:db/id 17592186050002 :parent 17592186050003}
                               {:db/id 17592186050010 :parent 17592186050011}
                               {:db/id 17592186050011 :parent 17592186050012}
                               {:db/id 17592186050012 :parent 17592186050003}
                               {:db/id 17592186050003 :parent 17592186050004}
                               {:db/id 17592186050004 :parent 17592186050005}])]
        (is (= #{17592186050002 17592186050003 17592186050004 17592186050005 17592186050010 17592186050011 17592186050012}
               (set (d/q '[:find [?a ...] :in $ % ?h :where (anc ?h ?a)]
                         dia-db anc-rule 17592186050001))))))))

(deftest test-rule-head-var-bound-only-by-caller
  ;; ?eps is a rule parameter no branch body binds — not range-restricted, so
  ;; its only possible value is the one the call site passed. The planner used
  ;; to rename head vars to the rule's own names without carrying that value in,
  ;; leaving the branch relation without a ?eps column and NPEing in the
  ;; fixpoint's dedup step (#897).
  (let [db [[17592186050001 :s "root"] [17592186050001 :p "isa"] [17592186050001 :o "Anchor"]
            [17592186050002 :s "root"] [17592186050002 :p "link"] [17592186050002 :o "b"]
            [17592186050003 :s "b"] [17592186050003 :p "link"] [17592186050003 :o "c"]
            [17592186050004 :s "c"] [17592186050004 :p "skip"] [17592186050004 :o "z"]]
        rules '[[(reachable ?anchor ?eps ?n)
                 [?e :s ?n] [?e :p "isa"] [?e :o ?anchor]]
                [(reachable ?anchor ?eps ?o)
                 [?e :s ?s] [?e :p ?ep] [?e :o ?o]
                 [(contains? ?eps ?ep)]
                 (reachable ?anchor ?eps ?s)]]
        query '[:find ?n :in $ % ?anchor ?eps :where (reachable ?anchor ?eps ?n)]]
    (testing "the passed-in edge set reaches the whole chain"
      (is (= #{["root"] ["b"] ["c"]} (d/q query db rules "Anchor" #{"link"}))))
    (testing "widening the passed-in set follows the extra edge kind"
      (is (= #{["root"] ["b"] ["c"] ["z"]} (d/q query db rules "Anchor" #{"link" "skip"}))))
    (testing "an empty set leaves only the anchored base case"
      (is (= #{["root"]} (d/q query db rules "Anchor" #{}))))))
(deftest test-recursive-rule-ground-output-arg
  ;; A recursive rule called with the ground argument on the OUTPUT side —
  ;; "who reaches X?" rather than "what does X reach?". Magic-set seeding fed
  ;; the demand value into the EAVT ENTITY slot, which walks edges the wrong
  ;; way: it looked up the target's OUTGOING edges and, finding none, seeded
  ;; an empty relation and the fixpoint died at iteration 0. Only the general
  ;; demand-restricted base evaluation handles this direction.
  (let [rules '[[(reach ?a ?b) [?a :friend ?b]]
                [(reach ?a ?b) [?a :friend ?x] (reach ?x ?b)]]
        db (d/db-with (db/empty-db {:friend {:db/valueType :db.type/ref
                                             :db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :friend [17592186050002]}
                       {:db/id 17592186050002 :friend [17592186050003 17592186050006]}
                       {:db/id 17592186050003 :friend [17592186050004]}
                       {:db/id 17592186050004 :friend [17592186050005]}
                       {:db/id 17592186050005}
                       {:db/id 17592186050006}])]
    (testing "ground output arg — including the chain end, which has no outgoing edge"
      (are [target res] (= res (set (d/q '[:find [?a ...] :in $ % ?B :where (reach ?a ?B)]
                                         db rules target)))
        17592186050002 #{17592186050001}
        17592186050003 #{17592186050001 17592186050002}
        17592186050005 #{17592186050001 17592186050002 17592186050003 17592186050004}
        17592186050006 #{17592186050001 17592186050002}))

    (testing "ground input arg keeps taking the point-lookup path"
      (are [source res] (= res (set (d/q '[:find [?b ...] :in $ % ?A :where (reach ?A ?b)]
                                         db rules source)))
        17592186050001 #{17592186050002 17592186050003 17592186050004 17592186050005 17592186050006}
        17592186050004 #{17592186050005}
        17592186050005 #{}))))

(deftest test-recursive-rule-demand-not-transitive-closure
  ;; Magic sets read the next round's demand out of the derived head tuples at
  ;; the head's other position. That is sound only when the values in that
  ;; column are the ones the recursion navigates to next — true for a linear
  ;; transitive closure, where the base case and the recursive step traverse the
  ;; SAME relation, and false in general.
  ;;
  ;; Here the base case yields city NAMES while the recursion walks :follows
  ;; between entities, so demand was seeded with strings, matched nothing, and
  ;; the fixpoint stopped with answers still underived — silently incomplete,
  ;; no error. See `lower/magic-demand-sound?`.
  (let [db (d/db-with (db/empty-db {:follows {:db/valueType :db.type/ref
                                              :db/cardinality :db.cardinality/many}
                                    :city {:db/cardinality :db.cardinality/one}})
                      [{:db/id 17592186050001 :follows [17592186050002]}
                       {:db/id 17592186050002 :follows [17592186050003] :city "berlin"}
                       {:db/id 17592186050003 :city "paris"}])
        rules '[[(sc ?a ?b) [?a :city ?b]]
                [(sc ?a ?b) [?a :follows ?t] (sc ?t ?b)]]]
    (testing "a ground input arg still reaches through the whole chain"
      ;; 1 has no :city of its own; it follows 2 (berlin), which follows 3 (paris)
      (are [source res] (= res (set (d/q '[:find [?b ...] :in $ % ?A :where (sc ?A ?b)]
                                         db rules source)))
        17592186050001 #{"berlin" "paris"}
        17592186050002 #{"berlin" "paris"}
        17592186050003 #{"paris"}))

    (testing "the ungrounded call is unaffected"
      (is (= #{[17592186050001 "berlin"] [17592186050001 "paris"] [17592186050002 "berlin"] [17592186050002 "paris"] [17592186050003 "paris"]}
             (set (d/q '[:find ?a ?b :in $ % :where (sc ?a ?b)] db rules)))))

    (testing "a rule whose recursive step walks a different edge than its base"
      ;; base links via :follows, recursion via :knows — the harvested column
      ;; holds :follows targets, which say nothing about where :knows leads.
      (let [db2 (d/db-with (db/empty-db {:follows {:db/valueType :db.type/ref
                                                   :db/cardinality :db.cardinality/many}
                                         :knows {:db/valueType :db.type/ref
                                                 :db/cardinality :db.cardinality/many}})
                           [{:db/id 17592186050001 :knows [17592186050002]}
                            {:db/id 17592186050002 :follows [17592186050003] :knows [17592186050003]}
                            {:db/id 17592186050003 :follows [17592186050004]}
                            {:db/id 17592186050004}])
            r '[[(p ?a ?b) [?a :follows ?b]]
                [(p ?a ?b) [?a :knows ?x] (p ?x ?b)]]]
        ;; 1 knows 2; 2 follows 3 -> p(1,3). 1 knows 2 knows 3; 3 follows 4 -> p(1,4).
        (is (= #{17592186050003 17592186050004} (set (d/q '[:find [?b ...] :in $ % ?A :where (p ?A ?b)] db2 r 17592186050001))))))))

(deftest test-recursive-rule-step-must-be-the-base-relation
  ;; `magic-demand-sound?`'s predecessors compared the recursive step to the
  ;; base case by renaming the propagated local to the call's threaded argument.
  ;; That rename is only meaningful under two conditions, and without them a
  ;; rule could be declared a transitive closure when it is not — deriving
  ;; tuples the rule does not entail.
  (let [db (d/db-with (db/empty-db {:e {:db/valueType :db.type/ref
                                        :db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :e [17592186050002]} {:db/id 17592186050002 :e [17592186050003]} {:db/id 17592186050003 :db/ident :n3}])]
    (testing "a recursive call whose propagated var the body never constrains"
      ;; ?x is unconstrained, so the second branch adds nothing over the first:
      ;; p is exactly :e, NOT its closure. Renaming ?x away made the branch
      ;; canonicalize to the base case and claim to be a closure of it.
      (let [rules '[[(p ?a ?b) [?a :e ?b]]
                    [(p ?a ?b) [?a :e ?b] (p ?x ?b)]]]
        (is (= #{[17592186050001 17592186050002] [17592186050002 17592186050003]}
               (set (d/q '[:find ?a ?b :in $ % :where (p ?a ?b)] db rules))))
        (is (= #{17592186050002} (set (d/q '[:find [?b ...] :in $ % :where (p 17592186050001 ?b)] db rules))))))

    (testing "a rename that would merge two distinct live variables"
      ;; ?b already occurs in the body, so rewriting ?x to ?b collapses two
      ;; different variables and the result no longer denotes the step.
      (let [rules '[[(p ?a ?b) [?a :e ?b]]
                    [(p ?a ?b) [?a :e ?x] [?a :e ?b] (p ?x ?b)]]]
        (is (= #{[17592186050001 17592186050002] [17592186050002 17592186050003]}
               (set (d/q '[:find ?a ?b :in $ % :where (p ?a ?b)] db rules))))))))

(deftest swapped-recursive-endpoint
  (let [graph (d/db-with (db/empty-db {:edge {:db/valueType :db.type/ref
                                              :db/cardinality :db.cardinality/many}})
                         [[:db/add 17592186050001 :edge 17592186050002] [:db/add 17592186050002 :edge 17592186050003]])
        rules '[[(r ?a ?b) [?a :edge ?b]]
                [(r ?a ?b) [?a :edge ?m] (r ?b ?m)]]]
    (is (= #{[17592186050001] [17592186050002]} (d/q '[:find ?v :in $ % :where (r 17592186050001 ?v)] graph rules)))))

(deftest grounded-edge-closure
  (let [graph (d/db-with (db/empty-db {})
                         [[:db/add 17592186050101 :from 1] [:db/add 17592186050101 :to 2]
                          [:db/add 17592186050102 :from 2] [:db/add 17592186050102 :to 1]
                          [:db/add 17592186050103 :from 2] [:db/add 17592186050103 :to 3]])
        base '[(r ?a ?b) [?edge :from ?a] [?edge :to ?b]]]
    (doseq [step '[[(r ?x ?y) [?e :from ?x] [?e :to ?m] (r ?m ?y)]
                   [(r ?x ?y) (r ?x ?m) [?e :from ?m] [?e :to ?y]]]]
      (let [rules [base step]]
        (is (= #{[1] [2] [3]} (d/q '[:find ?v :in $ % :where (r 1 ?v)] graph rules)))
        (is (= #{[1] [2]} (d/q '[:find ?v :in $ % :where (r ?v 3)] graph rules)))
        (is (empty? (d/q '[:find ?v :in $ % :where (r 3 ?v)] graph rules)))))))

#?(:clj
   (deftest grounded-closure-preserves-observable-output
     (let [graph (d/db-with (db/empty-db {})
                            [[:db/add 17592186050101 :from 10] [:db/add 17592186050101 :to 1.0M]
                             [:db/add 17592186050102 :from 10] [:db/add 17592186050102 :to 1.00M]])
           rules '[[(r ?x ?y) [?e :from ?x] [?e :to ?y]]
                   [(r ?x ?y) [?e :from ?x] [?e :to ?m] (r ?m ?y)]]]
       (is (= #{["1.0"] ["1.00"]}
              (d/q '[:find ?text :in $ % :where (r 10 ?v) [(str ?v) ?text]] graph rules))))))

(deftest test-recursive-rule-filtered-traversal
  ;; A filtered traversal — the step is a SUBSET of the base relation — is one
  ;; of the most common recursive shapes. Demand harvested from the base case is
  ;; then a superset of what the recursion needs, which is sound (a superset
  ;; only costs work), so this must keep working and keep its fast path.
  (let [db (d/db-with (db/empty-db {:e {:db/valueType :db.type/ref
                                        :db/cardinality :db.cardinality/many}
                                    :active {:db/cardinality :db.cardinality/one}})
                      [{:db/id 17592186050001 :e [17592186050002]}
                       {:db/id 17592186050002 :e [17592186050003] :active true}
                       {:db/id 17592186050003 :e [17592186050004] :active false}
                       {:db/id 17592186050004}])
        rules '[[(p ?a ?b) [?a :e ?b]]
                [(p ?a ?b) [?a :e ?x] [?x :active true] (p ?x ?b)]]]
    ;; 1->2 directly; 2 is active so 1 reaches 3; 3 is NOT active, so 4 is not
    ;; reachable from 1. 2->3 directly, and 3 inactive stops there.
    (is (= #{17592186050002 17592186050003} (set (d/q '[:find [?b ...] :in $ % :where (p 17592186050001 ?b)] db rules))))
    (is (= #{17592186050003} (set (d/q '[:find [?b ...] :in $ % :where (p 17592186050002 ?b)] db rules))))))

#?(:clj
   (deftest test-mutual-recursion-over-a-cycle
     ;; Mutual recursion over CYCLIC data. The compiled planner's semi-naive
     ;; fixpoint dedups per rule and converges; the reference engine's rule
     ;; solver does not terminate at all here, so it is asserted only on the
     ;; planner and run on a bounded thread.
     ;;
     ;; Found by widening the differential generator's dataset axis: its one
     ;; dataset was acyclic on :friend, so every mutual-recursion case
     ;; terminated and this was invisible. It matters because the reference
     ;; engine is both the differential oracle and the permanent fallback for
     ;; shapes the planner declines — a user on DATAHIKE_QUERY_PLANNER=false
     ;; hangs rather than gets a wrong answer.
     (let [db (d/db-with (db/empty-db {:friend {:db/valueType :db.type/ref
                                                :db/cardinality :db.cardinality/one}})
                         [{:db/id 17592186050100 :friend 17592186050101}
                          {:db/id 17592186050101 :friend 17592186050102}
                          {:db/id 17592186050102 :friend 17592186050100}])
           rules '[[(ehop ?a ?b) [?a :friend ?b]]
                   [(ehop ?a ?b) [?a :friend ?x] (ohop ?x ?b)]
                   [(ohop ?a ?b) [?a :friend ?x] (ehop ?x ?b)]]
           ;; Pin the engine: the base-engine CI job sets
           ;; DATAHIKE_QUERY_PLANNER=false, which would otherwise run these on
           ;; the very engine that does not terminate here.
           run (fn [q] (let [f (future (binding [dq/*disable-planner* false]
                                         (set (d/q q db rules))))
                             r (deref f 15000 ::timeout)]
                         (when (= r ::timeout) (future-cancel f))
                         r))]
       ;; every pair is reachable in a 3-cycle
       (is (= #{[17592186050100 17592186050100] [17592186050100 17592186050101] [17592186050100 17592186050102]
                [17592186050101 17592186050100] [17592186050101 17592186050101] [17592186050101 17592186050102]
                [17592186050102 17592186050100] [17592186050102 17592186050101] [17592186050102 17592186050102]}
              (run '[:find ?a ?b :in $ % :where (ehop ?a ?b)]))
           "planner terminates on mutual recursion over a cycle")
       (is (= #{17592186050100 17592186050101 17592186050102}
              (run '[:find [?b ...] :in $ % :where (ehop 17592186050100 ?b)]))
           "…and with a ground argument"))))

#?(:clj
   (deftest test-right-recursive-rule
     ;; A right-linear transitive closure — the recursive call comes FIRST in
     ;; the body:
     ;;   [(rr ?a ?b) [?a :friend ?b]]
     ;;   [(rr ?a ?b) (rr ?a ?x) [?x :friend ?b]]
     ;; The planner's semi-naive fixpoint evaluates this bottom-up and converges.
     ;; The reference engine expands the leading rule call before anything binds
     ;; it and does not terminate — on a THREE-entity ACYCLIC graph, so this is
     ;; not about cycles or size. Asserted on the planner only, on a bounded
     ;; thread.
     ;;
     ;; Found by adding a rule-shape axis to the differential generator: its five
     ;; rule sets were all left-linear, so this whole shape was untested.
     (let [db (d/db-with (db/empty-db {:friend {:db/valueType :db.type/ref
                                                :db/cardinality :db.cardinality/one}})
                         [{:db/id 17592186050001 :friend 17592186050002} {:db/id 17592186050002 :friend 17592186050003} {:db/id 17592186050003}])
           rules '[[(rr ?a ?b) [?a :friend ?b]]
                   [(rr ?a ?b) (rr ?a ?x) [?x :friend ?b]]]
           ;; Pin the engine: the base-engine CI job sets
           ;; DATAHIKE_QUERY_PLANNER=false, which would otherwise run these on
           ;; the very engine that does not terminate here.
           run (fn [q] (let [f (future (binding [dq/*disable-planner* false]
                                         (set (d/q q db rules))))
                             r (deref f 15000 ::timeout)]
                         (when (= r ::timeout) (future-cancel f))
                         r))]
       (is (= #{[17592186050001 17592186050002] [17592186050002 17592186050003] [17592186050001 17592186050003]} (run '[:find ?a ?b :in $ % :where (rr ?a ?b)]))
           "planner terminates on a right-recursive rule")
       (is (= #{17592186050002 17592186050003} (run '[:find [?b ...] :in $ % :where (rr 17592186050001 ?b)]))
           "…and with a ground argument"))))

(deftest test-recursive-rule-branch-body-with-several-clauses
  ;; A recursive rule whose BRANCH BODY has more than one clause takes the
  ;; fused scan+merge path, which emits its tuples as VECTORS (the scan
  ;; datom's five fields, extended by `conj` per merge) rather than as arrays
  ;; like a single-clause body does. The JVM projection dispatches on the
  ;; tuple's shape; the ClojureScript one used `aget` unconditionally, and
  ;; `aget` of a PersistentVector on JS is `undefined` rather than an error.
  ;; So on cljs every head var projected to nil and the rule answered
  ;; `[[nil nil]]` — a silent wrong answer on the DEFAULT engine there, since
  ;; the planner is on by default in ClojureScript.
  ;;
  ;; The clause count is what matters, not the encoding: a reified edge
  ;; (`[?e :edge/from ?x] [?e :edge/to ?y]`) and two independent clauses fail
  ;; identically, while the one-clause direct edge was always fine — which is
  ;; why this shape survived so long. Asserted on both platforms, against
  ;; hand-written closures.
  (let [db (d/db-with (db/empty-db {:sym {:db/cardinality :db.cardinality/one}
                                    :direct {:db/valueType :db.type/ref
                                             :db/cardinality :db.cardinality/many}
                                    :edge/from {:db/valueType :db.type/ref
                                                :db/cardinality :db.cardinality/one}
                                    :edge/to {:db/valueType :db.type/ref
                                              :db/cardinality :db.cardinality/one}})
                      [{:db/id 17592186050001 :sym "a" :direct [17592186050002]}
                       {:db/id 17592186050002 :sym "b" :direct [17592186050003]}
                       {:db/id 17592186050003 :sym "c" :direct [17592186050004]}
                       {:db/id 17592186050004 :sym "d"}
                       {:db/id 17592186050011 :edge/from 17592186050001 :edge/to 17592186050002}
                       {:db/id 17592186050012 :edge/from 17592186050002 :edge/to 17592186050003}
                       {:db/id 17592186050013 :edge/from 17592186050003 :edge/to 17592186050004}])
        closure #{[17592186050001 17592186050002] [17592186050001 17592186050003] [17592186050001 17592186050004] [17592186050002 17592186050003] [17592186050002 17592186050004] [17592186050003 17592186050004]}
        run (fn [q rules]
              (binding [dq/*disable-planner* false]
                (set (d/q q db rules))))]
    (testing "a two-clause (reified) branch body projects its head vars"
      (is (= closure
             (run '[:find ?a ?b :in $ % :where (r ?a ?b)]
                  '[[(r ?x ?y) [?e :edge/from ?x] [?e :edge/to ?y]]
                    [(r ?x ?y) [?e :edge/from ?x] [?e :edge/to ?m] (r ?m ?y)]]))))
    (testing "…with a ground argument, which post-filters the projected tuples"
      (is (= #{17592186050002 17592186050003 17592186050004}
             (run '[:find [?b ...] :in $ % :where (r 17592186050001 ?b)]
                  '[[(r ?x ?y) [?e :edge/from ?x] [?e :edge/to ?y]]
                    [(r ?x ?y) [?e :edge/from ?x] [?e :edge/to ?m] (r ?m ?y)]]))))
    (testing "two INDEPENDENT clauses fail the same way — it is the count, not reification"
      (is (= closure
             (run '[:find ?a ?b :in $ % :where (r ?a ?b)]
                  '[[(r ?x ?y) [?x :direct ?y] [?x :sym _]]
                    [(r ?x ?y) [?x :direct ?m] (r ?m ?y)]]))))
    (testing "the one-clause body that always worked still does"
      (is (= closure
             (run '[:find ?a ?b :in $ % :where (r ?a ?b)]
                  '[[(r ?x ?y) [?x :direct ?y]]
                    [(r ?x ?y) [?x :direct ?m] (r ?m ?y)]]))))))

(deftest test-recursive-rule-does-not-inherit-caller-relations
  ;; A rule's fixpoint computes the rule's relation INDEPENDENTLY of its call
  ;; site — the caller joins on the output vars afterwards. Letting a caller
  ;; relation into a branch body therefore does not merely restrict the search,
  ;; it restricts the ACCUMULATOR, and a right-recursive body reading that
  ;; accumulator for its second hop finds it empty and stops after one (#911).
  ;;
  ;; It is triggered by a NAME collision, but not with the call args: on the
  ;; recursive path every branch is renamed to the rule's OWN declared head vars
  ;; (`lower.cljc`, "we use the rule head vars … NOT the call-args"), so those
  ;; names are internal and ANY caller variable spelled like them is captured —
  ;; the call site need not mention it. `[?x :sym "a"] (r ?p ?q)` against
  ;; `[(r ?x ?y) …]` collides on the DECLARATION's ?x and was wrong; rename that
  ;; anchor and the same query was correct. That is why every existing rule test
  ;; missed it: they all happen to spell the caller differently, or pass a
  ;; ground argument. Both spellings are asserted below, so a name-dependent
  ;; regression cannot hide behind either one.
  ;;
  ;; One mechanism, three wrong answers — all asserted here, because a fix that
  ;; addressed only the first would look complete:
  ;;   * a right-recursive rule truncated to its first hop (a strict subset);
  ;;   * a caller relation over TWO head-var names made the rule return nothing;
  ;;   * at a second call site, the first call's result restricted the next
  ;;     rule's accumulator, degenerating `(r ?x ?y) (s ?x ?b)` into `r ⋈ s`.
  ;;
  ;; The answers are hand-written transitive closures, not another engine's
  ;; output: the wrong answer here is a strict SUBSET with no error raised, so
  ;; an oracle that shares the fault would agree with it.
  (let [db (d/db-with (db/empty-db {:sym {:db/cardinality :db.cardinality/one}
                                    :direct {:db/valueType :db.type/ref
                                             :db/cardinality :db.cardinality/many}
                                    :edge/from {:db/valueType :db.type/ref
                                                :db/cardinality :db.cardinality/one}
                                    :edge/to {:db/valueType :db.type/ref
                                              :db/cardinality :db.cardinality/one}})
                      ;; a->b->c->d, plus the same edges reified as edge entities
                      [{:db/id 17592186050001 :sym "a" :direct [17592186050002]}
                       {:db/id 17592186050002 :sym "b" :direct [17592186050003]}
                       {:db/id 17592186050003 :sym "c" :direct [17592186050004]}
                       {:db/id 17592186050004 :sym "d"}
                       {:db/id 17592186050011 :edge/from 17592186050001 :edge/to 17592186050002}
                       {:db/id 17592186050012 :edge/from 17592186050002 :edge/to 17592186050003}
                       {:db/id 17592186050013 :edge/from 17592186050003 :edge/to 17592186050004}])
        ;; right-recursive: the recursive call is LAST, so the second hop is the
        ;; one that reads the accumulator
        direct-rules  '[[(r ?x ?y) [?x :direct ?y]]
                        [(r ?x ?y) [?x :direct ?m] (r ?m ?y)]]
        reified-rules '[[(r ?x ?y) [?e :edge/from ?x] [?e :edge/to ?y]]
                        [(r ?x ?y) [?e :edge/from ?x] [?e :edge/to ?m] (r ?m ?y)]]
        ;; Pin the engine, as the two right-recursive tests above do: the
        ;; base-engine CI job sets DATAHIKE_QUERY_PLANNER=false, and the
        ;; relational engine expands a right-recursive rule call before
        ;; anything binds it, so it does not terminate on these shapes. This
        ;; fix is in the planner, so the planner is what must answer here.
        ;; Bounded on a future (clj) so a regression fails instead of hanging
        ;; the job; cljs has the planner on by default and no futures.
        syms (fn [q rules]
               #?(:clj (let [f (future (binding [dq/*disable-planner* false]
                                         (set (d/q q db rules))))
                             r (deref f 15000 ::timeout)]
                         (when (= r ::timeout) (future-cancel f))
                         r)
                  :cljs (binding [dq/*disable-planner* false]
                          (set (d/q q db rules)))))]
    ;; Both encodings are asserted on both platforms. The reified one was
    ;; JVM-only for a while: on cljs the planner answered a reified-edge
    ;; recursive rule with a single all-nil tuple, because a branch body with
    ;; more than one clause emits VECTOR tuples and the cljs projection read
    ;; them with `aget` (which is `undefined`, not an error, on a
    ;; PersistentVector). Fixed — see `execute-recursive-rule`.
    (doseq [[label rules] [["direct edge" direct-rules]
                           ["reified edge" reified-rules]]]
      (testing label
        ;; the caller's ?x collides with the rule's head var ?x
        (is (= #{"b" "c" "d"}
               (syms '[:find [?s ...] :in $ %
                       :where [?x :sym "a"] (r ?x ?y) [?y :sym ?s]]
                     rules))
            (str label " — full closure when the caller's var collides with a head var"))
        ;; …the same query with the caller's vars renamed. Both spellings must
        ;; agree; on the bug only this one was right.
        (is (= #{"b" "c" "d"}
               (syms '[:find [?s ...] :in $ %
                       :where [?p :sym "a"] (r ?p ?q) [?q :sym ?s]]
                     rules))
            (str label " — …and the variable-renamed twin agrees"))
        ;; the rule call comes FIRST, so nothing has bound ?x when it runs
        (is (= #{"b" "c" "d"}
               (syms '[:find [?s ...] :in $ %
                       :where (r ?x ?y) [?y :sym ?s] [?x :sym "a"]]
                     rules))
            (str label " — full closure when the call precedes what binds it"))
        ;; the rule's own relation, unrestricted: every reachable pair
        (is (= #{["a" "b"] ["a" "c"] ["a" "d"]
                 ["b" "c"] ["b" "d"] ["c" "d"]}
               (syms '[:find ?sx ?sy :in $ %
                       :where (r ?x ?y) [?x :sym ?sx] [?y :sym ?sy]]
                     rules))
            (str label " — the whole relation"))
        ;; THE ACTUAL TRIGGER: the anchor is spelled like the rule's DECLARED
        ;; head var ?x while the call args are ?p/?q, so the call site never
        ;; mentions the colliding variable. The renamed twin above renames the
        ;; anchor too and so does not cover this.
        (is (= #{"b" "c" "d"}
               (syms '[:find [?s ...] :in $ %
                       :where [?x :sym "a"] (r ?p ?q) [?q :sym ?s]]
                     rules))
            (str label " — a caller var colliding with a DECLARED head var,"
                 " though the call site never names it"))
        ;; a caller relation over TWO head-var names: joined against the rule's
        ;; whole relation, this returned nothing at all
        (is (= #{"b" "c" "d"}
               (syms '[:find [?s ...] :in $ %
                       :where [?x :sym ?y] (r ?a ?b) [?b :sym ?s]]
                     rules))
            (str label " — a two-column caller relation over both head-var names"))))
    (testing "a branch body is not planned believing outer variables are bound"
      ;; The plan-time half of the same capture. A body's ops were ordered
      ;; believing the OUTER scope's bindings held, and a head var spelled like
      ;; an outer var looked bound from clause zero — so `[(str ?y) ?t]` was
      ;; cost-ordered AHEAD of the pattern that binds ?y. While bodies still
      ;; inherited caller relations that belief was accidentally satisfied;
      ;; once they stopped, it raised "Cannot resolve any more clauses" at
      ;; execute time. A branch is now planned believing only the head vars the
      ;; call site actually supplies — the pass-through ones.
      (let [fn-rules '[[(r ?x ?y) [?x :direct ?y] [(str ?y) ?t] [(some? ?t)]]
                       [(r ?x ?y) [?x :direct ?m] (r ?m ?y) [(str ?y) ?t] [(some? ?t)]]]]
        (is (= #{"a" "b" "c"}
               (syms '[:find [?s ...] :in $ %
                       :where [?y :sym "d"] (r ?p ?y) [?p :sym ?s]]
                     fn-rules))
            "a function op on a head var spelled like an outer var")
        (is (= #{"a" "b" "c"}
               (syms '[:find [?s ...] :in $ %
                       :where [?w :sym "d"] (r ?p ?w) [?p :sym ?s]]
                     fn-rules))
            "…and the non-colliding spelling agrees")))
    (testing "a caller-supplied parameter still reaches the body"
      ;; The counterweight: pass-through head vars (#897) ARE bound from the
      ;; call site, so narrowing what a branch believes must not narrow them
      ;; away — `?eps` is bound by no body, and a predicate over it has to stay
      ;; placeable.
      (let [pt-rules '[[(reach ?anchor ?eps ?n)
                        [?anchor :direct ?n] [(contains? ?eps ?n)]]
                       [(reach ?anchor ?eps ?o)
                        (reach ?anchor ?eps ?s) [?s :direct ?o] [(contains? ?eps ?o)]]]]
        (is (= #{"b" "c"}
               ;; pinned for the same reason as `syms` above — the recursive
               ;; call leads this branch too
               (binding [dq/*disable-planner* false]
                 (set (d/q '[:find [?s ...] :in $ % ?eps
                             :where (reach 17592186050001 ?eps ?n) [?n :sym ?s]]
                           db pt-rules #{17592186050002 17592186050003}))))
            "a pass-through head var is still supplied by the caller")))
    (testing "a second call site does not inherit the first call's result"
      ;; `(r …)`'s result relation is itself spelled with head-var names, so it
      ;; was captured by the NEXT rule's branch bodies: `s` was restricted to
      ;; pairs already in `r` rather than computing its own relation.
      (let [two-rules '[[(r ?x ?y) [?x :direct ?y]]
                        [(r ?x ?y) [?x :direct ?m] (r ?m ?y)]
                        [(s ?x ?y) [?x :direct ?y]]
                        [(s ?x ?y) [?x :direct ?m] (s ?m ?y)]]]
        (is (= #{"b" "c" "d"}
               (syms '[:find [?s ...] :in $ %
                       :where [?x :sym "a"] (r ?x ?y) (s ?x ?b) [?b :sym ?s]]
                     two-rules))
            "the second rule computes its own relation")))))

(deftest test-recursive-rule-fixpoint-is-cancelable
  ;; The semi-naive fixpoint had no cancellation check, so `:cancel` — which
  ;; every other scan in `query.execute` consults — could not stop a recursive
  ;; rule. Nothing could: a rule whose recursion is unbounded wedged the caller
  ;; with no way out.
  ;;
  ;; That matters because the engine accepts rules Datalog would reject. A head
  ;; var no body binds (#897) makes a rule UNSAFE — its relation is infinite in
  ;; that argument — and a body that CONSTRUCTS the value it recurses on
  ;; (`[(dec ?budget) ?b2]`) can derive new values forever. Termination is then
  ;; undecidable, so the guarantee cannot be "we always finish"; it has to be
  ;; "you can always stop us".
  ;;
  ;; Asserted with a pre-set flag rather than a racing watchdog so it cannot
  ;; flake in CI. (Interruption mid-fixpoint was verified separately: a closure
  ;; taking 189 ms warm was cancelled at 8 ms and raised in 9 ms.)
  (let [db (d/db-with (db/empty-db {:next {:db/valueType :db.type/ref
                                           :db/cardinality :db.cardinality/many}})
                      (mapv (fn [i] {:db/id (+ 17592186050001 i) :next (+ 17592186050002 i)}) (range 8)))
        rules '[[(tc ?a ?b) [?a :next ?b]]
                [(tc ?a ?b) [?a :next ?m] (tc ?m ?b)]]
        q '[:find (count ?b) :in $ % :where (tc ?a ?b)]
        pairs-q '[:find ?a ?b :in $ % :where (tc ?a ?b)]]
    (testing "a pre-set cancel flag stops the fixpoint"
      ;; Asserted on BOTH engines. The planner's semi-naive fixpoint and the
      ;; relational engine's top-down rule solver each had no cancellation
      ;; check, and both need one: the planner declines rules whose recursion it
      ;; cannot bound TO the relational solver, so an uninterruptible solver
      ;; would just move the wedge rather than remove it.
      (doseq [disable-planner? [false true]]
        (is (thrown-with-msg?
             #?(:clj clojure.lang.ExceptionInfo :cljs js/Error) #"canceled"
             (binding [dq/*disable-planner* disable-planner?]
               (dq/q {:query q :args [db rules] :cancel (volatile! true)})))
            (str "cancelable with *disable-planner* " disable-planner?))))
    (testing "…and without one the rule still answers"
      ;; chain of 9 nodes ⇒ the transitive closure is every ordered pair
      ;; i<j, i.e. C(9,2) = 36. (`(count ?b)` alone would count DISTINCT
      ;; ?b values — 8 — since a bare aggregate projects onto its own var.)
      (is (= 36 (count (dq/q {:query pairs-q :args [db rules]}))))
      (is (= [[8]] (dq/q {:query q :args [db rules]}))
          "…and the bare aggregate counts the 8 distinct reachable nodes"))))

(deftest test-recursive-rule-transformed-caller-arg
  ;; #918. A head var no rule body binds takes its value from the call site
  ;; (#897), so the fixpoint accumulator's column for it holds exactly the one
  ;; value the caller passed. A self-call that passes a DIFFERENT value there —
  ;; `(reachable ?head ?prev ?b2)` with `?b2` = `(dec ?budget)` — asks the
  ;; accumulator for a value it was never filled with, so the recursion advanced
  ;; AT MOST ONE level whatever the data, and answered with a silent subset.
  ;;
  ;; Such a var is now demand: the call site supplies the first value, each
  ;; lookup contributes the next, base branches are re-seeded per demanded
  ;; value. Expectations are hand-written closures — `reachable(h,l,b)` iff
  ;; `dist(h,l) <= b` — because the wrong answer is a subset with no error, and
  ;; because the *caller's* variables are deliberately named like the rule's own
  ;; head vars here: that name collision const-folded the budget into the body
  ;; and defeated the demand relation until `:consts` were scoped out too, so a
  ;; test using different names would pass while the bug remained.
  (let [db (d/db-with (db/empty-db {:next {:db/valueType :db.type/ref
                                           :db/cardinality :db.cardinality/many}})
                      ;; 1 -> 2 -> 3 -> 4, plus a branch 1 -> 5
                      [{:db/id 17592186050001 :next [17592186050002 17592186050005]} {:db/id 17592186050002 :next [17592186050003]} {:db/id 17592186050003 :next [17592186050004]}])
        rules '[[(reachable ?head ?link ?budget) [(identity ?head) ?link]]
                [(reachable ?head ?link ?budget) [(> ?budget 0)] [(dec ?budget) ?b2]
                 [?prev :next ?link] (reachable ?head ?prev ?b2)]]
        reach (fn [budget]
                (binding [dq/*disable-planner* false]
                  (set (d/q '[:find [?link ...] :in $ % ?head ?budget
                              :where (reachable ?head ?link ?budget)]
                            db rules 17592186050001 budget))))]
    (testing "the recursion reaches as far as the budget allows"
      (is (= #{17592186050001} (reach 0)) "no hops")
      (is (= #{17592186050001 17592186050002 17592186050005} (reach 1)) "one hop")
      (is (= #{17592186050001 17592186050002 17592186050005 17592186050003} (reach 2)) "two hops")
      (is (= #{17592186050001 17592186050002 17592186050005 17592186050003 17592186050004} (reach 3)) "three hops — the whole graph")
      (is (= #{17592186050001 17592186050002 17592186050005 17592186050003 17592186050004} (reach 9)) "a budget past the diameter adds nothing"))))

(deftest test-recursive-rule-demand-across-scc-and-non-linear-bodies
  ;; The demand is harvested where a self-call reads the accumulator, so it has
  ;; to be complete for bodies with MORE than one self-call and for rules whose
  ;; recursion crosses an SCC boundary — otherwise the fix would trade one
  ;; silent subset for a subtler one.
  (let [db (d/db-with (db/empty-db {:next {:db/valueType :db.type/ref
                                           :db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :next [17592186050002]} {:db/id 17592186050002 :next [17592186050003]}
                       {:db/id 17592186050003 :next [17592186050004]} {:db/id 17592186050004 :next [17592186050005]}])
        run (fn [q rules args]
              (binding [dq/*disable-planner* false]
                (set (apply d/q q db rules args))))]
    (testing "mutual recursion: transformed in one rule, passed through in the other"
      (is (= #{17592186050001 17592186050002 17592186050003 17592186050004 17592186050005}
             (run '[:find [?l ...] :in $ % ?h ?bud :where (p ?h ?l ?bud)]
                  '[[(p ?head ?link ?budget) [(identity ?head) ?link]]
                    [(p ?head ?link ?budget) [(> ?budget 0)] [(dec ?budget) ?b2]
                     (q ?head ?link ?b2)]
                    [(q ?head ?link ?budget) [?prev :next ?link] (p ?head ?prev ?budget)]]
                  [17592186050001 4]))))
    (testing "non-linear: two self-calls in one body, composing half-budget paths"
      ;; base = one edge, step = two paths of budget-1, so budget b covers
      ;; 1..2^b hops. b=2 covers the 4-edge chain.
      (is (= #{17592186050002 17592186050003 17592186050004 17592186050005}
             (run '[:find [?l ...] :in $ % ?h ?bud :where (r ?h ?l ?bud)]
                  '[[(r ?head ?link ?budget) [?head :next ?link]]
                    [(r ?head ?link ?budget) [(> ?budget 0)] [(dec ?budget) ?b2]
                     (r ?head ?mid ?b2) (r ?mid ?link ?b2)]]
                  [17592186050001 2]))))
    (testing "an unbounded transformed arg is answered, not silently truncated"
      ;; Nothing constrains ?budget, so no bottom-up evaluation of this rule
      ;; terminates — demand would grow forever after the facts stop. It is
      ;; handed to the relational engine, whose top-down search the DATA bounds.
      (is (= #{17592186050001 17592186050002 17592186050003 17592186050004 17592186050005}
             (run '[:find [?l ...] :in $ % ?h ?bud :where (u ?h ?l ?bud)]
                  '[[(u ?head ?link ?budget) [(identity ?head) ?link]]
                    [(u ?head ?link ?budget) [(dec ?budget) ?b2]
                     [?prev :next ?link] (u ?head ?prev ?b2)]]
                  [17592186050001 9]))))))

(defn- on-both-engines
  "Assert `expected` from the base engine AND the planner. An absolute answer
   rather than engine agreement: several cases below were wrong on BOTH."
  [expected query & inputs]
  (doseq [disable? [true false]]
    (is (= expected
           (binding [dq/*disable-planner* disable?
                     dq/*query-result-cache?* false]
             (set (apply d/q query inputs))))
        (if disable? "base engine" "planner"))))

(deftest test-variable-passed-twice-to-a-rule-call
  ;; Passing one variable in two argument positions, `(selfie ?e ?e)`, says the
  ;; two arguments are EQUAL. Both engines substitute the call's arguments for
  ;; the head parameters, so the body's distinct `[?a :friend ?b]` became
  ;; `[?e :friend ?e]` — a pattern with a repeated variable, which nothing
  ;; unifies once the query-level rewrite has already run. The planner answered
  ;; "every entity with a friend", the base engine too whenever ?e was unbound
  ;; at the call.
  ;;
  ;; Only Ivan is his own friend. Bob and Carl are each other's, so they reach
  ;; themselves through the recursive rule. Oleg is his own ENEMY.
  (let [db (d/db-with (db/empty-db {:friend {:db/valueType :db.type/ref
                                             :db/cardinality :db.cardinality/many}
                                    :enemy {:db/valueType :db.type/ref
                                            :db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :name "Ivan" :tag "x" :friend 17592186050001}
                       {:db/id 17592186050002 :name "Oleg" :tag "x" :friend 17592186050003 :enemy 17592186050002}
                       {:db/id 17592186050003 :name "Petr" :tag "y" :friend 17592186050005}
                       {:db/id 17592186050004 :name "Bob" :tag "x" :friend 17592186050005}
                       {:db/id 17592186050005 :name "Carl" :friend 17592186050004}])
        rules '[[(selfie ?a ?b) [?a :friend ?b]]
                [(selfie2 ?a ?b) (selfie ?a ?b)]
                [(tagged ?a ?t ?b) [?a :friend ?b] [?a :tag ?t]]
                [(reach ?a ?b) [?a :friend ?b]]
                [(reach ?a ?b) [?a :friend ?c] (reach ?c ?b)]
                [(fe ?a ?b) (or-join [?a ?b] [?a :friend ?b] [?a :enemy ?b])]
                [(nf ?a ?b) [?a :name] [?b :name] (not-join [?a ?b] [?a :friend ?b])]
                [(blank3 ?a ?b ?c) [?a :friend ?b] [?a :tag ?c]]]
        everyone #{17592186050001 17592186050002 17592186050003 17592186050004 17592186050005}]
    (testing "a non-recursive rule"
      (on-both-engines #{17592186050001} '[:find [?e ...] :in $ % :where (selfie ?e ?e)] db rules)
      (on-both-engines #{17592186050001} '[:find [?e ...] :in $ % :where [?e :name] (selfie ?e ?e)] db rules)
      (on-both-engines #{17592186050001} '[:find [?e ...] :in $ % ?e :where (selfie ?e ?e)] db rules 17592186050001)
      (on-both-engines #{} '[:find [?e ...] :in $ % ?e :where (selfie ?e ?e)] db rules 17592186050004))
    (testing "mixed with a constant, a fresh variable and a blank"
      (on-both-engines #{17592186050001} '[:find [?e ...] :in $ % :where (tagged ?e "x" ?e)] db rules)
      (on-both-engines #{[17592186050001 "x"]} '[:find ?e ?t :in $ % :where (tagged ?e ?t ?e)] db rules)
      (on-both-engines #{17592186050001} '[:find [?e ...] :in $ % :where (blank3 ?e ?e _)] db rules))
    (testing "through a nested rule call"
      (on-both-engines #{17592186050001} '[:find [?e ...] :in $ % :where (selfie2 ?e ?e)] db rules))
    (testing "a recursive rule"
      (on-both-engines #{17592186050001 17592186050004 17592186050005} '[:find [?e ...] :in $ % :where (reach ?e ?e)] db rules)
      (on-both-engines #{17592186050001 17592186050004 17592186050005} '[:find [?e ...] :in $ % :where [?e :name] (reach ?e ?e)] db rules)
      ;; With nothing bound, neither the rule nor the appended equality is
      ;; runnable, and the planner emitted whichever a hash set listed first.
      ;; The identity first raised "Cannot resolve any more clauses". Op hashes
      ;; depend on variable names, so try a few spellings.
      (doseq [v '[?a ?b ?c ?d ?x ?y ?z ?p ?q ?r ?s ?t]]
        (on-both-engines #{17592186050001 17592186050004 17592186050005} [:find [v '...] :in '$ '% :where (list 'reach v v)] db rules)))
    (testing "a rule whose body is a disjunction or a negation"
      (on-both-engines #{17592186050001 17592186050002} '[:find [?e ...] :in $ % :where (fe ?e ?e)] db rules)
      (on-both-engines #{17592186050002 17592186050003 17592186050004 17592186050005} '[:find [?e ...] :in $ % :where (nf ?e ?e)] db rules))
    (testing "a call inside not, not-join and or"
      (on-both-engines #{17592186050002 17592186050003 17592186050004 17592186050005}
                       '[:find [?e ...] :in $ % :where [?e :name] (not (selfie ?e ?e))] db rules)
      (on-both-engines #{17592186050002 17592186050003 17592186050004 17592186050005}
                       '[:find [?e ...] :in $ % :where [?e :name] (not-join [?e] (selfie ?e ?e))]
                       db rules)
      (on-both-engines #{17592186050002 17592186050003}
                       '[:find [?e ...] :in $ % :where [?e :name] (not (reach ?e ?e))] db rules)
      (on-both-engines #{17592186050001 17592186050003}
                       '[:find [?e ...] :in $ % :where [?e :name] (or (selfie ?e ?e) [?e :tag "y"])]
                       db rules))
    (testing "an equality written out after a call inside a negation"
      ;; The planner ordered the identity ahead of the rule call that binds ?e,
      ;; which is fine where the negation is seeded with the outer ?e but not on
      ;; the fused path, which runs it unseeded: "Cannot resolve any more clauses".
      ;; The pattern has to bind ?n for this query to take that path.
      (on-both-engines #{["Oleg"] ["Petr"] ["Bob"] ["Carl"]}
                       '[:find ?n :in $ % :where
                         [?e :name ?n] (not-join [?e] (selfie ?e ?f) [(identity ?e) ?f])]
                       db rules))))

(deftest required-rule-inputs
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050010 :kw :a :kw2 :a :edge 17592186050011}
                       {:db/id 17592186050011 :kw :b :kw2 :c :edge 17592186050012}])
        rules '[[(same [?k]) [?x :kw2 ?k]]]
        reach '[[(reach [?x] ?y) [?x :edge ?y]]
                [(reach [?x] ?y) [?x :edge ?z] (reach ?z ?y)]]]
    (doseq [disable? [false true]]
      (binding [dq/*disable-planner* disable? dq/*query-result-cache?* false]
        (testing "a required parameter consumes a caller binding in either clause order"
          (doseq [where ['[[?e :kw ?k] (same ?k)] '[(same ?k) [?e :kw ?k]]]]
            (is (= #{[17592186050010 :a]} (d/q {:find '[?e ?k] :in '[$ %] :where where} db rules))))
          (is (= #{[:a]} (d/q '[:find ?k :in $ % [?k ...] :where (same ?k)]
                              db rules [:a :b]))))
        (testing "a body cannot supply its own caller input"
          (is (thrown-with-msg? Throwable #"[Bb]indings|Cannot resolve"
                                (d/q '[:find ?k :in $ % :where (same ?k)] db rules)))
          (is (= #{[:a] [:c]} (d/q '[:find ?k :in $ % :where (same ?k)] db
                                   '[[(same ?k) [?x :kw2 ?k]]]))))
        (testing "nested calls obey the same input contract"
          (is (= #{[:a]} (d/q '[:find ?k :in $ % :where (outer ?k)] db
                              (conj rules '[(outer ?k) (same ?k) [?e :kw ?k]]))))
          (is (thrown-with-msg? Throwable #"[Bb]indings|Cannot resolve"
                                (d/q '[:find ?k :in $ % :where (outer ?k)] db
                                     (conj rules '[(outer ?k) (same ?k)])))))
        (testing "a compound clause waits for its nested rule call"
          (doseq [clause '[(and (same ?k))
                           (or (same ?k) (same ?k))
                           (or-join [?k] (same ?k) (same ?k))]]
            (is (= #{[:a]} (d/q {:find '[?k] :in '[$ %] :where [clause '[?e :kw ?k]]}
                                db rules)))
            (is (thrown-with-msg? Throwable #"[Bb]indings|Cannot resolve"
                                  (d/q {:find '[?k] :in '[$ %] :where [clause '[(some? ?k)]]} db rules)))))
        (testing "a predicate waits for a deferred rule's result"
          (is (= #{[17592186050012] [17592186050013]} (d/q '[:find ?r :in $ % :where (outer ?r)] db
                                                           '[[(outer ?r) (step ?k ?r) [(pos? ?r)] [_ :edge ?k]]
                                                             [(step [?k] ?r) [(inc ?k) ?r]]]))))
        (testing "an output used as a recursive input needs a caller or body producer"
          (let [rules '[[(r [?x] ?y) [?x :edge ?y]]
                        [(r [?x] ?y) (r ?y ?z) [?x :edge ?z]]]]
            (is (thrown-with-msg? Throwable #"[Bb]indings|Cannot resolve"
                                  (d/q '[:find ?y :in $ % :where (r 17592186050010 ?y)] db rules)))))
        (testing "a filter of a recursive result does not require that result from the caller"
          (let [rules '[[(r [?x] ?y ?z) [?x :edge ?y] [(identity ?y) ?z]]
                        [(r [?x] ?y ?z) [?x :kw :a] (r ?y 17592186050012 ?z) [(pos? ?z)]]]]
            (is (= #{[17592186050011] [17592186050012]} (d/q '[:find ?z :in $ % :where (r 17592186050010 17592186050011 ?z)] db rules)))))
        (testing "two recursive lookups cannot seed each other's required inputs"
          (is (thrown-with-msg? Throwable #"[Bb]indings|Cannot resolve"
                                (d/q '[:find ?y :in $ % :where (r 17592186050010 ?y)] db
                                     '[[(r [?x] ?y) [?x :edge ?y]]
                                       [(r [?x] ?y) (r ?a ?b) (r ?b ?a) [?x :kw ?y]]]))))
        (testing "branches agree on total arity as well as required inputs"
          (is (thrown-with-msg? Throwable #"Inconsistent rule signature"
                                (d/q '[:find ?y :in $ % :where (r 17592186050010 ?y)] db
                                     '[[(r [?x] ?y) [?x :edge ?y]]
                                       [(r [?x] ?y ?z) [?x :kw ?y] [?x :edge ?z]]]))))
        (testing "the enclosing conjunction can supply a nested call's input"
          (is (= #{[:a]} (d/q '[:find ?k :in $ % :where (outer ?k) [?e :kw ?k]] db
                              (conj rules '[(outer ?k) (same ?k)])))))
        (testing "a recursive accumulator cannot introduce a required local input"
          (is (thrown-with-msg? Throwable #"[Bb]indings|Cannot resolve"
                                (d/q '[:find ?y :in $ % :where (reach 17592186050010 ?y)] db
                                     '[[(reach [?x] ?y) [?x :edge ?y]]
                                       [(reach [?x] ?y) (reach ?missing ?y) [?x :edge _]]]))))
        (testing "required arguments may repeat and functions may consume them"
          (is (= #{[20]} (d/q '[:find ?v :in $ % ?n :where (sum ?n ?n ?v)] db
                              '[[(sum [?x ?y] ?v) [(+ ?x ?y) ?v]]] 10))))
        (testing "a recursive call consumes the value produced by its edge"
          (is (= #{[17592186050011] [17592186050012]} (d/q '[:find ?y :in $ % :where (reach 17592186050010 ?y)] db reach))))
        (testing "a left-recursive fixpoint threads the required input"
          (is (= #{[17592186050011] [17592186050012]} (d/q '[:find ?y :in $ % :where (reach 17592186050010 ?y)] db
                                                           '[[(reach [?x] ?y) [?x :edge ?y]]
                                                             [(reach [?x] ?y) (reach ?x ?z) [?z :edge ?y]]]))))
        (testing "a nested call's ground input is local to that invocation"
          (is (= #{[11 22]} (d/q '[:find ?a ?b :in $ % :where (outer 11 ?a ?b)] db
                                 '[[(outer [?x] ?a ?b) (inner 22 ?b) [(identity ?x) ?a]]
                                   [(inner [?x] ?v) [(identity ?x) ?v]]]))))))))

(deftest positive-recursion-fixpoint
  (let [db (d/db-with (db/empty-db {:edge {:db/valueType :db.type/ref
                                           :db/cardinality :db.cardinality/many}})
                      [[:db/add 17592186050010 :edge 17592186050011] [:db/add 17592186050011 :edge 17592186050012]
                       [:db/add 17592186050012 :edge 17592186050010] [:db/add 17592186050012 :edge 17592186050013]
                       [:db/add 17592186050020 :edge 17592186050021]])
        query '[:find ?root ?y :in $ % [?root ...] :where (reach ?root ?y)]
        expected #{[17592186050010 17592186050010] [17592186050010 17592186050011] [17592186050010 17592186050012] [17592186050010 17592186050013] [17592186050020 17592186050021]}]
    (doseq [disable? [false true]
            head '[(reach ?x ?y) (reach [?x] ?y)]
            body '[[[?x :edge ?z] (reach ?z ?y)]
                   [(reach ?x ?z) [?z :edge ?y]]
                   [(reach ?x ?z) (reach ?z ?y)]]]
      (binding [dq/*disable-planner* disable? dq/*query-result-cache?* false]
        (is (= expected
               (d/q query db [[head '[?x :edge ?y]] (into [head] body)] [17592186050010 17592186050020 17592186050013])))))
    (binding [dq/*disable-planner* true]
      (testing "mutual calls propagate answers through both predicates"
        (is (= expected
               (d/q query db '[[(reach ?x ?y) [?x :edge ?y]]
                               [(reach ?x ?y) (step ?x ?y)]
                               [(step ?x ?y) (reach ?x ?z) [?z :edge ?y]]] [17592186050010 17592186050020 17592186050013]))))
      (testing "an ordinary rule can supply the base branch"
        (is (= expected
               (d/q query db '[[(link ?x ?y) [?x :edge ?y]]
                               [(reach ?x ?y) (link ?x ?y)]
                               [(reach ?x ?y) (reach ?x ?z) (link ?z ?y)]] [17592186050010 17592186050020 17592186050013]))))
      (testing "calls on two sources keep their own answers"
        (let [other (d/db-with (db/empty-db) [[:db/add 17592186050010 :edge 17592186050014]])
              rules '[[(reach ?x ?y) [?x :edge ?y]]
                      [(reach ?x ?y) (reach ?x ?z) [?z :edge ?y]]]]
          (is (= #{[17592186050010 17592186050014] [17592186050011 17592186050014] [17592186050012 17592186050014] [17592186050013 17592186050014]}
                 (d/q '[:find ?a ?b :in $ $other %
                        :where (reach 17592186050010 ?a) ($other reach 17592186050010 ?b)]
                      db other rules)))))
      (testing "a component with no seed reaches the empty fixpoint"
        (is (= #{} (d/q query db '[[(reach ?x ?y) (reach ?x ?z) [?z :edge ?y]]]
                        [17592186050010 17592186050020])))))))

(deftest positive-recursion-preserves-bindings
  (binding [dq/*disable-planner* true dq/*query-result-cache?* false]
    (let [rules '[[(r ?x ?v) [?x :a ?v]]
                  [(r ?x ?v) [?x :b ?v]]
                  [(r ?x ?v) (r ?x ?v)]]]
      (is (= #{[true] [false]}
             (d/q '[:find ?shape :in $ % ?inspect :where (r 1 ?v) [(?inspect ?v) ?shape]]
                  [[1 :a [1]] [1 :b '(1)]] rules vector?)))
      #?(:clj
         (let [a (Long. 1024) b (Long. 1024)]
           (doseq [source [[[17592186050001 :a a] [17592186050001 :b b]]
                           (d/db-with (db/empty-db) [[:db/add 17592186050001 :a a] [:db/add 17592186050001 :b b]])]]
             (is (= #{[true] [false]}
                    (d/q '[:find ?same :in $ % ?inspect :where (r 17592186050001 ?v) [(?inspect ?v) ?same]]
                         source rules #(identical? a %)))))))
      #?(:clj
         (is (= #{["1.0"] ["1.00"]}
                (d/q '[:find ?text :in $ % :where (r 17592186050001 ?v) [(str ?v) ?text]]
                     (d/db-with (db/empty-db) [[:db/add 17592186050001 :a 1.0M] [:db/add 17592186050001 :b 1.00M]])
                     rules)))))
    #?(:clj
       (let [a (byte-array [1]) b (byte-array [1])
             rules [['(r ?x) (list 'p a '?x)] ['(r ?x) (list 'p b '?x)]
                    '[(r ?x) (r ?x)] '[(p ?k ?x) [?x :a ?k]]]]
         (is (= #{[1] [2]}
                (d/q '[:find ?x :in $ % :where (r ?x)] [[1 :a a] [2 :a b]] rules)))))))

(deftest deep-rule-dependencies
  (let [names (mapv #(symbol (str "p" %)) (range 12000))
        rules (into '[[(r ?x) [?x :a true]]]
                    (map (fn [r s] [(list r '?x) (list s '?x)])
                         names (conj (subvec names 1) (first names))))]
    (binding [dq/*disable-planner* true dq/*query-result-cache?* false]
      (is (= #{[1]} (d/q '[:find ?x :in $ % :where (r ?x)] [[1 :a true]] rules)))
      (is (= #{} (d/q '[:find ?x :in $ % :where (p0 ?x)] [[1 :a true]] rules))))))

(deftest positive-recursion-stable-source-cells
  (binding [dq/*disable-planner* true dq/*query-result-cache?* false
            resource/*max-intermediate-slots* 2000]
    (let [query '[:find ?y :in $ % :where (r 1000 ?y)]
          rules '[[(r ?x ?y) [?x _ ?y]]
                  [(r ?x ?y) [?x _ ?z] (r ?z ?y)]]]
      (is (= #{[1000]} (d/q query (eduction (map #(vector % 0 %)) [1000]) rules)))
      #?(:clj (is (= #{[1000]} (d/q query [(long-array [1000 0 1000])] rules)))))
    (let [source (d/db-with (db/empty-db) [[:db/add 17592186051000 :edge 17592186051000]])]
      (is (= #{[(d/entid source :edge)]}
             (d/q '[:find ?a :in $ % :where (r ?a)] source
                  '[[(r ?a) [17592186051000 ?a _]]
                    [(r ?a) (r ?b) [17592186051000 ?a _]]]))))))

(defn- rule-answers
  "The answers of both engines for `where` over a graph of `edges`."
  [edges rules find where]
  (let [db (d/db-with (db/empty-db)
                      (map-indexed (fn [i [from to]] {:db/id (+ 17592186050001 i) :from from :to to}) edges))
        rules (into '[[(edge ?a ?b) [?e :from ?a] [?e :to ?b]]] rules)]
    (into {}
          (map (fn [[engine disable?]]
                 [engine (binding [dq/*disable-planner* disable?
                                   dq/*query-result-cache?* false]
                           (set (d/q {:query {:find find :in '[$ %] :where where :timeout 20000}
                                      :args [db rules]})))]))
          {:planner false :relational true})))

(deftest test-rule-that-calls-a-rule-twice
  ;; The relational engine dropped a call that was equal to an earlier call in
  ;; the same body, as if it were nested in that one. No recursion is needed.
  (are [rules res] (= {:planner res :relational res}
                      (rule-answers [[1 1] [1 2] [2 1]] rules '[?a ?b] '[(p ?a ?b)]))
    '[[(p ?a ?b) (edge ?a ?b) (edge ?b ?a)]]
    #{[1 1] [1 2] [2 1]}
    '[[(p ?a ?b) (edge ?a ?z) (edge ?z ?b) (edge ?a ?b)]]
    #{[1 1] [1 2] [2 1]}))

(deftest test-recursive-rule-with-filters-on-a-cycle
  ;; These did not finish in the relational engine.
  (let [edges [[4 3] [3 1] [1 2] [2 9] [2 3]]
        all (into (set (for [a [1 2 3 4], b [1 2 3 9]] [a b])))
        base '[(r ?a ?b) (edge ?a ?b)]]
    (are [branch res] (= {:planner res :relational res}
                         (rule-answers edges [base branch] '[?a ?b] '[(r ?a ?b)]))
      '[(r ?a ?b) (edge ?a ?z) (not [?z :blocked true]) (r ?z ?b)]
      all
      ;; left recursion
      '[(r ?a ?b) (r ?a ?z) (edge ?z ?b) (not [?z :blocked true])]
      all
      ;; the `not` is written before the call that binds ?b
      '[(r ?a ?b) (edge ?a ?z) (not (edge ?b ?z)) (r ?z ?b)]
      #{[1 2] [1 3] [1 9] [2 1] [2 3] [2 9] [3 1] [3 2] [3 9] [4 1] [4 3] [4 9]}
      '[(r ?a ?b) (edge ?a ?z) (r ?z ?b) (not-join [?b ?z] (edge ?b ?z))]
      #{[1 2] [1 3] [1 9] [2 1] [2 3] [2 9] [3 1] [3 2] [3 9] [4 1] [4 3] [4 9]}
      ;; a predicate, a repeated variable and a disjunction
      '[(r ?a ?b) (edge ?a ?z) [(not= ?z 9)] (r ?z ?b)]
      all
      '[(r ?a ?b) (r ?a ?a) (edge ?a ?b)]
      #{[1 2] [2 3] [2 9] [3 1] [4 3]}
      '[(r ?a ?b) (or-join [?a ?z] (edge ?a ?z) (and [?e :from ?a] [?e :to ?z])) (r ?z ?b)]
      all)))

(deftest test-rule-called-with-a-constant
  ;; The constant for ?b also replaced the ?b that is local to the `or-join`.
  (is (= {:planner #{[1]} :relational #{[1]}}
         (rule-answers [[0 1] [1 0]] '[[(p ?a ?b) (or-join [?a] (edge ?b ?a)) (edge ?a ?b)]]
                       '[?x] '[(p ?x 0)]))))

(deftest test-recursion-inside-a-disjunction
  (let [on-cycle (set (for [a [1 2 3 4], b [1 2 3 9]] [a b]))
        on-tree #{[4 3] [4 1] [4 9] [3 1] [3 9] [1 9]}]
    (are [rules] (= [{:planner on-cycle :relational on-cycle}
                     {:planner on-tree :relational on-tree}]
                    (mapv #(rule-answers % rules '[?a ?b] '[(r ?a ?b)])
                          [[[4 3] [3 1] [1 2] [2 9] [2 3]]
                           [[4 3] [3 1] [1 9]]]))
      '[[(r ?a ?b) (or-join [?a ?b] (edge ?a ?b) (and (edge ?a ?z) (r ?z ?b)))]]
      ;; left recursion
      '[[(r ?a ?b) (or-join [?a ?b] (edge ?a ?b) (and (r ?a ?z) (edge ?z ?b)))]]
      ;; the ?z outside is another variable than the ?z inside
      '[[(r ?a ?b) (edge ?a ?z) (or-join [?a ?b] (edge ?a ?b) (and (edge ?a ?z) (r ?z ?b)))]]
      '[[(r ?a ?b) (edge ?a ?b)]
        [(r ?a ?b) (edge ?a ?z) (or (and (edge ?z ?b) (edge ?a ?z)) (and (r ?z ?b) (edge ?a ?z)))]]
      '[[(r ?a ?b) (edge ?a ?b)] [(r ?a ?b) (and (edge ?a ?z) (r ?z ?b))]]
      ;; nested, and through another rule
      '[[(r ?a ?b) (or-join [?a ?b]
                            (edge ?a ?b)
                            (and (edge ?a ?z) (or-join [?z ?b] (r ?z ?b) (edge ?z ?b))))]]
      '[[(r ?a ?b) (or-join [?a ?b] (edge ?a ?b) (s ?a ?b))]
        [(s ?a ?b) (or-join [?a ?b] (and (edge ?a ?z) (r ?z ?b)))]])))

(deftest test-many-recursive-disjunctions
  ;; Written out, the disjunctions of a rule stand for 2^n branches.
  (let [links [[1 2] [2 3] [3 4] [4 1]]
        on-cycle (set (for [a [1 2 3 4], b [1 2 3 4]] [a b]))
        rules (fn [n edge]
                [(into ['(r ?a ?b) (edge '?a '?z)] (repeat n (list 'or '(r ?z ?b) (edge '?z '?b))))])]
    (is (= {:planner on-cycle :relational on-cycle}
           (rule-answers links (rules 3 #(list 'edge %1 %2)) '[?a ?b] '[(r ?a ?b)])))
    (binding [dq/*disable-planner* false
              dq/*query-result-cache?* false]
      (is (= (set (for [[a b] on-cycle] [(+ 17592186050000 a) (+ 17592186050000 b)]))
             (d/q {:query '{:find [?a ?b] :in [$ %] :where [(r ?a ?b)]}
                   :timeout 20000
                   :args [(d/db-with (db/empty-db) (for [[a b] links] {:db/id (+ 17592186050000 a) :edge (+ 17592186050000 b)}))
                          (rules 24 #(vector %1 :edge %2))]}))))))
