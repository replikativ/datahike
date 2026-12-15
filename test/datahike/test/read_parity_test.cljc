(ns datahike.test.read-parity-test
  (:require #?(:clj [clojure.test :refer [is]]
               :cljs [cljs.test :refer-macros [is]])
            [clojure.core.async :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.test.async #?(:clj :refer :cljs :refer-macros) [deftest-async]]
            [datahike.test.read-parity :refer [check-reads graph reach-rules]]))

(deftest-async dependent-scans
  (is (true? (<! (check-reads (graph)
                              [['[:find ?e ?n :where [?e :name _] [(get-else $ ?e :part 999) ?p] [?p :name ?n]]
                                #{[1 "Dana"] [4 "Ellie"]}]
                               ['[:find ?e ?p ?n :where [?e :name _] [(get-else $ ?e :part [:code "B"]) ?p] [?p :name ?n]]
                                #{[1 4 "Dana"] [4 5 "Ellie"] [2 [:code "B"] "Beth"] [3 [:code "B"] "Beth"] [5 [:code "B"] "Beth"]}]
                               ['[:find ?e ?n :where [?e :name _] [(get-else $ ?e :part [:code "missing"]) ?p] [?p :name ?n]]
                                #{[1 "Dana"] [4 "Ellie"]}]])))))

(deftest-async scoped-plans
  (is (true? (<! (check-reads (graph)
                              [['[:find ?e :where (or [?e :code "A"] [?e :code "B"])] #{[1] [2]}]
                               ['[:find ?e :in $ [?e ...] :where (or [?e :code "A"] [?e :code "B"])]
                                #{[1] [[:code "A"]]} [1 [:code "A"]]]
                               ['[:find ?e :where [?e :name _] (not [?e :code _])] #{[4] [5]}]
                               ['[:find ?e :where [?e :name _] (not-join [?e] [?e :code ?x] [?other :name "absent"])]
                                #{[1] [2] [3] [4] [5]}]
                               ['[:find ?e :where [?e :name _] (or-join [?e] [?e :code ?x] [?e :part ?p])]
                                #{[1] [2] [3] [4]}]
                               ['[:find ?e :where (or (and [?e :name _] (not [?e :code _])) [?e :code "B"])] #{[2] [4] [5]}]
                               ['[:find ?e :where [?e :name _] (not (or [?e :code "B"] [?e :code "A"]))] #{[3] [4] [5]}]
                               ['[:find ?e :where [?e :name _] (not [?e :friend [:code "A"]])] #{[1] [3] [4] [5]}]
                               ['[:find ?e :where [?e :name _] (or [?e :friend [:code "B"]] [?e :code "C"])] #{[1] [3]}]
                               ['[:find ?e :where [?e :name _] (not-join [?e] [?e :friend ?f] [(missing? $ ?f :part)])]
                                #{[2] [3] [4] [5]}]
                               ['[:find ?e :where [?e :name _]
                                  (or-join [?e] (and [(get-else $ ?e :code "D") ?c] [(= ?c "D")]) [?e :code "B"])]
                                #{[2] [4] [5]}]])))))

(deftest-async portable-functions
  (is (true? (<! (check-reads (graph)
                              [['[:find ?x :where [?e :name "Beth"] [(inc ?e) ?x]] #{[3]}]
                               ['[:find ?x :where [?e :name ?name] [(clojure.string/upper-case ?name) ?x]
                                  [(clojure.string/starts-with? ?x "B")]] #{["BETH"]}]
                               ['[:find ?x :where [?e :code "B"] [(vector ?e 0) ?pair] [(first ?pair) ?x]] #{[2]}]
                               ['[:find ?x :where [?e :name "Ada"] [(hash-map :key ?e) ?obj] [(get ?obj :key) ?x]] #{[1]}]
                               ['[:find ?x :where [?e :code "B"] [(clojure.core/inc ?e) ?x]] #{[3]}]
                               ['[:find ?x :where [?e :name "Dana"] [(clojure.math/sqrt ?e) ?x]] #{[2.0]}]])))))

(deftest-async portable-comparisons
  (is (true? (<! (check-reads (d/db-with (db/empty-db {:flag {:db/index true} :name {:db/index true}})
                                         [{:db/id 1 :flag false :name "A"} {:db/id 2 :flag true :name "B"}])
                              [['[:find ?x ?y :where [?x :name ?a] [?y :name ?b] [(< ?a ?b)]] #{[1 2]}]
                               ['[:find ?x ?y :where [?x :flag ?a] [?y :flag ?b] [(> ?a ?b)]] #{[2 1]}]
                               ['[:find ?e :where [?e :name ?n] [(> ?e "0")]] #{}]
                               ['[:find ?e :where [?e :name ?n] [(> ?e false)]] #{}]
                               ['[:find ?e :where [?e :name ?n] [(before? ?n ?e)]] #{}]
                               ['[:find ?x :where [?x :flag ?v] [(<= ?v false)] [(<= ?v true)]] #{[1]}]
                               ['[:find ?x :where [?x :name ?v] [(>= ?v "B")] [(>= ?v "A")]] #{[2]}]])))))

(deftest-async rule-scans
  (is (true? (<! (check-reads
                  (graph)
                  [['[:find ?b :in $ % :where (reach 1 ?b)] #{[1] [2] [3]} reach-rules]
                   ['[:find ?a :in $ % :where (reach ?a 3)] #{[1] [2]} reach-rules]
                   ['[:find ?a ?b :in $ % :where (reach ?a ?b)]
                    #{[1 1] [1 2] [1 3] [2 1] [2 2] [2 3]} reach-rules]
                   ['[:find ?n :in $ % :where (reach 1 ?b) [?b :name ?n]]
                    #{["Ada"] ["Beth"] ["Charles"]} reach-rules]
                   ['[:find ?e :in $ % :where (named ?e)] #{[1] [2]}
                    '[[(named ?e) [?e :code "A"]] [(named ?e) [?e :code "B"]]]]
                   ['[:find ?e :in $ % :where (linked ?e)] #{[2] [3]}
                    '[[(linked ?e) [[:code "A"] :friend ?e]]]]
                   ['[:find ?a :in $ % ?b :where (reach ?a ?b)] #{[1] [2]} reach-rules [:code "B"]]
                   ['[:find ?a :in $ % [?b ...] :where (reach ?a ?b)] #{[1] [2]} reach-rules [[:code "B"] [:code "A"]]]
                   ;; The literal occupies column zero. ?b still reads column one.
                   ['[:find ?a ?b :in $ % :where (reach ?a ?b)] #{[1 4] [4 5] [1 5]}
                    '[[(reach ?a ?b) [?a :part ?b]]
                      [(reach ?a ?b) [?a :part ?c] (reach 4 ?b)]]]
                   ['[:find ?a ?b :in $ % :where (reach ?a ?b)] #{[1 2] [1 3] [2 1]}
                    '[[(reach ?a ?b) [?a :friend ?b]]
                      [(reach ?a ?b) [?a :friend ?c] [?c :friend ?b] (reach ?c 99)]]]])))))

(deftest-async stored-tuples-are-data
  (let [db (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity}
                                    :payload {:db/valueType :db.type/tuple
                                              :db/tupleTypes [:db.type/keyword :db.type/string]}
                                    :friend {:db/valueType :db.type/ref}})
                      [{:db/id 100 :uid "u0" :payload [:uid "u1"] :friend 200}
                       {:db/id 200 :uid "u1"}])]
    (is (true? (<! (check-reads db
                                [['[:find ?x :where [100 :payload ?x] [100 :friend ?x]] #{}]
                                 ['[:find ?x :where [100 :friend ?x] [100 :payload ?x]] #{}]
                                 ['[:find ?x :where [100 :payload ?x] [?x :uid _]] #{}]]))))))

(deftest-async attribute-from-an-earlier-scan
  (let [db (d/db-with (db/empty-db nil {:schema-flexibility :read} {:datahike/branching-factor 8})
                      (into [{:db/id 1 :db/ident :name} {:db/id 200 :name "Alice" :aid 1}
                             {:db/id 300 :name "Bob" :aid 1}]
                            (map #(hash-map :db/id % :name "Test") (range 4 94))))]
    (is (true? (<! (check-reads db
                                [['[:find ?a :where [200 :aid ?a] (or [200 ?a "Alice"] [300 ?a "Bob"])] #{[1]}]]))))))

(deftest-async pull-reads
  (is (true? (<! (check-reads
                  (graph)
                  [[{:selector [:name {:friend [:name]}] :eid [:code "A"]}
                    {:name "Ada" :friend [{:name "Beth"} {:name "Charles"}]}]
                   [{:selector [:name {:_friend [:name]}] :eid 2}
                    {:name "Beth" :_friend [{:name "Ada"}]}]
                   [{:selector '[[:name :as :title] (default :age 42) (limit :tags 2)] :eid 1}
                    {:title "Ada" :age 42 :tags ["a" "b"]}]
                   [{:selector [:name] :eid 999} nil]
                   [{:selector [:name] :eids '(2 1 2 999)}
                    [{:name "Beth"} {:name "Ada"} {:name "Beth"}]]
                   [{:query '[:find ?e (pull ?e [:name]) (count ?f) :where [?e :friend ?f]]
                     :order-by '[?e :asc]}
                    [[1 {:name "Ada"} 2] [2 {:name "Beth"} 1]]]
                   [{:query '[:find ?e (pull ?e [:tags]) :where [?e :name _]] :order-by '[?e :asc]}
                    [[1 {:tags ["a" "b" "c"]}] [2 nil] [3 nil] [4 nil] [5 nil]]]])))))

(deftest-async database-functions
  (let [db (d/db-with (graph) [{:db/id 1 :enabled false :no-match 42}])]
    (is (true? (<! (check-reads db
                                [['[:find ?e ?v :where [?e :name _] [(get-else $ ?e :code false) ?v]]
                                  #{[1 "A"] [2 "B"] [3 "C"] [4 false] [5 false]}]
                                 ['[:find ?e ?a ?v :where [?e :name _] [(get-some $ ?e :enabled :code) [?a ?v]]]
                                  #{[1 :enabled false] [2 :code "B"] [3 :code "C"]}]
                                 ['[:find ?e :where [?e :name _] [(missing? $ ?e :enabled)]]
                                  #{[2] [3] [4] [5]}]
                                 ['[:find ?e :where [?e :name _] [(get-else $ ?e :code "D") ?v] [(= ?v "D")]]
                                  #{[4] [5]}]
                                 ['[:find ?e ?v :where [?e :name ?v] [(get-else $ ?e :code "Dana") ?v]]
                                  #{[4 "Dana"]}]
                                 ['[:find ?e ?v :where [?e :name ?n] [(get-else $ ?e :code ?n) ?v]]
                                  #{[1 "A"] [2 "B"] [3 "C"] [4 "Dana"] [5 "Ellie"]}]
                                 ['[:find ?v :where [(get-else $ [:code "Z"] :name false) ?v]] #{[false]}]
                                 ['[:find ?v :where [(get-else $ [:code "A"] :no-match 0) ?v]] #{[42]}]
                                 ['[:find ?v :where [(get-else $ 1 :enabled true) ?v]] #{[false]}]
                                 ['[:find ?e ?v :where [?e :part ?p] [?p :name _] [(get-else $ ?p :code false) ?v]]
                                  #{[1 false] [4 false]}]
                                 ['[:find ?e :where [?e :name ?v] [(missing? $ ?v :code)]]
                                  #{[1] [2] [3] [4] [5]}]
                                 ['[:find ?v :in $ ?e :where [(get-else $ ?e :name false) ?v]]
                                  #{["Beth"]} [:code "B"]]]))))))
