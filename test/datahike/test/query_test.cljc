(ns datahike.test.query-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [are is deftest testing]]
      :clj  [clojure.test :as t :refer        [are is deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.test.core-test :as core-test]
   [datahike.test.utils :as utils]
   [datahike.query :as dq]
   [datalog.parser.type :as dpt]
   [replikativ.logging :as log])
  #?(:clj
     (:import [clojure.lang ExceptionInfo])))

#?(:cljs (def Throwable js/Error))

(deftest test-joins
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/id 17592186050001, :name  "Ivan", :age   15}
                           {:db/id 17592186050002, :name  "Petr", :age   37}
                           {:db/id 17592186050003, :name  "Ivan", :age   37}
                           {:db/id 17592186050004, :age 15}]))]
    (is (= (d/q '[:find ?e
                  :where [?e :name]] db)
           #{[17592186050001] [17592186050002] [17592186050003]}))
    (is (= (d/q '[:find  ?e ?v
                  :where [?e :name "Ivan"]
                  [?e :age ?v]] db)
           #{[17592186050001 15] [17592186050003 37]}))
    (is (= (d/q '[:find  ?e1 ?e2
                  :where [?e1 :name ?n]
                  [?e2 :name ?n]] db)
           #{[17592186050001 17592186050001] [17592186050002 17592186050002] [17592186050003 17592186050003] [17592186050001 17592186050003] [17592186050003 17592186050001]}))
    (is (= (d/q '[:find  ?e ?e2 ?n
                  :where [?e :name "Ivan"]
                  [?e :age ?a]
                  [?e2 :age ?a]
                  [?e2 :name ?n]] db)
           #{[17592186050001 17592186050001 "Ivan"]
             [17592186050003 17592186050003 "Ivan"]
             [17592186050003 17592186050002 "Petr"]}))))

(deftest test-joins-between-entities-on-any-slot
  ;; query-merge-slot-test has many more, but does not run on Node.
  (let [db (-> (db/empty-db {:likes {:db/valueType :db.type/ref}
                             :follows {:db/valueType :db.type/ref}})
               (d/db-with [{:db/id 17592186050001 :name "Ivan" :age 15} {:db/id 17592186050002 :name "Petr" :likes 17592186050001}])
               (d/db-with [{:db/id 17592186050001 :mail "i"} {:db/id 17592186050003 :name "Oleg" :mail "o" :follows 17592186050001 :likes 17592186050002}])
               ;; 1 and 2 are both liked, but only 1 is followed as well
               (d/db-with [{:db/id 17592186050002 :age 37}
                           {:db/id 17592186050004 :likes 17592186050002 :follows 17592186050001} {:db/id 17592186050005 :likes 17592186050002 :follows 17592186050001}]))]
    (are [q res] (= [res res]
                    (mapv #(binding [dq/*disable-planner* %] (d/q q db)) [false true]))
      ;; a transaction, in the second pattern of ?p
      '[:find ?m :where [?p :name "Ivan"] [?p :mail _ ?tx] [?r :mail ?m ?tx]]
      #{["i"] ["o"]}
      '[:find ?n :where [?p :name "Ivan"] [?p :mail _ ?tx] [?r :name ?n ?tx]]
      #{["Oleg"]}
      ;; an added variable
      '[:find ?n :where [?p :name "Ivan"] [?p :mail _ _ ?op] [?r :name ?n _ ?op]]
      #{["Ivan"] ["Petr"] ["Oleg"]}
      ;; two entities joined to the same one
      '[:find ?a :where [?a :age _] [?b :likes ?a] [?c :follows ?a]]
      #{[17592186050001]}
      ;; a shared attribute variable
      '[:find ?x ?y :where [?a ?attr ?x] [?b ?attr ?y] [(not= ?x ?y)] [?a :age 15] [?b :mail "o"]]
      #{["Ivan" "Oleg"] ["i" "o"]})))

(deftest test-predicates-and-joins-on-an-indexed-value
  (let [db (-> (db/empty-db {:age {:db/index true} :boss {:db/valueType :db.type/ref}}
                            {:keep-history? true})
               (d/db-with [{:db/id 17592186050001 :age 1 :size 1 :flag true} {:db/id 17592186050002 :age 2 :size 9}
                           {:db/id 17592186050003 :age 3 :size 3 :boss 17592186050001}]))]
    (doseq [[label view] [["current" db] ["history" (d/history db)]]
            [q args res]
            [;; the input is the value, the predicate only admits or rejects it
             ['[:find ?e :in $ ?x :where [?e :age ?x] [(>= ?x 1)]] [2] #{[17592186050002]}]
             ['[:find ?e :in $ ?x :where [?e :age ?x] [(<= ?x 3)]] [2] #{[17592186050002]}]
             ['[:find ?e :in $ ?x :where [?e :age ?x] [(>= ?x 5)]] [2] #{}]
             ['[:find ?e :in $ ?x :where [?e :age ?x] [?e :size ?s] [(not= ?x 5)]] [2] #{[17592186050002]}]
             ;; an entity bound by another pattern, read by a range of values
             ['[:find ?e :where [?e :age ?x] [(> ?x 0)] [?c :boss ?e]] [] #{[17592186050001]}]
             ;; a range with nothing in it
             ['[:find ?e :where [?e :age ?x] [(> ?x 5)] [(< ?x 1)]] [] #{}]
             ;; a value that is no entity
             ['[:find ?e :where [?e :flag ?f] [?f :size ?v]] [] #{}]]
            disable? [false true]]
      (is (= res (binding [dq/*disable-planner* disable?] (set (apply d/q q view args))))
          (str label " " (pr-str q) " planner off: " disable?)))))

(deftest test-mixed-age-types
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/id 17592186050001, :name  "Ivan", :age   15}
                           {:db/id 17592186050002, :name  "Petr", :age   "37"}
                           {:db/id 17592186050003, :name  "Ivan", :age   :thirtyseven}
                           {:db/id 17592186050004, :age 15}]))]
    (is (= (d/q '[:find  ?e ?name
                  :where
                  [?e :name ?name]
                  [?e :age "37"]] db)
           #{[17592186050002 "Petr"]}))))

(deftest test-q-many
  (let [db (-> (db/empty-db {:aka {:db/cardinality :db.cardinality/many}})
               (d/db-with [[:db/add 17592186050001 :name "Ivan"]
                           [:db/add 17592186050001 :aka  "ivolga"]
                           [:db/add 17592186050001 :aka  "pi"]
                           [:db/add 17592186050002 :name "Petr"]
                           [:db/add 17592186050002 :aka  "porosenok"]
                           [:db/add 17592186050002 :aka  "pi"]]))]
    (is (= (d/q '[:find  ?n1 ?n2
                  :where
                  [?e1 :aka ?x]
                  [?e2 :aka ?x]
                  [?e1 :name ?n1]
                  [?e2 :name ?n2]] db)
           #{["Ivan" "Ivan"]
             ["Petr" "Petr"]
             ["Ivan" "Petr"]
             ["Petr" "Ivan"]}))))

(deftest test-q-coll
  (let [db [[1 :name "Ivan"]
            [1 :age  19]
            [1 :aka  "dragon_killer_94"]
            [1 :aka  "-=autobot=-"]]]
    (is (= (d/q '[:find  ?n ?a
                  :where [?e :aka "dragon_killer_94"]
                  [?e :name ?n]
                  [?e :age  ?a]] db)
           #{["Ivan" 19]})))

  (testing "Query over long tuples"
    (let [db [[1 :name "Ivan" 945 :db/add]
              [1 :age  39     999 :db/retract]]]
      (is (= (d/q '[:find  ?e ?v
                    :where [?e :name ?v]] db)
             #{[1 "Ivan"]}))
      (is (= (d/q '[:find  ?e ?a ?v ?t
                    :where [?e ?a ?v ?t :db/retract]] db)
             #{[1 :age 39 999]})))))

(deftest test-q-in
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/id 17592186050001, :name "Ivan", :age 15}
                           {:db/id 17592186050002, :name "Petr", :age 37}
                           {:db/id 17592186050003, :name "Ivan", :age 37}]))
        query '{:find  [?e]
                :in    [$ ?attr ?value]
                :where [[?e ?attr ?value]]}]
    (is (= (d/q query db :name "Ivan")
           #{[17592186050001] [17592186050003]}))
    (is (= (d/q query db :age 37)
           #{[17592186050002] [17592186050003]}))

    (testing "Named DB"
      (is (= (d/q '[:find  ?a ?v
                    :in    $db ?e
                    :where [$db ?e ?a ?v]] db 17592186050001)
             #{[(d/entid db :name) "Ivan"]
               [(d/entid db :age) 15]})))

    (testing "DB join with collection"
      (is (= (d/q '[:find  ?e ?email
                    :in    $ $b
                    :where [?e :name ?n]
                    [$b ?n ?email]]
                  db
                  [["Ivan" "ivan@mail.ru"]
                   ["Petr" "petr@gmail.com"]])
             #{[17592186050001 "ivan@mail.ru"]
               [17592186050002 "petr@gmail.com"]
               [17592186050003 "ivan@mail.ru"]})))

    (testing "Query without DB"
      (is (= (d/q '[:find ?a ?b
                    :in   ?a ?b]
                  10 20)
             #{[10 20]})))))

(deftest test-in-bound-find-var-with-disjoint-clauses
  ;; A find var supplied through :in is a constant, which is also why the
  ;; clauses around it fall into disjoint components: they no longer share a
  ;; free var. The Cartesian-split path then projected the wide tuple by
  ;; looking each find var up in it — and a constant is in NO component, so the
  ;; lookup returned nil and `nth` threw.
  (let [db (d/db-with (db/empty-db {:tag {:db/cardinality :db.cardinality/many}
                                    :uid {:db/unique :db.unique/identity
                                          :db/cardinality :db.cardinality/one}})
                      [{:db/id 17592186050100 :uid "u100" :name "alice" :tag [:red :blue]}
                       {:db/id 17592186050101 :uid "u101" :name "bob" :tag [:green]}])]
    (is (= #{[17592186050100]}
           (d/q '[:find ?e :in $ ?e :where [?e :name ?n] [?e :tag ?t]] db 17592186050100)))
    (is (= #{[17592186050100 "alice"]}
           (d/q '[:find ?e ?n :in $ ?e :where [?e :name ?n] [?e :tag ?t]] db 17592186050100)))
    (is (= #{[17592186050100 17592186050101]}
           (d/q '[:find ?e ?x :in $ ?e ?x :where [?e :name ?n] [?x :tag ?t]] db 17592186050100 17592186050101)))

    (testing "an :in binding given as a lookup ref is reported as written"
      ;; …on every path: the fused one had no reverse mapping applied, and a
      ;; SCALAR lookup ref got no reverse mapping built at all.
      (are [q] (= #{[[:uid "u100"]]} (d/q q db [:uid "u100"]))
        '[:find ?e :in $ ?e :where [?e :name ?n]]
        '[:find ?e :in $ ?e :where [?e :name ?n] [?e :tag ?t]])
      (is (= #{[[:uid "u100"] "alice"]}
             (d/q '[:find ?e ?n :in $ ?e :where [?e :name ?n]] db [:uid "u100"]))))

    (testing "a lookup ref is resolved wherever it sits in a collection binding"
      ;; Resolution used to be gated on `(first (:tuples rel))`, so a lookup ref
      ;; in any later row was left as a raw vector, joined against entity ids,
      ;; matched nothing, and that row silently disappeared. Row 0 is not
      ;; representative: a binding may mix entity ids and lookup refs freely.
      (are [in] (= #{["alice"] ["bob"]}
                   (d/q '[:find ?n :in $ [?e ...] :where [?e :name ?n]] db in))
        [[:uid "u100"] [:uid "u101"]]
        [[:uid "u100"] 17592186050101]
        [17592186050100 [:uid "u101"]]                      ;; lookup ref NOT in row 0
        [17592186050100 17592186050101]))

    (testing "a value that merely looks like a lookup ref is left alone"
      ;; `[:limit 5]` is a two-element keyword-led vector, i.e. shape-identical
      ;; to a lookup ref. Resolving on shape called entid, which raises for a
      ;; non-unique attribute, so passing an options-shaped value killed the
      ;; query. The schema decides, not the shape.
      (are [v] (= #{[v "alice"]}
                  (d/q '[:find ?p ?n :in $ ?p :where [?e :name ?n] [?e :uid "u100"]] db v))
        [:limit 5]
        [:db/ident :name]
        [:name "alice"]))                        ;; :name is not unique here

    (testing "a second :in source does not disable lookup-ref resolution"
      ;; Any extra source used to switch resolution off for the whole query,
      ;; including vars that only ever touch $, so their raw vectors matched
      ;; nothing. Scope it per var: only a var a FOREIGN source reads must be
      ;; left alone, since a lookup ref denotes a different entity there.
      (let [db2 (d/db-with (db/empty-db) [{:db/id 17592186050100 :name "other"}])]
        (is (= #{[[:uid "u100"] "alice"]}
               (d/q '[:find ?e ?n :in $ $2 ?e :where [?e :name ?n]] db db2 [:uid "u100"]))
            "?e only reads from $, so it resolves against $")
        (is (= #{[[:uid "u100"] "alice" "other"]}
               (d/q '[:find ?e ?n ?m :in $ $2 ?e
                      :where [?e :name ?n] [$2 17592186050100 :name ?m]] db db2 [:uid "u100"]))
            "an unrelated foreign clause does not disable resolution")))

    (testing "a var a foreign source reads is NOT resolved against the primary db"
      ;; The dangerous direction. `[:uid "u100"]` denotes a different entity in
      ;; a different database, so resolving it here and handing the primary's
      ;; entity id to the other source answers the wrong question — silently.
      ;; A source-taking FUNCTION carries its source as an ARGUMENT, so a test
      ;; that only looked at the clause head missed every one of these.
      (let [other (d/db-with (db/empty-db {:uid {:db/unique :db.unique/identity
                                                 :db/cardinality :db.cardinality/one}
                                           :name {:db/cardinality :db.cardinality/one}})
                             [{:db/id 17592186050077 :uid "u100" :name "in-other-db"}])]
        (is (= #{["in-other-db"]}
               (d/q '[:find ?n :in $ $2 [?e ...]
                      :where [(get-else $2 ?e :name "MISS") ?n]]
                    db other [[:uid "u100"]]))
            "get-else resolves its entity against the source it was given")
        (is (= #{}
               (d/q '[:find ?e :in $ $2 [?e ...] :where [(missing? $2 ?e :name)]]
                    db other [[:uid "u100"]]))
            "missing? must not report a present datom as absent")
        (is (= #{[#{["in-other-db"]}]}
               (d/q '[:find ?r :in $ $2 [?e ...]
                      :where [(q '[:find ?n :in $ ?e :where [?e :name ?n]] $2 ?e) ?r]]
                    db other [[:uid "u100"]]))
            "a nested q over a foreign source resolves against that source")))))

(deftest test-source-prefixed-pattern-uses-its-own-schema
  ;; A source-prefixed pattern runs against a different database than the one
  ;; the plan was built from. Index selection read `:db/index`-ness off the
  ;; PRIMARY db: `:name` is unique there, so the scan was planned for :avet —
  ;; an index the other source does not populate for that attribute. It read
  ;; an empty index and the query returned nothing.
  (let [db1 (d/db-with (db/empty-db {:name {:db/unique :db.unique/identity
                                            :db/cardinality :db.cardinality/one}})
                       [{:db/id 17592186050001 :name "alice"}
                        {:db/id 17592186050002 :name "bob"}])
        db2 (d/db-with (db/empty-db)          ;; :name NOT unique/indexed here
                       [{:db/id 17592186050001 :name "alice-2"}
                        {:db/id 17592186050002 :name "bob-2"}])]
    (is (= #{[17592186050001]}
           (d/q '[:find ?e :in $ $2 :where [$2 ?e :name "alice-2"]] db1 db2))
        "ground value on a non-indexed attribute of the secondary source")

    (is (= #{[17592186050001]}
           (d/q '[:find ?e :in $ $2 :where [$2 ?e :name ?n] [(= ?n "alice-2")]]
                db1 db2))
        "same via a pushed-down predicate")

    (is (= #{[17592186050001]}
           (d/q '[:find ?e :in $ $2 :where [$ ?e :name "alice"] [$2 ?e :name "alice-2"]]
                db1 db2))
        "joined across both sources")))

(deftest test-bindings
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/id 17592186050001, :name "Ivan", :age 15}
                           {:db/id 17592186050002, :name "Petr", :age 37}
                           {:db/id 17592186050003, :name "Ivan", :age 37}]))]
    (testing "Relation binding"
      (is (= (d/q '[:find  ?e ?email
                    :in    $ [[?n ?email]]
                    :where [?e :name ?n]]
                  db
                  [["Ivan" "ivan@mail.ru"]
                   ["Petr" "petr@gmail.com"]])
             #{[17592186050001 "ivan@mail.ru"]
               [17592186050002 "petr@gmail.com"]
               [17592186050003 "ivan@mail.ru"]})))

    (testing "Tuple binding"
      (is (= (d/q '[:find  ?e
                    :in    $ [?name ?age]
                    :where [?e :name ?name]
                    [?e :age ?age]]
                  db ["Ivan" 37])
             #{[17592186050003]})))

    (testing "Collection binding"
      (is (= (d/q '[:find  ?attr ?value
                    :in    $ ?e [?attr ...]
                    :where [?e ?attr ?value]]
                  db 17592186050001 [:name :age])
             #{[:name "Ivan"] [:age 15]})))

    (testing "Empty coll handling"
      (is (= (d/q '[:find ?id
                    :in $ [?id ...]
                    :where [?id :age _]]
                  [[1 :name "Ivan"]
                   [2 :name "Petr"]]
                  [])
             #{}))
      (is (= (d/q '[:find ?id
                    :in $ [[?id]]
                    :where [?id :age _]]
                  [[1 :name "Ivan"]
                   [2 :name "Petr"]]
                  [])
             #{})))

    (testing "Placeholders"
      (is (= (d/q '[:find ?x ?z
                    :in [?x _ ?z]]
                  [:x :y :z])
             #{[:x :z]}))
      (is (= (d/q '[:find ?x ?z
                    :in [[?x _ ?z]]]
                  [[:x :y :z] [:a :b :c]])
             #{[:x :z] [:a :c]})))

    (testing "Error reporting"
      (is (thrown-with-msg? ExceptionInfo #"Cannot bind value :a to tuple \[\?a \?b\]"
                            (d/q '[:find ?a ?b :in [?a ?b]] :a)))
      (is (thrown-with-msg? ExceptionInfo #"Cannot bind value :a to collection \[\?a \.\.\.\]"
                            (d/q '[:find ?a :in [?a ...]] :a)))
      (is (thrown-with-msg? ExceptionInfo #"Not enough elements in a collection \[:a\] to bind tuple \[\?a \?b\]"
                            (d/q '[:find ?a ?b :in [?a ?b]] [:a]))))))

(deftest test-nested-bindings
  (is (= (d/q '[:find  ?k ?v
                :in    [[?k ?v] ...]
                :where [(> ?v 1)]]
              {:a 1, :b 2, :c 3})
         #{[:b 2] [:c 3]}))

  (is (= (d/q '[:find  ?k ?min ?max
                :in    [[?k ?v] ...] ?minmax
                :where [(?minmax ?v) [?min ?max]]
                [(> ?max ?min)]]
              {:a [1 2 3 4]
               :b [5 6 7]
               :c [3]}
              #(vector (reduce min %) (reduce max %)))
         #{[:a 1 4] [:b 5 7]}))

  (is (= (d/q '[:find  ?k ?x
                :in    [[?k [?min ?max]] ...] ?range
                :where [(?range ?min ?max) [?x ...]]
                [(even? ?x)]]
              {:a [1 7]
               :b [2 4]}
              range)
         #{[:a 2] [:a 4] [:a 6]
           [:b 2]})))

(deftest test-offset
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/id 17592186050001, :name  "Alice", :age   15}
                           {:db/id 17592186050002, :name  "Bob", :age   37}
                           {:db/id 17592186050003, :name  "Charlie", :age   37}]))]
    (is (= 3 (count (d/q {:query '[:find ?e :where [?e :name _]]
                          :args [db]
                          :limit -1}))))
    (is (= 3 (count (d/q {:query '[:find ?e :where [?e :name _]]
                          :args [db]}))))
    (is (= 3 (count (d/q {:query '[:find ?e :where [?e :name _]]
                          :args [db]
                          :limit nil}))))
    (is (= 3 (count (d/q {:query '[:find ?e :where [?e :name _]]
                          :args [db]
                          :offset -1}))))
    (is (= 3 (count (d/q {:query '[:find ?e :where [?e :name _]]
                          :args [db]
                          :offset nil}))))
    (is (= 1 (count (d/q {:query '[:find ?e :where [?e :name _]]
                          :args [db]
                          :offset 1
                          :limit 1}))))
    (is (= 2 (count (d/q {:query '[:find ?e :where [?e :name _]]
                          :args [db]
                          :limit 2}))))
    (is (= 2 (count  (d/q {:query '[:find ?e :where [?e :name _]]
                           :args [db]
                           :offset 1
                           :limit 2}))))
    (is (= 1 (count  (d/q {:query '[:find ?e :where [?e :name _]]
                           :args [db]
                           :offset 2
                           :limit 2}))))
    (is (not (= (d/q {:query '[:find ?e :where [?e :name _]]
                      :args [db]
                      :limit 2})
                (d/q {:query '[:find ?e :where [?e :name _]]
                      :args [db]
                      :offset 1
                      :limit 2}))))
    (is (= (d/q {:query '[:find ?e :where [?e :name _]]
                 :args [db]
                 :offset 4})
           #{}))
    (is (= (d/q {:query '[:find ?e :where [?e :name _]]
                 :args [db]
                 :offset 10
                 :limit 5})
           #{}))
    (is (= (d/q {:query '[:find ?e :where [?e :name _]]
                 :args [db]
                 :offset 1
                 :limit 0})
           #{}))))

(deftest test-return-maps
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/id 17592186050001, :name  "Alice", :age   15}
                           {:db/id 17592186050002, :name  "Bob", :age   37}
                           {:db/id 17592186050003, :name  "Charlie", :age   37}]))]
    (testing "returns map"
      (is (map? (first (d/q {:query '[:find ?e :keys name :where [?e :name _]]
                             :args [db]})))))
    (testing "returns set without return-map"
      (is (= #{["Charlie"] ["Alice"] ["Bob"]}
             (d/q {:query '[:find ?name :where [_ :name ?name]]
                   :args [db]}))))
    ;; The rows come in hash order, which differs on cljs: compare them as a
    ;; multiset, and check the result shape separately.
    (testing "returns map with key return-map"
      (let [res (d/q {:query '[:find ?e :keys foo :where [?e :name _]]
                      :args [db]})]
        (is (sequential? res))
        (is (= (frequencies [{:foo 17592186050003} {:foo 17592186050002} {:foo 17592186050001}])
               (frequencies res)))))
    (testing "returns map with string return-map"
      (let [res (d/q {:query '[:find ?name :strs foo :where [?e :name ?name]]
                      :args [db]})]
        (is (sequential? res))
        (is (= (frequencies [{"foo" "Charlie"} {"foo" "Alice"} {"foo" "Bob"}])
               (frequencies res)))))
    (testing "return map with keys using multiple find vars"
      (is (= #{["Bob" {:age 37 :db/id 17592186050002}]
               ["Charlie" {:age 37 :db/id 17592186050003}]
               ["Alice" {:age 15 :db/id 17592186050001}]}
             (into #{} (d/q {:find '[?name (pull ?e ?p)]
                             :args [db '[:age :db/id]]
                             :in '[$ ?p]
                             :where '[[?e :name ?name]]})))))))

(deftest test-memoized-parse-query
  (testing "no map return"
    (is (= nil
           (:qreturnmap (dq/memoized-parse-query '[:find ?e :where [?e :name]])))))
  (testing "key map return"
    (is (= (dpt/->ReturnMaps :keys (list (dpt/->MappingKey 'foo)))
           (:qreturnmaps (dq/memoized-parse-query '[:find ?e :keys foo :where [?e :name]])))))
  (testing "key map return multiple"
    (is (= (dpt/->ReturnMaps :keys (list (dpt/->MappingKey 'foo) (dpt/->MappingKey 'bar)))
           (:qreturnmaps (dq/memoized-parse-query '[:find ?e ?f :keys foo bar :where [?e :name ?f]])))))
  (testing "string map return multiple"
    (is (= (dpt/->ReturnMaps :strs (list (dpt/->MappingKey 'foo) (dpt/->MappingKey 'bar)))
           (:qreturnmaps (dq/memoized-parse-query '[:find ?e ?f :strs foo bar :where [?e :name ?f]])))))
  (testing "symbol map return multiple"
    (is (= (dpt/->ReturnMaps :syms (list (dpt/->MappingKey 'foo) (dpt/->MappingKey 'bar)))
           (:qreturnmaps (dq/memoized-parse-query '[:find ?e ?f :syms foo bar :where [?e :name ?f]]))))))

(deftest test-convert-to-return-maps
  (testing "converting keys"
    (is (= [{:foo 3} {:foo 2} {:foo 1}]
           (dq/convert-to-return-maps (dpt/->ReturnMaps :keys (list (dpt/->MappingKey 'foo)))
                                      #{[1] [2] [3]}))))
  (testing "converting strs"
    (is (= [{"foo" 3} {"foo" 2} {"foo" 1}]
           (dq/convert-to-return-maps (dpt/->ReturnMaps :strs (list (dpt/->MappingKey 'foo)))
                                      #{[1] [2] [3]}))))
  (testing "converting syms"
    (is (= [{'foo 3} {'foo 2} {'foo 1}]
           (dq/convert-to-return-maps (dpt/->ReturnMaps :syms (list (dpt/->MappingKey 'foo)))
                                      #{[1] [2] [3]}))))
  (testing "converting keys"
    (is (= '[{:foo 1, :bar 11, :baz "Ivan"} {:foo 3, :bar 21, :baz "Petr"} {:foo 3, :bar 31, :baz "Ivan"}]
           (dq/convert-to-return-maps (dpt/->ReturnMaps :keys (list (dpt/->MappingKey 'foo) (dpt/->MappingKey 'bar) (dpt/->MappingKey 'baz)))
                                      #{[1 11 "Ivan"]
                                        [3 31 "Ivan"]
                                        [3 21 "Petr"]}))))
  (testing "converting strs"
    (is (= '[{"foo" 1, "bar" 11, "baz" "Ivan"} {"foo" 3, "bar" 21, "baz" "Petr"} {"foo" 3, "bar" 31, "baz" "Ivan"}]
           (dq/convert-to-return-maps (dpt/->ReturnMaps :strs (list (dpt/->MappingKey 'foo) (dpt/->MappingKey 'bar) (dpt/->MappingKey 'baz)))
                                      #{[1 11 "Ivan"]
                                        [3 31 "Ivan"]
                                        [3 21 "Petr"]}))))
  (testing "converting syms"
    (is (= '[{foo 1, bar 11, baz "Ivan"} {foo 3, bar 21, baz "Petr"} {foo 3, bar 31, baz "Ivan"}]
           (dq/convert-to-return-maps (dpt/->ReturnMaps :syms (list (dpt/->MappingKey 'foo) (dpt/->MappingKey 'bar) (dpt/->MappingKey 'baz)))
                                      #{[1 11 "Ivan"]
                                        [3 31 "Ivan"]
                                        [3 21 "Petr"]})))))

#_(deftest test-clause-order-invariance                     ;; TODO: this is what should happen after rewirite of query engine
    (let [db (-> (db/empty-db)
                 (d/db-with [{:db/id 17592186050001, :name  "Ivan", :age   15}
                             {:db/id 17592186050002, :name  "Petr", :age   37}
                             {:db/id 17592186050003, :name  "Ivan", :age   37}
                             {:db/id 17592186050004, :age 15}]))]
      (testing "Clause order does not matter for predicates"
        (is (= (d/q {:query '{:find [?e]
                              :where [[?e :age ?age]
                                      [(= ?age 37)]]}
                     :args [db]})
               #{[17592186050002] [17592186050003]}))
        (is (= (d/q {:query '{:find [?e]
                              :where [[(= ?age 37)]
                                      [?e :age ?age]]}
                     :args [db]})
               #{[17592186050002] [17592186050003]})))))

(deftest test-clause-order
  (let [db (-> (db/empty-db)
               (d/db-with [{:db/id 17592186050001, :name  "Ivan", :age   15}
                           {:db/id 17592186050002, :name  "Petr", :age   37}
                           {:db/id 17592186050003, :name  "Ivan", :age   37}
                           {:db/id 17592186050004, :age 15}]))]
    (testing "Predicate clause before variable binding"
      (is (= (d/q {:query '{:find [?e]
                            :where [[?e :age ?age]
                                    [(= ?age 37)]]}
                   :args [db]})
             #{[17592186050002] [17592186050003]}))
      ;; Both engines handle predicate-before-binding now — the legacy
      ;; engine's iterative resolver defers the predicate and retries
      ;; after the pattern binds ?age, matching the compiled engine.
      (is (= #{[17592186050002] [17592186050003]}
             (d/q {:query '{:find [?e]
                            :where [[(= ?age 37)]
                                    [?e :age ?age]]}
                   :args [db]}))))))

;; JVM-only: written against the synchronous API. On cljs create-database
;; returns a channel (and d/transact throws), so this needs an async port.
#?(:clj
   (deftest test-zeros-in-pattern
     (let [cfg {:store {:backend :memory
                        :id #uuid "b0000000-0000-0000-0000-00000000000b"}
                :schema-flexibility :write}
           conn (do
                  (d/delete-database cfg)
                  (d/create-database cfg)
                  (d/connect cfg))]
       (d/transact conn [{:db/ident :version/id
                          :db/valueType :db.type/long
                          :db/cardinality :db.cardinality/one
                          :db/unique :db.unique/identity}
                         {:version/id 0}
                         {:version/id 1}])
       (is (= 1
              (count (d/q '[:find ?t :in $ :where
                            [?t :version/id 0]]
                          @conn))))
       (d/release conn))))

;; https://github.com/replikativ/datahike/issues/471
;; JVM-only: written against the synchronous API. On cljs create-database
;; returns a channel (and d/transact throws), so this needs an async port.
#?(:clj
   (deftest keyword-keys-test
     (let [schema [{:db/ident       :name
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
           cfg    {:store              {:backend :memory
                                        :id      #uuid "c0000000-0000-0000-0000-00000000000c"}
                   :schema-flexibility :write}
           conn   (utils/setup-db cfg)]
       (d/transact conn schema)
       (d/transact conn [{:name "Alice"
                          :age  25}
                         {:name "Bob"
                          :age  35}])
       (d/transact conn [{:name    "Charlie"
                          :age     5
                          :parents [[:name "Alice"] [:name "Bob"]]}])
       (let [db             @conn
             keyword-result (into #{} (d/q '[:find ?n ?a
                                             :keys :name :age
                                             :where
                                             [?e :name ?n]
                                             [?e :age ?a]]
                                           db))
             symbol-result  (into #{} (d/q '[:find ?n ?a
                                             :keys name age
                                             :where
                                             [?e :name ?n]
                                             [?e :age ?a]]
                                           db))]
         (testing "keyword result keys"
           (is (= #{{:name "Alice" :age 25}
                    {:name "Charlie" :age 5}
                    {:name "Bob" :age 35}}
                  keyword-result)))
         (testing "keyword equals symbol keys"
           (is (= symbol-result
                  keyword-result))))
       (d/release conn))))

(deftest test-normalize-q-input
  (testing "query as vector"
    (is (= {:query {:find '[?n]
                    :where '[[?e :name ?n]]}
            :args :db}
           (dq/normalize-q-input '[:find ?n
                                   :where [?e :name ?n]]
                                 :db))))

  (testing "options embedded in a vector query"
    (is (= {:query {:find '[?n]
                    :where '[[?e :name ?n]]}
            :args :db
            :offset 2
            :limit 5
            :order-by '[?n :desc]}
           (dq/normalize-q-input '[:find ?n
                                   :where [?e :name ?n]
                                   :offset 2
                                   :limit 5
                                   :order-by [?n :desc]]
                                 :db))))

  (testing "query in :query field"
    (is (= {:query {:find '[?n]
                    :where '[[?e :name ?n]]}
            :args [:db]}
           (dq/normalize-q-input {:query '{:find [?n]
                                           :where [[?e :name ?n]]}
                                  :args [:db]}
                                 [])))
    (is (= {:query {:find '[?n], :where '[[?e :name ?n]]}
            :args [:db]}
           (dq/normalize-q-input {:query '{:find [?n]
                                           :where [[?e :name ?n]]}}
                                 [:db])))
    (is (= {:query {:find '[?n], :where '[[?e :name ?n]]}
            :args [:db]}
           (dq/normalize-q-input {:query '{:find [?n]
                                           :where [[?e :name ?n]]}
                                  :args [:db]}
                                 [:db2])))
    (is (= {:query {:find '[?n]
                    :where '[[?e :name ?n]]}
            :args [:db]
            :limit 100
            :offset 0}
           (dq/normalize-q-input {:query '[:find ?n
                                           :where [?e :name ?n]]
                                  :offset 0
                                  :limit 100
                                  :args [:db]}
                                 []))))

  (testing "top-level options override options nested in :query"
    (is (= 7
           (:limit
            (dq/normalize-q-input {:query '{:find [?n]
                                            :where [[?e :name ?n]]
                                            :limit 5}
                                   :limit 7
                                   :args [:db]}
                                  [])))))

  (testing "query in top-level map"
    (is (= {:query {:find '[?e]
                    :where '[[?e :name ?value]]}
            :args []
            :limit 100
            :offset 0}
           (dq/normalize-q-input {:find '[?e]
                                  :where '[[?e :name ?value]]
                                  :offset 0
                                  :limit 100} [])))))

(deftest test-distinct-tuples
  (is (= [[3 4]] (dq/distinct-tuples [[3 4]])))
  (let [arrays [(object-array [:a]) (object-array [:a])]
        result (dq/distinct-tuples arrays)
        object-array-type (type (object-array []))]
    (is (every? #(= object-array-type (type %)) result))
    (is (= [[:a]] (map vec result)))

    ;; This is just to highlight the difference w.r.t. `distinct`:
    (is (= [[:a] [:a]] (map vec (distinct arrays)))))
  (is (= [[3 4]] (dq/distinct-tuples [[3 4] [3 4]])))
  (is (= [[3 4]] (dq/distinct-tuples [[3 4]
                                      (long-array [3 4])])))
  (is (= [[3 4] [9 7]] (dq/distinct-tuples [[3 4] [9 7] [3 4]]))))

;; A good one
(def ex1 '{:source {:max-tx 536926163},
           :pattern1 [?r1 79 ?oc],
           :context
           {:rels
            [{:attrs {?oc 0},
              :tuples
              [[5289]
               [5294]
               [5299]
               [5304]
               [5307]
               [5310]
               [5313]
               [5317]
               [5322]
               [5325]],
              :tuple-count 3654}
             {:attrs {?__auto__1 0}, :tuples [], :tuple-count 0}],
            :consts {?__auto__1 "narrow-match"}},
           :clause [?r1 :relation/concept-1 ?oc],
           :constrained-patterns
           [[?r1 79 5289]
            [?r1 79 5294]
            [?r1 79 5299]
            [?r1 79 5304]
            [?r1 79 5307]
            [?r1 79 5310]
            [?r1 79 5313]
            [?r1 79 5317]
            [?r1 79 5322]
            [?r1 79 5325]],
           :constrained-pattern-count 3654})

(deftest test-new-search-strategy
  (let [;; pattern1 = [?r1 79 ?oc]
        {:keys [context pattern1]} ex1
        rels (vec (:rels context))
        bsm (dq/bound-symbol-map rels)

        clean-pattern (dq/replace-unbound-symbols-by-nil bsm pattern1)

        strategy0 [nil :substitute :substitute nil]
        strategy1 [nil :substitute :filter nil]

        subst-inds0 (dq/substitution-relation-indices
                     {:bsm bsm
                      :clean-pattern clean-pattern
                      :strategy-vec  strategy0})
        subst-inds1 (dq/substitution-relation-indices
                     {:bsm bsm
                      :clean-pattern clean-pattern
                      :strategy-vec  strategy1})
        filt-inds0 (dq/filtering-relation-indices
                    {:bsm bsm
                     :clean-pattern clean-pattern
                     :strategy-vec  strategy0}
                    subst-inds0)
        filt-inds1 (dq/filtering-relation-indices
                    {:bsm bsm
                     :clean-pattern clean-pattern
                     :strategy-vec  strategy1}
                    subst-inds1)]
    (is (seq rels))
    (is (= '{?oc {:relation-index 0, :tuple-element-index 0},
             ?__auto__1 {:relation-index 1, :tuple-element-index 0}}
           bsm))
    (is (= #{0} subst-inds0))
    (is (= #{} subst-inds1))
    (is (= #{} filt-inds0))
    (is (= #{0} filt-inds1))))

(defn pack6 [step]
  (fn
    ([] (step))
    ([dst] (step dst))
    ([dst e a v tx added? filt]
     (step dst [[e a v tx added?] filt]))))

(deftest test-substitution-plan
  (let [-pattern1 '[?w ?x ?y]
        context '{:rels [{:attrs {?x 0
                                  ?y 1}
                          :tuples [[1 2]
                                   [3 4]
                                   [3 5]
                                   [5 6]]}
                         {:attrs {?z 0}
                          :tuples [[9] [10] [11]]}]}
        rels (vec (:rels context))
        bsm (dq/bound-symbol-map rels)
        clean-pattern (dq/replace-unbound-symbols-by-nil bsm -pattern1)
        strategy [nil :substitute :filter nil]
        subst-inds (dq/substitution-relation-indices
                    {:bsm bsm
                     :clean-pattern clean-pattern
                     :strategy-vec strategy
                     :rels rels})
        filt-inds (dq/filtering-relation-indices
                   {:bsm bsm
                    :clean-pattern clean-pattern
                    :strategy-vec strategy
                    :rels rels}
                   subst-inds)
        [init-coll subst-xform] (dq/initialization-and-substitution-xform
                                 {:bsm bsm
                                  :clean-pattern clean-pattern
                                  :strategy-vec strategy
                                  :rels rels}
                                 subst-inds)

        result (into []
                     (comp dq/unpack6
                           subst-xform
                           pack6)
                     init-coll)
        [[_ p0] [_ p1] [_ p2] [_ p3]] result]
    (is (= #{0} subst-inds))
    (is (= #{} filt-inds))
    (is (= {'?x {:relation-index 0 :tuple-element-index 0}
            '?y {:relation-index 0 :tuple-element-index 1}
            '?z {:relation-index 1 :tuple-element-index 0}}
           bsm))
    (is (= [[nil 1 nil nil nil]
            [nil 3 nil nil nil]
            [nil 3 nil nil nil]
            [nil 5 nil nil nil]] (map first result)))
    (is (p0 [1 2 2]))
    (is (not (p0 [1 2 3])))
    (is (p1 [1 2 4]))
    (is (p2 [1 2 5]))
    (is (not (p1 [1 2 6])))
    (is (p3 [1 2 6]))
    (is (not (p3 [1 2 5])))))

(deftest test-index-feature-extractor
  (let [e (dq/index-feature-extractor [1] true)]
    (is (= 3 (e [119 3])))
    (is (= 4 (e [120 4 9 3]))))
  (let [e (dq/index-feature-extractor [1 0] true)]
    (is (= [3 119] (e [119 3])))
    (is (= [4 120] (e [120 4 9 3]))))
  (let [e (dq/index-feature-extractor [] true)]
    (is (nil? (e [119 3])))
    (is (nil? (e [120 4 9 3]))))
  (is (nil? (dq/index-feature-extractor [] false))))

(deftest test-filtering-plan
  (let [pattern1 '[?w ?x ?y]
        context '{:rels [{:attrs {?x 0}
                          :tuples [[1]
                                   [3]
                                   [5]]}
                         {:attrs {?y 0}
                          :tuples [[2] [4] [6]]}
                         {:attrs {?z 0}
                          :tuples [[9] [10] [11]]}]}

        rels (vec (:rels context))
        bsm (dq/bound-symbol-map rels)
        clean-pattern (dq/replace-unbound-symbols-by-nil bsm pattern1)
        strategy [nil :substitute :filter nil]
        subst-inds (dq/substitution-relation-indices
                    {:bsm bsm
                     :clean-pattern pattern1
                     :strategy-vec strategy})
        filt-inds (dq/filtering-relation-indices
                   {:bsm bsm
                    :clean-pattern clean-pattern
                    :strategy-vec strategy}
                   subst-inds)
        [init-coll subst-xform] (dq/initialization-and-substitution-xform
                                 {:bsm bsm
                                  :clean-pattern clean-pattern
                                  :strategy-vec strategy
                                  :rels rels}
                                 subst-inds)

        subst-result (into []
                           (comp dq/unpack6
                                 subst-xform
                                 pack6)
                           init-coll)
        [[_ p0]] subst-result]
    (is (nil? p0))
    (is (= '[nil ?x ?y nil nil] clean-pattern))
    (is (= #{0} subst-inds))
    (is (= #{1} filt-inds))
    (is (= {'?x {:relation-index 0 :tuple-element-index 0}
            '?y {:relation-index 1 :tuple-element-index 0}
            '?z {:relation-index 2 :tuple-element-index 0}}
           bsm))
    (is (= '([nil 1 nil nil nil]
             [nil 3 nil nil nil]
             [nil 5 nil nil nil])
           (map first subst-result)))))

(defn pcmp [x y]
  (or (nil? x) (= x y)))

(defn mock-backend-fn [datoms]
  (fn [e0 a0 v0 t0 added0]
    (filter (fn [[e1 a1 v1 t1 added1]]
              (and (pcmp e0 e1)
                   (pcmp a0 a1)
                   (pcmp v0 v1)
                   (pcmp t0 t1)
                   (pcmp added0 added1)))
            datoms)))

(deftest test-full-lookup-pipeline
  (let [pattern1 '[?x ?w ?y]
        context '{:rels [{:attrs {?x 0}
                          :tuples [[1] [3] [5]]}
                         {:attrs {?y 0}
                          :tuples [[4] [5] [6]]}]}
        strategy-vec [:substitute nil :filter nil]
        rels (vec (:rels context))
        bsm (dq/bound-symbol-map rels)
        clean-pattern (dq/replace-unbound-symbols-by-nil bsm pattern1)
        sfn (dq/search-batch-fn {:bsm bsm
                                 :clean-pattern clean-pattern
                                 :rels rels})
        result (sfn strategy-vec
                    (mock-backend-fn [[0 :abc 5]
                                      [5 :xyz 6]
                                      [1 :k 4]
                                      [5 :p 7]])
                    identity)]
    (is (= #{[1 :k 4] [5 :xyz 6]} (set result)))))

(defn concept-id [index]
  (let [n (str index)
        s (str (apply str (repeat (- 10 (count n)) "0")) n)]
    (str (subs s 0 4) "_" (subs s 4 7) "_" (subs s 7 10))))

(defn temp-id [x]
  (str "tmp-" x))

(defn make-forest
  "This function constructs tx-data for a forest of concepts in a terminology, 
  for example a labor market terminology of occupations. The edges in the
  forest point toward the root and are labeled `:concept/broader` because the
  closer to the root we get, the broader the concept is. For instance, we could
  have a concept for the occupation name 'Software Engineer' and an edge from 
  that concept pointing at a broader concept 'Occuptions in Computer Science'.

  This function takes as input a concatenated list of pairs of `m` and `t`
  on the form `[m1 t1 m2 t2 ... mN tN]` that specifies how many sub nodes
  should be generated at each level from the root and the type. For example,
  `[5 'ssyk-level-1' 3 'ssyk-level-2']` means that we will construct 5 trees
  of root node type 'ssyk-level-1' and each one of them will have 3 children
  of node type 'ssyk-level-2'."
  ([tree-spec] (make-forest tree-spec 0))
  ([[root-count & tree-spec] init-counter]
   {:pre [(number? root-count)]}
   (loop [[tos & stack] (repeat root-count [nil tree-spec])
          tx-data []
          counter init-counter
          concept-map {}]
     (if (nil? tos)
       {:tx-data tx-data
        :concept-map concept-map}
       (let [[parent-id [this-type child-count & remaining-pairs]] tos
             concept-id (concept-id counter)
             tid (temp-id concept-id)
             parent-tid (temp-id parent-id)]
         (assert (or (nil? parent-id) (string? parent-id)))
         (recur (into stack
                      (when (seq remaining-pairs)
                        (repeat child-count [concept-id remaining-pairs])))
                (into tx-data
                      cat
                      [[[:db/add tid :concept/id concept-id]
                        [:db/add tid :concept/type this-type]]
                       (when parent-id
                         [[:db/add tid :concept/broader parent-tid]])])
                (inc counter)
                (cond-> concept-map
                  true (update concept-id
                               merge {:parent-id parent-id
                                      :type this-type
                                      :id concept-id})
                  parent-id (update-in [parent-id :child-ids] #(conj (or % []) concept-id)))))))))

(def schema [#:db{:ident :concept/id,
                  :valueType :db.type/string,
                  :cardinality :db.cardinality/one,
                  :doc "Unique identifier for concepts",
                  :unique :db.unique/identity}
             #:db{:ident :concept/type,
                  :valueType :db.type/string,
                  :cardinality :db.cardinality/one,
                  :doc "The concepts main type"}
             #:db {:ident :concept/broader
                   :valueType :db.type/ref
                   :cardinality :db.cardinality/one
                   :doc "A broader concept. NOTE: This the JobTech Taxonomy, every relation between two concepts has an entity with attributes :relation/concept-1, :relation-concept-2 and :relation/type."}])

(defn initialize-test-db0 []
  (let [conn (utils/setup-db {:store {:backend :memory :id (random-uuid)}
                              :schema-flexibility :write
                              :keep-history? true})]
    (d/transact conn {:tx-data schema})
    conn))

(defn group-concepts-by-type [concept-map]
  (let [groups (update-vals (group-by (comp :type val)
                                      concept-map)
                            (fn [kv-pairs]
                              (mapv first kv-pairs)))]
    (doseq [[k v] (sort-by val (update-vals groups count))]
      (log/info :datahike/test-query {:key k :value v}))
    (log/info :datahike/test-query-total {:count (count concept-map)})
    groups))

;; JVM-only: written against the synchronous API. On cljs create-database
;; returns a channel (and d/transact throws), so this needs an async port.
#?(:clj
   (deftest synthetic-ssyk-tree-test

     "In this test we construct a labor market taxonomy of occupations. Given
some concept ids, we look up broader concepts. The queries in this test will
include clauses with up to two unknown variables.

We perform two queries. In the first query, we only provide one input id and
look up concepts broader than that id. 

In the second query, we provide two input ids."

     (testing "Given some concepts, query concepts that are broader."
       (let [conn (initialize-test-db0)
             ssyk-data (make-forest
                        [3 "ssyk-level-1"
                         5 "ssyk-level-2"
                         30 "ssyk-level-3"
                         5 "ssyk-level-4"
                         2 "occupation-name"])
             ssyk-concept-map (:concept-map ssyk-data)
             _ (d/transact conn {:tx-data (:tx-data ssyk-data)})
             concepts-per-type (group-concepts-by-type ssyk-concept-map)
             ssyk-level-3-ids (concepts-per-type "ssyk-level-3")
             expected-result-fn (fn [concept-ids]
                                  (into #{}
                                        (map (fn [cid]
                                               {:from_id cid
                                                :id (get-in ssyk-concept-map
                                                            [cid :parent-id])}))
                                        concept-ids))

             related-query '{:find [?from-id ?id],
                             :keys [from_id id],
                             :in [$ [?from-id ...]],
                             :where
                             [[?c :concept/id ?from-id]
                              [?c :concept/broader ?related-c]
                              [?related-c :concept/id ?id]]}]
         (testing "Query for 1 input concept id."
           (let [input-concept-id (first ssyk-level-3-ids)
                 _ (is (string? input-concept-id))
                 result (d/q {:query related-query
                              :args [(d/db conn) #{input-concept-id}]})]
             (is (= (expected-result-fn [input-concept-id])
                    (set result)))))
         (testing "Query for 2 input ids."
           (let [input-ids (set (take 2 ssyk-level-3-ids))
                 result (d/q {:query related-query
                              :args [(d/db conn) input-ids]})]
             (is (= (expected-result-fn input-ids)
                    (set result)))))))))

;; JVM-only: written against the synchronous API. On cljs create-database
;; returns a channel (and d/transact throws), so this needs an async port.
#?(:clj
   (deftest synthetic-ssyk-tree-test2

     "We construct a forest of four trees with each tree having 2000 subnodes each. We then pick the ids
of two of the root nodes of the trees and the ids from three of the children of one 
trees. Then we we query for all (parent,child) pairs."

     (let [conn (initialize-test-db0)
           ssyk-data (make-forest [4 "ssyk-level-1" 2000 "ssyk-level-2"])
           ssyk-concept-map (:concept-map ssyk-data)
           _ (d/transact conn {:tx-data (:tx-data ssyk-data)})
           concepts-per-type (group-concepts-by-type ssyk-concept-map)]
       (testing "Query (parent,child) pairs from a *small* set of possible combinations in a labour market taxonomy."
         (let [parent-ids (take 2 (concepts-per-type "ssyk-level-1"))
               parent-id (first parent-ids)
               child-ids (take 3 (get-in ssyk-concept-map [parent-id :child-ids]))
               _ (is (= 2 (count parent-ids)))
               _ (is (= 3 (count child-ids)))
               result (d/q {:query '{:find [?parent-id ?child-id]
                                     :keys [parent_id child_id]
                                     :in [$
                                          [?parent-id ...]
                                          [?child-id ...]],
                                     :where
                                     [[?pc :concept/id ?parent-id]
                                      [?cc :concept/id ?child-id]
                                      [?cc :concept/broader ?pc]]}
                            :args [(d/db conn)
                                   parent-ids
                                   child-ids]})
               expected-result (into #{}
                                     (map (fn [child-id] {:parent_id parent-id :child_id child-id}))
                                     child-ids)]
           (is (= 3 (count expected-result)))
           (is (= (set result)
                  expected-result)))))))

;; JVM-only: written against the synchronous API. On cljs create-database
;; returns a channel (and d/transact throws), so this needs an async port.
#?(:clj
   (deftest synthetic-ssyk-tree-test3
     "We construct a labor market taxonomy of 200 trees where each root node has one child. Then
we query all (parent, child) pairs."

     (let [conn (initialize-test-db0)
           ssyk-data (make-forest [200 "ssyk-level-1" 1 "ssyk-level-2"])
           ssyk-concept-map (:concept-map ssyk-data)
           _ (d/transact conn {:tx-data (:tx-data ssyk-data)})

           ;; Adding some extra data here also makes `expand-once` perform better than
           ;; `identity` and `select-simple`. If we remove these two lines, then
           ;; `expand-once`, `identity` and `select-simple` will perform roughly the same.
           extra-data (make-forest [100 "skill-headline" 100 "skill"] (count ssyk-concept-map))
           _ (d/transact conn {:tx-data (:tx-data extra-data)})

           _concepts-per-type (group-concepts-by-type ssyk-concept-map)]
       (testing "Query (parent,child) pairs from a *large* set of possible combinations in a labour market taxonomy."
         (let [result (d/q {:query '{:find [?parent-id ?child-id]
                                     :keys [parent_id child_id]
                                     :in [$ %],
                                     :where
                                     [[?pc :concept/type "ssyk-level-1"]
                                      [?cc :concept/type "ssyk-level-2"]
                                      [?cc :concept/broader ?pc]
                                      [?pc :concept/id ?parent-id]
                                      [?cc :concept/id ?child-id]]}
                            :args [(d/db conn)]})
               expected-result (into #{}
                                     (keep (fn [[child-id {:keys [parent-id]}]]
                                             (when parent-id
                                               {:child_id child-id :parent_id parent-id})))
                                     ssyk-concept-map)]
           (is (= 200 (count expected-result)))
           (is (= expected-result
                  (set result))))))))

(deftest basic-index-selector-test
  (let [f (dq/basic-index-selector 5)]
    (is (= [10 7] ((f [1 3]) [9 10 4 7 1234])))
    (is (= [7 10] ((f [3 1]) [9 10 4 7 1234])))))

(deftest test-find-arity-greater-than-32
  ;; Regression for the executor's row-materialization path: it used
  ;; `clojure.lang.PersistentVector/adopt` to wrap the result Object[]
  ;; without copying. That call is only correct for arrays of length
  ;; ≤ 32 — for longer arrays it builds a corrupt PersistentVector
  ;; (cnt > 32 with root = EMPTY_NODE), which silently NPEs on the
  ;; first `seq`/`nth`/`take`. Exercised in production via Odoo's
  ;; res_partner SELECT with 34 columns.
  (let [n 35
        attrs (vec (for [i (range n)]
                     (keyword "t" (str "c" i))))
        db (-> (db/empty-db)
               (d/db-with (vec (for [a attrs]
                                 {:db/ident a :db/valueType :db.type/long :db/cardinality :db.cardinality/one})))
               (d/db-with [(into {} (map-indexed (fn [i a] [a i]) attrs))]))
        q `{:find ~(vec (map #(symbol (str "?v" %)) (range n)))
            :where ~(vec (map-indexed
                          (fn [i a] ['?e a (symbol (str "?v" i))])
                          attrs))}
        result (d/q q db)
        row (first result)]
    (is (= n (count row)))
    (testing "row is a valid PersistentVector — seq/nth/take all succeed"
      (is (= (vec (range n)) (vec (seq row))))
      (is (= 0 (nth row 0)))
      (is (= 17 (nth row 17)))
      (is (= 34 (nth row 34)))
      (is (= (vec (range n)) (vec (take 100 row)))))
    (testing "round-trip through (vec (take k row)) — the pgwire pattern"
      (is (= (vec (range 30)) (vec (take 30 row)))))))

(deftest test-self-join-in-nested-scopes
  ;; A variable repeated inside ONE clause is a self-join wherever that clause
  ;; sits. Normalisation originally covered only top-level :where patterns and
  ;; plain `not` bodies; these scopes were excluded for reasons that no longer
  ;; hold, and each was silently wrong.
  (let [db (d/db-with (db/empty-db {:e {:db/valueType :db.type/ref
                                        :db/cardinality :db.cardinality/many}
                                    :f {:db/valueType :db.type/ref
                                        :db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :e [17592186050001 17592186050002] :f [17592186050003]}     ;; 1 links to itself
                       {:db/id 17592186050002 :e [17592186050003] :f [17592186050001 17592186050004]}
                       {:db/id 17592186050003 :e [17592186050003] :f [17592186050002]}       ;; 3 links to itself
                       {:db/id 17592186050004 :e [17592186050001]}])]

    (testing "inside a not-join body"
      ;; entities with an :e edge but NO self-edge
      (is (= #{[17592186050002] [17592186050004]}
             (d/q '[:find ?a :where [?a :e _] (not-join [?a] [?a :e ?a])] db))))

    (testing "inside an or-join branch"
      ;; The rewritten branch must stay ONE form: every element after the var
      ;; vector is a separate ALTERNATIVE, so appending the equality beside the
      ;; pattern would turn one conjunctive branch into two disjuncts and match
      ;; strictly more than was asked.
      (is (= #{[17592186050001] [17592186050003]}
             (d/q '[:find ?a :where [?a :e _] (or-join [?a] [?a :e ?a])] db))))

    (testing "inside a plain or branch"
      ;; `or` requires every branch to bind the same vars, so a branch that gains
      ;; a fresh variable is promoted to `or-join` over the ORIGINAL free vars.
      (is (= #{[17592186050001] [17592186050003]}
             (d/q '[:find ?a :where [?a :e _] (or [?a :e ?a])] db))))

    (testing "inside a rule body — the scope where BOTH engines were wrong"
      ;; Rules arrive as an `:in %` argument and never appear in :where, so
      ;; normalising the query alone could not reach them. Neither engine could
      ;; serve as the other's oracle here, which is why differential testing
      ;; never flagged it.
      (are [q rules expected] (= expected (set (d/q q db rules)))
        '[:find ?a :in $ % :where (loopy ?a)]
        '[[(loopy ?a) [?a :e ?a]]]
        #{[17592186050001] [17592186050003]}

        ;; the rule's own body may also be a negation
        '[:find ?a :in $ % :where [?a :e _] (unlooped ?a)]
        '[[(unlooped ?a) (not [?a :e ?a])]]
        #{[17592186050002] [17592186050004]}))

    (testing "a repeated argument in a function clause is still not a self-join"
      (is (= #{[2]} (d/q '[:find ?y :in $ [?x ...] :where [(+ ?x ?x) ?y]] db [1]))))))

#?(:clj
   (deftest query-deadlines
     (let [slow-query '{:find [?x ?y]
                        :in [[?x ...] [?y ...]]
                        :where [[(not= ?x ?y)]]}
           values (range 10000)
           timed-out (fn [query]
                       (try
                         (d/q query values values)
                         nil
                         (catch ExceptionInfo e e)))]
       (testing "a query's own timeout cancels a deterministic cross product"
         (let [e (timed-out (assoc slow-query :timeout 5))]
           (is (= :datahike/query-timeout (:type (ex-data e))))
           (is (= 5 (:timeout-ms (ex-data e))))
           (is (nat-int? (:elapsed-ms (ex-data e))))))
       (testing "a query cannot extend an ambient deadline"
         (let [e (binding [dq/*query-timeout-ms* 5]
                   (timed-out (assoc slow-query :timeout 60000)))]
           (is (= :datahike/query-timeout (:type (ex-data e))))
           (is (= 5 (:timeout-ms (ex-data e))))))
       (testing "nil leaves unbounded queries unchanged"
         (is (= #{[1 3] [2 3]}
                (binding [dq/*query-timeout-ms* nil]
                  (d/q '[:find ?x ?y
                         :in [?x ...] [?y ...]
                         :where [(< ?x ?y)]]
                       [1 2] [3]))))))))
