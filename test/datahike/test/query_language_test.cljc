(ns datahike.test.query-language-test
  (:require
   #?(:clj [clojure.test :refer [deftest is testing]]
      :cljs [cljs.test :refer-macros [deftest is testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as q]
   [datahike.query.resolve :as qr]))

(defn- query-db []
  (d/db-with (db/empty-db)
             [{:db/id 17592186050001 :id "a4" :flag false}
              {:db/id 17592186050002 :id "b5" :flag true}
              {:db/id 17592186050003 :id "c4" :flag false}]))

(deftest logical-clause-heads-are-reserved-rule-names
  (let [db (query-db)
        query '[:find ?e :in $ % :where [?e :id _] (not [?e :flag true])]]
    (doseq [disable-planner? [true false]]
      (binding [q/*disable-planner* disable-planner?]
        (doseq [name '[not not-join or or-join and]
                :let [rules [[(list name '?e) '[?e :flag true]]]]
                input [rules (pr-str rules)]]
          (let [error (try
                        (d/q query db input)
                        nil
                        (catch #?(:clj clojure.lang.ExceptionInfo :cljs cljs.core/ExceptionInfo) e
                          e))]
            (is (= {:error :query/rules :rule name}
                   (select-keys (ex-data error) [:error :rule])))
            (is (some->> error ex-message (re-find #"reserved for a logical clause")))))
        (is (= #{[17592186050001] [17592186050003]} (d/q query db [])))
        (is (= #{[17592186050001] [17592186050003]}
               (d/q '[:find ?e :in $ % :where (app/not ?e)] db
                    '[[(app/not ?e) [?e :flag false]]])))))))

(deftest blank-rule-arguments
  (let [db (d/db-with (db/empty-db {:from {:db/valueType :db.type/ref}
                                    :to {:db/valueType :db.type/ref}}
                                   {:keep-history? true})
                      [{:db/id 17592186050010 :id "a"} {:db/id 17592186050011 :id "b"} {:db/id 17592186050012 :id "c"}
                       {:db/id 17592186050020 :from 17592186050010 :to 17592186050011 :type "related"}
                       {:db/id 17592186050021 :from 17592186050011 :to 17592186050012 :type "broader"}])
        rules '[[(forward ?f ?type ?to ?r)
                 [(ground ["broader" "related"]) [?type ...]]
                 [?r :from ?f] [?r :type ?type] [?r :to ?to]]
                [(reverse-edge ?f ?type ?to ?r)
                 [(ground {"narrower" "broader" "related" "related"}) [[?type ?rev]]]
                 [?r :to ?f] [?r :type ?rev] [?r :from ?to]]
                [(edge ?f ?type ?to ?r)
                 (or (forward ?f ?type ?to ?r) (reverse-edge ?f ?type ?to ?r))]
                [(any-edge ?f ?r) (edge ?f _ _ ?r)]
                [(reach ?f ?to) [?r :from ?f] [?r :to ?to]]
                [(reach ?f ?to) [?r :from ?f] [?r :to ?mid] (reach ?mid ?to)]
                [(same ?x ?x) [?x :id _]]]]
    (doseq [disable-planner? [true false]
            source [db (d/history db)]]
      (binding [q/*disable-planner* disable-planner?
                q/*query-result-cache?* false]
        (testing "#1024: a rule containing or, with relation :in and a blank argument"
          (doseq [[input expected] [[[[17592186050010 17592186050020]] #{[17592186050010 #{"related"}]}]
                                    [[[17592186050011 17592186050021]] #{[17592186050011 #{"broader"}]}]
                                    [[[17592186050001 17592186050002]] #{}]
                                    [[] #{}]]]
            (is (= expected
                   (set (d/q '[:find ?c (distinct ?type) :in $ % [[?c ?r]]
                               :where (edge ?c ?type _ ?r)] source rules input))))))
        (testing "multiple blanks in a nested rule call are independent"
          (is (= #{[17592186050010 17592186050020] [17592186050011 17592186050020] [17592186050011 17592186050021] [17592186050012 17592186050021]}
                 (d/q '[:find ?c ?r :in $ % :where (any-edge ?c ?r)] source rules))))
        (testing "blank arguments work inside outer disjunctions and recursive rules"
          (is (= #{[17592186050010] [17592186050011]}
                 (d/q '[:find ?c :in $ % :where
                        (or (reach ?c _) (forward ?c "related" _ _))] source rules)))
          (is (= #{[17592186050010] [17592186050011] [17592186050012]}
                 (d/q '[:find ?c :in $ % :where (same _ ?c)] source rules))))
        (testing "a blank in a negated rule remains local"
          (is (= #{[17592186050012]}
                 (d/q '[:find ?c :in $ % :where [?c :id _]
                        (not (reach ?c _))] source rules))))))))

(deftest constant-function-outputs
  (doseq [disable-planner? [true false]]
    (binding [q/*disable-planner* disable-planner?
              q/*query-result-cache?* false]
      (let [db (query-db)]
        (is (= #{[17592186050001] [17592186050003]}
               (d/q '[:find ?e :where [?e :id ?id] [(subs ?id 1 2) "4"]] db)))
        (is (= #{[17592186050001] [17592186050003]}
               (d/q '[:find ?e :where [?e :flag ?f] [(identity ?f) false]] db)))
        (testing "fresh variables do not collide with user variables"
          (is (= #{[17592186050001] [17592186050003]}
                 (d/q '[:find ?__fn_result__1 :where
                        [?__fn_result__1 :id ?id] [(subs ?id 1 2) "4"]] db))))
        (testing "constants preserve disjunction and negation scopes"
          (is (= #{[17592186050001] [17592186050003]}
                 (d/q '[:find ?e :where [?e :id ?id]
                        (or [(subs ?id 0 1) "a"] [(subs ?id 0 1) "c"])] db)))
          (is (= #{[17592186050002]}
                 (d/q '[:find ?e :where [?e :id ?id]
                        (not [(subs ?id 1 2) "4"])] db)))
          (is (= #{[17592186050002]}
                 (d/q '[:find ?e :where [?e :id ?id]
                        (not-join [?id] [(subs ?id 1 2) "4"])] db)))
          (is (= #{[17592186050001] [17592186050003]}
                 (d/q '[:find ?e :where [?e :id ?id]
                        (or-join [?id] [(subs ?id 0 1) "a"] [(subs ?id 0 1) "c"])] db))))
        (testing "rule bodies and subqueries use the same normalization"
          (is (= #{[17592186050001] [17592186050003]}
                 (d/q '[:find ?e :in $ % :where (four ?e)] db
                      '[[(four ?e) [?e :id ?id] [(subs ?id 1 2) "4"]]])))
          (is (= #{[2]}
                 (d/q '[:find ?n :where
                        [(q [:find (count ?e) :where
                             [?e :id ?id] [(subs ?id 1 2) "4"]] $) [[?n]]]] db))))
        (testing "nil function returns still discard rows"
          (is (= #{}
                 (d/q '[:find ?e :where [?e :id ?id] [(identity nil) nil]] db))))
        (testing "quoted collections are constants; vectors stay bindings"
          (is (= #{[17592186050001] [17592186050002] [17592186050003]}
                 (d/q '[:find ?e :where [?e :id _]
                        [(vector 1 2) (quote [1 2])]] db)))
          (is (= #{[1 2]}
                 (d/q '[:find ?a ?b :where [(tuple 1 2) [?a ?b]]]))))))))

(deftest eager-if-values
  (doseq [disable-planner? [true false]]
    (binding [q/*disable-planner* disable-planner?
              q/*query-result-cache?* false
              qr/*symbol-resolver* qr/safe-symbol-resolver]
      (is (= #{[17592186050001 0] [17592186050002 1] [17592186050003 0]}
             (d/q '[:find ?e ?v :where [?e :flag ?f] [(if ?f 1 0) ?v]] (query-db))))
      (is (= #{[0 :then] [false :else] [nil :else]}
             (d/q '[:find ?test ?v :in [?test ...] :where [(if ?test :then :else) ?v]]
                  [0 false nil])))
      (is (= #{[true 1]}
             (d/q '[:find ?test ?v :in [?test ...] :where [(if ?test 1) ?v]] [true false])))
      (is (= #{[false]}
             (d/q '[:find ?v :where [(if true false true) ?v]]))))))

#?(:clj
   (deftest safe-math-and-function-exceptions
     (doseq [disable-planner? [true false]]
       (binding [q/*disable-planner* disable-planner?
                 q/*query-result-cache?* false
                 qr/*symbol-resolver* qr/safe-symbol-resolver]
         (let [db (query-db)]
           (is (= #{[2 1.0 2.0 8.0 3.0]}
                  (d/q '[:find ?r ?f ?c ?p ?s :in $ :where
                         [(clojure.math/round 1.6) ?r]
                         [(clojure.math/floor 1.6) ?f]
                         [(clojure.math/ceil 1.6) ?c]
                         [(clojure.math/pow 2 3) ?p]
                         [(clojure.math/sqrt 9) ?s]] db)))
           (is (thrown? StringIndexOutOfBoundsException
                        (d/q '[:find ?v :where [?e :id ?id] [(subs ?id 7 8) ?v]] db)))
           (is (thrown-with-msg? clojure.lang.ExceptionInfo #"may not receive a database"
                                 (d/q '[:find ?v :where [(clojure.math/sqrt $) ?v]] db)))
           (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Nested expression"
                                 (d/q '[:find ?e :where [?e :id ?id]
                                        [(= (subs ?id 1 2) "4")]] db))))))))

(deftest missing-status-after-updating-either-entity
  ;; #1116: missing? incorrectly kept the first of two entities created in
  ;; one transaction when its status was added in a later transaction.
  (let [items (-> (db/empty-db nil {:schema-flexibility :write :keep-history? false})
                  (d/db-with [{:db/ident :item/name :db/valueType :db.type/string
                               :db/cardinality :db.cardinality/one}
                              {:db/ident :item/status :db/valueType :db.type/keyword
                               :db/cardinality :db.cardinality/one}])
                  (d/db-with [{:item/name "a"} {:item/name "b"}]))
        by-name '[:find ?e . :in $ ?n :where [?e :item/name ?n]]
        missing '[:find ?e :in $ ?n :where [?e :item/name ?n] [(missing? $ ?e :item/status)]]]
    (doseq [disable? [false true]]
      (binding [q/*disable-planner* disable? q/*query-result-cache?* false]
        (doseq [[marked other] [["a" "b"] ["b" "a"]]]
          (let [id (d/q by-name items marked)
                other-id (d/q by-name items other)
                updated (d/db-with items [{:db/id id :item/status :done}])]
            (is (= :done (:item/status (d/entity updated id))))
            (is (= #{} (d/q missing updated marked)))
            (is (= #{[other-id]} (d/q missing updated other)))))))))

(deftest indexed-boolean-pushdown-keeps-false-bounds
  (let [db (d/db-with (db/empty-db {:flag {:db/index true}})
                      [{:db/id 17592186050001 :flag false} {:db/id 17592186050002 :flag true}])]
    (doseq [disabled? [true false]]
      (binding [q/*disable-planner* disabled? q/*query-result-cache?* false]
        (is (= #{[17592186050001]} (d/q '[:find ?e :where [?e :flag ?v] [(= ?v false)]] db)))
        (is (= #{[17592186050002]} (d/q '[:find ?e :where [?e :flag ?v] [(= ?v true)]] db)))))))

(deftest point-pushdown-preserves-other-conditions
  (let [db (d/db-with (db/empty-db {:score {:db/index true}})
                      [{:db/id 17592186050001 :score 2} {:db/id 17592186050002 :score 3}])]
    (doseq [disabled? [true false]]
      (binding [q/*disable-planner* disabled? q/*query-result-cache?* false]
        (doseq [query ['[:find ?e ?v :where [?e :score ?v] [(= ?v 2)] [(= ?v 3)]]
                       '[:find ?e ?v :where [?e :score ?v] [(>= ?v 3)] [(= ?v 2)]]
                       '[:find ?e ?v :where [?e :score ?v] [(= ?v 2)] [(>= ?v 3)]]]]
          (is (= #{} (d/q query db))))
        (is (= #{[17592186050001 2]} (d/q '[:find ?e ?v :where [?e :score ?v] [(>= ?v 2)] [(= ?v 2)]] db)))))))

(deftest projecting-away-the-attribute-can-collapse-rows
  (let [db (d/db-with (db/empty-db)
                      [{:db/id 17592186050001 :a "same" :b "same"}
                       {:db/id 17592186050002 :a "next" :b "same"}
                       {:db/id 17592186050003 :a "other" :b "same"}])]
    (doseq [disabled? [true false]
            [query n] [['[:find ?e ?v :where [?e _ ?v]] (count (set (map (juxt :e :v) (d/datoms db :eavt))))]
                       ['[:find ?e :where [?e ?a "same"]] 3]
                       ['[:find ?e ?a :where [?e ?a "same"]] 4]]]
      (binding [q/*disable-planner* disabled? q/*query-result-cache?* false]
        (is (= n (count (vec (d/q query db)))))
        (is (= 2 (count (set (d/q {:query query :args [db] :limit 2})))))))))

(deftest optional-lookup-needs-outer-entity
  (let [db (query-db)
        query '[:find ?e :where [?e :id _]
                (or-join [?e] (and [(get-else $ ?e :flag true) ?f] [(= ?f false)])
                         [?e :id "a4"])]]
    (doseq [disabled? [true false]]
      (binding [q/*disable-planner* disabled? q/*query-result-cache?* false]
        (is (= #{[17592186050001] [17592186050003]} (d/q query db)))))))

(deftest repeated-index-bounds
  (let [db (d/db-with (db/empty-db {:flag {:db/index true} :name {:db/index true}})
                      [{:db/id 17592186050001 :flag false :name "A"} {:db/id 17592186050002 :flag true :name "B"}])]
    (doseq [disabled? [true false]
            [attr lo hi] [[:flag false true] [:name "A" "B"]]
            [a b] [[lo hi] [hi lo]]
            [op expected] [['<= #{[17592186050001]}] ['>= #{[17592186050002]}]]]
      (binding [q/*disable-planner* disabled? q/*query-result-cache?* false]
        (is (= expected
               (d/q [:find '?e :where ['?e attr '?v] [(list op '?v a)] [(list op '?v b)]] db)))))))

(deftest predicate-errors-reach-caller-once
  (doseq [disabled? [true false]]
    (let [calls (atom 0)
          check (fn [_] (swap! calls inc) (throw (ex-info "boom" {:reason ::failed})))]
      (binding [q/*disable-planner* disabled? q/*query-result-cache?* false
                qr/*symbol-resolver* {'app/check check}]
        (is (= ::failed (try (d/q '[:find ?v . :where [?e :id ?v] [(app/check ?v)]] (query-db))
                             (catch #?(:clj Exception :cljs :default) e (:reason (ex-data e))))))
        (is (= 1 @calls))))))
