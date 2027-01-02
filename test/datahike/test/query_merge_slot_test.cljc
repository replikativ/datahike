(ns datahike.test.query-merge-slot-test
  "Several patterns on one entity are answered by one scan and a seek per
   further pattern. The seek only knows attribute and value, so three things a
   pattern may say were lost when it was not the one driving the scan:

   - a literal transaction, `[?e :k \"a\"] [?e :t _ 536870914]`;
   - an `added` variable shared with a sibling, `[?e :a _ _ ?op] [?e :b _ _ ?op]`;
   - a variable attribute, `[?e ?a 1] [?e ?b 4]`, which has nothing to seek by.

   Every query here is answered twice, by the planner and by the reference
   engine, and must also return what the data says."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer [is deftest testing]])
   [clojure.walk :as walk]
   [datahike.api :as d]
   [datahike.query :as q]))

(def ^:private schema
  [{:db/ident :x/k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}
   {:db/ident :x/i :db/valueType :db.type/long :db/cardinality :db.cardinality/one :db/index true}
   {:db/ident :x/s :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
   {:db/ident :x/t :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])

(defn- setup
  "tx1: a{i 1, s 4} b{i 1} c{i 1, s 9} d{i 2, s 4}.
   tx2: c loses s 9, d's s becomes 5, a and c gain t 7."
  []
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :schema-flexibility :write :keep-history? true}
        _ (d/create-database cfg)
        conn (d/connect cfg)
        _ (d/transact conn schema)
        tx1 (:max-tx (:db-after (d/transact conn [{:x/k "a" :x/i 1 :x/s 4} {:x/k "b" :x/i 1}
                                                  {:x/k "c" :x/i 1 :x/s 9} {:x/k "d" :x/i 2 :x/s 4}])))
        tx2 (:max-tx (:db-after (d/transact conn [[:db/retract [:x/k "c"] :x/s 9] {:x/k "d" :x/s 5}
                                                  {:x/k "a" :x/t 7} {:x/k "c" :x/t 7}])))
        db @conn]
    {:db db :history (d/history db) :tx1 tx1 :tx2 tx2}))

(defn- both
  "The planner's answer, after checking the reference engine gives the same."
  [query & args]
  (let [planned (apply d/q query args)
        reference (binding [q/*disable-planner* true] (apply d/q query args))]
    (is (= reference planned) (str "planner and reference engine differ on " (pr-str query)))
    planned))

(defn- ks [db result]
  (into #{} (map #(:x/k (d/entity db (first %)))) result))

(defn- with-tx
  "`query` with the symbol `TX` replaced by a transaction id, as a literal."
  [query tx]
  (walk/postwalk #(if (= 'TX %) tx %) query))

(deftest a-literal-transaction-on-a-second-pattern-is-compared
  (let [{:keys [db history tx1 tx2]} (setup)]
    (doseq [[label d] [["current" db] ["history" history]]]
      (testing label
        (testing "beside a unique lookup"
          (is (= #{} (both (with-tx '[:find ?e :where [?e :x/k "a"] [?e :x/t _ TX]] tx1) d)))
          (is (= #{"a"} (ks db (both (with-tx '[:find ?e :where [?e :x/k "a"] [?e :x/t _ TX]] tx2) d)))))
        (testing "beside an indexed value"
          (is (= #{} (both (with-tx '[:find ?e :where [?e :x/i 1] [?e :x/t _ TX]] tx1) d)))
          (is (= #{"a" "c"} (ks db (both (with-tx '[:find ?e :where [?e :x/i 1] [?e :x/t _ TX]] tx2) d)))))
        (testing "under not"
          (is (= #{"a" "b" "c"}
                 (ks db (both (with-tx '[:find ?e :where [?e :x/i 1] (not [?e :x/t _ TX])] tx1) d))))
          (is (= #{"b"}
                 (ks db (both (with-tx '[:find ?e :where [?e :x/i 1] (not [?e :x/t _ TX])] tx2) d)))))
        (testing "in an or branch and in a rule body"
          (is (= #{"a" "c"}
                 (ks db (both (with-tx '[:find ?e :where [?e :x/i 1]
                                         (or [?e :x/t _ TX] [?e :x/k "zz" TX])] tx2) d))))
          (is (= #{"a" "c"}
                 (ks db (both '[:find ?e :in $ % :where [?e :x/i 1] (stamped ?e)] d
                              [(with-tx '[(stamped ?e) [?e :x/t _ TX]] tx2)])))))
        (testing "on a single pattern, and with a variable attribute"
          (is (= #{"a" "c"} (ks db (both (with-tx '[:find ?e :where [?e :x/t _ TX]] tx2) d))))
          (is (= #{} (both (with-tx '[:find ?e :where [?e :x/t _ TX]] tx1) d))))
        (testing "the transaction as an input is unchanged"
          (is (= #{} (both '[:find ?e :in $ ?tx :where [?e :x/i 1] [?e :x/t _ ?tx]] d tx1)))
          (is (= #{"a" "c"}
                 (ks db (both '[:find ?e :in $ ?tx :where [?e :x/i 1] [?e :x/t _ ?tx]] d tx2)))))))))

(deftest an-added-variable-shared-by-two-patterns-is-unified
  (let [{:keys [db history]} (setup)
        named (fn [result] (into #{} (map (fn [[e p]] [(:x/k (d/entity db e)) p])) result))]
    (testing "history: c's s was asserted and retracted, its i only asserted"
      (is (= #{["a" true] ["c" true] ["d" true]}
             (named (both '[:find ?e ?p :where [?e :x/i _ _ ?p] [?e :x/s _ _ ?p]] history))))
      (is (= #{["a" true] ["c" true] ["d" true]}
             (named (both '[:find ?e ?p :where [?e :x/k _ _ ?p] [?e :x/i _ _ ?p] [?e :x/s _ _ ?p]]
                          history))))
      (is (= #{["a" true] ["c" true] ["d" true]}
             (named (both '[:find ?e ?p :where [?e :x/i _ _ ?p]
                            [(get-else $ ?e :x/t 0) ?v] [?e :x/s _ _ ?p]] history)))))
    (testing "distinct variables still pair every combination"
      (is (= #{["a" true true] ["c" true true] ["c" true false] ["d" true true] ["d" true false]}
             (into #{} (map (fn [[e p r]] [(:x/k (d/entity db e)) p r]))
                   (both '[:find ?e ?p ?r :where [?e :x/i _ _ ?p] [?e :x/s _ _ ?r]] history)))))
    (testing "current: everything is an assertion"
      (is (= #{["a" true] ["d" true]}
             (named (both '[:find ?e ?p :where [?e :x/i _ _ ?p] [?e :x/s _ _ ?p]] db)))))))

(deftest patterns-with-a-variable-attribute-on-one-entity
  (let [{:keys [db history]} (setup)
        named (fn [result] (into #{} (map (fn [[e & more]] (into [(:x/k (d/entity db e))] (map (partial d/ident db)) more))) result))]
    (doseq [[label d] [["current" db] ["history" history]]]
      (testing label
        (is (= #{["a" :x/i :x/s]}
               (named (both '[:find ?e ?a ?b :where [?e ?a 1] [?e ?b 4] [?e :x/i 1]] d))))
        (is (= #{["a" :x/i :x/s :x/k]}
               (named (both '[:find ?e ?a ?b ?c :where [?e ?a 1] [?e ?b 4] [?e ?c "a"]] d))))
        (testing "the same attribute variable twice"
          (is (= #{} (both '[:find ?e ?a :where [?e ?a 1] [?e ?a 4]] d)))
          (is (= #{["a" :x/t] ["c" :x/t]}
                 (named (both '[:find ?e ?a :where [?e ?a 7] [?e ?a ?v] [(= ?v 7)]] d)))))
        (testing "beside a ground attribute it is unchanged"
          (is (= #{["a" :x/s]} (named (both '[:find ?e ?a :where [?e :x/i 1] [?e ?a 4]] d)))))))
    (testing "under not"
      (is (= #{"b" "c"} (ks db (both '[:find ?e :where [?e :x/i 1] (not [?e ?la 4])] db))))
      (is (= #{"b" "c"} (ks db (both '[:find ?e :where [?e :x/i 1] (not [?e ?la 4])] history))))
      (is (= #{["a" :x/i] ["b" :x/i] ["c" :x/i]}
             (named (both '[:find ?e ?a :where [?e ?a 1] (not [?e ?a 4])] db)))))))

(deftest a-negation-with-a-local-variable-on-a-history-database
  ;; The folded negation's `?local` was projected from a datom that a
  ;; satisfied negation does not have.
  (let [{:keys [db history]} (setup)
        a (d/q '[:find ?e . :where [?e :x/k "a"]] db)
        b (d/q '[:find ?e . :where [?e :x/k "b"]] db)
        c (d/q '[:find ?e . :where [?e :x/k "c"]] db)]
    (is (= #{"a" "b"}
           (ks db (both '[:find ?e :in $ [?e ...]
                          :where [?e :x/i 1] (not [?e :x/s ?local _ false])]
                        history [a b c]))))
    (is (= #{"a" "b"}
           (ks db (both '[:find ?e :where [?e :x/i 1] (not [?e :x/s ?local _ false])] history))))))

(deftest an-added-slot-on-an-as-of-or-since-view
  ;; Such a view holds what survived, all of it asserted. c's `s 9` was
  ;; retracted in tx2; the reference engine answered with it for `added` true,
  ;; having dropped the retraction before working out what survived.
  (let [{:keys [db tx1 tx2]} (setup)]
    (doseq [[label view] [["as-of" (d/as-of db tx2)] ["since" (d/since db (dec tx1))]]]
      (testing label
        (is (= #{} (both '[:find ?e :where [?e :x/s 9 _ true]] view)))
        (is (= #{} (both '[:find ?e :where [?e :x/i 1] [?e :x/s 9 _ true]] view)))
        (is (= #{"a"} (ks db (both '[:find ?e :where [?e :x/i 1] [?e :x/s 4 _ true]] view))))
        (is (= #{} (both '[:find ?e :where [?e :x/i 1] [?e :x/s 4 _ false]] view)))))
    (testing "as of tx1 the value is still there"
      (is (= #{"c"} (ks db (both '[:find ?e :where [?e :x/s 9 _ true]] (d/as-of db tx1))))))))

#?(:clj
   (deftest an-aggregate-over-a-join-honours-the-added-slot
     ;; Large enough for the index-ordered sum, which read e, a and v only.
     (let [cfg {:store {:backend :memory :id (random-uuid)}
                :schema-flexibility :write :keep-history? false}
           _ (d/create-database cfg)
           conn (d/connect cfg)]
       (d/transact conn [{:db/ident :lk :db/valueType :db.type/long
                          :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                         {:db/ident :rk :db/valueType :db.type/long
                          :db/cardinality :db.cardinality/one :db/index true}
                         {:db/ident :amount :db/valueType :db.type/long
                          :db/cardinality :db.cardinality/one}])
       (d/transact conn (vec (concat (for [i (range 600)] {:lk i})
                                     (for [i (range 600)] {:rk i :amount 1}))))
       (is (= 600 (both '[:find (sum ?v) . :with ?r
                          :where [?l :lk ?k] [?r :rk ?k] [?r :amount ?v]] @conn)))
       (is (= 600 (both '[:find (sum ?v) . :with ?r
                          :where [?l :lk ?k] [?r :rk ?k] [?r :amount ?v _ true]] @conn)))
       (is (nil? (both '[:find (sum ?v) . :with ?r
                         :where [?l :lk ?k] [?r :rk ?k] [?r :amount ?v nil false]] @conn))))))

(deftest a-negation-keeps-its-local-variables-local
  ;; `?local` occurs only inside the `not`. Restating the literal transaction
  ;; must leave the clause a plain `not`: as a `not-join` over the body's
  ;; variables it demanded a binding for `?local` from outside.
  (let [{:keys [db history tx1 tx2]} (setup)]
    (doseq [[label d] [["current" db] ["history" history]]]
      (testing label
        (is (= #{"a" "b" "c"}
               (ks db (both (with-tx '[:find ?e :where [?e :x/i 1] (not [?e :x/t ?local TX])] tx1) d))))
        (is (= #{"b"}
               (ks db (both (with-tx '[:find ?e :where [?e :x/i 1] (not [?e :x/t ?local TX])] tx2) d))))
        (is (= #{}
               (both (with-tx '[:find ?e :where [?e :x/k "a"] (not [?e :x/t ?local TX])] tx2) d)))))))

(deftest an-added-variable-shared-across-slots-and-inputs
  (let [{:keys [db history]} (setup)
        a (d/q '[:find ?e . :where [?e :x/k "a"]] db)
        c (d/q '[:find ?e . :where [?e :x/k "c"]] db)
        named (fn [result] (into #{} (map (fn [[e p]] [(:x/k (d/entity db e)) p])) result))]
    (testing "entities from a collection input"
      (is (= #{["a" true]}
             (named (both '[:find ?e ?p :in $ [?e ...] :where [?e :x/i _ _ ?p] [?e :x/s _ _ ?p]]
                          db [a c]))))
      (is (= #{["a" true] ["c" true]}
             (named (both '[:find ?e ?p :in $ [?e ...] :where [?e :x/i _ _ ?p] [?e :x/s _ _ ?p]]
                          history [a c]))))
      (is (= #{["a" true]}
             (named (both '[:find ?e ?p :in $ [?e ...] :where [?e :x/i 1] [?e :x/s _ _ ?p]]
                          db [a c])))))
    (testing "the variable is also a VALUE of a sibling pattern"
      ;; x/t 7 is no boolean, so nothing can satisfy both patterns
      (is (= #{} (both '[:find ?e :where [?e :x/t ?p] [?e :x/s _ _ ?p]] db)))
      (is (= #{} (both '[:find ?e ?p :where [?e :x/s _ _ ?p] [?e :x/t ?p]] history))))))

(defn- permutations [xs]
  (if (empty? xs)
    [[]]
    (for [i (range (count xs))
          more (permutations (concat (take i xs) (drop (inc i) xs)))]
      (into [(nth xs i)] more))))

(defn- in-every-order
  "The answer to `:find find :where clauses`, after checking that the planner and
   the reference engine agree on it for every order of the clauses."
  [find clauses & args]
  (let [answers (into #{}
                      (map (fn [order]
                             (apply both (vec (concat [:find] find [:where] order)) args)))
                      (permutations clauses))]
    (is (= 1 (count answers)) (str "the clause order changes the answer to " (pr-str clauses)))
    (first answers)))

(deftest two-groups-joined-by-any-slot
  ;; The entity `?p` has a second pattern, and only that one has the variable
  ;; shared with `?r`. The producing group handed on the VALUE of that pattern
  ;; whichever slot the variable was in.
  (let [{:keys [db history tx1 tx2]} (setup)
        ids (into {} (d/q '[:find ?k ?e :where [?e :x/k ?k]] db))]
    (doseq [[label d] [["current" db] ["history" history]]]
      (testing label
        (testing "a transaction variable"
          (doseq [second-pattern '[[?p :x/k ?k] [?p :x/i 1] [?p :x/k "a"]]]
            ;; a's t is from tx2, as are c's t and d's s 5
            (is (= #{[(ids "a")] [(ids "c")]}
                   (in-every-order '[?r] [second-pattern '[?p :x/t _ ?tx] '[?r :x/t 7 ?tx]] d)))
            (is (= #{[tx2]}
                   (in-every-order '[?tx] [second-pattern '[?p :x/t _ ?tx] '[?r :x/t _ ?tx]] d)))
            (is (= #{[(ids "d") tx2]}
                   (in-every-order '[?r ?tx] [second-pattern '[?p :x/t _ ?tx] '[?r :x/s 5 ?tx]] d)))))
        (testing "the transaction as the entity of the other group"
          (is (= 1 (count (in-every-order '[?when] '[[?p :x/k "a"] [?p :x/t _ ?tx]
                                                     [?tx :db/txInstant ?when]] d)))))
        (testing "a value variable was right and stays so"
          (is (= #{[(ids "a")] [(ids "c")]}
                 (in-every-order '[?r] '[[?p :x/k "a"] [?p :x/t ?v] [?r :x/t ?v]] d))))
        (testing "the entity"
          (is (= #{[7]} (in-every-order '[?v] '[[?p :x/k "a"] [?p :x/i 1] [?p :x/t ?v]] d))))
        (testing "a disjunction, a rule and an aggregate over the join"
          (is (= #{[(ids "a")] [(ids "c")]}
                 (both '[:find ?r :where (or-join [?r]
                                                  (and [?p :x/k "a"] [?p :x/t _ ?tx] [?r :x/t 7 ?tx]))] d)
                 (both '[:find ?r :in $ % :where (beside ?r)] d
                       '[[(beside ?r) [?p :x/k "a"] [?p :x/t _ ?tx] [?r :x/t 7 ?tx]]])))
          (is (= #{[(ids "b")] [(ids "d")]}
                 (both '[:find ?e :where [?e :x/k _]
                         (not-join [?e] [?p :x/k "a"] [?p :x/t _ ?tx] [?e :x/t 7 ?tx])] d)))
          (is (= [[2]] (vec (both '[:find (count ?r) :where [?p :x/k "a"] [?p :x/t _ ?tx]
                                    [?r :x/t _ ?tx]] d)))))))
    (testing "an added variable"
      ;; c's `s 9` is the only one retracted beside d's `s 4`
      (is (= #{[true]} (in-every-order '[?op] '[[?p :x/k "a"] [?p :x/s _ _ ?op] [?r :x/s _ _ ?op]] db)))
      (is (= #{[true]} (in-every-order '[?op] '[[?p :x/k "a"] [?p :x/s _ _ ?op] [?r :x/s _ _ ?op]] history)))
      (is (= #{[true] [false]}
             (in-every-order '[?op] '[[?p :x/k "c"] [?p :x/s _ _ ?op] [?r :x/s _ _ ?op]] history)))
      (is (= #{[(ids "c") 9] [(ids "d") 4]}
             (in-every-order '[?r ?v] '[[?p :x/k "c"] [?p :x/s _ _ ?op] [?r :x/s ?v _ ?op]
                                        [(false? ?op)]] history))))
    (testing "as of and since, where the views hold different transactions"
      (is (= #{} (in-every-order '[?r] '[[?p :x/k "a"] [?p :x/t _ ?tx] [?r :x/t 7 ?tx]] (d/as-of db tx1))))
      (is (= #{[(ids "a")] [(ids "c")]}
             (in-every-order '[?r] '[[?p :x/k ?k] [?p :x/t _ ?tx] [?r :x/t 7 ?tx]] (d/as-of db tx2))
             (in-every-order '[?r] '[[?p :x/s ?v] [?p :x/s _ ?tx] [?r :x/t 7 ?tx]] (d/since db tx1)))))))

(deftest several-groups-joined-to-one-by-the-same-variable
  ;; Each further group restricts the join. Their matches were collected one
  ;; after the other, which answers with the union.
  (let [{:keys [db history]} (setup)
        ids (into {} (d/q '[:find ?k ?e :where [?e :x/k ?k]] db))]
    (doseq [[label d] [["current" db] ["history" history]]]
      (testing label
        (testing "s 4 is a's in both, s 5 is d's; no i is 4, 5 or 9"
          (is (= #{} (in-every-order '[?v] '[[?a :x/s ?v] [?b :x/s ?v] [?c :x/i ?v]] d)))
          (is (= #{} (in-every-order '[?v] '[[?a :x/i ?v] [?b :x/s ?v] [?c :x/i ?v]] d))))
        (testing "through the transaction"
          ;; s 5 and t are of tx2, k and i of tx1
          (is (= #{} (in-every-order '[?tx] '[[?a :x/s _ ?tx] [?b :x/t _ ?tx] [?c :x/i _ ?tx]] d)))
          (is (= 1 (count (in-every-order '[?tx] '[[?a :x/s 5 ?tx] [?b :x/t _ ?tx] [?c :x/s _ ?tx]] d)))))
        (testing "through the entity, with two variables on the producer"
          (is (= #{} (in-every-order '[?e] '[[?e :x/i 1 ?tx] [?a :x/t _ ?tx] [?b :x/k _ ?tx]] d)))
          (is (= #{[(ids "a")] [(ids "b")] [(ids "c")]}
                 (in-every-order '[?e] '[[?e :x/i 1 ?tx] [?a :x/s 4 ?tx] [?b :x/k _ ?tx]] history))))))))

(deftest two-scans-that-share-an-attribute-variable
  ;; Each waited for the other to bind `?a`, so neither was runnable. What went
  ;; first was then up to the hash order of the clauses, thus to the names of
  ;; the variables, and a predicate that went first dropped every row.
  (let [{:keys [db]} (setup)]
    (doseq [i (range 20)]
      (let [[e f a v w] (map #(symbol (str % i)) ["?e" "?f" "?a" "?v" "?w"])]
        (is (= #{[4 5] [5 4]}
               (both [:find v w :where [e a v] [f a w] [f :x/i '_] [e :x/s '_] [f :x/s '_]
                      [(list 'not= v w)] [(list '< 3 v 6)] [(list '< 3 w 6)]] db)))))))

(deftest a-history-scan-in-value-order
  ;; The scan of an indexed value range, or one driven by the values of another
  ;; group, visits the entities in the order of their values. The further
  ;; patterns were read with a cursor that only moves forward through the
  ;; entities, so an entity after a larger one was lost.
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :schema-flexibility :write :keep-history? true}
        _ (d/create-database cfg)
        conn (d/connect cfg)
        _ (d/transact conn schema)
        _ (d/transact conn (vec (for [i (range 30)] {:x/k (str "k" i) :x/i (- 30 i) :x/t i})))]
    (doseq [[label d] [["current" @conn] ["history" (d/history @conn)]]]
      (testing label
        (is (= (set (for [i (range 30)] [(- 30 i) i]))
               (both '[:find ?i ?t :where [?e :x/i ?i] [?e :x/t ?t] [(>= ?i 1)]] d)))
        (is (= (set (for [i (range 21)] [(- 30 i) (str "k" i)]))
               (both '[:find ?i ?k :where [?e :x/i ?i] [?e :x/k ?k] [(>= ?i 10)]] d)))
        ;; f's t is e's i, for 1 to 29
        (is (= (set (for [i (range 1 30)] [(str "k" i) i (str "k" (- 30 i))]))
               (both '[:find ?k ?t ?l :where [?f :x/k ?k] [?f :x/t ?t] [?e :x/i ?t] [?e :x/k ?l]] d)))
        (is (= #{["k28" "k2"] ["k3" "k27"]}
               (both '[:find ?k ?l :in $ [?k ...]
                       :where [?f :x/k ?k] [?f :x/t ?t] [?e :x/i ?t] [?e :x/k ?l]] d ["k28" "k3"])))))))
