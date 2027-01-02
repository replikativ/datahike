(ns datahike.test.query-aggregates-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer        [is deftest testing]])
   [clojure.core.async :refer [<!]]
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as dq]
   [datahike.query.resolve :as qr]
   [datahike.test.async #?(:clj :refer :cljs :refer-macros) [deftest-async]]))

(defn- connect!
  "Create + connect to `cfg`. Returns a channel yielding the connection so the
   body works on both JVM (sync) and cljs (async writer)."
  [cfg]
  (clojure.core.async/go
    #?(:clj  (do (d/create-database cfg) (d/connect cfg))
       :cljs (do (<! (d/create-database cfg)) (<! (d/connect cfg {:sync? false}))))))

(defn sort-reverse [xs]
  (reverse (sort xs)))

;; ---------------------------------------------------------------------------
;; The aggregate contract, stated once.
;;
;; This table exists because there was no single place asserting it: `variance`
;; and `stddev` had drifted to the SAMPLE estimator on the columnar path (÷n−1)
;; while the reference used the population one (÷n) — 82.667 against 62 on the
;; same data, and ##NaN against 0.0 for a one-element group. Every path that
;; claims an aggregate must answer this table, so anything reimplementing one
;; (the columnar delegate in `secondary-integration-test`) reuses it.
;;
;; The two decisions it pins:
;;   * variance/stddev are POPULATION statistics. A query's answer set IS the
;;     population — it is not a sample drawn from a larger one — so ÷n is the
;;     right denominator, and it keeps them total: a singleton group is 0.0,
;;     never NaN. Matches Datomic (measured on peer 1.0.7387).
;;   * The central-tendency aggregates are REAL-VALUED: avg and median return
;;     doubles even when the division is exact, and median does so for an odd
;;     count too, so the result TYPE never depends on how many rows happened to
;;     match. `sum`/`min`/`max` preserve the column's own type. Datomic truncates
;;     an even median to the inputs' type (2 for [1 2 3 4]); we deliberately do
;;     not — a median is real-valued in general, truncating it would be
;;     inconsistent with avg (which Datomic itself returns as a double), and a
;;     columnar delegate computing in doubles could not answer it.
(def aggregate-contract
  [{:agg 'avg      :in [10 15 20 35 75] :expect 31.0  :real? true
    :note "real-valued even when it divides exactly"}
   {:agg 'avg      :in [1 2]            :expect 1.5   :real? true}
   {:agg 'variance :in [10 15 20 35 75] :expect 554.0 :real? true
    :note "population: mean 31, sum sq dev 2770, ÷5"}
   {:agg 'variance :in [10 20 30 12]    :expect 62.0  :real? true}
   {:agg 'variance :in [7]              :expect 0.0   :real? true
    :note "total on a singleton — the sample estimator gives NaN here"}
   {:agg 'stddev   :in [10 15 20 35 75] :expect 23.53720459187964 :real? true}
   {:agg 'stddev   :in [7]              :expect 0.0   :real? true}
   {:agg 'median   :in [10 15 20 35 75] :expect 20.0  :real? true
    :note "odd count is real-valued too — the type must not depend on the row count"}
   {:agg 'median   :in [1 2 3 4]        :expect 2.5   :real? true}
   {:agg 'median   :in [10 20 30 12]    :expect 16.0  :real? true
    :note "even count -> real, not Datomic's truncated 16"}
   {:agg 'sum      :in [10 15 20 35 75] :expect 155   :real? false
    :note "exact: stays integral, no float rounding"}
   {:agg 'min      :in [10 15 20 35 75] :expect 10    :real? false}
   {:agg 'max      :in [10 15 20 35 75] :expect 75    :real? false}
   {:agg 'count    :in [10 15 20 35 75] :expect 5     :real? false}])

(defn- close-enough?
  [expected actual]
  (and (number? actual) (< (abs (- (double expected) (double actual))) 1e-9)))

(deftest test-aggregate-over-a-mixed-type-column
  ;; The fused aggregate path materializes typed column arrays and used to pick
  ;; the array type by sampling ROW 0. A column holding 10 then 2.5 was typed
  ;; long[] and every Double truncated: `(sum ?x)` answered 12 instead of 12.5 —
  ;; and swapping the two rows made the same query correct, which is the
  ;; signature of the bug. No secondary index is involved, and an undeclared
  ;; attribute or `:schema-flexibility :read` makes a mixed column easy to
  ;; produce, so this reached ordinary queries.
  (let [db-of (fn [vals]
                (d/db-with (db/empty-db {})
                           (vec (map-indexed (fn [i v] {:db/id (+ 17592186050001 i) :num/v v}) vals))))
        agree? (fn [vals query]
                 (binding [dq/*query-result-cache?* false]
                   (let [d (db-of vals)
                         p (binding [dq/*disable-planner* false] (d/q query d))
                         r (binding [dq/*disable-planner* true] (d/q query d))]
                     [(= p r) p r])))]
    (testing "a Double anywhere in the column is not truncated"
      (doseq [vals [[10 2.5] [2.5 10] [1 2 3.5] [3.5 1 2]]
              q '[[:find (sum ?x) :where [?e :num/v ?x]]
                  [:find (min ?x) :where [?e :num/v ?x]]
                  [:find (avg ?x) :where [?e :num/v ?x]]]]
        (let [[ok? p r] (agree? vals q)]
          (is ok? (str q " over " (pr-str vals) " — planner " (pr-str p)
                       " vs reference " (pr-str r))))))

    (testing "a mixed column used as a GROUP KEY keeps each value's own type"
      ;; Widening the column instead of declining would answer the group `10`
      ;; as `10.0` — the projection must return the value as stored.
      (let [[ok? p r] (agree? [10 2.5] '[:find ?x (count ?e) :where [?e :num/v ?x]])]
        (is ok? (str "grouped — planner " (pr-str p) " vs reference " (pr-str r)))))

    (testing "homogeneous columns still take the fast path and agree"
      (doseq [vals [[10 15 20] [1.5 2.5] ["b" "a" "c"]]]
        (let [[ok? p r] (agree? vals '[:find (min ?x) :where [?e :num/v ?x]])]
          (is ok? (str "min over " (pr-str vals) " — planner " (pr-str p)
                       " vs reference " (pr-str r))))))))

(deftest test-aggregate-contract
  (doseq [{:keys [agg in expect real? note]} aggregate-contract
          ;; both engines: the compiled planner and the reference relational one
          disable-planner? [false true]]
    (let [label (str "(" agg " " (pr-str in) ")"
                     (when note (str " — " note))
                     (if disable-planner? " [reference]" " [planner]"))
          actual (binding [dq/*disable-planner* disable-planner?]
                   (ffirst (d/q {:find [(list agg '?x)] :in '[[?x ...]]} in)))]
      (is (close-enough? expect actual) label)
      ;; the TYPE is half the contract — a truncating median or an integral avg
      ;; passes a tolerance check while still being the wrong answer. cljs has
      ;; one numeric type, so this can only be asserted on the JVM.
      #?(:clj
         (if real?
           (is (double? actual) (str label " must be real-valued"))
           (is (not (double? actual)) (str label " must preserve the input type")))))))

(deftest test-avg-is-the-nearest-double
  ;; EXACT equality, deliberately: the contract test above compares with
  ;; a tolerance, and this bug is one unit in the last place.
  ;;
  ;; `avg` over longs divided exactly and then called `double` on the
  ;; Ratio. `Ratio.doubleValue` goes through BigDecimal with DECIMAL64
  ;; -- sixteen significant digits -- so it is not the nearest double,
  ;; and the answer disagreed in the last digit with SQLite,
  ;; PostgreSQL's float8 and plain IEEE division.
  ;;
  ;; The values are carried as [index value] pairs with `:with`, because
  ;; a `[?x ...]` collection binding is a SET: twenty-three copies of
  ;; 165 collapse to one and the average is of the DISTINCT values.
  (let [avg-of (fn [xs]
                 (ffirst (d/q '{:find [(avg ?x)] :in [[[?i ?x] ...]] :with [?i]}
                              (map-indexed vector xs))))]
    (doseq [disable-planner? [false true]]
      (binding [dq/*disable-planner* disable-planner?]
        (let [label (if disable-planner? " [reference]" " [planner]")]
          (is (= (/ 4615.0 28)
                 (avg-of (concat (repeat 23 165) (repeat 5 164))))
              (str "28 longs summing to 4615" label))
          (is (= (/ 519.0 203)
                 (avg-of (concat (repeat 90 2) (repeat 113 3))))
              (str "203 longs summing to 519" label)))))
    ;; JVM only: `bigint` is not in cljs.core, and there are no Ratios
    ;; in ClojureScript for `exact->double` to convert in the first
    ;; place -- `/` is already double division there. Writing it
    ;; unguarded in a .cljc file is what turned node-cljs-test red.
    #?(:clj
       (testing "a ratio too large for exact doubles still converts"
         (is (double? (avg-of [(* 3 (bigint 9007199254740993)) 1])))))))

(deftest-async test-aggregates
  (let [monsters [["Cerberus" 3]
                  ["Medusa" 1]
                  ["Cyclops" 1]
                  ["Chimera" 1]]]
    (testing "with"
      (is (= (d/q '[:find ?heads
                    :with ?monster
                    :in   [[?monster ?heads]]]
                  [["Medusa" 1]
                   ["Cyclops" 1]
                   ["Chimera" 1]])
             [[1] [1] [1]])))

    (testing "Wrong grouping without :with"
      (is (= (d/q '[:find (sum ?heads)
                    :in   [[?monster ?heads]]]
                  monsters)
             [[4]])))

    (testing "Multiple aggregates, correct grouping with :with"
      (is (= (d/q '[:find (sum ?heads) (min ?heads) (max ?heads) (count ?heads) (count-distinct ?heads)
                    :with ?monster
                    :in   [[?monster ?heads]]]
                  monsters)
             [[6 1 3 4 2]])))

    (testing "Min and max are using comparator instead of default compare"
      ;; Wrong: using js '<' operator
      ;; (apply min [:a/b :a-/b :a/c]) => :a-/b
      ;; (apply max [:a/b :a-/b :a/c]) => :a/c
      ;; Correct: use IComparable interface
      ;; (sort compare [:a/b :a-/b :a/c]) => (:a/b :a/c :a-/b)
      (is (= (d/q '[:find (min ?x) (max ?x)
                    :in [?x ...]]
                  [:a-/b :a/b])
             [[:a/b :a-/b]]))

      (is (= (d/q '[:find (min 2 ?x) (max 2 ?x)
                    :in [?x ...]]
                  [:a/b :a-/b :a/c])
             [[[:a/b :a/c] [:a/c :a-/b]]])))

    (testing "Grouping and parameter passing"
      (is (= (set (d/q '[:find ?color (max ?amount ?x) (min ?amount ?x)
                         :in   [[?color ?x]] ?amount]
                       [[:red 1]  [:red 2] [:red 3] [:red 4] [:red 5]
                        [:blue 7] [:blue 8]]
                       3))
             #{[:red  [3 4 5] [1 2 3]]
               [:blue [7 8]   [7 8]]})))

    (testing "avg aggregate"
      ;; real-valued even when it divides exactly: 155/5 = 31.0, not 31
      (is (= (ffirst (d/q '[:find (avg ?x)
                            :in [?x ...]]
                          [10 15 20 35 75]))
             31.0)))

    (testing "median aggregate"
      (is (= (ffirst (d/q '[:find (median ?x)
                            :in [?x ...]]
                          [10 15 20 35 75]))
             20.0)))

    (testing "variance aggregate"
      (is (= (ffirst (d/q '[:find (variance ?x)
                            :in [?x ...]]
                          [10 15 20 35 75]))
             554.0)))

    (testing "stddev aggregate"
      (is (= (ffirst (d/q '[:find (stddev ?x)
                            :in [?x ...]]
                          [10 15 20 35 75]))
             23.53720459187964)))

    (testing "Custom aggregates"
      (let [data   [[:red 1]  [:red 2] [:red 3] [:red 4] [:red 5]
                    [:blue 7] [:blue 8]]
            result #{[:red [5 4 3 2 1]] [:blue [8 7]]}]

        (is (= (set (d/q '[:find ?color (aggregate ?agg ?x)
                           :in   [[?color ?x]] ?agg]
                         data
                         sort-reverse))
               result))

        #?(:clj
           (is (= (set (d/q '[:find ?color (datahike.test.query-aggregates-test/sort-reverse ?x)
                              :in   [[?color ?x]]]
                            data))
                  result))))))

  (testing "Aggregate with predicate filter"
    ;; Regression: the columnar aggregate path (via stratum) skipped
    ;; attached-preds, so predicates in WHERE were ignored for COUNT/SUM.
    (let [cfg {:store {:backend :memory :id (random-uuid)}
               :schema-flexibility :write
               :keep-history? true}
          conn (<! (connect! cfg))]
      (<! (d/transact! conn [{:db/ident :num/v :db/valueType :db.type/long
                              :db/cardinality :db.cardinality/one}]))
      (<! (d/transact! conn [{:num/v 1} {:num/v 2} {:num/v 3} {:num/v 4} {:num/v 5}]))
      (let [db (d/db conn)]
        (is (= [[3]] (d/q '{:find [(count ?e)]
                            :where [[?e :num/v ?v] [(> ?v 2)]]} db))
            "COUNT with > predicate")
        (is (= [[12]] (d/q '{:find [(sum ?v)]
                             :where [[?e :num/v ?v] [(> ?v 2)]]} db))
            "SUM with > predicate")
        (is (= [[2]] (d/q '{:find [(count ?e)]
                            :where [[?e :num/v ?v] [(< ?v 3)]]} db))
            "COUNT with < predicate"))
      (d/release conn))))

(deftest test-aggregate-names-match-the-implementations
  ;; `qr/aggregate-names` lives away from the map it names, because in
  ;; ClojureScript `datahike.query` requires `datahike.query.execute`
  ;; and so `execute` cannot reach back for the map. Two sources of
  ;; truth drift; this makes the drift fail loudly instead of quietly
  ;; losing the "that is an aggregate" message for a new aggregate.
  (is (= (set (keys dq/built-in-aggregates)) qr/aggregate-names)))

(deftest test-an-aggregate-in-where-says-where-it-belongs
  ;; Writing `[(sum ?c) ?total]` in :where is a SQL habit, not a typo,
  ;; and `Unknown predicate/function 'sum` sends the reader looking for
  ;; a missing require. :where binds values row by row; an aggregate has
  ;; no value until the rows are grouped.
  (let [msg (try (d/q '{:find [?total]
                        :in [[[?i ?c] ...]]
                        :where [[(sum ?c) ?total]]}
                      [[0 1] [1 2]])
                 nil
                 (catch #?(:clj Exception :cljs js/Error) e
                   #?(:clj (ex-message e) :cljs (.-message e))))]
    (is (some? msg) "an aggregate in :where must still be an error")
    (is (re-find #"aggregate" msg) msg)
    (is (re-find #":find" msg) msg))
  (testing "a genuinely unknown function keeps its own message"
    (let [msg (try (d/q '{:find [?t]
                          :in [[[?i ?c] ...]]
                          :where [[(no-such-fn ?c) ?t]]}
                        [[0 1]])
                   nil
                   (catch #?(:clj Exception :cljs js/Error) e
                     #?(:clj (ex-message e) :cljs (.-message e))))]
      (is (some? msg))
      (is (re-find #"(?i)unknown" msg) msg))))

(deftest test-order-by-limit-offset-in-the-map-form
  ;; These already existed and were not discoverable: `q`'s docstring was
  ;; one line, `:order-by` appeared nowhere, and the only pagination
  ;; example used the wrapper form. A caller who did not know reached for
  ;; `(->> (q …) (sort-by …) (take k))` instead, which is where BIRD's
  ;; Datalog candidate lost answers.
  ;;
  ;; The syntax is FLAT -- `[?c :desc]`, not `[[?c :desc]]` -- which is
  ;; worth a test of its own, and an aggregate is ordered by its column
  ;; INDEX because it has no variable to name.
  (let [rows [[0 "a" 30] [1 "b" 10] [2 "c" 20]]
        q (fn [extra]
            (d/q (merge '{:find [?n ?c]
                          :in [[[?e ?n ?c] ...]]
                          :where []}
                        extra)
                 rows))]
    (is (= [["b" 10] ["c" 20] ["a" 30]] (q '{:order-by ?c})) "bare var is ascending")
    (is (= [["a" 30]] (q '{:order-by [?c :desc] :limit 1})))
    (is (= [["c" 20]] (q '{:order-by [?c] :offset 1 :limit 1})))
    (is (= [["a" 30] ["c" 20] ["b" 10]] (q '{:order-by [1 :desc]}))
        "a zero-based column index orders the same way")
    (is (thrown-with-msg? #?(:clj clojure.lang.ExceptionInfo :cljs js/Error)
                          #"indices are 0-based"
                          (q '{:order-by [2 :desc]})))
    (testing "the nested spelling is refused rather than silently ignored"
      (is (thrown? #?(:clj Exception :cljs js/Error)
                   (q '{:order-by [[?c :desc]]}))))))

(deftest test-sum-over-floats-is-order-independent
  ;; `(reduce + 0 coll)` over doubles loses terms that are small beside
  ;; the running total, and WHICH terms it loses depends on the order
  ;; the plan produced -- so the last digits of an answer were a
  ;; property of the query plan. BIRD, which grades on exact equality,
  ;; marks a correct query wrong for it.
  ;;
  ;; Compensated for floats only: integers, ratios and BigDecimals are
  ;; already exact, and routing them through a double would LOSE
  ;; precision past 2^53.
  (let [sum-of (fn [xs]
                 (ffirst (d/q '{:find [(sum ?x)] :in [[[?i ?x] ...]] :with [?i]}
                              (map-indexed vector xs))))
        bird [1.0E16 1.0 1.0 1.0 1.0 -1.0E16]]
    (testing "the naive total depends on the order; the compensated one does not"
      (is (= 0.0 (reduce + 0 bird)) "what naive summation answers")
      (is (= 4.0 (sum-of bird)) "the true total")
      (is (= 4.0 (sum-of (reverse bird))))
      (is (= 4.0 (sum-of (shuffle bird)))))
    (testing "an integer sum stays exact past 2^53"
      (let [big (inc (long 9007199254740992))]
        (is (= (+ big big) (sum-of [big big])))))
    (testing "an ordinary float sum is unchanged"
      (is (= 1586.05 (sum-of [100.05 200.10 300.15 400.20 500.25 85.30]))))))

(deftest an-aggregate-counts-a-row-once-whatever-the-patterns-match
  ;; A cardinality-many attribute matches once per value. With a blank value the
  ;; columnar path did not see that, and counted the entity for each.
  (let [db (d/db-with (db/empty-db {:tag {:db/cardinality :db.cardinality/many}})
                      [{:db/id 17592186050001 :age 10 :tag [:a :b :c]} {:db/id 17592186050002 :age 20 :tag [:a :b]}])]
    (doseq [[query expected] '[[[:find (count ?e) :where [?e :age ?x] [?e :tag _]] #{[2]}]
                               [[:find (count ?e) :where [?e :age ?x] [?e :tag ?t]] #{[2]}]
                               [[:find (count ?e) :where [?e :tag _]] #{[2]}]
                               [[:find (count ?e) :where [?e :tag _ ?tx]] #{[2]}]
                               [[:find ?e (sum ?x) :where [?e :age ?x] [?e :tag _]] #{[17592186050001 10] [17592186050002 20]}]
                               [[:find (count ?e) :where [?e ?a ?v] [?e :age _]] #{[2]}]
                               [[:find (count ?e) :where [?e :age ?x] [?e ?a _]] #{[2]}]
                               [[:find ?e (count ?t) :where [?e :age ?x] [?e :tag ?t]] #{[17592186050001 3] [17592186050002 2]}]
                               [[:find (count ?e) :where [?e :age ?x] (not [?e :tag :c])] #{[1]}]]
            disable? [false true]]
      (is (= expected (binding [dq/*disable-planner* disable?] (set (d/q query db))))
          (str (pr-str query) " planner off: " disable?)))))
