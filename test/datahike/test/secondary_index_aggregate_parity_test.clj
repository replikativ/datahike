(ns datahike.test.secondary-index-aggregate-parity-test
  "The secondary-index aggregate path must answer what the ordinary engines
   answer, or decline the query.

   That path pushes an aggregate straight into a columnar secondary index. To
   do so it FLATTENS the plan (`plan-sub-ops`) and reads each sub-op's
   attribute and ground value — i.e. it reads every sub-op as a POSITIVE
   equality constraint on a column. Anything that negates, defaults, filters or
   re-sources a sub-op is invisible to it, and the answer changes silently:

     * a folded negation carries `:anti?`, and became `[:= col v]` — so the
       aggregate ran over exactly the rows the negation EXCLUDES;
     * a range predicate folded into the scan lives in `:pushdown-preds`,
       which is neither a standalone `:predicate` op nor `:attached-preds`,
       so the filter was dropped;
     * `:not-join` / `:or-join` / rule ops are not column constraints at all
       and were passed through as though they were.

   None of this had test coverage: no database in the suite declared a
   secondary index, so the whole path was exercised zero times. That is why
   these survived, and why the tests live here rather than beside a fix.

   Each case asserts an ABSOLUTE expected value as well as engine parity, so a
   future state where all three paths agree on a wrong answer still fails."
  (:require
   [clojure.test :refer [deftest is testing]]
   [clojure.test.check.clojure-test :refer [defspec]]
   [clojure.test.check.generators :as gen]
   [clojure.test.check.properties :as prop]
   [datahike.api :as d]
   [datahike.oracle :as o]
   [datahike.test.query-differential-test :as differential]
   [datahike.index.secondary :as sec]
   [datahike.query :as q]
   ;; loading the integration namespace is what registers the :stratum
   ;; secondary-index type; without it `create-database` rejects the schema
   [datahike.index.secondary.stratum :as stratum]))

(defn- salaries-db []
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :schema-flexibility :write}]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (d/transact conn [{:db/ident :emp/name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one :db/index true}
                        {:db/ident :emp/salary :db/valueType :db.type/long
                         :db/cardinality :db.cardinality/one :db/index true}
                        {:db/ident :emp/dept :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}
                        {:db/ident :idx/employees
                         :db.secondary/type :stratum
                         :db.secondary/attrs [:emp/salary :emp/dept]
                         :db.secondary/config {}
                         :db.secondary/status :ready}])
      (d/transact conn [{:emp/name "Ivan"  :emp/salary 50000 :emp/dept "eng"}
                        {:emp/name "Ivan"  :emp/salary 80000 :emp/dept "sales"}
                        {:emp/name "Petr"  :emp/salary 60000 :emp/dept "eng"}
                        {:emp/name "Ivan"  :emp/salary 70000 :emp/dept "eng"}
                        {:emp/name "Petr"  :emp/salary 90000 :emp/dept "sales"}])
      (d/db conn))))

(defn- planner [query db]
  (binding [q/*disable-planner* false q/*query-result-cache?* false]
    (set (d/q query db))))

(defn- base [query db]
  (binding [q/*disable-planner* true q/*query-result-cache?* false]
    (set (d/q query db))))

(deftest secondary-index-aggregate-honours-negation
  (testing "a folded negation must exclude, not select"
    (let [db (salaries-db)
          ;; eng = {50000 60000 70000}, sales = {80000 90000}
          not-clause '[:find (min ?s) (max ?s) :where
                       [?e :emp/salary ?s] (not [?e :emp/dept "eng"])]
          not-join   '[:find (min ?s) :where
                       [?e :emp/salary ?s] (not-join [?e] [?e :emp/dept "eng"])]
          or-join    '[:find (min ?s) :where
                       [?e :emp/salary ?s] (or-join [?e] [?e :emp/dept "sales"])]]
      (is (= #{[80000 90000]} (base not-clause db)))
      (is (= #{[80000 90000]} (planner not-clause db))
          "BUG: aggregated over the EXCLUDED set, answering [50000 70000]")
      (is (= #{[80000]} (base not-join db)))
      (is (= #{[80000]} (planner not-join db))
          "not-join must not be dropped")
      (is (= #{[80000]} (base or-join db)))
      (is (= #{[80000]} (planner or-join db))
          "or-join must not be dropped"))))

(deftest secondary-index-aggregate-honours-pushed-down-predicate
  (testing "a predicate folded into the scan still filters"
    (let [db (salaries-db)
          ;; :emp/salary is :db/index true, so [(> ?s 60000)] is folded into
          ;; the scan's :pushdown-preds rather than left as a :predicate op
          q '[:find (min ?s) (max ?s) :where
              [?e :emp/salary ?s] [(> ?s 60000)]]]
      (is (= #{[70000 90000]} (base q db)))
      (is (= #{[70000 90000]} (planner q db))
          "BUG: the pushed-down filter was dropped, answering [50000 90000]"))))

(deftest secondary-index-aggregate-honours-get-else-default
  (testing "a get-else default is not lost"
    (let [db (salaries-db)
          q '[:find (min ?b) :where
              [?e :emp/salary ?s] [(get-else $ ?e :emp/bonus 42) ?b]]]
      (is (= #{[42]} (base q db)))
      (is (= #{[42]} (planner q db))))))

(deftest secondary-index-aggregate-plain-case-still-works
  (testing "the shapes the path DOES implement keep working"
    ;; The gate must decline unsupported meaning without disabling the path:
    ;; a plain aggregate, and one with an ordinary equality constraint, are
    ;; exactly what it exists for.
    (let [db (salaries-db)
          plain '[:find (min ?s) (max ?s) :where [?e :emp/salary ?s]]
          grouped '[:find ?d (min ?s) :where
                    [?e :emp/salary ?s] [?e :emp/dept ?d]]]
      (is (= #{[50000 90000]} (base plain db)))
      (is (= (base plain db) (planner plain db)))
      (is (= #{["eng" 50000] ["sales" 80000]} (base grouped db)))
      (is (= (base grouped db) (planner grouped db))))))

;; ---------------------------------------------------------------------------
;; The path against the naive evaluator, over patterns the index covers and
;; patterns it does not, on entities that have every covered attribute and on
;; entities that lack some.

(def ^:private staff-schema
  [{:db/ident :sal :db/valueType :db.type/long :db/cardinality :db.cardinality/one :db/index true}
   {:db/ident :dept :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :lvl :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
   {:db/ident :kind :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
   {:db/ident :nm :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :tag :db/valueType :db.type/long :db/cardinality :db.cardinality/many}
   {:db/ident :boss :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
   {:db/ident :idx/staff :db.secondary/type :stratum :db.secondary/attrs [:sal :dept :lvl :kind]
    :db.secondary/config {} :db.secondary/status :ready}])

(defn- staff-db [complete?]
  (let [cfg {:store {:backend :memory :id (random-uuid)} :schema-flexibility :write}
        _ (d/create-database cfg)
        conn (d/connect cfg)
        has? (fn [x] (or complete? x))]
    (d/transact conn staff-schema)
    (d/transact conn (vec (for [i (range 12)]
                            (cond-> {:db/id (+ 17592186050100 i) :sal (+ 10 (quot i 2))}
                              (has? (pos? (mod i 3))) (assoc :dept (if (even? i) "x" "y"))
                              (has? (odd? i)) (assoc :lvl (+ 10 (mod i 4)))
                              (has? (< i 9)) (assoc :kind (if (< i 5) :a :b))
                              (> i 5) (assoc :nm (str (mod i 3)))
                              (> i 7) (assoc :tag [1 2 3])
                              (> i 4) (assoc :boss (+ 17592186050097 i))))))
    (d/transact conn [[:db/retract 17592186050103 :sal 11] [:db/add 17592186050103 :sal 7] [:db/add 17592186050104 :sal 99]])
    (when-not complete?
      (d/transact conn [[:db/retract 17592186050105 :sal 12]]))
    @conn))

(defonce ^:private staff-dbs
  (delay {:complete (staff-db true) :sparse (staff-db false)}))

(def ^:private gen-aggregate
  (gen/let [patterns (gen/vector
                      (gen/let [e (gen/frequency [[6 (gen/return '?e)] [1 (gen/return '?f)]])
                                a (gen/elements [:sal :dept :lvl :kind :nm :tag :boss])
                                v (gen/elements (case a
                                                  :sal '[_ ?x ?l 14] :dept '[_ ?d "x"] :lvl '[_ ?l ?x 11]
                                                  :kind '[_ ?k :a] :nm '[_ ?n "1"] :tag '[_ ?t 1] :boss '[_ ?f ?e]))]
                        [e a v])
                      0 3)
            pred (gen/frequency [[3 (gen/return nil)]
                                 [1 (gen/let [op (gen/elements '[> >= < <= = not=]) n (gen/elements [11 12 14])]
                                      [(list op '?x n)])]])
            op (gen/elements '[min max count sum avg count-distinct])
            group (gen/elements '[[] [] [?e] [?d] [?k] [?l] [?e ?d]])
            over (gen/elements '[?x ?x ?e ?l])]
    (let [clauses (vec (distinct (cons '[?e :sal ?x] patterns)))
          bound (set (filter symbol? (mapcat identity clauses)))
          over (if (bound over) over '?x)]
      (vec (concat [:find] (filter bound (remove #{over} group)) [(list op over)]
                   [:where] clauses (when pred [pred]))))))

;; The oracle divides without care for the last digit of an average.
(defn- rounded [rows]
  (into #{}
        (map (partial mapv (fn [x]
                             (if (double? x)
                               (.doubleValue (.round (bigdec x) (java.math.MathContext. 12)))
                               x))))
        rows))

(defspec secondary-index-aggregates-match-the-oracle
  {:num-tests (max 200 (quot differential/num-cases 2)) :seed differential/seed}
  (prop/for-all [query gen-aggregate
                 data (gen/elements [:complete :sparse])]
                (let [db (get @staff-dbs data)
                      expected (rounded (o/q query db))]
                  (and (is (= expected (rounded (planner query db))) (str "with the index, " data ": " (pr-str query)))
                       (is (= expected (rounded (base query db))) (str "relational engine, " data ": " (pr-str query)))))))

(deftest secondary-index-aggregates-are-used-where-they-can-answer
  (let [{:keys [complete sparse]} @staff-dbs
        used? (fn [query db]
                (let [calls (atom 0)
                      f stratum/columnar-aggregate-from-maps]
                  (with-redefs [stratum/columnar-aggregate-from-maps
                                (fn [& args] (swap! calls inc) (apply f args))]
                    (is (= (set (o/q query db)) (planner query db)) (pr-str query)))
                  (pos? @calls)))]
    (testing "every attribute is in the index"
      (doseq [query '[[:find (min ?x) :where [?e :sal ?x]]
                      [:find ?d (max ?x) :where [?e :sal ?x] [?e :dept ?d]]
                      [:find ?e (sum ?x) :where [?e :sal ?x] [?e :dept "x"]]
                      [:find (min ?x) :where [?e :sal ?x] [?e :kind :a]]]]
        (is (used? query complete) (pr-str query))))
    (testing "an attribute outside the index, or that some row lacks; a second entity; a keyword as the answer"
      (doseq [query '[[:find (min ?x) :where [?e :sal ?x] [?e :nm _]]
                      [:find (min ?x) :where [?e :sal ?x] [?e :nm "1"]]
                      [:find (max ?x) :where [?e :sal ?x] [?e :tag 1]]]]
        (is (not (used? query complete)) (pr-str query)))
      (is (not (used? '[:find (min ?l) :where [?e :lvl ?l]] sparse)))
      (is (not (used? '[:find (min ?x) :where [?e :sal ?x] [?f :lvl 11]] complete)))
      (is (not (used? '[:find ?k (min ?x) :where [?e :sal ?x] [?e :kind ?k]] complete))))))

(deftest a-missing-number-is-not-zero-in-the-index
  (let [index (:idx/staff (:secondary-indices (:sparse @staff-dbs)))
        [row] (sec/-columnar-aggregate index {:agg [[:min :lvl] [:count]] :where [[:is-not-null :lvl]]} nil)]
    (is (== 11 (:min row)))
    (is (= 6 (:count row)))))
