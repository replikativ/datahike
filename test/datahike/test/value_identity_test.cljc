(ns datahike.test.value-identity-test
  "One value, however it is written: in an index, a join, a predicate, a unique
   attribute and a transaction."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [are is deftest testing]]
      :clj  [clojure.test :as t :refer [are is deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as q]
   [datahike.value :as value]
   #?(:cljs [fress.impl.bigdec :as fbd])))

(def ^:private e1 17592186050001)
(def ^:private e2 17592186050002)
(def ^:private e3 17592186050003)
(def ^:private e4 17592186050004)

(defn- big [n] #?(:clj (bigint n) :cljs (js/BigInt n)))
(defn- decimal [unscaled scale]
  #?(:clj (BigDecimal. (biginteger unscaled) (int scale)) :cljs (fbd/bigdec (js/BigInt unscaled) scale)))
(def ^:private nan #?(:clj Double/NaN :cljs js/NaN))

(defn- everywhere
  "The answer of `query`, which has to be the same with and without the planner."
  [query & args]
  (let [[planned legacy] (for [off? [false true]]
                           (binding [q/*disable-planner* off? q/*query-result-cache?* false]
                             (apply d/q query args)))]
    (is (= planned legacy) (pr-str query))
    planned))

(defn- with-values [attr-schema & e-vs]
  (d/db-with (db/empty-db {:v attr-schema :w attr-schema}) (for [[e a v] e-vs] [:db/add e a v])))

(deftest one-number-in-a-query
  (doseq [attr-schema [{} {:db/index true}]]
    (let [data (with-values attr-schema
                 [e1 :v 5] [e2 :v 5.0] [e3 :v (big 5)] [e4 :v (decimal 500 2)]
                 [e1 :w (decimal 50 1)] [e2 :w 6])]
      (doseq [five [5 5.0 (big 5) (decimal 5 0) (decimal 50 1)]]
        (testing (pr-str five)
          (is (= #{[e1] [e2] [e3] [e4]} (everywhere '[:find ?e :in $ ?v :where [?e :v ?v]] data five)))
          ;; the parser does not take a BigInt or a decimal in a query in JavaScript
          (when #?(:clj true :cljs (number? five))
            (is (= #{[e1] [e2] [e3] [e4]} (everywhere [:find '?e :where ['?e :v five]] data))))
          (is (= #{[e1] [e2] [e3] [e4]} (everywhere '[:find ?e :in $ [?v ...] :where [?e :v ?v]] data [five 7])))
          (is (= #{[e1] [e2] [e3] [e4]} (everywhere '[:find ?e :in $ ?x :where [?e :v ?v] [(= ?v ?x)]] data five)))
          (is (= #{} (everywhere '[:find ?e :in $ ?x :where [?e :v ?v] [(not= ?v ?x)]] data five)))
          (is (= #{} (everywhere '[:find ?e :in $ ?x :where [?e :v ?v] [(< ?v ?x)]] data five)))
          (is (= 4 (count (everywhere '[:find ?e :in $ ?x :where [?e :v ?v] [(<= ?v ?x)]] data five))))
          (is (= 4 (count (everywhere '[:find ?e :in $ ?x :where [?e :v ?v] [(>= ?v ?x)]] data five))))
          (is (= 4 (count (d/datoms data {:index :aevt :components [:v]}))))
          (when (:db/index attr-schema)
            (is (= [e1 e2 e3 e4] (map :e (d/datoms data {:index :avet :components [:v five]})))))))
      (testing "a join"
        (is (= #{[e1 e1] [e2 e1] [e3 e1] [e4 e1]}
               (everywhere '[:find ?a ?b :where [?a :v ?x] [?b :w ?x]] data)))
        (is (= #{[e1]} (everywhere '[:find ?a :where [?a :v ?x] [?a :w ?x]] data)))
        (is (= #{[e2]} (everywhere '[:find ?a :where [?a :w ?x] (not [_ :v ?x])] data))))
      (testing "a rule"
        (is (= #{[e1 e1] [e2 e1] [e3 e1] [e4 e1]}
               (everywhere '[:find ?a ?b :in $ % :where (same ?a ?b)] data
                           '[[(same ?a ?b) [?a :v ?x] [?b :w ?x]]]))))
      (testing "in order"
        (is (= [[e2 5.0] [e2 6]]
               (binding [q/*query-result-cache?* false]
                 (d/q {:query '[:find ?e ?x :where (or [?e :v ?x] [?e :w ?x]) [(= ?e 17592186050002)]]
                       :args [data] :order-by '[?x :asc]}))))))))

(deftest nan-is-a-value
  (let [data (with-values {:db/index true} [e1 :v nan] [e2 :v 1.5] [e3 :v nan] [e1 :w nan])]
    (is (= #{[e1] [e3]} (everywhere '[:find ?e :in $ ?v :where [?e :v ?v]] data nan)))
    (is (= #{[e1 e1] [e3 e1]} (everywhere '[:find ?a ?b :where [?a :v ?x] [?b :w ?x]] data)))
    (is (= #{[e1] [e3]} (everywhere '[:find ?e :where [?e :v ?v] [(< 1.5 ?v)]] data)))
    (is (= [e2 e1 e3] (map :e (d/datoms data {:index :avet :components [:v]}))))
    (is (= [] (:tx-data (d/with data [[:db/add e1 :v nan]]))) "stated again")))

(deftest no-value-is-a-key-of-another
  (let [many {:db/index true :db/cardinality :db.cardinality/many}
        data (-> (db/empty-db {:v many} {:keep-history? true :schema-flexibility :read})
                 (d/db-with [[:db/add e1 :v nan] [:db/add e1 :v :datahike.value/nan] [:db/add e2 :v #{1}]
                             [:db/add e2 :v [:datahike.value/set [1]]] [:db/add e3 :v :datahike.value/nan]]))]
    (is (= 2 (count (:v (d/pull (d/as-of data (:max-tx data)) [:v] e1)))))
    (is (= #{[e1 e1] [e2 e2] [e3 e3] [e1 e3] [e3 e1]} (everywhere '[:find ?a ?b :where [?a :v ?x] [?b :v ?x]] data)))
    (is (= #{[e1] [e3]} (everywhere '[:find ?a :in $ [?x ...] :where [?a :v ?x]] data [:datahike.value/nan "a"])))))

(deftest equality-of-numbers-is-for-numbers
  (doseq [attr-schema [{} {:db/index true}]]
    (let [data (with-values attr-schema [e1 :v "a"] [e2 :v 1])]
      (is (= #{} (everywhere '[:find ?e :where [?e :v ?x] [(== ?x "a")]] data)))
      (is (= #{} (everywhere '[:find ?e :where [?e :v ?x] [(== ?x "a")] [(>= ?x "a")]] data)))
      (is (= #{} (everywhere '[:find ?e :in $ ?y :where [?e :v ?x] [(== ?x ?y)]] data "a")))
      (is (= #{[e2]} (everywhere '[:find ?e :in $ ?y :where [?e :v ?x] [(== ?x ?y)]] data (big 1))))
      (is (= #{} (everywhere '[:find ?e :in $ % :where (r ?e)] data '[[(r ?e) [?e :v ?x] [(== ?x "a")]]]))))))

(deftest one-number-names-one-entity
  (let [data (d/db-with (db/empty-db {:flag {} :fk {:db/index true} :test {}})
                        (into [[:db/add e1 :fk (decimal e4 0)] [:db/add e2 :fk e3]]
                              (map (fn [i] [:db/add (+ e1 i) :flag true])) (range 6)))]
    (is (= 2 (count (everywhere '[:find ?e :in $ [?e ...] :where [?e :flag true]] data [e3 (big e4)]))))
    (is (= 2 (count (everywhere '[:find ?e :in $ [?e ...] :where [?e :flag ?f]] data [e3 (decimal e4 0)]))))
    (is (= #{[e1] [e2]} (everywhere '[:find ?e :where [?e :fk ?x] [?x :flag true]] data)))
    (is (= #{[e1] [e2]} (everywhere '[:find ?e :in $ % :where (r ?e)] data
                                    '[[(r ?e) [?e :fk ?x] [?x :flag true]] [(r ?e) [?e :test ?f] (r ?f)]])))))

(deftest a-recursive-rule-over-a-range-of-refs
  (let [data (d/db-with (db/empty-db {:r {:db/valueType :db.type/ref}}) [[:db/add e1 :r e2]])]
    (doseq [[pred expected] '[[(>= ?x "a") #{}] [(< ?x "a") #{}] [(<= ?x 2.5) #{}] [(>= ?x 0.5) :all] [(>= ?x -1) :all]]]
      (is (= (if (= :all expected) #{[e1]} expected)
             (everywhere '[:find ?e :in $ % :where (r ?e)] data
                         [['(r ?e) '[?e :r ?x] [pred]] '[(r ?e) [?e :r ?parent] (r ?parent)]]))
          (pr-str pred)))))

(deftest a-collection-as-a-source
  (let [rows [[e1 :v 1.0] [e2 :v (big 1)] [e3 :v 2]]]
    (is (= #{[e1] [e2]} (everywhere '[:find ?e :where [?e :v 1]] rows)))
    (is (= #{[e1] [e2]} (everywhere '[:find ?e :where [?e :v ?x] [(= ?x 1)]] rows)))))

(deftest one-number-is-unique
  (let [data (d/db-with (db/empty-db {:v {:db/unique :db.unique/identity} :u {:db/unique :db.unique/value}})
                        [[:db/add e1 :v 1] [:db/add e1 :u 1]])]
    (is (= e1 (:db/id (d/entity data [:v (decimal 10 1)]))))
    (is (= e1 (:e (first (filter #(= "x" (:v %)) (:tx-data (d/with data [{:v (big 1) :name "x"}])))))))
    (is (thrown? #?(:clj Exception :cljs js/Error) (d/db-with data [[:db/add e2 :u (decimal 100 2)]])))))

(def ^:private as-written (juxt :e :added (comp pr-str :v)))

(deftest a-value-takes-the-form-written-last
  (doseq [history? [true false]
          :let [write #(d/with %1 {:tx-data %2 :tx-meta {:db/txInstant #inst "2100-01-01"}})
                one  1
                one' (decimal 10 1)
                empty (db/empty-db {:v {:db/index true}} {:keep-history? history? :schema-flexibility :read})
                a    (d/db-with empty [[:db/add e1 :v one]])
                {b :db-after :as report} (write a [[:db/add e1 :v one']])
                c    (d/db-with b [[:db/add e1 :v 2]])
                current #(pr-str (:v (d/entity % e1)))]]
    (testing (str "history " history?)
      (is (= (pr-str one') (current b)))
      (doseq [index [:eavt :aevt :avet]]
        (is (= [(pr-str one')] (map (comp pr-str :v) (filter #(= e1 (:e %)) (d/datoms b {:index index :components (if (= :eavt index) [e1] [:v])}))))))
      (is (= [[e1 true (pr-str one')]] (map as-written (remove #(= (:tx %) (:e %)) (:tx-data report)))))
      (testing "written back in the same transaction"
        (let [r (write a [[:db/add e1 :v one'] [:db/add e1 :v one]])]
          (is (= (pr-str one) (current (:db-after r))))
          (is (= 1 (count (d/datoms (:db-after r) {:index :eavt :components [e1 :v]}))))))
      (testing "by way of another value"
        (let [r (write a [[:db/add e1 :v 2] [:db/add e1 :v one']])]
          (is (= (pr-str one') (current (:db-after r))))
          (is (= (:hash (:db-after r)) (:hash b)))
          (is (= [[e1 true (pr-str one')]] (map as-written (remove #(= (:tx %) (:e %)) (:tx-data r)))))))
      (testing "nothing is left of it"
        (let [gone (d/db-with b [[:db/retract e1 :v one]])]
          (is (empty? (d/datoms gone {:index :eavt :components [e1 :v]})))
          (is (empty? (d/datoms gone {:index :avet :components [:v]}))))
        (is (= [2] (map :v (d/datoms c {:index :avet :components [:v]})))))
      (when history?
        (let [tx (fn [db] (:max-tx db))]
          (is (= (pr-str one) (current (d/as-of c (tx a)))))
          (is (= (pr-str one') (current (d/as-of c (tx b)))))
          (is (= 1 (count (d/datoms (d/as-of c (tx b)) {:index :eavt :components [e1 :v]}))))
          (is (= [[(tx a) true (pr-str one)] [(tx b) true (pr-str one')] [(tx c) false (pr-str one')] [(tx c) true "2"]]
                 (sort-by (juxt first second)
                          (map (juxt :tx :added (comp pr-str :v))
                               (d/datoms (d/history c) {:index :eavt :components [e1 :v]}))))))))))

(deftest a-form-is-of-its-database-value
  (testing "also where searches are cached"
    (let [base  (db/empty-db {:v {:db/index true}} {:schema-flexibility :read :search-cache-size 100})
          forms [1 (decimal 1 0) (decimal 10 1)]
          dbs   (mapv #(:db-after (d/with base {:tx-data [[:db/add e1 :v %]] :tx-meta {:db/txInstant #inst "2100-01-01"}})) forms)]
      (is (= (map pr-str forms) (map #(pr-str (:v (d/entity % e1))) dbs))))))

(deftest backwards-from-another-form
  (let [a (d/db-with (db/empty-db {:v {:db/index true}} {:keep-history? true :schema-flexibility :read}) [[:db/add e1 :v 1]])
        b (d/db-with a [[:db/add e1 :v (decimal 10 1)]])
        from #(map :a (take 1 (d/rseek-datoms (d/as-of b (:max-tx b)) {:index :eavt :components [e1 :v % (:max-tx a)]})))]
    (is (= (from 1) (from (decimal 10 1))))
    (is (not= [(d/entid b :v)] (from 1)))))

(deftest a-declared-type-wants-its-form
  (let [declare-bigint {:db/ident :v :db/valueType :db.type/bigint :db/cardinality :db.cardinality/one}
        refused? (fn [db tx] (= :transact/schema (try (d/db-with db [tx]) nil (catch #?(:clj Exception :cljs :default) e (:error (ex-data e))))))
        data (d/db-with (db/empty-db nil {:keep-history? false :schema-flexibility :read}) [[:db/add e1 :v (decimal 50 1)]])]
    (is (refused? data declare-bigint))
    (let [converted (d/db-with data [[:db/add e1 :v (big 5)]])]
      (is (= (big 5) (:v (d/entity (d/db-with converted [declare-bigint]) e1)))))))

(deftest a-set-of-values-keeps-the-first-form
  (let [a (d/db-with (db/empty-db {:v {:db/cardinality :db.cardinality/many}}) [[:db/add e1 :v 1] [:db/add e1 :v 2]])
        {b :db-after data :tx-data} (d/with a [[:db/add e1 :v (decimal 10 1)]])]
    (is (empty? (remove #(= (:tx %) (:e %)) data)))
    (is (= [1 2] (map :v (d/datoms b {:index :eavt :components [e1 :v]}))))
    (is (= [2] (map :v (d/datoms (d/db-with b [[:db/retract e1 :v (decimal 10 1)]]) {:index :eavt :components [e1 :v]}))))))

(deftest text-that-is-none
  (let [data (db/empty-db {:v {:db/cardinality :db.cardinality/one}})]
    (doseq [v ["a\uD83D" ["x" "\uDE00"] (keyword "\uD83D") {:k "\uD83D"}]]
      (is (= :transact/malformed-text
             (try (d/db-with data [[:db/add e1 :v v]]) nil
                  (catch #?(:clj Exception :cljs :default) e (:error (ex-data e)))))))
    (is (= "\uD83D\uDE00" (:v (d/entity (d/db-with data [[:db/add e1 :v "\uD83D\uDE00"]]) e1))))))

(deftest values-of-different-kinds
  (testing "have an order in an index"
    (let [data (with-values {:db/index true} [e1 :v "a"] [e2 :v 1] [e3 :v :a] [e4 :v true])]
      (is (= [true 1 "a" :a] (map :v (d/datoms data {:index :avet :components [:v]}))))
      (testing "but none in a predicate"
        (are [pred es] (= (set (map vector es)) (everywhere [:find '?e :where '[?e :v ?v] [pred]] data))
          '(< ?v 2) [e2], '(<= ?v 1) [e2], '(>= ?v 1) [e2], '(> ?v 1) []
          '(>= ?v "a") [e1], '(<= ?v "a") [e1], '(< ?v :b) [e3], '(= ?v true) [e4], '(not= ?v 1) [e1 e3 e4]))))
  (testing "nor has an attribute for a constant of another kind"
    (let [data (d/db-with (db/empty-db nil {:schema-flexibility :write})
                          [{:db/ident :v :db/valueType :db.type/string :db/cardinality :db.cardinality/one :db/index true}])
          data (d/db-with data [[:db/add e1 :v "a"] [:db/add e2 :v "b"]])]
      (are [pred es] (= (set (map vector es)) (everywhere [:find '?e :where '[?e :v ?v] [pred]] data))
        '(>= ?v 1) [], '(<= ?v :a) [], '(> ?v 1) [], '(>= ?v "b") [e2], '(<= ?v "a") [e1], '(>= "a" ?v) [e1])
      (is (= #{} (everywhere '[:find ?e :in $ ?x :where [?e :v ?v] [(>= ?v ?x)]] data 1))))))

#?(:clj
   (def ^:private pool
     "Groups of forms of one value."
     [[5 5.0 5N 5.00M (int 5) (float 5)] [0 0.0 -0.0 0M] [##NaN] [0.1] [0.1M 1/10] [1/2 0.5 0.50M]
      [9007199254740993 9007199254740993N] [9007199254740992.0 9007199254740992] [##Inf] [-3] ["a"] ["ab"] [""] [:a] [:x/a]
      [true] [false] [#inst "2020-01-01" (java.time.Instant/parse "2020-01-01T00:00:00Z")]
      [[1 2] [1.0 2N]] [[1]] [[1 nil]]]))

#?(:clj
   (defn- pick [^java.util.Random rng xs] (nth xs (.nextInt rng (count xs)))))

#?(:clj
   (deftest every-plan-agrees-with-a-model
     (let [rng (java.util.Random. 20270102)
           a-value #(pick rng (pick rng pool))]
       (dotimes [round 120]
         (let [facts (fn [a from] (for [i (range (inc (.nextInt rng 12)))] [(+ from i) a (a-value)]))
               vs (facts :v e1) ws (facts :w (+ e1 (.nextInt rng 8)))
               indexed {:db/index true}
               [v-schema w-schema] (pick rng [[{} {}] [indexed {}] [{} indexed] [indexed indexed]])
               data (d/db-with (db/empty-db {:v v-schema :w w-schema}) (for [f (concat vs ws)] (into [:db/add] f)))
               x (a-value) y (a-value)
               ops '[< <= = not= >= >]
               op (pick rng ops) op2 (pick rng ops)
               holds? (value/comparison op) holds2? (value/comparison op2)
               model (fn [f] (set (for [[a _ v] vs [b _ w] ws :when (f v w)] [a b])))
               one   (fn [f] (set (for [[a _ v] vs :when (f v)] [a])))]
           (testing (pr-str round {:v v-schema :w w-schema} op op2 x y vs ws)
             (are [expected query args] (= expected (apply everywhere query data args))
               (model value/same?) '[:find ?a ?b :where [?a :v ?x] [?b :w ?x]] []
               (model holds?) [:find '?a '?b :where '[?a :v ?x] '[?b :w ?y] [(list op '?x '?y)]] []
               (model #(and (value/same? %1 %2) (holds? %1 x))) [:find '?a '?b :where '[?a :v ?x] '[?b :w ?x] [(list op '?x x)]] []
               (one #(holds? % x)) [:find '?a :where '[?a :v ?x] [(list op '?x x)]] []
               (one #(holds? x %)) [:find '?a :where '[?a :v ?x] [(list op x '?x)]] []
               (one #(and (holds? % x) (holds2? % y))) [:find '?a :where '[?a :v ?x] [(list op '?x x)] [(list op2 '?x y)]] []
               (one #(holds? % x)) [:find '?a :in '$ '?c :where '[?a :v ?x] [(list op '?x '?c)]] [x]
               (one #(value/same? % x)) [:find '?a :where ['?a :v x]] []
               (one #(or (value/same? % x) (value/same? % y))) '[:find ?a :in $ [?x ...] :where [?a :v ?x]] [[x y]]
               (one (fn [v] (not-any? #(value/same? v (peek %)) ws))) '[:find ?a :where [?a :v ?x] (not [_ :w ?x])] []
               (model value/same?) '[:find ?a ?b :in $ % :where (r ?a ?b)] ['[[(r ?a ?b) [?a :v ?x] [?b :w ?x]]]]
               (one #(holds? % x)) '[:find ?a :in $ % ?c :where (r ?a ?c)] [[['(r ?a ?c) '[?a :v ?x] [(list op '?x '?c)]]] x])))))))

#?(:clj
   (deftest transactions-agree-with-a-model
     (let [rng (java.util.Random. 20270103)
           forms (fn [db a] (into {} (map (fn [[e ds]] [e (sort (map (comp pr-str :v) ds))]))
                                  (group-by :e (d/datoms db {:index :aevt :components [a]}))))]
       (doseq [history? [true false] _ (range 40)]
         (let [;; few values, so that one transaction often writes the same again
               some-values (vec (repeatedly 3 #(pick rng pool)))
               a-value #(pick rng (pick rng some-values))
               start (db/empty-db {:one {:db/index true} :many {:db/index true :db/cardinality :db.cardinality/many}}
                                  {:keep-history? history? :schema-flexibility :read})
               without (fn [vs v] (vec (remove #(value/same? v %) vs)))
               run-op (fn [model [op e a v]]
                        (update-in model [a e]
                                   (fn [vs]
                                     (case [op a]
                                       [:db/add :one] [v]
                                       [:db/add :many] (if (some #(value/same? v %) vs) vs (conj (vec vs) v))
                                       (without vs v)))))
               ;; a transaction that leaves a value of a set there leaves its form
               keep-first (fn [before after]
                            (update after :many
                                    (fn [es] (into {} (for [[e vs] es]
                                                        [e (mapv (fn [v] (or (first (filter #(value/same? v %) (get-in before [:many e]))) v)) vs)])))))
               steps (reductions (fn [[db model] _]
                                   (let [tx (vec (repeatedly (inc (.nextInt rng 4))
                                                             #(vector (pick rng [:db/add :db/add :db/retract])
                                                                      (pick rng [e1 e2]) (pick rng [:one :many]) (a-value))))]
                                     [(d/db-with db tx) (keep-first model (reduce run-op model tx)) tx]))
                                 [start {}] (range 15))
               expected (fn [model a] (into {} (for [[e vs] (get model a) :when (seq vs)] [e (sort (map pr-str vs))])))
               last-db (first (last steps))
               row (juxt :e :a (comp pr-str :v) :tx :added)
               total (fn [datoms] (reduce + (map hash datoms)))]
           (doseq [[[before] [after _ tx]] (partition 2 1 steps)
                   :let [now (:max-tx after)
                         all (d/datoms (if history? (d/history after) after) {:index :eavt})]]
             (testing (pr-str "reported, recorded and hashed" history? tx)
               (is (= (- (:hash after) (:hash start)) (- (total (filter :added all)) (total (filter :added (d/datoms start {:index :eavt}))))))
               (when history?
                 (let [data (:tx-data (d/with before {:tx-data tx :tx-meta {:db/txInstant (:v (first (d/datoms after {:index :eavt :components [now :db/txInstant]})))}}))]
                   (is (= (sort-by pr-str (map row data)) (sort-by pr-str (map row (filter #(= now (:tx %)) all)))))))))
           (doseq [[db model tx] steps a [:one :many]]
             (testing (pr-str history? a tx)
               (is (= (expected model a) (forms db a)))
               (is (= (sort value/compare-values (map :v (d/datoms db {:index :aevt :components [a]})))
                      (map :v (d/datoms db {:index :avet :components [a]}))))
               (when (and history? tx)
                 (is (= (expected model a) (forms (d/as-of last-db (:max-tx db)) a)))))))))))
