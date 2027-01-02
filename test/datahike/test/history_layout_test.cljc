(ns datahike.test.history-layout-test
  "A datom is in the current indexes or in the history indexes, never in both: a
   history index holds the assertions that ended and the retractions that ended
   them. The history view is the two together."
  (:require #?(:clj [clojure.test :refer [deftest is testing]]
               :cljs [cljs.test :refer-macros [deftest is testing]])
            [clojure.set :as set]
            [datahike.api :as d]
            [datahike.datom :as dd]
            [datahike.db :as db]
            [datahike.query :as dq]))

(def ^:private schema
  [{:db/ident :name :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :age :db/valueType :db.type/long :db/cardinality :db.cardinality/one :db/index true}
   {:db/ident :tag :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}
   {:db/ident :scratch :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one :db/noHistory true}])

(def ^:private transactions
  [[{:db/id 17592186051000 :name "a" :age 30 :tag [:x :y] :scratch "one"} {:db/id 17592186051001 :name "b" :age 30}]
   [[:db/add 17592186051000 :age 31] [:db/add 17592186051000 :scratch "two"]]
   [[:db/add 17592186051000 :age 31]]
   [[:db/retract 17592186051000 :age 31] [:db/retract 17592186051000 :tag :x]]
   [[:db/add 17592186051000 :age 30] [:db/add 17592186051000 :tag :x]]
   [[:db/add 17592186051000 :age 40] [:db/add 17592186051000 :age 41]]
   [[:db/add 17592186051000 :age 42] [:db/retract 17592186051000 :age 42]]
   [[:db/add [:db/ident :age] :db/noHistory true]]
   [[:db/add 17592186051001 :age 50]]
   [[:db/add [:db/ident :age] :db/noHistory false]]
   [[:db/add 17592186051001 :age 51]]
   [[:db/add [:db/ident :age] :db/cardinality :db.cardinality/many]]
   [[:db/add 17592186051001 :age 52]]
   [[:db/retractEntity 17592186051001]]])

(defn- snapshots [config]
  (reductions d/db-with
              (d/db-with (db/empty-db nil (merge {:keep-history? true :schema-flexibility :write} config))
                         schema)
              transactions))

(defn- entry [d] [(:e d) (:a d) (:v d) (dd/datom-tx d) (dd/datom-added d)])

(deftest no-datom-is-in-both-trees
  (doseq [[i db] (map-indexed vector (snapshots {}))
          index [:eavt :aevt :avet]]
    (testing (str "transaction " i " " index)
      (let [current (into #{} (map entry) (seq (get db index)))
            ended (into #{} (map entry) (seq (get db (keyword (str "temporal-" (name index))))))
            view (mapv entry (d/datoms (d/history db) index))]
        (is (empty? (set/intersection current ended)))
        (is (= (count view) (+ (count current) (count ended))))
        (is (= (set view) (set/union current ended)))
        (is (= (map (juxt first second) view)
               (map (juxt :e :a) (sort (dd/index-type->cmp-quick index false) (d/datoms (d/history db) index))))
            "in index order")))))

(deftest write-once-data-leaves-the-history-indexes-empty
  (let [db (reduce d/db-with
                   (d/db-with (db/empty-db nil {:keep-history? true :schema-flexibility :write})
                              schema)
                   (map (fn [i] [{:name (str "n" i) :age i :tag [:x]}]) (range 50)))]
    (doseq [k [:temporal-eavt :temporal-aevt :temporal-avet]]
      (is (empty? (seq (get db k))) (str k)))
    (is (= (count (seq (:eavt db))) (count (seq (d/datoms (d/history db) :eavt)))))))

(deftest a-replaced-value-keeps-its-transaction
  (let [dbs (vec (snapshots {}))
        ages (fn [db e] (into #{} (comp (filter #(and (= e (:e %)) (= (d/entid db :age) (:a %)))) (map (comp vec rest rest entry)))
                              (d/datoms (d/history db) :eavt)))
        tx (fn [i] (:max-tx (dbs i)))]
    (is (= #{[30 (tx 1) true]} (ages (dbs 1) 17592186051000)))
    (is (= #{[30 (tx 1) true] [30 (tx 2) false] [31 (tx 2) true]} (ages (dbs 2) 17592186051000)))
    (is (= (ages (dbs 2) 17592186051000) (ages (dbs 3) 17592186051000)) "the same value again is no assertion")
    (is (= (conj (ages (dbs 2) 17592186051000) [31 (tx 4) false]) (ages (dbs 4) 17592186051000)))
    (testing "a value written under :db/noHistory enters history when it is replaced after"
      (is (= #{[50 (tx 9) true]} (ages (dbs 9) 17592186051001))
          "and what was replaced under it is not recorded"))
    (testing "as-of finds the value that was current"
      (is (= [30 31 nil 30 41]
             (mapv (fn [i] (:v (first (d/datoms (d/as-of (peek dbs) (tx i)) :eavt 17592186051000 :age))))
                   [1 2 4 5 6]))))))

(defn- assertions-hash [db]
  (transduce (comp (mapcat #(seq (get db %))) (filter dd/datom-added)) (completing (fn [h d] (+ h (hash d)))) 0
             [:eavt :temporal-eavt]))

(deftest an-assertion-its-own-transaction-ends-leaves-no-trace
  (testing "also in a transaction that is not brought to its net effect because it
            changes the schema or purges"
    (let [other {:db/ident :other :db/valueType :db.type/long :db/cardinality :db.cardinality/one}]
      (doseq [history? [true false]
              [label expected tx]
              (cond-> [["a new attribute" [31] [other [:db/add 17592186051001 :age 31] [:db/add 17592186051001 :age 32] [:db/add 17592186051001 :age 31]]]
                       ["a value that does not stay" [33] [other [:db/add 17592186051001 :age 32] [:db/add 17592186051001 :age 33]]]
                       ["retracted" [] [other [:db/add 17592186051001 :age 32] [:db/retract 17592186051001 :age 32]]]
                       ["cardinality many" [30 31] [[:db/add [:db/ident :age] :db/cardinality :db.cardinality/many]
                                                    [:db/add 17592186051001 :age 31] [:db/retract 17592186051001 :age 31] [:db/add 17592186051001 :age 31]]]
                       ["no schema change" [31] [[:db/add 17592186051001 :age 31] [:db/add 17592186051001 :age 32] [:db/add 17592186051001 :age 31]]]]
                history? (conj ["a purge" [31] [[:db/purge 17592186051000 :tag :y]
                                                [:db/add 17592186051001 :age 31] [:db/add 17592186051001 :age 32] [:db/add 17592186051001 :age 31]]]))]
        (testing (str label ", history " history?)
          (let [db (d/db-with (reduce d/db-with (db/empty-db nil {:keep-history? history? :schema-flexibility :write})
                                      [schema (first transactions)])
                              tx)]
            (is (= expected (sort (map :v (d/datoms db :eavt 17592186051001 :age)))))
            (when history?
              (is (= (set (cons [30 true] (concat (map #(vector % true) expected)
                                                  (when-not (some #{30} expected) [[30 false]]))))
                     (set (map (juxt :v dd/datom-added) (d/datoms (d/history db) :eavt 17592186051001 :age)))))
              (doseq [index [:eavt :aevt :avet]]
                (is (apply distinct? (map entry (d/datoms (d/history db) index)))))
              (is (= (assertions-hash db) (:hash db))))))))))

(deftest a-value-ended-and-set-again-in-one-transaction
  (testing "as-of finds it after it ended for good, when both trees no longer tell which came first"
    (let [other {:db/ident :other :db/valueType :db.type/long :db/cardinality :db.cardinality/one}]
      (doseq [more [[] [other]]
              [a v w] [[:tag :x :y] [:age 30 31]]]
        (testing (str a " with " (count more) " schema entities")
          (let [before (reduce d/db-with (db/empty-db nil {:keep-history? true :schema-flexibility :write})
                               [schema [{:db/id 17592186051000 :name "a" a v}]])
                again (d/db-with before (into (vec more) [[:db/retract 17592186051000 a v] [:db/add 17592186051000 a v]]))
                now (reduce d/db-with again [[[:db/add 17592186051000 a w]] [[:db/retract 17592186051000 a v]] [[:db/retractEntity 17592186051000]]])
                values (fn [db] (mapv :v (d/datoms db :eavt 17592186051000 a)))]
            (is (= [v] (values again)))
            (is (= [v] (values (d/as-of now (:max-tx before)))))
            (is (= [v] (values (d/as-of now (:max-tx again)))))
            (is (= #{[v]} (d/q {:query '[:find ?v :in $ ?a :where [17592186051000 ?a ?v]] :args [(d/as-of now (:max-tx again)) a]})))
            (is (= [] (values (d/as-of now (:max-tx now)))))))))))

#?(:clj
   (deftest a-retracted-array-is-not-in-the-past-after-it
     (doseq [cardinality [:db.cardinality/one :db.cardinality/many]]
       (let [bytes* (fn [] (byte-array [1 2 3]))
             db (reduce d/db-with (db/empty-db nil {:keep-history? true :schema-flexibility :write})
                        [[{:db/ident :blob :db/valueType :db.type/bytes :db/cardinality cardinality}]
                         [[:db/add 17592186051000 :blob (bytes*)]]
                         [[:db/retract 17592186051000 :blob (bytes*)]]
                         [[:db/add 17592186051000 :blob (byte-array [4])]]])
             ;; as after reading the store: no two datoms share an array
             copied (fn [index] (reduce (fn [s ^datahike.datom.Datom d]
                                          (if (bytes? (:v d))
                                            (-> (disj s d)
                                                (conj (dd/datom (:e d) (:a d) (aclone ^bytes (:v d)) (dd/datom-tx d) (dd/datom-added d))))
                                            s))
                                        index (vec index)))
             db (update db :temporal-eavt copied)]
         (is (= [[1 2 3]] (mapv (comp vec :v) (d/datoms (d/as-of db (- (:max-tx db) 2)) :eavt 17592186051000))))
         (is (empty? (d/datoms (d/as-of db (dec (:max-tx db))) :eavt 17592186051000)))
         (is (= [[4]] (mapv (comp vec :v) (d/datoms (d/as-of db (:max-tx db)) :eavt 17592186051000))))))))

(defn- with-backfill [db tx]
  (:db-after (d/with db {:tx-data tx :tx-options {:allow-index-backfill? true}})))

(deftest an-attribute-that-loses-and-regains-its-index
  (testing "a value written after the index went away in the same transaction leaves
            nothing of the one it replaced behind"
    (let [db (reduce d/db-with (db/empty-db nil {:keep-history? true :schema-flexibility :write})
                     [schema
                      [[:db/add 17592186051000 :age 30] [:db/add 17592186051001 :age 5]]
                      [[:db/add [:db/ident :age] :db/index false] [:db/add 17592186051000 :age 31]]])
          a (d/entid db :age)
          ages (fn [db index] (into [] (comp (filter #(= a (:a %))) (map (juxt :v dd/datom-added))) (seq (get db index))))
          again (with-backfill db [[:db/add [:db/ident :age] :db/index true]])]
      (is (= [] (ages db :avet)))
      (is (= [[5 true] [31 true]] (ages again :avet)))
      (is (= [[30 true] [30 false]] (ages again :temporal-avet)))
      (is (apply distinct? (map entry (d/datoms (d/history again) :avet)))))))

(deftest an-index-that-goes-and-comes-back-in-one-transaction
  (doseq [back [[:db/index true] [:db/unique :db.unique/value]]]
    (testing (str back)
      (let [db (reduce d/db-with (db/empty-db nil {:keep-history? true :schema-flexibility :write})
                       [schema [[:db/add 17592186051000 :age 30] [:db/add 17592186051001 :age 31]]])
            a (d/entid db :age)
            change (fn [v] (with-backfill db [[:db/add [:db/ident :age] :db/index false]
                                              [:db/add 17592186051000 :age v]
                                              (into [:db/add [:db/ident :age]] back)]))
            ages (fn [db index] (into [] (comp (filter #(= a (:a %))) (map (juxt :e :v dd/datom-added))) (seq (get db index))))]
        (is (= [[17592186051001 31 true] [17592186051000 32 true]] (ages (change 32) :avet)))
        (is (= [[17592186051000 30 true] [17592186051000 30 false]] (ages (change 32) :temporal-avet)))
        (when (= :db/unique (first back))
          (is (thrown-with-msg? #?(:clj Exception :cljs js/Error) #"existing duplicate value"
                                (change 31))))))))

(deftest history-joins-with-a-value-the-query-names
  (let [n 40
        db (reduce d/db-with
                   (db/empty-db nil {:keep-history? true :schema-flexibility :write})
                   (into [[{:db/ident :xs :db/valueType :db.type/long :db/cardinality :db.cardinality/many}
                           {:db/ident :ys :db/valueType :db.type/long :db/cardinality :db.cardinality/many}]
                          (into [] (for [e [17592186051000 17592186051001 17592186051002] x (range n)] {:db/id e :xs [x] :ys (if (= e 17592186051001) [(+ 5 x)] [x (+ n x)])}))]
                         (mapcat (fn [_] [[[:db/retract 17592186051000 :xs 1] [:db/retract 17592186051002 :ys 1]]
                                          [[:db/add 17592186051000 :xs 1] [:db/add 17592186051002 :ys 1]]]))
                         (range 6)))
        answer (fn [q planner?]
                 (binding [dq/*disable-planner* (not planner?) dq/*query-result-cache?* false]
                   (d/q q (d/history db))))]
    (doseq [q '[[:find ?e ?t ?op :where [?e :xs 1 ?t ?op] [?e :ys 1]]
                [:find ?e ?t ?t2 :where [?e :xs 1 ?t] [?e :ys 1 ?t2 false]]
                [:find ?e ?y ?t :where [?e :xs 1 ?t] [?e :ys ?y ?t]]
                [:find ?e ?x :where [?e :xs ?x] [?e :ys 1] [?e :ys 6]]]]
      (is (seq (answer q true)))
      (is (= (answer q false) (answer q true)) (str q)))))
