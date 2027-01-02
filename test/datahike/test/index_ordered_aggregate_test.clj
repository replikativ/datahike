(ns datahike.test.index-ordered-aggregate-test
  (:require
   [clojure.test :refer [deftest is testing]]
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as q]
   [datahike.query.index-ordered-aggregate :as ioa]))

(def schema
  {:l/k1 {}
   :l/k2 {}
   :l/key {:db/valueType :db.type/tuple
           :db/tupleAttrs [:l/k1 :l/k2]
           :db/unique :db.unique/identity}
   :l/nonunique {:db/index true}
   :l/run-key {:db/index true}
   :l/payload {}
   :r/k1 {}
   :r/k2 {}
   :r/key {:db/valueType :db.type/tuple
           :db/tupleAttrs [:r/k1 :r/k2]
           :db/index true}
   :r/amount {}
   :r/filter {:db/index true}})

(def write-schema
  (update-vals schema #(merge {:db/valueType :db.type/long
                               :db/cardinality :db.cardinality/one}
                              %)))

(defn- key-parts [k]
  [(quot k 100) (mod k 100)])

(defn- fixture-db [typed?]
  (let [left (mapv (fn [i]
                     (let [[k1 k2] (key-parts i)]
                       {:db/id (- (inc i))
                        :l/k1 k1 :l/k2 k2 :l/nonunique i
                        :l/run-key (mod i 200) :l/payload i}))
                   (range 1000))
        ;; Ten rows per key, with only keys 500..999 overlapping the producer.
        right (mapv (fn [i]
                      (let [k (+ 500 (quot i 10))
                            [k1 k2] (key-parts k)]
                        {:db/id (- (+ 1001 i))
                         :r/k1 k1 :r/k2 k2 :r/filter (mod i 20)
                         :r/amount (inc (mod i 7))}))
                    (range 10000))]
    (d/db-with (if typed?
                 (d/db-with (db/empty-db nil {:schema-flexibility :write})
                            (mapv (fn [[ident spec]]
                                    (assoc spec :db/ident ident))
                                  write-schema))
                 (db/empty-db schema))
               (into left right))))

(def test-db (delay (fixture-db false)))
(def typed-db (delay (fixture-db true)))

(def filtered-count-query
  '[:find ?payload (count ?r)
    :in $ ?floor ?max-filter
    :where
    [?l :l/key ?key]
    [?l :l/payload ?payload]
    [(>= ?payload ?floor)]
    [?r :r/key ?key]
    [?r :r/filter ?filter]
    [(<= ?filter ?max-filter)]])

(def unsupported-count-query
  '[:find ?payload (count ?filter)
    :where
    [?l :l/key ?key]
    [?l :l/payload ?payload]
    [?r :r/key ?key]
    [?r :r/filter ?filter]])

(def nonunique-producer-query
  '[:find ?payload (count ?r)
    :where
    [?l :l/nonunique ?key]
    [?l :l/payload ?payload]
    [?r :r/key ?key]])

(def unique-side-sum-query
  '[:find (sum ?amount) .
    :with ?r
    :where
    [?l :l/key ?key]
    [?r :r/key ?key]
    [?r :r/amount ?amount]])

(def duplicate-run-sum-query
  '[:find (sum ?amount) .
    :with ?l ?r
    :where
    [?l :l/run-key ?key]
    [(<= ?key 9)]
    [?r :r/filter ?key]
    [?r :r/amount ?amount]])

(def missing-with-sum-query
  '[:find (sum ?amount) .
    :where
    [?l :l/run-key ?key]
    [?r :r/filter ?key]
    [?r :r/amount ?amount]])

(defn- run-query
  ([query inputs enabled?]
   (run-query query inputs enabled? @test-db))
  ([query inputs enabled? database]
   (let [selected? (atom false)
         original ioa/execute
         result (binding [q/*disable-planner* false
                          q/*query-result-cache?* false
                          ioa/*enabled* enabled?]
                  (with-redefs [ioa/execute
                                (fn [& args]
                                  (let [result (apply original args)]
                                    (when result (reset! selected? true))
                                    result))]
                    (apply d/q query database inputs)))]
     {:result (if (coll? result) (set result) result)
      :selected? @selected?})))

(defn- run-legacy-query [query inputs]
  (binding [q/*disable-planner* true
            q/*query-result-cache?* false]
    (apply d/q query @test-db inputs)))

(deftest ordered-count-aggregate-is-differentially-correct
  (doseq [[label inputs selected?]
          [[:partial-filter [250 9] true]
           ;; The bound is a per-call value, so the plan — and with it the choice
           ;; of this path — no longer depends on whether the filter matches
           ;; anything. (A folded -1 used to price the scan at zero rows and
           ;; produce a different plan.) The answer is what is asserted.
           [:empty-filter [250 -1] true]
           [:full-filter [250 19] true]
           [:empty-producer-range [2000 19] true]]]
    (testing (name label)
      (let [baseline (run-query filtered-count-query inputs false)
            ordered (run-query filtered-count-query inputs true)]
        (is (= (:result baseline) (:result ordered)))
        (is (= selected? (:selected? ordered)))))))

(deftest unsupported-count-basis-falls-back
  (let [baseline (run-query unsupported-count-query [] false)
        enabled (run-query unsupported-count-query [] true)]
    (is (= (:result baseline) (:result enabled)))
    (is (false? (:selected? enabled)))))

(deftest nonunique-producer-falls-back
  (let [baseline (run-query nonunique-producer-query [] false)
        enabled (run-query nonunique-producer-query [] true)]
    (is (= (:result baseline) (:result enabled)))
    (is (false? (:selected? enabled)))))

(deftest declared-attributes-are-supported
  (let [database @typed-db
        baseline (run-query filtered-count-query [250 9] false database)
        ordered (run-query filtered-count-query [250 9] true database)]
    (is (= (:result baseline) (:result ordered)))
    (is (true? (:selected? ordered)))))

(deftest scalar-sum-preserves-with-multiplicity
  (doseq [[label query]
          [[:unique-other-side unique-side-sum-query]
           [:duplicate-runs-and-pushdown duplicate-run-sum-query]]]
    (testing (name label)
      (let [baseline (run-query query [] false)
            legacy (run-legacy-query query [])
            ordered (run-query query [] true)]
        (if (= :duplicate-runs-and-pushdown label)
          ;; The ordinary planned Relation path currently loses this pushed
          ;; join-key predicate; the legacy engine is the semantic oracle.
          (is (= legacy (:result ordered)))
          (is (= (:result baseline) (:result ordered))))
        (is (integer? (:result ordered)))
        (is (true? (:selected? ordered)))))))

(deftest equal-numbers-of-different-types-meet
  (let [e 17592186050001
        data (d/db-with (db/empty-db {:l/k {:db/index true} :r/k {:db/index true}})
                        (mapcat (fn [i] [[:db/add (+ e i) :l/k i]
                                         [:db/add (+ e 1000 i) :r/k (double i)]
                                         [:db/add (+ e 1000 i) :r/amount 1]])
                                (range 600)))
        query '[:find (sum ?amount) . :with ?l ?r :where [?l :l/k ?key] [?r :r/k ?key] [?r :r/amount ?amount]]]
    (is (= {:result 600 :selected? true} (run-query query [] true data)))
    (is (= 600 (:result (run-query query [] false data))))))

(deftest sum-without-multiplicity-proof-falls-back
  (let [baseline (run-query missing-with-sum-query [] false)
        enabled (run-query missing-with-sum-query [] true)]
    (is (= (:result baseline) (:result enabled)))
    (is (false? (:selected? enabled)))))
