(ns datahike.test.model-test
  "Model-based integration tests for Datahike.

   This test compares a pure Clojure model of Datahike semantics
   against the actual Datahike implementation. The model tracks
   expected state, and we verify that the real system matches."
  (:require #?(:clj [clojure.test :refer [deftest is testing]]
               :cljs [cljs.test :refer-macros [deftest is testing]])
            #?@(:clj [[clojure.test.check.clojure-test :refer [defspec]]
                      [clojure.test.check.generators :as gen]
                      [clojure.test.check.properties :as prop]]
                :cljs [[clojure.core.async :refer [<!]]
                       [datahike.db :as db]
                       [datahike.db.interface :as dbi]
                       [datahike.test.async :refer-macros [deftest-async]]
                       [datahike.test.cold-index :as cold]
                       [datahike.writing :as writing]])
            [datahike.api :as d]
            [datahike.test.model.rng :as rng]
            [datahike.test.model.core :as model]
            [datahike.test.model.invariant :as inv]))

;; =============================================================================
;; Test Schema
;; =============================================================================

(def test-schema
  [{:db/ident :name
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/index true}
   {:db/ident :label
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/many
    :db/index true}
   {:db/ident :age
    :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one
    :db/index true}
   {:db/ident :friend
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/many}])

(def schema-map
  (into {} (map (juxt :db/ident identity)) test-schema))

(def user-attrs (set (keys schema-map)))
(def entity-range (vec (range 100 200)))

(defn- next-transaction [random state max-ops]
  (let [tx {:tx-data (model/generate-transaction random schema-map entity-range state max-ops)}]
    [tx (model/apply-tx state tx)]))

(defn- history-check [state offset]
  (let [ids (model/get-transaction-ids state)
        sample (distinct (conj (vec (take 3 ids)) (last ids)))]
    (inv/historical-consistency (map #(+ % offset) sample) offset user-attrs)))

#?(:clj
   (do
     (def seed-gen (gen/choose 0 9223372036854775807))

     (defn- writer-property [refs? historical?]
       (prop/for-all [seed seed-gen]
                     (let [random (rng/create seed)
                           cfg {:store {:backend :memory :id (random-uuid)}
                                :keep-history? true :attribute-refs? refs? :schema-flexibility :write}
                           state (model/create-model schema-map)
                           steps (if historical? 20 50)
                           max-ops (if historical? 3 10)]
                       (d/create-database cfg)
                       (let [conn (d/connect cfg)]
                         (try
                           (d/transact conn test-schema)
                           (let [offset (- (inc (:max-tx (d/db conn))) (:next-tx state))]
                             (loop [i 0 state state]
                               (if (= steps i)
                                 true
                                 (let [[tx after] (next-transaction random state max-ops)
                                       _ (d/transact conn tx)
                                       checks (if historical?
                                                [(history-check after offset)]
                                                (inv/all-index-invariants user-attrs))]
                                   (if (:valid? (inv/check-all checks after (d/db conn)))
                                     (recur (inc i) after)
                                     false)))))
                           (finally
                             (d/release conn true)
                             (d/delete-database cfg)))))))

     (defspec index-integrity-with-attribute-refs 100
       (writer-property true false))

     (defspec historical-with-attribute-refs 30
       (writer-property true true))

     (defspec index-integrity-without-attribute-refs 100
       (writer-property false false))

     (defspec historical-without-attribute-refs 30
       (writer-property false true))))

#?(:cljs
   (deftest-async generated-cold-transactions
     ;; The resident evaluator must match the independent model. The cold
     ;; evaluator must additionally preserve ordering, transaction ids and
     ;; polarity, including historical rows absent from the current indexes.
     (doseq [refs? [false true] history? [false true] seed [19 271]]
       (let [random (rng/create seed)
             config {:attribute-refs? refs? :keep-history? history?
                     :schema-flexibility :write :search-cache-size 0}
             initial (-> (db/empty-db nil config {:datahike/branching-factor 8})
                         (d/db-with test-schema))
             data {:tx-data (mapv (fn [e] [:db/add e :age e]) entity-range)}
             state (model/apply-tx (model/create-model schema-map) data)
             basis (d/db-with initial (:tx-data data))
             offset (- (inc (:max-tx basis)) (:next-tx state))
             {:keys [db reads]} (cold/restore-db (cold/snapshot-db! basis))]
         (loop [step 0 model state resident basis candidate db]
           (when (< step 20)
             (let [[tx after] (next-transaction random model 10)
                   args (assoc tx :tx-meta {:db/txInstant (js/Date. (+ 2000000000000 step))})
                   evidence [refs? history? seed step tx]
                   expected (writing/transact! resident args)
                   {:keys [value error]} (<! (cold/run (writing/transact-async candidate args)))
                   left (:db-after expected)
                   right (:db-after value)
                   checks (cond-> (inv/all-index-invariants user-attrs)
                            history? (conj (history-check after offset)))]
               (is (= {:valid? true} (inv/check-all checks after left)) (pr-str evidence))
               (is (some? right) (pr-str [evidence error]))
               (when right
                 (is (= (cold/facts (:tx-data expected)) (cold/facts (:tx-data value))) (pr-str evidence))
                 (doseq [view (if history? [identity d/history] [identity])
                         index [:eavt :aevt :avet]]
                   (let [rows (<! (cold/run (dbi/datoms (view right) index [] {:sync? false})))]
                     (is (nil? (:error rows)) (pr-str [evidence index (:error rows)]))
                     (is (= (cold/facts (dbi/datoms (view left) index []))
                            (cold/facts (:value rows)))
                         (pr-str [evidence index]))))
                 (recur (inc step) after left right)))))
         (is (seq @reads) "The sequence must fetch cold nodes")))))

;; =============================================================================
;; Unit Tests
;; =============================================================================

(deftest test-model-accumulate-datom
  (testing "cardinality one replaces"
    (let [s1 (model/accumulate-datom schema-map #{} [100 :name "Alice" true])
          s2 (model/accumulate-datom schema-map s1 [100 :name "Bob" true])]
      (is (= #{[100 :name "Bob"]} s2))))

  (testing "cardinality many accumulates"
    (let [s1 (model/accumulate-datom schema-map #{} [100 :label "a" true])
          s2 (model/accumulate-datom schema-map s1 [100 :label "b" true])]
      (is (= #{[100 :label "a"] [100 :label "b"]} s2))))

  (testing "retract removes"
    (let [s1 (model/accumulate-datom schema-map #{} [100 :name "Alice" true])
          s2 (model/accumulate-datom schema-map s1 [100 :name "Alice" false])]
      (is (= #{} s2)))))

(deftest test-model-index-computation
  (let [model-state (model/apply-txs
                     (model/create-model schema-map)
                     [{:tx-data [[:db/add 100 :name "Alice"]
                                 [:db/add 100 :age 25]]}
                      {:tx-data [[:db/add 101 :name "Bob"]
                                 [:db/add 101 :age 30]]}])]
    (testing "EAVT sorted by [e a v]"
      (let [eavt (model/compute-eavt model-state)]
        (is (= [100 :age 25] (first eavt)))
        (is (= [101 :name "Bob"] (last eavt)))))

    (testing "AVET contains indexed attrs"
      (let [avet (model/compute-avet model-state)]
        (is (some #{[100 :age 25]} avet))
        (is (some #{[100 :name "Alice"]} avet))))

    (testing "AEVT sorted by [a e v]"
      (let [aevt (model/compute-aevt model-state)]
        (is (= :age (second (first aevt))))))))

(deftest test-rng-reproducibility
  (testing "same seed produces same sequence"
    (let [rng1 (rng/create 12345)
          rng2 (rng/create 12345)
          seq1 (repeatedly 10 #(rng/next-int rng1 100))
          seq2 (repeatedly 10 #(rng/next-int rng2 100))]
      (is (= seq1 seq2))))

  (testing "different seeds produce different sequences"
    (let [rng1 (rng/create 12345)
          rng2 (rng/create 54321)
          seq1 (repeatedly 10 #(rng/next-int rng1 100))
          seq2 (repeatedly 10 #(rng/next-int rng2 100))]
      (is (not= seq1 seq2))))

  (testing "fork creates independent stream"
    (let [rng (rng/create 12345)
          child (rng/fork rng)
          parent-val (rng/next-int rng 100)
          child-val (rng/next-int child 100)]
      (is (number? parent-val))
      (is (number? child-val)))))