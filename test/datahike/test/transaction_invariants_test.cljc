(ns datahike.test.transaction-invariants-test
  (:require #?(:clj [clojure.test :refer [is testing deftest]]
               :cljs [cljs.test :refer-macros [is testing deftest]])
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.datom :as dd]
            [datahike.db.interface :as dbi]
            [datahike.db.utils :as dbu]
            [datahike.test.async #?(:clj :refer :cljs :refer-macros) [deftest-async]]
            #?(:cljs [datahike.test.cold-index :as cold])
            [datahike.test.read-parity :refer [tx-at]]
            [datahike.writing :as w]))

;; Check each evaluator against the intended facts. A comparison between
;; evaluators alone cannot detect a mistake in a shared transaction rule.
(def ^:private modes #?(:clj [:direct] :cljs [:direct :cold]))

(defn- basis [refs?]
  (-> (db/empty-db nil {:attribute-refs? refs? :schema-flexibility :write
                        :keep-history? true :search-cache-size 0}
                   {:datahike/branching-factor 8})
      (tx-at #inst "2027-01-01"
             [{:db/ident :code :db/valueType :db.type/long :db/unique :db.unique/identity
               :db/cardinality :db.cardinality/one}
              {:db/ident :score :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
              {:db/ident :child :db/valueType :db.type/ref :db/isComponent true
               :db/cardinality :db.cardinality/one}])))

(defn- attempt [mode src args]
  (case mode
    :direct (a/go (try {:value (w/transact! src args)}
                       (catch #?(:clj Exception :cljs :default) e {:error e})))
    #?@(:cljs [:cold (let [{:keys [db]} (cold/restore-db (cold/snapshot-db! src))]
                       (cold/run (w/transact-async db args)))])))

(defn- rows [mode db index components]
  (case mode
    :direct (a/to-chan! [(vec (dbi/datoms db index components))])
    #?@(:cljs [:cold (a/go
                       (let [{:keys [value error]} (<! (cold/run (dbi/datoms db index components {:sync? false})))]
                         (is (nil? error) (str error))
                         (vec value)))])))

(deftest-async history-cutoff-preserves-a-reparented-child
  (doseq [refs? [false true] mode modes]
    (testing (pr-str [refs? mode])
      (let [src (-> (basis refs?)
                    (tx-at #inst "2027-01-02" [{:db/id 10033 :code 33}
                                               [:db/add 10013 :child 10033]])
                    (tx-at #inst "2027-01-03" [[:db/retract 10013 :child 10033]])
                    (tx-at #inst "2027-01-05" [[:db/add 10014 :child 10033]
                                               [:db/add 10033 :score 199]]))
            args {:tx-data [[:db.history.purge/before #inst "2027-01-04"]]}
            {:keys [value error]} (<! (attempt mode src args))
            child (dbu/attr-ref-or-ident src :child)]
        (is (some? (:db-after value)) (str error))
        (when-let [after (:db-after value)]
          (is (empty? (<! (rows mode (d/history after) :eavt [10013 child]))))
          (is (= [[10033 (:max-tx src) true]]
                 (mapv (juxt :v :tx :added) (<! (rows mode (d/history after) :eavt [10014 child])))))
          (is (= [10033] (mapv :v (<! (rows mode after :eavt [10014 child])))))
          (is (= [10033] (mapv :e (<! (rows mode after :avet [(dbu/attr-ref-or-ident src :code) 33])))))
          (is (= [199] (mapv :v (<! (rows mode after :eavt [10033 (dbu/attr-ref-or-ident src :score)]))))))))))

(deftest-async raw-schema-installs-first-composite-before-data
  (doseq [refs? [false true] mode modes]
    (testing (pr-str [refs? mode])
      (let [src (basis refs?)
            ;; Capture the physical schema datoms in the database's encoding.
            schema {:db/id 10010 :db/ident :pair :db/valueType :db.type/tuple
                    :db/tupleAttrs [:score :code] :db/unique :db.unique/identity
                    :db/cardinality :db.cardinality/one}
            raw (filterv #(= 10010 (:e %)) (:tx-data (d/with src [schema])))
            args {:tx-data (conj raw {:db/id 10033 :score 77 :code 33})}
            {:keys [value error]} (<! (attempt mode src args))]
        (is (= 5 (count raw)))
        (is (some? (:db-after value)) (str error))
        (is (not (contains? value :datahike.db.transaction/queued-tuples)))
        (when-let [after (:db-after value)]
          (let [pair (dbu/attr-ref-or-ident after :pair)]
            (is (= [[77 33]] (mapv :v (<! (rows mode after :eavt [10033 pair])))))
            (is (= [10033] (mapv :e (<! (rows mode after :avet [pair [77 33]])))))))))))

(deftest-async explicit-current-tx-operations-must-leave-a-valid-window
  (doseq [refs? [false true] mode modes
          args [{:tx-data [[:db/add :db/current-tx :db.valid/from #inst "2027-01-03"]
                           [:db/add :db/current-tx :db.valid/to #inst "2027-01-02"]]}
                {:tx-meta {:db.valid/from #inst "2027-01-02" :db.valid/to #inst "2027-01-03"}
                 :tx-data [[:db/add :db/current-tx :db.valid/to #inst "2027-01-02"]]}]]
    (testing (pr-str [refs? mode args])
      (let [{:keys [value error]} (<! (attempt mode (basis refs?) args))]
        (is (nil? value))
        (is (contains? #{:transact/invalid-valid-times :transact/invalid-valid-times-cross-tx}
                       (:error (ex-data error)))
            (str error))))))

(deftest tuple-assertions-validate-every-entry-point
  (let [src (-> (db/empty-db nil {:schema-flexibility :write})
                (d/db-with (mapv #(merge {:db/cardinality :db.cardinality/one} %)
                                 [{:db/ident :x :db/valueType :db.type/long}
                                  {:db/ident :y :db/valueType :db.type/long}
                                  {:db/ident :xy :db/valueType :db.type/tuple :db/tupleAttrs [:x :y]}
                                  {:db/ident :pair :db/valueType :db.type/tuple
                                   :db/tupleTypes [:db.type/string :db.type/long]}]))
                (d/db-with [{:db/id 10001 :x 1 :y 2 :pair ["ok" 1]}]))]
    (doseq [op [[:db/add 10001 :pair [99 "wrong"]]
                [:db.fn/cas 10001 :pair ["ok" 1] [99 "wrong"]]
                [:db/cas 10001 :pair ["ok" 1] ["ok" "wrong"]]
                (dd/datom 10001 :pair [99 "wrong"] (inc (:max-tx src)) true)
                (dd/datom 10001 :xy [99 99] (inc (:max-tx src)) true)]]
      (is (= :transact/syntax
             (try (d/db-with src [op]) nil
                  (catch #?(:clj clojure.lang.ExceptionInfo :cljs js/Error) e (:error (ex-data e)))))))
    (is (= [["new" 2]] (mapv :v (d/datoms (d/db-with src [[:db/cas 10002 :pair nil ["new" 2]]])
                                          :eavt 10002 :pair))))))
