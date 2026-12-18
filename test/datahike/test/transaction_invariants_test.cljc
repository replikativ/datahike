(ns datahike.test.transaction-invariants-test
  (:require #?(:clj [clojure.test :refer [is testing deftest]]
               :cljs [cljs.test :refer-macros [is testing deftest]])
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.datom :as dd]
            [datahike.db.utils :as dbu]
            [datahike.test.read-parity :refer [tx-at]]))

;; Shared transaction rules, checked against the intended facts.

(defn- attempt [src args]
  (try {:value (d/with src args)}
       (catch #?(:clj Exception :cljs :default) e {:error e})))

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

(defn- attribute [ident & [extra]]
  (merge {:db/ident ident :db/valueType :db.type/long
          :db/cardinality :db.cardinality/one} extra))

(deftest false-and-reference-identities-resolve-the-existing-entity
  (doseq [refs? [false true]]
    (let [src (-> (db/empty-db nil {:attribute-refs? refs? :keep-history? true
                                    :schema-flexibility :write})
                  (d/db-with [(attribute :amount)
                              (attribute :uid {:db/unique :db.unique/identity})
                              (attribute :target {:db/valueType :db.type/ref :db/unique :db.unique/identity})
                              (attribute :flag {:db/valueType :db.type/boolean :db/unique :db.unique/identity})])
                  (d/db-with [{:db/id 10003 :uid 3}
                              {:db/id 10001 :target 10003 :flag false}]))]
      (doseq [ops [[{:flag false :amount 77}]
                   [{:target [:uid 3] :amount 77}]
                   [[:db/add -1 :target [:uid 3]] [:db/add -1 :amount 77]]
                   [[:db.ensure/attrs [:target [:uid 3]] :required [:amount :flag]]
                    [:db/add 10001 :amount 77]]]]
        (testing (pr-str [refs? ops])
          (let [{:keys [value error]} (attempt src ops)]
            (is (nil? error) (str error))
            (is (some #(and (= 10001 (:e %)) (= 77 (:v %))) (:tx-data value)))))))))

(deftest history-cutoff-preserves-a-reparented-child
  (doseq [refs? [false true]]
    (testing (pr-str refs?)
      (let [src (-> (basis refs?)
                    (tx-at #inst "2027-01-02" [{:db/id 10033 :code 33}
                                               [:db/add 10013 :child 10033]])
                    (tx-at #inst "2027-01-03" [[:db/retract 10013 :child 10033]])
                    (tx-at #inst "2027-01-05" [[:db/add 10014 :child 10033]
                                               [:db/add 10033 :score 199]]))
            {:keys [value error]} (attempt src {:tx-data [[:db.history.purge/before #inst "2027-01-04"]]})
            child (dbu/attr-ref-or-ident src :child)]
        (is (some? (:db-after value)) (str error))
        (when-let [after (:db-after value)]
          ;; A historical link confers no ownership of the child today.
          (is (empty? (d/datoms (d/history after) :eavt 10013 child)))
          (is (= [[10033 (:max-tx src) true]]
                 (mapv (juxt :v :tx :added) (d/datoms (d/history after) :eavt 10014 child))))
          (is (= [10033] (mapv :v (d/datoms after :eavt 10014 child))))
          (is (= [10033] (mapv :e (d/datoms after :avet (dbu/attr-ref-or-ident src :code) 33))))
          (is (= [199] (mapv :v (d/datoms after :eavt 10033 (dbu/attr-ref-or-ident src :score))))))))))

(deftest history-cutoff-removes-both-signs-of-a-same-transaction-pair
  (doseq [refs? [false true]]
    (testing (pr-str refs?)
      ;; Installing an attribute leaves the transaction as written, so the
      ;; add and the retract of one value both reach history under one tx.
      (let [src (-> (basis refs?)
                    (tx-at #inst "2027-01-02" [(attribute :extra)
                                               [:db/add 10020 :score 5]
                                               [:db/retract 10020 :score 5]]))
            score (dbu/attr-ref-or-ident src :score)
            {:keys [value error]} (attempt src {:tx-data [[:db.history.purge/before #inst "2027-01-04"]]})]
        (is (= #{true false} (set (map :added (d/datoms (d/history src) :eavt 10020 score)))))
        (is (some? (:db-after value)) (str error))
        (when-let [after (:db-after value)]
          (is (empty? (d/datoms (d/history after) :eavt 10020 score))))))))

(deftest compare-and-swap-installs-first-composite-before-data
  (doseq [refs? [false true]
          cas [:db/cas :db.fn/cas]]
    (testing (pr-str [refs? cas])
      (let [src (basis refs?)
            {:keys [value error]} (attempt src {:tx-data [{:db/id 10010 :db/ident :pair
                                                           :db/valueType :db.type/tuple
                                                           :db/cardinality :db.cardinality/one}
                                                          [cas 10010 (dbu/attr-ref-or-ident src :db/tupleAttrs) nil
                                                           [:score :code]]
                                                          {:db/id 10033 :score 77 :code 33}]})]
        (is (some? (:db-after value)) (str error))
        (is (not (contains? value :datahike.db.transaction/queued-tuples)))
        (when-let [after (:db-after value)]
          (is (= [[77 33]] (mapv :v (d/datoms after :eavt 10033 (dbu/attr-ref-or-ident after :pair))))))))))

(deftest raw-schema-installs-first-composite-before-data
  (doseq [refs? [false true]]
    (testing (pr-str refs?)
      (let [src (basis refs?)
            ;; Capture the physical schema datoms in the database's encoding.
            schema {:db/id 10010 :db/ident :pair :db/valueType :db.type/tuple
                    :db/tupleAttrs [:score :code] :db/unique :db.unique/identity
                    :db/cardinality :db.cardinality/one}
            raw (filterv #(= 10010 (:e %)) (:tx-data (d/with src [schema])))
            {:keys [value error]} (attempt src {:tx-data (conj raw {:db/id 10033 :score 77 :code 33})})]
        (is (= 5 (count raw)))
        (is (some? (:db-after value)) (str error))
        (is (not (contains? value :datahike.db.transaction/queued-tuples)))
        (when-let [after (:db-after value)]
          (let [pair (dbu/attr-ref-or-ident after :pair)]
            (is (= [[77 33]] (mapv :v (d/datoms after :eavt 10033 pair))))
            (is (= [10033] (mapv :e (d/datoms after :avet pair [77 33]))))))))))

(deftest explicit-current-tx-operations-must-leave-a-valid-window
  (doseq [refs? [false true]
          args [{:tx-data [[:db/add :db/current-tx :db.valid/from #inst "2027-01-03"]
                           [:db/add :db/current-tx :db.valid/to #inst "2027-01-02"]]}
                {:tx-meta {:db.valid/from #inst "2027-01-02" :db.valid/to #inst "2027-01-03"}
                 :tx-data [[:db/add :db/current-tx :db.valid/to #inst "2027-01-02"]]}]]
    (testing (pr-str [refs? args])
      (let [{:keys [value error]} (attempt (basis refs?) args)]
        (is (nil? value))
        (is (= :transact/invalid-valid-times-cross-tx (:error (ex-data error)))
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
                (dd/datom 10001 :pair [99 "wrong"] (inc (:max-tx src)) true)]]
      (testing (pr-str op)
        (is (= :transact/syntax (:error (ex-data (:error (attempt src [op]))))))))
    ;; CAS validates the replacement. Its expected value may be nil.
    (is (= [["new" 2]] (mapv :v (d/datoms (d/db-with src [[:db/cas 10002 :pair nil ["new" 2]]])
                                          :eavt 10002 :pair))))))
