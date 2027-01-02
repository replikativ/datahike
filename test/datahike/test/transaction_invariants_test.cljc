(ns datahike.test.transaction-invariants-test
  (:require #?(:clj [clojure.test :refer [is testing deftest]]
               :cljs [cljs.test :refer-macros [is testing deftest]])
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.db.interface :as dbi]
            [datahike.db.utils :as dbu]
            [datahike.test.async #?(:clj :refer :cljs :refer-macros) [deftest-async]]
            #?(:cljs [datahike.test.cold-index :as cold])
            [datahike.test.read-parity :refer [tx-at]]
            [datahike.writing :as w]))

;; Check each evaluator against the intended facts. A comparison between
;; evaluators alone cannot detect a mistake in a shared transaction rule.
(def ^:private modes #?(:clj [:direct] :cljs [:direct :cold]))

(defn- basis []
  (-> (db/empty-db nil {:schema-flexibility :write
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

(defn- attribute [ident & [extra]]
  (merge {:db/ident ident :db/valueType :db.type/long
          :db/cardinality :db.cardinality/one} extra))

(defn- identity-db []
  (-> (db/empty-db nil {:keep-history? true
                        :schema-flexibility :write :search-cache-size 0}
                   {:datahike/branching-factor 8})
      (d/db-with [(attribute :amount)
                  (attribute :uid {:db/unique :db.unique/identity})
                  (attribute :target {:db/valueType :db.type/ref :db/unique :db.unique/identity})
                  (attribute :flag {:db/valueType :db.type/boolean :db/unique :db.unique/identity})])
      (d/db-with (mapv #(hash-map :db/id % :amount %) (range 17592186050002 17592186050026)))
      (d/db-with [{:db/id 17592186050003 :uid 3}
                  {:db/id 17592186050001 :target 17592186050003 :flag false}])))

(deftest-async false-and-reference-identities-resolve-the-existing-entity
  (doseq [;; Storing a snapshot stamps shared nodes in place. Do this once,
          ;; before deriving any resident results from the same roots.
          :let [src (identity-db)
                #?@(:cljs [snapshot (cold/snapshot-db! src)])]
          ops [[{:flag false :amount 77}]
               [{:target [:uid 3] :amount 77}]
               [[:db/add -1 :target [:uid 3]] [:db/add -1 :amount 77]]
               [[:db.ensure/attrs [:target [:uid 3]] :required [:amount :flag]]
                [:db/add 17592186050001 :amount 77]]]]
    (testing (pr-str ops)
      (let [args {:tx-data ops :tx-meta {:db/txInstant #inst "2033-01-01"}}
            expected (w/transact! src args)]
        (is (some #(and (= 17592186050001 (:e %)) (= 77 (:v %))) (:tx-data expected)))
        #?(:cljs
           (let [{:keys [db reads]} (cold/restore-db snapshot)
                 {:keys [value error]} (<! (cold/run (w/transact-async db args)))]
             (is (seq @reads))
             (is (some? (:db-after value)) (str error))
             (when (:db-after value)
               (is (= (cold/report-header expected) (cold/report-header value)))
               (<! (cold/compare-indexes (:db-after expected) (:db-after value))))))))))

(deftest-async history-cutoff-removes-both-signs-of-a-same-transaction-pair
  (doseq [mode modes]
    (testing (pr-str mode)
      ;; Installing an attribute leaves the transaction as written, so the
      ;; retract and the add of one value both reach history under one tx.
      (let [src (-> (basis)
                    (tx-at #inst "2027-01-02" [[:db/add 17592186050020 :score 5]])
                    (tx-at #inst "2027-01-03" [(attribute :extra)
                                               [:db/retract 17592186050020 :score 5]
                                               [:db/add 17592186050020 :score 5]])
                    (tx-at #inst "2027-01-03T12" [[:db/retract 17592186050020 :score 5]]))
            again (dec (:max-tx src))
            score (dbu/attr-ref-or-ident src :score)
            {:keys [value error]} (<! (attempt mode src {:tx-data [[:db.history.purge/before #inst "2027-01-04"]]}))]
        (is (= #{true false} (set (map :added (filter #(= again (:tx %)) (d/datoms (d/history src) :eavt 17592186050020 score))))))
        (is (some? (:db-after value)) (str error))
        (when-let [after (:db-after value)]
          (is (empty? (<! (rows mode (d/history after) :eavt [17592186050020 score])))))))))

(deftest-async compare-and-swap-installs-first-composite-before-data
  (doseq [[mode cas] (for [mode modes cas [:db/cas :db.fn/cas]]
                       [mode cas])]
    (testing (pr-str cas)
      (let [src (basis)
            {:keys [value error]} (<! (attempt mode src {:tx-data [{:db/id 17592186050010 :db/ident :pair
                                                                    :db/valueType :db.type/tuple
                                                                    :db/cardinality :db.cardinality/one}
                                                                   [cas 17592186050010 (dbu/attr-ref-or-ident src :db/tupleAttrs) nil
                                                                    [:score :code]]
                                                                   {:db/id 17592186050033 :score 77 :code 33}]}))]
        (is (some? (:db-after value)) (str error))
        (is (not (contains? value :datahike.db.transaction/queued-tuples)))
        (when-let [after (:db-after value)]
          (is (= [[77 33]] (mapv :v (<! (rows mode after :eavt [17592186050033 (dbu/attr-ref-or-ident after :pair)]))))))))))

(deftest-async history-cutoff-preserves-a-reparented-child
  (doseq [mode modes]
    (testing (pr-str mode)
      (let [src (-> (basis)
                    (tx-at #inst "2027-01-02" [{:db/id 17592186050033 :code 33}
                                               [:db/add 17592186050013 :child 17592186050033]])
                    (tx-at #inst "2027-01-03" [[:db/retract 17592186050013 :child 17592186050033]])
                    (tx-at #inst "2027-01-05" [[:db/add 17592186050014 :child 17592186050033]
                                               [:db/add 17592186050033 :score 199]]))
            args {:tx-data [[:db.history.purge/before #inst "2027-01-04"]]}
            {:keys [value error]} (<! (attempt mode src args))
            child (dbu/attr-ref-or-ident src :child)]
        (is (some? (:db-after value)) (str error))
        (when-let [after (:db-after value)]
          (is (empty? (<! (rows mode (d/history after) :eavt [17592186050013 child]))))
          (is (= [[17592186050033 (:max-tx src) true]]
                 (mapv (juxt :v :tx :added) (<! (rows mode (d/history after) :eavt [17592186050014 child])))))
          (is (= [17592186050033] (mapv :v (<! (rows mode after :eavt [17592186050014 child])))))
          (is (= [17592186050033] (mapv :e (<! (rows mode after :avet [(dbu/attr-ref-or-ident src :code) 33])))))
          (is (= [199] (mapv :v (<! (rows mode after :eavt [17592186050033 (dbu/attr-ref-or-ident src :score)]))))))))))

(deftest-async explicit-current-tx-operations-must-leave-a-valid-window
  (doseq [mode modes
          args [{:tx-data [[:db/add :db/current-tx :db.valid/from #inst "2027-01-03"]
                           [:db/add :db/current-tx :db.valid/to #inst "2027-01-02"]]}
                {:tx-meta {:db.valid/from #inst "2027-01-02" :db.valid/to #inst "2027-01-03"}
                 :tx-data [[:db/add :db/current-tx :db.valid/to #inst "2027-01-02"]]}]]
    (testing (pr-str [mode args])
      (let [{:keys [value error]} (<! (attempt mode (basis) args))]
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
                (d/db-with [{:db/id 17592186050001 :x 1 :y 2 :pair ["ok" 1]}]))]
    (doseq [op [[:db/add 17592186050001 :pair [99 "wrong"]]
                [:db.fn/cas 17592186050001 :pair ["ok" 1] [99 "wrong"]]
                [:db/cas 17592186050001 :pair ["ok" 1] ["ok" "wrong"]]]]
      (is (= :transact/syntax
             (try (d/db-with src [op]) nil
                  (catch #?(:clj clojure.lang.ExceptionInfo :cljs js/Error) e (:error (ex-data e)))))))
    (is (= [["new" 2]] (mapv :v (d/datoms (d/db-with src [[:db/cas 17592186050002 :pair nil ["new" 2]]])
                                          :eavt 17592186050002 :pair))))))

(defn- composite-db []
  (-> (basis)
      (tx-at #inst "2027-01-02"
             [{:db/ident :owner :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
              {:db/ident :identity :db/valueType :db.type/tuple :db/tupleAttrs [:owner :score]
               :db/unique :db.unique/identity :db/cardinality :db.cardinality/one}])
      (tx-at #inst "2027-01-03" [{:db/id 17592186050001 :code 1} {:db/id 17592186050002 :code 2}
                                 {:db/id 17592186050003 :owner 17592186050001 :score 3}
                                 {:db/id 17592186050004 :owner 17592186050001 :score 4}])
      (tx-at #inst "2027-01-04" [[:db/add 17592186050003 :score 5] [:db/add 17592186050004 :owner 17592186050002]])
      (tx-at #inst "2027-01-05" [[:db/add 17592186050003 :score 3]])))

(defn- asserted-hash [datoms]
  (transduce (comp (filter :added) (map hash)) + 0 datoms))

(deftest-async purge-removes-derived-history-and-rebuilds-current-identity
  (doseq [[mode [op expected erased?]]
          (for [mode modes
                example [[[:db/purge 17592186050003 :score 3] [17592186050001 nil] #(= [17592186050001 3] %)]
                         [[:db/purge 17592186050003 :score 3.0] [17592186050001 nil] #(= [17592186050001 3] %)]
                         [[:db/purge 17592186050003 :score 5] [17592186050001 3] #(= [17592186050001 5] %)]
                         [[:db.purge/attribute 17592186050003 :score] [17592186050001 nil] #(#{[17592186050001 3] [17592186050001 5]} %)]
                         [[:db.purge/entity 17592186050001] [nil 3] #(= 17592186050001 (first %))]]]
            [mode example])]
    (testing (pr-str [mode op])
      (let [src (composite-db)
            tuple (dbu/attr-ref-or-ident src :identity)
            before-hash (asserted-hash (d/datoms (d/history src) :eavt))
            {:keys [value error]} (<! (attempt mode src {:tx-data [op]}))]
        (is (some? (:db-after value)) (str error))
        (when-let [after (:db-after value)]
          (is (= (- (:hash after) (:hash src))
                 (- (asserted-hash (<! (rows mode (d/history after) :eavt []))) before-hash)))
          (is (= [expected] (mapv :v (<! (rows mode after :eavt [17592186050003 tuple])))))
          (is (= [17592186050003] (mapv :e (<! (rows mode after :avet [tuple expected])))))
          (is (= [[17592186050002 4]] (mapv :v (<! (rows mode after :eavt [17592186050004 tuple])))))
          (doseq [index [:aevt :avet]]
            (let [history (<! (rows mode (d/history after) index [tuple]))]
              (is (some #(= [17592186050002 4] (:v %)) history))
              (is (empty? (filter #(erased? (:v %)) history))))))))))

(deftest-async purge-rechecks-composite-uniqueness
  (doseq [mode modes]
    (let [src (d/db-with (composite-db) [[:db/add 17592186050005 :score 3]])
          {:keys [value error]} (<! (attempt mode src {:tx-data [[:db.purge/entity 17592186050001]]}))]
      (is (nil? value))
      (is (some? error)))))

(deftest-async purge-cascade-does-not-resurrect-composite-owners
  (doseq [mode modes]
    (let [src (-> (basis)
                  (d/db-with [{:db/ident :owner :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                              {:db/ident :pair :db/valueType :db.type/tuple :db/tupleAttrs [:owner :child :score]
                               :db/cardinality :db.cardinality/one}])
                  (d/db-with [{:db/id 17592186050001 :child 17592186050002}
                              {:db/id 17592186050002 :owner 17592186050001 :score 2}
                              {:db/id 17592186050003 :owner 17592186050001 :child 17592186050002 :score 3}]))
          {:keys [value error]} (<! (attempt mode src {:tx-data [[:db.purge/entity 17592186050001]]}))]
      (is (some? value) (str error))
      (when-let [after (:db-after value)]
        (is (empty? (<! (rows mode (d/history after) :eavt [17592186050002]))))
        (is (= [[17592186050003 [nil nil 3]]]
               (mapv (juxt :e :v) (<! (rows mode (d/history after) :aevt [:pair])))))))))

(deftest-async callback-preserves-grouped-composite-edits
  (doseq [mode modes]
    (let [src (d/db-with (composite-db) [{:db/id 17592186050005 :owner 17592186050002 :score 3}])
          ;; [17592186050002 3] already exists. Only the final identity is asserted.
          change (fn [_] [[:db/add 17592186050003 :owner 17592186050002] [:db/add 17592186050003 :score 7]])
          {:keys [value error]} (<! (attempt mode src {:tx-data [[:db.fn/call change]]}))]
      (is (some? value) (str error))
      (when-let [after (:db-after value)]
        (is (= [[17592186050002 7]] (mapv :v (<! (rows mode after :eavt [17592186050003 :identity])))))))))
