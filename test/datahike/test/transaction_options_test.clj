(ns datahike.test.transaction-options-test
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.api.types :as types]
            [datahike.core :as core]
            [datahike.datom :as datom]
            [datahike.db.transaction :as dbt]
            [datahike.index :as index]
            [datahike.writing :as writing]
            [malli.core :as m]
            [malli.instrument :as mi]))

(def ^:private backfill {:allow-index-backfill? true})

(defn- with-db
  ([f] (with-db {} f))
  ([extra-config f]
   (let [config (merge {:store {:backend :memory :id (random-uuid)}
                        :schema-flexibility :write
                        :keep-history? true
                        :max-string-length 0
                        :allow-index-backfill? false}
                       extra-config)]
     (d/create-database config)
     (let [conn (d/connect config)]
       (try
         (d/transact conn
                     [{:db/ident :sample/id :db/valueType :db.type/string
                       :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                      {:db/ident :sample/value :db/valueType :db.type/string
                       :db/cardinality :db.cardinality/one}
                      {:db/ident :sample/other :db/valueType :db.type/string
                       :db/cardinality :db.cardinality/one}
                      {:db/ident :sample/retired :db/valueType :db.type/string
                       :db/cardinality :db.cardinality/one}])
         (f conn)
         (finally
           (d/release conn)
           (d/delete-database config)))))))

(defn- datom-set [db index & components]
  (into #{} (map (juxt :e :a :v :tx :added)) (apply d/datoms db index components)))

(defn- error-data [f]
  (try (f) nil
       (catch Exception e
         (loop [cause e]
           (if (or (:error (ex-data cause)) (nil? (ex-cause cause)))
             (ex-data cause)
             (recur (ex-cause cause)))))))

(deftest transaction-option-backfills-current-and-history-avet
  (doseq [keep-history? [false true]]
    (testing (str "history " keep-history?)
      (with-db
        {:keep-history? keep-history?}
        (fn [conn]
          (d/transact conn [{:db/id 17592186050100 :sample/value "old" :sample/retired "gone"}
                            {:db/id 17592186050101 :sample/value "retained"}])
          (d/transact conn [[:db/add 17592186050100 :sample/value "new"]
                            [:db/retract 17592186050100 :sample/retired "gone"]])
          (let [before @conn
                attrs [:sample/value :sample/retired]
                current (into {} (map (fn [a] [a (datom-set before :aevt a)])) attrs)
                history (when keep-history?
                          (into {} (map (fn [a] [a (datom-set (d/history before) :aevt a)])) attrs))
                report (d/transact conn {:tx-data (mapv (fn [a] [:db/add a :db/index true]) attrs)
                                         :tx-options backfill})
                after (:db-after report)]
            (doseq [a attrs]
              (is (= (current a) (datom-set after :avet a)))
              (when keep-history?
                (is (= (history a) (datom-set (d/history after) :avet a)))))
            (is (= (:config before) (:config after)))
            (is (not (contains? report :tx-options)))
            (is (not (contains? (:tx-meta report) :tx-options)))
            (is (not (contains? after :tx-options)))
            (is (not (contains? (:meta after) :tx-options)))))))))

(deftest option-is-local-to-one-transaction
  (with-db
    (fn [conn]
      (d/transact conn [{:db/ident :allow-index-backfill? :db/valueType :db.type/boolean
                         :db/cardinality :db.cardinality/one}])
      (d/transact conn [{:sample/value "value" :sample/other "other"}])
      (d/transact conn {:tx-data [[:db/add :sample/value :db/index true]]
                        :tx-options backfill})
      (let [before @conn
            tx [[:db/add :sample/other :db/index true]]]
        (doseq [options [nil {} {:allow-index-backfill? false}]]
          (is (= :transact/schema
                 (:error (error-data #(d/with before tx nil options)))))
          (is (= :transact/schema
                 (:error (error-data #(d/transact conn {:tx-data tx :tx-options options}))))))
        (is (= {:error :transact/schema :attribute :sample/other}
               (select-keys (error-data #(d/transact conn {:tx-data tx :tx-meta backfill}))
                            [:error :attribute]))
            "transaction metadata is not an execution option")
        (is (= (:max-tx before) (:max-tx @conn)))
        (is (= (:config before) (:config @conn)))
        (is (not (get-in @conn [:schema :sample/other :db/index])))
        (is (d/transact conn {:tx-data tx :tx-options backfill}))))))

(deftest persisted-config-still-permits-backfill
  (with-db
    {:allow-index-backfill? true}
    (fn [conn]
      (d/transact conn [{:sample/value "value" :sample/other "other"}])
      (is (d/transact conn [[:db/add :sample/value :db/index true]]))
      (is (d/transact conn {:tx-data [[:db/add :sample/other :db/index true]]
                            :tx-options {:allow-index-backfill? false}}))
      (is (true? (get-in @conn [:config :allow-index-backfill?]))))))

(deftest immutable-and-writer-backfill-are-equivalent
  (with-db
    (fn [conn]
      (d/transact conn [{:db/id 17592186050100 :sample/value "old"}])
      (d/transact conn [[:db/add 17592186050100 :sample/value "new"]])
      (let [before @conn
            tx [[:db/add :sample/value :db/index true]
                [:db/add -1 :sample/value "added"]]
            tx-meta {:db/txInstant (java.util.Date. 2000000000000)}
            previews [(core/with before tx tx-meta backfill)
                      (d/with before tx tx-meta backfill)
                      (d/with before {:tx-data tx :tx-meta tx-meta :tx-options backfill})]
            committed @(d/transact! conn {:tx-data tx :tx-meta tx-meta :tx-options backfill})]
        (doseq [preview previews]
          (is (= (:tempids preview) (:tempids committed)))
          (is (= (:tx-data preview) (:tx-data committed)))
          (is (= (:tx-meta preview) (dissoc (:tx-meta committed) :db/commitId)))
          (is (= (:schema (:db-after preview)) (:schema (:db-after committed))))
          (is (= (:config before) (:config (:db-after preview))))
          (doseq [index [:eavt :aevt :avet]]
            (is (= (datom-set (:db-after preview) index)
                   (datom-set (:db-after committed) index)))
            (is (= (datom-set (d/history (:db-after preview)) index)
                   (datom-set (d/history (:db-after committed)) index)))))))))

(deftest retries-retain-transaction-options
  (doseq [upsert-tx [[[:db/add -1 :sample/other "updated"]
                      [:db/add -1 :sample/id "existing"]]
                     [{:db/id -1 :sample/other "updated"}
                      {:db/id -1 :sample/id "existing"}]]]
    (with-db
      (fn [conn]
        (d/transact conn [{:db/id 17592186050100 :sample/id "existing" :sample/value "value"}])
        (let [tx (conj upsert-tx [:db/add :sample/value :db/index true])
              original dbt/transact-tx-data-internal
              calls (atom [])
              attempts [{:options backfill :prepared nil :upsert nil}
                        {:options backfill :prepared nil :upsert 17592186050100}]]
          ;; Observe the shared evaluator, including its actual restart, rather
          ;; than the compatibility wrapper around the ordinary entry point.
          (with-redefs [dbt/transact-tx-data-internal
                        (fn [initial-report tx-data tx-options prepared]
                          (swap! calls conj {:options tx-options :prepared prepared
                                             :upsert (get (:tempids initial-report) -1)})
                          (original initial-report tx-data tx-options prepared))]
            (let [preview (d/with @conn tx nil backfill)]
              (is (= 2 (count @calls)) "the tempid conflict really restarted the transaction")
              (is (= attempts @calls) "restart retains options and the resolved tempid")
              (is (= 17592186050100 (get (:tempids preview) -1)))
              (is (= "updated" (:sample/other (d/entity (:db-after preview) 17592186050100))))
              (is (= 1 (count (d/datoms (:db-after preview) :avet :sample/value)))))
            (reset! calls [])
            (let [report (d/transact conn {:tx-data tx :tx-options backfill})]
              (is (= 2 (count @calls)))
              (is (= attempts @calls))
              (is (= 17592186050100 (get (:tempids report) -1)))
              (is (= 1 (count (d/datoms @conn :avet :sample/value))))))
          (is (false? (get-in @conn [:config :allow-index-backfill?]))))))))

(deftest unique-backfill-validates-existing-values-atomically
  (with-db
    (fn [conn]
      (d/transact conn [{:db/id 17592186050100 :sample/value "duplicate"}
                        {:db/id 17592186050101 :sample/value "duplicate"}])
      (let [before @conn
            tx [[:db/add :sample/value :db/unique :db.unique/identity]]]
        (is (= :transact/schema
               (:error (error-data #(d/with before tx nil backfill)))))
        (is (= :transact/schema
               (:error (error-data #(d/transact conn {:tx-data tx :tx-options backfill})))))
        (is (= (:max-tx before) (:max-tx @conn)))
        (is (= (:meta before) (:meta @conn)))
        (is (nil? (get-in @conn [:schema :sample/value :db/unique])))
        (d/transact conn [[:db/add 17592186050101 :sample/value "different"]])
        (is (d/transact conn {:tx-data tx :tx-options backfill}))
        (is (= 17592186050100 (:db/id (d/entity @conn [:sample/value "duplicate"]))))
        (is (= :transact/unique
               (:error (error-data #(d/transact conn [[:db/add 17592186050102 :sample/value "duplicate"]])))))))))

(deftest newly-unique-existing-index-is-validated-without-rebuilding
  (doseq [unique [:db.unique/value :db.unique/identity]]
    (with-db
      (fn [conn]
        (d/transact conn [[:db/add :sample/value :db/index true]])
        (d/transact conn [{:db/id 17592186050100 :sample/value "duplicate"}
                          {:db/id 17592186050101 :sample/value "duplicate"}])
        (let [before @conn
              tx [[:db/add :sample/value :db/unique unique]]]
          (is (= :transact/schema
                 (:error (error-data #(d/with before tx nil backfill)))))
          (is (= :transact/schema
                 (:error (error-data #(d/transact conn {:tx-data tx :tx-options backfill})))))
          (is (= (:max-tx before) (:max-tx @conn)))
          (is (= (:meta before) (:meta @conn)))
          (is (nil? (get-in @conn [:schema :sample/value :db/unique])))
          (d/transact conn [[:db/add 17592186050101 :sample/value "different"]])
          (let [before @conn
                baseline (d/with before [[:db/add :sample/value :db/doc "no backfill"]])
                preview (d/with before tx nil backfill)
                committed (d/transact conn {:tx-data tx :tx-options backfill})]
            (is (= (:op-count (:db-after baseline)) (:op-count (:db-after preview)))
                "adding uniqueness must not reinsert already indexed current/history datoms")
            (doseq [report [preview committed]]
              (is (= unique (get-in report [:db-after :schema :sample/value :db/unique])))
              (is (= (datom-set before :avet :sample/value)
                     (datom-set (:db-after report) :avet :sample/value)))
              (is (= (datom-set (d/history before) :avet :sample/value)
                     (datom-set (d/history (:db-after report)) :avet :sample/value))))))))))

(deftest ordered-unique-validation-uses-avet-and-stops-at-first-duplicate
  (with-db
    (fn [conn]
      (let [validate! (ns-resolve 'datahike.db.transaction 'validate-unique-avet!)
            visited (atom 0)
            ;; Equal arrays must compare by content, not object identity/hash.
            values [(byte-array [1]) (byte-array [1]) (byte-array [2])]]
        (with-redefs [index/-slice
                      (fn [_ _ _ order]
                        (is (= :avet order))
                        (map (fn [e v]
                               (swap! visited inc)
                               (datom/datom e :sample/value v 1))
                             (iterate inc 100) values))]
          (is (= :transact/schema
                 (:error (error-data #(validate! @conn :sample/value)))))
          (is (= 2 @visited) "do not realize the remainder after detecting a duplicate"))))))

(deftest ordered-unique-upgrade-compares-real-array-values
  (doseq [indexed? [false true]
          tuple? [false true]]
    (with-db
      (fn [conn]
        (let [value (fn [n] (if tuple? [(byte-array [n]) 7] (byte-array [n])))
              upgrade [:db/add :sample/array :db/unique :db.unique/value]]
          (d/transact conn
                      [(merge {:db/ident :sample/array
                               :db/cardinality :db.cardinality/one
                               :db/index indexed?}
                              (if tuple?
                                {:db/valueType :db.type/tuple
                                 :db/tupleTypes [:db.type/bytes :db.type/long]}
                                {:db/valueType :db.type/bytes}))])
          ;; Distinct array instances with equal contents must collide, even
          ;; when nested inside tuples and separated in entity order.
          (d/transact conn (mapv (fn [e n] [:db/add e :sample/array (value n)])
                                 [17592186050100 17592186050101 17592186050102] [2 1 2]))
          (let [before @conn]
            (is (= :transact/schema
                   (:error (error-data #(d/transact conn {:tx-data [upgrade]
                                                          :tx-options backfill})))))
            (is (= (:max-tx before) (:max-tx @conn)))
            (is (nil? (get-in @conn [:schema :sample/array :db/unique])))
            (is (= 3 (count (d/datoms @conn :aevt :sample/array))))
            (is (= (if indexed? 3 0)
                   (count (d/datoms @conn :avet :sample/array)))))
          (let [report (d/transact conn {:tx-data [[:db/add 17592186050102 :sample/array (value 3)]
                                                   upgrade]
                                         :tx-options backfill})]
            (is (= :db.unique/value
                   (get-in report [:db-after :schema :sample/array :db/unique])))
            (is (= [1 2 3]
                   (mapv (fn [d] (first (seq (if tuple? (first (:v d)) (:v d)))))
                         (d/datoms (:db-after report) :avet :sample/array)))))
          (is (= :transact/unique
                 (:error (error-data #(d/transact conn [[:db/add 17592186050103 :sample/array (value 2)]]))))))))))

(deftest ordered-unique-upgrade-validates-final-current-state
  (doseq [indexed? [false true]
          unique [:db.unique/value :db.unique/identity]]
    (with-db
      (fn [conn]
        (when indexed? (d/transact conn [[:db/add :sample/value :db/index true]]))
        ;; Equal values are separated in entity order (AEVT), adjacent in AVET.
        (d/transact conn [{:db/id 17592186050100 :sample/value "z"}
                          {:db/id 17592186050101 :sample/value "a"}
                          {:db/id 17592186050102 :sample/value "z"}])
        (let [before @conn
              upgrade [:db/add :sample/value :db/unique unique]]
          (is (= :transact/schema
                 (:error (error-data #(d/transact conn {:tx-data [upgrade]
                                                        :tx-options backfill})))))
          (is (= (:max-tx before) (:max-tx @conn)))
          ;; Repair and upgrade atomically. Historical duplicates are allowed.
          (let [report (d/transact conn
                                   {:tx-data [[:db/add 17592186050102 :sample/value "b"] upgrade]
                                    :tx-options backfill})]
            (is (= ["a" "b" "z"]
                   (mapv :v (d/datoms (:db-after report) :avet :sample/value))))
            (is (= #{[17592186050100 true] [17592186050102 true] [17592186050102 false]}
                   (into #{} (map (juxt :e :added))
                         (d/datoms (d/history (:db-after report))
                                   :avet :sample/value "z")))))
          (is (= :transact/unique
                 (:error (error-data #(d/transact conn [[:db/add 17592186050103 :sample/value "z"]]))))))))))

(deftest invalid-options-are-rejected-at-every-entry-point
  (with-db
    (fn [conn]
      (let [before @conn
            invalid [true false 1 [] #{:allow-index-backfill?}
                     {:unknown true}
                     {:allow-index-backfill? true :unknown false}
                     {:allow-index-backfill? nil}
                     {:allow-index-backfill? 1}
                     {:allow-index-backfill? "true"}
                     {:allow-index-backfill? :yes}]]
        (doseq [options invalid]
          (testing (pr-str options)
            (doseq [call [#(core/with before [] nil options)
                          #(d/with before [] nil options)
                          #(d/with before {:tx-data [] :tx-options options})
                          #(d/transact conn {:tx-data [] :tx-options options})
                          #(d/transact! conn {:tx-data [] :tx-options options})
                          #(writing/transact! before {:tx-data [] :tx-options options})]]
              (is (= :transact/invalid-options (:error (error-data call)))))
            (is (not (m/validate types/STxOptions options)))))
        (doseq [options [nil {} {:allow-index-backfill? false} backfill]]
          (is (m/validate types/STxOptions options)))
        (is (= (:max-tx before) (:max-tx @conn)))))))

(deftest public-api-options-work-under-instrumentation
  (with-db
    (fn [conn]
      (d/transact conn [{:sample/value "value"}])
      (let [violations (atom [])
            tx [[:db/add :sample/value :db/index true]]]
        (mi/instrument! {:report (fn [type data]
                                   (swap! violations conj [type (:fn-name data)]))})
        (try
          (is (d/with @conn tx nil backfill))
          (is (d/with @conn {:tx-data tx :tx-options backfill}))
          (is (d/transact conn {:tx-data tx :tx-options backfill}))
          (is (empty? @violations))
          (finally (mi/unstrument!)))))))
