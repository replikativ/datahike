(ns datahike.test.async-transaction-test
  (:require [cljs.test :refer [is testing] :include-macros true]
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.index.secondary :as sec]
            [datahike.db.transaction :as dbtx]
            [datahike.datom :as dd]
            [datahike.db.interface :as dbi]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.test.cold-index :as cold]
            [datahike.tx-preds :as txp]
            [datahike.writing :as w]
            [datahike.writer :as writer]
            [konserve.protocols :as kp]))

(defn- fixture [history?]
  (d/db-with (db/empty-db {:score {:db/index true}
                           :tag {:db/cardinality :db.cardinality/many}
                           :child {:db/valueType :db.type/ref :db/isComponent true}
                           :friend {:db/valueType :db.type/ref}
                           :code {:db/unique :db.unique/identity}}
                          {:keep-history? history? :search-cache-size 0}
                          {:datahike/branching-factor 8})
             (mapv (fn [i] {:db/id i :score i :tag [i] :code (str "key-" i)})
                   (range 1 129))))

(defn- header [report]
  [(cold/facts (:tx-data report)) (:tempids report) (:tx-meta report)
   (:datahike/tx-ops report)
   (select-keys (:db-after report) [:max-tx :max-eid :op-count :hash])])

(defn- request [ops]
  {:tx-data ops :tx-meta {:db/txInstant (js/Date. 2000000000000)}})

(defn- compare-indexes [expected value history?]
  (a/go
    (try
      (doseq [order [:eavt :aevt :avet]
              view (if history? [identity d/history] [identity])]
        (let [want (dbi/datoms (view expected) order [])
              actual (<! (cold/run (dbi/datoms (view value) order [] {:sync? false})))]
          (is (nil? (:error actual)) (str order " " (:error actual)))
          (is (= (cold/facts want) (cold/facts (:value actual))))))
      (catch :default e (is false (str "Index comparison failed " e))))))

(deftest-async cold-transaction-parity
  (doseq [history? [false true]]
    (let [src (fixture history?)
          snapshot (cold/snapshot-db! src)]
      (doseq [ops [[[:db/add 17 :score 300]]
                   [[:db/add 17 :score 300] [:db/add 17 :score 17]]
                   [[:db/add [:code "key-17"] :score 300] [:db.fn/cas 17 :score 300 301]]
                   [[:db/add 17 :score 17] [:db/add 17 :tag 200]]
                   [[:db/retract [:code "key-17"] :score 17]]
                   [[:db/retract [:code "missing"] :score 17]]
                   [[:db/retract 17 :score 17] [:db/add 17 :score 17]]
                   [[:db/add 17 :tag 201] [:db.fn/retractAttribute 17 :tag]]
                   [[:db/add 17 :child 18] [:db/add 19 :friend 18] [:db/retractEntity 17]]
                   [{:db/id [:code "key-17"] :score 302}]
                   [{:code "key-17" :score 303}]
                   [{:code "fresh" :score 304} {:code "fresh" :score 305}]
                   [[:db/add -1 :score 306] [:db/add -1 :code "key-17"]]
                   [{:db/id -1 :score 512} [:db/add -1 :tag 513]]
                   [[:db/add 17 :code "new-code"]]]]
        (testing (pr-str [history? ops])
          (let [args (request ops)
                expected (w/transact! src args)
                {:keys [db reads]} (cold/restore-db snapshot)
                {:keys [value error inline?]} (<! (cold/run (w/transact-async db args)))]
            (is (false? inline?))
            (is (seq @reads))
            (is (nil? error) (str error))
            (is (some? value))
            (when value
              (is (identical? db (:db-before value)))
              (is (= (header expected) (header value)))
              (<! (compare-indexes (:db-after expected) (:db-after value) history?))
              (is (= 17 (:value (<! (cold/run (d/q {:query '[:find ?s . :where [17 :score ?s]]
                                                    :args [db] :sync? false})))))))))))))

(deftest-async cold-attribute-refs
  (let [src (-> (db/empty-db nil {:attribute-refs? true :keep-history? true
                                  :schema-flexibility :write})
                (d/db-with [{:db/ident :name :db/valueType :db.type/string
                             :db/cardinality :db.cardinality/one}])
                (d/db-with [{:db/id 10000 :name "Alice"}]))
        args (request [[:db.fn/cas 10000 (get-in src [:ident-ref-map :name]) "Alice" "Beth"]])
        {:keys [db]} (cold/restore-db (cold/snapshot-db! src))
        {:keys [value error]} (<! (cold/run (w/transact-async db args)))]
    (is (nil? error) (str error))
    (is (= (header (w/transact! src args)) (header value)))))

(deftest-async rewritten-roots-can-still-have-cold-siblings
  (let [src (fixture false)
        {:keys [db reads]} (cold/restore-db (cold/snapshot-db! src))
        ;; Use the same async-only reader for every index, as a writer does.
        db (-> db (assoc-in [:config :store :backend] :memory)
               (assoc :store {:storage (.-storage (:eavt db))}))
        left (request [[:db/add 1 :score 301]])
        right (request [[:db/add 128 :score 302]])
        first-result (<! (cold/run (w/transact-async db left)))]
    (is (nil? (:error first-result)) (str (:error first-result)))
    (when-let [after (get-in first-result [:value :db-after])]
      (is (nil? (.-address (:eavt after))))
      (reset! reads [])
      (let [{:keys [value error]} (<! (cold/run (w/transact-async after right)))]
        (is (nil? error) (str error))
        (is (seq @reads))
        (when value
          (let [expected (w/transact! (:db-after (w/transact! src left)) right)]
            (<! (compare-indexes (:db-after expected) (:db-after value) false))))))))

(deftest-async suspended-failure-aborts
  (let [snapshot (cold/snapshot-db! (fixture true))
        fail? (atom true)
        reader (cold/restore-db snapshot
                                (fn [[index] node]
                                  (a/go (if (and (= index :aevt) (compare-and-set! fail? true false))
                                          (ex-info "Injected page failure" {:error ::page})
                                          node))))
        db (:db reader)
        attempt #(cold/run (w/transact-async db (request [[:db/add 17 :score 300]])))]
    (is (= ::page (-> (<! (attempt)) :error ex-data :error)))
    (is (false? @fail?))
    (is (some? (:value (<! (attempt)))))
    (is (= :transact/cas
           (-> (<! (cold/run (w/transact-async db (request [[:db.fn/cas 17 :score 0 1]]))))
               :error ex-data :error)))
    (is (= :transact/unique
           (-> (<! (cold/run (w/transact-async db (request [[:db/add 17 :code "key-18"]]))))
               :error ex-data :error)))))

(deftest-async ordered-writer-and-predicates
  (let [id (random-uuid)
        cfg {:store {:backend :memory :id id}
             :writer {:backend :self :write-fn-map {'transact! writer/suspendable-transact}}
             :schema-flexibility :read :keep-history? true}
        calls (atom [])]
    (<! (d/create-database cfg))
    (let [conn (<! (d/connect cfg {:sync? false}))]
      (try
        (txp/register-tx-pred!
         id (txp/delta-predicate
             (fn [report]
               (is (not (contains? report :db-before)))
               (is (not (contains? report :db-after)))
               (swap! calls conj (:datahike/tx-ops report))
               (when (some #(= 999 (:v %)) (:tx-data report))
                 (throw (ex-info "denied" {:error ::denied}))))))
        (let [first-write (d/transact! conn [[:db/add 1 :score 3]])
              denied (d/transact! conn [[:db/add 1 :score 999]])
              next-write (d/transact! conn [[:db.fn/cas 1 :score 3 4]])
              a (<! first-write)
              b (<! denied)
              c (<! next-write)]
          (is (= ::denied (:error (ex-data b))))
          (is (nil? (:datahike/tx-ops c)))
          (is (= [#{:db/add} #{:db/add} #{:db/add :db.fn/cas}] @calls))
          (is (= (inc (:tx (first (:tx-data a)))) (:tx (first (:tx-data c)))))
          (is (= 4 (d/q '[:find ?v . :where [1 :score ?v]] (:db-after c)))))
        (finally
          (txp/unregister-tx-pred! id)
          (d/release conn true)
          (<! (d/delete-database cfg)))))))

(deftest-async asynchronous-head-dependencies
  (let [requests (atom [])
        key (random-uuid)
        cid (random-uuid)
        store (reify kp/PLockFreeStore
                (-lock-free? [_] true)
                kp/PEDNKeyValueStore
                (-get-in [_ [k] missing opts]
                  (swap! requests conj [k (:sync? opts)])
                  (when (:sync? opts) (throw (js/Error. "sync head read")))
                  (a/go (if (= k :foreign) {:meta {:datahike/commit-id cid}} missing))))]
    (is (= #{cid} (<! (w/resolve-parents store [:foreign :local] {:local cid}))))
    (is (= :parent-does-not-exist-in-store
           (-> (<! (w/resolve-parents store [:missing] {})) ex-data :type)))
    (is (= :schema-meta-missing
           (-> (<! (w/load-stored-db {:schema-meta-key key} store false)) ex-data :type)))
    (is (= [[:foreign false] [:missing false] [key false]] @requests))))

(deftest-async resident-only-operations-are-refused-even-when-warm
  (let [src (fixture true)
        req (request [[:db/add 17 :score 42]])]
    (doseq [[db args expected]
            [[(assoc-in src [:config :online-gc :enabled?] true) req :online-gc]
             [(assoc src :secondary-index-keys {:missing {}}) req :secondary-index]
             [src (request [(dd/datom 17 :db.entity/preds 'example/check (inc (:max-tx src)) true)]) :entity-spec]
             [src (request [[:db.ensure/preds 17 :constraint ['example/check]]]) :db.ensure/preds]
             [src (request [{:db/ident :guard :db.entity/preds ['example/check]}]) :entity-spec]
             [src (request [[:db/add 17 :db.secondary/only true]]) :secondary-index]]]
      (let [result (<! (cold/run (w/transact-async db args)))]
        (is (= :transact/unsupported-async (:error (ex-data (:error result)))))
        (is (= expected (:operation (ex-data (:error result)))))))
    (let [stamp (js/Date. 2000000000000)
          run (binding [dbtx/next-tx-instant (constantly stamp)]
                (cold/run (w/transact-async src (dissoc req :tx-meta))))]
      (is (= stamp (get-in (<! run) [:value :tx-meta :db/txInstant]))))))

(defn- attribute [ident & [extra]]
  (merge {:db/ident ident :db/valueType :db.type/long
          :db/cardinality :db.cardinality/one} extra))

(defn- schema-fixture [refs? history?]
  (-> (db/empty-db nil {:attribute-refs? refs? :keep-history? history?
                        :schema-flexibility :write :search-cache-size 0}
                   {:datahike/branching-factor 8})
      (d/db-with [(attribute :amount)
                  (attribute :indexed {:db/index true})
                  (attribute :tag {:db/cardinality :db.cardinality/many})
                  (attribute :duplicate)
                  (attribute :past)])
      (d/db-with (mapv (fn [n]
                         {:db/id (+ 10000 n) :amount n :indexed n :duplicate (mod n 23)
                          :tag (if (= 23 n) [n 99] [n])})
                       (range 1 25)))
      (d/db-with [[:db/add 10001 :amount 31] [:db/add 10002 :past 41]])
      (d/db-with [[:db/retract 10002 :past 41]])))

(defn- schema-cases [id enable refs? history?]
  [[nil [(attribute :fresh {:db/unique :db.unique/identity})
         {:db/id 10099 :fresh 50}]]
   [nil [(attribute :late) {:db/id 10099 :late 1}
         [:db/add :late :db/index true]]]
   [nil [enable]]
   [nil [[:db/retract (id :indexed) :db/index true]]]
   [nil [[:db/add (id :amount) :db/unique :db.unique/value]]]
   [nil [[:db/add (id :indexed) :db/noHistory true]]]
   [nil [[:db/retract 10023 :tag 99]
         [:db/add (id :tag) :db/cardinality :db.cardinality/one]]]
   [:transact/schema [[:db/add (id :tag) :db/cardinality :db.cardinality/one]]]
   [:transact/schema [[:db/add (id :duplicate) :db/unique :db.unique/value]]]
   [(when-not refs? :transact/schema) [[:db/add (id :amount) :db/ident :renamed]]]
   [(when history? :transact/schema) [[:db/retractEntity (id :past)]]]
   [:transact/schema [[:db/retractEntity (id :amount)]]]])

(defn- compare-transaction [src snapshot args expected-error]
  (a/go
    (try
      (let [history? (dbi/-keep-history? src)
            expected (try (w/transact! src args) (catch :default e e))
            {:keys [db reads]} (cold/restore-db snapshot)
            {:keys [value error]} (<! (cold/run (w/transact-async db args)))]
        (is (seq @reads))
        (is (= expected-error (:error (ex-data expected))) (str (ex-data expected)))
        (if expected-error
          (do
            (is (nil? value))
            (is (= expected-error (:error (ex-data error))) (str error))
            (is (= (select-keys (ex-data expected) [:attribute :entity-id :value :tx-eid :db.valid/from :db.valid/to])
                   (select-keys (ex-data error) [:attribute :entity-id :value :tx-eid :db.valid/from :db.valid/to])))
            (<! (compare-indexes src db history?)))
          (do
            (is (nil? error) (str error))
            (is (some? value))
            (is (map? expected))
            (when (and value (map? expected))
              (is (= (header expected) (header value)))
              (doseq [k [:schema :rschema :ident-ref-map :ref-ident-map]]
                (is (= (get (:db-after expected) k) (get (:db-after value) k)) (name k)))
              (<! (compare-indexes (:db-after expected) (:db-after value) history?))))))
      (catch :default e (is false (str "Transaction comparison failed " e))))))

(deftest-async cold-upsert-retries
  (let [src (fixture true)
        snapshot (cold/snapshot-db! src)]
    ;; Re-run the map and vector upsert cases with an async-only reader.
    ;; A failed retry must not leak the speculative score into any index.
    (doseq [ops [[{:db/id -1 :score 35} {:db/id -1 :code "key-17" :score 36}]
                 [[:db/add -1 :score 35] [:db/add -1 :code "key-17"]]]]
      (<! (compare-transaction src snapshot (request ops) nil)))
    (doseq [ops [[{:db/id -1 :code "key-17"} {:db/id -1 :code "key-99"}]
                 [[:db/add -1 :score 35] [:db/add -1 :code "key-17"] [:db/add -1 :code "key-99"]]]]
      (<! (compare-transaction src snapshot (request ops) :transact/upsert)))))

(deftest-async cold-schema-transitions
  (doseq [refs? [false true] history? [false true]]
    (let [src (schema-fixture refs? history?)
          snapshot (cold/snapshot-db! src)
          id #(get (:ident-ref-map src) %)
          enable [:db/add (id :amount) :db/index true]]
      (<! (compare-indexes src (:db (cold/restore-db snapshot)) history?))
      (doseq [[expected-error ops] (schema-cases id enable refs? history?)]
        (testing (pr-str [refs? history? ops])
          (<! (compare-transaction src snapshot
                                   (assoc (request ops) :tx-options {:allow-index-backfill? true})
                                   expected-error))))
      (let [{:keys [db]} (cold/restore-db snapshot)
            result (<! (cold/run (w/transact-async db (request [enable]))))]
        (is (= :transact/schema (:error (ex-data (:error result)))))))))

(deftest-async schema-backfill-read-failure
  (let [src (schema-fixture false true)
        snapshot (cold/snapshot-db! src)
        args (assoc (request [[:db/add :amount :db/index true]])
                    :tx-options {:allow-index-backfill? true})
        control (cold/restore-db snapshot)
        result (<! (cold/run (w/transact-async (:db control) args)))
        ;; The final history page is needed after current rows were indexed.
        target (last (filter #(= :temporal-aevt (first %)) @(:reads control)))
        failed? (atom false)
        {:keys [db]} (cold/restore-db snapshot
                                      (fn [request node]
                                        (a/go
                                          (if (and (= target request) (compare-and-set! failed? false true))
                                            (ex-info "Injected history page failure" {:error ::history-page})
                                            node))))
        failure (<! (cold/run (w/transact-async db args)))]
    (is (some? (:value result)))
    (is (some? target))
    (is @failed?)
    (is (= ::history-page (:error (ex-data (:error failure)))))
    (is (nil? (:value failure)))
    (<! (compare-indexes src db true))
    (let [retry (<! (cold/run (w/transact-async db args)))]
      (is (nil? (:error retry)) (str (:error retry)))
      (is (= (header (:value result)) (header (:value retry))))
      (<! (compare-indexes (:db-after (w/transact! src args)) (:db-after (:value retry)) true)))))

(deftest-async cold-valid-time
  (doseq [refs? [false true]]
    (let [from (js/Date. 1000)
          to (js/Date. 2000)
          later (js/Date. 3000)
          src (-> (db/empty-db nil {:attribute-refs? refs? :keep-history? true
                                    :schema-flexibility :write :search-cache-size 0})
                  (d/db-with [(attribute :amount)])
                  (d/db-with {:tx-data [[:db/add 10001 :amount 1]] :tx-meta {:db.valid/from from :db.valid/to to}}))
          tx (:max-tx src)
          snapshot (cold/snapshot-db! src)]
      (doseq [[expected-error args]
              [[nil (assoc-in (request [[:db/add 10001 :amount 2]]) [:tx-meta :db.valid/from] to)]
               [nil (request [[:db/add tx :db.valid/to later]])]
               [nil (request [[:db/add tx :db.valid/from to] [:db/add tx :db.valid/to later]])]
               [:transact/invalid-valid-times-cross-tx (request [[:db/add tx :db.valid/to from]])]
               [:transact/invalid-valid-times-cross-tx (request [[:db/add tx :db.valid/from later]])]
               [:transact/invalid-valid-times (update (request []) :tx-meta assoc :db.valid/from to :db.valid/to from)]]]
        (testing (str refs? " " (:tx-data args))
          (<! (compare-transaction src snapshot args expected-error)))))))

(defn- tuple-fixture [refs?]
  (-> (db/empty-db nil {:attribute-refs? refs? :keep-history? true
                        :schema-flexibility :write :search-cache-size 0})
      (d/db-with [(attribute :code {:db/unique :db.unique/identity})
                  (attribute :owner {:db/valueType :db.type/ref})
                  (attribute :amount)
                  (attribute :point {:db/valueType :db.type/tuple
                                     :db/tupleTypes [:db.type/long :db.type/keyword]})
                  (attribute :pair {:db/valueType :db.type/tuple
                                    :db/tupleAttrs [:owner :amount]
                                    :db/unique :db.unique/identity})])
      (d/db-with [{:db/id 10001 :code 1}
                  {:db/id 10002 :owner 10001 :amount 10}
                  {:db/id 10003 :owner 10001 :amount 20}])))

(deftest-async cold-tuples
  (doseq [refs? [false true]]
    (let [src (tuple-fixture refs?)
          snapshot (cold/snapshot-db! src)]
      (is (= [10001 10] (:v (first (dbi/datoms src :eavt [10002 :pair])))))
      (doseq [[expected-error ops]
              [[nil [{:owner [:code 1] :amount 10 :point [4 :east]}]]
               [nil [[:db/add 10002 :amount 11]]]
               [nil [[:db/retract 10002 :amount 10] [:db/retract 10002 :owner 10001]]]
               [nil [[:db/add 10002 :point [10 :west]]]]
               [:transact/upsert [{:db/id 10003 :owner [:code 1] :amount 10}]]
               [:transact/unique [[:db/add 10003 :amount 10]]]
               [:transact/syntax [[:db/add 10002 :point [1 2]]]]]]
        (testing (pr-str [refs? ops])
          (<! (compare-transaction src snapshot (request ops) expected-error)))))))

(deftest-async cold-first-composite
  (doseq [refs? [false true]]
    (let [src (schema-fixture refs? true)
          snapshot (cold/snapshot-db! src)
          args (request [(attribute :pair {:db/valueType :db.type/tuple
                                           :db/tupleAttrs [:amount :indexed]
                                           :db/unique :db.unique/identity})
                         {:db/id 10100 :amount 33 :indexed 33}
                         [:db/add [:pair [33 33]] :amount 34]])]
      (<! (compare-transaction src snapshot args nil)))))

(defn- purge-fixture [refs?]
  (-> (db/empty-db nil {:attribute-refs? refs? :keep-history? true
                        :schema-flexibility :write :search-cache-size 0}
                   {:datahike/branching-factor 8})
      (d/db-with [(attribute :key {:db/unique :db.unique/identity})
                  (attribute :amount {:db/index true})
                  (attribute :parent {:db/valueType :db.type/ref})
                  (attribute :child {:db/valueType :db.type/ref :db/isComponent true})])
      (d/db-with [{:db/id 10001 :key 1 :amount 10 :child 10002}
                  {:db/id 10002 :key 2 :amount 20}
                  {:db/id 10003 :key 3 :parent 10002}
                  {:db/id 10004 :key 4 :parent 10002}])
      (d/db-with [[:db/add 10001 :amount 11] [:db/add 10003 :parent 10001]
                  [:db/retract 10001 :child 10002]])
      (d/db-with [[:db/add 10001 :amount 10] [:db/add 10001 :child 10002]])))

(deftest-async cold-purge
  (doseq [refs? [false true]]
    (let [src (purge-fixture refs?)
          snapshot (cold/snapshot-db! src)]
      (doseq [[expected-error op]
              [[nil [:db/purge [:key 1] :amount 11]]
               [nil [:db/purge 10001 :amount 10]]
               [nil [:db/purge 10003 :parent [:key 2]]]
               [nil [:db.purge/attribute 10001 :amount]]
               [nil [:db.purge/attribute 10001 :child]]
               [nil [:db.purge/entity 10002]]
               [nil [:db.purge/entity 10001]]
               [nil [:db.history.purge/before (js/Date. 0)]]
               [nil [:db.history.purge/before (js/Date. 1999999999999)]]
               [:transact/purge [:db.purge/entity [:key 99]]]]]
        (testing (pr-str [refs? op])
          (<! (compare-transaction src snapshot (request [op]) expected-error)))))))

(deftest-async cold-purge-tuple-sources
  (doseq [refs? [false true]]
    (let [src (tuple-fixture refs?)
          snapshot (cold/snapshot-db! src)]
      (<! (compare-transaction src snapshot (request [[:db.purge/entity 10002]]) nil))
      (doseq [op [[:db/purge 10002 :amount 10]
                  [:db.purge/attribute 10002 :owner]
                  ;; Incoming reference is a source on a surviving entity.
                  [:db.purge/entity 10001]]]
        (<! (compare-transaction src snapshot (request [op]) nil))))))

(deftest-async cold-required-attributes
  (doseq [refs? [false true]]
    (let [base (schema-fixture refs? true)
          spec {:db/ident :required :db.entity/attrs [:amount :past]}
          ;; Each snapshot owns its nodes. Storing one stamps addresses in place.
          src (d/db-with (schema-fixture refs? true) [spec])
          verify {:db/id 10002 :db/ensure :required}
          snapshot (cold/snapshot-db! src)]
      (<! (compare-transaction base (cold/snapshot-db! base) (request [spec]) nil))
      (doseq [[error ops] [[:transact/ensure [verify]]
                           [nil [verify [:db/add 10002 :past 17]]]
                           [:transact/ensure [verify [:db/add 10002 :past 17] [:db/retract 10002 :past 17]]]
                           [:transact/ensure [verify [:db/add 10002 :past 17] [:db/retractEntity 10002]]]]]
        (<! (compare-transaction src snapshot (request ops) error))))))

(deftest-async cold-datom-input
  (let [src (fixture true)
        snapshot (cold/snapshot-db! src)
        tx (inc (:max-tx src))]
    (doseq [added? [false true]]
      (<! (compare-transaction src snapshot
                               (request [(dd/datom 17 :tag (if added? 99 17) tx added?)]) nil)))))

(deftest-async cold-reference-identities-and-entity-checks
  (doseq [refs? [false true]]
    (let [src (-> (schema-fixture refs? true)
                  (d/db-with [(attribute :uid {:db/unique :db.unique/identity})
                              (attribute :target {:db/valueType :db.type/ref :db/unique :db.unique/identity})
                              (attribute :flag {:db/valueType :db.type/boolean :db/unique :db.unique/identity})])
                  (d/db-with [{:db/id 10003 :uid 3}
                              {:db/id 10001 :target 10003 :flag false}]))
          snapshot (cold/snapshot-db! src)]
      (doseq [ops [[{:flag false :amount 77}]
                   [{:target [:uid 3] :amount 77}]
                   [[:db/add -1 :target [:uid 3]] [:db/add -1 :amount 77]]
                   [[:db.ensure/attrs [:target [:uid 3]] :required [:amount :flag]]
                    [:db/add 10001 :amount 77]]]]
        (let [args (request ops)]
          (is (some #(and (= 10001 (:e %)) (= 77 (:v %))) (:tx-data (w/transact! src args))))
          (<! (compare-transaction src snapshot args nil)))))))

(defrecord LocalIndex [events]
  sec/ISecondaryIndex
  (-search [_ _ _] nil)
  (-estimate [_ _] 0)
  (-can-order? [_ _ _] false)
  (-slice-ordered [_ _ _ _ _ _] nil)
  (-indexed-attrs [_] #{:amount})
  (-transact [this report]
    (update this :events conj [(:added? report) (get-in report [:datom :v])])))

(deftest-async local-secondary-index
  (let [src (schema-fixture false true)
        decl {:db/ident :idx/local :db.secondary/type ::local :db.secondary/attrs [:amount]
              :db.secondary/config {} :db.secondary/status :ready}
        snapshot (cold/snapshot-db! src)
        {:keys [db]} (cold/restore-db snapshot)
        {:keys [error value]} (<! (cold/run (w/transact-async db (request [decl]))))]
    (is (some? value) (str error))
    (when value
      (doseq [[basis ops] [[db [(assoc decl :db.secondary/status :building)]]
                           [(assoc-in (:db-after value) [:schema :idx/local :db.secondary/status] :building)
                            [[:db/add 10081 :amount 3]]]]]
        (let [{:keys [error]} (<! (cold/run (w/transact-async basis (request ops))))]
          (is (= :secondary-index (:operation (ex-data error))) (str error))))
      (let [path [:secondary-indices :idx/local]
            before (assoc-in (:db-after value) path (->LocalIndex []))
            args (request [[:db/add 10081 :amount 3] [:db/retract 10081 :amount 3]])
            {:keys [value error]} (<! (cold/run (w/transact-async before args)))]
        (is (nil? error) (str error))
        (is (= [[true 3] [false 3]] (:events (get-in (:db-after value) path))))
        (is (empty? (:events (get-in before path))))))))
