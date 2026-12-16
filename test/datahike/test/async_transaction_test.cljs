(ns datahike.test.async-transaction-test
  (:require [cljs.test :refer [deftest is testing] :include-macros true]
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.config :as dc]
            [datahike.db :as db]
            [datahike.db.interface :as dbi]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.test.cold-index :as cold]
            [datahike.tx-preds :as txp]
            [datahike.writing :as w]))

(defn- fixture [history?]
  (d/db-with (db/empty-db {:score {:db/index true}
                           :tag {:db/cardinality :db.cardinality/many}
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

(deftest-async cold-transaction-parity
  (doseq [history? [false true]]
    (let [src (fixture history?)
          snapshot (cold/snapshot-db! src)]
      (doseq [ops [[[:db/add 17 :score 300]]
                   [[:db/add 17 :score 300] [:db/add 17 :score 17]]
                   [[:db/add [:code "key-17"] :score 300] [:db.fn/cas 17 :score 300 301]]
                   [[:db/add 17 :score 17] [:db/add 17 :tag 200]]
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
              (doseq [order [:eavt :aevt :avet]
                      view (if history? [identity d/history] [identity])]
                (let [want (dbi/datoms (view (:db-after expected)) order [])
                      actual (<! (cold/run (dbi/datoms (view (:db-after value)) order [] {:sync? false})))]
                  (is (nil? (:error actual)))
                  (is (= (cold/facts want) (cold/facts (:value actual))))))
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

(deftest writer-mode-validation
  (doseq [[cfg expected] [[{:backend :self :async-transactions? :yes} :invalid-writer-config-value]
                          [{:backend :self :async-transactions? true :write-fn-map {'transact! identity}}
                           :conflicting-writer-mode]
                          [{:backend :kabel :async-transactions? true} :self-writer-options-on-remote-writer]]]
    (is (= expected (try (dc/normalize-writer-config cfg) nil
                         (catch :default e (:type (ex-data e))))))))

(deftest-async ordered-writer-and-predicates
  (let [id (random-uuid)
        cfg {:store {:backend :memory :id id}
             :writer {:backend :self :async-transactions? true}
             :schema-flexibility :read :keep-history? true}
        calls (atom [])]
    (<! (d/create-database cfg))
    (let [conn (<! (d/connect cfg {:sync? false}))]
      (try
        (let [other (<! (d/connect (update cfg :writer dissoc :async-transactions?) {:sync? false}))]
          (is (= :conflicting-writer-mode (:type (ex-data other)))))
        (txp/register-tx-pred! id
                               (fn [report]
                                 (swap! calls conj (:datahike/tx-ops report))
                                 (when (some #(= 999 (:v %)) (:tx-data report))
                                   (throw (ex-info "denied" {:error ::denied})))))
        (let [called (atom false)
              denied (<! (d/transact! conn [[:db.fn/call (fn [_] (reset! called true) [])]]))]
          (is (= :transact/unsupported-async (:error (ex-data denied))))
          (is (false? @called)))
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
