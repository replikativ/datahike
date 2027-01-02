(ns datahike.test.tx-callback-test
  "Public writer contracts also exercised against the pre-port release."
  (:require [cljs.test :refer [is]]
            [clojure.core.async :refer [<!]]
            [datahike.api :as d]
            [datahike.constants :as c]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.tx-preds :as txp]
            [datahike.test.tx-fn-test :as tx-example]
            [datahike.test.cold-index :as cold]
            [datahike.db :as db]
            [datahike.writing :as w]
            [is.simm.partial-cps.async :as pa :include-macros true]
            [datahike.writer :as writer]))

(defn- config []
  {:store {:backend :memory :id (random-uuid)}
   :writer {:backend :self :writer-ownership :exclusive}
   :schema-flexibility :read :keep-history? true})

(defn- amount [db e]
  (:amount (d/pull db [:amount] e)))

(deftest-async resident-callbacks
  (let [cfg (config)
        id (get-in cfg [:store :id])
        seen (atom [])
        add (fn [db e n] [[:db/add e :amount (+ n (amount db e))]])
        nested (fn [_ ids] [[:db.fn/call add (get ids "new") 2]])]
    (<! (d/create-database cfg))
    (let [conn (d/connect cfg)]
      (try
        (let [r (<! (d/transact! conn [{:db/id "new" :amount 1}
                                       [:db.fn/call-with-tempids nested]]))
              e (get-in r [:tempids "new"])]
          (is (some? e) (str r))
          (when e
            (is (= 3 (amount @conn e)))
            (txp/register-tx-pred! id (fn [{:keys [db-before db-after]}]
                                        (swap! seen conj [(amount db-before e) (amount db-after e)])
                                        (when (> (amount db-after e) 5)
                                          (throw (ex-info "limit" {:error ::limit})))))
            (let [rejected (<! (d/transact! conn [[:db.fn/call add e 4]]))
                  accepted (<! (d/transact! conn [[:db.fn/call add e 1]]))]
              (is (= ::limit (:error (ex-data rejected))))
              (is (some? (:db-after accepted)))
              (is (= [[3 7] [3 4]] @seen))
              (is (= 4 (amount @conn e))))))
        (finally
          (txp/unregister-tx-pred! id)
          (d/release conn true)
          (<! (d/delete-database cfg)))))))

(deftest-async prepared-on-writer-basis
  (let [cfg (config)]
    (<! (d/create-database cfg))
    (let [conn (d/connect cfg)]
      (try
        (<! (d/transact! conn [[:db/add 17592186050101 :amount 4]]))
        (let [r (<! (d/transact! conn (writer/prepare-tx-data
                                       (fn [db] [[:db/add 17592186050101 :amount (inc (amount db 17592186050101))]]))))]
          (is (some? (:db-after r)) (str r))
          (is (= 5 (amount @conn 17592186050101))))
        (finally
          (d/release conn true)
          (<! (d/delete-database cfg)))))))

(deftest-async suspended-expansion-resumes-once
  (let [src (d/db-with (db/empty-db nil {:search-cache-size 0} {:datahike/branching-factor 8})
                       (mapv (fn [i] {:db/id (+ c/user0 i) :score i}) (range 1 129)))
        snapshot (cold/snapshot-db! src)
        {:keys [db reads]} (cold/restore-db snapshot)
        calls (atom 0)
        callback (d/async-tx-fn
                  (fn [db e]
                    (pa/async
                     (swap! calls inc)
                     (let [n (pa/await (d/q {:query '[:find ?n . :in $ ?e :where [?e :score ?n]]
                                             :args [db e] :sync? false}))]
                       [[:db.fn/call tx-example/increment-by e n]]))))
        req {:tx-data [[:db.fn/call callback (+ c/user0 88)]]}
        {:keys [value error]} (<! (cold/run (w/transact-async db req)))]
    (is (nil? error) (str error))
    (is (= 1 @calls))
    (is (seq @reads))
    (is (= 176 (:v (last (:tx-data value)))))
    (is (= :transact/async-callback
           (try (d/db-with src (:tx-data req)) nil (catch js/Error e (:error (ex-data e))))))
    (let [synchronous (fn [tx-db] (swap! calls inc) (d/pull tx-db [:score] (+ c/user0 77)) [])
          r (<! (cold/run (w/transact-async (:db (cold/restore-db snapshot))
                                            {:tx-data [[:db.fn/call synchronous]]})))]
      (is (some? (:error r)))
      (is (nil? (:value r)))
      (is (= 2 @calls)))))

(deftest-async async-veto-precedes-publication
  (let [cfg (assoc-in (config) [:writer :write-fn-map 'transact!] writer/suspendable-transact)
        id (get-in cfg [:store :id])
        checks (atom [])]
    (<! (d/create-database cfg))
    (let [conn (d/connect cfg)]
      (try
        (<! (d/transact! conn [[:db/add 17592186050101 :amount 1]]))
        (txp/register-tx-pred!
         id (d/async-tx-fn
             (fn [{:keys [db-after]}]
               (pa/async
                (let [m (pa/await (d/pull db-after {:selector [:amount] :eid 17592186050101 :sync? false}))]
                  (swap! checks conj (:amount m))
                  (when (> (:amount m) 10) (throw (ex-info "rejected" {:error ::denied}))))))))
        (let [first-write (d/transact! conn [[:db/add 17592186050101 :amount 11]])
              next-write (d/transact! conn [[:db/cas 17592186050101 :amount 1 3]])]
          (is (= ::denied (:error (ex-data (<! first-write)))))
          (is (some? (:db-after (<! next-write))))
          (is (= [11 3] @checks)))
        (doseq [f [(fn [_] (js/Promise.reject "veto"))
                   (fn [_] #js {:then (fn [_ reject] (reject "veto"))})]]
          (txp/register-tx-pred! id f)
          (is (= :transact/unawaited-result
                 (:error (ex-data (<! (d/transact! conn [[:db/add 17592186050101 :amount 2]])))))))
        (is (= 3 (amount @conn 17592186050101)))
        (finally
          (txp/unregister-tx-pred! id)
          (d/release conn true)
          (<! (d/delete-database cfg)))))))

(deftest-async installed-function-and-invalid-callbacks
  (let [db (d/db-with (db/empty-db {:db/ident {:db/unique :db.unique/identity}})
                      [{:db/id 17592186050100 :db/ident :app/inc :db/fn tx-example/increment-by}
                       {:db/id 17592186050101 :score 1}])
        {:keys [value error]} (<! (cold/run (w/transact-async db {:tx-data [[:app/inc 17592186050101 7]]})))]
    (is (some? value) (str error))
    (when value (is (= 8 (:score (d/pull (:db-after value) [:score] 17592186050101)))))
    (doseq [f [(fn [_] (throw "foreign"))
               (d/async-tx-fn (fn [_] nil))
               (d/async-tx-fn (fn [_] (fn [_ reject] (reject "foreign"))))
               (fn [_] (pa/async []))]]
      (let [{:keys [value error]} (<! (cold/run (w/transact-async db {:tx-data [[:db.fn/call f]]})))]
        (is (nil? value))
        (is (instance? js/Error error))))
    (let [calls (atom 0)
          count-call (fn [_] (swap! calls inc) [])
          late (atom nil)
          twice (d/async-tx-fn (fn [_] (fn [resolve _]
                                         (reset! late resolve)
                                         (resolve [])
                                         (resolve []))))
          args {:tx-data [[:db.fn/call twice] [:db.fn/call count-call]]}
          {:keys [error]} (<! (cold/run (w/transact-async db args)))]
      (is (nil? error))
      (pa/invoke-continuation @late [])
      (is (= 1 @calls)))))

(deftest-async fast-forward-awaits-veto-and-orders-the-next-write
  (doseq [ownership [:shared :exclusive]]
    (let [cfg (assoc-in (config) [:writer :writer-ownership] ownership)
          id (get-in cfg [:store :id])]
      (<! (d/create-database cfg))
      (let [conn (d/connect cfg)
            initial (d/commit-id @conn)]
        (try
          (<! (d/branch! conn :main :feature))
          (let [feature (d/connect (assoc cfg :branch :feature))
                target (try
                         (d/commit-id (:db-after (<! (d/transact! feature [[:db/add 17592186050101 :amount 1]]))))
                         (finally (d/release feature)))]
            (txp/register-tx-pred!
             id (d/async-tx-fn
                 (fn [{:keys [datahike/tx-ops]}]
                   (fn [_ reject]
                     (js/setTimeout #(reject (ex-info "denied" {:ops tx-ops})) 0)))))
            (is (= #{:db/fast-forward} (:ops (ex-data (<! (d/fast-forward! conn target))))))
            (is (= initial (d/commit-id @conn)))
            (txp/unregister-tx-pred! id)
            ;; Both operations must survive release. CAS needs the target's value.
            (let [move (d/fast-forward! conn target)
                  change (d/transact! conn [[:db/cas 17592186050101 :amount 1 2]])
                  closed (d/release conn {:sync? false})]
              (is (true? (<! closed)))
              (is (= target (d/commit-id (:db-after (<! move)))))
              (is (= 2 (amount (:db-after (<! change)) 17592186050101)))
              (let [reader (d/connect cfg)]
                (try
                  (is (= #{target} (d/parent-commit-ids @reader)))
                  (is (= 2 (amount @reader 17592186050101)))
                  (finally (d/release reader))))))
          (finally
            (txp/unregister-tx-pred! id)
            (d/release conn)
            (<! (d/delete-database cfg))))))))
