(ns datahike.test.async-query-test
  (:require [cljs.test :refer [is testing] :include-macros true]
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.query :as q]
            [datahike.query.resource :as resource]
            [datahike.query.resolve :as qr]
            [is.simm.partial-cps.async :refer [await] :refer-macros [async]]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.test.cold-index :as cold]))

(defn- fixture []
  (d/db-with (db/empty-db {} {:keep-history? true} {:datahike/branching-factor 8})
             (mapv (fn [i] {:db/id i :name (str "name-" i) :enabled (odd? i)})
                   (range 1 130))))

(def names-query '[:find ?e :where [?e :name _]])

(deftest-async cold-snapshot-controls
  (let [db (fixture)
        snapshot (cold/snapshot-db! db)
        left (cold/restore-db snapshot)
        right (cold/restore-db snapshot)]
    (is (every? (:roots snapshot) [:eavt :aevt]))
    (is (= 129 (count (d/q names-query db))))
    (is (not= (db/snapshot-id (:db left)) (db/snapshot-id (:db right))))
    (doseq [reader [left right]]
      (is (empty? @(:reads reader)))
      (is (= :storage/sync-read-unavailable
             (try (binding [q/*query-result-cache?* false]
                    (d/q names-query (:db reader)))
                  nil
                  (catch :default e (:error (ex-data e)))))))))

(deftest-async single-scan
  (let [db (fixture)
        snapshot (cold/snapshot-db! db)]
    (doseq [query [names-query
                   '[:find ?e ?v :where [?e :enabled ?v]]
                   '[:find ?e :where [?e :enabled false]]
                   '[:find ?e :where [?e :missing _]]
                   '[:find ?e :where [?e :name "nobody"]]
                   '[:find (count ?e) . :where [?e :name _]]]]
      (testing (pr-str query)
        (let [reader (cold/restore-db snapshot)
              run #(d/q {:query query :args [%] :sync? false})
              expected (d/q query db)]
          (is (= {:value expected :inline? true} (<! (cold/run (run db)))))
          (is (= {:value expected :inline? false} (<! (cold/run (run (:db reader))))))
          (is (seq @(:reads reader))))))))

(defn- names-expr [reader & [opts]]
  (d/q (merge {:query names-query :args [(:db reader)] :sync? false} opts)))

(deftest-async query-envelope-and-demand
  (let [db (fixture)
        snapshot (cold/snapshot-db! db)
        all (cold/restore-db snapshot)
        one (cold/restore-db snapshot)
        none (cold/restore-db snapshot)
        expected (d/q names-query db)]
    (is (= expected (d/q {:query names-query :args [db] :sync? true})))
    (is (= {:sync? false} (d/q '[:find ?m . :in ?m] {:sync? false})))
    (is (= expected (:value (<! (cold/run (names-expr all))))))
    (is (= #{:aevt} (set (map first @(:reads all)))))
    (is (= {:value #{} :inline? true} (<! (cold/run (names-expr none {:limit 0})))))
    (is (empty? @(:reads none)))
    (let [result (:value (<! (cold/run (names-expr one {:limit 1}))))]
      (is (= 1 (count result)))
      (is (contains? expected (first result))))
    (is (< 0 (count @(:reads one)) (count @(:reads all))))
    (let [opts {:order-by '[?e :desc] :offset 2 :limit 3}]
      (is (= (d/q (assoc opts :query names-query :args [db]))
             (:value (<! (cold/run (names-expr (cold/restore-db snapshot) opts)))))))))

(deftest-async query-failures
  (let [snapshot (cold/snapshot-db! (fixture))
        reads (atom 0)
        failed (cold/restore-db snapshot
                                (fn [_ node]
                                  (let [n (swap! reads inc)]
                                    (a/go (if (= 8 n) (ex-info "late" {:error ::late}) node)))))
        limited (cold/restore-db snapshot)
        cancelled (cold/restore-db snapshot)]
    (is (= ::late (-> (<! (cold/run (names-expr failed))) :error ex-data :error)))
    (is (= 8 @reads))
    (let [out (binding [resource/*max-intermediate-slots* 6]
                (cold/run (names-expr limited)))]
      (is (= {:error :query/intermediate-limit :operator :pattern-scan-output :retained 6}
             (select-keys (ex-data (:error (<! out))) [:error :operator :retained]))))
    (is (true? (-> (<! (cold/run (names-expr cancelled {:cancel (atom true)})))
                   :error ex-data :datahike/canceled)))
    (is (empty? @(:reads cancelled)))))

(deftest-async independent-cancellation
  (let [snapshot (cold/snapshot-db! (fixture))
        cancel (atom false)
        reads (atom 0)
        gate (a/promise-chan)
        parked (a/promise-chan)
        reader (cold/restore-db snapshot
                                (fn [_ node]
                                  (if (= 8 (swap! reads inc))
                                    (a/go (a/>! parked true) (<! gate) node)
                                    (a/go node))))
        first-result (cold/run (names-expr reader {:cancel cancel}))]
    (try
      (is (= true (first (a/alts! [parked first-result]))))
      (reset! cancel true)
      (is (= 129 (count (:value (<! (cold/run (names-expr (cold/restore-db snapshot))))))))
      (is (nil? (a/poll! first-result)))
      (finally (a/close! gate)))
    (is (true? (:datahike/canceled (ex-data (:error (<! first-result))))))
    (is (< @reads 15))))

(deftest-async parked-query-timeout
  (let [gate (a/promise-chan)
        settled (a/chan 4)
        resumed (a/promise-chan)
        reader (cold/restore-db (cold/snapshot-db! (fixture))
                                (fn [_ node]
                                  (a/go (<! gate) (a/>! resumed true) node)))
        expr (names-expr reader {:timeout 80})]
    (expr #(a/put! settled [:value %]) #(a/put! settled [:error (ex-data %)]))
    (let [[kind reason] (first (a/alts! [settled (a/timeout 1500)]))]
      (is (= :error kind))
      (is (= :datahike/query-timeout (:type reason)))
      (is (= 1 (count @(:reads reader)))))
    (a/close! gate)
    (is (= true (first (a/alts! [resumed (a/timeout 500)]))))
    (is (nil? (first (a/alts! [settled (a/timeout 100)]))))
    (is (< (count @(:reads reader)) 10))))

(deftest-async unsupported-inputs-never-broaden-a-scan
  (let [db (fixture)
        reader (cold/restore-db (cold/snapshot-db! db))]
    (doseq [source [db (:db reader)]
            [query & inputs] [['[:find ?n :where [[:code "B"] :name ?n]]]
                              ['[:find ?e :where [?e :friend [:code "B"]]]]
                              ['[:find ?e :where [?e :name ?n :bad/tx]]]
                              ['[:find ?v :in $ ?e :where [?e :name ?v]] [:code "A"]]
                              ['[:find ?n :where [?e :name ?n] [?e :enabled false]]]]]
      (let [expr (d/q {:query query :args (into [source] inputs) :sync? false})]
        (is (= :query/unsupported-async (-> (<! (cold/run expr)) :error ex-data :error)))))
    (is (empty? @(:reads reader)))))

(deftest-async resolver-survives-suspension
  (let [reader (cold/restore-db (cold/snapshot-db! (fixture)))
        expr (d/q {:query '[:find (test-count ?e) . :where [?e :name _]]
                   :args [(:db reader)] :sync? false})
        out (binding [qr/*symbol-resolver* #(when (= 'test-count %) count)]
              (cold/run expr))]
    (is (= {:inline? false :value 129} (<! out)))))

(defn- catch-twice [expr]
  (async
   (loop [n 0]
     (if (= 2 n)
       n
       (let [reason (try (await expr)
                         (catch :default e (:type (ex-data e))))]
         (if (= :datahike/query-timeout reason)
           (recur (inc n))
           reason))))))

(deftest-async caught-timeout-resumes-caller
  (let [gate (a/promise-chan)
        reader (cold/restore-db (cold/snapshot-db! (fixture))
                                (fn [_ node] (a/go (<! gate) node)))
        expr (names-expr reader {:timeout 50})
        caller (catch-twice expr)]
    (is (= {:value 2 :inline? false} (<! (cold/run caller))))
    (a/close! gate)))

(deftest-async long-timeout-does-not-overflow
  (let [reader (cold/restore-db (cold/snapshot-db! (fixture))
                                (fn [_ node] (a/go (<! (a/timeout 3)) node)))]
    (is (= 1 (count (:value (<! (cold/run (names-expr reader {:timeout 2147483648 :limit 1})))))))))
