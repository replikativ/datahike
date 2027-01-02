(ns datahike.test.transaction-rules-test
  "What transaction data cannot say: which transaction it belongs to, and a time
   before the last one."
  (:require #?(:clj [clojure.test :refer [deftest is testing]]
               :cljs [cljs.test :refer-macros [deftest is testing]])
            [datahike.api :as d]
            [datahike.constants :as c]
            [datahike.datom :as dd]
            [datahike.db :as db]))

(def ^:private e1 c/user0)

(defn- error [f]
  (try (f) nil (catch #?(:clj clojure.lang.ExceptionInfo :cljs :default) e (:error (ex-data e)))))

(defn- at [db instant tx-data]
  (d/with db {:tx-data tx-data :tx-meta {:db/txInstant instant}}))

(def ^:private first-time #inst "2100-01-01T00:00:00.000-00:00")
(def ^:private second-time #inst "2100-01-02T00:00:00.000-00:00")

(defn- data [history?]
  (:db-after (at (db/empty-db {:n {:db/valueType :db.type/long}} {:keep-history? history?})
                 first-time [{:db/id e1 :n 1} [:db/add :db/current-tx :who "me"]])))

(defn- instant-of [db tx]
  (:db/txInstant (d/entity db tx)))

(deftest transaction-data-names-no-transaction
  (doseq [history? [true false]
          :let [db (data history?)
                n  (d/entid db :n)]
          tx [(:max-tx db) (inc (:max-tx db)) (dec (:max-tx db))]]
    (is (= :transact/syntax (error #(d/with db [[:db/add e1 :n 2 tx]]))))
    (is (= :transact/syntax (error #(d/with db [[:db/retract e1 :n 1 tx]]))))
    (is (= :transact/syntax (error #(d/with db [[:db.fn/call (fn [_] [[:db/add e1 :n 2 tx]])]]))))
    (is (= :transact/datom (error #(d/with db [(dd/datom e1 n 2 tx true)]))))
    (is (= :transact/datom (error #(d/with db [(dd/datom e1 :n 1 tx false)]))))
    (is (= :transact/datom (error #(d/with db (:tx-data (d/with db [[:db/add e1 :n 2]]))))))))

(deftest times-do-not-go-back
  (let [db  (data true)
        tx  (:max-tx db)
        add [:db/add e1 :n 2]]
    (testing "wherever the time is given"
      (is (= :transact/tx-instant (error #(at db #inst "2099-12-31" [add]))))
      (is (= :transact/tx-instant (error #(d/with db [add [:db/add :db/current-tx :db/txInstant #inst "2099-12-31"]]))))
      (is (= :transact/tx-instant (error #(d/with db [add {:db/id "datomic.tx" :db/txInstant #inst "2099-12-31"}])))))
    (testing "the same time and a later one can be given"
      (doseq [time [first-time second-time]
              {:keys [db-after tx-data]} [(at db time [add])
                                          (d/with db [add [:db/add :db/current-tx :db/txInstant time]])]]
        (is (= time (instant-of db-after (:max-tx db-after))))
        (is (= 1 (count (filter #(= (:max-tx db-after) (:e %)) tx-data))) "one time is recorded")))
    (testing "the report has the time that the transaction data gives"
      (is (= second-time
             (get-in (d/with db [add [:db/add :db/current-tx :db/txInstant second-time]]) [:tx-meta :db/txInstant]))))
    (testing "without a time the next transaction is later than the last one"
      (is (< (inst-ms first-time) (inst-ms (instant-of (d/db-with db [add]) (inc tx))))))
    (testing "the time of another transaction stays"
      (is (= :transact/tx-instant (error #(d/with db [[:db/add tx :db/txInstant second-time]]))))
      (is (= :transact/tx-instant (error #(d/with db [[:db/cas tx :db/txInstant first-time second-time]])))))))

(deftest the-time-of-a-transaction-is-not-taken-back
  (let [db (data true)
        tx (:max-tx db)]
    (doseq [op [[:db/retract tx :db/txInstant first-time]
                [:db/retract tx :db/txInstant]
                [:db.fn/retractAttribute tx :db/txInstant]
                [:db/retractEntity tx]
                [:db/purge tx :db/txInstant first-time]
                [:db.purge/attribute tx :db/txInstant]
                [:db.purge/entity tx]]]
      (is (= :transact/tx-instant (error #(d/with db [op]))) (pr-str op)))))

(deftest only-a-transaction-has-a-time
  (is (= :transact/tx-instant (error #(d/with (data true) [[:db/add e1 :db/txInstant second-time]]))))
  (is (= :transact/tx-instant (error #(d/with (data true) [{:n 3 :db/txInstant second-time}])))))

(deftest an-entity-id-is-a-whole-number
  (let [db     (:db-after (d/with (data true) [{:db/ident :friend :db/valueType :db.type/ref}]))
        n      (d/entid db :n)
        future (+ (:max-tx db) 10)]
    (doseq [id [(+ e1 0.5) (+ future 0.5)]
            op [[:db/add id :n 2] {:db/id id :n 2} [:db/add e1 :friend id] [:db/cas id :n 1 2]
                [:db/retract id :n 1] [:db/retractEntity id] [:db/purge id :n 1] [:db.purge/entity id]]]
      (is (= :entity-id/syntax (error #(d/with db [op]))) (pr-str op)))
    (is (= :entity-id/syntax (error #(d/entity db (+ e1 0.5)))))
    #?(:clj
       (doseq [as [double bigdec bigint]]
         (testing "as in a query, the kind of number does not matter"
           (doseq [op [[:db/add (as e1) :n 2] {:db/id (as e1) :n 2} [:db/cas (as e1) :n 1 2]]]
             (is (= [[e1 n 1 false] [e1 n 2 true]]
                    (->> (:tx-data (d/with db [op])) (filter #(= n (:a %))) (map (juxt :e :a :v :added))))))
           (is (= 1 (:n (d/entity db (as e1))) (:n (d/pull db [:n] (as e1)))))
           (is (= :entity-id/reserved (error #(d/with db [[:db/add (as future) :n 2]])))))))
    (testing "a transaction to come can be named, which takes no ids"
      (doseq [op [[:db/add e1 :friend future] {:db/id future :_friend e1}]
              :let [after (:db-after (d/with db [op]))]]
        (is (= future (:v (first (d/datoms after :eavt e1 :friend)))))
        (is (= (inc (:max-tx after)) (:max-tx (d/db-with after []))))))))

(deftest transactions-that-can-be-described
  (let [db (data true)
        tx (:max-tx db)]
    (is (= "you" (:who (d/entity (d/db-with db [[:db/add tx :who "you"]]) tx))))
    (is (nil? (:who (d/entity (d/db-with db [[:db/retract tx :who "me"]]) tx))))
    (is (= "you" (:who (d/entity (d/db-with db [[:db/add (inc tx) :who "you"]]) (inc tx)))) "this one, by its id")
    (is (= :entity-id/reserved (error #(d/with db [[:db/add (+ 2 tx) :who "you"]]))) "not one to come")
    (is (= :entity-id/reserved (error #(d/with db [{:db/id (+ 2 tx) :who "you"}]))))))
