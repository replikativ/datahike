(ns datahike.test.entity-ids-test
  "No id is given out twice, and every id comes from the partition of what it
   names."
  (:require #?(:cljs [cljs.test :as t :refer-macros [is deftest testing]]
               :clj [clojure.test :as t :refer [is deftest testing]])
            [datahike.api :as d]
            [datahike.constants :as c]
            [datahike.db :as db]
            [datahike.db.ids :as ids]))

(def ^:private schema
  {:k {:db/unique :db.unique/identity}
   :r {:db/valueType :db.type/ref}})

(defn- error-of [f]
  (try (f) nil (catch #?(:clj Exception :cljs :default) e (:error (ex-data e)))))

(deftest a-restarted-transaction-gives-no-id-twice
  ;; "again" turns out to be an entity that exists after "v" and the map got
  ;; their ids, so the transaction starts over and keeps the id of "v"
  (let [base (d/db-with (db/empty-db schema) [{:k "old"}])
        old (:db/id (d/entity base [:k "old"]))
        ops [[:db/add old :r "v"]
             {:x 1}
             [:db/add "again" :x 2]
             [:db/add "again" :k "old"]
             [:db/add "v" :x 3]]
        {db :db-after :keys [tempids]} (d/with base ops)]
    (is (= old (get tempids "again")))
    (is (= {1 1, 2 1, 3 1} (frequencies (map :v (filter #(= :x (:a %)) (d/datoms db :eavt))))))
    (is (= 3 (count (into #{} (keep #(when (= :x (:a %)) (:e %))) (d/datoms db :eavt)))))
    (testing "nor in later transactions"
      (let [taken (into #{} (map :e) (d/datoms db :eavt))
            e (get (:tempids (d/with db [[:db/add "next" :x 4]])) "next")]
        (is (not (contains? taken e)))))))

(deftest a-recorded-transaction-id-stays-taken
  (let [base (db/empty-db schema)
        tx (ids/t->tx 7)
        db (d/db-with base [[:db/add c/user0 :x 1 tx]])]
    (is (= [tx] (map :tx (filter #(= :x (:a %)) (d/datoms db :eavt)))))
    (is (< tx (:max-tx (d/db-with db [{:x 2}]))))))

(deftest schema-from-any-form-of-transaction-data-gets-a-schema-id
  (let [ops [[:db/add "s" :db/ident :s]
             [:db/add "s" :db/valueType :db.type/string]
             [:db/add "s" :db/cardinality :db.cardinality/one]]
        id-of (fn [tx]
                (:e (first (filter #(= :s (:v %))
                                   (d/datoms (d/db-with (db/empty-db nil {:schema-flexibility :write}) tx) :eavt)))))]
    (doseq [[form tx] {"vectors" ops
                       "lists" (map #(apply list %) ops)
                       "a transaction function" [[:db.fn/call (fn [_] ops)]]}]
      (testing form
        (is (= c/first-schema-id (id-of tx)))))))

(deftest the-range-can-run-out
  (let [db (d/db-with (db/empty-db schema) [[:db/add c/usermax :x 1]])]
    (is (= :entity-id/exhausted (error-of #(d/db-with db [{:x 2}]))))))
