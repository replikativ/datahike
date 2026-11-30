(ns datahike.test.no-history-test
  "`:db/noHistory` keeps no past values. A cardinality-one value written while
   its attribute still kept history has its assertion in the temporal index. When
   the attribute then turned `:db/noHistory` and the value was overwritten or
   retracted, no retraction was written and the assertion stayed: history held
   the old value as asserted and never retracted, so `d/history`, a history export
   and the index-build import took it for current."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]))

(defn- fresh []
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :keep-history? true :schema-flexibility :write}]
    (d/create-database cfg)
    (d/connect cfg)))

(defn- teardown [conn]
  (let [cfg (:config @conn)] (d/release conn) (d/delete-database cfg)))

(defn- secrets
  "[value added?] of every `:secret` datom in `db`."
  [db]
  (set (d/q '[:find ?v ?op :where [_ :secret ?v _ ?op]] db)))

(defn- setup! [conn card]
  (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                    {:db/ident :secret :db/valueType :db.type/string :db/index true
                     :db/cardinality card}])
  (d/transact conn [{:k "a" :secret "s1"}])
  (d/transact conn [{:db/id [:db/ident :secret] :db/noHistory true}]))

(deftest an-overwritten-value-leaves-history
  (let [conn (fresh)]
    (try
      (setup! conn :db.cardinality/one)
      (d/transact conn [{:k "a" :secret "s2"}])
      (is (= #{["s2" true]} (secrets (d/history @conn))))
      (is (= #{["s2" true]} (secrets @conn)))
      (is (empty? (d/datoms (d/history @conn) :avet :secret "s1")))
      (finally (teardown conn)))))

(deftest a-retracted-value-leaves-history
  (doseq [card [:db.cardinality/one :db.cardinality/many]]
    (testing (str card)
      (let [conn (fresh)]
        (try
          (setup! conn card)
          (d/transact conn [[:db/retract [:k "a"] :secret "s1"]])
          (is (empty? (secrets (d/history @conn))))
          (is (empty? (secrets @conn)))
          (finally (teardown conn)))))))

(deftest values-written-with-history-on-keep-their-history
  (testing "without :db/noHistory nothing changes: the superseded value stays
            in history with its retraction"
    (let [conn (fresh)]
      (try
        (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :secret :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
        (d/transact conn [{:k "a" :secret "s1"}])
        (d/transact conn [{:k "a" :secret "s2"}])
        (is (= #{["s1" true] ["s1" false] ["s2" true]} (secrets (d/history @conn))))
        (finally (teardown conn))))))
