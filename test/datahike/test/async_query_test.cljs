(ns datahike.test.async-query-test
  (:require [cljs.test :refer [is testing] :include-macros true]
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.query :as q]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.test.cold-index :as cold]))

(defn- fixture []
  (d/db-with (db/empty-db {} {:keep-history? true
                              :index-config {:datahike/branching-factor 8}})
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
