(ns datahike.test.indexeddb-read-test
  "Real, cold index reads. The basis stays in memory, only the stored nodes
   cross the IndexedDB boundary. This does not require an async transactor."
  (:require [cljs.test :refer-macros [is]]
            [clojure.core.async :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.index.interface :as di]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.test.cold-index :as cold]
            [datahike.test.read-parity :as parity]
            [datahike.writing :as writing]
            [konserve.indexeddb :as idb]))

(deftest-async reopen-indexes
  (let [id (random-uuid)
        name (str "datahike-read-" id)
        attach #(di/add-konserve-handlers {:index :datahike.index/persistent-set
                                           :store {:id id} :store-cache-size 1} %)
        [source t1] (parity/validity)]
    (try
      (let [writer (attach (<! (idb/connect-idb-store name)))
            {:keys [basis roots]}
            (try
              (let [snapshot (cold/snapshot-db! source #(cold/store-root! % (:storage writer)))
                    written (<! (writing/flush-pending-nodes! writer false))]
                (when (instance? js/Error written) (throw written))
                snapshot)
              (finally (<! (.close (:backing writer)))))
            reader (attach (<! (idb/connect-idb-store name)))
            storage (:storage reader)]
        (try
          (let [reopened (db/new-snapshot
                          (reduce-kv (fn [db k root] (assoc db k (cold/restore-root root storage)))
                                     basis roots))
                reads #(get @(:stats storage) :reads)
                _ (is (zero? (reads)))
                result (<! (cold/run (d/q {:query '[:find ?n . :where [1 :name ?n]]
                                           :args [reopened] :sync? false})))
                after-query (reads)]
            (is (= {:value "Alice" :inline? false} result))
            (is (pos? after-query))
            (is (= {:value {:name "Ada"} :inline? false}
                   (<! (cold/run (d/pull (d/valid-at (d/as-of reopened t1) parity/second-instant)
                                         {:selector [:name] :eid [:code "A"] :sync? false})))))
            (is (> (reads) after-query)))
          (finally (<! (.close (:backing reader))))))
      (catch :default e (is false (str e)))
      (finally (<! (idb/delete-idb name))))))
