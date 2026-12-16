(ns datahike.test.indexeddb-writer-test
  "Cold transactions, rollback and recovery with a memory frontend over IndexedDB."
  (:require [cljs.test :refer-macros [is]]
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.test.cold-index :as cold]
            [datahike.writer :as writer]
            [konserve.core :as k]
            [konserve.indexeddb]))

(deftest-async tiered-indexeddb-transactions
  (let [id (random-uuid)
        name (str "datahike-writer-" id)
        cfg {:store {:backend :tiered :id id
                     :frontend-config {:backend :memory :id id}
                     :backend-config {:backend :indexeddb :id id :name name}}
             :writer {:backend :self :write-fn-map {'transact! writer/suspendable-transact}}
             :schema-flexibility :write :keep-history? true :fuse-index-roots? false
             :store-cache-size 1 :index-config {:branching-factor 8 :diff-buf-size 4}}
        ;; Memory tiers with an id remain registered across release and deletion.
        ;; Check eviction before each reopen so a warm cache cannot mask a failed commit.
        clear-frontend! (fn []
                          (let [frontend (get-in cfg [:store :frontend-config])]
                            (k/delete-store frontend {:sync? true})
                            (is (false? (k/store-exists? frontend {:sync? true})))))
        opts {:sync? false}
        schema [{:db/ident :amount :db/valueType :db.type/long
                 :db/cardinality :db.cardinality/one :db/index true}]]
    (try
      (is (map? (<! (d/create-database (assoc cfg :initial-tx schema)))))
      (let [conn (<! (d/connect cfg opts))]
        (try
          (is (some? (:db-after (<! (d/transact! conn (mapv #(hash-map :db/id % :amount %) (range 100 140)))))))
          (finally (d/release conn true))))
      (clear-frontend!)
      (let [conn (<! (d/connect cfg opts))]
        (try
          (let [db @(:wrapped-atom conn)
                root (.-address (:eavt db))
                frontend (:frontend-store (:store db))]
            (is (some? root))
            (is (nil? (.-root (:eavt db))))
            (<! (k/dissoc frontend root opts))
            (is (nil? (<! (k/get frontend root nil opts))))
            ;; Reject after a speculative change. The next queued CAS
            ;; must see the original value and publish exactly once.
            (let [bad (d/transact! conn [[:db/add 101 :amount 333] [:db.fn/cas 102 :amount 0 1]])
                  good (d/transact! conn [[:db.fn/cas 101 :amount 101 444]])]
              (is (= :transact/cas (:error (ex-data (<! bad)))))
              (is (= (inc (:max-tx db)) (:max-tx (:db-after (<! good)))))))
          (finally (d/release conn true))))
      (clear-frontend!)
      (let [conn (<! (d/connect (dissoc cfg :writer) opts))]
        (try
          (let [db @(:wrapped-atom conn)
                query '[:find [?v ...] :where [101 :amount ?v]]]
            (is (= #{101 444}
                   (set (:value (<! (cold/run (d/q {:query query :args [(d/history db)] :sync? false})))))))
            (is (= {:amount 444}
                   (:value (<! (cold/run (d/pull db {:selector [:amount] :eid 101 :sync? false})))))))
          (finally (d/release conn true))))
      (finally
        (clear-frontend!)
        (let [deletion (d/delete-database cfg)
              [result ch] (a/alts! [deletion (a/timeout 5000)])]
          (is (= deletion ch) "An open IndexedDB handle blocked deletion")
          (is (not (instance? js/Error result))))))))
