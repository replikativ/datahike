(ns datahike.test.indexeddb-writer-test
  "Cold transactions, rollback and recovery with a memory frontend over IndexedDB."
  (:require [cljs.cache.wrapped :as cw]
            [cljs.test :refer-macros [is]]
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.commit-delta :as delta]
            [datahike.schema-cache :as sc]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.test.cold-index :as cold]
            [konserve.core :as k]
            [konserve.indexeddb]))

(deftest-async tiered-indexeddb-transactions
  (let [id (random-uuid)
        name (str "datahike-writer-" id)
        cfg {:store {:backend :tiered :id id
                     :frontend-config {:backend :memory :id id}
                     :backend-config {:backend :indexeddb :id id :name name}}
             :schema-flexibility :write :keep-history? true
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
      (let [conn (<! (d/connect cfg opts))
            max-commits delta/max-commits
            schema-key (try
                         ;; a checkpoint, whose roots are read when they are needed
                         (set! delta/max-commits 1)
                         (let [data (mapv #(hash-map :db/id (+ 17592186050000 %) :amount %) (range 100 140))
                               db (:db-after (<! (d/transact! conn data)))]
                           (is (some? db))
                           (:schema-meta-key (<! (k/get (:backend-store (:store db)) [:branch :main] nil opts))))
                         (finally
                           (set! delta/max-commits max-commits)
                           (<! (d/release conn opts))))
            ;; These transactions keep the same schema. Its process-wide cache
            ;; survives deletion of the memory frontend.
            reopen! (fn []
                      (clear-frontend!)
                      (cw/evict sc/schema-meta-cache schema-key)
                      (d/connect cfg opts))]
        (is (some? schema-key))
        (let [conn (<! (reopen!))]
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
              (let [bad (d/transact! conn [[:db/add 17592186050101 :amount 333] [:db.fn/cas 17592186050102 :amount 0 1]])
                    good (d/transact! conn [[:db.fn/cas 17592186050101 :amount 101 444]])]
                (is (= :transact/cas (:error (ex-data (<! bad)))))
                ;; ids and transactions share a counter, which goes on above
                ;; the ids chosen here
                (is (< (:max-tx db) (:max-tx (:db-after (<! good)))))))
            (finally (<! (d/release conn opts)))))
        (let [conn (<! (reopen!))]
          (try
            (let [db @(:wrapped-atom conn)
                  query '[:find [?v ...] :where [17592186050101 :amount ?v]]]
              (is (= #{101 444}
                     (set (:value (<! (cold/run (d/q {:query query :args [(d/history db)] :sync? false})))))))
              (is (= {:amount 444}
                     (:value (<! (cold/run (d/pull db {:selector [:amount] :eid 17592186050101 :sync? false}))))))
              ;; A failed connect must close its handle too, or deletion below blocks.
              (<! (k/dissoc (:backend-store (:store db)) [:schema schema-key] opts)))
            (finally (<! (d/release conn opts)))))
        (is (= :schema-meta-missing (:type (ex-data (<! (reopen!)))))))
      (finally
        (clear-frontend!)
        (let [deletion (d/delete-database cfg)
              [result ch] (a/alts! [deletion (a/timeout 5000)])]
          (is (= deletion ch) "An open IndexedDB handle blocked deletion")
          (is (not (instance? js/Error result))))))))
