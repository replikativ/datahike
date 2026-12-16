(ns datahike.test.cljs-tiered-storage-test
  "CLJS validation of the tiered-store durability fix (#854): the
   `datahike.index/with-storage` :cljs branch (BTSet ctor) was only
   JVM-exercised. This is the config the bug targets — a memory frontend
   over a durable (node-filestore) backend. We write through the tiered
   store, then COLD-READ the durable backend directly via a plain :file
   store at the same path/id (a process restart / second peer). Without
   the fix the backend holds a root pointing at node blobs stranded in an
   orphaned buffer → `Node not found in storage`; with it the data is
   recoverable, including a write made after a cold reconnect."
  (:require [cljs.test :refer [deftest is async]]
            [datahike.api :as d]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.tx-preds :as txp]
            [datahike.writer :as writer]
            [konserve.core :as k]
            [konserve.node-filestore] ;; register :file backend for Node.js
            [cljs.nodejs :as nodejs]
            [clojure.core.async :refer [go <!] :include-macros true]))

(def ^js os (nodejs/require "os"))
(def ^js path (nodejs/require "path"))
(defn- tmp-dir [] (.join path (.tmpdir os) (str "dh-cljs-tiered-" (rand-int 1000000))))

(deftest tiered-frontend-deletion-recovery-test
  (async
   done
   (go
     (let [store-id  (random-uuid)
           dir       (tmp-dir)
           front-cfg {:backend :memory :id store-id}
           tiered    {:store {:backend :tiered :id store-id
                              :frontend-config front-cfg
                              :backend-config {:backend :file :path dir :id store-id}}
                      :keep-history? false :schema-flexibility :read
                      :index :datahike.index/persistent-set}
           ;; the durable backend alone — no frontend (cold read)
           backend   {:store {:backend :file :path dir :id store-id}
                      :keep-history? false :schema-flexibility :read
                      :index :datahike.index/persistent-set}]
       (try
         (<! (d/delete-database tiered))
         (<! (d/create-database tiered))
         (let [conn (<! (d/connect tiered {:sync? false}))]
           (<! (d/transact! conn [{:db/ident :name :db/valueType :db.type/string
                                   :db/cardinality :db.cardinality/one}
                                  {:name "Alice"}]))
           (d/release conn))

         ;; COLD read #1 — plain :file store over the same backend
         (let [conn (<! (d/connect backend {:sync? false}))
               res  (try (d/q '[:find ?n :where [_ :name ?n]] @conn)
                         (catch :default e (str "THREW " (.-message e))))]
           (is (= #{["Alice"]} res)
               "tiered write must reach the durable backend (cold :file read)")
           (d/release conn))

         ;; write again through a RECONNECTED tiered store …
         (let [conn (<! (d/connect tiered {:sync? false}))]
           (<! (d/transact! conn [{:name "Bob"}]))
           (d/release conn))

         ;; COLD read #2 — the post-reconnect write must also be durable
         (let [conn (<! (d/connect backend {:sync? false}))
               res  (try (d/q '[:find ?n :where [_ :name ?n]] @conn)
                         (catch :default e (str "THREW " (.-message e))))]
           (is (= #{["Alice"] ["Bob"]} res)
               "post-cold-reconnect write must also be durable")
           (d/release conn))

         (<! (d/delete-database tiered))
         (catch :default e (is false (str "unexpected throw: " (.-message e)))))
       (done)))))

(deftest-async rejected-attempt-does-not-leak-storage-state
  (let [id (random-uuid)
        file {:backend :file :path (tmp-dir) :id id}
        cfg {:store {:backend :tiered :id id
                     :frontend-config {:backend :memory :id id}
                     :backend-config file}
             :writer {:backend :self :write-fn-map {'transact! writer/suspendable-transact}}
             :store-cache-size 1 :index-config {:branching-factor 8}
             :fuse-index-roots? false :schema-flexibility :read :keep-history? true}
        opts {:sync? false}]
    (<! (d/create-database cfg))
    (try
      (let [conn (<! (d/connect cfg opts))]
        (try
          (is (map? (<! (d/transact! conn (mapv #(hash-map :db/id % :age %) (range 1 65))))))
          (finally (d/release conn true))))
      (let [conn (<! (d/connect cfg opts))]
        (try
          (let [src @(:wrapped-atom conn)
                store (:store src)
                address (.-address (:aevt src))
                storage (:storage store)
                state #(mapv (fn [key] (deref (get storage key)))
                             [:pending-writes :freed-addresses :freed-set])
                before (state)]
            (is (some? address))
            (<! (k/dissoc (:frontend-store store) address opts))
            ;; Reject after the index operations have had a chance to mark
            ;; superseded nodes. A retry must still see the committed basis.
            (txp/register-tx-pred! id (txp/delta-predicate (fn [_] (throw (ex-info "deny" {:error ::denied})))))
            (is (= ::denied (:error (ex-data (<! (d/transact! conn [[:db/add 17 :age 999]]))))))
            (is (= before (state)))
            (is (= (:max-tx src) (:max-tx @(:wrapped-atom conn))))
            (txp/unregister-tx-pred! id)
            (is (map? (<! (d/transact! conn [[:db.fn/cas 17 :age 17 117]])))))
          (finally
            (txp/unregister-tx-pred! id)
            (d/release conn true))))
      (let [conn (<! (d/connect (assoc cfg :store file) opts))]
        (try
          (is (= 117 (d/q '[:find ?v . :where [17 :age ?v]] @conn)))
          (is (= #{17 117} (set (d/q '[:find [?v ...] :where [17 :age ?v]] (d/history @conn)))))
          (finally (d/release conn true))))
      (finally (<! (d/delete-database cfg))))))

(deftest-async durable-schema-backfill
  (let [id (random-uuid)
        file {:backend :file :path (tmp-dir) :id id}
        cfg {:store {:backend :tiered :id id
                     :frontend-config {:backend :memory :id id}
                     :backend-config file}
             :writer {:backend :self :write-fn-map {'transact! writer/suspendable-transact}}
             :store-cache-size 1 :index-config {:branching-factor 8}
             :fuse-index-roots? false :schema-flexibility :write :keep-history? true}
        opts {:sync? false}
        schema [{:db/ident :amount :db/valueType :db.type/long
                 :db/cardinality :db.cardinality/one}]
        unique {:tx-data [{:db/ident :amount :db/unique :db.unique/value}]
                :tx-options {:allow-index-backfill? true}}]
    (try
      (is (map? (<! (d/create-database (assoc cfg :initial-tx schema)))))
      (let [conn (<! (d/connect cfg opts))]
        (try
          (is (some? (:db-after (<! (d/transact! conn (mapv #(hash-map :db/id (+ 100 %) :amount (mod % 32))
                                                            (range 33)))))))
          (finally (d/release conn true))))
      (let [conn (<! (d/connect cfg opts))]
        (try
          ;; Make the backfill read a missing page and reject on a duplicate
          ;; after populating the candidate AVET. The next attempt must use
          ;; the original head and see only current values for uniqueness.
          (let [db @(:wrapped-atom conn)
                store (:store db)
                address (.-address (:aevt db))
                state #(mapv (fn [k] (deref (get (:storage store) k)))
                             [:pending-writes :freed-addresses :freed-set])
                before (state)]
            (is (some? address))
            (<! (k/dissoc (:frontend-store store) address opts))
            (let [failure (<! (d/transact! conn unique))]
              (is (= :transact/schema (:error (ex-data failure))))
              (is (= 0 (:value (ex-data failure)))))
            (is (= before (state)))
            (is (= (:max-tx db) (:max-tx @(:wrapped-atom conn))))
            (is (nil? (get-in @(:wrapped-atom conn) [:schema :amount :db/unique])))
            (is (some? (:db-after (<! (d/transact! conn [[:db/add 132 :amount 32]])))))
            (is (some? (:db-after (<! (d/transact! conn unique))))))
          (finally (d/release conn true))))
      ;; Bypass the frontend and the candidate for verification.
      (let [conn (<! (d/connect (-> cfg (assoc :store file) (dissoc :writer)) opts))]
        (try
          (is (= :db.unique/value (get-in @conn [:schema :amount :db/unique])))
          (is (= (vec (range 33)) (mapv :v (d/datoms @conn :avet :amount))))
          (is (= #{100 132} (set (map :e (d/datoms (d/history @conn) :avet :amount 0)))))
          (finally (d/release conn true))))
      (finally (<! (d/delete-database cfg))))))

(deftest-async durable-purge-and-valid-time
  (let [id (random-uuid)
        file {:backend :file :path (tmp-dir) :id id}
        cfg {:store {:backend :tiered :id id
                     :frontend-config {:backend :memory :id id}
                     :backend-config file}
             :writer {:backend :self :write-fn-map {'transact! writer/suspendable-transact}}
             :store-cache-size 1 :index-config {:branching-factor 8}
             :fuse-index-roots? false :schema-flexibility :write :keep-history? true}
        plain (-> cfg (assoc :store file) (dissoc :writer))
        opts {:sync? false}
        schema (mapv #(merge {:db/cardinality :db.cardinality/one :db/valueType :db.type/long} %)
                     [{:db/ident :amount} {:db/ident :owner} {:db/ident :scratch}
                      {:db/ident :pair :db/valueType :db.type/tuple :db/tupleAttrs [:owner :amount]
                       :db/unique :db.unique/identity}])
        from (js/Date. 1000)
        to (js/Date. 2000)
        purge [:db/purge 10001 :scratch 1]
        scratch-values #(set (map :v (d/datoms (d/history %) :eavt 10001 :scratch)))]
    (try
      (is (map? (<! (d/create-database (assoc cfg :initial-tx schema)))))
      (let [conn (<! (d/connect cfg opts))
            tx (try
                 (let [r (<! (d/transact! conn {:tx-data [{:db/id 10001 :amount 20 :owner 7 :scratch 1}]
                                                :tx-meta {:db.valid/from from}}))]
                   (is (some? (:db-after r)))
                   (is (some? (:db-after (<! (d/transact! conn [[:db/add 10001 :scratch 2]])))))
                   (:max-tx (:db-after r)))
                 (finally (d/release conn true)))]
        (let [conn (<! (d/connect cfg opts))]
          (try
            (let [db @(:wrapped-atom conn)
                  address (.-address (:temporal-eavt db))]
              (is (some? address))
              (<! (k/dissoc (:frontend-store (:store db)) address opts))
              (let [failure (<! (d/transact! conn [purge [:db/add tx :db.valid/to from]]))]
                (is (= :transact/invalid-valid-times-cross-tx (:error (ex-data failure)))))
              (is (= (:max-tx db) (:max-tx @(:wrapped-atom conn)))))
            (finally (d/release conn true))))
        ;; A later validation failure must leave the durable history intact.
        (let [conn (<! (d/connect plain opts))]
          (try
            (is (= #{1 2} (scratch-values @conn)))
            (is (empty? (d/datoms @conn :eavt tx :db.valid/to)))
            (finally (d/release conn true))))
        (let [conn (<! (d/connect cfg opts))]
          (try
            (is (some? (:db-after (<! (d/transact! conn [purge [:db/add tx :db.valid/to to]
                                                         [:db/add [:pair [7 20]] :amount 30]])))))
            (finally (d/release conn true))))
        (let [conn (<! (d/connect plain opts))]
          (try
            (is (= #{2} (scratch-values @conn)))
            (is (= [2] (mapv :v (d/datoms @conn :eavt 10001 :scratch))))
            (is (= [to] (mapv :v (d/datoms @conn :eavt tx :db.valid/to))))
            (is (= [[7 30]] (mapv :v (d/datoms @conn :eavt 10001 :pair))))
            (is (empty? (d/datoms @conn :avet :pair [7 20])))
            (finally (d/release conn true)))))
      (finally (<! (d/delete-database cfg))))))
