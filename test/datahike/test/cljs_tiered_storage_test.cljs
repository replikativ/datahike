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
            [cljs.cache.wrapped :as cw]
            [datahike.api :as d]
            [datahike.commit-delta :as delta]
            [datahike.schema-cache :as sc]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.tx-preds :as txp]
            [datahike.writer :as writer]
            [datahike.writing :as w]
            [is.simm.partial-cps.async :as pa :include-macros true]
            [konserve.protocols :as kp]
            [konserve.core :as k]
            [konserve.node-filestore] ;; register :file backend for Node.js
            [cljs.nodejs :as nodejs]
            [clojure.core.async :as a :refer [go <!] :include-macros true]))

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

(deftest-async schema-fill-failure-during-snapshot-and-head-reads
  (let [id (random-uuid)
        cfg {:store {:backend :tiered :id id
                     :frontend-config {:backend :memory :id id}
                     :backend-config {:backend :file :path (tmp-dir) :id id}}
             :schema-flexibility :write}]
    (<! (d/create-database cfg))
    (let [conn (<! (d/connect cfg {:sync? false}))
          before @conn
          store (:store before)
          front (:frontend-store store)
          state (:state front)
          validator (get-validator state)]
      (try
        (let [tx (<! (d/transact! conn [{:db/ident :score :db/valueType :db.type/long
                                         :db/cardinality :db.cardinality/one}
                                        [:db/add 17592186050101 :score 42]]))
              cid (d/commit-id (:db-after tx))
              key (:schema-meta-key (<! (k/get store cid)))]
          ;; The backend can read the blob. Only writing it back to memory fails.
          (k/dissoc front key {:sync? true})
          (cw/evict sc/schema-meta-cache key)
          (sc/forget-schema-meta-durable! store)
          (set-validator! state (fn [entries]
                                  (when (contains? entries key)
                                    (throw (ex-info "Rejected schema fill" {:type ::fill})))
                                  true))
          (let [snapshot (<! (d/commit-as-db store cid))]
            (is (= :db.type/long (get-in snapshot [:schema :score :db/valueType])))
            (is (not (sc/schema-meta-durable? store key nil)))
            (cw/evict sc/schema-meta-cache key)
            (is (= {:score 42} (d/pull snapshot [:score] 17592186050101))))
          (is (= ::fill (:type (ex-data (<! (w/reload-branch-head before false))))))
          (is (not (sc/cache-has? key))))
        (finally
          (set-validator! state validator)
          (<! (d/release conn {:sync? false}))
          (<! (d/delete-database cfg)))))))

(deftest-async rejected-attempt-does-not-leak-storage-state
  (let [id (random-uuid)
        file {:backend :file :path (tmp-dir) :id id}
        cfg {:store {:backend :tiered :id id
                     :frontend-config {:backend :memory :id id}
                     :backend-config file}
             :writer {:backend :self :write-fn-map {'transact! writer/suspendable-transact}}
             :store-cache-size 1 :index-config {:branching-factor 8}
             :schema-flexibility :read :keep-history? true}
        opts {:sync? false}]
    (<! (d/create-database cfg))
    (try
      (let [conn (<! (d/connect cfg opts))]
        (try
          (is (map? (<! (d/transact! conn (mapv #(hash-map :db/id (+ 17592186050000 %) :age %) (range 1 65))))))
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
            (txp/register-tx-pred!
             id (d/async-tx-fn
                 (fn [{:keys [db-after]}]
                   (pa/async
                    (let [person (pa/await (d/pull db-after {:selector [:age] :eid 17592186050017 :sync? false}))]
                      (when (= 999 (:age person))
                        (throw (ex-info "deny" {:error ::denied}))))))))
            (let [change (d/async-tx-fn
                          (fn [db]
                            (pa/async
                             (let [age (pa/await (d/q {:query '[:find ?age . :where [17592186050017 :age ?age]]
                                                       :args [db] :sync? false}))]
                               [[:db/cas 17592186050017 :age age 999]]))))]
              (is (= ::denied (:error (ex-data (<! (d/transact! conn [[:db.fn/call change]])))))))
            (is (= before (state)))
            (is (= (:max-tx src) (:max-tx @(:wrapped-atom conn))))
            (txp/unregister-tx-pred! id)
            (is (map? (<! (d/transact! conn [[:db.fn/cas 17592186050017 :age 17 117]])))))
          (finally
            (txp/unregister-tx-pred! id)
            (d/release conn true))))
      (let [conn (<! (d/connect (assoc cfg :store file) opts))]
        (try
          (is (= 117 (d/q '[:find ?v . :where [17592186050017 :age ?v]] @conn)))
          (is (= #{17 117} (set (d/q '[:find [?v ...] :where [17592186050017 :age ?v]] (d/history @conn)))))
          (finally (d/release conn true))))
      (finally (<! (d/delete-database cfg))))))

(deftest-async durable-schema-backfill
  (doseq [buffered? [false true]
          :let [id (random-uuid)
                file {:backend :file :path (tmp-dir) :id id}
                cfg {:store {:backend :tiered :id id
                             :frontend-config {:backend :memory :id id}
                             :backend-config file}
                     :writer {:backend :self :write-fn-map {'transact! writer/suspendable-transact}}
                     :store-cache-size 1 :index-config {:branching-factor 8 :diff-buf-size (if buffered? 4 0)}
                     :schema-flexibility :write :keep-history? true}
                opts {:sync? false}
                schema [{:db/ident :amount :db/valueType :db.type/long
                         :db/cardinality :db.cardinality/one}]
                unique {:tx-data [{:db/ident :amount :db/unique :db.unique/value}]
                        :tx-options {:allow-index-backfill? true}}]]
    (try
      (is (map? (<! (d/create-database (assoc cfg :initial-tx schema)))))
      (let [conn (<! (d/connect cfg opts))]
        (try
          (is (some? (:db-after (<! (d/transact! conn (mapv #(hash-map :db/id (+ 17592186050100 %) :amount (mod % 32))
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
            ;; A fused root already lives inside the branch record.
            (when-not buffered? (<! (k/dissoc (:frontend-store store) address opts)))
            (let [failure (<! (d/transact! conn unique))]
              (is (= :transact/schema (:error (ex-data failure))))
              (is (= 0 (:value (ex-data failure)))))
            (is (= before (state)))
            (is (= (:max-tx db) (:max-tx @(:wrapped-atom conn))))
            (is (nil? (get-in @(:wrapped-atom conn) [:schema :amount :db/unique])))
            (is (some? (:db-after (<! (d/transact! conn [[:db/add 17592186050132 :amount 32]])))))
            (is (some? (:db-after (<! (d/transact! conn unique))))))
          (finally (d/release conn true))))
      ;; Bypass the frontend and the candidate for verification.
      (let [conn (<! (d/connect (-> cfg (assoc :store file) (dissoc :writer)) opts))]
        (try
          (when buffered?
            (let [db @conn
                  head (<! (k/get (:store db) (get-in db [:config :branch]) nil opts))]
              (is (some? (:delta head)))))
          (is (= :db.unique/value (get-in @conn [:schema :amount :db/unique])))
          (is (= (vec (range 33)) (mapv :v (d/datoms @conn :avet :amount))))
          (is (= #{17592186050100 17592186050132} (set (map :e (d/datoms (d/history @conn) :avet :amount 0)))))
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
             :schema-flexibility :write :keep-history? true}
        plain (-> cfg (assoc :store file) (dissoc :writer))
        opts {:sync? false}
        schema (mapv #(merge {:db/cardinality :db.cardinality/one :db/valueType :db.type/long} %)
                     [{:db/ident :amount} {:db/ident :owner} {:db/ident :scratch}
                      {:db/ident :pair :db/valueType :db.type/tuple :db/tupleAttrs [:owner :amount]
                       :db/unique :db.unique/identity}])
        from (js/Date. 1000)
        to (js/Date. 2000)
        purge [:db/purge 17592186060001 :scratch 1]
        scratch-values #(set (map :v (d/datoms (d/history %) :eavt 17592186060001 :scratch)))]
    (try
      (is (map? (<! (d/create-database (assoc cfg :initial-tx schema)))))
      (let [conn (<! (d/connect cfg opts))
            tx (try
                 (let [r (<! (d/transact! conn {:tx-data [{:db/id 17592186060001 :amount 20 :owner 17592186050007 :scratch 1}]
                                                :tx-meta {:db.valid/from from}}))]
                   (is (some? (:db-after r)))
                   (is (some? (:db-after (<! (d/transact! conn [[:db/add 17592186060001 :scratch 2]])))))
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
                                                         [:db/add [:pair [17592186050007 20]] :amount 30]])))))
            (finally (d/release conn true))))
        (let [conn (<! (d/connect plain opts))]
          (try
            (is (= #{2} (scratch-values @conn)))
            (is (= [2] (mapv :v (d/datoms @conn :eavt 17592186060001 :scratch))))
            (is (= [to] (mapv :v (d/datoms @conn :eavt tx :db.valid/to))))
            (is (= [[17592186050007 30]] (mapv :v (d/datoms @conn :eavt 17592186060001 :pair))))
            (is (empty? (d/datoms @conn :avet :pair [17592186050007 20])))
            (finally (d/release conn true)))))
      (finally (<! (d/delete-database cfg))))))

(defn- buffered-delete [round]
  [[:db/retractEntity (+ 17592186060001 (mod (* 31 round) 80))]])

(defn- intercept-flush [started gate calls]
  ;; Replace only the node reader on the evaluated report. Evaluation
  ;; and branch-head IO still use the file store. The flush must await
  ;; the missing child, even if other indexes have already been stored.
  (with-meta
    (fn [db args]
      (swap! calls inc)
      (pa/async
       (let [report (pa/await (w/transact-async db args))
             reader (reify
                      kp/PLockFreeStore
                      (-lock-free? [_] true)
                      kp/PEDNKeyValueStore
                      (-get-in [_ [address] _ opts]
                        (when (:sync? opts)
                          (throw (ex-info "Cold child" {})))
                        (a/put! started address)
                        gate))]
         (assoc-in report [:db-after :store :storage :store] reader))))
    (meta writer/suspendable-transact)))

(deftest-async buffered-flush-recovery
  (let [cfg {:store {:backend :file :path (tmp-dir) :id (random-uuid)}
             :writer {:backend :self :writer-ownership :exclusive
                      :write-fn-map {'transact! writer/suspendable-transact}}
             :store-cache-size 1 :index-config {:branching-factor 8 :diff-buf-size 4}
             :schema-flexibility :write :keep-history? false}
        seed (into [{:db/ident :n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}]
                   (map #(hash-map :db/id (+ 17592186060001 %) :n %) (range 80)))
        rows #(into {} (map (juxt :e :v)) (d/datoms % :aevt :n))
        expected (fn [n]
                   (apply dissoc (into {} (map (juxt :db/id :n) (rest seed)))
                          (map #(second (first (buffered-delete %))) (range 1 (inc n)))))]
    (try
      (is (map? (<! (d/create-database cfg))))
      ;; The roots of these commits hold changes of nodes below them. Commit 39 is a
      ;; checkpoint that holds none, so it has to read those nodes to write them.
      (doseq [ops (cons seed (map buffered-delete (range 1 39)))]
        (let [conn (d/connect cfg)]
          (try (is (some? (:db-after (<! (d/transact! conn ops)))))
               (finally (d/release conn true)))))
      (let [started (a/promise-chan)
            gate (a/promise-chan)
            calls (atom 0)
            conn (d/connect (assoc-in cfg [:writer :write-fn-map 'transact!]
                                      (intercept-flush started gate calls)))
            db @(:wrapped-atom conn)
            storage (get-in db [:store :storage])
            state #(mapv (fn [k] (deref (get storage k))) [:pending-writes :freed-addresses :freed-set])
            before (state)
            max-commits delta/max-commits
            checkpoint-buffers delta/checkpoint-buffers]
        (set! delta/max-commits 1)
        (set! delta/checkpoint-buffers (constantly {:root-buffer 0 :branch-buffer 0}))
        (try
          (let [first-write (d/transact! conn (buffered-delete 39))
                [address port] (a/alts! [started (a/timeout 5000)])]
            (is (= started port))
            (is (uuid? address))
            (let [queued (d/transact! conn [[:db/add 17592186061000 :n 99]])]
              (<! (a/timeout 10))
              (is (= 1 @calls))
              (is (= before (state)))
              (a/put! gate (ex-info "Injected buffered restore failure" {:error ::flush}))
              (is (= ::flush (:error (ex-data (<! first-write)))))
              (is (= :writer-shut-down (:type (ex-data (<! queued)))))
              (is (= before (state)))
              (is (= (:max-tx db) (:max-tx @(:wrapped-atom conn))))))
          (finally
            (set! delta/max-commits max-commits)
            (set! delta/checkpoint-buffers checkpoint-buffers)
            (a/close! gate)
            (d/release conn true))))
      (let [conn (d/connect cfg)]
        (try
          (is (= (expected 38) (rows @conn)))
          (finally (d/release conn true))))
      ;; Retry from a fresh reader. Queue another deletion behind the
      ;; suspended flush and verify both against the durable backend.
      (let [conn (d/connect cfg)
            max-commits delta/max-commits
            checkpoint-buffers delta/checkpoint-buffers]
        (set! delta/max-commits 1)
        (set! delta/checkpoint-buffers (constantly {:root-buffer 0 :branch-buffer 0}))
        (try
          (let [a (d/transact! conn (buffered-delete 39))
                b (d/transact! conn (buffered-delete 40))]
            (is (some? (:db-after (<! a))))
            (is (some? (:db-after (<! b)))))
          (finally
            (set! delta/max-commits max-commits)
            (set! delta/checkpoint-buffers checkpoint-buffers)
            (d/release conn true))))
      (let [conn (d/connect (dissoc cfg :writer))]
        (try
          (is (= (expected 40) (rows @conn)))
          (is (empty? (d/datoms @conn :eavt 17592186061000)))
          (finally (d/release conn true))))
      (finally (<! (d/delete-database cfg))))))
