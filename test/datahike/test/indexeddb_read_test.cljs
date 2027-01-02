(ns datahike.test.indexeddb-read-test
  "Real cold index and immutable snapshot reads against IndexedDB."
  (:require [cljs.cache.wrapped :as cw]
            [cljs.test :refer-macros [is]]
            [clojure.core.async :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.index.interface :as di]
            [datahike.schema-cache :as sc]
            [datahike.store :as ds]
            [datahike.store-header :as sh]
            [datahike.test.async :refer-macros [deftest-async]]
            [datahike.test.cold-index :as cold]
            [datahike.test.read-parity :as parity]
            [datahike.versioning :as versioning]
            [datahike.writing :as writing]
            [konserve.core :as k]
            [konserve.indexeddb :as idb]))

(defn- connect-store [name]
  (idb/connect-idb-store name :config (:config (ds/cbor-config {:backend :indexeddb}))))

(deftest-async reopen-indexes
  (let [id (random-uuid)
        name (str "datahike-read-" id)
        attach #(di/add-konserve-handlers {:index :datahike.index/persistent-set
                                           :store {:id id} :store-cache-size 1} %)
        [source t1] (parity/validity)]
    (try
      (let [writer (attach (<! (connect-store name)))
            {:keys [basis roots]}
            (try
              (let [snapshot (cold/snapshot-db! source #(cold/store-root! % (:storage writer)))
                    written (<! (writing/flush-pending-nodes! writer false))]
                (when (instance? js/Error written) (throw written))
                snapshot)
              (finally (<! (.close (:backing writer)))))
            reader (attach (<! (connect-store name)))
            storage (:storage reader)]
        (try
          (let [reopened (db/new-snapshot
                          (reduce-kv (fn [db k root] (assoc db k (cold/restore-root root storage)))
                                     basis roots))
                reads #(get @(:stats storage) :reads)
                _ (is (zero? (reads)))
                result (<! (cold/run (d/q {:query '[:find ?n . :where [17592186050001 :name ?n]]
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

(deftest-async reopen-snapshot
  (let [id (random-uuid)
        name (str "snapshot-" id)
        attach #(di/add-konserve-handlers {:index :datahike.index/persistent-set
                                           :store {:id id} :store-cache-size 1} %)
        raw (<! (connect-store name))]
    (try
      (let [store (attach raw)
            source (-> (d/db-with (db/empty-db {:name {:db/index true}} {:keep-history? false})
                                  [{:db/id 17592186050001 :name "Alice"}])
                       (assoc :store store)
                       (assoc-in [:config :store] {:backend :indexeddb :id id}))
            source (reduce (fn [db k] (update db k #(di/with-storage :datahike.index/persistent-set % (:storage store))))
                           source [:eavt :aevt :avet])
            {:keys [cid writes], [[_ key] schema] :schema-write, stored :record}
            (<! (writing/flush-record source nil nil false))]
        (is (not (instance? js/Error (<! (writing/write-pending-kvs! store writes false)))))
        ;; A store is only read with its header in place; one without is a
        ;; 0.8 store and refused.
        (doseq [[k v] [[sh/header-key (sh/make-header (:config source) (:meta source) #{})]
                       [[:schema key] schema] [[:commit cid] stored]
                       [[:branch :main] (sh/head-form stored (random-uuid))]]]
          (is (not (instance? js/Error (<! (k/assoc store k v {:sync? false}))))))
        (doseq [open [#(d/commit-as-db % cid) #(d/branch-as-db % :main)]]
          (cw/evict sc/schema-meta-cache key)
          (let [snapshot (<! (open (attach raw)))]
            (is (some? (sc/cache-lookup key)))
            (is (= {:name "Alice"}
                   (:value (<! (cold/run (d/pull snapshot {:selector [:name] :eid 17592186050001 :sync? false}))))))))
        (cw/evict sc/schema-meta-cache key)
        (let [conn (atom {:store (sh/mark-opened (attach raw) (sh/make-header (:config source) (:meta source) #{}))
                          :config {:branch :main}})
              history (<! (versioning/branch-history conn))]
          (is (= [cid] (mapv d/commit-id history)))
          (is (some? (sc/cache-lookup key))))
        (is (nil? (<! (d/commit-as-db store (random-uuid)))))
        (<! (k/assoc store [:commit cid] (assoc stored :schema-meta-key (random-uuid)) {:sync? false}))
        (is (= :schema-meta-missing (:type (ex-data (<! (d/commit-as-db store cid)))))))
      (catch :default e (is false (str e " " (.-stack e))))
      (finally (<! (.close (:backing raw))) (<! (idb/delete-idb name))))))
