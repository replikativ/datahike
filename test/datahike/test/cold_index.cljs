(ns datahike.test.cold-index
  "Cold reads against the actual PSS and Datahike node cache. Only the
   backing Konserve reads are simulated. Each restore owns its cache."
  (:require [cljs.test :refer-macros [is]]
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.db.interface :as dbi]
            [datahike.db :as db]
            [datahike.index.interface :as di]
            [datahike.index.persistent-set :as dip]
            [konserve.protocols :as kp]
            [org.replikativ.persistent-sorted-set :as pss]
            [org.replikativ.persistent-sorted-set.btset :refer [BTSet]]
            [org.replikativ.persistent-sorted-set.impl.nodes :as nodes]))

(defn store-root! [^BTSet index storage]
  {:root (pss/store index storage {:sync? true})
   :comparator (.-comparator index)
   :settings (.-settings index)})

(defn restore-root [{:keys [root comparator settings]} storage]
  (pss/restore {:root-address root :comparator comparator} storage settings))

(defn snapshot!
  "Flush an owned, never-stored index once. PSS assigns addresses in place.
   Reuse the resulting snapshot across readers, never re-flush to a new sink."
  [^BTSet index]
  (let [sink (dip/create-storage nil {:store-cache-size 1})
        {:keys [root] :as stored} (store-root! index sink)
        ;; A live branch retains its child objects and would make every
        ;; traversal after the root appear warm. Keep only stored fields.
        nodes (into {} (map (fn [[address node]] [address (nodes/node->blob node)]))
                    @(:pending-writes sink))]
    (assert (contains? nodes root) "snapshot! requires a fresh index")
    (assoc stored :nodes nodes)))

(defn restore
  "A lazy root over an async-only backend. on-read receives the node address
   and its value and returns a channel, so tests can park or fail a read."
  ([snapshot] (restore snapshot 1 (fn [_ node] (a/go node))))
  ([{:keys [nodes] :as stored} cache-size on-read]
   (let [ctx (nodes/reader-context {})
         store (reify
                 kp/PLockFreeStore
                 (-lock-free? [_] true)
                 kp/PEDNKeyValueStore
                 (-get-in [_ [address] missing opts]
                   (when (:sync? opts)
                     (throw (ex-info "Cold store requires asynchronous reads" {})))
                   (on-read address
                            (if-let [blob (get nodes address)]
                              (if (:addresses blob)
                                (nodes/blob->branch ctx blob)
                                (nodes/blob->leaf ctx blob))
                              missing))))]
     (restore-root stored (dip/create-storage store {:store-cache-size cache-size})))))

(defn snapshot-db!
  "Flush every nonempty root of a fresh owned database, including history.
   Keep schema, ident maps, configuration and basis with the roots."
  ([db]
   ;; Current and history trees can share addressed children. Each tree
   ;; must be able to fetch nodes first stored by any of its siblings.
   (let [snapshot (snapshot-db! db snapshot!)
         nodes (into {} (mapcat :nodes) (vals (:roots snapshot)))]
     (update snapshot :roots update-vals #(assoc % :nodes nodes))))
  ([db save!]
   (let [indexes (filter #(some-> (get db %) di/-count pos?)
                         [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet])]
     {:basis (reduce #(assoc %1 %2 nil) db indexes)
      :roots (into {} (map (fn [k] [k (save! (get db k))])) indexes)})))

(defn restore-db
  "Return an independent reader and its physical requests in order. Each
   request names the index as well as the address. Override read! to park,
   reorder or fail individual reads."
  ([snapshot] (restore-db snapshot (fn [_ node] (a/go node))))
  ([{:keys [basis roots]} read!]
   (let [reads (atom [])
         install (fn [db k snapshot]
                   (assoc db k
                          (restore snapshot 1
                                   (fn [address node]
                                     (let [request [k address]]
                                       (swap! reads conj request)
                                       (read! request node))))))]
     {:db (db/new-snapshot (reduce-kv install basis roots))
      :reads reads})))

(defn run
  "Observe whether a CPS read settles inline. Box nil and errors for core.async."
  [expr]
  (let [out (a/promise-chan)
        inline? (volatile! true)
        timer (js/setTimeout #(a/put! out {:error :timeout}) 5000)
        deliver (fn [result]
                  (js/clearTimeout timer)
                  (a/put! out (assoc result :inline? @inline?)))]
    (expr #(deliver {:value %}) #(deliver {:error %}))
    (vreset! inline? false)
    out))

(defn facts
  "Datom equality alone ignores transaction and polarity."
  [rows]
  (mapv (juxt :e :a :v :tx :added) rows))

(defn report-header [report]
  [(facts (:tx-data report)) (:tempids report) (:tx-meta report)
   (:datahike/tx-ops report)
   (select-keys (:db-after report) [:max-tx :max-eid :op-count :hash
                                    :schema :rschema :ident-ref-map :ref-ident-map])])

(defn compare-indexes
  "Check a cold database against a resident one, including order and history."
  [expected actual & [context]]
  (a/go
    (try
      (doseq [index [:eavt :aevt :avet]
              history? (if (dbi/-keep-history? expected) [false true] [false])]
        (let [view (if history? d/history identity)
              want (dbi/datoms (view expected) index [])
              {:keys [value error]} (<! (run (dbi/datoms (view actual) index [] {:sync? false})))
              evidence [context index history?]]
          (is (nil? error) (pr-str [evidence error]))
          (is (= (facts want) (facts value)) (pr-str evidence))))
      (catch :default e (is false (pr-str [context e]))))))
