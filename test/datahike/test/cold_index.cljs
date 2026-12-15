(ns datahike.test.cold-index
  "Cold reads against the actual PSS and Datahike node cache. Only the
   backing Konserve reads are simulated. Each restore owns its cache."
  (:require [clojure.core.async :as a]
            [datahike.index.persistent-set :as dip]
            [konserve.protocols :as kp]
            [org.replikativ.persistent-sorted-set :as pss]
            [org.replikativ.persistent-sorted-set.btset :refer [BTSet]]
            [org.replikativ.persistent-sorted-set.impl.nodes :as nodes]))

(defn snapshot!
  "Flush an owned, never-stored index once. PSS assigns addresses in place.
   Reuse the resulting snapshot across readers, never re-flush to a new sink."
  [^BTSet index]
  (let [sink (dip/create-storage nil {:store-cache-size 1})
        root (pss/store index sink {:sync? true})
        ;; A live branch retains its child objects and would make every
        ;; traversal after the root appear warm. Keep only stored fields.
        nodes (into {} (map (fn [[address node]] [address (nodes/node->blob node)]))
                    @(:pending-writes sink))]
    (assert (contains? nodes root) "snapshot! requires a fresh index")
    {:root root :nodes nodes :comparator (.-comparator index)
     :settings (.-settings index)}))

(defn restore
  "A lazy root over an async-only backend. on-read receives the node address
   and its value and returns a channel, so tests can park or fail a read."
  ([snapshot] (restore snapshot 1 (fn [_ node] (a/go node))))
  ([{:keys [root nodes comparator settings]} cache-size on-read]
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
     (pss/restore {:root-address root :comparator comparator}
                  (dip/create-storage store {:store-cache-size cache-size})
                  settings))))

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
