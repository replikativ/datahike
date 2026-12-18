(ns benchmark.node-read-cost
  (:require [benchmark.read-cost :as bench]
            [clojure.core.async :refer [<! go]]
            [konserve.impl.defaults :as defaults]
            [konserve.node-filestore :as fs]
            ["fs" :as node]
            ["os" :as os]
            ["path" :as path]))

(defn -main []
  (let [dir (.mkdtempSync node (.join path (.tmpdir os) "datahike-cost-"))
        folder #(.join path dir (str %))]
    (go
      (let [result (<! (bench/run-bench!
                        {:open #(fs/connect-fs-store (folder %))
                         :close (fn [_] (go true))
                         :size (fn [_ id addr]
                                 (go (.-size (.statSync node (.join path (folder id) (defaults/key->store-key addr))))))
                         :heap #(.-heapUsed (.memoryUsage js/process))}))]
        (.rmSync node dir #js {:recursive true :force true})
        (when-not (= :ok result)
          (js/console.error result)
          (set! (.-exitCode js/process) 1))))))
