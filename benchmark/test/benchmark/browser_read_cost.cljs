(ns benchmark.browser-read-cost
  (:require [benchmark.read-cost :as bench]
            [cljs.test :refer-macros [is]]
            [clojure.core.async :refer [<! go]]
            [datahike.test.async :refer-macros [deftest-async]]
            [konserve.impl.defaults :as defaults]
            [konserve.indexeddb :as idb]))

(deftest-async indexeddb
  (let [result (<! (bench/run-bench!
                    {:open #(idb/connect-idb-store (str %))
                     :close #(.close (:backing %))
                     :delete #(idb/delete-idb (str %))
                     :size (fn [store _ addr]
                             (go (.-size (<! (idb/read-blob (:db (:backing store)) (defaults/key->store-key addr))))))
                     :heap #(aget js/performance "memory" "usedJSHeapSize")}))]
    (is (= :ok result) (str result))))
