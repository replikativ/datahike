(ns datahike.registry
  "Local admission and conditional updates for shared GC metadata."
  (:require [clojure.core.async :as async]
            [datahike.store :as ds]
            [konserve.core :as k]
            [konserve.utils :refer [#?(:clj async+sync) *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]
            #?(:clj  [superv.async :refer [go-try- <?-]]
               :cljs [superv.async :refer-macros [go-try- <?-]])))

(defonce ^:private tails (atom {}))

(defn- finish! [key done]
  (swap! tails #(if (identical? done (get % key)) (dissoc % key) %))
  (async/close! done))

(defn ordered!
  "Start f after the preceding operation on key finishes. Its result is a
   value in sync mode, a channel otherwise. Dropping the result channel does
   not end the turn early. Acquire a branch name before its registry, never
   the reverse. No operation may acquire its own key recursively."
  [key sync? f]
  (let [done (async/chan)
        prev (get (first (swap-vals! tails assoc key done)) key)]
    (if sync?
      (do
        (when prev
          ;; A cancelled waiter still has to wait for its predecessor to finish.
          (try
            #?(:clj (async/<!! prev)
               :cljs (throw (ex-info "Synchronous update would block the event loop."
                                     {:type :datahike/registry-busy})))
            (catch #?(:clj Throwable :cljs :default) e
              (async/take! prev (fn [_] (finish! key done)))
              (throw e))))
        (try (f) (finally (finish! key done))))
      (go-try-
       (when prev (async/<! prev))
       (try (<?- (f)) (finally (finish! key done)))))))

(defn- apply-update! [store key transform opts contention]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (if-not (k/conditional-write-domain store)
      (second (<?- (k/update store key transform opts)))
      (loop [attempt 1]
        (let [[current revision] (<?- (k/get store key nil (assoc opts :with-revision? true)))
              updated (transform current)
              ;; A legacy key has no revision. Its first write mints one.
              ;; An absent key has a real create-if-absent token.
              written? (try
                         (<?- (k/assoc store key updated
                                       (cond-> opts revision (assoc :expected-revision revision))))
                         true
                         (catch #?(:clj Throwable :cljs :default) e
                           (if (= :konserve/revision-mismatch (:type (ex-data e)))
                             false
                             (throw e))))]
          (cond
            written? updated
            (< attempt 64) (recur (inc attempt))
            :else (throw (ex-info "Registry kept changing during conditional update."
                                  {:type contention :key key :attempts attempt})))))))))

(defn change!
  "Serialize local read/transform/write cycles across handles. The revision
   fence still detects other processes. Only the pure transform is retried."
  [store key transform opts contention]
  (let [sid (ds/canonical-store-id store {:id (or (:id store) ::anonymous)})]
    (ordered! [sid :registry key] (:sync? opts)
              #(apply-update! store key transform opts contention))))
