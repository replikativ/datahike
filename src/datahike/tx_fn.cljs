(ns ^:no-doc datahike.tx-fn
  (:require [clojure.core.async.impl.protocols :as impl]
            [datahike.tools :as dt]
            [is.simm.partial-cps.async :as pa :include-macros true]))

(defn callback [direct suspendable]
  (when-not (and (fn? direct) (fn? suspendable))
    (throw (ex-info "Expected transaction callback functions" {:error :transact/invalid-callback})))
  (with-meta direct (assoc (meta direct) ::suspendable suspendable)))

(defn- settled [v]
  ;; A deferred veto must never be mistaken for successful validation.
  (when (instance? js/Error v) (throw v))
  (let [thenable? (and (some? v) (fn? (.-then v)))]
    (when thenable?
      ;; Observe rejections even though this attempt must fail immediately.
      (.catch (js/Promise.resolve v) (fn [_] nil)))
    (when (or (fn? v) thenable? (satisfies? impl/ReadPort v))
      (throw (ex-info "Expected a synchronous result. Use async-tx-fn for a partial-cps expression."
                      {:error :transact/unawaited-result}))))
  v)

(defn- one-shot [expr]
  ;; A local callback can supply its own CPS adapter. A second completion
  ;; must never resume a mutable attempt, even after the first one failed.
  (fn [resolve reject]
    (let [done? (volatile! false)
          ;; A synchronous CPS completion returns a trampoline thunk.
          ;; Preserve the first one even if an adapter calls back twice.
          result (volatile! nil)
          finish (fn [k v]
                   (when-not @done?
                     (vreset! done? true)
                     (vreset! result (pa/invoke-continuation k v))))
          fail (fn [e]
                 (finish reject (if (instance? js/Error e) e
                                    (ex-info "Transaction callback failed"
                                             {:error :transact/callback :cause e}))))]
      (let [ret (try (expr #(finish resolve %) fail)
                     (catch :default e (fail e)))]
        (if @done? @result ret)))))

(defn invoke [f args suspend?]
  (let [call #(dt/call-reporting-foreign-throws (fn [] (apply % args)) {:op :transact/callback})]
    (if suspend?
      (pa/async
       (settled
        (if-let [run (::suspendable (meta f))]
          (let [expr (call run)]
            (when-not (fn? expr)
              (settled expr)
              (throw (ex-info "async-tx-fn must return a partial-cps expression"
                              {:error :transact/invalid-expression})))
            (pa/await (one-shot expr)))
          (call f))))
      (settled (call f)))))
