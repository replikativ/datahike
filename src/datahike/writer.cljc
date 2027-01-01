(ns ^:no-doc datahike.writer
  (:require [superv.async :refer [S thread-try <?- go-try]]
            [replikativ.logging :as log]
            [datahike.core]
            #?(:cljs [datahike.connections :as connections])
            #?(:cljs [datahike.db :refer [TxReport]])
            [datahike.config :as dc]
            [datahike.metrics :as metrics]
            [datahike.store :as ds]
            [datahike.store-header :as sh]
            [datahike.writing :as w]
            [datahike.tx-preds :as txp]
            #?(:cljs [is.simm.partial-cps.async :as pa :include-macros true])
            #?(:clj [datahike.backfill.capture :as capture])
            #?(:clj [datahike.backfill.journal :as journal])
            #?(:clj [datahike.backfill.runtime :as avet-runtime])
            #?(:clj [datahike.backfill.coordinator :as avet-coordinator])
            #?(:clj [datahike.backfill.sort :as avet-sort])
            #?(:clj [datahike.backfill.storage :as avet-storage])
            [datahike.gc :as gc]
            [datahike.tools :as dt :refer [throwable-promise get-time-ms]]
            [konserve.core :as k]
            [clojure.string :as str]
            [clojure.core.async :refer [chan close! promise-chan put! go go-loop <! >! alts! poll! buffer timeout]]
            #?(:cljs [cljs.core.async.impl.channels :refer [ManyToManyChannel]]))
  #?(:clj (:import [clojure.core.async.impl.channels ManyToManyChannel]
                   [datahike.db TxReport])))

(defn chan? [x]
  (instance? ManyToManyChannel x))

(defprotocol PWriter
  (-dispatch! [_ arg-map] "Returns a channel that resolves when the transaction finalizes.")
  (-shutdown [_] "Returns a channel that resolves when the writer has shut down.")
  (-streaming? [_] "Returns whether the transactor streams its completed writes into the connection."))

(defprotocol PConnectionRefresh
  (-refresh-on-deref? [_] "Returns whether dereferencing the connection must refresh its branch head from storage."))

#?(:clj
   (defn- close-local-resources! [journal-owner coordinator runtime]
     ;; Joining workers and reclaiming owned storage can block on I/O. Every
     ;; caller runs this on thread-try, never the core.async go dispatcher.
     (try
       (when journal-owner (capture/dispose-owned! journal-owner))
       (finally
         (try
           (when coordinator (avet-coordinator/close! coordinator))
           (finally (when runtime (avet-runtime/close! runtime))))))))

(defrecord LocalWriter [thread writer-ownership transaction-queue-size commit-queue-size
                        transaction-queue commit-queue journal-owner avet-runtime avet-coordinator
                        head]
  PWriter
  (-dispatch! [#?(:clj _ :cljs this) arg-map]
    (let [p (promise-chan)]
      ;; put! on a CLOSED queue returns false and would leave p silent — the
      ;; caller's deref would hang forever. Deliver the failure instead.
      ;; The op runs on the writer thread; carry the caller's dynamic bindings
      ;; over so that what it bound (the query function resolver, for one)
      ;; holds for the transaction as well.
      (if (put! transaction-queue (assoc arg-map :callback p
                                         #?@(:clj [:bindings (get-thread-bindings)])))
        ;; Observing a promise channel leaves the caller's result intact.
        #?(:clj nil
           :cljs (when-let [pending (:datahike/pending this)]
                   (vswap! pending inc)
                   (clojure.core.async/take!
                    p (fn [_]
                        (when (zero? (vswap! pending dec))
                          (when-let [done @(::drain this)] (close! done)))))))
        (put! p (ex-info "Writer is shut down (a previous fatal error closed it); release and reconnect."
                         {:type :writer-shut-down})))
      p))
  (-shutdown [#?(:clj _ :cljs this)]
    (close! transaction-queue)
    #?(:clj (go (let [result (<! thread)
                      ;; The thread only starts the two loops. Its value is the
                      ;; channel of the commit loop, which ends last.
                      result (if (chan? result) (<! result) result)
                      cleanup (<! (thread-try S (close-local-resources!
                                                 journal-owner avet-coordinator avet-runtime)))]
                  (or cleanup result)))
       ;; GC and other channel-returning operations can outlive the commit loop.
       :cljs (if (pos? (or (some-> (:datahike/pending this) deref) 0))
               (let [drain (::drain this)
                     replies (or @drain (vreset! drain (promise-chan)))]
                 (go (let [result (<! thread)]
                       (<! replies)
                       result)))
               thread)))
  ;; A local writer always installs its own committed db-after in the connection.
  ;; Shared ownership still refreshes on deref because OTHER writers do not stream
  ;; their commits into this process.
  (-streaming? [_] true)
  PConnectionRefresh
  (-refresh-on-deref? [_] (= :shared writer-ownership)))

(def ^:const DEFAULT_QUEUE_SIZE 120000)

;; minimum wait time between commits in ms
;; this reduces write pressure on the storage
;; at the cost of higher latency
(def ^:const DEFAULT_COMMIT_WAIT_TIME 0) ;; in ms

;; How many transactions a SHARED writer chains onto one head read before
;; it stops and waits for them to commit. The head read synchronises us with
;; OTHER processes. If another writer commits during the batch, conditional head
;; publication rejects this batch and its transactions are re-applied against a
;; fresh head, so one read per BATCH is as correct as one per transaction and far
;; cheaper.
;;
;; The bound is not a tuning knob, it is a safety limit. The commit loop signals
;; commit-done once per committed transaction, and those signals are pending puts
;; on an unbuffered channel until we take them. core.async allows exactly 1024
;; pending puts and THROWS on the 1025th — inside the commit loop that means
;; closing every queue and killing the writer. In-flight transactions can never
;; exceed the batch bound, and a shared batch is at most
;; MAX_SHARED_WRITER_BATCH_LIMIT (1024), so the 1025th is unreachable.
;; (DEFAULT_QUEUE_SIZE is 120000, so an unbounded chain would reach it easily.)
(def ^:const MAX_SHARED_WRITER_BATCH
  "Default for `:max-batch`. See [[create-writer]] — this is a contention/latency
   lever as much as a throughput one, because the batch is also the window a
   competing writer can slip into."
  64)

(def ^:const MAX_SHARED_WRITER_BATCH_LIMIT
  "The largest `:max-batch` accepted: core.async's bound on pending puts, which
   the commit loop's per-transaction acknowledgements must stay within."
  1024)

(def ^:const MAX_HEAD_CONFLICT_RETRIES
  "How many times a transaction is re-applied after the branch head moved under it
   before the conflict is handed to its caller.

   Bounded because retrying is not free and not guaranteed to converge: under
   sustained contention an unbounded loop livelocks, and each attempt re-applies
   the transaction AND re-flushes the secondary indices — for a Lucene-backed one
   that is a re-index. Retry is the safety net; keeping writers serialized is
   still the way to be fast. Default for `:head-conflict-retries`."
  3)

(def ^:const DEFAULT_HEAD_CONFLICT_BACKOFF_MS
  "Default for `:head-conflict-backoff-ms`: the base of an exponential, JITTERED
   wait before a rejected transaction is re-applied.

   Zero would be the worst possible policy. Every attempt would land inside the
   same contention window that just rejected it, so a writer that lost one race
   is likely to lose all of its retries and surface a failure that a few
   milliseconds would have avoided. The jitter matters as much as the delay: two
   writers backing off by the same amount collide again in lockstep."
  25)

(defn- notify-commit-listeners!
  "Notify a stable snapshot of the connection's durable-commit listeners.

   A listener observes an already-durable head and therefore cannot veto it.
   Isolate failures so one integration callback cannot kill the writer or hide
   the commit from the remaining listeners."
  [connection event]
  (doseq [[key callback]
          (some-> (:commit-listeners (meta connection)) deref)]
    (try
      (callback event)
      (catch #?(:clj Throwable :cljs :default) error
        (try
          (log/error :datahike/commit-listener-error
                     {:key key
                      ;; DB values and reports can retain indexes and make an
                      ;; otherwise small listener error enormous.
                      :event (dissoc event :db-before :db-after :tx-reports)
                      :error error})
          ;; The synchronous user-configured diagnostic sink cannot veto the
          ;; commit either, or we would strand its acknowledgement again.
          (catch #?(:clj Throwable :cljs :default) _ nil)))))
  nil)

(defn- latest-db
  "The db this writer committed last, or found at connect. `head` holds it for
   when the connection is released: what was accepted before is still applied."
  [connection head]
  (let [db @(:wrapped-atom connection)]
    (if (= :released db) @head db)))

(defn- publish-head!
  "Make the committed db the connection's value.

   The head is already durable when this runs, so nothing here can veto it. A
   watch on the connection (`add-watch`) runs inside the `reset!`, after the
   value is set, and is caller code: one that throws must not make the commit
   loop treat a landed commit as failed. That reported durable transactions as
   errors and shut the writer down, left callers waiting forever when the
   failure was an `Error`, and — when the exception happened to be typed like
   a head conflict — applied a shared writer's transactions a second time.
   The connection holds the new value; watches registered after the failing
   one are not called for this update."
  [connection head commit-db]
  (reset! head commit-db)
  (try
    ;; A connection released meanwhile stays released.
    (swap! (:wrapped-atom connection) #(if (= :released %) % commit-db))
    (catch #?(:clj Throwable :cljs :default) error
      ;; Only a failure AFTER the value was set is a watch's. If the connection
      ;; does not hold the committed db (a validator on the wrapped atom refused
      ;; it), the head was not published and that is not ours to hide.
      ;; A connection released meanwhile did hold it: `:released` only ever
      ;; replaces a published value.
      (let [held @(:wrapped-atom connection)]
        (when-not (or (identical? commit-db held) (= :released held))
          (throw error)))
      (try
        (log/error :datahike/connection-watch-error
                   {:commit-id (get-in commit-db [:meta :datahike/commit-id])
                    :error error})
        (catch #?(:clj Throwable :cljs :default) _ nil))))
  nil)

#?(:clj
   (defn rebuild-secondary-indices!
     "Rebuild each index of `idents`, shown as :building, from the primary index.
      Runs in the background, through `writer`."
     [writer idents]
     (doseq [ident idents]
       (log/trace :datahike/secondary-index-backfill {:ident ident})
       (go
         ;; The delta journal that covered transactions
         ;; after the stored boundary died with the
         ;; previous process. Re-anchor the boundary at
         ;; this head first so the scan picks those
         ;; datoms up from the primary index; only
         ;; transactions after this point are journaled.
         (let [reset-result (<! (-dispatch! writer
                                            {:op 'reset-secondary-index-build-boundary!
                                             :args [ident]}))
               build-result (if (map? reset-result)
                              (<! (-dispatch! writer
                                              {:op 'build-secondary-index!
                                               :args [ident]}))
                              reset-result)]
           (if-not (map? build-result)
             (log/warn :datahike/secondary-index-recovery-failed
                       {:ident ident :error build-result})
             (let [install-result
                   (<! (-dispatch! writer
                                   {:op 'install-secondary-index!
                                    :args [build-result]}))]
               (when-not (map? install-result)
                 (log/warn :datahike/secondary-index-recovery-failed
                           {:ident ident :error install-result})
                 (w/finish-secondary-index-build! build-result)))))))))

(defn- publish-fast-forward!
  "Install the head a fast-forward has written and tell the commit listeners.
   Returns an error if the connection refused the value."
  [connection head {:keys [db-before db-after]}]
  (try
    (publish-head! connection head db-after)
    (notify-commit-listeners!
     connection
     {:type :datahike/commit
      :fast-forward? true
      :store-id (ds/canonical-store-id (:store db-after) (get-in db-after [:config :store]))
      :branch (get-in db-after [:config :branch])
      :commit-id (get-in db-after [:meta :datahike/commit-id])
      :parent-commit-ids (or (get-in db-after [:meta :datahike/parents]) #{})
      :max-tx (:max-tx db-after)
      :tx-count 0
      :db-before db-before
      :db-after db-after
      :tx-reports []})
    nil
    (catch #?(:clj Throwable :cljs :default) e e)))

(defn- notify-transaction-listeners!
  "A transaction listener observes an applied transaction and cannot veto it.
   In particular its failure must not strand the public transaction promise."
  [connection report]
  (doseq [[key callback] (some-> (:listeners (meta connection)) deref)]
    (try
      (callback report)
      (catch #?(:clj Throwable :cljs :default) error
        (try
          (log/error :datahike/transaction-listener-error {:key key :error error})
          (catch #?(:clj Throwable :cljs :default) _ nil)))))
  nil)

(def retryable-ops
  "Operations a head conflict may re-apply on the caller's behalf.

   `transact!` and `load-entities` are functions of `db -> report`: re-applying
   them to a newer head is the same operation against a newer world, which is
   what the caller asked for.

   `merge!` is deliberately absent. It carries EXPLICIT parents, so re-applying it
   against a head that moved would silently change what the merge means; that
   conflict belongs to the caller. Async ops never reach here — they write no
   head."
  #{'transact! 'load-entities})

(defn- fail-queued-invocations!
  "Deliver `e` to every invocation still sitting in a CLOSED `queue`.

      Closing a core.async channel does not discard its buffer, and nothing takes
      from the transaction queue except the loop that is about to die. Without
      this, those callers deref a promise-chan nobody ever delivers or closes — a
      permanent hang with no diagnostic, which is strictly worse than the error
      they should have got. (`-dispatch!` only covers callers who arrive AFTER
      the closure; these were already inside.)"
  [queue e]
  (loop []
    (when-let [{:keys [callback]} (poll! queue)]
      (put! callback e)
      (recur))))

#?(:clj
   (defn- apply-avet-write [runtime op-fn old args bindings op]
     (let [run (fn []
                 (let [raw (::raw-write-fn (meta op-fn))
                       report (apply (or raw op-fn) old args)
                       proposed (avet-runtime/normalize-report runtime report op)]
                   ;; Keep predicate evaluation inside the caller's bindings,
                   ;; just as the original wrapped operation did.
                   (if (or raw (not= (select-keys (:db-after report) [:avet-build :avet-build-result])
                                     (select-keys (:db-after proposed) [:avet-build :avet-build-result])))
                     (txp/check-report proposed)
                     proposed)))]
       (if bindings (with-bindings* bindings run) (run)))))

#?(:clj
   (defn- check-avet-installs! [owner txs]
     (doseq [[report] txs :let [token (::avet-install-token report)] :when token]
       (avet-coordinator/check-install! owner token))))

#?(:clj
   (defn- enqueue-avet-cancel! [runtime queue generation]
     (let [callback (promise-chan)]
       (try
         (if (put! queue {:op 'cancel-avet-build! :args [generation :build-failed]
                          :callback callback})
           (go (when (instance? Throwable (<! callback))
                 (avet-runtime/fail-generation! runtime generation :cancel-rejected)))
           (avet-runtime/fail-generation! runtime generation :dispatch-failed))
         (catch Throwable enqueue-error
           ;; In particular, pending-put overflow throws AssertionError rather
           ;; than returning false. This helper runs inside writer error paths:
           ;; failed best-effort cancellation must not hide the original error
           ;; or bypass its callback/shutdown handling.
           (avet-runtime/fail-generation! runtime generation :dispatch-failed)
           (log/warn :datahike/avet-cancel-enqueue-failed
                     {:generation generation :message (ex-message enqueue-error)}))))))

#?(:clj
   (defn- reject-avet-installs! [runtime owner queue txs]
     (when runtime
       (avet-coordinator/invalidate! owner)
       (avet-runtime/invalidate! runtime)
       (doseq [[report] txs :let [token (::avet-install-token report)] :when token]
         (avet-coordinator/abort-install! owner token true)
         (enqueue-avet-cancel! runtime queue (::avet-generation report))))))

#?(:clj
   (defn- committed-avet! [runtime owner queue commit-db txs]
     (when runtime
       (try
         (let [start (avet-runtime/committed! runtime commit-db (mapv first txs))]
           (avet-coordinator/after-commit! owner commit-db start))
         (catch Throwable hook-error
           ;; Publication already succeeded. Background failures never alter
           ;; the durable transaction outcome, including cleanup failures.
           (log/error :datahike/avet-commit-hook-failed {:error hook-error})
           (try
             (avet-coordinator/invalidate! owner)
             (try
               (avet-runtime/invalidate! runtime)
               (finally
                 (doseq [[report] txs :let [token (::avet-install-token report)] :when token]
                   (avet-coordinator/abort-install! owner token true))
                 ;; Cancel only the generation in this durable group, never a
                 ;; newer speculative begin that may already be queued.
                 (when-let [id (get-in commit-db [:avet-build :id])]
                   (enqueue-avet-cancel! runtime queue id))))
             (catch Throwable cleanup-error
               (log/error :datahike/avet-commit-hook-cleanup-failed {:error cleanup-error}))))))))

#?(:cljs
   (defn- checked-attempt [op-fn db args]
     (pa/async
      (let [report (dt/delivered! (pa/await (apply op-fn db args)) {:op :transact/evaluation})]
        (pa/await (txp/check-report report true))))))

;; The loops of `create-thread` are `go` blocks, and each compiles to one JVM
;; method of at most 64 KB. What does not park belongs in functions like the
;; following. Log calls count too: what they expand to depends on the version of
;; `replikativ/logging`, which an application may choose.

(defn- warn-queue-pressure! [id message queue-buffer size]
  (log/warn id message {:count (count queue-buffer) :size size}))

#?(:clj
   (defn- crash-writer!
     "Close the `queues` of the transaction loop after the Error `e`, answer what
      waits in them, and throw it. A dead loop with open queues would accept
      further transactions whose callers wait forever."
     [writer-down? deferred transaction-queue retry-queue queues e]
     (reset! writer-down? true)
     (run! close! queues)
     (some-> @deferred :callback (put! e))
     (fail-queued-invocations! transaction-queue e)
     (fail-queued-invocations! retry-queue e)
     (throw e)))

(defn- unknown-op [op write-fn-map]
  (ex-info (str "This writer has no operation `" op "`. It supports: "
                (str/join ", " (sort (map str (keys write-fn-map))))
                ". A remote writer older than the client is the usual cause.")
           {:type :writer/unknown-op
            :op op
            :supported (set (keys write-fn-map))}))

(declare default-write-fn-map)

(defn- failure-context
  "Only fixed diagnostics go to the log. A remote caller can supply the
   operation name, and a transaction function can put its input in the error."
  [stage op e]
  (cond-> {:stage stage
           :error-class #?(:clj (.getName (class e))
                           :cljs (if (ex-data e) "ExceptionInfo" "Error"))}
    op (assoc :op (or (some-> (find default-write-fn-map op) key) :other))))

(defn- report-write-error!
  "Log that an operation failed and tell its caller."
  [connection {:keys [op callback] :as invocation} e]
  (log/error :datahike/write-error "Writer operation failed. See the caller's exception for details"
             (failure-context :invoke op e))
  (put! callback
        #?(:cljs e
           ;; An NPE from INSIDE an op is still most often a
           ;; released connection, so the hint stays — but as
           ;; a hint, not a rewrite. It used to replace the
           ;; exception outright, on a guess its own comment
           ;; admitted to ("take a guess"), which meant every
           ;; unrelated NPE arrived wearing that explanation
           ;; and the real stack trace only in `:error`.
           :clj (if (= (type e) NullPointerException)
                  (ex-info (str "NullPointerException during `" op "`. If this connection's "
                                "database was deleted or released elsewhere, that is the "
                                "usual cause; otherwise see :error for the original.")
                           {:type       :writer-error-during-invocation
                            :op         op
                            :invocation (dissoc invocation :bindings)
                            :connection connection
                            :error      e}
                           e)
                  e))))

(defn- fast-forward-answer
  "What the caller of a fast-forward gets for its result `v`."
  [v moved? publish-error branch op]
  (cond
    publish-error publish-error
    moved? (with-meta v nil)
    (nil? v)
    (ex-info "The fast-forward failed in a way that could not be reported."
             {:type :writer-no-result :op op})
    (= :konserve/revision-mismatch (:type (ex-data v)))
    (ex-info "The branch head moved during the fast-forward, so it was not applied."
             {:type :datahike/head-conflict
              :branch branch
              :op op
              :error v})
    :else v))

#?(:clj
   (defn- finish-build-guards!
     "Release the GC guards of background secondary builds that `txs` install."
     [txs]
     (doseq [[tx-report _] txs
             :let [build-guard (:secondary-index-build-guard tx-report)]
             :when build-guard]
       (w/finish-secondary-index-build! build-guard))))

(defn- publish-commit!
  "Make the durable `commit-db` visible for the group `txs` that it stands for,
   and tell the commit listeners. Returns `[report callback]` for each of them.
   `db` is what was committed."
  [{:keys [head journal-owner avet-runtime avet-coordinator transaction-queue]}
   connection commit-db db txs commit-time build-cleanup-complete?]
  (let [commit-id (get-in commit-db [:meta :datahike/commit-id])
        ;; Finalize once, then hand these SAME report
        ;; values to both the durable-batch listener and
        ;; each transaction's caller. This preserves
        ;; transaction boundaries while making every
        ;; :db-after the head that actually landed.
        finalized-txs
        (mapv (fn [[tx-report callback]]
                [(-> tx-report
                     (dissoc :datahike.backfill.capture/retired ::avet-install-token ::avet-generation
                             :datahike/merge-parents)
                     (assoc-in [:tx-meta :db/commitId] commit-id)
                     (assoc :db-after commit-db))
                 callback])
              txs)
        tx-reports (mapv first finalized-txs)]
    #?(:clj (committed-avet! avet-runtime avet-coordinator transaction-queue commit-db txs))
    (log/trace :datahike/commit-time {:duration-ms commit-time})
    (metrics/commit! (:config db)
                     commit-time
                     (count txs)
                     (reduce + 0 (map (comp count :tx-data first) txs)))
    ;; The head is durable now, so the background build's
    ;; pin can be released. Do this BEFORE publishing
    ;; `commit-db` through the connection or callback:
    ;; observing :ready must mean its GC lifecycle is
    ;; finished, not merely that cleanup is about to run
    ;; in the commit loop's `finally`.
    #?(:clj (finish-build-guards! txs))
    (reset! build-cleanup-complete? true)
    #?(:clj
       (doseq [[tx-report _] txs]
         (capture/finish! journal-owner tx-report)))
    (publish-head! connection head commit-db)
    ;; This is the one exact durable-commit boundary. A
    ;; drained group may contain many transaction reports,
    ;; but commit! wrote one immutable commit and flipped
    ;; one branch head. Transaction listeners cannot infer
    ;; that grouping because every report below receives
    ;; the same final db-after and commit id.
    (notify-commit-listeners!
     connection
     {:type :datahike/commit
      :store-id (ds/canonical-store-id
                 (:store commit-db)
                 (get-in commit-db [:config :store]))
      :branch (get-in commit-db [:config :branch])
      :commit-id commit-id
      :parent-commit-ids
      (or (get-in commit-db [:meta :datahike/parents]) #{})
      :max-tx (:max-tx commit-db)
      :tx-count (count txs)
      ;; Rich process-local view. Attaching these is
      ;; cheap: the writer already retains them until
      ;; callers are notified. Consumers that keep the
      ;; event also keep the immutable DB values alive.
      :db-before (:db-before (first tx-reports))
      :db-after commit-db
      :tx-reports tx-reports})
    finalized-txs))

(defn- settle-head-conflict!
  "The commit of the group `txs` lost against another writer. Hand each
   invocation back to the transaction loop, or tell its caller about `e`."
  [{:keys [retries retry-queue writer-down?]} db txs e]
  (log/warn :datahike/head-conflict
            {:branch (:branch (:config db)) :transactions (count txs)})
  ;; EXACTLY ONE outcome per invocation: it is either
  ;; handed back for replay or its caller is told.
  ;; Never both — the caller is still waiting on that
  ;; one callback.
  (doseq [[_ callback _ _ invocation] txs]
    (let [attempt (inc (get invocation :datahike/attempt 0))
          op      (:op invocation)]
      (if (and (contains? retryable-ops op)
               (<= attempt retries)
               invocation
               ;; A retry is only worth queueing while
               ;; a loop remains to drain it. `put!`
               ;; alone cannot tell us that — it
               ;; returns true on an OPEN channel
               ;; whatever its buffer state — so the
               ;; flag is the real check and the `put!`
               ;; below is the last line of defence for
               ;; the narrow race where the writer goes
               ;; down between the two: `put!` returns
               ;; false on a CLOSED channel, and a
               ;; dropped invocation whose caller is
               ;; still holding the callback is exactly
               ;; the permanent hang we are closing.
               (not @writer-down?)
               (put! retry-queue
                     (assoc invocation :datahike/attempt attempt)))
        (do
          (metrics/head-conflict! (:config db) :retried)
          (log/trace :datahike/head-conflict-retry {:op op :attempt attempt}))
        (do
          (metrics/head-conflict! (:config db) :failed)
          (put! callback
                (ex-info (str "The branch head moved while this transaction was being "
                              "prepared, so it was NOT applied — another writer committed "
                              "first. Nothing was lost and nothing partially applied; "
                              "re-read and transact again.")
                         {:type    :datahike/head-conflict
                          :branch  (:branch (:config db))
                          :op      op
                          :attempt attempt
                          :error   e})))))))

;; The transaction loop goes on from the databases it hands to the commit loop, and a commit
;; settles the indexes of the database it writes: changes that a root held for the nodes
;; below it go into new nodes. What was derived from an index before that still names the old
;; nodes. If it were committed afterwards, it would bring them back when a collection may have
;; deleted them already, because the head between the two does not need them. So the loops
;; take turns: a transaction is applied and queued, or a commit takes all that are queued and
;; flushes the last. The commit writes while transactions go on, from the flushed database.
;; So the function of a transaction must not wait for another transaction.
;;
;; One token goes round. `:free` offers it to both loops, `:for-commit` to the commit loop.

(defn- new-turn []
  {:free (doto (chan 1) (put! true)) :for-commit (chan 1)
   :owner (atom nil) :committing? (atom false) :flushed (atom nil)})

(defn- take-turn!
  "A channel that delivers when it is the turn of `loop-id`. Follow it with `has-turn!`."
  [{:keys [free for-commit]} loop-id]
  (if (= :commit loop-id)
    (go (first (alts! [for-commit free])))
    free))

(defn- has-turn! [{:keys [owner committing?]} loop-id]
  (when (= :commit loop-id) (reset! committing? true))
  (reset! owner loop-id))

(defn- end-turn!
  "Ends the turn of `loop-id`. Without effect if it does not have it."
  [{:keys [free owner]} loop-id]
  (when (compare-and-set! owner loop-id nil)
    (put! free true)))

(defn- flushed!
  "Ends the turn of the commit loop, which flushed `db`, with `flushed` as the result."
  [turn db flushed]
  (reset! (:flushed turn) [db flushed])
  (end-turn! turn :commit))

(defn- as-flushed
  "`db` as the last commit flushed it, if it is the one."
  [{:keys [flushed]} db]
  (if-let [[from to] @flushed]
    (w/carry-indexes db from to)
    db))

(defn- flush-rejected!
  "The commit loop's last flush was not published. The nodes it wrote are of no commit and can
   be collected, so no transaction may go on from it."
  [{:keys [flushed]}]
  (reset! flushed nil))

(defn- commit-first!
  "Ends the turn of the transaction loop after it queued a transaction. The next turn is the
   commit loop's unless it is still writing a commit: a transaction is not to wait until the
   one after it is applied."
  [{:keys [for-commit owner committing?]}]
  (when (and (not @committing?) (compare-and-set! owner :transact nil))
    (put! for-commit true)))

(defn- commit-ended! [{:keys [committing?]}]
  (reset! committing? false))

(defn create-thread
  "Creates new transaction thread.

   `shared?` selects the safe shared-ownership mode: the branch head is re-read
   before a batch is applied and conditionally published. With exclusive
   ownership this JVM keeps the head in memory. See [[create-writer]]."
  [connection write-fn-map transaction-queue-size commit-queue-size commit-wait-time
   shared? {:keys [max-batch retries backoff journal-owner avet-runtime avet-coordinator head]
            :or   {max-batch MAX_SHARED_WRITER_BATCH
                   retries   MAX_HEAD_CONFLICT_RETRIES
                   backoff   DEFAULT_HEAD_CONFLICT_BACKOFF_MS}}]
  (let [journal-owner #?(:clj (or journal-owner (atom {})) :cljs nil)
        head (or head (atom nil))
        ;; `create-writer` refuses a larger shared batch; a direct caller of
        ;; this function gets the bound applied instead of a stalled writer.
        max-batch (if shared? (min max-batch MAX_SHARED_WRITER_BATCH_LIMIT) max-batch)
        transaction-queue-buffer    (buffer transaction-queue-size)
        transaction-queue           (chan transaction-queue-buffer)
        commit-queue-buffer         (buffer commit-queue-size)
        commit-queue                (chan commit-queue-buffer)
        ;; Non-streaming only: the commit loop signals here after each batch
        ;; has landed in storage. The transaction loop waits for that signal
        ;; before it re-reads the head for the next transaction — otherwise a
        ;; second transaction could re-read a head that does not yet contain
        ;; the first one and silently drop it. It also holds batches to one
        ;; commit, which is what makes the head cid we hand the commit loop
        ;; (below) exactly the head that transaction was applied to.
        commit-done                 (chan)
        ;; A flush that has to wait works on copies of the indexes, so the next
        ;; transaction has to go on from the db that was committed.
        #?@(:cljs [buffered? (w/suspending-flush? @(:wrapped-atom connection))
                   wait-for-commit? (or shared? buffered?)])
        ;; Invocations handed BACK by the commit loop after a head conflict, for
        ;; the transaction loop to re-apply against a freshly read head. A
        ;; dedicated channel rather than re-queueing onto transaction-queue:
        ;; core.async is FIFO, so a re-queued transaction would land BEHIND work
        ;; that arrived after it, and under repeated conflicts could be starved by
        ;; a steady stream of new writes. Bounded by the batch size — only a
        ;; committing group can conflict, and a group is at most one batch.
        retry-queue-buffer          (buffer (max 1 max-batch))
        retry-queue                 (chan retry-queue-buffer)
        ;; Set before the fatal path closes anything. A retry is only worth
        ;; queueing while a loop remains to drain it, and there is no
        ;; non-destructive way to ask a core.async channel whether it is closed —
        ;; `poll!` would CONSUME an invocation to find out.
        writer-down?                (atom false)
        ;; Owned solely by the commit loop. A single evaluation batch can
        ;; be drained as several groups. Reject every descendant of a
        ;; rejected group until the evaluator supplies a fresh basis.
        rejected-batch              (volatile! nil)
        ;; Reports handed to the commit loop that it has not finished with. An
        ;; exclusive writer owes no commit-done signals, so this is what a
        ;; fast-forward waits on.
        uncommitted                 (atom 0)
        ;; A fast-forward that found transactions before it in the retry queue.
        ;; Taken once those are through, before anything submitted after it.
        deferred                    (atom nil)
        turn                        (new-turn)
        loop-state {:head head :transaction-queue transaction-queue :retry-queue retry-queue
                    :writer-down? writer-down? :retries retries :journal-owner journal-owner
                    :avet-runtime avet-runtime :avet-coordinator avet-coordinator}]
    [transaction-queue commit-queue
     (#?(:clj thread-try :cljs try)
      S
      (do
        ;; processing loop
        (go-try S
         ;; delay processing until the writer we are part of in connection is set
                ;; ...or until the connection is released without ever having
                ;; shown it to us: a connect that lost the publication race
                ;; discards its connection at once, and this loop would poll a
                ;; :released atom forever.
                (while (let [db @(:wrapped-atom connection)]
                         (and (nil? @head) (not= :released db) (not (:writer db))))
                  (<! (timeout 10)))
                (when-not @head
                  (let [db @(:wrapped-atom connection)]
                    (when (not= :released db) (reset! head db))))
                ;; Released before we started: there is no database to apply
                ;; anything to. Close the queue ourselves rather than rely on
                ;; the releaser having got that far, and answer whatever was
                ;; already queued, so the loop below ends on its first take
                ;; instead of applying an operation to :released.
                (when-not @head
                  (close! transaction-queue)
                  (fail-queued-invocations!
                   transaction-queue
                   (ex-info "Writer is shut down (its connection was released before it started); release and reconnect."
                            {:type :writer-shut-down})))
                ;; needs-reload? — has our previous batch committed, so the head
                ;;   must be re-read before applying anything else? INVARIANT:
                ;;   needs-reload? is true exactly when pending is 0, so a failed
                ;;   reload can never strand undrained commit-done signals.
                ;;   `close-batch` below is the ONLY place that sets it true with
                ;;   a drain, which is what keeps the two in step.
                ;; pending    — transactions enqueued for commit but not yet
                ;;   confirmed; the number of commit-done signals we still owe a
                ;;   take. Bounded by MAX_SHARED_WRITER_BATCH.
                (loop [old (latest-db connection head)
                       needs-reload? true
                       pending 0
                       replay-left 0]
                  (end-turn! turn :transact)
                  ;; THE WHOLE BATCHING POLICY, in one place and BEFORE we can
                  ;; park on an empty queue. A batch stays open only while there
                  ;; is queued work to chain onto it and it is under the bound;
                  ;; the moment either stops holding we wait for it to land and
                  ;; re-arm the head read.
                  ;;
                  ;; Deciding this per-arm instead is what makes it wrong: the
                  ;; arms that neither commit nor close (a rejected transaction,
                  ;; an async op) would leave a batch open across the park on
                  ;; `<?- transaction-queue`, and the next transaction — seconds
                  ;; or hours later — would skip the head read and clobber
                  ;; whatever another process committed in between. Bounding a
                  ;; batch by COUNT is not enough; it has to be bounded in TIME,
                  ;; and "about to wait for work" is that boundary.
                  ;;
                  ;; Only this loop takes from transaction-queue, so a count seen
                  ;; here cannot shrink under us — an open batch is closed early
                  ;; at worst, never left open wrongly.
                  (if (and #?(:clj shared? :cljs wait-for-commit?)
                           (pos? pending)
                           (zero? replay-left)
                           (or #?(:cljs buffered?) (>= pending max-batch)
                               (pos? (count retry-queue-buffer))
                               (zero? (count transaction-queue-buffer))))
                    (do
                      ;; One signal per COMMITTED TRANSACTION, so this balances
                      ;; however the commit loop grouped them into commits.
                      (loop [n pending]
                        (when (pos? n)
                          (<! commit-done)
                          (recur (dec n))))
                      ;; Resume from the COMMITTED db, not a report db: its meta
                      ;; carries the cid the commit loop just wrote, which is what
                      ;; lets the next reload recognise an unmoved head and skip
                      ;; rebuilding. Safe — `reset! connection commit-db` happens
                      ;; before the signals we just took.
                      (recur (latest-db connection head) true 0 0))
                    ;; Snapshot the retry count only after the previous batch
                    ;; drained. Replay that FIFO prefix together. If A conflicts
                    ;; again while B is still waiting, the new retry of A must
                    ;; follow B's current attempt and precede B's next one.
                    (if-let [{:keys [op args callback bindings] :as invocation}
                             (or (when (or (pos? replay-left) (and (zero? pending) (pos? (count retry-queue-buffer))))
                                   (let [inv (poll! retry-queue)
                                         n   (get inv :datahike/attempt 1)]
                                     ;; BACKOFF, exponential and JITTERED, before
                                     ;; re-applying. Zero would put every attempt
                                     ;; back inside the contention window that just
                                     ;; rejected it, so a writer that lost one race
                                     ;; loses all of its retries. The jitter matters
                                     ;; as much as the delay: without it two writers
                                     ;; back off by the same amount and collide again
                                     ;; in lockstep. Waiting HERE rather than in the
                                     ;; commit loop keeps the commit loop free to
                                     ;; drain other groups meanwhile.
                                     ;; The shift is CAPPED. `:head-conflict-retries`
                                     ;; is a user number, and `bit-shift-left` on a
                                     ;; long takes its count modulo 64: attempt 65
                                     ;; shifts by 0 and the backoff collapses back to
                                     ;; one unit, while the attempts just below it
                                     ;; ask for a wait measured in millennia. Neither
                                     ;; is a delay anyone chose. 2^16 units is already
                                     ;; far past any useful contention window.
                                     (when (and (zero? pending) (pos? backoff))
                                       (<! (timeout (+ (* backoff (bit-shift-left 1 (min 16 (dec n))))
                                                       (rand-int (inc backoff))))))
                                     inv))
                                 (when-let [inv @deferred]
                                   (reset! deferred nil)
                                   inv)
                                 (<?- transaction-queue))]
                      (do
                        (when (> (count transaction-queue-buffer) (* 0.9 transaction-queue-size))
                          (warn-queue-pressure! :datahike/tx-queue-pressure "Transaction queue buffer >90% full" transaction-queue-buffer transaction-queue-size))
                        (let [replay-left (cond
                                            (pos? replay-left) (dec replay-left)
                                            (:datahike/attempt invocation) (count retry-queue-buffer)
                                            :else 0)
                              install? (= op 'try-install-avet-build!)
                              fast-forward? (or (= op 'fast-forward!) (= op 'compare-and-fast-forward!))
                              drain? (and (or install? fast-forward?) (pos? pending))
                              _ (when drain?
                                  (loop [n pending]
                                    (when (pos? n) (<! commit-done) (recur (dec n)))))
                              ;; An exclusive writer owes no commit-done signals.
                              _ (when (and fast-forward? (not shared?))
                                  (while (and (pos? @uncommitted) (not @writer-down?))
                                    (<! (timeout 1))))
                              old (if (or drain? (and fast-forward? (not shared?)))
                                    (latest-db connection head)
                                    old)
                              needs-reload? (or drain? needs-reload?)
                              pending (if drain? 0 pending)
                              ;; Transactions submitted before it lost their
                              ;; batch to a head conflict: they go first.
                              defer? (and fast-forward? (pos? (count retry-queue-buffer)))
                              ;; The invocation remains owned here while the
                              ;; prior speculative batch drains completely.
                              ;; SHARED: another process may have committed
                              ;; to this branch since our last transaction, so the
                              ;; db we hold is not necessarily the head. Re-read it
                              ;; (one storage read) and apply on top of that. Safe
                              ;; to read here because the previous transaction's
                              ;; commit has already landed — see commit-done below.
                              ;;
                              ;; A failed read is surfaced to THIS caller and not
                              ;; retried. An EXCEPTION must not escape the loop
                              ;; either: that would kill it without closing
                              ;; transaction-queue, so every later -dispatch! would
                              ;; still enqueue successfully and hang forever. And
                              ;; retrying here would block every queued transaction
                              ;; unboundedly on a raise
                              ;; (:branch-head-does-not-exist-in-store) that cannot
                              ;; tell a storage hiccup from a deleted database —
                              ;; retry belongs in the konserve backend.
                              ;;
                              ;; An ERROR is a different thing and is treated the
                              ;; same way the op-apply path below treats it: an
                              ;; AssertionError out of `reload-branch-head` means
                              ;; an invariant about the stored head does not hold,
                              ;; and a writer that keeps committing after that is
                              ;; writing on top of state it has already failed to
                              ;; validate. Close the queues FIRST so later callers
                              ;; fail loudly instead of enqueueing into a dead
                              ;; writer, then crash.
                              ;;
                              ;; Only the FIRST transaction of a batch re-reads
                              ;; the head; the rest chain onto it, exactly as the
                              ;; streaming path chains onto :db-after. See
                              ;; MAX_SHARED_WRITER_BATCH for why that is sound.
                              old (if (or (not shared?) (not needs-reload?) defer?
                                          #?(:cljs (connections/invalidated? connection)))
                                    old
                                    (try (let [;; A collection checks the store header
                                               ;; BEFORE the head it starts from is
                                               ;; re-read and decoded (`gc-storage!`
                                               ;; checks it again itself).
                                               _ (when (= op 'gc-storage!)
                                                   (<?- (sh/recheck! (:store old) {:sync? false})))
                                               reloaded (<?- (w/reload-branch-head old false))]
                                           #?(:clj (if avet-runtime
                                                     (let [reconciled (avet-runtime/reconcile-db! avet-runtime reloaded)]
                                                       (when (:datahike.backfill.runtime/lost-lineage? reconciled)
                                                         (avet-coordinator/invalidate! avet-coordinator))
                                                       reconciled)
                                                     reloaded)
                                              :cljs reloaded))
                                         (catch #?(:clj Throwable :cljs js/Error) e
                                           (log/error :datahike/head-reload-failed
                                                      "Could not reload the shared head before applying the operation"
                                                      (failure-context :reload op e))
                                           (put! callback e)
                                           #?(:clj (when (instance? Error e)
                                                     (crash-writer! writer-down? deferred transaction-queue retry-queue
                                                                    [transaction-queue commit-queue commit-done retry-queue] e)))
                                           ::reload-failed)))
                              reload-failed? (= ::reload-failed old)
                              ;; Legacy CBOR import can raise the connection's
                              ;; transaction counter outside the writer. Only
                              ;; adopt an increase: the durable connection can
                              ;; lag this exclusive writer's queued snapshots.
                              old (if shared?
                                    old
                                    (let [published-tx (:max-tx (latest-db connection head))]
                                      (if (and published-tx (> published-tx (:max-tx old)))
                                        (assoc old :max-tx published-tx)
                                        old)))
                              ;; The head cid `old` was applied to. Handed to the
                              ;; commit loop so commit! records the right parent
                              ;; without reading the head a SECOND time.
                              ;; Stamp only the opener. Later groups inherit
                              ;; the previous commit or its rejection. The
                              ;; boundary flag is independent of a nil cid.
                              head-cid (when (and shared? needs-reload?)
                                         (get-in old [:meta :datahike/commit-id]))
                              ;; The konserve revision the head was read at, for the
                              ;; commit's fence. Stamped on the SAME transaction as
                              ;; head-cid and for the same reason: it belongs to the
                              ;; head this batch was applied to, and a chained
                              ;; transaction shares it.
                              head-rev (when (and shared? needs-reload?)
                                         (get old ::w/head-revision))

                              op-fn (write-fn-map op)
                              ;; Before the turn: this is for the commit loop to catch up.
                              _     (when (> (count commit-queue-buffer) (/ commit-queue-size 2))
                                      (warn-queue-pressure! :datahike/commit-queue-pressure "Commit queue buffer >50% full" commit-queue-buffer commit-queue-size)
                                      (<! (timeout 50))
                                      ;; `put!` below must find room: with too many puts
                                      ;; waiting it throws, and that would keep the turn.
                                      (while (and (>= (count commit-queue-buffer) commit-queue-size)
                                                  (not @writer-down?))
                                        (<! (timeout 5))))
                              _     (<! (take-turn! turn :transact))
                              _     (has-turn! turn :transact)
                              old   (cond->> old (not reload-failed?) (as-flushed turn))
                              res   (try
                                      ;; Nothing to apply when the head read
                                      ;; failed: `old` is only a sentinel and the
                                      ;; caller already holds that error — which is
                                      ;; also the more useful one, so the
                                      ;; unknown-op check below is skipped rather
                                      ;; than delivering a second error nobody sees.
                                      #?(:cljs (when (connections/invalidated? connection)
                                                 (throw (ex-info "Connection released" {:type :writer-shut-down}))))
                                      (if (or reload-failed? defer?)
                                        :error
                                        (do
                                          ;; The op has to be NAMED before it is
                                          ;; applied. `write-fn-map` is a plain map,
                                          ;; so an op it does not hold gave `nil`
                                          ;; and `(apply nil …)` threw a
                                          ;; NullPointerException — which the
                                          ;; handler below then rewrote as
                                          ;; "connection may have been invalidated,
                                          ;; e.g. through db deletion". A caller
                                          ;; whose only fault was naming an
                                          ;; operation this writer does not have was
                                          ;; sent to look at their storage.
                                          ;;
                                          ;; That is the version-skew case: a newer
                                          ;; client against an older remote writer
                                          ;; sends an op the server has never heard
                                          ;; of. There is no version exchange on
                                          ;; this wire to catch it earlier, so the
                                          ;; honest thing is to say which op is
                                          ;; missing and which exist.
                                          (when-not op-fn
                                            (throw (unknown-op op write-fn-map)))
                                          ;; It would go by a head that is not the
                                          ;; durable one.
                                          (when (and fast-forward? @writer-down?)
                                            (throw (ex-info "Writer is shut down; release and reconnect."
                                                            {:type :writer-shut-down})))
                                          #?(:clj (let [report (capture/prepare-report!
                                                                journal-owner
                                                                (if avet-runtime
                                                                  (apply-avet-write avet-runtime op-fn old args bindings op)
                                                                  (if bindings
                                                                    (with-bindings* bindings apply op-fn old args)
                                                                    (apply op-fn old args))))
                                                        report (if avet-runtime
                                                                 (avet-runtime/prepare-report! avet-runtime report op true)
                                                                 report)]
                                                    (when-let [token (::avet-install-token report)]
                                                      (avet-coordinator/accepted! avet-coordinator token))
                                                    report)
                                             :cljs (if (::suspendable (meta op-fn))
                                                     ;; Keep this turn until evaluation settles. An
                                                     ;; ordinary channel result starts a background task.
                                                     (<?- (dt/pcps->chan (checked-attempt op-fn old args)
                                                                         :transact/evaluation))
                                                     (apply op-fn old args)))))
                              ;; Catch all Throwables to handle AssertionError and other Errors
                              ;; These should crash the writer, but we deliver to callback first to prevent hangs
                                      (catch #?(:clj Throwable :cljs js/Error) e
                                        #?(:clj (when (and install? avet-coordinator)
                                                  (avet-coordinator/abort-install! avet-coordinator (first args) true)
                                                  (when-let [generation (::avet-generation invocation)]
                                                    (enqueue-avet-cancel! avet-runtime transaction-queue generation))))
                                        (report-write-error! connection invocation e)
                                ;; Re-throw Errors (AssertionError, OutOfMemoryError, etc.) to crash the writer
                                ;; Only Exceptions should be handled and allow the writer to continue.
                                ;; CLOSE the queues first: a dead loop with open queues would accept
                                ;; further transacts whose callbacks can never be delivered — every
                                ;; subsequent transact would hang silently instead of failing loudly.
                                        #?(:clj (when (instance? Error e)
                                                  (end-turn! turn :transact)
                                                  (crash-writer! writer-down? deferred transaction-queue retry-queue
                                                                 [transaction-queue commit-queue commit-done retry-queue] e)))
                                        :error))]
                          (cond reload-failed?
                                ;; Resume from the last committed db rather than
                                ;; the sentinel, and NEVER fall through to the
                                ;; commit path below — it would park on a
                                ;; commit-done that no commit will ever signal.
                                ;; pending is 0 here by the loop invariant: we only
                                ;; reload when the previous batch has drained.
                                (recur (latest-db connection head) true 0 0)

                                defer?
                                (do (reset! deferred invocation)
                                    (recur old needs-reload? pending replay-left))

                                ;; Writes the head itself, so nothing may be
                                ;; applied before it has finished.
                                (and fast-forward? (not= res :error))
                                (let [v (<! res)
                                      moved? (and (map? v)
                                                  (not (identical? (:db-before v) (:db-after v))))
                                      publish-error (when moved?
                                                      (publish-fast-forward! connection head v))]
                                  ;; As after a commit that failed: no later
                                  ;; operation may build on a head that is not
                                  ;; known. What is queued finds the queues closed.
                                  (when (= :fast-forward/outcome-unknown (:type (ex-data v)))
                                    (log/error :datahike/writer-shutdown "Fast-forward outcome unknown. Check the head before retrying"
                                               (failure-context :fast-forward op v))
                                    (reset! writer-down? true)
                                    (close! commit-queue)
                                    (close! transaction-queue)
                                    (close! commit-done)
                                    (close! retry-queue))
                                  (put! callback
                                        (fast-forward-answer v moved? publish-error (:branch (:config old)) op))
                                  #?(:clj (when moved?
                                            (rebuild-secondary-indices!
                                             (get-in v [:db-after :writer]) (::w/rebuild (meta v)))))
                                  (cond
                                    (not moved?) (recur old needs-reload? pending replay-left)
                                    shared? (recur (:db-after v) true 0 0)
                                    :else (recur #?(:clj (if avet-runtime
                                                           (avet-runtime/reconcile-db! avet-runtime (:db-after v))
                                                           (:db-after v))
                                                    :cljs (:db-after v))
                                                 false 0 0)))

                                (chan? res)
                                ;; async op, run in parallel in background, no sequential commit handling needed
                                (do
                                  ;; `>!` REFUSES nil, so forwarding a closed `res`
                                  ;; throws inside this bare `go` — which closes the
                                  ;; go's own channel, silently, and the callback is
                                  ;; never delivered. The caller's promise then never
                                  ;; resolves: a HANG, not an error. `res` closes
                                  ;; whenever the op failed in a way `go-try-` could
                                  ;; not turn into a value (a JVM Error, a cljs throw
                                  ;; of a non-js/Error), and `gc-storage` reaches
                                  ;; here on every call.
                                  (go (let [v (<! res)]
                                        (>! callback
                                            (if (nil? v)
                                              (ex-info (str "The " op " operation produced no result"
                                                            " — its channel closed without a value,"
                                                            " which means it failed in a way that"
                                                            " could not be reported.")
                                                       {:error :async/no-result
                                                        :type :writer-no-result
                                                        :op op})
                                              v))))
                                  ;; Async op: nothing committed, so the whole
                                  ;; batch state carries over untouched. It is safe
                                  ;; for this arm to be ignorant of batching — the
                                  ;; check at the top of the loop closes the batch
                                  ;; if this turns out to be the last work there is.
                                  (recur old needs-reload? pending replay-left))

                                (not= res :error)
                                (cond
                                    ;; Same hazard as -dispatch!, one queue further
                                    ;; in: a fatal commit error closes commit-queue
                                    ;; while transaction-queue still holds buffered
                                    ;; invocations, and this loop drains and applies
                                    ;; them before it observes the closure. put!
                                    ;; then returns false, and without this their
                                    ;; callers deref a promise nobody delivers.
                                    ;; Nothing was enqueued, so nothing will be
                                    ;; signalled: leave `pending` alone rather than
                                    ;; owe a take that nothing owes back.
                                  (not (put! commit-queue
                                             [res callback head-cid head-rev
                                                ;; The invocation rides along ONLY
                                                ;; when it could actually be
                                                ;; replayed. It holds the whole
                                                ;; :tx-data, so carrying it for ops
                                                ;; that are never retried — or for a
                                                ;; writer configured not to retry at
                                                ;; all — keeps every queued
                                                ;; transaction's data alive for the
                                                ;; depth of the commit queue, which
                                                ;; defaults to a large number.
                                              (when (and (pos? retries)
                                                         (contains? retryable-ops op))
                                                invocation)
                                              (and shared? needs-reload?)]))
                                  (do #?(:clj (when-let [token (::avet-install-token res)]
                                                (avet-coordinator/abort-install! avet-coordinator token true)))
                                      (put! callback
                                            (ex-info "Writer is shut down (a previous fatal error closed it); release and reconnect."
                                                     {:type :writer-shut-down}))
                                      (recur old needs-reload? pending replay-left))

                                  (not #?(:clj shared? :cljs wait-for-commit?))
                                  (do (commit-first! turn)
                                      (swap! uncommitted inc)
                                      (recur (:db-after res) false 0 0))

                                    ;; Chain onto this transaction's db-after
                                    ;; without re-reading the head, so a batch
                                    ;; becomes ONE commit and ONE head read. The
                                    ;; commit loop commits the LAST db of a batch,
                                    ;; which contains all of them precisely because
                                    ;; they are chained. Whether the batch may stay
                                    ;; open is not decided here — see the top of
                                    ;; the loop.
                                  :else
                                  (do (commit-first! turn)
                                      (recur (:db-after res) false (inc pending) replay-left)))

                                :else
                                ;; Failed op: same as above — no commit, so the
                                ;; batch state is unchanged, and the top of the loop
                                ;; closes the batch if nothing else is queued.
                                (recur old needs-reload? pending replay-left))))
                      ;; Graceful shutdown. Any batch still open was closed by
                      ;; the check at the top of the loop before we could park
                      ;; here, so there is nothing left owed.
                      (do
                        (close! commit-queue)
                        (log/debug :datahike/writer-closed "Writer thread gracefully closed"))))))
        ;; commit loop
        (go-try S
                (loop [tx (<?- commit-queue)
                       ;; last committed cid of OUR branch: nil on the first
                       ;; iteration (commit! falls back to the storage read),
                       ;; threaded through afterwards so ordinary commits skip
                       ;; the per-commit branch-head read (one S3 GET).
                       ;;
                       ;; Non-streaming writers thread it only WITHIN a batch:
                       ;; their head can move under them between batches, so the
                       ;; transaction loop re-reads it and stamps the cid it
                       ;; applied to onto the batch's first transaction. That
                       ;; stamp overrides whatever we threaded; the threaded
                       ;; value carries the rest of the batch. Either way the
                       ;; parent is correct and costs no extra read.
                       last-cid nil
                       ;; The head revision OUR last commit created. Threaded for
                       ;; the same reason as last-cid, and needed for the same
                       ;; case: a batch can produce several commit groups, and
                       ;; after the first lands the head has moved, so the next
                       ;; must fence against what we just wrote rather than the
                       ;; stamp the batch opened with.
                       last-rev nil]
                  (if-not tx
                    #?(:clj (<?- (thread-try S (close-local-resources!
                                                journal-owner avet-coordinator avet-runtime)))
                       :cljs nil)
                    (let [_ (<! (take-turn! turn :commit))
                          _ (has-turn! turn :commit)
                          txs (into [tx] (take-while some?) (repeatedly #(poll! commit-queue)))]
              ;; empty channel of pending transactions
                      (log/trace :datahike/batch-commit {:batch-size (count txs)})
              ;; commit latest tx to disk
                      (let [;; A fresh head can legitimately have no revision or
                            ;; commit id. Mark the boundary independently of both.
                            fresh? (nth tx 5)
                            last-cid (if fresh? (nth tx 2) last-cid)
                            head-rev (when shared? (if fresh? (nth tx 3) last-rev))
                            db (:db-after (first (peek txs)))
                            ;; Set by merge-writer! on the reports of merges.
                            ;; This one commit stands for the whole group.
                            merge-parents (not-empty
                                           (into #{} (mapcat (comp :datahike/merge-parents first)) txs))
                            build-cleanup-complete? (atom false)
                            ;; Set once `commit!` has returned. From then on the
                            ;; group is durable, and no failure below may be
                            ;; read as "the commit did not land".
                            committed? (atom false)]
                        (try
                          (when fresh? (vreset! rejected-batch nil))
                          (let [_ (when-let [failure @rejected-batch] (throw failure))
                                _ (when (or @writer-down?
                                            #?(:cljs (connections/invalidated? connection)))
                                    (throw (ex-info "Writer is shut down; dependent reports cannot commit."
                                                    {:type :writer-shut-down})))
                                _ #?(:clj (check-avet-installs! avet-coordinator txs) :cljs nil)
                                start-ts (get-time-ms)
                                flushed   #(flushed! turn db %)
                                commit-db #?(:clj (<?- (w/commit! db merge-parents false last-cid head-rev flushed))
                                             :cljs (dt/delivered!
                                                    (<?- (w/commit! db merge-parents false last-cid head-rev flushed))
                                                    {:op :commit/result}))
                                _ (reset! committed? true)
                                finalized-txs (publish-commit! loop-state connection commit-db db txs
                                                               (- (get-time-ms) start-ts) build-cleanup-complete?)]
                    ;; notify all processes that transaction is complete
                            (doseq [[tx-report callback] finalized-txs]
                              (>! callback tx-report)))
                          (catch #?(:clj Throwable :cljs js/Error) e
                            (when-not @committed?
                              (flush-rejected! turn)
                              #?(:clj (reject-avet-installs! avet-runtime avet-coordinator transaction-queue txs))
                              (when shared? (vreset! rejected-batch e)))
                            (cond
                              ;; NOT FATAL, and NOT RETRIED. The connection demands
                              ;; fencing and this head has no revision to fence
                              ;; against — a legacy branch head on an upgraded
                              ;; database. Retrying cannot change that (the re-read
                              ;; would find the same revisionless key), and killing
                              ;; the writer turns a migration condition into an
                              ;; outage: every caller after the first would get
                              ;; :writer-shut-down instead of the error that says
                              ;; what to do. Fail this group's callers with the
                              ;; message and keep the writer alive.
                              (and (not @committed?)
                                   (= :datahike/fencing-unavailable (:type (ex-data e))))
                              (do
                                (log/warn :datahike/commit-admission-rejected "Branch head lacks the required fencing revision"
                                          (assoc (failure-context :admission nil e) :transactions (count txs)))
                                (doseq [[_ callback] txs]
                                  (put! callback e)))

                              ;; Only a failure of `commit!` itself is a head
                              ;; conflict. An exception of the same type raised
                              ;; AFTER the commit landed must not hand a durable
                              ;; transaction back to be applied again.
                              (and (not @committed?)
                                   (= :konserve/revision-mismatch (:type (ex-data e))))
                              ;; NOT FATAL. Another writer moved the branch head
                              ;; between our head read and our head write, so this
                              ;; commit did not land — which is the fence doing its
                              ;; job, not the writer breaking. Report it and carry
                              ;; on; the queues stay open and the writer stays
                              ;; alive.
                              ;;
                              ;; The whole GROUP fails together, and correctly: a
                              ;; chained transaction was applied to the previous
                              ;; one's :db-after, so if the first never became
                              ;; durable the rest descend from a db that never
                              ;; existed. Later groups inherit this rejection
                              ;; even if the connection has no cached revision.
                              ;;
                              ;; `connection` is deliberately NOT reset: nothing was
                              ;; committed, so the db this writer holds is still the
                              ;; last one that was.
                              (settle-head-conflict! loop-state db txs e)

                              :else
                              (do
                            ;; Close the queues BEFORE delivering the failed
                            ;; callbacks. Delivering first unblocks the caller
                            ;; while the queues are still open, so a subsequent
                            ;; transact could race into the still-open queue and
                            ;; commit AFTER the fatal error (writer_error_test
                            ;; saw the "dead" writer accept a further write).
                            ;; Closing first makes that transact observe the
                            ;; closed queue and fail loudly (:writer-shut-down).
                                (reset! writer-down? true)
                                (close! commit-queue)
                                (close! transaction-queue)
                            ;; Release a shared-writer transaction loop that is
                            ;; parked on commit-done, or it never observes the
                            ;; closed transaction-queue and never shuts down.
                                (close! commit-done)
                            ;; And the retry queue, which NOTHING else drains once
                            ;; this loop is gone. A head conflict racing a fatal
                            ;; error hands its whole group here; with no loop left,
                            ;; every one of those callers derefs a promise that is
                            ;; never delivered. That is a silent permanent hang, so
                            ;; the queued invocations get the fatal error instead.
                                (close! retry-queue)
                                (fail-queued-invocations! retry-queue e)
                                (doseq [[_ callback] txs]
                                  (put! callback e))
                                (log/error :datahike/writer-shutdown "Commit loop stopped. Check the head before retrying"
                                           (assoc (failure-context (if @committed? :publish :commit) nil e)
                                                  :transactions (count txs)))
                            ;; Re-throw Errors (AssertionError, OutOfMemoryError, etc.) to crash the writer
                            ;; The loop ends here, so it also answers what is still queued.
                                #?(:clj (when (instance? Error e)
                                          (let [queued (into [] (take-while some?) (repeatedly #(poll! commit-queue)))]
                                            (reject-avet-installs! avet-runtime avet-coordinator transaction-queue queued)
                                            (doseq [[_ callback] queued]
                                              (put! callback e))
                                            (finish-build-guards! queued))
                                          (throw e))))))
                          (finally
                            (end-turn! turn :commit)
                            ;; A background secondary build holds a GC guard
                            ;; until the commit that publishes its ready key-map
                            ;; has either landed or definitively failed.
                            (when-not @build-cleanup-complete?
                              #?(:clj (finish-build-guards! txs)))))
                        ;; Signalled AFTER the head flip (or after the failure
                        ;; path closed everything), so the transaction loop's
                        ;; next head read sees this commit.
                        ;;
                        ;; ONE SIGNAL PER TRANSACTION, not per commit: how this
                        ;; loop groups queued transactions into commits is its own
                        ;; business and the transaction loop cannot predict it, so
                        ;; counting commits would leave the two sides out of step
                        ;; — a permanently parked writer if we under-signal, and a
                        ;; growing pile of pending puts if we over-signal. Puts
                        ;; are capped at 1024 and THROW past it; a shared batch
                        ;; is at most MAX_SHARED_WRITER_BATCH_LIMIT, which keeps
                        ;; the count within that.
                        (if #?(:clj shared? :cljs wait-for-commit?)
                          (dotimes [_ (count txs)]
                            (put! commit-done true))
                          (swap! uncommitted - (count txs)))
                        (<! (timeout commit-wait-time))
                        (commit-ended! turn)
                        (recur (<?- commit-queue)
                               ;; Non-throwing read, for two reasons that meet
                               ;; here: `@connection` routes through `deref-conn`,
                               ;; which throws once the connection is released
                               ;; (`release` marks it released before shutting the
                               ;; writer down, so closing the queue unparks the
                               ;; `<?-` above and this argument would then deref an
                               ;; already-released connection — #929); and on a
                               ;; SHARED connection it would additionally
                               ;; round-trip to storage. The wrapped atom holds the
                               ;; same value with neither hazard, for both writers.
                               (get-in (latest-db connection head) [:meta :datahike/commit-id])
                               ;; The revision our commit just created, read off the
                               ;; db `commit!` handed back rather than from storage —
                               ;; the write returned it, which is the whole point of
                               ;; asking for it.
                               (get (latest-db connection head) ::w/head-revision)))))))))]))

(defn- with-tx-pred
  "Wrap a report-producing write-fn so a store-level tx-pred (if registered)
   runs on the fully-resolved report before it is enqueued for commit. The
   tx-pred throws an Exception (NOT an Error/AssertionError) to abort — the
   transaction loop's Exception path then rejects the tx, delivers the error to
   the caller, and never enqueues a commit (nothing persists, chain unchanged).
   Ungoverned stores pay a single map lookup. EXPERIMENTAL/internal seam."
  [write-fn]
  (with-meta (fn [old & args]
               (txp/check-report (apply write-fn old args)))
    {::raw-write-fn write-fn}))

#?(:cljs
   (def ^:no-doc suspendable-transact
     ;; This operation owns its queue turn until the expression completes.
     ;; Ordinary channel-returning operations still run in the background.
     (with-meta w/transact-async {::suspendable true})))

#?(:cljs
   (def ^:no-doc suspendable-merge
     ;; Reads the heads of the branches it merges before it is applied.
     (with-meta w/merge-writer! {::suspendable true})))

;; public API to internal mapping
(def default-write-fn-map {'transact!     #?(:clj (with-tx-pred w/transact!) :cljs suspendable-transact)
                           'load-entities (with-tx-pred w/load-entities)
                           ;; import-internal; see writing/load-entities-migrating
                           'load-entities-migrating (with-tx-pred w/load-entities-migrating)
                           ;; async operations that run in background — NOT report
                           ;; producers, must not be wrapped (they return channels)
                           'gc-storage!   gc/gc-storage!
                           ;; The scan is asynchronous; install/delta replay is
                           ;; a short serialized report-producing operation.
                           #?@(:clj ['build-secondary-index! w/build-secondary-index!
                                     'install-secondary-index! w/install-secondary-index!
                                     'cancel-secondary-index-build!
                                     w/cancel-secondary-index-build!
                                     ;; Recovery re-anchors the snapshot boundary
                                     ;; before rebuilding (see connector).
                                     'reset-secondary-index-build-boundary!
                                     w/reset-secondary-index-build-boundary!])
                           ;; merge with multi-parent commit tracking
                           'merge! #?(:clj (with-tx-pred w/merge-writer!) :cljs suspendable-merge)
                           ;; runs the tx-preds itself, before it writes the head
                           'fast-forward! w/fast-forward!
                           'compare-and-fast-forward! w/compare-and-fast-forward!
                           ;; bulk import: indexes built outside, substituted here.
                           ;; NOT wrapped — its :tx-data is empty by construction,
                           ;; so a tx-pred has nothing to judge (see w/publish-built-db!)
                           'publish-built-db! w/publish-built-db!
                           ;; NOT wrapped either: no datoms (see w/recount-indices!)
                           'recount-indices! w/recount-indices!})

(defmulti create-writer
  "Create the writer described by the connection's `:writer` config.

   The `:self` backend (the default, `{:backend :self}`) transacts in this JVM
   and takes these options:

   - `:writer-ownership` (default `:shared`) — `:shared` re-reads the branch
     head from storage before every batch and conditionally publishes it.
     `:exclusive` keeps the branch head in memory when one process owns it.

     COST: one branch-head GET per BATCH (~10-40 ms on S3, ~$0.0000004).
     Transactions that are already queued when one commits are chained onto it
     and share its head read, exactly as the exclusive writer chains onto
     `:db-after` — so a burst of concurrent writers pays a handful of reads, not
     one per transaction, and commit batching is preserved. A caller that waits
     for each transaction before issuing the next has nothing to batch and does
     pay one read per commit.

     The chain is bounded (`MAX_SHARED_WRITER_BATCH`) and never waits for more
     work to arrive, so batching costs no latency. It does widen the window
     between the head read and the commit that lands on it — see the fencing
     note below, which is what actually closes that window.

     This is the safe default because more than one process may accidentally
     hold a writer for the database. The serverless case makes that common:
     each AWS Lambda
     execution environment is a separate JVM that believes it is the only
     writer, and Lambda keeps several of them warm and routes to them
     alternately. With opt-in exclusive ownership, each environment commits from
     its own stale head and silently overwrites the other's transactions.

     Serialisation alone would not cover processes that OVERLAP: the loser's
     head write would simply land last. So the head write is also CONDITIONAL on
     the revision that was read (issue #878) — the commit is rejected rather than
     applied over another process's, and the transaction is re-applied against
     the head that moved. Nothing is lost and nothing is partially applied: what
     a commit writes before the head flip is immutable and content-addressed, so
     a rejected commit leaves collectable orphans, never a dangling pointer.

     Fencing needs a store that can compare-and-set, and konserve reports how far
     a store's guarantee reaches as a domain: `:process` (memory), `:machine`
     (filestore, via an OS advisory lock), `:global` (S3, via `If-Match`). It is
     used where available and skipped where it is not, so single-writer setups
     are unchanged on every backend.

   - `:require-fencing` (default `nil`) — the domain this deployment NEEDS.
     Refuses the connect on a store that cannot fence that far, instead of
     running unfenced. Skipping is silent by design, which is exactly why a
     deployment that depends on fencing should demand it: `:machine` for several
     processes on one host, `:global` for several hosts. A store offering more
     than asked passes. Requires `:writer-ownership :shared`.

   - `:head-conflict-retries` (default `MAX_HEAD_CONFLICT_RETRIES`) — how many
     times a rejected transaction is re-applied against the re-read head before
     its caller is told. `0` reports `:datahike/head-conflict` immediately, which
     is what you want when the caller must see every conflict. Only `transact!`
     and `load-entities` are ever retried: re-running a branch merge against a
     head that moved would silently change what the merge means.

   - `:head-conflict-backoff-ms` (default `DEFAULT_HEAD_CONFLICT_BACKOFF_MS`) —
     base for the jittered exponential backoff between retries. `0` disables the
     wait, which puts every attempt straight back into the window that just
     rejected it.

   - `:max-batch` (default `MAX_SHARED_WRITER_BATCH`) — upper bound on the chain
     described above. At most `MAX_SHARED_WRITER_BATCH_LIMIT` (1024) for a
     shared writer."
  (fn [writer-config _]
    (:backend writer-config)))

(def self-writer-keys
  "Every key the `:self` writer understands. Closed, and checked at
   create-writer: a typo in `:writer-ownership` must not silently ignore a
   caller's ownership choice, especially when `:exclusive` opts into a
   single-process assumption whose failure is silent data loss. A spec cannot do this —
   `s/keys` accepts unqualified keys it does not list."
  #{:backend :writer-ownership :transaction-queue-size :commit-queue-size
    :commit-wait-time :write-fn-map
    :max-batch :head-conflict-retries :head-conflict-backoff-ms
    :require-fencing :backfill-journal :avet-backfill})

#?(:clj
   (defn- avet-options! [options]
     (when-not (and (or (nil? options) (map? options))
                    (every? #{:scratch-directory :journal-bytes :sort-disk-bytes
                              :sort-memory-bytes :max-transaction-bytes} (keys options)))
       (throw (ex-info "Unknown AVET writer options." {:type :invalid-avet-backfill-options})))
     ;; Only deployment budgets cross the writer-config boundary. Internal
     ;; constructors retain explicit options for focused resource-limit tests.
     (let [journal-options (cond-> {}
                             (contains? options :scratch-directory) (assoc :directory (:scratch-directory options))
                             (contains? options :journal-bytes) (assoc :max-bytes (:journal-bytes options))
                             (contains? options :max-transaction-bytes) (assoc :max-frame-bytes (:max-transaction-bytes options)))
           sort-options (cond-> {}
                          (contains? options :scratch-directory) (assoc :directory (:scratch-directory options))
                          (contains? options :sort-disk-bytes) (assoc :max-bytes (:sort-disk-bytes options))
                          (contains? options :sort-memory-bytes) (assoc :window-bytes (:sort-memory-bytes options)))]
       {:runtime {:journal (journal/validate-options! journal-options)}
        :build {:sort (avet-sort/validate-options! sort-options)
                :storage (avet-storage/validate-options! nil)}})))

(defn check-fencing!
  "Raise unless `store` can fence branch-head writes as far as `require-fencing`
   asks. No-op when it asks for nothing.

   A separate fn because `connect` has two paths and only one of them builds a
   writer. Left inside `create-writer`, the check was skipped entirely whenever
   the connection came out of the registry cache — so the SECOND `connect` in a
   process, the one that makes concurrency possible in the first place, was the
   one that ran unchecked."
  [require-fencing writer-ownership store]
  (when require-fencing
    (when-not (contains? (set k/conditional-write-domains) require-fencing)
      (log/raise ":require-fencing must name a conditional-write domain."
                 {:type :invalid-require-fencing
                  :require-fencing require-fencing
                  :known (vec k/conditional-write-domains)}))
    (when (= :exclusive writer-ownership)
      (log/raise ":require-fencing needs :writer-ownership :shared. An exclusive writer keeps the branch head in memory and never re-reads it, so it has no revision to fence against — the option would be silently inert."
                 {:type :fencing-requires-shared-writer}))
    (let [have (k/conditional-write-domain store)]
      (when-not (k/conditional-write? store require-fencing)
        (log/raise (str "This store cannot fence branch-head writes as far as :require-fencing asks, "
                        "so the connection was refused rather than run unfenced.")
                   {:type            :insufficient-conditional-write-domain
                    :required        require-fencing
                    :store-offers    have
                    :note            (if have
                                       "The store fences, but not that far."
                                       "The store cannot compare-and-set at all; concurrent writers would silently overwrite each other.")})))))

(defmethod create-writer :self
  [writer-config connection]
  (let [{:keys [transaction-queue-size commit-queue-size write-fn-map commit-wait-time
                writer-ownership max-batch head-conflict-retries head-conflict-backoff-ms
                require-fencing]
         :as writer-config} (dc/normalize-writer-config writer-config)
        shared? (= :shared writer-ownership)]
    ;; A local writer writes only to a store whose header connect has checked
    ;; (a known format, understood required capabilities). Connect read the
    ;; header moments ago, so it is not read again here.
    (sh/assert-opened! (:store @(:wrapped-atom connection)) "A local writer")
    #?(:clj (journal/validate-options! (:backfill-journal writer-config))
       :cljs (when (contains? writer-config :backfill-journal)
               (log/raise "Backfill scratch journals require a JVM local writer."
                          {:type :backfill-journal-unsupported-platform})))
    #?(:clj (avet-options! (:avet-backfill writer-config))
       :cljs (when (contains? writer-config :avet-backfill)
               (log/raise "Background AVET requires a JVM local writer."
                          {:type :avet-backfill-unsupported-platform})))
    (when-let [unknown (seq (remove self-writer-keys (keys writer-config)))]
      (log/raise "Unknown key(s) in the :self writer config."
                 {:type    :unknown-self-writer-config-keys
                  :unknown (vec unknown)
                  :known   (vec (sort self-writer-keys))}))
  ;; FENCING IS A PRECONDITION, NOT A PREFERENCE — when asked for, it is checked
  ;; HERE, at connect, and refused rather than silently skipped.
  ;;
  ;; Without this datahike degrades quietly: a store that cannot compare-and-set
  ;; reports no domain, `reload-branch-head` reads no revision, and `commit!`
  ;; writes the head unconditionally. That is correct for a single writer and
  ;; exactly wrong for the deployment that asked for fencing — it would run
  ;; believing concurrent writers were safe, which is the failure this whole
  ;; mechanism exists to remove, reappearing one layer above konserve.
  ;;
  ;; The domain says how far the guarantee reaches, so state what the deployment
  ;; needs: `:machine` for several processes on one host (dthk across shells),
  ;; `:global` for several hosts (Lambda on S3). A store offering MORE than asked
  ;; passes; a memory store asked for :machine does not.
    (check-fencing! require-fencing writer-ownership (:store @(:wrapped-atom connection)))
    (doseq [[k v lo] [[:max-batch max-batch 1]
                      [:head-conflict-retries head-conflict-retries 0]
                      [:head-conflict-backoff-ms head-conflict-backoff-ms 0]]]
      (when (and (some? v) (not (and (integer? v) (>= v lo))))
        (log/raise (str k " in the :self writer config must be an integer >= " lo ".")
                   {:type :invalid-writer-config-value :key k :value v})))
    ;; See MAX_SHARED_WRITER_BATCH: the commit loop owes one acknowledgement
    ;; per transaction of a batch, as pending puts, and core.async throws past
    ;; 1024 of them. A larger batch stalled the writer instead of failing here.
    ;; An exclusive writer signals no acknowledgements, so the bound is not its.
    (when (and shared? (integer? max-batch) (> max-batch MAX_SHARED_WRITER_BATCH_LIMIT))
      (log/raise (str ":max-batch in the :self writer config must be at most "
                      MAX_SHARED_WRITER_BATCH_LIMIT " for a shared writer.")
                 {:type :invalid-writer-config-value :key :max-batch :value max-batch
                  :max MAX_SHARED_WRITER_BATCH_LIMIT}))
    (let [transaction-queue-size (or transaction-queue-size DEFAULT_QUEUE_SIZE)
          commit-queue-size (or commit-queue-size DEFAULT_QUEUE_SIZE)
          commit-wait-time (or commit-wait-time DEFAULT_COMMIT_WAIT_TIME)
          journal-owner #?(:clj (atom {}) :cljs nil)
          avet-options #?(:clj (avet-options! (:avet-backfill writer-config)) :cljs nil)
          queue-holder (atom nil)
          avet-runtime #?(:clj (avet-runtime/create! (:runtime avet-options)) :cljs nil)
          avet-coordinator
          #?(:clj
             (avet-coordinator/create!
              avet-runtime
              {:build-options (:build avet-options)
               :submit!
               (fn [{:keys [op generation token]}]
                 (let [callback (promise-chan)
                       invocation (case op
                                    :install {:op 'try-install-avet-build! :args [token]
                                              ::avet-generation generation}
                                    :cancel {:op 'cancel-avet-build! :args [generation :build-failed]})]
                   (try
                     (when-not (and @queue-holder
                                    (put! @queue-holder (assoc invocation :callback callback)))
                       (throw (ex-info "AVET writer queue is closed." {:type :writer-shut-down})))
                     (catch Throwable enqueue-error
                              ;; A worker may catch this error and fail to enqueue
                              ;; its cancellation too. Retire local lineage now,
                              ;; before it releases the last owned candidate.
                       (avet-runtime/fail-generation! avet-runtime generation :dispatch-failed)
                       (throw enqueue-error)))
                   (go (let [result (<! callback)]
                         (when (instance? Throwable result)
                           (when (= op :cancel)
                             (avet-runtime/fail-generation! avet-runtime generation :cancel-rejected))
                           (log/warn :datahike/avet-internal-operation-failed
                                     {:generation generation :error result}))))))})
             :cljs nil)
          avet-ops
          #?(:clj
             {'begin-avet-build! (with-tx-pred w/begin-avet-build!)
              'cancel-avet-build! (with-tx-pred w/cancel-avet-build!)
              'try-install-avet-build!
              (fn [old token]
                (let [{:keys [status certificate] :as result}
                      (avet-coordinator/try-install! avet-coordinator old token)]
                  (if (= :ready status)
                    (assoc (avet-coordinator/with-install!
                             avet-coordinator token
                             #(txp/check-report (w/install-avet-build! old certificate)))
                           ::avet-install-token token
                           ::avet-generation (get-in old [:avet-build :id]))
                    (let [p (promise-chan)] (put! p result) p))))}
             :cljs {})
          head (atom nil)
          retry-policy {:head head
                        :max-batch (or max-batch MAX_SHARED_WRITER_BATCH)
                        :retries   (or head-conflict-retries MAX_HEAD_CONFLICT_RETRIES)
                        :backoff   (or head-conflict-backoff-ms DEFAULT_HEAD_CONFLICT_BACKOFF_MS)
                        :journal-owner journal-owner
                        :avet-runtime avet-runtime :avet-coordinator avet-coordinator}
          [transaction-queue commit-queue thread]
          (create-thread connection
                         (merge default-write-fn-map write-fn-map avet-ops)
                         transaction-queue-size
                         commit-queue-size
                         commit-wait-time
                         shared?
                         retry-policy)]
      (reset! queue-holder transaction-queue)
      (map->LocalWriter
       {#?@(:cljs [:datahike/pending (volatile! 0)
                   ::drain (volatile! nil)])
        :transaction-queue transaction-queue
        :transaction-queue-size transaction-queue-size
        :commit-queue commit-queue
        :commit-queue-size commit-queue-size
        :thread thread
        :head head
        :writer-ownership writer-ownership
        :journal-owner journal-owner
        :avet-runtime avet-runtime :avet-coordinator avet-coordinator}))))

;; Note: :kabel backend is implemented in datahike.kabel.writer
;; Require that namespace to register the defmethod

(defn dispatch! [writer arg-map]
  (-dispatch! writer arg-map))

(defn shutdown
  "Accept nothing more. Returns a channel that resolves when everything accepted
   before has been applied, committed and answered."
  [writer]
  (-shutdown writer))

(defn last-db
  "The db `writer` committed last; `db` if it does not say."
  [writer db]
  (or (some-> (:head writer) deref) db))

(defn attach!
  "Hand `writer` the db of the connection it was created for, `db`."
  [writer db]
  (when-let [head (:head writer)]
    (reset! head db))
  nil)

(defn streaming? [writer]
  (-streaming? writer))

(defn refresh-on-deref?
  "Whether dereferencing a connection backed by `writer` must refresh its head.

   The fallback preserves compatibility for third-party PWriter implementations:
   historically a non-streaming writer was exactly the case that refreshed."
  [writer]
  (if (satisfies? PConnectionRefresh writer)
    (-refresh-on-deref? writer)
    (not (-streaming? writer))))

(defn writer-ownership [writer]
  (:writer-ownership writer))

(defn backend-dispatch [& args]
  (get-in (first args) [:writer :backend] :self))

(defmulti create-database backend-dispatch)

(defmethod create-database :self [& args]
  (let [p (throwable-promise)]
    (go
      (#?(:clj deliver :cljs put!) p (<! (apply w/create-database args))))
    p))

(defn create-database-requiring
  "Internal: `create-database` for a local (`:self`) writer, with a store
   header that requires the application capabilities `caps`. The arguments are
   checked here, before anything runs asynchronously; the result is delivered
   like `create-database`'s. Use `datahike.api.impl/create-database-requiring`,
   which also runs `:initial-tx`."
  [config caps]
  (when-not (map? config)
    (throw (ex-info "create-database-requiring needs a database config map."
                    {:error :datahike.store/invalid-argument :config config})))
  (when-not (and (coll? caps) (not (map? caps)))
    (throw (ex-info "create-database-requiring needs a collection of capabilities."
                    {:error :datahike.store/invalid-argument :capabilities caps})))
  (when (not= :self (backend-dispatch config))
    (throw (ex-info "create-database-requiring creates a local database only (writer backend :self)."
                    {:error :datahike.store/invalid-argument
                     :writer (:writer config)})))
  (let [caps (sh/check-required-capabilities! (set caps))
        p (throwable-promise)]
    (go
      (#?(:clj deliver :cljs put!) p
                                   (<! (w/-create-database* config nil {:required-capabilities caps}))))
    p))

(defmulti delete-database backend-dispatch)

(defmethod delete-database :self [& args]
  (let [p (throwable-promise)]
    (go
      (let [res (<! (apply w/delete-database args))]
        #?(:clj (deliver p res) :cljs (if (nil? res) (close! p) (put! p res)))))
    p))

(defn- detect-new-building-indices
  "Detect secondary indices that *transitioned* into :building in this tx,
   i.e. they are :building in db-after but were not already :building in
   db-before. Returns a seq of idx-idents that need a one-time backfill.

   Comparing against db-before is essential: only the schema transaction that
   creates or re-enables the index owns the initial backfill."
  [tx-report]
  (let [before (get-in tx-report [:db-before :schema])
        after  (get-in tx-report [:db-after :schema])]
    (when after
      (keep (fn [[ident entry]]
              (when (and (map? entry)
                         (:db.secondary/type entry)
                         (= :building (:db.secondary/status entry))
                         (not= :building (get-in before [ident :db.secondary/status])))
                ident))
            after))))

(defn ^:no-doc prepare-tx-data
  "Build a transact! request whose operations are resolved on the exclusive
   local writer's immutable basis. The function must be free of side effects.

   `prepare` is called with the database the writer is about to update, before
   the transaction opens, and returns ordinary transaction data.

   A transaction function (`:db.fn/call`) is not a substitute when `prepare`
   needs to run speculative transactions: it receives the database from inside
   the open transaction, whose indexes are transient, and `with` / `db-with`
   on that database throw \"Expected persistent set\". Here the database is
   immutable, so `prepare` may stage on it with `with` as often as it needs."
  [prepare]
  {:tx-data [] ::prepare-tx-data prepare})

(defn transact!
  [connection arg-map]
  (let [p (throwable-promise)
        db @(:wrapped-atom connection)
        writer (:writer db)
        local-writer? (= :self (get-in db [:config :writer :backend] :self))
        _ (when (contains? arg-map ::prepare-tx-data)
            (when-not (= [] (:tx-data arg-map))
              (throw (ex-info "Prepared transaction data requires an empty :tx-data"
                              {:type :transact/invalid-preparation})))
            (when-not (and (fn? (::prepare-tx-data arg-map))
                           (instance? LocalWriter writer)
                           (= :exclusive (:writer-ownership writer)))
              (throw (ex-info "Preparing transaction data requires a function and an exclusive local writer"
                              {:type :transact/invalid-preparation}))))
        invocation {:op 'transact! :args [arg-map]}
        ;; The local queue is FIFO. Enqueue before returning so sequential
        ;; callers can submit dependent transactions without awaiting them.
        submitted (when (instance? LocalWriter writer) (dispatch! writer invocation))]
    (go
      (let [tx-report (<! (or submitted (dispatch! writer invocation)))]
        (when (map? tx-report) ;; not error
          #?(:clj
             (doseq [idx-ident (detect-new-building-indices tx-report)]
               (let [building-since-tx
                     (get-in tx-report
                             [:db-after :schema idx-ident
                              :db.secondary/building-since-tx])]
                 (log/trace :datahike/dispatch-backfill {:idx-ident idx-ident})
                 (go
                   (let [build-result (<! (dispatch! writer
                                                     {:op 'build-secondary-index!
                                                      :args [idx-ident]}))]
                     (if-not (map? build-result)
                       (do
                         (log/warn :datahike/secondary-index-build-failed
                                   {:idx-ident idx-ident :error build-result})
                         ;; A failed scan is a failed declaration, not a
                         ;; permanently :building one. The generation token
                         ;; prevents this cleanup from touching a replacement.
                         (let [cancel-result
                               (<! (dispatch!
                                    writer
                                    {:op 'cancel-secondary-index-build!
                                     :args
                                     [idx-ident building-since-tx
                                      {:type (or (some-> build-result ex-data :type)
                                                 :secondary-index-build-failed)
                                       :message (if (instance? Throwable build-result)
                                                  (ex-message build-result)
                                                  (str build-result))}]}))]
                           (when-not (map? cancel-result)
                             (log/warn
                              :datahike/secondary-index-build-failure-cleanup-failed
                              {:idx-ident idx-ident
                               :building-since-tx building-since-tx
                               :error cancel-result}))))
                       ;; Awaiting here does not block the writer. The install is
                       ;; merely queued behind transactions that may have arrived
                       ;; during the scan; it replays their journaled deltas.
                       (let [install-result
                             (<! (dispatch! writer
                                            {:op 'install-secondary-index!
                                             :args [build-result]}))]
                         ;; If release shut the local queue between scan and
                         ;; install, no commit report exists to release the guard.
                         ;; The build ran in this JVM, so clean it up here.
                         (when (and local-writer? (not (map? install-result)))
                           (w/finish-secondary-index-build! build-result)))))))))
          (notify-transaction-listeners! connection tx-report))
        (#?(:clj deliver :cljs put!) p tx-report)))
    p))

#?(:clj
   (defn cancel-secondary-index-build!
     "Cancel one exact asynchronous secondary-index build generation.

      Returns a throwable promise containing the committed transaction report.
      A generation mismatch is delivered as an ExceptionInfo and leaves the
      current declaration untouched."
     [connection idx-ident building-since-tx]
     (let [p (throwable-promise)
           db @(:wrapped-atom connection)
           writer (:writer db)]
       (go
         (let [tx-report
               (<! (dispatch! writer
                              {:op 'cancel-secondary-index-build!
                               :args [idx-ident building-since-tx]}))]
           (when (map? tx-report)
             (notify-transaction-listeners! connection tx-report))
           (deliver p tx-report)))
       p)))

(defn- dispatch-operation!
  "Submit a local CLJS operation before returning so an immediate release
   drains it. Keep remote dispatch and JVM delivery on the go block."
  [connection op args notify?]
  (let [p (throwable-promise)
        writer (:writer @(:wrapped-atom connection))
        invocation {:op op :args args}
        submitted #?(:cljs (when (instance? LocalWriter writer)
                             (dispatch! writer invocation))
                     :clj nil)]
    (go
      (let [result (<! (or submitted (dispatch! writer invocation)))]
        (when (and notify? (notify? result))
          (notify-transaction-listeners! connection result))
        (#?(:clj deliver :cljs put!) p result)))
    p))

(defn- dispatch-load! [connection op args]
  ;; Keep each op's exact arity. The plain load has no migration argument.
  (dispatch-operation! connection op args #(instance? TxReport %)))

(defn load-entities
  [connection entities]
  (dispatch-load! connection 'load-entities [entities]))

(defn ^:no-doc load-entities-migrating
  "`load-entities` threading an import's id mapping. **Internal to
   `datahike.migrate`** — see `datahike.writing/load-entities-migrating` for why
   this is a separate function rather than an arity.

   It also dispatches under its OWN op symbol. The writer's op name is part of
   the writer protocol, not just a local detail: a remote or replicated writer
   reads it off the wire. Sharing `'load-entities` for both shapes would have
   left the separation cosmetic — one dispatch path, two argument counts, and
   nothing on the receiving end able to tell which contract it was being held
   to."
  ([connection entities migration]
   (dispatch-load! connection 'load-entities-migrating [entities migration]))
  ([connection entities migration cursor]
   ;; The cursor is only sent when there is one, so a writer that predates it
   ;; still receives the arity it knows for every non-resumable import.
   (dispatch-load! connection 'load-entities-migrating
                   (if cursor [entities migration cursor] [entities migration]))))

(defn publish-built-db!
  "Publish a bulk-built database through the writer.

   The promise resolves only after the commit loop has committed and `reset!` the
   connection, which is what lets `migrate/run-index-build` hold the GC guard
   across the whole build-then-publish sequence: bulk-built nodes are written
   before anything references them, and the guard must not close until the root
   that references them has landed."
  [connection fields]
  (dispatch-operation! connection 'publish-built-db! [fields] nil))

(defn recount-indices!
  "Rewrite every uncounted index branch with its count through the writer; see
   `datahike.index.recount/recount!`. The promise resolves once the commit is
   published."
  [connection]
  (dispatch-operation! connection 'recount-indices! [] nil))

(defn merge-db!
  "Merge parent branches/commits into the current branch through the writer.
   Parents is a set of branch keywords or commit UUIDs.
   tx-data contains the merged changes."
  [connection arg-map]
  (dispatch-operation! connection 'merge! [arg-map] map?))

(defn- submit-fast-forward! [connection invocation]
  (let [p (throwable-promise)
        writer (:writer @(:wrapped-atom connection))
        ;; As in transact!: enqueued before returning, so that transactions
        ;; submitted next are applied after it.
        submitted (when (instance? LocalWriter writer) (dispatch! writer invocation))]
    (go
      (let [report (<! (or submitted (dispatch! writer invocation)))
            cid #(get-in % [:meta :datahike/commit-id])]
        ;; There are no datoms to report, but whoever follows the head through
        ;; its listeners (the HTTP change stream does) has to learn that it moved.
        (when (and (map? report)
                   (not= (cid (:db-before report)) (cid (:db-after report))))
          (notify-transaction-listeners! connection report))
        (#?(:clj deliver :cljs put!) p report)))
    p))

(defn fast-forward!
  "See `datahike.versioning/fast-forward!`."
  [connection target]
  (submit-fast-forward! connection {:op 'fast-forward! :args [target]}))

(defn compare-and-fast-forward!
  "See `datahike.versioning/compare-and-fast-forward!`."
  [connection expected-head target]
  ;; A server without this operation must reject the request.
  (submit-fast-forward! connection {:op 'compare-and-fast-forward! :args [expected-head target]}))

(defn gc-storage! [conn & args]
  (dispatch-operation! conn 'gc-storage! (vec args) nil))
