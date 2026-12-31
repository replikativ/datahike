(ns datahike.online-gc
  "Online garbage collection for freed index nodes.

   Runs incrementally during transaction commits with configurable grace period.
   Addresses are marked as freed during transient operations (PSS mutations),
   then deleted after a grace period to ensure concurrent readers don't crash.

   Usage:
     ;; In datahike config
     {:online-gc {:enabled? true
                  :grace-period-ms 60000    ;; 1 minute default
                  :max-batch 1000}}         ;; Max addresses per GC run

     ;; For bulk imports (no concurrent readers)
     {:online-gc {:enabled? true
                  :grace-period-ms 0        ;; No grace period
                  :max-batch 10000}}

     ;; Background GC (optional)
     (def stop-ch (start-background-gc! store {...opts...}))
     ;; Later: (async/close! stop-ch)"
  (:require [konserve.core :as k]
            [konserve.utils :as ku :refer [multi-key-capable?]]
            [datahike.gc-guard :as guard]
            [datahike.gc-roots :as roots]
            [datahike.store-header :as sh]
            #?@(:clj  [[clojure.core.cache.wrapped :as wrapped]]
                :cljs [[cljs.cache.wrapped :as wrapped]])
            [replikativ.logging :as log]
            [clojure.core.async :as async]
            [superv.async #?(:clj :refer :cljs :refer-macros) [go-try- <?-]]
            #?(:cljs [clojure.core.async :refer-macros [go]]))
  #?(:clj (:import [java.util Date])))

(defn get-time [d]
  #?(:clj (.getTime ^Date d)
     :cljs (.getTime d)))

(defn get-and-clear-eligible-freed!
  "Get ALL freed addresses eligible for deletion based on grace period.

   Arguments:
     store - The datahike store
     grace-period-ms - Minimum age before deletion (milliseconds)

   Returns: [addresses-to-delete remaining-freed]
     - addresses-to-delete: vector of all addresses ready to delete
     - remaining-freed: vector of [addr ts] pairs still in grace period"
  [store grace-period-ms]
  (let [freed-atom (-> store :storage :freed-addresses)
        freed-set-atom (-> store :storage :freed-set)
        ;; Same monotonic source as the freed-address stamps (markFreed) —
        ;; grace-period comparisons need both sides on one clock.
        now (ku/now)
        cutoff-time (- (get-time now) grace-period-ms)]
    (if freed-atom
      (let [result (atom nil)]
        (swap! freed-atom
               (fn [freed-pairs]
                 (let [eligible (filterv (fn [[_addr ts]]
                                           (<= (get-time ts) cutoff-time))
                                         freed-pairs)
                       remaining (filterv (fn [[_addr ts]]
                                            (> (get-time ts) cutoff-time))
                                          freed-pairs)]
                   (reset! result [(mapv first eligible) remaining])
                   remaining)))
        ;; Also clear the freed-set and freed-stacks of eligible addresses
        (when freed-set-atom
          (let [[eligible _] @result]
            (swap! freed-set-atom #(reduce disj % eligible))
            (when-let [freed-stacks-atom (-> store :storage :freed-stacks)]
              (swap! freed-stacks-atom #(reduce dissoc % eligible)))))
        @result)
      ;; No freed-addresses atom (shouldn't happen with CachedStorage)
      [[] []])))

(defn recycle-freed-addresses!
  "Add freed addresses to the storage freelist for reuse instead of deleting.
   Evicts addresses from cache to prevent stale reads.
   The actual LMDB entries are overwritten when the address is reused.

   Arguments:
     store - The datahike store
     addresses - Vector of addresses to recycle

   Returns: Number of addresses recycled"
  [store addresses]
  (if (empty? addresses)
    0
    (let [cache (-> store :storage :cache)
          freelist (-> store :storage :freelist)]
      (log/trace :datahike/ogc-recycle {:count (count addresses)})
      ;; Evict from cache to prevent stale reads
      (doseq [addr addresses]
        (wrapped/evict cache addr))
      ;; Add to the freelist for reuse — DISTINCT, and never an address already on it.
      ;; An address appearing twice would be popped twice and handed to two different
      ;; nodes; see CachedStorage.markFreed for how duplicates arise. That source is
      ;; now de-duped too, so this is a backstop rather than the only guard.
      (swap! freelist (fn [fl]
                        (let [present (set fl)]
                          (into fl (comp (distinct) (remove present)) addresses))))
      (count addresses))))

(defn delete-freed-addresses!
  "Delete freed addresses from store and cache.
   Used as fallback when freelist is not available.

   Arguments:
     store - The datahike store
     addresses - Vector of addresses to delete
     max-batch - Chunk size for multi-dissoc calls
     sync? - Whether to perform synchronous deletion

   Returns: Number of addresses deleted (async channel or sync value)"
  [store addresses max-batch sync?]
  (if (empty? addresses)
    (if sync? 0 (go-try- 0))
    (let [cache (-> store :storage :cache)]
      (log/trace :datahike/ogc-delete {:count (count addresses)})
      ;; Evict from cache first
      (doseq [addr addresses]
        (wrapped/evict cache addr))
      ;; Batch delete from store, chunked by max-batch
      (if (multi-key-capable? store)
        (if sync?
          (do
            (doseq [chunk (partition-all max-batch addresses)]
              (k/multi-dissoc store (vec chunk) {:sync? true}))
            (count addresses))
          (go-try-
           (doseq [chunk (partition-all max-batch addresses)]
             (<?- (k/multi-dissoc store (vec chunk) {:sync? false})))
           (count addresses)))
        ;; Fallback to individual deletes for stores without multi-key support
        (if sync?
          (do
            (doseq [addr addresses]
              (k/dissoc store addr {:sync? true}))
            (count addresses))
          (go-try-
           (doseq [addr addresses]
             (<?- (k/dissoc store addr {:sync? false})))
           (count addresses)))))))

(defn unsafe-retainers
  "What, besides the branch head, keeps naming the nodes online GC frees under the
   datahike `config`: `:commit-graph?` when commit records are written (an absent key
   means they are; each record names its whole tree) and `:fuse-index-roots?` when
   index roots are fused (a recycled address taken by a fused root leaves a stale node
   at that address, which the GC mark prefers). Online GC is sound only when this is
   empty. On test/online-gc-repros these made older commits read another tree's
   datoms or fail, and let gc-storage! delete the live database."
  [config]
  (cond-> []
    (not (false? (:commit-graph? config))) (conj :commit-graph?)
    (:fuse-index-roots? config) (conj :fuse-index-roots?)))

(defn assert-safe-config!
  "Refuse a `config` that enables online GC where `unsafe-retainers` is not empty.
   With `:allow-unsafe-config` the config is accepted with a warning, but `online-gc!`
   still skips such a database."
  [config]
  (let [retainers (unsafe-retainers config)]
    (when (and (get-in config [:online-gc :enabled?]) (seq retainers))
      (if (:allow-unsafe-config config)
        (log/warn :datahike/online-gc-unsafe-allowed
                  {:msg "Online GC is enabled on a database where it is unsafe; :allow-unsafe-config accepts the config, but online GC skips this database."
                   :retainers retainers})
        (log/raise (str "Online GC is not safe on this database: " (pr-str retainers)
                        " keep naming nodes that online GC frees, so older commits read wrong"
                        " data or fail, and gc-storage! can delete the live database.")
                   {:type      :online-gc-unsafe
                    :retainers retainers
                    :remedy    (str "Set :online-gc {:enabled? false} and collect with offline GC:"
                                    " (datahike.gc/start-background-gc! conn {:history-window-ms ...})"
                                    " keeps the store bounded. Online GC is only safe on a database"
                                    " created with :commit-graph? false and without :fuse-index-roots?.")
                    :config    config}))))
  config)

(def ^:private headered-store-message
  (str "Online GC (address recycling) is disabled on stores with a store header (the 0.9 format)."
       " Collect with offline GC: (datahike.gc/start-background-gc! conn {:history-window-ms ...})"
       " or d/gc-storage."))

(defn refuse-on-headered-store!
  "Refuse a `config` that enables online GC for a store with a store header.
   Every database created by this version has one; online GC is removed before
   0.9.0 (format note, section 8.1). No `:allow-unsafe-config` override."
  [config]
  (when (get-in config [:online-gc :enabled?])
    (log/raise headered-store-message
               {:error  :datahike.store/online-gc-disabled
                :type   :datahike.store/online-gc-disabled
                :remedy "Remove :online-gc from the config, or set :online-gc {:enabled? false}."}))
  config)

(defn- skip-headered
  "0 with a warning when `store` has a store header. Reads the header's
   existence, not the connection's memory of it: `online-gc!` and its
   background loop can be handed any store."
  [store sync?]
  (if sync?
    (when (k/exists? (sh/authoritative-store store) sh/header-key {:sync? true})
      (log/warn :datahike/ogc-skip-headered-store {:msg headered-store-message})
      0)
    (go-try-
     (when (<?- (k/exists? (sh/authoritative-store store) sh/header-key {:sync? false}))
       (log/warn :datahike/ogc-skip-headered-store {:msg headered-store-message})
       0))))

(defn- skip-unsafe
  "0 with a warning when online GC would free nodes something else still names."
  [store]
  (when-let [retainers (seq (unsafe-retainers (-> store :storage :config)))]
    (log/warn :datahike/ogc-skip-unsafe
              {:msg "Online GC is unsafe on this database and was skipped. Use offline GC (d/gc-storage)."
               :retainers (vec retainers)})
    0))

(defn online-gc!
  "Perform online GC during commit.
   Clears ALL eligible freed addresses each cycle.

   CRITICAL SAFETY WARNINGS:
   - Online GC is ONLY safe for single-branch databases
   - Multi-branch databases SKIP online GC entirely (returns 0)
     Reason: Freed nodes from one branch may still be referenced by other branches
     through structural sharing. Only offline GC can safely handle multi-branch
     cleanup via full reachability analysis.
   - Long-lived readers can be corrupted if grace period is too short
   - For bulk imports with no readers, set :grace-period-ms 0

   When freelist recycling is available (non-crypto-hash mode, single branch),
   addresses are added to a freelist for reuse instead of being deleted from
   the store. This eliminates LMDB delete operations, converting O(freed_nodes)
   deletes to O(1) append.

   MULTI-BRANCH LIMITATION:
   Online GC is completely disabled when multiple branches exist. Freed addresses
   remain in the freed-addresses tracking for offline GC (d/gc-storage) to handle
   safely through full reachability analysis.

   Options:
     :grace-period-ms - Minimum age before deletion (default 60000 = 1 minute)
     :max-batch - Chunk size for store deletion batches (default 10000, only for delete mode)
     :enabled? - Enable online GC (default false for safety)
     :sync? - Synchronous deletion (default true, only for delete mode)

   Returns: Number of addresses recycled/deleted (or async channel with count)"
  [store {:keys [grace-period-ms max-batch enabled? sync?]
          :or {grace-period-ms 60000
               max-batch 10000
               enabled? false
               sync? true}}]
  (if-not enabled?
    (if sync? 0 (go-try- 0))
    (if sync?
      ;; Synchronous mode
      (if-let [skipped (skip-headered store true)]
        skipped
        (let [branches (k/get store :branches nil {:sync? true})
              multi-branch? (> (count branches) 1)
            ;; A durable root pins a record older than the head; freed-address
            ;; hints are then unsound for the same reason they are across
            ;; branches (see below). Pause while any LIVE root exists — an
            ;; expired one is what the offline collector reaps, and a process
            ;; that only ever runs this collector must not stay paused for it.
              rooted? (seq (roots/live-roots store {:sync? true}))
              diff-buf (:datahike/diff-buf-size store 0)
              store-id (or (:datahike/store-id store)
                           (get-in store [:storage :config :store :id]))]
          (cond
            rooted?
            (do
              (log/debug :datahike/ogc-skip-gc-roots {:store-id store-id})
              0)

          ;; Online GC consumes persistent-sorted-set's markFreed stream, which pss documents
          ;; as a HINT and not a reachability claim. Under diff-buf that hint is only sound for
          ;; a LINEAR history: a parent's slot names an anchor PLUS a diff, so two versions can
          ;; name the same anchor, and storing one of them may flush that child — freeing an
          ;; anchor the other still needs. Measured in pss against a backend that acts on the
          ;; callback: 25 read failures / 768 trials at budget <= 4; linear histories were clean
          ;; in 432/432 cells; budget 0 was clean in 864/864.
          ;;
          ;; Warn rather than debug: this is a correctness constraint, not a capability limit
          ;; like the multi-branch case below. Connect refuses the combination outright, so
          ;; reaching here means either :allow-unsafe-config or a direct online-gc! call.
            (pos? diff-buf)
            (do
              (log/warn :datahike/ogc-skip-diff-buf
                        {:msg "Online GC is unsafe with diff-buf and was skipped. Use offline GC (d/gc-storage)."
                         :diff-buf-size diff-buf})
              0)

          ;; Commit records or fused roots name the nodes too; see `unsafe-retainers`.
          ;; Connect and create refuse this, so here it is a direct call or a
          ;; background loop started on such a database.
            (skip-unsafe store)
            0

            multi-branch?
            (do
              (log/debug :datahike/ogc-skip-multi-branch "Use offline GC instead")
              0)

            :else
            (let [[to-recycle _remaining] (get-and-clear-eligible-freed! store grace-period-ms)]
              (if (seq to-recycle)
                (let [freelist (-> store :storage :freelist)
                      crypto-hash? (-> store :storage :config :crypto-hash?)]
                  (if (and freelist (not crypto-hash?))
                    (do
                      (log/debug :datahike/ogc-recycle {:count (count to-recycle)})
                      (recycle-freed-addresses! store to-recycle))
                    (do
                      (log/debug :datahike/ogc-delete {:count (count to-recycle)})
                      (delete-freed-addresses! store to-recycle max-batch true))))
                0)))))
      ;; Asynchronous mode
      (go-try-
       (if-let [skipped (<?- (skip-headered store false))]
         skipped
         (let [branches (<?- (k/get store :branches nil {:sync? false}))
               multi-branch? (> (count branches) 1)
               rooted? (seq (<?- (roots/live-roots store {:sync? false})))
               diff-buf (:datahike/diff-buf-size store 0)
               store-id (or (:datahike/store-id store)
                            (get-in store [:storage :config :store :id]))]
           (cond
             rooted?
             (do
               (log/debug :datahike/ogc-skip-gc-roots {:store-id store-id})
               0)

           ;; See the synchronous arm above for why diff-buf is refused here.
             (pos? diff-buf)
             (do
               (log/warn :datahike/ogc-skip-diff-buf
                         {:msg "Online GC is unsafe with diff-buf and was skipped. Use offline GC (d/gc-storage)."
                          :diff-buf-size diff-buf})
               0)

           ;; See the synchronous arm.
             (skip-unsafe store)
             0

             multi-branch?
             (do
               (log/debug :datahike/ogc-skip-multi-branch "Use offline GC instead")
               0)

             :else
             (let [[to-recycle _remaining] (get-and-clear-eligible-freed! store grace-period-ms)]
               (if (seq to-recycle)
                 (let [freelist (-> store :storage :freelist)
                       crypto-hash? (-> store :storage :config :crypto-hash?)]
                   (if (and freelist (not crypto-hash?))
                     (do
                       (log/debug :datahike/ogc-recycle {:count (count to-recycle)})
                       (recycle-freed-addresses! store to-recycle))
                     (do
                       (log/debug :datahike/ogc-delete {:count (count to-recycle)})
                       (<?- (delete-freed-addresses! store to-recycle max-batch false)))))
                 0)))))))))

(defn start-background-gc!
  "Start a background process that periodically runs online GC.

   Arguments:
     store - The datahike store
     options - GC configuration map
       :grace-period-ms - Minimum age before deletion (default 60000 = 1 minute)
       :interval-ms - How often to run GC (default 10000 = 10 seconds)
       :max-batch - Maximum addresses to delete per run (default 1000)

   Returns: A channel that can be closed to stop the background GC

   On a store with a store header (every database created by this version)
   online GC is disabled: the loop logs that once and stops.

   Example:
     (def stop-ch (start-background-gc! store {:grace-period-ms 60000
                                               :interval-ms 10000
                                               :max-batch 1000}))
     ;; Later, to stop:
     (async/close! stop-ch)"
  [store {:keys [grace-period-ms interval-ms max-batch]
          :or {grace-period-ms 60000
               interval-ms 10000
               max-batch 1000}}]
  (let [stop-ch (async/chan)]
    (async/go-loop []
      (let [[_ ch] (async/alts! [stop-ch (async/timeout interval-ms)])]
        (when-not (= ch stop-ch)
          (if (true? (async/<! (k/exists? (sh/authoritative-store store) sh/header-key {:sync? false})))
            (log/warn :datahike/ogc-background-stopped {:msg headered-store-message})
            (do
              ;; Run GC asynchronously
              (try
                (let [deleted (async/<! (online-gc! store {:grace-period-ms grace-period-ms
                                                           :max-batch max-batch
                                                           :enabled? true
                                                           :sync? false}))]
                  (when (and deleted (pos? deleted))
                    (log/debug :datahike/background-gc-deleted {:count deleted})))
                (catch #?(:clj Exception :cljs js/Error) e
                  (log/warn :datahike/background-gc-error {:error e})))
              (recur))))))
    stop-ch))
