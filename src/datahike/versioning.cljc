(ns datahike.versioning
  "Git-like versioning tools for Datahike.
   All operations support both synchronous (CLJ default) and asynchronous modes."
  (:require [konserve.core :as k]
            [datahike.connections :refer [delete-connection!]]
            [datahike.constants :as c]
            [datahike.gc-guard :as guard]
            [datahike.store :as ds]
            [datahike.store-header :as sh]
            [datahike.store-keys :as keys]
            [datahike.writing :refer [stored->db-read-only stored-db?
                                      commit! flush-record
                                      write-pending-kvs!
                                      branch-heads-as-commits
                                      #?@(:cljs [resolve-parents])
                                      #?@(:clj [prepare-secondary-generations
                                                release-secondary-generations!])]]
            [datahike.writer]
            ;; cljs: S is a VAR (the supervisor) → :refer; go-try-/<?-/<?/go-loop-try
            ;; are MACROS → :refer-macros. (Was missing <? entirely and putting S
            ;; under :refer-macros, so both were :undeclared-var on cljs.)
            #?(:clj  [superv.async :refer [go-try- <?- <? S go-loop-try]]
               :cljs [superv.async :refer [S] :refer-macros [go-try- <?- <? go-loop-try]])
            [datahike.db.utils :refer [db?]]
            [datahike.tools :as dt]
            [replikativ.logging :as log]
            [konserve.utils :refer [#?(:clj async+sync) multi-key-capable? *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]
            #?(:clj  [clojure.core.async :as async]
               :cljs [clojure.core.async :refer [<! go]])))

(defn- branch-check
  "A branch name must be a keyword that is not one of the store's own keys
   (`datahike.store-header/check-branch-name!`)."
  [branch]
  (sh/check-branch-name! branch))

(defn- db-check [db]
  (when-not (db? db)
    (log/raise "You must provide a DB value." {:type :db-value-required :db db})))

(defn- parent-check [parents]
  (when-not (pos? (count parents))
    (log/raise "You must provide at least one parent."
               {:type :must-provide-at-least-one-parent :parents parents})))

(defn- commit-id-check [commit-id]
  (when-not (uuid? commit-id)
    (log/raise "Commit-id must be a uuid."
               {:type :commit-id-must-be-uuid :commit-id commit-id})))

(defn- extract-store
  "Extract konserve store from a connection or db value.

   A connection is detected via `IDeref` rather than the concrete
   `Connection` class: `deftype` recompilation (circular loads, REPL
   reloads) can drift the class identity so `instance? Connection` sees a
   stale class and silently misroutes a live connection to the raw-store
   branch — which surfaced as a konserve `get-lock` NPE from
   `commit-as-db`. A db value is not `IDeref`, so the two stay distinct."
  [conn-or-db]
  (cond
    #?(:clj (instance? clojure.lang.IDeref conn-or-db) :cljs (satisfies? IDeref conn-or-db))
    (:store @conn-or-db)

    (db? conn-or-db)
    (:store conn-or-db)

    :else
    ;; Assume it's a raw store
    conn-or-db))

(defn- revision-mismatch? [e]
  (= :konserve/revision-mismatch (:type (ex-data e))))

#?(:clj
   (defn- take-lifecycle!! [awaitable]
     (let [value (async/<!! awaitable)]
       (if (instance? Throwable value)
         (throw value)
         value))))

(defn- revisioned-read-opts [store opts]
  (cond-> opts
    (k/conditional-write-domain store) (assoc :with-revision? true)))

(defn- unpack-revisioned [store result]
  (if (k/conditional-write-domain store)
    result
    [result nil]))

(defn- known-branches
  "`stored`, the value of the list of branches, as a set. Each database has one: a new one made of
   the branch at hand would leave the others to the next garbage collection."
  [stored]
  (if (coll? stored)
    (set stored)
    (log/raise "The list of the branches is missing in the store."
               {:type :datahike.store/branches-missing})))

(defn- update-branches!
  "Apply `f` to the shared branch registry without losing a concurrent branch
   creation/deletion. Conditional stores retry from the new value after a CAS
   miss; stores without revisions retain the historical best-effort update."
  [store f opts]
  (let [fenced? (some? (k/conditional-write-domain store))]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (if-not fenced?
                   (second (<?- (k/update store keys/branches #(f (known-branches %)) opts)))
                   (loop [attempt 0]
                     (let [raw (<?- (k/get store keys/branches nil
                                           (revisioned-read-opts store opts)))
                           [branches revision] (unpack-revisioned store raw)
                           updated (f (known-branches branches))
                           ;; A nil revision is a key written before konserve had
                           ;; revisions — an upgraded-in-place database. konserve
                           ;; REFUSES `:expected-revision nil` (loudly, by design),
                           ;; and nothing else ever rewrites `[:branches]`, so passing
                           ;; it through made every branch operation on a legacy
                           ;; database fail forever, with no write that could heal
                           ;; it. Write unconditionally ONCE instead: the write
                           ;; mints a revision and the registry is fenceable from
                           ;; then on — the same self-healing discipline commit!
                           ;; applies to a legacy branch head.
                           result (try
                                    (<?- (k/assoc store keys/branches updated
                                                  (cond-> opts
                                                    revision (assoc :expected-revision revision))))
                                    updated
                                    (catch #?(:clj Throwable :cljs :default) e
                                      (if (revision-mismatch? e)
                                        ::retry
                                        (throw e))))]
                       (if (= ::retry result)
                         (if (< attempt 63)
                           (recur (inc attempt))
                           (throw (ex-info "Branch registry kept changing; conditional update did not converge."
                                           {:type :datahike/branch-registry-contention
                                            :attempts (inc attempt)})))
                         result))))))))

(defn- assoc-current!
  "Conditionally replace `key` at the revision observed immediately before the
   write. `retry?` gives force-branch! its deliberate last-writer-wins semantics;
   branch creation instead reports that another creator won."
  [store key value opts retry?]
  (let [fenced? (some? (k/conditional-write-domain store))]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (if-not fenced?
                   (do (<?- (k/assoc store key value opts)) nil)
                   (loop [attempt 0]
                     (let [raw (<?- (k/get store key nil
                                           (revisioned-read-opts store opts)))
                           [_ revision] (unpack-revisioned store raw)
                           ;; nil revision = legacy key (see update-branches!):
                           ;; fence when there is a token, write once
                           ;; unconditionally when there is none. An ABSENT key is
                           ;; not this case — it reads as konserve's `absent`
                           ;; sentinel, which is a real token meaning
                           ;; create-if-absent.
                           result (try
                                    (<?- (k/assoc store key value
                                                  (cond-> opts
                                                    revision (assoc :expected-revision revision))))
                                    :written
                                    (catch #?(:clj Throwable :cljs :default) e
                                      (if (revision-mismatch? e)
                                        ::conflict
                                        (throw e))))]
                       (cond
                         (= :written result) nil
                         (and retry? (< attempt 63)) (recur (inc attempt))
                         retry? (throw (ex-info "Branch head kept changing; forced update did not converge."
                                                {:type :datahike/branch-head-contention
                                                 :branch key
                                                 :attempts (inc attempt)}))
                         :else (throw (ex-info "Branch was created concurrently."
                                               {:type :branch-already-exists
                                                :new-branch key}))))))))))

;; ========================= public API =========================

(defn branches
  "List all known branch names. Returns set of keywords."
  ([conn] (branches conn {:sync? true}))
  ([conn opts]
   (let [store (extract-store conn)
         opts (select-keys opts [:sync?])]
     (async+sync (:sync? opts) *default-sync-translation*
                 (go-try- (<?- (k/get store keys/branches nil opts)))))))

(defn branch-history
  "Returns the commit history of the branch of the connection in
  form of all stored db values. Performs backtracking and returns dbs in order.
  Always returns a channel."
  [conn]
  (let [{:keys [store] {:keys [branch]} :config} @conn]
    (go-loop-try S [[to-check & r] [branch]
                    visited #{}
                    reachable []]
                 (if to-check
                   (if (visited to-check) ;; skip
                     (recur r visited reachable)
                     (if-let [raw-db (<? S (k/get store (keys/named to-check)))]
                       (let [{{:keys [datahike/parents]} :meta
                              :as db} (<? S (stored->db-read-only (sh/check-head! store raw-db) store false))]
                         (recur (concat r parents)
                                (conj visited to-check)
                                (conj reachable db)))
                       reachable))
                   reachable))))

(defn branch!
  "Create a new branch from commit-id or existing branch as new-branch.
   Secondary indices copy their immutable generation addresses from the source
   commit; no adapter-owned branch pointer is moved."
  ([conn from new-branch] (branch! conn from new-branch {:sync? true}))
  ([conn from new-branch opts]
   (branch-check new-branch)
   (when (keyword? from) (branch-check from))
   (let [opts (select-keys opts [:sync?])]
     (async+sync (:sync? opts) *default-sync-translation*
                 (go-try-
                  ;; GC GUARD: the new branch's head record is written before
                  ;; `[:branches]` names it. Until then no published root names that
                  ;; record, so a concurrent collector could sweep it.
                  (let [gc-sid   (ds/canonical-store-id
                                  (:store @conn) (get-in @conn [:config :store]))
                        gc-token (guard/writing! gc-sid)]
                    (try
                      (let [store (:store @conn)
                            existing-branches (known-branches (<?- (k/get store keys/branches nil opts)))
                            _ (when (existing-branches new-branch)
                                (log/raise "Branch already exists." {:type :branch-already-exists
                                                                     :new-branch new-branch}))
                            stored-db (sh/check-head! store (<?- (k/get store (keys/named from) nil opts)))]
                        (when-not (stored-db? stored-db)
                          (throw (ex-info (if (false? (get (:config @conn) :commit-graph? true))
                                            "From does not point to an existing branch, and this store was created with :commit-graph? false — commit records are not persisted, so branching from a commit-id is unavailable; branch from a branch keyword instead."
                                            "From does not point to an existing branch or commit.")
                                          {:type :from-branch-does-not-point-to-existing-branch-or-commit
                                           :from from
                                           :commit-graph? (get (:config @conn) :commit-graph? true)})))
                  ;; A secondary key-map names an immutable generation. Branching
                  ;; therefore copies addresses from the selected stored commit;
                  ;; it never opens a live adapter or moves a native branch ref.
                        (let [schema-meta (when-let [schema-meta-key
                                                     (:schema-meta-key stored-db)]
                                            (<?- (k/get store (keys/schema schema-meta-key) nil opts)))
                              source-schema (:schema schema-meta)
                              building? (fn [ident]
                                          (= :building
                                             (get-in source-schema
                                                     [ident :db.secondary/status])))
                              sec-keys (into {}
                                             (remove (fn [[ident _]] (building? ident)))
                                             (:secondary-index-keys stored-db))
                              ;; Key-maps are opaque immutable addresses. Copying
                              ;; them requires no adapter, so CLJS must preserve
                              ;; generations produced by a JVM writer too.
                              branched-sec-keys (not-empty sec-keys)
                              updated-db (cond-> (-> (sh/stored-form stored-db)
                                                     (sh/head-form (random-uuid))
                                                     (assoc-in [:config :branch] new-branch)
                                                     (dissoc :secondary-index-keys))
                                           (seq branched-sec-keys) (assoc :secondary-index-keys branched-sec-keys))]
                          ;; A deleted branch leaves its old head behind until GC,
                          ;; so "must be absent" is too strong here. Fence against
                          ;; whichever state (absent or stale head) we observed;
                          ;; another creator of the same name can then win, but can
                          ;; never be overwritten silently.
                          (<?- (assoc-current! store (keys/branch new-branch) updated-db opts false))
                      ;; [:branches] is the POINTER — written last (barrier invariant)
                          (<?- (update-branches! store #(conj % new-branch) opts))))
                      (finally (guard/done! gc-sid gc-token)))))))))

(defn delete-branch!
  "Removes this branch from set of known branches. The branch will still be
  accessible until the next gc. Remote readers need to release their connections."
  ([conn branch] (delete-branch! conn branch {:sync? true}))
  ([conn branch opts]
   (branch-check branch)
   (when (= branch c/main-branch)
     (log/raise "Cannot delete the main branch. Delete the database instead."
                {:type :cannot-delete-main-db-branch}))
   (let [opts (select-keys opts [:sync?])]
     (async+sync (:sync? opts) *default-sync-translation*
                 (go-try-
                  (let [store (:store @conn)]
                    (<?- (update-branches!
                          store
                          (fn [branches]
                            (when-not (contains? branches branch)
                              (log/raise "Branch does not exist." {:type :branch-does-not-exist
                                                                   :branch branch}))
                            (disj branches branch))
                          opts))
                    (delete-connection!
                     [(ds/store-identity (get-in @conn [:config :store])) branch])))))))

(defn- parent-commits
  "The ids of the commits that `parents` names, each a branch or a commit."
  [store parents {:keys [sync?]}]
  (async+sync sync? *default-sync-translation*
              (go-try-
               #?(:clj  (branch-heads-as-commits store parents)
                  :cljs (if sync?
                          (branch-heads-as-commits store parents)
                          (<?- (resolve-parents store parents {})))))))

(defn force-branch!
  "Force the branch to point to the provided db value. Branch will be created if
  it does not exist. Parents must point to a set of branches or commits.

  WARNING: This deliberately replaces the branch head, like git reset --hard.
  On revisioned stores the replacement is conditionally retried so it cannot
  clobber an update that lands between its read and write. Existing connections
  to this branch will see stale state and must be released and reconnected. Use
  with care — you can render data inaccessible."
  ([db branch parents] (force-branch! db branch parents {:sync? true}))
  ([db branch parents opts]
   (db-check db)
   (branch-check branch)
   (parent-check parents)
   (let [opts (select-keys opts [:sync?])
         sync? (:sync? opts)]
     (async+sync sync? *default-sync-translation*
                 (go-try-
                  ;; GC GUARD: same values-then-pointer sequence as commit!, but this
                  ;; runs on the CALLER's thread and needs no writer at all — which is
                  ;; exactly why the guard lives in the store rather than in the writer.
                  (let [;; The store's header, before the guard is taken and
                        ;; before any head is read (`checked-store!`), and the
                        ;; db's create-time settings against it, before anything
                        ;; is prepared or written: the head this publishes
                        ;; carries exactly the header's settings.
                        store    (<?- (sh/checked-store! (:store db) opts))
                        db       (sh/check-head! store (assoc db :store store))
                        gc-sid   (ds/canonical-store-id
                                  store (get-in db [:config :store]))
                        gc-token (guard/writing! gc-sid)
                        attempt-id (random-uuid)
                        preparations* (atom {})
                        primary-commit-id* (atom nil)
                        secondary-index-keys* (atom nil)
                        head-write-issued? (atom false)
                        registry-published? (atom false)
                        branch-was-registered? (atom nil)
                        head-before-registration (atom ::not-read)]
                    (try
                      (let [preparation-result
                            #?(:clj
                               (let [prepared (prepare-secondary-generations
                                               db preparations* attempt-id)]
                                 (if sync?
                                   (take-lifecycle!! prepared)
                                   (<?- prepared)))
                               :cljs {:db db :key-maps {}})
                            prepared-db (:db preparation-result)
                            key-maps (:key-maps preparation-result)
                        ;; Seal secondaries first, then compute the audit-grade
                        ;; cid from the stored form that names those exact
                        ;; generations. Same pattern as writing/commit!.
                            parents (<?- (parent-commits store parents opts))
                            db-with-parents (-> prepared-db
                                                (assoc-in [:config :branch] branch)
                                                (assoc-in [:meta :datahike/parents] parents))
                            {:keys [cid record schema-write], pending-kvs :writes}
                            (<?- (flush-record db-with-parents key-maps {:apart? true} sync?))
                            _ (reset! primary-commit-id* cid)
                            _ (reset! secondary-index-keys* key-maps)
                        ;; Same opt-out as datahike.writing/commit!: no
                        ;; commit-graph store → no separate cid record.
                            commit-graph? (get (:config prepared-db) :commit-graph? true)
                        ;; With :crypto-hash? the id is that of the content, otherwise it is
                        ;; new. The commit can be there already, and later ones build on
                        ;; its record as it is.
                            existing (when commit-graph? (<?- (k/get store (keys/commit cid) nil opts)))
                            ;; The head takes the roots of that record, but its branch and its
                            ;; secondary generations are its own: the id covers neither.
                            head (cond-> (or existing record)
                                   existing (-> (assoc-in [:config :branch] branch)
                                                (dissoc :secondary-index-keys)
                                                (merge (select-keys record [:secondary-index-keys]))))
                            branch-key (keys/branch branch)]

                  ;; Register the logical root while the GC guard is held. If
                  ;; the following head write has an ambiguous outcome, GC can
                  ;; resolve whichever head is actually present instead of
                  ;; sweeping a landed generation hidden behind an unregistered
                  ;; branch name.
                        (let [registered (known-branches (<?- (k/get store keys/branches nil opts)))
                              old-head (<?- (k/get store branch-key nil opts))
                              registered? (contains? registered branch)
                              head (sh/head-form head (or (when registered? (get-in old-head [:meta :datahike/incarnation]))
                                                          (random-uuid)))]
                          (reset! branch-was-registered? registered?)
                          (reset! head-before-registration old-head)
                          (<?- (update-branches! store #(conj % branch) opts))
                          (reset! registry-published? true)

                  ;; Write all data. The branch head is a MUTABLE pointer and goes LAST,
                  ;; after every value it names — the barrier invariant, as in commit!.
                          (if (multi-key-capable? store)
                      ;; ORDERED vec, not a map: konserve applies a [k v] seq in sequence
                      ;; order, and a map batch makes NO ordering promise (konserve.core/
                      ;; multi-assoc). The batch is atomic here, so this is not about torn
                      ;; writes — it is so a konserve-sync subscriber RELAYS the batch in
                      ;; the order it was committed, instead of possibly landing the head
                      ;; on a replica before the nodes it references. Mirrors commit!.
                            (let [fenced? (some? (k/conditional-write-domain store))
                                  writes (cond-> (vec pending-kvs)
                                           schema-write  (conj schema-write)
                                           (and commit-graph? (not existing)) (conj [(keys/commit cid) record])
                                           (not fenced?) (conj [branch-key head]))]
                              (when-not fenced?
                                (reset! head-write-issued? true))
                              (when (seq writes)
                                (<?- (k/multi-assoc store writes opts)))
                            ;; Conditional heads cannot live in multi-assoc: its
                            ;; per-key locks cannot make check-all/write-all one
                            ;; atomic operation. Values land first, then the head.
                              (when fenced?
                                (reset! head-write-issued? true)
                                (<?- (assoc-current! store branch-key head opts true))))
                            (do
                              (<?- (write-pending-kvs! store pending-kvs sync?))
                              (when-let [[schema-key schema-record] schema-write]
                                (<?- (k/assoc store schema-key schema-record opts)))
                              (when (and commit-graph? (not existing))
                                (<?- (k/assoc store (keys/commit cid) record opts)))
                              (reset! head-write-issued? true)
                              (<?- (assoc-current! store branch-key head opts true)))))

                        #?(:clj
                           (let [released (release-secondary-generations!
                                           @preparations*
                                           {:status :committed
                                            :attempt-id attempt-id
                                            :branch branch
                                            :store store
                                            :secondary-index-keys key-maps
                                            :primary-commit-id cid})]
                             (if sync?
                               (take-lifecycle!! released)
                               (<?- released))))
                        nil)
                      (catch #?(:clj Throwable :cljs :default) e
                        (let [definitive-abort?
                              (or (not @head-write-issued?)
                                  (= :konserve/revision-mismatch
                                     (:type (ex-data e))))]
                          #?(:clj
                             (let [released
                                   (release-secondary-generations!
                                    @preparations*
                                    (if definitive-abort?
                                      {:status :aborted
                                       :attempt-id attempt-id
                                       :branch branch
                                       :cause e}
                                      {:status :unknown
                                       :attempt-id attempt-id
                                       :branch branch
                                       :store store
                                       :primary-commit-id @primary-commit-id*
                                       :secondary-index-keys
                                       @secondary-index-keys*
                                       :cause e}))]
                               (if sync?
                                 (take-lifecycle!! released)
                                 (<?- released))))
                          ;; Registration precedes the head only to make an
                          ;; ambiguous landed head discoverable to GC. Undo our
                          ;; newly-added registry entry on a definitive failure,
                          ;; but only while the head is still exactly what we
                          ;; observed. A concurrent force that moved it owns the
                          ;; now-live branch and must keep the entry.
                          (when (and definitive-abort?
                                     @registry-published?
                                     (false? @branch-was-registered?)
                                     (= @head-before-registration
                                        (<?- (k/get store (keys/branch branch) nil opts))))
                            (<?- (update-branches! store #(disj % branch) opts))))
                        #?(:clj
                           (throw (ex-info (.getMessage ^Throwable e)
                                           (assoc (or (ex-data e) {})
                                                  :datahike/attempt-id attempt-id)
                                           e))
                           :cljs (throw e)))
                      (finally (guard/done! gc-sid gc-token)))))))))

(defn commit-id
  "Retrieve the commit-id for this db."
  [db]
  (db-check db)
  (get-in db [:meta :datahike/commit-id]))

(defn parent-commit-ids
  "Retrieve the set of parent commit ids from db."
  [db]
  (db-check db)
  (some-> (get-in db [:meta :datahike/parents]) set))

(defn- read-snapshot
  "The store's header is checked before the snapshot is read
   (`checked-store!`), and the snapshot before it is decoded (`check-head!`)."
  [conn-or-store key {:keys [sync?]}]
  (let [store (extract-store conn-or-store)
        opts {:sync? sync?}]
    (async+sync sync? *default-sync-translation*
                (go-try-
                 (let [store (<?- (sh/checked-store! store opts))]
                   (when-let [raw-db (<?- (k/get store (keys/named key) nil opts))]
                     (<?- (stored->db-read-only (sh/check-head! store raw-db) store sync?))))))))

(defn commit-as-db
  "Loads the database stored at this commit id.
   First argument can be a connection, db value, or raw konserve store."
  ([conn-or-store cid] (commit-as-db conn-or-store cid {:sync? true}))
  ([conn-or-store cid opts]
   (commit-id-check cid)
   (read-snapshot conn-or-store cid opts)))

(defn branch-as-db
  "Loads the database stored at this branch.
   First argument can be a connection, db value, or raw konserve store."
  ([conn-or-store branch] (branch-as-db conn-or-store branch {:sync? true}))
  ([conn-or-store branch opts]
   (branch-check branch)
   (read-snapshot conn-or-store branch opts)))

(defn merge!
  "Create a merge commit to the current branch of this connection for parent
  commit uuids or branch keywords. It is the responsibility of the caller to
  make sure that tx-data contains the data to be merged into the branch from
  the parents. This function ensures that the parent commits are properly tracked.

  Routed through the writer for proper serialization with concurrent transactions.
  Returns a tx-report (sync) or promise/channel (async)."
  ([conn parents tx-data]
   (merge! conn parents tx-data nil))
  ([conn parents tx-data tx-meta]
   (parent-check parents)
   @(datahike.writer/merge-db! conn {:parents parents
                                     :tx-data tx-data
                                     :tx-meta tx-meta})))

(defn merge-async!
  "Async version of merge!. Returns a promise (CLJ) or channel (CLJS)."
  ([conn parents tx-data]
   (merge-async! conn parents tx-data nil))
  ([conn parents tx-data tx-meta]
   (parent-check parents)
   (datahike.writer/merge-db! conn {:parents parents
                                    :tx-data tx-data
                                    :tx-meta tx-meta})))

(defn- run-fast-forward! [{:keys [sync?]} submit]
  #?(:cljs (when sync?
             (throw (ex-info "Synchronous fast-forward is not supported in ClojureScript."
                             {:type :fast-forward/sync-not-supported}))))
  (let [result (submit)]
    #?(:clj (if sync? @result result)
       :cljs result)))

(defn fast-forward!
  "Make an existing commit the head of this connection's branch, like
  `git merge --ff-only`. `target` is a commit id or a branch in the same store.
  The current head must be an ancestor of it; otherwise nothing changes and the
  error has `:type :fast-forward/diverged`. The commit keeps its id and no new
  commit is written.

  The target is protected from garbage collection meanwhile, except from one with
  a cutoff (`remove-before`) that another process is already running.

  Goes through the writer, so it is ordered with transactions. The connection
  shows the new head, `listen-commits!` callbacks get an event with
  `:fast-forward? true`, and `listen!` callbacks the returned report. Neither
  has datoms: compare `:db-before` with `:db-after` for the difference.

  Returns `{:db-before :db-after :tx-data [] ...}`, or with `{:sync? false}` a
  promise (CLJ) or channel (CLJS) of it. `:db-after` is `:db-before` if the
  branch was at the target already."
  ([conn target] (fast-forward! conn target #?(:clj {:sync? true} :cljs {:sync? false})))
  ([conn target opts]
   (run-fast-forward! opts #(datahike.writer/fast-forward! conn target))))

(defn compare-and-fast-forward!
  "Like `fast-forward!`, provided the durable branch head still equals
  `expected-head`, a commit UUID. The writer checks even when already at
  `target`. A mismatch raises `:fast-forward/stale-head` with `:expected-head`
  and `:actual-head`. A concurrent change during publication raises
  `:datahike/head-conflict`. Requires a store supporting conditional writes
  (`:datahike/fencing-unavailable` otherwise)."
  ([conn expected-head target]
   (compare-and-fast-forward! conn expected-head target #?(:clj {:sync? true} :cljs {:sync? false})))
  ([conn expected-head target opts]
   (run-fast-forward! opts #(datahike.writer/compare-and-fast-forward! conn expected-head target))))
