(ns datahike.gc
  (:require [clojure.set :as set]
            [datahike.commit-delta :as delta]
            [datahike.config :as dc]
            [datahike.constants :as c]
            [datahike.datom :as dd]
            [datahike.gc-guard :as guard]
            [datahike.gc-roots :as roots]
            [datahike.index.interface :refer [-mark -seed-root! -slice with-storage]]
            [datahike.index.secondary :as sec]
            [datahike.schema :as schema]
            [datahike.store :as ds]
            [datahike.store-header :as sh]
            [konserve.core :as k]
            [konserve.gc :refer [sweep!]]
            [replikativ.logging :as log]
            ;; `async+sync` and the superv operators are MACROS: ClojureScript
            ;; needs :refer-macros for them, while `S` is an ordinary var needing
            ;; a plain :refer on both. Written as two whole libspecs rather than
            ;; with a reader conditional on the OPTION key, because
            ;; `#?(:clj :refer :cljs :refer-macros)` beside a second `:refer`
            ;; expands to a duplicate `:refer` on the JVM.
            #?(:clj  [konserve.utils :as ku :refer [async+sync *default-sync-translation*]]
               :cljs [konserve.utils :as ku
                      :refer [*default-sync-translation*]
                      :refer-macros [async+sync]])
            #?(:clj  [superv.async :refer [<? S go-try <<? go-try- <?-]]
               :cljs [superv.async :refer [S]
                      :refer-macros [<? go-try <<? go-try- <?-]])
            ;; go-loop drives start-background-gc!'s scheduler. On cljs the
            ;; macros come in through this one libspec: a second, :require-macros
            ;; spec of the same namespace is refused by the ClojureScript
            ;; compiler (only shadow-cljs accepted it).
            #?(:clj  [clojure.core.async :as async :refer [go-loop]]
               :cljs [clojure.core.async :as async :refer [go-loop go]])
            [datahike.schema-cache :as sc])
  #?(:clj  (:import [java.util Date])))

;; meta-data does not get passed in macros
(defn get-time [d]
  (.getTime ^Date d))

(defn- attr-store-refs
  "The object ids named by the VALUES of `attr` in the AEVT index `aevt`. For a
   key-bearing value type THE VALUE IS THE KEY, so this is just the attribute's
   values.

   Slices exactly the attribute's range, so the cost is O(its datoms), not O(the
   database)."
  [aevt attr]
  (into #{}
        (map :v)
        (-slice aevt
                (dd/datom c/e0 attr nil c/tx0)
                (dd/datom c/emax attr nil c/txmax)
                :aevt)))

(defn- store-refs
  "The object ids this record's datom VALUES name — what a `:db.type/store-ref`
   keeps alive (`datahike.schema/key-bearing-value-types`).

   THE MARK DOES NOT SEE THESE OTHERWISE. It walks the index TREES and collects
   node addresses; it never looks inside a datom's value. So an object named only
   by a value is unreachable from the mark's point of view, and the sweep deletes
   it. That is the whole reason this exists.

   ZERO COST WHEN UNUSED: if the schema declares no attribute of a key-bearing
   type — which is every database that does not use the feature — this returns
   immediately, having sliced nothing.

   Under `:keep-history?` the TEMPORAL index is scanned too: a retracted store-ref
   datom is still readable `as-of` an earlier tx, so the object it names must
   outlive the retraction. (`:db/noHistory` attributes are NOT retained there, which
   is why `schema/key-bearing-misuse` refuses to combine the two.)"
  [config schema ident-ref-map aevt taevt]
  (let [attrs (into []
                    (keep (fn [[ident attr-def]]
                            (when (contains? schema/key-bearing-value-types
                                             (:db/valueType attr-def))
                              ;; With :attribute-refs? the datoms hold the attribute's
                              ;; EID, not its ident — slice by what is actually stored.
                              (if (:attribute-refs? config)
                                (get ident-ref-map ident)
                                ident))))
                    schema)]
    (if (empty? attrs)
      #{}
      (reduce (fn [acc attr]
                (cond-> (set/union acc (attr-store-refs aevt attr))
                  taevt (set/union (attr-store-refs taevt attr))))
              #{} attrs))))

(defn- require-branches
  "The `:branches` set as read from the store, or a refusal to collect.

   A store that holds a database always names at least one branch. Reading back
   nothing means the READ failed, not that there is nothing to keep — and a
   collector that proceeded would whitelist only `:branches` itself and delete
   every head, commit and index node in the store. That is the dev.simm.is
   system-DB loss (2026-09-29): the read's go block died on a
   `java.lang.Error`, which `go-try` does not catch, so its channel closed
   empty and the take returned nil."
  [branches]
  (if (and (coll? branches) (seq branches))
    branches
    (log/raise "Store names no branches; refusing to collect, as an empty mark would sweep the whole store."
               {:type :gc-branches-unreadable
                :branches branches})))

(defn- require-complete-mark
  "`walked` — one mark per seed, or a refusal to sweep.

   `async/merge` + `<<?` rethrows a seed's walk that RETURNED an exception, but a
   walk whose go block DIED never returns anything: `go-try` catches `Exception`,
   not `Error`, so an `AssertionError` (core.async's 1024-pending-takes limit),
   `StackOverflowError` or `OutOfMemoryError` closes the channel empty and the
   merge simply yields one result fewer. Unchecked, that seed's whole tree is
   missing from the whitelist and the sweep deletes it."
  [seeds walked]
  (let [walked (vec walked)]
    (when-not (and (= (count seeds) (count walked))
                   (every? map? walked))
      (log/raise "Garbage collection mark is incomplete; refusing to sweep."
                 {:type :gc-incomplete-mark
                  :seeds (count seeds)
                  :walked (count walked)}))
    walked))

(defn- answered
  "`value`, or a refusal to collect if it is nil. Reads of the mark pass
   `::absent` for a key that is not there, so nil means that the read died and
   its channel closed empty (see `require-complete-mark`)."
  [value key]
  (when (nil? value)
    (log/raise "A read of the garbage collection mark was not answered; refusing to sweep."
               {:type :gc-unanswered-read :key key}))
  value)

(defn- new-walk-state []
  {;; The schema is content-addressed, so every commit that did not change it
   ;; names the SAME object.
   :schema-cache (atom {})
   ;; The key-maps of the secondary generations that are marked already.
   :marked-secondaries (atom #{})
   ;; The commits a walk has taken on. Branches share most of their history.
   :commits (atom #{})
   ;; Those taken on only because another commit builds on them, see `next-commit`.
   :gaps (atom #{})})

(defn- take-on!
  "Whether `commit-id` is still to be walked. It is then the caller's to walk."
  [commits commit-id]
  (let [[before _] (swap-vals! commits conj commit-id)]
    (not (contains? before commit-id))))

(defn- next-commit
  "The next one to visit, as `[key gap? to-walk gaps]`, or nil. `to-walk` are commits whose
   parents are walked as well, `gaps` those that a kept commit only builds on
   (`datahike.commit-delta`): they are kept whole, but not for that what came before them.
   They come last, because most of them are walked anyway."
  [to-walk gaps]
  (if (seq to-walk)
    [(peek to-walk) false (pop to-walk) gaps]
    (when-let [cid (first gaps)]
      [cid true to-walk (disj gaps cid)])))

(defn- mark-secondary!
  "The keys of a secondary generation, or nil if this collection has marked it
   before: most commits change no secondary index and name the generation of
   their parent. `marked` is shared by all walks, whose results are united."
  [key-map store marked]
  (when-not (contains? @marked key-map)
    (let [reachable (sec/mark-from-key-map key-map store)]
      (swap! marked conj key-map)
      reachable)))

(defn- reachable-in-branch
  "Walk from the record under the key `branch`, a branch head or a GC root, or
   from the `:record` in `opts` in its place.
   `walk-state` is what the walks of one collection share, see `new-walk-state`.
   Only together do their results name everything that is reachable."
  [store branch after-date config {:keys [schema-cache marked-secondaries commits gaps]} opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [seed (or (:record opts) (<?- (k/get store branch nil (dissoc opts :record))))
          opts (dissoc opts :record)
          seen (atom nil)
          taken-gaps gaps
          head-cid (get-in seed [:meta :datahike/commit-id])]
      (loop [to-walk        [branch]
             gaps           #{}
             visited        #{}
             reachable      (hash-set branch head-cid)
             refs           #{}
             external-roots #{}
             building-secondary? false]
        (if-let [[to-check gap? to-walk gaps] (next-commit to-walk gaps)]
          (if (or (visited to-check)
                  (if gap?
                    (or (contains? @commits to-check) (not (take-on! taken-gaps to-check)))
                    (and (uuid? to-check) (not= to-check branch)
                         (not (take-on! commits to-check)))))
            (recur to-walk gaps visited reachable refs external-roots building-secondary?)
            (if-let [record (when-let [raw (if (= to-check branch)
                                             seed
                                             (let [record (answered (<?- (k/get store to-check ::absent opts)) to-check)]
                                               (when (not= ::absent record) record)))]
                              (<?- (delta/resolve-roots store raw (assoc opts :seen seen))))]
              (let [{:keys                         [eavt-key avet-key aevt-key
                                                    temporal-eavt-key temporal-avet-key temporal-aevt-key
                                                    eavt-root aevt-root avet-root
                                                    temporal-eavt-root temporal-aevt-root temporal-avet-root
                                                    schema-meta-key secondary-index-keys]
                     {:keys [datahike/parents
                             datahike/created-at
                             datahike/updated-at]} :meta}
                    record
                    ;; A synthetic checkpoint record may carry no dates; it has
                    ;; no parents to walk either, so "not in range" is exact.
                    in-range? (if-let [d (or updated-at created-at)]
                                (> (get-time d) (get-time after-date))
                                false)]
                (let [sec-reachable (when (seq secondary-index-keys)
                                      (reduce-kv
                                       (fn [acc _idx-ident key-map]
                                         (set/union acc (mark-secondary! key-map store marked-secondaries)))
                                       #{} secondary-index-keys))
                      sec-external-roots
                      (when (seq secondary-index-keys)
                        (into #{}
                              (keep (fn [[_idx-ident key-map]]
                                      (sec/external-root-from-key-map key-map)))
                              secondary-index-keys))
                          ;; Stored roots are storage-detached; bind them to
                          ;; this store's storage so -mark can walk the tree.
                          ;; A root that `delta/resolve-roots` worked out has no
                          ;; object in the store. Seed it into the with-storage
                          ;; COPY (owned, unpublished) — never into the stored
                          ;; record's index, which may be shared through the
                          ;; store's cache (mirrors stored->db) — so that only
                          ;; its children are fetched.
                          ;;
                          ;; `bind` returns that copy so the SAME seeded instance
                          ;; serves both -mark (walk the tree) and -slice (read the
                          ;; datoms, for store-refs) — seeding a second one would
                          ;; duplicate the work and re-open the shared-record hazard
                          ;; above.
                      bind (fn [idx root]
                             (cond-> (with-storage (:index config) idx (:storage store))
                               root (-seed-root! root)))
                      aevt'  (when aevt-key (bind aevt-key aevt-root))
                      taevt' (when (and (:keep-history? config) temporal-aevt-key)
                               (bind temporal-aevt-key temporal-aevt-root))
                            ;; The schema names which attributes can hold store-refs.
                            ;; It is content-addressed and rarely changes, so memoize
                            ;; it across the whole collection rather than re-reading
                            ;; it for every commit in the window.
                      schema-meta (when schema-meta-key
                                    (if-let [cached (get @schema-cache schema-meta-key)]
                                      cached
                                      (let [sm (<?- (k/get store schema-meta-key nil opts))]
                                        (swap! schema-cache assoc schema-meta-key sm)
                                        sm)))
                            ;; Mirror stored->db's schema fallback so gc reads the
                            ;; schema exactly as the db reconstructs it. This does NOT
                            ;; guard store-refs: `(:schema record)` is non-nil only for
                            ;; old inline-schema databases, which predate
                            ;; :db.type/store-ref and so declare no key-bearing
                            ;; attribute (store-refs → #{} regardless).
                      schema (or (:schema schema-meta) (:schema record))
                      ;; A record that NAMES a schema-meta key and cannot produce
                      ;; it leaves the mark unable to say which attributes are
                      ;; key-bearing, so `store-refs` below reports NONE and the
                      ;; sweep deletes blobs the database still names. The same
                      ;; nil also makes `head-building-secondary?` false, so a
                      ;; collection no longer defers to a building secondary
                      ;; index. Both are the mark quietly reporting less than the
                      ;; truth, which is exactly what a sweep may not do.
                      ;;
                      ;; Conditioned on the KEY, not on the nil schema: a record
                      ;; with no `:schema-meta-key` is either a pre-out-lining
                      ;; database (schema inline, so not nil here) or a bulk-import
                      ;; CHECKPOINT (`datahike.migrate`), which carries no schema by
                      ;; construction and whose blobs travel in `:datahike.gc/keys`
                      ;; instead. Refusing on a nil schema alone would break every
                      ;; index build.
                      _ (when (and schema-meta-key (nil? schema))
                          (log/raise "Schema metadata missing from store; cannot determine which attributes hold store-refs, so this collection would under-report what is reachable."
                                     {:type :schema-meta-missing
                                      :schema-meta-key schema-meta-key
                                      :record to-check
                                      :branch branch}))
                      ;; Only the seed record is the CURRENT branch/root head.
                      ;; Historical commits may legitimately contain an old
                      ;; :building schema after the live head made it :ready;
                      ;; letting those defer GC would retain forever whenever
                      ;; history is kept.
                      head-building-secondary?
                      (and (= to-check branch)
                           (or (= :building (get-in record [:avet-build :status]))
                               (some (fn [[_ entry]]
                                       (= :building (:db.secondary/status entry)))
                                     schema)))
                            ;; Kept SEPARATE from the node addresses, not folded in.
                            ;; A store-ref names an object; it does NOT say where the
                            ;; bytes live. If they are in this konserve store, the
                            ;; sweep protects and reclaims them (gc-storage! unions
                            ;; these in). If they are somewhere else — a raw S3 prefix
                            ;; the browser uploads to directly, a CDN — the sweep here
                            ;; can do nothing with them, but `reachable-store-refs`
                            ;; hands the set to the application, which knows how to
                            ;; delete from wherever it put them.
                      ;; Literal extra keys a ROOT record may carry
                      ;; (`:datahike.gc/keys`): blob ids an import restored
                      ;; before any datom names them, a user upload awaiting its
                      ;; transaction. Unioned into BOTH sets — the sweep spares
                      ;; them, and `reachable-store-refs` reports them to the
                      ;; application's own blob sweep. Ordinary commit records
                      ;; never carry the field.
                      extra-keys (set (:datahike.gc/keys record))
                      record-refs (set/union
                                   (if (and schema aevt')
                                     (store-refs config schema
                                                 (:ident-ref-map schema-meta) aevt' taevt')
                                     #{})
                                   extra-keys)
                      new-reachable (cond-> (set/union reachable #{to-check}
                                                       extra-keys
                                                       (delta/dependencies record)
                                                       (when schema-meta-key #{schema-meta-key}))
                                      ;; A checkpoint record may name only the
                                      ;; trees built so far; absent families are
                                      ;; simply not walked. A COMMIT record always
                                      ;; has all of them.
                                      eavt-key (set/union (-mark (bind eavt-key eavt-root)))
                                      aevt-key (set/union (-mark aevt'))
                                      avet-key (set/union (-mark (bind avet-key avet-root)))
                                      (and (:keep-history? config) temporal-eavt-key)
                                      (set/union (-mark (bind temporal-eavt-key temporal-eavt-root)))
                                      (and (:keep-history? config) temporal-aevt-key)
                                      (set/union (-mark taevt'))
                                      (and (:keep-history? config) temporal-avet-key)
                                      (set/union (-mark (bind temporal-avet-key temporal-avet-root)))
                                      sec-reachable
                                      (set/union sec-reachable))]
                  ;; The commits a record builds on stay whole, out of range or
                  ;; not: their records are kept for this one, and one that is
                  ;; there can be read.
                  (recur (cond-> to-walk (and in-range? (not gap?)) (into parents))
                         (into gaps (remove visited) (:gap (:delta record)))
                         (cond-> visited (not gap?) (conj to-check))
                         new-reachable
                         (set/union refs record-refs)
                         (set/union external-roots sec-external-roots)
                         (or building-secondary?
                             head-building-secondary?))))
                    ;; Record absent: already swept by an earlier pass with a
                    ;; narrower window, or the store runs :commit-graph? false
                    ;; and never persisted it. Lineage ends here — nothing to
                    ;; mark. (Without this guard the nil destructure NPEs at
                    ;; get-time.)
              (if (and (:require-head? opts) (= to-check branch))
                ;; The SEED of a branch walk is its head, which the branch's
                ;; existence in `:branches` promises. Absent means the read
                ;; failed (or the head was lost already); marking only the key
                ;; itself would let the sweep take the head's whole tree.
                (log/raise "Branch head unreadable during garbage collection mark; refusing to sweep."
                           {:type :gc-branch-head-unreadable
                            :branch branch})
                (recur to-walk gaps (conj visited to-check) reachable refs external-roots
                       building-secondary?))))
          {:reachable reachable
           :store-refs refs
           :external-secondary-roots external-roots
           :building-secondary? building-secondary?}))))))

(defn- external-secondary-roots-in-branch
  "Walk only commit envelopes and external secondary key-maps. Unlike the full
   primary-store mark, this read-only discovery does not restore or require
   flushed primary PSS roots."
  [store branch after-date opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (loop [to-walk [branch] gaps #{} visited #{} external-roots #{}]
      (if-let [[to-check gap? to-walk gaps] (next-commit to-walk gaps)]
        (if (visited to-check)
          (recur to-walk gaps visited external-roots)
          (if-let [record (<?- (k/get store to-check nil opts))]
            (let [{:keys [secondary-index-keys delta]}
                  record
                  {:keys [datahike/parents
                          datahike/created-at
                          datahike/updated-at]}
                  (:meta record)
                  in-range? (if-let [d (or updated-at created-at)]
                              (> (get-time d) (get-time after-date))
                              false)
                  record-roots
                  (into #{}
                        (keep (fn [[_idx-ident key-map]]
                                (sec/external-root-from-key-map key-map)))
                        secondary-index-keys)]
              (recur (cond-> to-walk (and in-range? (not gap?)) (into parents))
                     (into gaps (remove visited) (:gap delta))
                     (conj visited to-check)
                     (set/union external-roots record-roots)))
            (recur to-walk gaps (conj visited to-check) external-roots)))
        external-roots)))))

(def ^:const DEFAULT_SWEEP_MIN_AGE_MS
  "The floor under an EXCLUSIVE local writer: OFF, so single-process collection
   behaves exactly as it always has. See [[DEFAULT_SHARED_SWEEP_MIN_AGE_MS]] for
   every other writer configuration, and [[default-min-age-ms]] for the choice.

   Not a hedge — where the writer lives, `safe-point` is EXACT, so a wall-clock
   floor on top of it can only retain garbage the collector was right about. The
   floor is not a safety margin for that case, it is a SUBSTITUTE for information
   that a different process does not have.

   And the substitute cannot have a useful default: the value has to exceed the
   longest values-then-pointer window a deployment's writers can have, which is a
   property of the deployment and not of datahike. A default large enough to be
   meaningful would be wrong for most stores and would silently slow reclamation
   for everyone; a default small enough to be harmless would not protect anyone
   while looking as though it did.

   So under an exclusive writer it is opt-in. See [[gc-storage!]]."
  0)

(def ^:const DEFAULT_SHARED_SWEEP_MIN_AGE_MS
  "The floor whenever this process is NOT the sole writer — a shared local writer
   (`:writer-ownership :shared`, the default), or a remote writer backend where
   the writes happen elsewhere entirely: 15 minutes.

   Under those configurations the safe point is blind by construction: a commit
   in flight in another process has written its objects and not yet flipped the
   head, and nothing in this heap records that. With no floor the very next
   sweep deletes them and the other process's head then lands on nothing — under
   the DEFAULT configuration, silently. A floor is the only cross-process
   protection there is, so it is on by default where it is needed.

   Fifteen minutes is the longest single request on the platforms where shared
   writers are used (AWS Lambda), which bounds the values-then-pointer window of
   a writer that awaits its transacts. It is a DEFAULT, not a guarantee: a
   writer that dispatches and returns without awaiting, a suspended process
   (#960), or a clock difference between processes — the `:last-write` stamps
   the sweep compares against come from each writer's own clock — can exceed it,
   and then the exposure this floor exists to close is open again. Pass a larger
   `:min-age-ms` that covers your longest window PLUS your largest skew. The
   price of the default is that garbage younger than fifteen minutes survives
   until the next cycle; `{:min-age-ms 0}` restores the unfloored sweep for a
   caller that knows this process is alone."
  (* 15 60 1000))

(defn default-min-age-ms
  "The sweep floor `gc-storage!` applies when the caller passes none, derived
   from the collecting connection's writer configuration: zero for an exclusive
   local writer, [[DEFAULT_SHARED_SWEEP_MIN_AGE_MS]] otherwise. Ownership is the
   connection's own statement about whether other writers may exist, which is
   exactly the fact the floor substitutes for."
  [config]
  (if (dc/local-exclusive-writer? config)
    DEFAULT_SWEEP_MIN_AGE_MS
    DEFAULT_SHARED_SWEEP_MIN_AGE_MS))

;; Collections with a cutoff in this process, per store id: how many are
;; running (`:active`) and how many have started (`:generation`). A cutoff
;; drops commits older than it from the mark, which durable roots do not
;; prevent (a `:ref` root keeps its ancestry under the same `remove-before`
;; gating as a branch). A long reader of old commits — the graph export —
;; refuses to start while one is active and fails if the generation moved by
;; the time it publishes. `gc-storage!` registers before it reads anything and
;; deregisters in the `finally` of its own body. In-process only, like the
;; guard: a collector in another process is not seen. Entries are kept after
;; their collection ends (the generation must outlive it), so the map is
;; bounded by the distinct stores this process has collected with a cutoff.
(defonce ^:private cutoff-runs (atom {}))

(defn cutoff-collections
  "`{:active n :generation g}` for the collections with a cutoff
   (`remove-before` after the epoch) on `store-id` in this process: how many
   are running and how many have started."
  [store-id]
  (merge {:active 0 :generation 0} (get @cutoff-runs store-id)))

(defn- cutoff? [remove-before]
  (boolean (and remove-before (pos? (get-time remove-before)))))

(defn- begin-cutoff! [store-id]
  (swap! cutoff-runs update store-id
         (fn [{:keys [active generation] :or {active 0 generation 0}}]
           {:active (inc active) :generation (inc generation)})))

(defn- end-cutoff! [store-id]
  (swap! cutoff-runs update-in [store-id :active] dec))

(defn- check-collecting-db!
  "Refuse to collect under `db` unless it is the store's database, after the
   header check: its create-time settings must be the header's (they decide
   which trees are marked: the temporal indexes, attribute-ref edges), and its
   lineage (`:datahike/id`) must be that of the branch head now in the store.
   A store id survives delete/recreate; `:datahike/id` does not, so a database
   replaced under the same store is refused here rather than collected with
   the previous database's view of it. A branch with no head names no
   lineage to compare.

   Returns the config to collect with: `db`'s, with the header's create-time
   settings over it. The check above only compares the settings `db` carries;
   one it lacks must not fall back to a default during the mark (an absent
   `:keep-history?` would skip the temporal trees and sweep live nodes)."
  [{:keys [config store] :as db}]
  (go-try S
          (sh/check-head! store db)
          (when-let [head (<? S (k/get store (:branch config) nil {:sync? false}))]
            (sh/check-head! store head)
            (let [collecting (get-in db [:meta :datahike/id])
                  current (get-in head [:meta :datahike/id])]
              (when (not= collecting current)
                (throw (ex-info (str "The database being collected is not the one in the store: it "
                                     "was replaced under the same store. Reconnect.")
                                {:error :datahike.store/lineage-changed
                                 :type :database-lineage-changed
                                 :branch (:branch config)
                                 :collecting-db collecting
                                 :stored-db current})))))
          (:config (sh/with-header-settings store db))))

(defn- version
  "What tells whether the record of a branch or root was replaced. Not its value:
   a record holds index roots, and two reads of the same one can be unequal."
  [record]
  (or (:datahike.gc/rev record) ; each rewrite of a checkpoint
      (get-in record [:meta :datahike/commit-id])
      record))

(defn- read-current
  "`[value revision]` of the mutable `key`, past the frontend of a tiered store,
   which can be behind. Without conditional writes the revision is nil."
  [store key]
  (go-try S
          (let [revisioned? (some? (k/conditional-write-domain store))
                answer (<? S (k/get store key ::absent
                                    (cond-> {:sync? false} revisioned? (assoc :with-revision? true))))
                [value :as current] (if revisioned? answer [answer nil])]
            (answered value key)
            current)))

(defn- read-all
  "`{key [value revision]}` of the mutable `keys`, read in parallel."
  [store keys]
  (go-try S
          (->> keys
               (map (fn [key]
                      (go-try S {key (answered (<? S (read-current store key)) key)})))
               async/merge
               (<<? S)
               (require-complete-mark keys)
               (into {}))))

(defn- same-commit? [record record']
  (let [commit-id (get-in record [:meta :datahike/commit-id])]
    (and (some? commit-id) (= commit-id (get-in record' [:meta :datahike/commit-id])))))

(defn- commits-between
  "What a branch named from the head `before` to the head `after`, both
   included, or nil if that cannot be told: the commit records in between are
   gone or were never kept, or a commit has several parents."
  [store before after]
  (go-try S
          (loop [record after commits [after] n 0]
            (let [parents (get-in record [:meta :datahike/parents])
                  parent (first parents)]
              (cond
                (not (and (= 1 (count parents)) (uuid? parent) (< n 100))) nil
                (= parent (get-in before [:meta :datahike/commit-id])) (conj commits before)
                :else (let [record (answered (<? S (k/get store parent ::absent {:sync? false})) parent)]
                        (when (not= ::absent record)
                          (recur record (conj commits record) (inc n)))))))))

(defn- capture
  "Records that together name everything that the branches and GC roots retained
   at ONE moment, as `{:branches names :records [[key record]]}`, or nil if there
   is no such moment.

   We read the lists of branches and roots, the record of each, the records a
   second time and then the lists. Between the two readings of the records lies
   the moment: a record that both times is the same was so then. A branch that
   has moved on named one of the commits in between, and we take them all.
   Otherwise a value could be handed from a branch that is yet to be read to one
   that was read already, and be dropped by the first before its turn comes. A
   list or a checkpoint that has changed does not tell what it was, so we start
   again. So we do after a `force-branch!`, whose parents need not tell what the
   branch named before.

   A single branch without roots has nobody to hand a value to, so one reading
   is enough.

   Without revisions we cannot tell that a value was replaced and restored."
  [store]
  (go-try S
          (loop [attempt 0]
            (let [lists (answered (<? S (read-all store [roots/registry-key :branches])) :branches)
                  [registry] (get lists roots/registry-key)
                  [branches] (get lists :branches)
                  branches (set (require-branches (when (not= ::absent branches) branches)))
                  ;; expired roots as well: what `reap-expired!` left can be renewed
                  root-keys (when (not= ::absent registry)
                              (into #{} (map roots/record-key) (keys registry)))
                  records (answered (<? S (read-all store (into branches root-keys))) :branches)
                  single? (= 1 (count records))
                  again (when-not single? (answered (<? S (read-all store (keys records))) :branches))
                  ;; last: `force-branch!` writes the list before the head
                  lists-again (answered (<? S (read-all store (keys lists))) :branches)
                  same? (fn [[value revision] [value' revision'] same-value?]
                          (if (or revision revision')
                            (= revision revision')
                            (same-value? value value')))
                  seeds (when (every? (fn [[key before]] (same? before (get lists-again key) =)) lists)
                          (loop [[[key [record :as before]] & more] (seq records)
                                 seeds []]
                            (let [[record' :as after] (get again key)
                                  branch? (contains? branches key)]
                              (cond
                                (nil? key) seeds

                                (= ::absent record)
                                (if branch?
                                  (recur more (conj seeds [key nil])) ; the walk refuses it
                                  (answered nil key))

                                (or single? (same? before after #(= (version %1) (version %2))))
                                (recur more (conj seeds [key record]))

                                (and branch? (not= ::absent record') (not (same-commit? record record')))
                                (when-let [[head & commits] (<? S (commits-between store record record'))]
                                  (recur more (-> (conj seeds [key head])
                                                  (into (map (juxt #(get-in % [:meta :datahike/commit-id]) identity))
                                                        commits))))

                                :else nil))))]
              (cond
                seeds {:branches branches :records seeds}

                (< attempt 16)
                (do (<? S (async/timeout (* 2 attempt)))
                    (recur (inc attempt)))

                :else nil)))))

(defn gc-storage!
  "Invokes garbage collection on the database by whitelisting currently known branches.
  All db snapshots on these branches before remove-before date will also be
  erased (defaults to beginning of time [no erasure]). The branch heads will
  always be retained.

  The sweep deletes an unreachable object only if it was written before this
  store's SAFE POINT (`datahike.gc-guard/safe-point`) — NOT before `now`.

  WHY: a commit writes every value the new head references and only THEN flips the
  branch head (`datahike.writing/commit!`; the barrier invariant). For the duration
  of that sequence the commit's objects are on disk and reachable from NOTHING —
  the head still names the previous snapshot — while ALREADY being older than
  `now`. A mark that runs inside the window calls them garbage and a `now` cutoff
  deletes them; the head then lands pointing at deleted objects. The safe point is
  the instant before which that verdict is final, and it is exact: it is `now` when
  nothing is in flight, and the START of the oldest in-flight sequence otherwise.
  `branch!`, `force-branch!` and `create-database` take the same guard, so this
  holds for them too, though they never touch the writer.

  Note the safe point is NOT `remove-before`. `remove-before` is a MARK-side policy
  (how far back the commit graph stays reachable — how much history you keep) and
  makes GC collect MORE. The safe point is a SWEEP-side bound (how recently written
  an object may be and still be judged) and makes it collect LESS.

  PREFER TO RUN IT WHERE THE WRITERS ARE. The safe point is in-process state: it is
  exact for every writer in this JVM and blind to every other. With a single
  exclusive writer (`:writer-ownership :exclusive`) that is the whole picture, and
  `d/gc-storage` is a writer op, so it is already in the right place.

  COLLECTING FROM ANOTHER PROCESS — a cron sidecar, an offline job against the bucket
  — is possible, but ONLY because of `:min-age-ms`, and only if you choose that number
  deliberately. Such a collector cannot observe the writer's in-flight sequences: its
  `safe-point` reports `now` because ITS heap is idle, not because the store is quiet.
  `:min-age-ms` replaces that missing information with a wall-clock bound — spare
  anything written within the last N — so it must EXCEED THE LONGEST VALUES-THEN-POINTER
  WINDOW any writer can have.

  Sizing it: a writer that AWAITS ITS TRANSACTS has no such window open once the call
  returns, so the bound is one request — 15 minutes on AWS Lambda, which makes hours
  orders of magnitude conservative. A writer that dispatches a transaction and returns
  WITHOUT awaiting it breaks that reasoning, and so does a suspended process (see
  issue #960: a frozen Lambda resumes mid-sequence arbitrarily later). The price of a
  generous value is only delayed reclamation.

  A duration and not an instant, deliberately: the cutoff is compared against konserve's
  `:last-write` stamps, which come from its monotonic write clock, and a wall-clock
  `Date` from the caller is not comparable to those in a way anything would detect.

  SHARED WRITERS (`:writer-ownership :shared`, the default since #959) are exactly the
  other-process case: head fencing (#963) keeps two processes from losing each other's
  commits, but a fence guards the pointer, not the values — the objects of a commit in
  flight elsewhere are on disk and reachable from nothing, and this collector cannot
  see them. A collection under shared ownership therefore needs the floor as well.
  Readers are unconstrained.

  LONG SECONDARY BACKFILLS are the exception to a finite wall-clock floor. Their
  base snapshot has a durable GC root, but an adapter may write private Konserve
  objects for hours before its generation becomes publishable. While any current
  retained head says a secondary is `:building`, this function completes the mark
  but deliberately skips the sweep. This is a durable cross-process fence: it
  pauses reclamation, never the writer, and disappears with the ready commit. A
  future durable Konserve lease or adapter checkpoint can make that conservative
  deferral unnecessary.

  It also skips the sweep if branches and roots change so fast that it cannot
  read them all in between, with the warning `:datahike/gc-deferred-unsettled`.
  Commits do not count, unless there are several branches or roots and no commit
  records (`:commit-graph? false`)."
  ([db] (gc-storage! db (#?(:clj Date. :cljs js/Date.) 0) nil))
  ([db remove-before] (gc-storage! db remove-before nil))
  ([db remove-before {:keys [min-age-ms]}]
   (go-try S
           (let [{:keys [config store]} db
                 store-id (ds/canonical-store-id store (:store config))
                 ;; registered before anything is read; deregistered in the
                 ;; `finally` below, whatever the collection delivers
                 cutoff-run? (cutoff? remove-before)
                 _ (when cutoff-run? (begin-cutoff! store-id))]
             (try
               ;; The store header before anything else: a collector that does
               ;; not know a required capability could miss an edge and delete
               ;; live data (format note, section 11).
               (<? S (sh/recheck! store {:sync? false}))
               (let [;; from here on, the header's settings decide what is marked
                     config (<? S (check-collecting-db! db))
                     min-age-ms (or min-age-ms (default-min-age-ms config))
                 ;; Cutoff from konserve's monotonic write clock — the SAME
                 ;; source that stamps :last-write. Strictly increasing, so a
                 ;; cutoff acquired after a write is strictly greater than the
                 ;; write's stamp (no same-ms ties), and a wall-clock retreat
                 ;; cannot classify an in-flight commit's objects as old.
                     now (ku/now)
                 ;; Capture `now` BEFORE reading the guard: a sequence that opened
                 ;; and closed between the two reads has landed its pointer, and the
                 ;; mark (which runs after) sees it. Reading the guard first would
                 ;; miss a sequence that opens in between.
                 ;; The FLOOR: spare anything written within `min-age-ms`
                 ;; regardless of what the guard says. `min` is the safe
                 ;; direction — an earlier cutoff sweeps LESS — so this can only
                 ;; ever retain garbage, never delete a live object. In this
                 ;; process the safe point is the tighter bound and wins; outside
                 ;; it, where the safe point degenerates to `now` because this
                 ;; heap has no in-flight sequences to report, the wall clock is
                 ;; the only bound there is.
                     floor (#?(:clj Date. :cljs js/Date.) (long (- (get-time now) min-age-ms)))
                     cutoff (->> [(guard/safe-point store-id) now floor]
                                 (sort-by get-time)
                                 first)
                     _ (log/debug :datahike/gc-start {:time now :cutoff cutoff :min-age-ms min-age-ms})
                 ;; Drop this store's schema-meta durability proof. The mark below
                 ;; unions every branch head's :schema-meta-key, so THIS sweep
                 ;; provably spares the blob a live proof refers to — but a
                 ;; collection is the only moment datahike removes store keys at
                 ;; all, so it is the natural point to make the next commit
                 ;; re-earn the claim with a real write rather than carry it
                 ;; across. Costs one idempotent write of a content-addressed blob
                 ;; per collection, and repairs the key retroactively for every
                 ;; commit naming it if anything outside datahike removed it.
                     _ (sc/forget-schema-meta-durable! store)
                 ;; Durable roots (see `datahike.gc-roots`): reap what has expired
                 ;; FIRST so a dead holder's record is not marked in this cycle,
                 ;; then walk each surviving root's record exactly like a branch
                 ;; head — same seed shape, same walk.
                     live-roots (<? S (roots/reap-expired! store {:sync? false}))
                 ;; MARK WHAT WAS THERE AT ONE MOMENT. A new branch or root is made
                 ;; from something that a branch or root retains, or from what was
                 ;; written since. So everything retained later is retained in this
                 ;; capture, or too new for `cutoff`, which was taken before it.
                 ;; Reading each head when its turn comes covers no moment: copy a
                 ;; branch that is still to be marked, delete it and use its name
                 ;; again, and nothing marks the copy. See `capture`.
                     captured (<? S (capture store))
                     {:keys [branches records]} captured
                     _ (log/trace :datahike/gc-retain-branches {:branches branches})
                     record-snapshot (into {} (remove (fn [[key]] (contains? branches key))) records)
                     _ (when (seq live-roots)
                         (log/trace :datahike/gc-retain-roots {:root-count (count live-roots)}))
                     walk-state (new-walk-state)
                 ;; `{:sync? false}` explicitly: `reachable-in-branch` is
                 ;; `async+sync` now, and `gc-storage!` is an async-only `go-try`,
                 ;; so it takes the channel branch. Passing opts is not optional —
                 ;; omitting it called a 6-arg function with 5 and broke the
                 ;; collector, which is how `background-gc-test` started hanging.
                     walked (require-complete-mark
                             records
                             (->> records
                                  (map (fn [[key record]]
                                         (reachable-in-branch store key remove-before config walk-state
                                                              {:sync? false :record record
                                                               :require-head? (contains? branches key)})))
                                  async/merge
                                  (<<? S)))
                 ;; A root declared AFTER the registry was read above — by this
                 ;; process or another — names objects the mark has not seen,
                 ;; and if it pins an already-unreachable commit the guard cannot
                 ;; help: those objects are old. So re-read the registry now that
                 ;; the mark is done and walk anything new, until it is stable.
                 ;; What remains exposed is a root declared during the sweep
                 ;; itself; a root of the CURRENT head is never exposed, since
                 ;; the head's objects are reachable through the branch anyway.
                     walked (loop [walked walked
                                   snapshot record-snapshot
                                   attempt 0]
                              (let [late (answered (<? S (roots/live-roots store {:sync? false}))
                                                   roots/registry-key)
                                    late-keys (mapv roots/record-key (keys late))
                                    current (loop [ks (seq late-keys) acc {}]
                                              (if (nil? ks)
                                                acc
                                                (recur (next ks)
                                                       ;; absent: released since
                                                       (let [record (answered (<? S (k/get store (first ks) ::absent))
                                                                              (first ks))]
                                                         (cond-> acc
                                                           (not= ::absent record) (assoc (first ks) record))))))
                                ;; New id OR rewritten record — either way the
                                ;; mark has not seen this content.
                                    stale-keys (into []
                                                     (keep (fn [[k rec]]
                                                             (when (not= (version rec) (version (get snapshot k))) k)))
                                                     current)]
                                (cond
                                  (empty? stale-keys) walked
                              ;; A writer rewriting its checkpoint faster than we
                              ;; can walk it must not starve the sweep forever —
                              ;; but neither may its LAST content go unwalked.
                              ;; Walk what is known stale once more, then stop:
                              ;; anything newer still is younger than any sane
                              ;; floor.
                                  (= attempt 8)
                                  (do (log/warn :datahike/gc-roots-unstable
                                                {:count (count stale-keys)})
                                      (into walked
                                            (require-complete-mark
                                             stale-keys
                                             (->> stale-keys
                                                  (map #(reachable-in-branch store % remove-before config walk-state
                                                                             {:sync? false :record (get current %)}))
                                                  async/merge
                                                  (<<? S)))))
                                  :else
                                  (do (log/debug :datahike/gc-late-roots {:count (count stale-keys)})
                                      (recur (into walked
                                                   (require-complete-mark
                                                    stale-keys
                                                    (->> stale-keys
                                                         (map #(reachable-in-branch store % remove-before config walk-state
                                                                                    {:sync? false :record (get current %)}))
                                                         async/merge
                                                         (<<? S))))
                                             current
                                             (inc attempt))))))
                 ;; Store-refs are unioned into the whitelist here. For an object that
                 ;; lives in THIS store that means the sweep spares it (and reclaims it
                 ;; once no datom names it). For an object that lives elsewhere it is a
                 ;; harmless no-op — whitelisting a key the store does not have does
                 ;; nothing — and `reachable-store-refs` is how the application gets at
                 ;; the same set to sweep wherever it actually put the bytes.
                     reachable (-> (apply set/union (map :reachable walked))
                                   (set/union (apply set/union (map :store-refs walked)))
                                   (conj :branches)
                                   (conj sh/header-key)
                                   (conj roots/registry-key))
                     building-secondary? (boolean (some :building-secondary? walked))]
                 (log/trace :datahike/gc-reachable {:reachable-count (count reachable)
                                                    :cutoff cutoff})
                 (cond
                   (nil? captured)
                   (do
                     (log/warn :datahike/gc-deferred-unsettled
                               {:reason :branches-or-roots-kept-changing})
                     #{})

                   building-secondary?
                   (do
                     (log/debug :datahike/gc-deferred-secondary-build
                                {:reason :secondary-index-backfill-in-progress})
                     #{})

                   :else
                   (<? S (sweep! store reachable cutoff))))
               (finally (when cutoff-run? (end-cutoff! store-id))))))))

(defn reachable-store-refs
  "The set of `:db.type/store-ref` values the database still names — its live blob
   ids — across ALL branches, honouring `remove-before` and `:keep-history?`.

   THE MARK, WITHOUT THE SWEEP. A store-ref names an object; it does not say where
   the bytes live, and that is deliberate:

     - IN THIS KONSERVE STORE — `gc-storage!` already spares and reclaims them.
       Portable across every backend, and `delete-database` erases them with the
       database. konserve frames a binary value as [header][meta][payload], so the
       bytes are not raw at that key: reads and writes go through `k/bget`/`k/bassoc`.
       Streamable (e.g. `:file`), so heap stays flat even for large files — but the
       bytes proxy through your JVM (client → server → store) and you forgo S3-native
       range, resumable multipart, and CDN. Fine at moderate size; S3-direct is the
       only thing that scales.

     - ANYWHERE ELSE — a raw S3 prefix the browser PUTs to with a presigned URL and
       a content-type, a CDN, another bucket. The bytes never transit your JVM,
       which is the whole point. Datahike cannot delete from there and does not
       pretend to: it hands you the live set, and you sweep.

   That is the entire contract for external blobs — datahike owns the hard half (what
   is still referenced, including from retained history and other branches); you own
   the easy half (list your prefix, delete what is not in this set):

     (let [live (<?? S (gc/reachable-store-refs @conn))]
       (doseq [obj (list-objects bucket (str \"tenant/\" tid \"/blobs/\"))]
         (when-not (live (blob-id obj))
           (delete-object bucket obj))))

   Retention comes for free: pass `remove-before` and objects named only by commits
   older than it drop out of the set, exactly as index nodes do."
  ([db] (reachable-store-refs db (#?(:clj Date. :cljs js/Date.) 0) {:sync? false}))
  ([db remove-before] (reachable-store-refs db remove-before {:sync? false}))
  ([db remove-before opts]
   ;; `async+sync` so a caller that is ITSELF synchronous — `migrate`'s blob
   ;; export, which has to run on both platforms — can take the value directly
   ;; instead of blocking on a channel. The 1- and 2-arities keep the async
   ;; default, so every existing caller is unaffected.
   ;;
   ;; The branch walks are SEQUENTIAL now, where they used to fan out through
   ;; `async/merge`. One shape has to serve both modes and a channel merge has no
   ;; synchronous counterpart; the result is identical, and the concurrency was
   ;; across BRANCHES, of which a database normally has one. If a many-branch
   ;; collection ever measures slow, the fan-out belongs in the async branch
   ;; explicitly rather than as an accident of how this was first written.
   (async+sync
    (:sync? opts) *default-sync-translation*
    (go-try-
     (let [{:keys [store]} db
           ;; the same header check as `gc-storage!`, before any head is read
           _ (<?- (sh/recheck! store opts))
           ;; and the same settings: the header's, whatever `db` carries
           config (:config (sh/with-header-settings store (sh/check-head! store db)))
           branches (require-branches (<?- (k/get store :branches nil opts)))
           ;; A blob named only by a rooted commit is live too: the sweep spares
           ;; it, so the set the application sweeps its own storage against must
           ;; include it. Read-only here — reaping is the collector's job.
           root-keys (map roots/record-key (keys (<?- (roots/roots store opts))))
           walk-state (new-walk-state)]
       (loop [bs (seq (concat branches root-keys)) acc #{}]
         (if (nil? bs)
           acc
           (recur (next bs)
                  (set/union acc
                             (:store-refs
                              (first
                               (require-complete-mark
                                [(first bs)]
                                (keep identity
                                      [(<?- (reachable-in-branch
                                             store (first bs) remove-before
                                             config walk-state
                                             (cond-> opts
                                               (contains? (set branches) (first bs))
                                               (assoc :require-head? true))))])))))))))))))

(defn reachable-external-secondary-roots
  "Discover the exact external secondary generations named by every retained
   branch, commit-history record, and durable GC root.

   The result is a set of adapter-defined root envelopes containing a stable
   external-store identity. It is deliberately read-only: until Datahike holds
   a durable collection epoch from this snapshot through the external sweep,
   this set is diagnostic input and MUST NOT authorize deletion. In particular,
   a branch or pin can still publish an old generation after this walk returns.

   Same-store generations are absent because `gc-storage!` marks them directly."
  ([db]
   (reachable-external-secondary-roots
    db (#?(:clj Date. :cljs js/Date.) 0) {:sync? false}))
  ([db remove-before]
   (reachable-external-secondary-roots db remove-before {:sync? false}))
  ([db remove-before opts]
   (async+sync
    (:sync? opts) *default-sync-translation*
    (go-try-
     (let [{:keys [store]} db
           ;; the same header check as `gc-storage!`, before any head is read
           _ (<?- (sh/recheck! store opts))
           branches (<?- (k/get store :branches nil opts))
           root-keys (map roots/record-key (keys (<?- (roots/roots store opts))))
           seeds (concat branches root-keys)]
       (loop [bs (seq seeds) acc #{}]
         (if (nil? bs)
           acc
           (recur
            (next bs)
            (set/union
             acc
             (<?- (external-secondary-roots-in-branch
                   store (first bs) remove-before opts)))))))))))

(defn record-store-refs
  "The store-ref blob keys named by the datom VALUES in a SINGLE stored-db record —
   its AEVT, plus temporal AEVT when history is retained. This is the `store-refs`
   slice `gc-storage!` runs, exposed for one branch head.

   WHY IT IS PUBLIC. A reachability walker — the garbage collector here, and
   `konserve-sync`'s replication walker equally — discovers keys by walking the index
   TREES; it never looks inside a datom's value. So a blob named only by a
   `:db.type/store-ref` value is invisible to it: the collector would sweep it (fixed
   by `store-refs`), and the sync walker would never SHIP it — a subscriber ends up
   with a live datom pointing at an object that never replicated. The datahike sync
   walker unions this in per branch head to close that gap, exactly as the mark does.

   PER-RECORD, not per-history: it returns the refs in THIS head's index — precisely
   the set a walker ships for that head (under `:keep-history?` the temporal index
   already carries the retained ones). `reachable-store-refs` is the other shape — it
   walks the commit graph for GC retention. Don't confuse them: sync wants this one.

   Needs only the store and the record — no connection. The record carries its own
   `:config` (`:index`, `:attribute-refs?`), so nothing is inferred: under
   `:attribute-refs?` the datoms hold attribute EIDs and the slice keys off the
   `:ident-ref-map` accordingly. Schema comes from the record's `:schema-meta-key`
   (falling back to an inline `:schema`); the temporal index is sliced when the record
   retains one. `index-type` overrides the record's index if given."
  ([store stored-db] (record-store-refs store stored-db nil))
  ([store stored-db index-type]
   (go-try S
           (let [stored-db     (<? S (delta/resolve-roots store (sh/with-header-settings store stored-db) {:sync? false}))
                 rec-config    (:config stored-db)
                 index-type    (or index-type (:index rec-config) dc/*default-index*)
                 schema-meta   (when-let [k (:schema-meta-key stored-db)]
                                 (<? S (k/get store k)))
                 schema        (or (:schema schema-meta) (:schema stored-db))
                 ;; As in `reachable-in-branch`: a named-but-unreadable
                 ;; schema-meta key means the blobs this head names cannot be
                 ;; enumerated. Here that is worse than a bad sweep — a sync
                 ;; walker ships the head's datoms and NOT the blobs they name,
                 ;; landing a subscriber with live references to objects that
                 ;; never arrive, which is the blind spot store-refs exists to
                 ;; close. Records with no key (legacy inline, import
                 ;; checkpoints) are unaffected.
                 _             (when (and (:schema-meta-key stored-db) (nil? schema))
                                 (log/raise "Schema metadata missing from store; cannot determine which attributes hold store-refs for this record."
                                            {:type :schema-meta-missing
                                             :schema-meta-key (:schema-meta-key stored-db)
                                             :commit-id (get-in stored-db [:meta :datahike/commit-id])}))
                 ident-ref-map (:ident-ref-map schema-meta)
                 config        {:index index-type
                                :attribute-refs? (:attribute-refs? rec-config)}
                 storage       (:storage store)
                 bind          (fn [idx root]
                                 (cond-> (with-storage index-type idx storage)
                                   root (-seed-root! root)))
                 aevt          (bind (:aevt-key stored-db) (:aevt-root stored-db))
                 taevt         (when (:temporal-aevt-key stored-db)
                                 (bind (:temporal-aevt-key stored-db)
                                       (:temporal-aevt-root stored-db)))]
             (if schema
               (store-refs config schema ident-ref-map aevt taevt)
               #{})))))

(defn- header-refusal? [x]
  (and (instance? #?(:clj Throwable :cljs js/Error) x)
       (= "datahike.store" (some-> (:error (ex-data x)) namespace))))

(defn start-background-gc!
  "Runs `gc-storage!` on `conn`'s database periodically in the background and
   returns a zero-arg stop function. EXPERIMENTAL.

   Unlike the freed-address online GC (`datahike.online-gc`), this is a full
   reachability collection: it works with MULTIPLE BRANCHES, is insensitive to
   how garbage was produced (it needs no mutation-time tracking), and also
   prunes commit-graph records when a history window is set. Its cost is a walk
   of all reachable nodes per cycle, so prefer the online GC's freed-tracking for
   single-branch bulk imports where write amplification dominates; the two
   compose (this collector reclaims what freed-tracking cannot see).

   It runs CONCURRENTLY with the writer, and is safe to do so because the sweep
   stops at the store's SAFE POINT rather than at `now`: an in-flight commit's
   objects are written after that point and are spared (see `gc-storage!`). Like all
   writer-side maintenance, it belongs in the process the writers run in — which is
   datahike's writer model, not a GC-specific rule (`gc-storage!`).

   Options:
     :interval-ms       — cycle period (default 300000 = 5 min).
     :history-window-ms — when set, commits older than (now - window) are
                          pruned from the commit graph each cycle (ranged GC);
                          default nil keeps all history.

   Errors in a cycle are logged and the loop continues, except a refusal by
   the store header check (`datahike.store-header/recheck!`), which is logged
   once and ends the loop, as does a released connection. Stop it with the
   returned function.

   Each cycle collects from the connection's store and config as they are; it
   does not deref the connection (which would re-read and decode the branch
   head, blocking, before the header is checked): `gc-storage!` checks the
   header first and reads every head itself."
  ([conn] (start-background-gc! conn {}))
  ([conn {:keys [interval-ms history-window-ms]
          :or {interval-ms 300000}}]
   (let [stop-ch (async/chan)]
     (go-loop []
       (let [[_ ch] (async/alts! [stop-ch (async/timeout interval-ms)])]
         (when-not (= ch stop-ch)
           (let [remove-before (if history-window-ms
                                 (#?(:clj Date. :cljs js/Date.)
                                  (- (long (ku/monotonic-now-ms))
                                     (long history-window-ms)))
                                 (#?(:clj Date. :cljs js/Date.) 0))
                 db @(:wrapped-atom conn)
                 res (if (= :released db)
                       ::released
                       (async/<! (gc-storage! db remove-before)))]
             (cond
               (= ::released res)
               (log/info :datahike/background-gc-stopped {:reason :connection-released})

               ;; A store header this process cannot collect under does not
               ;; change by retrying: stop rather than warn every cycle.
               (header-refusal? res)
               (log/error :datahike/background-gc-stopped {:error res})

               (instance? #?(:clj Throwable :cljs js/Error) res)
               (do (log/warn :datahike/background-gc-error {:error res})
                   (recur))

               :else
               (do (log/debug :datahike/background-gc-cycle {:swept (count res)})
                   (recur)))))))
     (fn stop-background-gc! [] (async/close! stop-ch) :stopped))))
