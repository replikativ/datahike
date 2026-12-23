(ns ^:no-doc datahike.connector
  (:require [datahike.connections :refer [get-connection add-connection! release-lease!
                                          acquire-node-cache! abandon-reservation!
                                          closable! closed! closing
                                          *connections*]]
            [datahike.readers]
            [datahike.store :as ds]
            [datahike.index.interface :as dii]
            [datahike.writing :as dsi]
            [datahike.online-gc :as online-gc]
            [datahike.store-header :as sh]
            [datahike.config :as dc]
            [datahike.tools :as dt #?(:clj :refer :cljs :refer-macros) [meta-data]]
            [datahike.writer :as w]
            [konserve.core :as k]
            [konserve.store :as ks]
            [replikativ.logging :as log]
            [clojure.spec.alpha :as s]
            [clojure.data :refer [diff]]
            [konserve.utils :refer [#?(:clj async+sync) *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]
            [superv.async :refer [go-try- <?-]]
            [clojure.core.async :as async])
  #?(:clj (:import [clojure.lang IDeref IAtom IMeta ILookup IRef])))

;; connection

(declare deref-conn)

(deftype Connection [wrapped-atom]
  IDeref
  (#?(:clj deref :cljs -deref) [conn] (deref-conn conn))
  ;; These interfaces should not be used from the outside, they are here to keep
  ;; the internal interfaces lean and working.
  ILookup
  (#?(:clj valAt :cljs -lookup) [c k] (if (= k :wrapped-atom) wrapped-atom nil))
  IMeta
  (#?(:clj meta :cljs -meta) [_] (meta wrapped-atom))
  #?@(:cljs
      [IAtom
       ISwap
       (-swap! [_ f] (swap! wrapped-atom f))
       (-swap! [_ f arg] (swap! wrapped-atom f arg))
       (-swap! [_ f arg1 arg2] (swap! wrapped-atom f arg1 arg2))
       (-swap! [_ f arg1 arg2 args] (apply swap! wrapped-atom f arg1 arg2 args))
       IReset
       (-reset! [_ newval] (reset! wrapped-atom newval))
       IWatchable ;; TODO This is unofficially supported, it triggers watches on each update, not on commits. For proper listeners use the API.
       (-add-watch [_ key f] (add-watch wrapped-atom key f))
       (-remove-watch [_ key] (remove-watch wrapped-atom key))
       (-notify-watches [_ old new] (-notify-watches wrapped-atom old new))])
  #?@(:clj
      [IAtom
       (swap [_ f] (swap! wrapped-atom f))
       (swap [_ f arg] (swap! wrapped-atom f arg))
       (swap [_ f arg1 arg2] (swap! wrapped-atom f arg1 arg2))
       (swap [_ f arg1 arg2 args] (apply swap! wrapped-atom f arg1 arg2 args))
       (compareAndSet [_ oldv newv] (compare-and-set! wrapped-atom oldv newv))
       (reset [_ newval] (reset! wrapped-atom newval))
       IRef ;; TODO This is unofficially supported, it triggers watches on each update, not on commits. For proper listeners use the API.
       (addWatch [_ key f] (add-watch wrapped-atom key f))
       (removeWatch [_ key] (remove-watch wrapped-atom key))]))

(defn connection? [x]
  (instance? Connection x))

#?(:clj
   (defmethod print-method Connection
     [^Connection conn ^java.io.Writer w]
     (let [config (:config @(:wrapped-atom conn))]
       (.write w "#datahike/Connection")
       (.write w (pr-str [(ds/store-identity (:store config)) (:branch config)])))))

(defn- released! []
  (throw (ex-info "Connection has been released."
                  {:type :connection-has-been-released})))

(defn- refreshed
  "Publish `reloaded`, re-read from `current`, as the connection's remembered
   refresh and return it, but only while the connection still holds `current`.
   A local commit, writer swap or release that finished meanwhile wins: its
   value is returned and nothing is remembered."
  [wrapped-atom current reloaded]
  ;; The memo and the atom cannot change together. A deref never returns a db
  ;; older than the connection held when it began. A commit racing it can make
  ;; an obsolete memo the comparison base of a read whose result is then
  ;; discarded; a release racing it can leave a memo on the retired connection;
  ;; two derefs racing each other can drop a newer memo (a rebuild next time).
  (let [now @wrapped-atom]
    (cond
      (= now :released) (do (alter-meta! wrapped-atom dissoc ::reloaded) (released!))
      (not (identical? now current)) (do (alter-meta! wrapped-atom dissoc ::reloaded) now)
      (identical? reloaded current) (do (alter-meta! wrapped-atom dissoc ::reloaded) reloaded)
      :else (do (alter-meta! wrapped-atom
                             (fn [m] (if (identical? @wrapped-atom current)
                                       (assoc m ::reloaded {:base current :db reloaded})
                                       (dissoc m ::reloaded))))
                reloaded))))

(defn- refresh-base
  "The db to compare the stored head against: the remembered refresh while it
   was derived from `current`, else `current`."
  [wrapped-atom current]
  (let [{:keys [base db]} (::reloaded (meta wrapped-atom))]
    (if (identical? base current) db current)))

(defn deref-conn [^Connection conn]
  (let [wrapped-atom (.-wrapped-atom conn)]
    (when (= @wrapped-atom :released)
      (throw (ex-info "Connection has been released."
                      {:type :connection-has-been-released})))
    (if (w/refresh-on-deref? (get @wrapped-atom :writer))
      (do
        (log/trace :datahike/db-deref {:branch (:branch (:config @wrapped-atom))})
        ;; Exactly the writer's per-transaction re-read, and deliberately the
        ;; SAME function rather than the same three lines: this used to inline
        ;; them and had dropped the vanished-head check in the copy, so a
        ;; deleted database made `reload-head` compare nil against our cid,
        ;; conclude the head had moved, and build a db out of `{:config …}` —
        ;; nil :max-tx, no index roots — which queries either answer emptily or
        ;; die on much later with a bare IllegalArgumentException. Now it raises
        ;; :branch-head-does-not-exist-in-store like every other reader.
        ;;
        ;; Costs one konserve read, and on an UNMOVED head (cid identity) hands
        ;; back the db we already hold rather than rebuilding it — rebuilding
        ;; would re-run the secondary index restore on EVERY deref, contend with
        ;; a live writer's lock (scriptum) and drop the index. The connection's
        ;; :writer is carried over either way.
        ;;
        ;; When another process moved the head, the rebuilt db is not put into
        ;; the connection (that would notify watchers from inside a deref), so
        ;; it is remembered beside it: the next deref compares the stored head
        ;; with THAT db and, if unmoved, returns it again instead of rebuilding
        ;; it, with its query cache. The memo is used only while the connection
        ;; still holds the value it was derived from (see `refreshed`).
        (let [current @wrapped-atom]
          (refreshed wrapped-atom current
                     (dsi/reload-branch-head (refresh-base wrapped-atom current)))))
      @wrapped-atom)))

(defn db-async
  "Return a channel yielding the connection's current immutable database.

   Unlike deref, this may cross an asynchronous storage boundary. It is the
   acquisition API for a shared browser writer backed by a tiered memory/S3
   store: the branch head is read from S3 and the changed persistent-set index
   frontier is read through every frontend tier without listing the bucket. The
   resulting DB remains synchronously queryable. Out-of-line
   `:db.type/store-ref` blobs retain their explicit asynchronous fetch contract;
   they are not needed by the query engine and are not implicitly prefetched.
   Remote/streaming and exclusive writers return their local value."
  [^Connection conn]
  (go-try-
   (let [wrapped-atom (.-wrapped-atom conn)
         current @wrapped-atom]
     (when (= current :released)
       (throw (ex-info "Connection has been released."
                       {:type :connection-has-been-released})))
     (if (w/refresh-on-deref? (:writer current))
       ;; the same memo as `deref-conn`
       (refreshed wrapped-atom current
                  (<?- (dsi/reload-branch-head (refresh-base wrapped-atom current) false)))
       current))))

(defn conn-from-db
  "Creates a mutable reference to a given immutable database. See [[create-conn]]."
  [db]
  (Connection. (atom db :meta {:listeners (atom {})
                               :commit-listeners (atom {})})))

(s/def ::connection #(and (instance? Connection %)
                          (not= @(:wrapped-atom %) :released)))

(defn- version-unknown?
  "A version string we cannot order against another. Either it is absent —
   `get-version` reads Maven `pom.properties`, which a `:local/root` source
   checkout does not carry, so every dependency resolved from a sibling
   checkout reports `nil` — or it is an explicit development build.

   Unknown must never read as OLDER. Comparing `nil`/\"DEVELOPMENT\" against a
   release string made a store written by released konserve unopenable from any
   source checkout of the stack, which is precisely the cross-repo development
   setup this project is built for."
  [v]
  (or (nil? v) (= v "DEVELOPMENT") (not (re-find #"\d" v))))

(defn- compare-versions
  "Order two version strings by their numeric components, so 0.9.1000 is newer
   than 0.9.999 (as strings it sorts first). Qualifiers such as -SNAPSHOT are
   ignored: only a numerically newer version counts as newer."
  [a b]
  (let [nums (fn [v] (mapv parse-long (re-seq #"\d+" v)))
        x (nums a) y (nums b)
        n (max (count x) (count y))
        pad (fn [v] (into v (repeat (- n (count v)) 0)))]
    (compare (pad x) (pad y))))

(defn- check-version!
  "Raise when the store was written by a NEWER `label` than the one loaded.
   Skipped whenever either side is unknown (see `version-unknown?`) — one rule
   for all four dependencies, instead of the three different ad-hoc guards this
   replaced (DEVELOPMENT-aware for datahike, nil-safe for hitchhiker-tree,
   neither for persistent-sorted-set and konserve)."
  [label err-type stored now config]
  (when-not (or (version-unknown? stored)
                (version-unknown? now)
                (>= (compare-versions now stored) 0))
    (log/raise (str "Database was written with newer " label " version.")
               {:type err-type
                :stored stored
                :now now
                :config config})))

(defonce ^:private counts-warned (atom #{}))

(defn- warn-incomplete-counts!
  "Say ONCE per database and branch in this process that `stored-db` is not marked
   as having every index count (see `dii/counts-complete`), and how to fix it. Reads
   nothing from the store: the mark and the header counts come with the database
   record. Never fails a connect."
  [config stored-db]
  (try
    (let [index (:index config)
          k [(get-in config [:store :id]) (:branch config)]]
      (when (and (= :datahike.index/persistent-set index)
                 (not (dii/counts-complete? stored-db))
                 (not (contains? @counts-warned k)))
        (let [roots (vec (for [ik [:eavt-key :aevt-key :avet-key
                                   :temporal-eavt-key :temporal-aevt-key :temporal-avet-key]
                               :let [ix (get stored-db ik)]
                               :when (and ix (not (dii/root-count-known? index ix)))]
                           ik))
              [old _] (swap-vals! counts-warned conj k)]
          (when-not (contains? old k)
            (log/warn :datahike/index-counts-incomplete
                      (str "This database was created before every index branch was stored with its element count (#1108). "
                           "Its data is intact and queries are correct, but the query planner reads extra index nodes to count ranges"
                           (when (seq roots) ", and estimates from heuristics because index roots have no count")
                           ". "
                           "To fix it, run once per branch on a JVM connection with a local writer: "
                           "(require 'datahike.index.recount) (datahike.index.recount/recount! conn) "
                           "-- safe while the database is in use; transactions wait while it runs. See its docstring for cost and limits. "
                           "Upgrade every process that writes to this database first.")
                      {:store-id (get-in config [:store :id])
                       :branch (:branch config)
                       :roots-without-count roots})))))
    (catch #?(:clj Exception :cljs js/Error) _
      ;; a warning is not worth a connect: not even a log sink that throws
      nil)))

(defn version-check [{:keys [meta config] :as db}]
  (let [{dh-stored :datahike/version
         hh-stored :hitchhiker.tree/version
         pss-stored :persistent.set/version
         ksv-stored :konserve/version} meta
        {dh-now :datahike/version
         hh-now :hitchhiker.tree/version
         pss-now :persistent.set/version
         ksv-now :konserve/version} (meta-data)]
    (check-version! "Datahike" :db-was-written-with-newer-datahike-version
                    dh-stored dh-now config)
    (check-version! "hitchhiker-tree" :db-was-written-with-newer-hht-version
                    hh-stored hh-now config)
    (check-version! "persistent-sorted-set" :db-was-written-with-newer-pss-version
                    pss-stored pss-now config)
    (check-version! "konserve" :db-was-written-with-newer-konserve-version
                    ksv-stored ksv-now config)))

(defn ensure-stored-config-consistency [config stored-config]
  (let [;; Remove runtime parameters and creation-time parameters. Value-size
        ;; caps are creation-time defaults the connect config may lack (or hold a
        ;; different explicit value for — stored wins), so exclude them here.
        cap-keys (cons :value-caps (keys dc/default-value-caps))
        ;; :online-gc is a runtime choice of the connecting process (and must be,
        ;; so a database created with online GC on can switch it off).
        config (apply dissoc config :name :search-cache-size :store-cache-size :online-gc cap-keys)
        stored-config (apply dissoc stored-config :initial-tx :name :search-cache-size :store-cache-size :online-gc cap-keys)
        stored-config (merge {:writer dc/self-writer} stored-config)
        stored-config (if (empty? (:index-config stored-config))
                        (dissoc stored-config :index-config)
                        stored-config)
        ;; Writer ownership is a RUNTIME choice of the connecting process, not a
        ;; property of the stored database. It sits INSIDE :writer, so the flat
        ;; dissoc of runtime keys above does not reach it. Ignore the deprecated
        ;; :streaming? alias too, for databases created while #959 was experimental.
        config        (cond-> config        (:writer config)        (update :writer dissoc :writer-ownership :streaming?))
        stored-config (cond-> stored-config (:writer stored-config) (update :writer dissoc :writer-ownership :streaming?))
        ;; if we connect to remote allow writer to be different
        [config stored-config] (if-not (= dc/self-writer config)
                                 [(dissoc config :writer)
                                  (dissoc stored-config :writer)]
                                 [config stored-config])

        ;; Validate store identities match (prevents connecting to wrong database)
        ;; Store configuration details (backend, path, credentials) can differ
        stored-store-id (get-in stored-config [:store :id])
        connect-store-id (get-in config [:store :id])
        _ (when (and stored-store-id connect-store-id
                     (not= stored-store-id connect-store-id))
            (log/raise "Store identity mismatch: connecting to wrong database."
                       {:type :store-identity-mismatch
                        :stored-id stored-store-id
                        :connect-id connect-store-id
                        :config config
                        :stored-config stored-config}))

        ;; Remove entire :store from comparison (backend, path, credentials can change)
        ;; Only the :id needs to match (checked above)
        config (dissoc config :store)
        stored-config (dissoc stored-config :store)]

    (when-not (= config stored-config)
      (log/raise "Configuration does not match stored configuration. In some cases this check is too restrictive. If you are sure you are loading the right database with the right configuration then you can disable this check by setting :allow-unsafe-config to true in your config."
                 {:type          :config-does-not-match-stored-db
                  :config        config
                  :stored-config stored-config
                  :diff          (diff config stored-config)}))))

(def create-time-fixed-index-keys
  "Sub-keys of :index-config that shape the on-disk index representation and are
   therefore fixed when the database is created. At connect they are adopted from
   the stored config, so a reconnect does not need to re-specify them."
  #{:branching-factor :diff-buf-size})

(def store-fixed-record-keys
  "Top-level config keys that describe how records in the store are laid out
   and are therefore fixed when the database is created: :fuse-index-roots?
   (index roots inlined into the db record) and :commit-graph? (whether each
   commit persists an immutable cid record). Adopted at connect like the
   create-time-fixed :index-config sub-keys."
  #{:fuse-index-roots? :commit-graph?})

(defn- adopt-compressor
  "`config` taking the compressor the database was created with, when its own
   store config names none. A compressor the caller names wins: it decides only
   how new values are written, every value records its own."
  [config stored-config]
  (let [stored (ds/configured-compressor (:store stored-config))]
    (if (and stored (not (ds/configured-compressor (:store config))))
      (update config :store ds/with-compressor stored)
      config)))

(defn- adopt-create-time-fixed
  "Adopt store-fixed settings from the stored config into `config`: the
   create-time-fixed :index-config sub-keys and the store-fixed-record-keys
   (which describe how records in the store are laid out). A key the caller
   did not specify is taken from the store, so reconnects don't need to
   re-specify creation settings; an explicitly conflicting value raises unless
   :allow-unsafe-config is set (then the given value wins). Returns the
   possibly-updated config."
  [config stored-config]
  (let [unsafe?   (:allow-unsafe-config config)
        stored-ic (select-keys (:index-config stored-config) create-time-fixed-index-keys)
        given-ic  (:index-config config)
        conflicts (into (into {}
                              (keep (fn [[k stored-v]]
                                      (when (and (contains? given-ic k)
                                                 (not= (get given-ic k) stored-v))
                                        [k {:given (get given-ic k) :stored stored-v}])))
                              stored-ic)
                        (keep (fn [k]
                                (when (and (contains? stored-config k)
                                           (contains? config k)
                                           (not= (get config k) (get stored-config k)))
                                  [k {:given (get config k)
                                      :stored (get stored-config k)}])))
                        store-fixed-record-keys)]
    (when (and (seq conflicts) (not unsafe?))
      (log/raise "Create-time-fixed index settings differ from the stored configuration."
                 {:type      :create-time-fixed-index-config-mismatch
                  :conflicts conflicts
                  :config    config}))
    (let [ic (if unsafe? (merge stored-ic given-ic) (merge given-ic stored-ic))
          config (if (seq ic)
                   (assoc config :index-config ic)
                   (dissoc config :index-config))]
      (reduce (fn [config k]
                (if (and (contains? stored-config k)
                         (or (not (contains? config k)) (not unsafe?)))
                  (assoc config k (get stored-config k))
                  config))
              config
              store-fixed-record-keys))))

(def ^:private online-gc-deprecation-warned? (atom false))

(defn- check-online-gc-compatible
  "Refuse online GC at connect where it frees nodes something else still names:
   under diff-buf (below), with a commit graph, or with fused roots (in the body).
   Warn once that online GC is deprecated.

   Online GC reclaims blobs from persistent-sorted-set's `markFreed` stream, which pss
   documents as a HINT rather than a reachability claim. Under diff-buf that hint is only
   sound for a LINEAR commit history: a parent's slot names an anchor PLUS a diff, so two
   versions can name the same anchor and neither owns it. Storing one of them may FLUSH that
   child — write it out whole and free the anchor — which is correct for the version being
   stored and wrong for the other. Measured in pss against a backend that acts on the
   callback: 25 read failures / 768 trials at budget <= 4; linear histories clean in 432/432
   cells; budget 0 clean in 864/864.

   Checked HERE because this is the first point where both values are known: `:diff-buf-size`
   is create-time-fixed and has just been adopted from the stored config, while `:online-gc`
   is supplied at connect. The dangerous case is precisely a reconnect — a database created
   long ago with a budget, later connected with online GC switched on.

   Refused rather than silently disabled so the operator learns their GC is not running.
   `:allow-unsafe-config` overrides, consistent with the create-time-fixed conflict above;
   `online-gc!` then skips with a warning rather than acting on the stream.

   Offline GC (`d/gc-storage`) is unaffected — it derives reachability itself instead of
   trusting the hint, and is the supported way to reclaim on a diff-buf database."
  [config]
  (let [dbs (get-in config [:index-config :diff-buf-size] 0)
        enabled? (get-in config [:online-gc :enabled?])
        unsafe-ok? (:allow-unsafe-config config)]
    (when (and enabled? (pos? dbs) (not unsafe-ok?))
      (log/raise "Online GC is not compatible with diff-buf; use offline GC (d/gc-storage)."
                 {:type           :online-gc-incompatible-with-diff-buf
                  :diff-buf-size  dbs
                  :remedy         "Set :online-gc {:enabled? false}, or create the database with :diff-buf-size 0, or run d/gc-storage instead."
                  :config         config}))
    ;; Commit records and fused roots keep naming nodes online GC frees; both are
    ;; create-time fixed, so an existing database cannot be made safe.
    (online-gc/assert-safe-config! config)
    (when (and enabled? (compare-and-set! online-gc-deprecation-warned? false true))
      (log/warn :datahike/online-gc-deprecated
                (str "Online GC (:online-gc) is deprecated and will be removed in 0.9."
                     " Use offline GC, e.g. datahike.gc/start-background-gc! with :history-window-ms."))))
  config)

(defn- normalize-config [cfg]
  ;; :index-config and the store-fixed-record-keys are store-fixed and
  ;; adopted on a fresh connect (adopt-create-time-fixed), so an existing
  ;; connection may carry adopted keys the caller's config omits; conflicts
  ;; are guarded on the fresh-connect path, not here. The value-size caps live
  ;; only in the stored config and are ignored for normalization too.
  (apply dissoc cfg :writer :store :store-cache-size :search-cache-size
         :index-config :fuse-index-roots? :commit-graph?
         (cons :value-caps (keys dc/default-value-caps))))

(defn- check-header-fixed-settings!
  "Refuse a reuse whose caller `supplied` (`sh/supplied-settings`) a
   different value for a create-time setting than the store header: the
   header is the authority, whatever `:allow-unsafe-config` says. A fresh
   connect refuses the same conflicts (`sh/adopt-settings`)."
  [supplied header]
  (let [conflicts (sh/settings-conflicts supplied header)]
    (when (seq conflicts)
      (throw (ex-info "The config names create-time settings that differ from the store header's."
                      {:error :datahike.store/header-settings-mismatch
                       :type :config-does-not-match-existing-connections
                       :conflicts conflicts})))))

(declare release*)

(defn- stored-config-to-adopt
  "The part of a database's stored (or open connection's) config a trusted
   reopen by store takes over (`reopen`): everything but the store access,
   the writer, the branch and the per-process settings."
  [config]
  (dissoc config :store :writer :branch :initial-tx :name
          :search-cache-size :store-cache-size :online-gc))

(defn- check-reused-connection!
  "The checks a caller must pass before it is handed a connection that another
   connect built: its config must agree with that connection's, and a fencing
   demand is judged against the writer the caller actually gets. A trusted
   reopen (`adopt-stored?`) first takes the settings it omits from the
   connection, then passes the same checks."
  [config supplied adopt-stored? conn]
  ;; The header was checked when the connection was built; the capabilities
  ;; this process understands may have changed since, and a 0.8 store is handed
  ;; out only to a caller that holds the legacy opt-in itself.
  (let [store (:store @(:wrapped-atom conn))
        _ (sh/assert-opened! store "Reusing a connection")
        config (if-let [header (:header (sh/opened store))]
                 (do (sh/check-header! header)
                     (online-gc/refuse-on-headered-store! config)
                     (check-header-fixed-settings! supplied header)
                     ;; the settings the caller did not supply are the header's,
                     ;; as on a fresh connect, before the configs are compared;
                     ;; a supplied :index the connection does not have is still
                     ;; refused below, as in 0.8
                     (merge config (apply dissoc (sh/header-settings header) (keys supplied))))
                 config)
        conn-config (:config @(:wrapped-atom conn))
        ;; an open connection's :allow-unsafe-config true is never taken
        ;; over: a reopen that does not set it itself is refused below, as an
        ;; ordinary connect is. A stored explicit false is adopted.
        config (if adopt-stored?
                 (merge (cond-> (stored-config-to-adopt conn-config)
                          (:allow-unsafe-config conn-config) (dissoc :allow-unsafe-config))
                        config)
                 config)
  ;; replace store config with its identity
        cfg (normalize-config config)
        conn-cfg (normalize-config conn-config)]
    (when-not (= cfg conn-cfg)
      (log/raise "Configuration does not match existing connections."
                 {:type :config-does-not-match-existing-connections
                  :config cfg
                  :existing-connections-config conn-cfg
                  :diff (diff cfg conn-cfg)}))
        ;; normalize-config dissocs :writer, so a second connect
        ;; asking for DIFFERENT ownership gets the cached connection's
        ;; writer. Say so rather than let the caller believe shared
        ;; ownership took effect (release the connection to change it).
    (let [existing (some-> (:writer @(:wrapped-atom conn)) w/writer-ownership)
          requested (get-in config [:writer :writer-ownership] :shared)]
      (when (and (some? existing)
                 (= :self (get-in config [:writer :backend] :self))
                 (not= requested existing))
        (log/warn :datahike/writer-ownership-ignored
                  "Reusing the existing connection and its writer; the requested :writer-ownership is ignored. Release the connection everywhere first if you need different ownership."
                  {:requested requested
                   :existing  existing}))
          ;; A DEMAND, not a preference, so it is checked against the
          ;; writer this caller actually gets — which on this path is
          ;; the cached one, whatever it was built with. Checking it
          ;; only where a writer is created skipped it precisely
          ;; here: `:require-fencing` exists for deployments with
          ;; more than one writer, and the second `connect` in a
          ;; process is the one that comes out of the cache.
          ;;
          ;; `existing` rather than the requested ownership: what
          ;; matters is whether the writer in hand re-reads the head,
          ;; and the warning above has already said the request is ignored.
          ;;
          ;; SCOPED to the :self backend, matching where the option is
          ;; legal at all: `normalize-writer-config` refuses
          ;; :require-fencing on a remote writer before any connect
          ;; path runs, and checking it here against the LOCAL store
          ;; would be judging a remote writer's guarantee by a store
          ;; it does not write to — a refusal or a pass, both about
          ;; the wrong thing.
      (when (= :self (get-in config [:writer :backend] :self))
        (w/check-fencing! (get-in config [:writer :require-fencing])
                          (or existing :shared)
                          (:store @(:wrapped-atom conn)))))
    nil))

(defn- reuse-connection!
  "`conn` is a registered connection on which this caller already holds one
   lease. Return it if the caller's config is compatible; otherwise give the
   lease back and rethrow, so a refused connect does not pin the connection."
  [config supplied adopt-stored? conn]
  (try
    (check-reused-connection! config supplied adopt-stored? conn)
    conn
    (catch #?(:clj Exception :cljs :default) e
      ;; Strict: only this connection is debited. The lease was taken a moment
      ;; ago; if the registry has moved on since, there is nothing to give back.
      (release* conn false true)
      (throw e))))

(defn- close-secondary-indices! [db]
  #?(:clj
     (doseq [[_ident idx] (:secondary-indices db)]
       (when (instance? java.io.Closeable idx)
         (try (.close ^java.io.Closeable idx)
              (catch Exception e
                (log/warn :datahike/secondary-index-close-failed {:error (.getMessage e)})))))
     :cljs nil))

(defn- close-connection-resources!
  "Close what a connection owns outside the registry: secondary index writers
   (file locks such as Lucene's write.lock), and for a local connection its
   writer and store handle. `db` is the connection's value from before it was
   marked :released.

   Returns at once. The writer first finishes what it accepted, for which it
   needs the indices and the store; they are closed after that. `on-closed` is
   called at the end, whatever happened."
  [connection db on-closed]
  (if (:datahike/retire! (meta connection))
    ;; Kabel owns fence -> subscription drain -> registry lease ->
    ;; native close. Never close its store before asynchronous drain.
    (do (close-secondary-indices! db)
        (on-closed))
    (let [writer-closed (w/shutdown (:writer db))
          ;; Release the underlying store to clean up resources (memory registry, etc.).
          ;; Native store decoders are lexical and own no wire-registry lease.
          close! (fn []
                   (try
                     (close-secondary-indices! (w/last-db (:writer db) db))
                     (ks/release-store (get-in db [:config :store]) (:store db))
                     (catch #?(:clj Throwable :cljs :default) e
                       (log/warn :datahike/connection-close-failed {:error (ex-message e)}))))]
      (async/go
        ;; A remote writer returns no channel.
        (when (w/chan? writer-closed) (async/<! writer-closed))
        (let [released (async/<! #?(:clj (async/thread (close!))
                                    :cljs (async/go (close!))))]
          (when (w/chan? released) (async/<! released)))
        (on-closed))))
  nil)

(defn- discard-unpublished!
  "Tear down a connection this connect built but did not publish. Nobody else
   can hold it, so everything it opened is closed here. A failure to close is
   logged, not raised: the caller's outcome is already decided."
  [conn]
  (let [db @(:wrapped-atom conn)]
    (reset! conn :released)
    (try
      (close-connection-resources! conn db (fn []))
      (catch #?(:clj Exception :cljs :default) e
        (log/warn :datahike/unpublished-connection-close-failed
                  {:error (ex-message e)})))))

(defn- building-indices [conn]
  (vec (for [[ident entry] (:schema @(:wrapped-atom conn))
             :when (and (map? entry)
                        (:db.secondary/type entry)
                        (= :building (:db.secondary/status entry)))]
         ident)))

(defn- interchangeable?
  "Can a connect take `existing` in place of the connection it built? Yes,
   unless `existing` is a Kabel replica, which can sit under the same id and
   carries its own retirement hook.

   The writer config is not compared. A connect that finds a registered
   connection has always been handed it whatever its own :writer says
   (`normalize-config` leaves :writer out of the config comparison), and a
   connect that loses the race is treated the same.

   Where the answer is no, this connect publishes its own connection over the
   registered one, as every publish did before."
  [existing]
  (nil? (:datahike/retire! (meta existing))))

(defn- recover-building-indices!
  "Recovery: every :building index is reconstructed from the primary index.
   Its stored key-map, if any was written by an older release, is deliberately
   ignored by stored->db because it may describe a partial backfill.

   Started only by the connect that published `conn`. A connect that lost the
   race discards its connection, and a backfill dispatched to that writer
   would be cut off by its shutdown.

   `idents` are the indices that were :building in the STORED database, read
   before publication (`building-indices`). Once the connection is published
   another caller can declare a new index through it, whose own build is
   already scheduled; reading the schema here would recover that one too.

   `writer` is the one this connect created, handed in: once published, the
   connection can be released by another caller, and its atom then holds no
   writer to read. Only a local writer rebuilds. A remote one (the
   :datahike-server writer sends nothing but transactions) leaves recovery to
   the process that runs the writer, which does it in its own connect."
  [writer idents]
  #?(:clj
     (when (instance? datahike.writer.LocalWriter writer)
       (w/rebuild-secondary-indices! writer idents))))

(defn- closed-in-time! [conn-id closed?]
  (when (false? closed?)
    (log/raise "A released connection to this branch has not finished its transactions, and a second writer must not start before that. Is one of them blocked, or waiting for this connect?"
               {:type :datahike/connection-closing :connection conn-id})))

(defn- wait-for-close [conn-id sync?]
  #?(:cljs (if sync?
             (when (datahike.connections/draining? conn-id)
               (throw (ex-info "Previous writer is draining. Await its results or connect asynchronously."
                               {:type :writer-draining})))
             (closing #(= conn-id %)))
     :clj (when-let [closed (closing #(= conn-id %))]
            (if sync?
              (closed-in-time! conn-id (async/<!! closed))
              closed))))

(declare -connect-impl**)

(defn -connect-impl* [config opts]
  (let [;; What the caller supplied, as the public `connect` captured it from
        ;; the map it was handed; a direct caller of this function is taken
        ;; to supply every setting its config names. No option selects the
        ;; trusted reopen policy (`reopen`).
        supplied (get opts sh/supplied-key (sh/supplied-settings config))
        opts (sh/without-internal-opts opts)]
    (-connect-impl** config supplied false opts)))

(defn- -connect-impl** [config supplied adopt-stored? opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (let [_ (log/debug :datahike/connect {:config (update-in config [:store] dissoc :password)})
                     store-config (:store config)
                     ;; Validated before anything is opened or reused: a
                     ;; connect that would have been refused must not succeed
                     ;; because a connection is already open, and a refused
                     ;; one must not leave a store open behind it.
                     _ (ds/validate-tiered-config! store-config)
                     _ (sh/check-branch-name! (:branch config))
                     store-id (ds/store-identity store-config)
                     conn-id [store-id (:branch config)]
                     ;; What this connect opened and still owns ({:store
                     ;; :lease :conn}): released, and awaited, on every failure
                     ;; path below, until the connection takes it over.
                     pending* (volatile! nil)
                     ;; A released connection to this branch may still be
                     ;; committing. ClojureScript cannot wait synchronously;
                     ;; there, connect with {:sync? false}.
                     _ (when-let [closed (wait-for-close conn-id (:sync? opts))]
                         (closed-in-time! conn-id (<?- closed)))]
                 (if-let [conn (get-connection conn-id)]
                   (reuse-connection! config supplied adopt-stored? conn)
                   (try
                     (let [raw-store (<?- (ks/connect-store store-config opts))
                           _         (when-not raw-store
                                       (log/raise "Backend does not exist." {:type   :backend-does-not-exist
                                                                             :config store-config}))
                           _         (vreset! pending* {:store raw-store})
                         ;; The store header, before anything else is read. It is
                         ;; read through the RAW store -- it needs no Datahike
                         ;; handler -- from its authoritative tier, and checked
                         ;; before any branch head is fetched or decoded
                         ;; (sequential: the head is fetched only after the check,
                         ;; see the format note, section 9). A store without a
                         ;; header is either empty -- the open ends here, before
                         ;; any tier is populated -- or a 0.8 store, opened only
                         ;; under the internal legacy opt-in.
                           header    (<?- (sh/read-header raw-store opts))
                           _         (if header
                                       (do (sh/check-header! header)
                                           (online-gc/refuse-on-headered-store! config))
                                       (cond
                                         (not (<?- (sh/legacy-store? raw-store (:branch config) opts)))
                                         (log/raise "Database does not exist." {:type   :db-does-not-exist
                                                                                :config config})

                                         (not (sh/legacy-store-allowed?))
                                         (throw (sh/legacy-store-error store-config))))
                           raw-store (sh/mark-opened raw-store header)
                           _         (vswap! pending* assoc :store raw-store)
                         ;; The header's create-time settings, BEFORE anything is
                         ;; built from the config (the storage handlers read
                         ;; :index and :index-config): a setting the caller
                         ;; omits is the header's, one it gives differently is
                         ;; refused, with or without :allow-unsafe-config.
                         ;; Every head this connection publishes carries them.
                           config    (if header
                                       (let [index (:index supplied)]
                                         (when (and index (not= index (get-in header [:settings :index])))
                                           (log/warn :datahike/index-mismatch
                                                     {:stored-index (get-in header [:settings :index])}))
                                         (sh/adopt-settings config supplied header))
                                       config)
                         ;; Reserve this connection's node cache BEFORE building
                         ;; storage, and hand it to storage explicitly. The
                         ;; reservation is what lets a sibling branch connecting
                         ;; concurrently find the same cache instead of building
                         ;; a second one; the `catch` below removes it if
                         ;; this connect never completes.
                           threshold  (:store-cache-size config)
                           [lease node-cache] (acquire-node-cache! conn-id threshold
                                                                   #(dii/make-node-cache threshold))
                           _ (vswap! pending* assoc :lease lease)
                         ;; Again, for a release since the check above. One after
                         ;; this takes the reservation, and this connect fails.
                           _ (when-let [closed (wait-for-close conn-id (:sync? opts))]
                               (closed-in-time! conn-id (<?- closed)))
                           raw-store  (assoc raw-store dii/node-cache-key node-cache)
                           store     (ds/add-cache-and-handlers raw-store config)
                           _         (vswap! pending* assoc :store store)
                           _ (<?- (ds/ready-store (assoc store-config :opts opts) store))
                           stored-db (<?- (k/get store (:branch config) nil opts))
                           _         (when-not stored-db
                                       (let [created-but-empty? (and header
                                                                     (not (<?- (k/exists? store :branches opts))))]
                                         (if created-but-empty?
                                           (log/raise (str "Database does not exist: the store was created, but its "
                                                           "creation stopped before the first branch head was written. "
                                                           "create-database with the same configuration finishes it.")
                                                      {:type   :db-does-not-exist
                                                       :error  :datahike.store/created-but-empty
                                                       :config config})
                                           (log/raise "Database does not exist." {:type   :db-does-not-exist
                                                                                  :config config}))))
                           stored-db (sh/with-header-settings store (sh/check-head! store stored-db))
                           [config store stored-db]
                           (let [intended-index (:index config)
                                 stored-index   (get-in stored-db [:config :index])]
                             (if-not (= intended-index stored-index)
                               (do
                                 (log/warn :datahike/index-mismatch {:stored-index stored-index})
                                 (let [config    (assoc config :index stored-index)
                                       store     (ds/add-cache-and-handlers raw-store config)
                                       _ (vswap! pending* assoc :store store)
                                       _ (<?- (ds/ready-store (assoc store-config :opts opts) store))
                                       stored-db (sh/with-header-settings
                                                   store
                                                   (sh/check-head! store (<?- (k/get store (:branch config) nil opts))))]
                                   [config store stored-db]))
                               [config store stored-db]))
                         ;; Adopt create-time-fixed index settings (:index-config
                         ;; {:branching-factor :diff-buf-size}) from the stored config.
                         ;; When adoption changes the config, re-derive the store
                         ;; handlers with it (same pattern as the index reconciliation
                         ;; above) so e.g. a legacy store's non-default branching-factor
                         ;; reaches the node read handlers.
                           [config store stored-db]
                           (let [fixed   (check-online-gc-compatible
                                          (adopt-create-time-fixed config (:config stored-db)))
                                 config' (adopt-compressor fixed (:config stored-db))]
                             (cond
                               (= config' config)
                               [config store stored-db]

                               ;; Only the compressor was adopted, which is the
                               ;; usual connect to a database created with one.
                               ;; The handlers are rebuilt over the raw store
                               ;; writing it, and the head re-read through them,
                               ;; but the store is ready: `ready-store` (for a
                               ;; tiered store, a listing of every key) ran above.
                               (= fixed config)
                               (let [store     (ds/add-cache-and-handlers raw-store config')
                                     _ (vswap! pending* assoc :store store)
                                     stored-db (sh/with-header-settings
                                                 store
                                                 (sh/check-head! store (<?- (k/get store (:branch config') nil opts))))]
                                 [config' store stored-db])

                               :else
                               (let [store     (ds/add-cache-and-handlers raw-store config')
                                     _ (vswap! pending* assoc :store store)
                                     _ (<?- (ds/ready-store (assoc store-config :opts opts) store))
                                     stored-db (sh/with-header-settings
                                                 store
                                                 (sh/check-head! store (<?- (k/get store (:branch config') nil opts))))]
                                 [config' store stored-db])))
                         ;; The runtime db is built from the connect-time config (below),
                         ;; but value-size caps live only in the *stored* config (written
                         ;; at create). Merge them in so enforcement sees them and the
                         ;; consistency check matches. Absent in the stored config (older
                         ;; DBs) → nothing merged → unbounded.
                           config (merge config
                                         (select-keys (:config stored-db)
                                                      (keys dc/default-value-caps)))
                           _ (version-check stored-db)
                           _ (warn-incomplete-counts! config stored-db)
                         ;; Whether the consistency check is skipped is the
                         ;; connecting process's own choice, never the head's.
                           unsafe?   (:allow-unsafe-config config)
                         ;; A trusted reopen by store alone takes the rest of the
                         ;; database's configuration from the checked head.
                           config (if adopt-stored?
                                    (merge (stored-config-to-adopt (:config stored-db)) config)
                                    config)
                           _ (when-not unsafe?
                               (ensure-stored-config-consistency config (:config stored-db)))
                           conn      (conn-from-db #?(:clj (dsi/stored->db (assoc stored-db :config config) store)
                                                      :cljs (<?- (dsi/load-stored-db (assoc stored-db :config config) store (:sync? opts)))))]
                       (vswap! pending* assoc :conn conn)
                       (let [writer (w/create-writer (:writer config) conn)
                             _ (w/attach! writer (swap! (:wrapped-atom conn) assoc :writer writer))
                             _ (closable! conn)
                             building (building-indices conn)
                             registered (add-connection! conn-id lease conn interchangeable?)]
                         ;; The registry or discard-unpublished! now owns the handle.
                         (vreset! pending* nil)
                         (cond
                           (identical? registered conn)
                           (do (recover-building-indices! writer building)
                               conn)

                           ;; Another connect published first, and this caller
                           ;; now holds one lease on that connection.
                           registered
                           (do (discard-unpublished! conn)
                               (reuse-connection! config supplied adopt-stored? registered))

                           :else
                           (do
                             (discard-unpublished! conn)
                             (log/raise "Database was deleted while connecting."
                                        {:type :database-deleted-during-connect
                                         :config config})))))
                     (catch #?(:clj Exception :cljs :default) e
                       (when-let [{:keys [lease store conn]} @pending*]
                         (when lease (abandon-reservation! conn-id lease))
                         ;; Even a failed head read owns an open store. Await its
                         ;; release so the caller can immediately delete or retry.
                         (if (and conn (:writer @(:wrapped-atom conn)))
                           (discard-unpublished! conn)
                           (try
                             (when conn (close-secondary-indices! @(:wrapped-atom conn)))
                             (<?- (ks/release-store store-config store opts))
                             (catch #?(:clj Exception :cljs :default) close-error
                               (log/warn :datahike/connection-close-failed
                                         {:error (ex-message close-error)})))))
                       (throw e))))))))

;; Multimethod dispatch for different writer backends

(defn backend-dispatch [config & _]
  (get-in config [:writer :backend] :self))

(defmulti -connect* #'backend-dispatch)

(defmethod -connect* :self [config opts]
  (-connect-impl* config opts))

;; public API

(defn ^:no-doc reopen
  "INTERNAL, trusted: connect a local (`:self`) database known only by its
   store, for a process that reopens the databases it serves (the Kabel
   listener's restart). `config` names the store access and the header's
   create-time settings; the rest of the database's configuration (for
   example `:allow-index-backfill?`) is taken from its checked branch head,
   or, when the database is already open in this process, from that
   connection, before the ordinary consistency and compatibility checks.
   Whether the consistency check is skipped is decided by `config` alone.
   Not reachable through `connect` or any option. Blocks; returns the
   connection."
  [config]
  (let [loaded (dissoc (dc/load-config config) :initial-tx :remote-peer :name)]
    (-connect-impl** loaded (sh/supplied-settings config) true {:sync? true})))

(defn connect
  "Connect to a Datahike database.
   
   Config can be a map or URI string. Opts map supports:
   - :sync? (default true) - Block and return connection, or return channel for async"
  ([] (connect {} {}))
  ([config] (connect config {}))
  ([config opts]
   (let [;; Internal option keys a caller passes are ignored.
         opts (merge {:sync? true} (sh/without-internal-opts opts))
         normalized (cond
                      (string? config) (dc/uri->config config)
                      (map? config) config
                      :else config)
         loaded (dissoc (dc/load-config normalized) :initial-tx :remote-peer :name)]
     ;; Which create-time settings the caller supplied is taken from the map
     ;; it handed in, before loading fills in defaults, and passed to
     ;; construction explicitly: only those can conflict with the store
     ;; header (`sh/adopt-settings`). Nothing of it is kept on the config.
     (-connect* loaded (assoc opts sh/supplied-key (sh/supplied-settings normalized))))))

(defn- release* [connection release-all? strict?]
  ;; ONE read: between two, another release can mark the connection :released,
  ;; and the second would hand that keyword on as the database to close.
  (let [db @(:wrapped-atom connection)]
    (when-not (= db :released)
      (log/trace :datahike/release-connection {:backend (get-in db [:config :store :backend])})
      (let [conn-id [(ds/store-identity (get-in db [:config :store]))
                     (get-in db [:config :branch])]]
        (case (release-lease! conn-id connection release-all? strict?)
          :held nil
          :absent (log/trace :datahike/connection-already-released {:conn-id conn-id})
          :removed (let [registry *connections*]
                     (close-connection-resources! connection db
                                                  #(closed! registry conn-id connection))))))))

(defn- await-closed
  "Yields true when `connection`, on which `release` was called, has closed. At
   once if there is nothing to wait for: other leases keep it open, or it is a
   client of a remote server."
  [connection]
  (go-try-
   (if-let [retire! (and (= :released @(:wrapped-atom connection))
                         (:datahike/retire! (meta connection)))]
     (<?- (retire!))
     (if-let [closed (closing any? connection)]
       (if (<?- closed)
         true
         (log/raise "The released connection has not finished its transactions in time. It is still closing."
                    {:type :datahike/connection-closing}))
       true))))

(defn release
  ([connection] (release connection false))
  ([connection release-all?-or-opts]
   (if (map? release-all?-or-opts)
     (let [{:keys [release-all? sync?] :as opts} release-all?-or-opts]
       #?(:cljs (when sync?
                  (throw (ex-info "ClojureScript cannot wait synchronously. Use {:sync? false}."
                                  {:type :release/sync-not-supported}))))
       (release* connection release-all? false)
       (when (contains? opts :sync?)
         (let [closed (await-closed connection)]
           (if sync?
             #?(:clj (let [result (async/<!! closed)]
                       (when (instance? Throwable result) (throw result)))
                :cljs nil)
             closed))))
     (release* connection release-all?-or-opts false))))
