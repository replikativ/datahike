(ns ^:no-doc datahike.store-header
  "The store header: one record at the fixed key `[:header]`, written once when
   a database is created, before any branch head. EXPERIMENTAL (0.9 format,
   step 1).

   Every process that opens a store reads the header BEFORE it decodes a branch
   head, and refuses the store when the header names a format version or a
   required capability that this code does not know. The header is plain data
   (keywords, strings, numbers, uuids, maps, sets), so it can be read by a konserve
   store without Datahike's read handlers; `connect` reads it through the raw
   store for that reason.

   Shape (see `make-header`):

     {:format-version        3
      :required-capabilities #{}           ; every one must be understood
      :optional              {}            ; ignored by readers, kept on rewrite
      :settings              {...}         ; fixed when the database was created
      :database              {:id ... :created-at ...} ; the time in milliseconds
      :store                 {:backend ... :id ...} ; and the compressor, if one was named
      :created-by            {:datahike/version \"...\"}
      :epoch                 0}            ; raised by a capability upgrade

   Unknown top-level fields are treated like `:optional` ones: ignored, and
   preserved by `update-header!`.

   A store with a branch head and no header was written by 0.8. It is refused
   with a migration message (`check-empty!`); a header is never written
   into it."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [datahike.config :as dc]
            [datahike.constants :as c]
            [datahike.index.interface :as di]
            [datahike.store :as ds]
            [datahike.store-keys :as keys]
            [datahike.tools :as dt]
            [konserve.core :as k]
            [konserve.utils :refer [#?(:clj async+sync) *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]
            [superv.async #?(:clj :refer :cljs :refer-macros) [go-try- <?-]]
            #?(:cljs [clojure.core.async :refer-macros [go]]))
  #?(:clj (:import [java.util Date])))

;; =============================================================================
;; Shape
;; =============================================================================

(def header-key
  "The fixed store key of the header."
  keys/header)

(def format-version
  "The format version this code writes. 0.8 stores carry no header. Versions 1 and 2 were
   development formats: before values were CBOR, and before the keys of `datahike.store-keys`."
  3)

(def known-format-versions
  "Format versions this code can read."
  #{format-version})

(def dev-format-capability
  "Required by every header written while the 0.9 format is in development
   (`dev/0.9`), so a store written by unreleased code is refused by any release
   that does not understand it. REMOVED AT THE 0.9.0 CUT: from then on the
   format version alone describes what this code writes."
  :datahike/dev-format)

(def datahike-capabilities
  "Required capabilities defined by Datahike itself: this code understands
   them, writes them into every header it creates, and refuses a header that
   does not require every one of them (`check-header!`). While this holds
   `dev-format-capability`, a store written without it -- by a release, or by
   code that dropped it -- is refused, and a store written with it is refused
   by any release that does not know it."
  #{dev-format-capability})

(def ^:private known-fields
  #{:format-version :required-capabilities :optional :settings :database :store :created-by :epoch})

(def settings-keys
  "The config keys whose values are fixed when a database is created and are
   persisted in the header, EVERY one of them, with its default made explicit
   (`settings`). 0.8 keeps the same values in the `:config` of every branch
   head and commit; the header is the authority: a connect takes them from it
   (`adopt-settings`), and a head that disagrees with it is refused
   (`check-head-settings!`).

   The value-size caps are among them: 0.8 treats them as creation-time
   values (a stored cap wins over the caller's at connect), and excludes them
   from its stored-config comparison only because a connect config may omit
   them. An absent cap is unbounded, which the header records as `0` (the
   value that disables a cap)."
  [:keep-history? :schema-mode :attribute-refs? :index :index-config
   :crypto-hash? :commit-graph?
   :max-string-length :max-bytes-length :max-float-array-length
   :max-double-array-length :max-tuple-string-length])

(defn- setting [config k default]
  (let [v (get config k)]
    (if (nil? v) default v)))

(defn settings
  "Every create-time-fixed setting of `config`, with the default applied for
   each one it does not set: the one representation the header keeps and every
   comparison uses. An absent key and its default are the same setting."
  [config]
  (let [index (setting config :index dc/*default-index*)]
    {:keep-history?           (setting config :keep-history? dc/*default-keep-history?*)
     :schema-mode             (or (dc/schema-mode config) dc/*default-schema-mode*)
     :attribute-refs?         true
     :index                   index
     :index-config            (di/fixed-index-config index (setting config :index-config {}))
     :crypto-hash?            (setting config :crypto-hash? dc/*default-crypto-hash?*)
     :commit-graph?           (setting config :commit-graph? true)
     :max-string-length       (setting config :max-string-length 0)
     :max-bytes-length        (setting config :max-bytes-length 0)
     :max-float-array-length  (setting config :max-float-array-length 0)
     :max-double-array-length (setting config :max-double-array-length 0)
     :max-tuple-string-length (setting config :max-tuple-string-length 0)}))

(defn make-header
  "The header a database created with `config` starts with. `meta` is that of its first
   value: the id and the creation time of the database, and the versions of the creating
   code. `required` are the application capabilities declared at creation
   (`create-database-requiring`)."
  [config meta required]
  {:format-version        format-version
   :required-capabilities (into datahike-capabilities required)
   :optional              {}
   :settings              (settings config)
   :database              {:id         (:datahike/id meta)
                           :created-at (inst-ms (:datahike/created-at meta))}
   :store                 (:store (ds/config->stored config))
   :created-by            {:datahike/version (str (:datahike/version meta))}
   :epoch                 0})

;; =============================================================================
;; Capabilities
;; =============================================================================

(defonce ^:private understood (atom #{}))

(defn- reserved-namespace?
  "Datahike reserves the whole `datahike` namespace hierarchy: `datahike` and
   every `datahike.*`."
  [ns]
  (or (= "datahike" ns)
      (str/starts-with? ns "datahike.")))

(defn- check-application-capability! [cap]
  (when-not (and (qualified-keyword? cap)
                 (not (reserved-namespace? (namespace cap))))
    (throw (ex-info (str "An application capability must be a namespaced keyword outside "
                         "Datahike's namespace, e.g. :my-library/feature; got " (pr-str cap) ".")
                    {:error :datahike.store/invalid-capability
                     :capability cap}))))

(defn declare-understood!
  "EXPERIMENTAL. Declare that the code in this process understands the
   application capabilities `caps` (namespaced keywords), so it may open stores
   that require them. A library calls this when it is loaded, for the
   capabilities its own writer and readers implement. Process-wide: a
   capability describes the loaded code, not a connection. Returns the set
   understood now."
  [& caps]
  (run! check-application-capability! caps)
  (swap! understood into caps))

(defn retract-understood!
  "Undo `declare-understood!` for `caps`; for tests and for unloading a library.
   Affects only checks made afterwards: a connection, writer or collector that
   is already running on a store requiring `caps` is NOT stopped. Reconnecting
   (or the next `recheck!`, `connect` or reuse of a registered connection)
   refuses the store."
  [& caps]
  (swap! understood #(apply disj % caps)))

(defn understood-capabilities
  "Every required capability this process can open a store with."
  []
  (into datahike-capabilities @understood))

(defn check-required-capabilities!
  "Refuse to create a database requiring `caps` unless every one is an
   application capability this process understands: a store nobody here could
   open is not worth creating."
  [caps]
  (run! check-application-capability! caps)
  (when-let [unknown (seq (set/difference (set caps) (understood-capabilities)))]
    (throw (ex-info (str "Cannot create a database requiring capabilities this process does not "
                         "understand: " (pr-str (set unknown))
                         ". Declare them first with datahike.store-header/declare-understood!.")
                    {:error :datahike.store/unknown-required-capability
                     :unknown (set unknown)})))
  (set caps))

;; =============================================================================
;; The check
;; =============================================================================

(defn- malformed [header why]
  (ex-info (str "The store header at " (pr-str header-key) " is malformed: " why)
           {:error :datahike.store/malformed-header
            :header header}))

(defn check-header!
  "Refuse `header` unless this process can read and write the store it heads:
   its format version is known and every required capability is understood.
   Unknown optional and unknown top-level fields are ignored. Returns `header`."
  [header]
  (when-not (map? header)
    (throw (malformed header "not a map.")))
  (let [{:keys [format-version required-capabilities epoch]} header]
    (when-not (contains? known-format-versions format-version)
      (throw (ex-info (str "This store has format version " (pr-str format-version)
                           ", which this version of Datahike cannot read (it reads "
                           (pr-str known-format-versions) "). Upgrade Datahike.")
                      {:error :datahike.store/unknown-format-version
                       :format-version format-version
                       :known known-format-versions})))
    (when-not (set? required-capabilities)
      (throw (malformed header ":required-capabilities is not a set.")))
    (when-not (and (integer? epoch) (not (neg? epoch)))
      (throw (malformed header ":epoch is not a non-negative integer.")))
    (when-not (and (map? (:settings header))
                   (every? #(contains? (:settings header) %) settings-keys))
      (throw (malformed header ":settings does not hold every create-time setting.")))
    (when-not (uuid? (get-in header [:database :id]))
      (throw (malformed header ":database does not name the database.")))
    (when-not (integer? (get-in header [:database :created-at]))
      (throw (malformed header ":database does not say when it was created.")))
    (when-not (some? (get-in header [:store :id]))
      (throw (malformed header ":store does not have its id.")))
    (when-let [missing (seq (set/difference datahike-capabilities required-capabilities))]
      (throw (ex-info (str "This store's header does not require " (pr-str (set missing))
                           ", which every store this version of Datahike opens requires. It was "
                           "written by a different (development or released) version.")
                      {:error :datahike.store/missing-required-capability
                       :missing (set missing)
                       :required required-capabilities})))
    (when-let [unknown (seq (set/difference required-capabilities (understood-capabilities)))]
      (throw (ex-info (str "This store requires capabilities this process does not understand: "
                           (pr-str (set unknown))
                           ". It was written by code with features this reader, writer or "
                           "collector would get wrong. Open it with the code that created it, "
                           "or declare the capabilities with "
                           "datahike.store-header/declare-understood! if that code is loaded.")
                      {:error :datahike.store/unknown-required-capability
                       :unknown (set unknown)
                       :required required-capabilities}))))
  header)

(defn check-epoch!
  "The upgrade-barrier hook (format note, section 11): refuse to go on with a
   store whose header epoch has risen since `observed` was checked. Activating a
   capability on an existing store raises the epoch, and a process that checked
   the header before that would otherwise keep working under the old rules.
   Nothing raises the epoch yet. Returns `current`."
  [observed current]
  (when (> (long (:epoch current 0)) (long (:epoch observed 0)))
    (throw (ex-info (str "The store header changed since this process opened the store (epoch "
                         (:epoch observed) " -> " (:epoch current)
                         "): a capability was activated. Reconnect.")
                    {:error :datahike.store/epoch-advanced
                     :observed-epoch (:epoch observed)
                     :epoch (:epoch current)})))
  current)

(defn check-unchanged!
  "Refuse `current`, the header a process reads again, unless it is still the
   header of the database `observed` was checked for: the same database and
   create-time settings (collecting or replicating a database that replaced it
   under the same store loses data), and no raised epoch (`check-epoch!`).
   Returns `current`."
  [observed current]
  (when (not= (:settings observed) (:settings current))
    (throw (ex-info (str "The store header's create-time settings changed since this process "
                         "opened the store: the database was replaced under the same store. "
                         "Reconnect.")
                    {:error :datahike.store/header-replaced
                     :opened (:settings observed)
                     :current (:settings current)})))
  (when (not= (get-in observed [:database :id]) (get-in current [:database :id]))
    (throw (ex-info (str "The database in the store is not the one this process opened: it was "
                         "replaced under the same store. Reconnect.")
                    {:error :datahike.store/lineage-changed
                     :type :database-lineage-changed
                     :opened (:database observed)
                     :current (:database current)})))
  (check-epoch! observed current))

(defn check-head-settings!
  "Refuse a branch head (or a db's config) whose stored `:config` disagrees
   with the header's create-time settings. Heads still carry the settings in
   0.9 step 1; the header is the authority. A key the head does not carry is
   not compared; one it carries is compared in the header's representation
   (`settings`), so `:index-config {}` means the index's defaults."
  [header head-config]
  (let [expected (:settings header)
        actual (select-keys (settings head-config)
                            (filter #(some? (get head-config %)) settings-keys))
        conflicts (into {}
                        (keep (fn [k]
                                (when (and (contains? actual k)
                                           (not= (get expected k) (get actual k)))
                                  [k {:header (get expected k) :head (get actual k)}])))
                        settings-keys)]
    (when (seq conflicts)
      (throw (ex-info (str "The branch head's stored configuration disagrees with the store "
                           "header's create-time settings " (pr-str (vec (keys conflicts)))
                           ". The header is the authority; the head was written by a process "
                           "that bypassed the configuration check.")
                      {:error :datahike.store/header-settings-mismatch
                       :conflicts conflicts})))
    expected))

(defn supplied-settings
  "The create-time settings the caller supplied in `config`, the map it
   handed to `connect` (or `create-database`) BEFORE config loading filled in
   defaults: those it names with a non-nil value, nested nils removed the way
   config loading removes them (an explicit `false` or `0` is kept). Computed
   from the map itself every time and passed on explicitly
   (`supplied-key`), never remembered on a config: a `(:config @conn)` handed
   back in names every setting, with the header's values."
  [config]
  (or (dc/remove-nils (select-keys (assoc config :schema-mode (dc/schema-mode config)) settings-keys)) {}))

(def supplied-key
  "The `connect` option under which the public entry point hands the
   caller's `supplied-settings` to connection construction. Internal; removed
   before the options reach the store."
  ::supplied)

(def ^:private internal-opt-namespaces
  #{"datahike.store-header" "datahike.connector"})

(defn without-internal-opts
  "`opts` without the option keys internal to Datahike's connection
   construction (`supplied-key` and anything else in these namespaces): a
   caller of a public entry point cannot select them; they are ignored."
  [opts]
  (into {} (remove (fn [[k _]] (and (keyword? k)
                                    (contains? internal-opt-namespaces (namespace k)))))
        opts))

(defn header-settings
  "The create-time settings a header fixes: exactly `settings-keys`. Anything
   else under a header's `:settings` is not a setting and is never adopted
   into a config."
  [header]
  (select-keys (:settings header) settings-keys))

(defn with-settings
  "`config` with `settings` of a header in place of its own."
  [config settings]
  (-> (merge (dissoc config :schema-flexibility) settings)
      (dc/with-schema-mode dc/*default-schema-mode*)))

(defn settings-conflicts
  "The settings in `supplied` (`supplied-settings`) with a value other than
   the header's, as `{key {:header v :config v}}`. A setting the caller did
   not supply is no conflict, even when config loading filled in a default
   for it. Exceptions: `:attribute-refs?` is an option of 0.8, which loading a
   config warns about; `:index` is never a conflict (it is adopted from the
   store, with a warning); and `:index-config` is
   compared only for the sub-keys the caller gives, and only when the caller
   names the header's index or none."
  [supplied header]
  (let [fixed (header-settings header)
        config supplied
        same-index? (= (get config :index (:index fixed)) (:index fixed))]
    (into {}
          (keep (fn [k]
                  (let [given (get config k)]
                    (cond
                      (or (nil? given) (= :index k) (= :attribute-refs? k)) nil

                      (= :index-config k)
                      (when same-index?
                        (let [differ (into {}
                                           (remove (fn [[sk v]] (= v (get-in fixed [k sk]))))
                                           given)]
                          (when (seq differ)
                            [k {:header (select-keys (get fixed k) (keys differ))
                                :config differ}])))

                      (not= given (get fixed k))
                      [k {:header (get fixed k) :config given}]))))
          settings-keys)))

(defn refuse-conflicts!
  "Throw the config-mismatch error of `type` if `supplied` names create-time
   settings with other values than the header (`settings-conflicts`)."
  [supplied header type]
  (when-let [conflicts (not-empty (settings-conflicts supplied header))]
    (throw (ex-info (str "Configuration does not match the store header's create-time settings "
                         (pr-str (vec (keys conflicts)))
                         ". They are fixed when the database is created; omit them or give the "
                         "stored values.")
                    {:type type
                     :error :datahike.store/header-settings-mismatch
                     :conflicts conflicts}))))

(defn adopt-settings
  "`config` with the header's create-time settings: the rule every connection
   (local, reused, Kabel replica) applies before anything is built from the
   config, the loaded `config` and what the caller `supplied`
   (`supplied-settings`). A setting the caller did not supply is taken from
   the header, whatever default config loading put in its place; one it
   supplied with another value (`settings-conflicts`) is refused with the
   config-mismatch error."
  [config supplied header]
  (refuse-conflicts! supplied header :config-does-not-match-stored-db)
  (with-settings config (header-settings header)))

;; =============================================================================
;; Legacy (0.8) stores
;; =============================================================================

(defn- legacy-store-error
  "The refusal for a store written by Datahike 0.8."
  [store-config]
  (ex-info (str "This store was written by Datahike 0.8 (it has a branch head and no store "
                "header). This version of Datahike does not open 0.8 stores. Export it with "
                "Datahike 0.8 (datahike.migrate/export-db, or the commit-graph dump) and "
                "import the dump into a database created with this version.")
           {:error :datahike.store/legacy-format
            :type :datahike.store/legacy-format
            :store-id (:id store-config)}))

;; =============================================================================
;; Store access
;; =============================================================================

(defn authoritative-store
  "The tier of `store` that decides what is stored: for a tiered store its
   backend (recursively), otherwise `store` itself. A frontend is a cache; a
   stale frontend copy of the header must not hide a newer one."
  [store]
  (loop [s store]
    (if-let [backend (:backend-store s)]
      (recur backend)
      s)))

(defn read-header
  "The header of `store`, or nil, read from its authoritative tier
   (`authoritative-store`). `store` may be a raw konserve store: the header
   needs no Datahike handlers."
  [store opts]
  (k/get (authoritative-store store) header-key nil opts))

(defn check-empty!
  "Refuse `store`, which has no header, if it holds a database nevertheless: one that
   Datahike 0.8 wrote, or one that lost its header, which is written before anything else
   and never removed. Asks the authoritative tier whether keys exist and reads no value."
  ([store opts] (check-empty! store nil opts))
  ([store store-config opts]
   (async+sync (:sync? opts) *default-sync-translation*
               (go-try-
                (let [store (authoritative-store store)]
                  ;; the keys of 0.8, not those of `datahike.store-keys`
                  (when (or (<?- (k/exists? store :branches opts))
                            (<?- (k/exists? store c/legacy-main-branch opts)))
                    (throw (legacy-store-error store-config)))
                  (when (or (<?- (k/exists? store keys/branches opts))
                            (<?- (k/exists? store (keys/branch c/main-branch) opts)))
                    (throw (ex-info "The store holds branches but no header, so a part of it is missing."
                                    {:type     :datahike.store/header-missing
                                     :error    :datahike.store/header-missing
                                     :store-id (:id store-config)}))))))))

;; =============================================================================
;; Creation needs a fenced store
;; =============================================================================

(defn- unfenced-tier-policy
  "The write policy of a tier on the authoritative (backend) path of
   `store-config` that gives up conditional writes, or nil. Only
   `:write-through` passes a conditional write to the backend; under
   `:write-behind` the caller is answered before the backend decides, and
   `:frontend-only` and `:write-around` do not fence either."
  [store-config]
  (when (= :tiered (:backend store-config))
    (let [policy (get store-config :write-policy :write-through)]
      (if (= :write-through policy)
        (recur (:backend-config store-config))
        policy))))

(defn check-fenced-creation!
  "Refuse to create a database on a store whose tiered write policy gives up
   conditional writes: the 0.9 format makes fencing mandatory (format note,
   section 7.6). Judged from the config, before anything is opened.

   Deliberately narrow for now. A backend that has no conditional-write domain
   at all (IndexedDB, LMDB, third-party stores) is NOT refused yet; see the
   0.9 format work for when it will be."
  [store-config]
  (when-let [policy (unfenced-tier-policy store-config)]
    (throw (ex-info (str "Cannot create a database on a tiered store with :write-policy "
                         (pr-str policy) ": it gives up conditional writes, which this "
                         "format requires. Use :write-policy :write-through.")
                    {:error :datahike.store/unfenced-store
                     :type :datahike.store/unfenced-store
                     :write-policy policy}))))

;; =============================================================================
;; Branch names
;; =============================================================================

(defn check-branch-name!
  "Refuse `branch` as the name of a branch unless it is a keyword. 0.8's `:db` is refused
   too: a copied 0.8 configuration must not end up on a second branch beside `:main`.
   Every operation that reads or writes a head under a caller-supplied name passes it here
   first. Returns `branch`."
  [branch]
  (when (= branch c/legacy-main-branch)
    (throw (ex-info (str "The main branch is called " (pr-str c/main-branch) " since Datahike 0.9; "
                         (pr-str branch) " was its name in 0.8 and is no longer a branch name. Use "
                         (pr-str c/main-branch) ", or name no branch.")
                    {:error :datahike.store/invalid-branch-name
                     :type :datahike.store/invalid-branch-name
                     :branch branch})))
  (when-not (keyword? branch)
    (throw (ex-info (str "Not a valid branch name: " (pr-str branch) ". A branch name is a keyword.")
                    {:error :datahike.store/invalid-branch-name
                     :type :datahike.store/invalid-branch-name
                     :branch branch})))
  branch)

(defn write-header!
  "Write `header` into `store` if it holds none, as one create-if-absent write
   where the store fences. Returns the header the store holds afterwards: ours,
   or the one a concurrent creator wrote first."
  [store header opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (if (k/conditional-write-domain store)
                 (let [lost? (try
                               (<?- (k/assoc store header-key header
                                             (assoc opts :expected-revision k/absent)))
                               false
                               (catch #?(:clj Throwable :cljs :default) e
                                 (if (= :konserve/revision-mismatch (:type (ex-data e)))
                                   true
                                   (throw e))))]
                   (if lost?
                     (<?- (k/get store header-key nil opts))
                     header))
                 ;; No fencing here: the existence check before and the head's
                 ;; own claim after are what keep two creators apart, as for
                 ;; every other write on such a store.
                 (if-let [existing (<?- (k/get store header-key nil opts))]
                   existing
                   (do (<?- (k/assoc store header-key header opts))
                       header))))))

(defn preserving-unknown
  "`new` with every field of `old` this code does not know carried over:
   unknown top-level keys and every `:optional` key `new` does not set."
  [old new]
  (-> (merge (apply dissoc old known-fields) new)
      (assoc :optional (merge (:optional old) (:optional new)))))

(defn update-header!
  "Rewrite the header of `store` as `(f header)`, keeping the fields this code
   does not know (`preserving-unknown`). The only rewrite path; nothing in
   Datahike calls it yet (capability upgrades will). Conditional where the
   store fences. Returns the new header."
  [store f opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (let [fenced? (some? (k/conditional-write-domain store))
                     [current revision] (if fenced?
                                          (<?- (k/get store header-key nil
                                                      (assoc opts :with-revision? true)))
                                          [(<?- (k/get store header-key nil opts)) nil])
                     _ (when (nil? current)
                         (throw (ex-info "The store has no header to update."
                                         {:error :datahike.store/no-header})))
                     _ (check-header! current)
                     updated (preserving-unknown current (f current))]
                 (<?- (k/assoc store header-key updated
                               (cond-> opts
                                 revision (assoc :expected-revision revision))))
                 updated))))

;; =============================================================================
;; What a connection carries
;; =============================================================================

(def opened-key
  "Store key (on the konserve store record, not in storage) of what the opening
   process checked: `{:header h}`."
  :datahike.store-header/opened)

(defn mark-opened
  "`store` remembering what was checked when it was opened."
  [store header]
  (assoc store opened-key {:header header}))

(defn opened
  "What was checked when `store` was opened, or nil if it never was."
  [store]
  (get store opened-key))

(defn headered?
  "True when `store` was opened with a store header."
  [store]
  (some? (:header (opened store))))

(defn assert-opened!
  "Refuse to work with a store that did not pass the header check when it was
   opened. `what` names the caller for the message. Returns `store`."
  [store what]
  (when-not (opened store)
    (throw (ex-info (str what " needs a store opened through connect, which checks the "
                         "store header first.")
                    {:error :datahike.store/header-not-checked})))
  store)

(defn recheck!
  "Re-read the header of `store` from its authoritative tier and refuse the
   store unless it is still the one this process opened. For the entry points
   that may run long after connect: GC, the raw-store versioning accessors, a
   collection through the writer.

   What it detects: a header whose epoch rose since the store was opened, or
   whose create-time settings differ from the ones the store was opened with
   (a database replaced under the same store, `check-unchanged!`), an unknown format version or a required capability this
   process does not (or no longer) understands, and a header that vanished.

   What it does NOT guarantee: it is a check at one instant, not upgrade
   fencing. A header rewritten right after it returns is not seen by the work
   that follows; making an upgrade wait for running writers and collectors is
   the job of the upgrade barrier, which does not exist yet."
  [store opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (let [observed (:header (opened (assert-opened! store "Garbage collection")))
                     current (<?- (read-header store opts))]
                 (when (nil? current)
                   (throw (ex-info "The store header has disappeared since the store was opened."
                                   {:error :datahike.store/header-missing})))
                 (check-unchanged! observed (check-header! current))))))

(defn checked-store!
  "The one way into a store for an operation that reads heads or commits
   without a connection's own path: `commit-as-db`, `branch-as-db`,
   `force-branch!`, the source of a graph-dump verification. A store that came
   through `connect` is rechecked (`recheck!`); any other store has its header
   read and checked here. A store without a header is refused, by
   `check-empty!` or as an empty one. Returns `store` marked as opened, so heads read through it are
   checked against the header (`check-head!`)."
  [store opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (if (opened store)
                 (do (<?- (recheck! store opts)) store)
                 (let [header (<?- (read-header store opts))]
                   (when-not header
                     (<?- (check-empty! store opts))
                     (throw (ex-info "Database does not exist: the store holds no header and no branch head."
                                     {:type :db-does-not-exist
                                      :error :datahike.store/no-database})))
                   (mark-opened store (check-header! header)))))))

(def ^:private version-keys
  "The versions in the `:meta` of a database, those of the code that wrote its commit."
  [:datahike/version :konserve/version :persistent.set/version])

(defn database-meta
  "What `header` says of the database, as it is in the `:meta` of each of its values."
  [header]
  (let [{:keys [id created-at]} (:database header)]
    {:datahike/id id :datahike/created-at #?(:clj (Date. (long created-at)) :cljs (js/Date. created-at))}))

(def writer-versions
  "`version-keys` of this code."
  (select-keys (dt/meta-data) version-keys))

(defn stored-form
  "`record`, that of a commit, a branch head or a GC root, as it is stored: without what the
   header of its store says. Its `:config` names only the branch. Of its `:meta` the id and
   the creation time of the database are in the header, and the versions of the code that
   wrote it are one vector, `:datahike/written-by`, in the order of `version-keys`.
   `with-header-settings` undoes it."
  [record]
  (let [pack (fn [meta]
               (let [versions (mapv meta version-keys)]
                 (cond-> (apply dissoc meta :datahike/id :datahike/created-at version-keys)
                   (some some? versions) (assoc :datahike/written-by versions))))]
    (cond-> record
      (:config record) (update :config select-keys [:branch])
      (:meta record)   (update :meta pack))))

(defn commit-form
  "`record` without what only a branch head has."
  [record]
  (update record :meta dissoc :datahike/incarnation))

(defn head-form
  "`record` as the head of a branch. `incarnation` is the id that the branch got when it was
   created: a later branch of the same name has another one."
  [record incarnation]
  (assoc-in record [:meta :datahike/incarnation] incarnation))

(defn with-header-settings
  "`stored-db`, a record or a db, with what the header of its `store` says about every commit:
   the create-time settings and the store in its config, the id and the creation time of the
   database in its `:meta`. The header is the authority, and a record does not repeat them
   (`stored-form`)."
  [store stored-db]
  (if-let [header (and stored-db (:header (opened store)))]
    (let [fixed   (header-settings header)
          {:datahike/keys [id] :as database} (database-meta header)
          {:datahike/keys [written-by] :as meta} (:meta stored-db)
          config  (:config stored-db)]
      (cond-> stored-db
        (not (and (:store config) (= fixed (select-keys config settings-keys))))
        (assoc :config (with-settings (merge {:store (:store header)} config) fixed))

        (not (and (nil? written-by) (= id (:datahike/id meta)) (:datahike/created-at meta)))
        (assoc :meta (into (-> (dissoc meta :datahike/written-by)
                               (merge database))
                           (remove (comp nil? val))
                           (zipmap version-keys written-by)))))
    stored-db))

(defn- check-history!
  "Refuse the record `stored-db` if it has the indexes of a database with history and the
   `header` says that there is none, or the other way round. A collection that went by such a
   header would take the history."
  [header {:keys [indexes] :as stored-db}]
  (let [expected (get-in header [:settings :keep-history?])]
    (when (and indexes (not= expected (contains? indexes :temporal-eavt)))
      (throw (ex-info (str "The store header says " (pr-str {:keep-history? expected})
                           ", and a commit in the store disagrees.")
                      {:error :datahike.store/header-settings-mismatch
                       :conflicts {:keep-history? {:header expected :head (not expected)}}})))))

(defn check-head!
  "Refuse `stored-db`, a branch head or commit read through `store`, when its
   stored config disagrees with the header `store` was opened with
   (`check-head-settings!`). Every path that turns a stored head into a db
   passes it here. Returns `stored-db` with the settings, which a record does not repeat
   (`with-header-settings`)."
  [store stored-db]
  (when-let [header (:header (opened store))]
    (when stored-db
      (check-head-settings! header (:config stored-db))
      (check-history! header stored-db)))
  (with-header-settings store stored-db))
