(ns ^:no-doc datahike.config
  (:require [clojure.edn :as edn]
            [clojure.walk :refer [postwalk]]
            [clojure.string :as str]
            [clojure.spec.alpha :as s]
            [datahike.constants :as c]
            [datahike.env :refer [env]]
            [datahike.credentials :as credentials]
            [datahike.tools :as dt]
            [datahike.store :as ds]
            [datahike.index :as di]
            [konserve.secret :as secret]
            [konserve.store :as ks]
            [replikativ.logging :as log])
  (:import #?(:clj [java.net URI]
              :cljs [goog.Uri])))

;; global
(def ^:dynamic *schema-meta-cache-size* (env :schema-meta-cache-size 1024))

;; per database
(def ^:dynamic *default-index* :datahike.index/persistent-set)
(def ^:dynamic *default-schema-mode* :closed)
(def ^:dynamic *default-keep-history?* true)
;; 0 = disabled. The per-snapshot datom search cache (db.search/memoize-for)
;; was silently dead from #503 (Nov 2022, key rename) until 2026-07; in the
;; meantime the default path grew faster layers (PSS in-memory indexes, store
;; cache, whole-query result cache) that make it a net LOSS on the default
;; memory/PSS setup (~40% slower repeated entity access: LRU bookkeeping costs
;; more than the lookup). It still pays on lazy-loading stores (~15% faster on
;; :file). Disabled by default — matching the long-standing effective behavior
;; — and opt-in via :search-cache-size / DATAHIKE_SEARCH_CACHE_SIZE for
;; konserve-backed workloads with hot repeated point lookups.
(def ^:dynamic *default-search-cache-size* 0)
(def ^:dynamic *default-store-cache-size* 1000)
(def ^:dynamic *default-crypto-hash?* false)
(def ^:dynamic *default-store* :memory)                           ;; store-less = in-memory?
(def ^:dynamic *default-db-name* nil)                         ;; when nil creates random name
(def ^:dynamic *default-db-branch* c/main-branch)

(s/def ::index #{:datahike.index/persistent-set})
(s/def ::keep-history? boolean?)
;; Does an attribute have to be declared before it is used? In a `:closed` database
;; it does. An `:open` one installs it with its first use, without a type. What is
;; declared is checked in both.
(s/def ::schema-mode #{:closed :open})
;; Its name in 0.8. `with-schema-mode` adds it to a config, for code that reads it.
(s/def ::schema-flexibility #{:read :write})
(s/def ::search-cache-size nat-int?)
(s/def ::store-cache-size pos-int?)
(s/def ::crypto-hash? boolean?)
;; Commit graph (EXPERIMENTAL, opt-out): every commit persists an immutable
;; record under its commit-id, forming the provenance chain consumed by
;; audit/verify-chain, ancestry walks, branch!-from-cid and dh://…?commit=
;; references. Stores that need none of these (typical :keep-history? false
;; tenants) can set :commit-graph? false: commits then write only the branch
;; head — steady-state commits become a single PUT and the per-commit
;; record garbage disappears. Presence-based and store-fixed; connect
;; adopts the stored value.
(s/def ::commit-graph? boolean?)
(def writer-ownerships #{:shared :exclusive})
(s/def ::writer-ownership writer-ownerships)
;; Which transactor handles writes: {:backend :self} (default, in this JVM),
;; :datahike-server, :kabel. A self writer defaults to :writer-ownership :shared,
;; so every batch re-reads and conditionally publishes the branch head. Select
;; :exclusive only when one PROCESS owns the writer. See
;; datahike.writer/create-writer.
(s/def ::writer map?)

(s/def ::branch keyword?)
(s/def ::entity (s/or :map associative? :vec vector?))
(s/def ::initial-tx (s/nilable (s/or :data (s/coll-of ::entity) :path string?
                                     :was-added? boolean?)))
(s/def ::name string?)

(s/def ::index-config map?)

(s/def ::store map?)

;; Default value-size resource model: per-database caps on the size of
;; :db.type/string / :db.type/bytes values (and string slots inside tuples).
;; nat-int? so 0 (explicitly disabled) is valid; nilable/absent = unbounded.
(s/def ::max-string-length (s/nilable nat-int?))
(s/def ::max-bytes-length (s/nilable nat-int?))
(s/def ::max-float-array-length (s/nilable nat-int?))
(s/def ::max-double-array-length (s/nilable nat-int?))
(s/def ::max-tuple-string-length (s/nilable nat-int?))
(s/def ::allow-index-backfill? boolean?)

(s/def :datahike/config (s/keys :opt-un [:datahike/store
                                         ::index
                                         ::index-config
                                         ::keep-history?
                                         ::schema-mode
                                         ::schema-flexibility
                                         ::search-cache-size
                                         ::store-cache-size
                                         ::crypto-hash?
                                         ::allow-index-backfill?
                                         ::commit-graph?
                                         ::initial-tx
                                         ::name
                                         ::branch
                                         ::writer
                                         ::max-string-length
                                         ::max-bytes-length
                                         ::max-float-array-length
                                         ::max-double-array-length
                                         ::max-tuple-string-length]))

(s/def :deprecated/schema-on-read boolean?)
(s/def :deprecated/temporal-index boolean?)
(s/def :deprecated/config (s/keys :req-un [:datahike/store]
                                  :opt-un [:deprecated/temporal-index :deprecated/schema-on-read]))

(def self-writer
  "The fully normalized default writer config. Kept explicit so every config
   producer, including deprecated and storeless configs, makes the safe ownership
   choice visible rather than relying on a downstream implicit default."
  {:backend :self :writer-ownership :shared})

(def ^:private self-writer-backend
  "The seed used before merging a caller's writer config. It deliberately omits
   :writer-ownership: deep-merging the fully defaulted self writer into a Kabel or
   HTTP writer would leak a self-only option into that remote writer."
  {:backend :self})

(defn local-exclusive-writer?
  "Does this configuration state that THIS process is the only writer?

   `{:backend :self :writer-ownership :exclusive}` — a local transactor whose
   owner has declared that no other process commits to the store. Ownership is
   the connection's own statement, not something datahike can verify, and it is
   the fact that several process-local optimizations substitute for: the GC
   sweep floor (`datahike.gc/default-min-age-ms`) and the schema-meta durability
   proof (`datahike.schema-cache`) both ask exactly this question, so they ask it
   in one place.

   Defaults to false: `:shared` is the default ownership and every remote writer
   backend writes elsewhere entirely."
  [config]
  (let [writer (:writer config)]
    (and (= :self (get writer :backend :self))
         (= :exclusive (get writer :writer-ownership :shared)))))

(defn normalize-writer-config
  "Default a self writer to shared ownership and translate the experimental
   :streaming? self-writer option from #959.

   Streaming describes whether a writer delivers updates into its connection;
   ownership describes whether another writer may move the same branch head.
   They are separate axes. The old flag is accepted only as a compatibility
   alias and removed from the normalized config."
  [writer]
  (let [writer (or writer self-writer-backend)]
    (if-not (= :self (:backend writer))
      ;; A remote writer transacts in ANOTHER process, so every option below is
      ;; about a writer this config does not control: ownership, batching, retry
      ;; policy and — the one with teeth — :require-fencing. None of them can be
      ;; honoured from here, and each names a safety property, so accepting them
      ;; silently is a config that LOOKS protected and is not: exactly the
      ;; silent-inert-option failure the self writer's closed key set exists to
      ;; prevent, reappearing one backend over. Remote writers keep their own
      ;; open key set (:kabel has :local-peer and friends), so only the
      ;; self-only keys are refused, not everything unknown.
      (if-let [inert (seq (filter (partial contains? writer)
                                  [:writer-ownership :streaming? :require-fencing
                                   :max-batch :head-conflict-retries
                                   :head-conflict-backoff-ms :backfill-journal]))]
        (log/raise (str "These options configure the :self writer and are inert on a remote writer backend. "
                        "Configure the writer where it runs — the process that owns it — and remove them here.")
                   {:type    :self-writer-options-on-remote-writer
                    :backend (:backend writer)
                    :inert   (vec inert)})
        writer)
      (let [legacy? (contains? writer :streaming?)
            legacy (:streaming? writer)
            explicit? (contains? writer :writer-ownership)
            ownership (:writer-ownership writer)
            legacy-ownership (when legacy? (if legacy :exclusive :shared))]
        (when (and legacy? (not (boolean? legacy)))
          (log/raise ":streaming? in the :self writer config must be true or false."
                     {:type :invalid-streaming-flag :streaming? legacy}))
        (when (and explicit? (not (contains? writer-ownerships ownership)))
          (log/raise ":writer-ownership in the :self writer config must be :shared or :exclusive."
                     {:type :invalid-writer-ownership :writer-ownership ownership}))
        (when (and legacy? explicit? (not= legacy-ownership ownership))
          (log/raise ":streaming? and :writer-ownership select conflicting self-writer modes."
                     {:type :conflicting-writer-mode
                      :streaming? legacy
                      :writer-ownership ownership}))
        (when legacy?
          (log/warn :datahike/deprecated-self-writer-streaming
                    ":streaming? as a :self writer option is deprecated; use :writer-ownership :shared or :exclusive."
                    {:streaming? legacy :writer-ownership legacy-ownership}))
        (-> writer
            (dissoc :streaming?)
            (assoc :writer-ownership (or ownership legacy-ownership :shared)))))))

(defn from-deprecated
  [{:keys [backend username password path host port id] :as _backend-cfg}
   & {:keys [schema-on-read temporal-index index initial-tx]
      :as _index-cfg
      :or {schema-on-read false
           index *default-index*
           temporal-index true}}]
  {:store (ks/wrap-credentials
           (merge {:backend backend}
                  (case backend
                    :memory {:id (or id
                                     (when (or host path)
                                       #?(:clj (java.util.UUID/nameUUIDFromBytes
                                                (.getBytes ^String (str (or host path)) "UTF-8"))
                                          :cljs (uuid (str (or host path))))))}
                    :pg {:username username
                         :password password
                         :path path
                         :host host
                         :port port
                         :id (or id #?(:clj (java.util.UUID/randomUUID) :cljs (random-uuid)))}
                    :level {:path path
                            :id (or id
                                    (when path
                                      #?(:clj (java.util.UUID/nameUUIDFromBytes
                                               (.getBytes ^String (str path) "UTF-8"))
                                         :cljs (uuid path))))}
                    :file {:path path
                           :id (or id
                                   (when path
                                     #?(:clj (java.util.UUID/nameUUIDFromBytes
                                              (.getBytes ^String (str path) "UTF-8"))
                                        :cljs (uuid path))))})))
   :index index
   :index-config (di/default-index-config index)
   :keep-history? temporal-index
   :initial-tx initial-tx
   :schema-flexibility (if (true? schema-on-read) :read :write)
   :branch *default-db-branch*
   :writer self-writer
   :crypto-hash? *default-crypto-hash?*
   :search-cache-size *default-search-cache-size*
   :store-cache-size *default-store-cache-size*})

(defn int-from-env
  [key default]
  (try
    (#?(:clj Integer/parseInt :cljs js/parseInt) (get env key (str default)))
    (catch #?(:clj Exception :cljs js/Error) _ default)))

(defn bool-from-env
  [key default]
  (try
    #?(:clj  (Boolean/parseBoolean (get env key default))
       :cljs (= "true" (get env key default)))
    (catch #?(:clj Exception :cljs js/Error) _ default)))

(defn map-from-env [key default]
  (try
    (edn/read-string {:readers {'konserve/secret secret/read-secret}}
                     (get env key (str default)))
    (catch #?(:clj Exception :cljs js/Error) _ default)))

(defn validate-config-attribute [attribute value config]
  (when-not (s/valid? attribute value)
    (throw (ex-info (str "Bad value " value " at " (name attribute)
                         ", value does not match configuration definition. Must be conform to: "
                         (s/describe attribute)) config))))

(defn validate-config [config]
  (when-not (s/valid? :datahike/config config)
    (throw (ex-info "Invalid Datahike configuration." (s/explain-data :datahike/config config))))
  (when (and (:crypto-hash? config) (false? (:commit-graph? config)))
    (throw (ex-info "Crypto-hash auditing verifies the persisted commit chain; it cannot be combined with :commit-graph? false." config))))

(defn with-attribute-ids
  "Every datom holds its attribute's id since 0.9. `:attribute-refs?` is no
   option any more, but a config still says so, for code that also runs on 0.8."
  [config]
  (when (false? (:attribute-refs? config))
    (log/warn :datahike/attribute-refs-ignored
              ":attribute-refs? false has no effect: a datom always holds the id of its attribute."))
  (assoc config :attribute-refs? true))

(defn schema-mode
  "The `:schema-mode` that `config` names, also by its name in 0.8, or nil."
  [{:keys [schema-mode schema-flexibility] :as config}]
  (let [by-old-name (get {:write :closed :read :open} schema-flexibility)]
    (when (and schema-mode by-old-name (not= schema-mode by-old-name))
      (throw (ex-info (str ":schema-mode " schema-mode " contradicts :schema-flexibility " schema-flexibility
                           ", its name in Datahike 0.8. Give the first one only.")
                      {:error :config/schema-mode :config (select-keys config [:schema-mode :schema-flexibility])})))
    (or schema-mode by-old-name)))

(defn with-schema-mode
  "`config` with its `:schema-mode`, or `default`, and the same by the name of 0.8."
  [config default]
  (let [mode (or (schema-mode config) default)]
    (assoc config :schema-mode mode :schema-flexibility (get {:closed :write :open :read} mode))))

(defn storeless-config []
  {:store nil
   :keep-history? false
   :index *default-index*
   :search-cache-size *default-search-cache-size*
   :store-cache-size *default-store-cache-size*
   :crypto-hash? *default-crypto-hash?*
   :branch *default-db-branch*
   :writer self-writer
   :index-config (di/default-index-config *default-index*)})

(def default-value-caps
  "The Datomic-parity value-size caps that the `:value-caps :default` preset
   expands to: `:max-string-length` bounds `:db.type/string` values (chars),
   `:max-bytes-length` bounds `:db.type/bytes` values (bytes),
   `:max-float-array-length` / `:max-double-array-length` bound
   `:db.type/float-array` / `:db.type/double-array` values (element counts), and
   string slots inside a `:db.type/tuple` are bounded by
   `:max-tuple-string-length`. Value-size caps are OPT-IN (a `0` disables an
   individual cap; an unconfigured database is left unbounded — see
   `apply-default-value-caps`). This map is also the canonical set of value-size
   config KEYS."
  {:max-string-length 4096
   :max-bytes-length 4096
   :max-float-array-length 4096
   :max-double-array-length 4096
   :max-tuple-string-length 256})

(defn value-caps-configured?
  "True iff the caller made an EXPLICIT value-size choice — any `:max-*-length`
   key (incl. `0` = disabled) or the `:value-caps` preset selector. Used to warn
   once at create when neither is present (the database is then left unbounded)."
  [config]
  (or (contains? config :value-caps)
      (boolean (some #(contains? config %) (keys default-value-caps)))))

(defn apply-default-value-caps
  "Resolve the value-size cap config at `create-database`. Caps are OPT-IN:

     - `:value-caps :default` expands to `default-value-caps` (an explicit
       `:max-*-length` key still wins over the preset);
     - otherwise the config passes through UNCHANGED — an unconfigured database
       is left unbounded (a warning at the create call site nudges the choice).

   The `:value-caps` selector is create-time-only and is dropped from the
   persisted config."
  [config]
  (-> (if (= :default (:value-caps config))
        (merge default-value-caps config)          ; explicit :max-*-length wins
        config)
      (dissoc :value-caps)))

(defn remove-nils
  "Thanks to https://stackoverflow.com/a/34221816"
  [m]
  (let [f (fn [x]
            (if (map? x)
              (let [kvs (filter (comp not nil? second) x)]
                (if (empty? kvs) nil (into {} kvs)))
              x))]
    (postwalk f m)))

(defn- validate-store-backend
  "Validate that the store backend is compatible with Datahike's sync query engine.
   Throws an informative error for async-only backends like IndexedDB."
  [store-config]
  (when (= :indexeddb (:backend store-config))
    (throw (ex-info
            (str "The :indexeddb backend cannot be used directly.\n\n"
                 "Some Datahike operations still require synchronous reads, but "
                 "IndexedDB is async-only.\n\n"
                 "Use a TieredStore with memory frontend instead:\n\n"
                 "{:store {:backend :tiered\n"
                 "         :id <your-uuid>\n"
                 "         :frontend-config {:backend :memory :id <your-uuid>}\n"
                 "         :backend-config {:backend :indexeddb :name \"example\" :id <your-uuid>}}}\n\n"
                 "See: https://github.com/replikativ/datahike/blob/main/doc/cljs-support.md")
            {:type :async-only-backend
             :backend :indexeddb
             :config store-config}))))

(defn load-config
  "Load and validate configuration with defaults from the store."
  ([]
   (load-config nil nil))
  ([config-as-arg]
   (load-config config-as-arg nil))
  ([config-as-arg opts]
   (let [config-as-arg (if (s/valid? :datahike/config-depr config-as-arg)
                         (apply from-deprecated config-as-arg (first opts))
                         config-as-arg)
         ;; Store config now provided by user - konserve validates :id requirement
         config-as-arg (credentials/wrap-config config-as-arg)
         raw-store-config (merge
                           {:backend (keyword (:datahike-store-backend env *default-store*))}
                           (:store config-as-arg))
         ;; Normalize :mem to :memory for backward compatibility
         store-config (if (= (:backend raw-store-config) :mem)
                        (do
                          (log/warn :datahike/deprecated-mem-backend "Use :memory instead of :mem")
                          (assoc raw-store-config :backend :memory))
                        raw-store-config)
         _ (validate-store-backend store-config)
         index (if (:datahike-index env)
                 (keyword "datahike.index" (:datahike-index env))
                 *default-index*)
         config {:store store-config
                 :initial-tx (:datahike-initial-tx env)
                 :keep-history? (bool-from-env :datahike-keep-history *default-keep-history?*)
                 :index index
                 :branch *default-db-branch*
                 :crypto-hash? *default-crypto-hash?*
                 ;; Backend-only until after deep-merge: otherwise a remote
                 ;; writer inherits the self writer's ownership option.
                 :writer self-writer-backend
                 :search-cache-size (int-from-env :datahike-search-cache-size *default-search-cache-size*)
                 :store-cache-size (int-from-env :datahike-store-cache-size *default-store-cache-size*)
                 :index-config (if-let [index-config (map-from-env :datahike-index-config nil)]
                                 index-config
                                 (di/default-index-config index))}
         merged-config (with-attribute-ids ((comp remove-nils dt/deep-merge) config config-as-arg))
         merged-config (with-schema-mode merged-config
                         (or (schema-mode {:schema-mode (some-> (:datahike-schema-mode env) keyword)
                                           :schema-flexibility (some-> (:datahike-schema-flexibility env) keyword)})
                             *default-schema-mode*))
         merged-config (update merged-config :writer normalize-writer-config)
         {:keys [initial-tx]} merged-config]
     ;; konserve now handles store config validation at runtime
     (when-not (s/valid? :datahike/config merged-config)
       (throw (ex-info "Invalid Datahike configuration." (s/explain-data :datahike/config merged-config))))
     (if (string? initial-tx)
       #?(:clj (update merged-config :initial-tx (fn [path] (-> path slurp read-string)))
          :cljs (throw (ex-info ":initial-tx from path is not supported in cljs at this time" merged-config)))
       merged-config))))

;; deprecation begin
(s/def ::backend-depr keyword?)
(s/def ::username-depr string?)
(s/def ::password-depr #(or (string? %) (secret/credential? %)))
(s/def ::path-depr string?)
(s/def ::host-depr string?)
(s/def ::port-depr int?)
(s/def ::uri-depr string?)

(s/def :datahike/config-depr (s/keys :req-un [::backend]
                                     :opt-un [::username ::password ::path ::host ::port]))

(defn- parse-uri [uri]
  (try
    (#?(:clj URI. :cljs goog.Uri.) uri)
    (catch #?(:clj Exception :cljs :default) _
      (throw (ex-info "Invalid Datahike URI." {:type ::invalid-uri})))))

(defn uri->config [uri]
  (log/warn :datahike/deprecated-uri-config "Migrate to map-based configuration format")
  (let [#?(:clj ^URI base-uri :cljs ^goog.Uri base-uri) (parse-uri uri)
        _ (when-not (= (.getScheme base-uri) "datahike")
            (throw (ex-info "URI scheme is not datahike conform." {:type ::invalid-uri})))
        #?(:clj ^URI sub-uri :cljs ^goog.Uri sub-uri)
        (parse-uri #?(:clj (.getRawSchemeSpecificPart base-uri)
                      :cljs (subs uri (inc (count "datahike")))))
        backend-raw (keyword (.getScheme sub-uri))
        ;; Normalize :mem to :memory for backward compatibility
        backend (if (= backend-raw :mem) :memory backend-raw)
        [username password] (when-let [user-info (not-empty (.getUserInfo sub-uri))]
                              (str/split user-info #":" 2))
        credentials (when-not (and (nil? username) (nil? password))
                      {:username username
                       :password password})
        port (.getPort sub-uri)
        path (.getPath sub-uri)
        host #?(:clj (.getHost sub-uri) :cljs (not-empty (.getDomain sub-uri)))
        ;; Parse query parameters to extract id if present
        query-string #?(:clj (.getQuery sub-uri)
                        :cljs (when-let [^goog.Uri.QueryData qd (.getQueryData sub-uri)]
                                (when (.containsKey qd "id")
                                  (str "id=" (.get qd "id")))))
        parsed-id (when query-string
                    (when-let [[_ id-str] (re-find #"id=([0-9a-fA-F-]+)" query-string)]
                      #?(:clj (try (java.util.UUID/fromString id-str)
                                   (catch Exception _
                                     (throw (ex-info "Invalid UUID format in ?id= query parameter"
                                                     {:type ::invalid-uri}))))
                         :cljs (try (uuid id-str)
                                    (catch js/Error _
                                      (throw (ex-info "Invalid UUID format in ?id= query parameter"
                                                      {:type ::invalid-uri})))))))
        config (merge
                {:backend backend
                 :uri uri}
                credentials
                (when host
                  {:host host})
                (when-not (empty? path)
                  {:path path})
                (when (and (some? port) (<= 0 port))
                  {:port port})
                (when parsed-id
                  {:id parsed-id}))]
    (ks/wrap-credentials config)))

(defn validate-config-depr [config]
  (when-not (s/valid? :datahike/config-depr config)
    (throw (ex-info "Invalid datahike configuration." (ks/wrap-credentials config)))))
;; deprecation end
