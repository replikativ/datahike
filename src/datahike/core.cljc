(ns ^:no-doc datahike.core
  (:refer-clojure :exclude [filter])
  (:require
   [datahike.constants :as dc]
   #?(:clj [datahike.backfill.admission :as admission])
   [datahike.datom :as dd]
   [datahike.db :as db #?@(:cljs [:refer [FilteredDB]])]
   [datahike.db.interface :as dbi]
   [datahike.db.transaction :as dbt]
   [datahike.db.utils :as dbu]
   [datahike.index.secondary :as sec]
   [datahike.impl.entity :as de]
   [datahike.pull-api :as dp]
   [datahike.query :as dq])
  #?(:clj
     (:import
      [datahike.db FilteredDB]
      [datahike.impl.entity Entity]
      [java.util UUID]
      (clojure.lang IDeref IBlockingDeref IAtom IPending))))

(def ^:const ^:no-doc tx0 dc/tx0)

; Entities

(def ^{:arglists '([db eid])}

  entity de/entity)

(def ^{:arglists '([db eid])
       :doc      "Given lookup ref `[unique-attr value]`, returns numeric entity id.

             If entity does not exist, returns `nil`.

             For numeric `eid` returns `eid` itself (does not check for entity existence in that case)."}
  entid dbu/entid)

(defn entity-db
  "Returns a db that entity was created from."
  [^Entity entity]
  {:pre [(de/entity? entity)]}
  (.-db entity))

(def ^{:arglists '([e])
       :doc      "Forces all entity attributes to be eagerly fetched and cached. Only usable for debug output.

             Usage:

             ```
             (entity db 1) ; => {:db/id 1}
             (touch (entity db 1)) ; => {:db/id 1, :dislikes [:pie], :likes [:pizza]}
             ```"}
  touch de/touch)

; Pull

(def ^{:arglists '([db selector eid])}
  pull dp/pull)

(def ^{:arglists '([db selector eids])}
  pull-many dp/pull-many)

; Query

(def ^{:arglists '([query & inputs])}
  q dq/q)

; Creating DB

(def ^{:arglists '([] [schema] [schema config])
       :doc      "Creates an empty database with an optional schema and configuration.

             Usage:
             ```
             (empty-db) ; => #datahike/DB {:schema {}, :datoms []}

             (empty-db {:likes {:db/cardinality :db.cardinality/many}})
             ; => #datahike/DB {:schema {:likes {:db/cardinality :db.cardinality/many}}
             ;                    :datoms []}

             (empty-db {} {:keep-history? false :index datahike.index.hitchhiker-tree :schema-flexibility :write})
             ```"}
  empty-db db/empty-db)

(def ^{:arglists '([x])
       :doc      "Returns `true` if the given value is an immutable database, `false` otherwise."}
  db? dbu/db?)

(def ^{:arglists '([e a v] [e a v tx] [e a v tx added])
       :doc      "Low-level fn to create raw datoms.

             Optionally with transaction id (number) and `added` flag (`true` for addition, `false` for retraction).

             See also [[init-db]]."}
  datom dd/datom)

(def ^{:arglists '([x])
       :doc      "Returns `true` if the given value is a datom, `false` otherwise."}
  datom? dd/datom?)

(def ^{:arglists '([datoms] [datoms schema] [datoms schema config])
       :doc      "Low-level fn for creating database quickly from a trusted sequence of datoms.

             Does no validation on inputs, so `datoms` must be well-formed and match schema.

             Used internally in db (de)serialization. See also [[datom]]."}
  init-db db/init-db)

; Filtered db

(defn is-filtered
  "Returns `true` if this database was filtered using [[filter]], `false` otherwise."
  [x]
  (instance? FilteredDB x))

(defn filter
  [db pred]
  {:pre [(dbu/db? db)]}
  (let [^FilteredDB fdb (when (is-filtered db) db)
        orig-db (if fdb (.-unfiltered-db fdb) db)
        orig-pred (when fdb (.-pred fdb))
        combined (if orig-pred
                   #(and (orig-pred %) (pred orig-db %))
                   #(pred orig-db %))
        ;; Capture the same source and short-circuit order in both modes.
        ;; View metadata can be cleared without removing the predicate.
        #?@(:cljs [combined (dbi/with-async-filter combined orig-pred pred orig-db)])]
    (cond-> (vary-meta (FilteredDB. orig-db combined (volatile! nil))
                       assoc :datahike/secondary-filter-provenance :opaque)
      (::dbi/point-filter (meta db)) (vary-meta assoc ::dbi/point-filter true))))

; Changing DB

(defn- with* [db tx-data tx-meta tx-options prepared]
  {:pre [(dbu/db? db)]}
  (if (is-filtered db)
    (throw (ex-info "Filtered DB cannot be modified" {:error :transaction/filtered}))
    (let [tracker (atom [])
          report (binding [sec/*secondary-transient-tracker* tracker]
                   (try
                     (dbt/transact-tx-data-internal
                      (db/map->TxReport
                       {:db-before db
                        :db-after  db
                        :tx-data   []
                        :tempids   {}
                        :tx-meta   tx-meta})
                      tx-data tx-options prepared)
                     (catch #?(:clj Throwable :cljs js/Error) failure
                       (sec/abort-tracked-secondary-transients!)
                       (throw failure))))
          report (update report :db-after db/new-snapshot)
           ;; Propagate query result cache with selective invalidation
          _ (dq/propagate-query-cache db (:db-after report) report)]
      report)))

(defn with
  "Same as [[transact!]], but applies to an immutable database value. Returns transaction report (see [[transact!]])."
  ([db tx-data] (with db tx-data nil nil))
  ([db tx-data tx-meta] (with db tx-data tx-meta nil))
  ([db tx-data tx-meta tx-options]
   (with* db tx-data tx-meta tx-options nil)))

#?(:clj
   (defn ^:no-doc with-prepared-avet
     "Internal coordinator seam. Never accepts public options or user tx data."
     [db certificate]
     (with* db (admission/transaction-data certificate) nil nil certificate)))

(defn load-entities-with
  ([db entities tx-meta] (load-entities-with db entities tx-meta nil))
  ([db entities tx-meta migration]
   (let [tracker (atom [])]
     (binding [sec/*secondary-transient-tracker* tracker]
       (try
         (-> (dbt/transact-entities-directly
              (db/map->TxReport {:db-before db
                                 :db-after  db
                                 :tx-data   []
                                 :tempids   {}
                                 :tx-meta   tx-meta
                                 ;; The import id mapping, threaded by the CALLER.
                                 :migration migration})
              entities)
             (update :db-after db/new-snapshot))
         (catch #?(:clj Throwable :cljs js/Error) failure
           (sec/abort-tracked-secondary-transients!)
           (throw failure)))))))

(defn db-with
  "Applies transaction to an immutable db value, returning new immutable db value. Same as `(:db-after (with db tx-data))`."
  [db tx-data]
  {:pre [(dbu/db? db)]}
  (:db-after (with db tx-data)))

; Index lookups

(defn datoms
  ([db index] {:pre [(dbu/db? db)]} (dbi/datoms db index []))
  ([db index c1] {:pre [(dbu/db? db)]} (dbi/datoms db index [c1]))
  ([db index c1 c2] {:pre [(dbu/db? db)]} (dbi/datoms db index [c1 c2]))
  ([db index c1 c2 c3] {:pre [(dbu/db? db)]} (dbi/datoms db index [c1 c2 c3]))
  ([db index c1 c2 c3 c4] {:pre [(dbu/db? db)]} (dbi/datoms db index [c1 c2 c3 c4])))

(defn seek-datoms
  ([db index] {:pre [(dbu/db? db)]} (dbi/seek-datoms db index []))
  ([db index c1] {:pre [(dbu/db? db)]} (dbi/seek-datoms db index [c1]))
  ([db index c1 c2] {:pre [(dbu/db? db)]} (dbi/seek-datoms db index [c1 c2]))
  ([db index c1 c2 c3] {:pre [(dbu/db? db)]} (dbi/seek-datoms db index [c1 c2 c3]))
  ([db index c1 c2 c3 c4] {:pre [(dbu/db? db)]} (dbi/seek-datoms db index [c1 c2 c3 c4])))

(defn rseek-datoms
  "Same as [[seek-datoms]], but goes backwards until the beginning of the index."
  ([db index] {:pre [(dbu/db? db)]} (dbi/rseek-datoms db index []))
  ([db index c1] {:pre [(dbu/db? db)]} (dbi/rseek-datoms db index [c1]))
  ([db index c1 c2] {:pre [(dbu/db? db)]} (dbi/rseek-datoms db index [c1 c2]))
  ([db index c1 c2 c3] {:pre [(dbu/db? db)]} (dbi/rseek-datoms db index [c1 c2 c3]))
  ([db index c1 c2 c3 c4] {:pre [(dbu/db? db)]} (dbi/rseek-datoms db index [c1 c2 c3 c4])))

(defn index-range
  [db attr start end]
  {:pre [(dbu/db? db)]}
  (dbi/index-range db attr start end))

;; Conn

(defn conn?
  "Returns `true` if this is a connection to a DataScript db, `false` otherwise."
  [conn]
  (and #?(:clj  (instance? IDeref conn)
          :cljs (satisfies? cljs.core/IDeref conn))
       (dbu/db? @conn)))

(defn- atom? [a]
  #?(:cljs (instance? Atom a)
     :clj  (instance? IAtom a)))

(defn listen!
  "Listen for changes on the given connection. Whenever a transaction is applied to the database via [[transact!]], the callback is called
   with the transaction report. `key` is any opaque unique value.

   Idempotent. Calling [[listen!]] with the same twice will override old callback with the new value.

   Returns the key under which this listener is registered. See also [[unlisten!]]."
  ([conn callback] (listen! conn (rand) callback))
  ([conn key callback]
   {:pre [(conn? conn) (atom? (:listeners (meta conn)))]}
   (swap! (:listeners (meta conn)) assoc key callback)
   key))

(defn unlisten!
  "Removes registered listener from connection. See also [[listen!]]."
  [conn key]
  {:pre [(conn? conn)
         (atom? (:listeners (meta conn)))]}
  (swap! (:listeners (meta conn)) dissoc key))

(defn listen-commits!
  "Listen for durable branch-head commits made by this connection's local writer.

   Unlike [[listen!]], which is called once for every transaction report, this
   callback is called exactly once for each successful writer batch after its
   immutable commit and mutable branch head are durable. The event contains:

     :type              :datahike/commit
     :store-id          canonical Konserve store identity
     :branch            committed branch keyword
     :commit-id         immutable Datahike commit identifier
     :parent-commit-ids set of parent commit identifiers
     :max-tx            maximum transaction in the committed snapshot
     :tx-count          transactions grouped into this durable commit
     :db-before         database before the batch's first transaction
     :db-after          exact durable database snapshot that was committed
     :tx-reports        ordered finalized transaction reports in the batch

   A fast-forward moves the head to an existing commit without a transaction.
   Its event has `:fast-forward? true`, `:tx-count` 0 and no `:tx-reports`; a
   listener that maintains something derived from the data must compare
   `:db-before` with `:db-after`.

   Every report in `:tx-reports` has the same durable `:db-after` and commit ID
   delivered to its transaction caller, while retaining its own `:db-before`,
   `:tx-data`, `:tx-meta`, and `:tempids`. The vector preserves transaction
   boundaries; callers may flatten its `:tx-data` as an ordered change sequence,
   but that is not necessarily a minimal net delta.

   Notifications are local and post-commit: another process writing a shared
   store does not notify this connection, and callback failure cannot undo the
   commit. Callbacks execute on the writer's commit loop, so they must return
   promptly and use only asynchronous writer operations.

   `key` is any opaque unique value. Registering the same key again replaces its
   callback. Returns the key; see [[unlisten-commits!]]."
  ([conn callback] (listen-commits! conn (rand) callback))
  ([conn key callback]
   {:pre [(conn? conn) (atom? (:commit-listeners (meta conn)))]}
   (swap! (:commit-listeners (meta conn)) assoc key callback)
   key))

(defn unlisten-commits!
  "Remove a durable commit listener registered by [[listen-commits!]]."
  [conn key]
  {:pre [(conn? conn)
         (atom? (:commit-listeners (meta conn)))]}
  (swap! (:commit-listeners (meta conn)) dissoc key))

;; Datomic compatibility layer

(def ^:private last-tempid (atom -1000000))

(defn tempid
  "Allocates and returns a unique temporary id (a negative integer). Ignores `part`. Returns `x` if it is specified.

   Exists for Datomic API compatibility. Prefer using negative integers directly if possible."
  ([part]
   (if (= part :db.part/tx)
     :db/current-tx
     (swap! last-tempid dec)))
  ([part x]
   (if (= part :db.part/tx)
     :db/current-tx
     x)))

(defn resolve-tempid
  "Does a lookup in tempids map, returning an entity id that tempid was resolved to.
   
   Exists for Datomic API compatibility. Prefer using map lookup directly if possible."
  [_db tempids tempid]
  (get tempids tempid))

(defn db
  "Returns the underlying immutable database value from a connection.
   
   Exists for Datomic API compatibility. Prefer using `@conn` directly if possible."
  [conn]
  {:pre [(conn? conn)]}
  @conn)

(defn- rand-bits [pow]
  (rand-int (bit-shift-left 1 pow)))

#?(:cljs
   (defn- to-hex-string [n l]
     (let [s (.toString n 16)
           c (count s)]
       (cond
         (> c l) (subs s 0 l)
         (< c l) (str (apply str (repeat (- l c) "0")) s)
         :else s))))

(defn squuid
  "Generates a UUID that grow with time. Such UUIDs will always go to the end  of the index and that will minimize insertions in the middle.
  
   Consist of 64 bits of current UNIX timestamp (in seconds) and 64 random bits (2^64 different unique values per second)."
  ([]
   (squuid #?(:clj  (System/currentTimeMillis)
              :cljs (.getTime (js/Date.)))))
  ([msec]
   #?(:clj
      (let [uuid (UUID/randomUUID)
            time (int (/ msec 1000))
            high (.getMostSignificantBits uuid)
            low (.getLeastSignificantBits uuid)
            new-high (bit-or (bit-and high 0x00000000FFFFFFFF)
                             (bit-shift-left time 32))]
        (UUID. new-high low))
      :cljs
      (uuid
       (str
        (-> (int (/ msec 1000))
            (to-hex-string 8))
        "-" (-> (rand-bits 16) (to-hex-string 4))
        "-" (-> (rand-bits 16) (bit-and 0x0FFF) (bit-or 0x4000) (to-hex-string 4))
        "-" (-> (rand-bits 16) (bit-and 0x3FFF) (bit-or 0x8000) (to-hex-string 4))
        "-" (-> (rand-bits 16) (to-hex-string 4))
        (-> (rand-bits 16) (to-hex-string 4))
        (-> (rand-bits 16) (to-hex-string 4)))))))

(defn squuid-time-millis
  "Returns time that was used in [[squuid]] call, in milliseconds, rounded to the closest second."
  [uuid]
  #?(:clj  (-> (.getMostSignificantBits ^UUID uuid)
               (bit-shift-right 32)
               (* 1000))
     :cljs (-> (subs (str uuid) 0 8)
               (js/parseInt 16)
               (* 1000))))
