(ns datahike.api.impl
  "API input and backwards compatibility. This namespace only ensures
  compatibility and does not implement underlying functionality."
  (:refer-clojure :exclude [filter])
  (:require [datahike.connector :as dc]
            [datahike.config :as config]
            [datahike.writer :as dw]
            [datahike.writing :as writing]
            [datahike.constants :as const]
            [datahike.core :as dcore]
            [datahike.pull-api :as dp]
            [datahike.query :as dq]
            [datahike.tools :as dt]
            [datahike.db :as db #?@(:cljs [:refer [DB HistoricalDB AsOfDB SinceDB FilteredDB]])]
            [datahike.db.interface :as dbi]
            [datahike.db.transaction :as dbt]
            [datahike.db.utils :as dbu]
            [datahike.impl.entity :as de]
            [datahike.versioning :as dv]
            [datahike.bitemporal.predicate :as bp.pred]
            #?(:clj [clojure.core.async :as async])
            [replikativ.logging :as log]
            #?(:cljs [clojure.core.async :as async :refer [<! >! chan put! close! go]]))
  #?(:cljs (:require-macros [superv.async :refer [go-try- <?-]]))
  #?(:clj
     (:import [datahike.db DB HistoricalDB AsOfDB SinceDB FilteredDB]
              [datahike.impl.entity Entity])))

(defn transact! [connection arg-map]
  (let [arg (cond
              (map? arg-map)      (if (contains? arg-map :tx-data)
                                    arg-map
                                    (log/raise "Bad argument to transact, map missing key :tx-data."
                                               {:error         :transact/syntax
                                                :argument-keys (keys arg-map)}))
              (or (vector? arg-map)
                  (seq? arg-map)) {:tx-data arg-map}
              :else               (log/raise "Bad argument to transact, expected map, vector or sequence."
                                             {:error         :transact/syntax
                                              :argument-type (type arg-map)}))]
    (dbt/validate-tx-options! (:tx-options arg))
    (dw/transact! connection arg)))

(defn transact [connection arg-map]
  #?(:clj
     @(transact! connection arg-map)
     :cljs (throw (ex-info "Synchronous transact not supported in ClojureScript, use transact! instead."
                           {:error :transact/sync-not-supported}))))

#?(:clj
   (defn- dispatch-avet! [connection op args]
     (let [database @(:wrapped-atom connection)
           writer (:writer database)
           _ (when-not (and (instance? datahike.writer.LocalWriter writer)
                            (= :self (get-in database [:config :writer :backend] :self)))
               (throw (ex-info "Background AVET operations require a local JVM writer."
                               {:type :avet-build-unsupported-writer})))
           result (dt/throwable-promise)
           channel (dw/dispatch! writer {:op op :args args})]
       (async/take!
        channel
        (fn [report]
          (deliver result (or report (ex-info "AVET writer closed without a report."
                                              {:type :avet-writer-closed})))
          (when (map? report)
            (doseq [[listener-id callback] (some-> (:listeners (meta connection)) deref)]
              (try (callback report)
                   (catch Throwable e
                     (log/warn :datahike/avet-listener-failed
                               {:listener listener-id :message (ex-message e)})))))))
       result)))

(defn begin-avet-build! [connection patch]
  #?(:clj (dispatch-avet! connection 'begin-avet-build! [patch])
     :cljs (throw (ex-info "Background AVET builds require a local JVM writer."
                           {:type :avet-build-unsupported-platform}))))

(defn cancel-avet-build! [connection generation]
  #?(:clj (dispatch-avet! connection 'cancel-avet-build! [generation])
     :cljs (throw (ex-info "Background AVET builds require a local JVM writer."
                           {:type :avet-build-unsupported-platform}))))

(defn avet-build-status [database]
  (if-let [build (:avet-build database)]
    (select-keys build [:id :status :patch])
    (:avet-build-result database)))

;; necessary to support initial-tx shorthand, which really should have been avoided
(defn- with-initial-tx
  "Finish a creation `created` (the writer's result) by running the config's
   `:initial-tx`."
  [created]
  #?(:clj
     (let [config @created]
       (when-let [txs (:initial-tx config)]
         (let [conn (dc/connect config)]
           (transact conn txs)
           (dc/release conn)))
       config)
     :cljs
     (go-try-
      (let [config (dt/delivered! (<?- created) {:op :create-database})]
        (when-let [txs (:initial-tx config)]
          (let [conn (dt/delivered! (<?- (dc/connect config {:sync? false})) {:op :connect})]
            ;; Creation and initialization are separate commits. Report a
            ;; failed initial transaction without deleting a published head.
            (try
              (dt/delivered! (<?- (transact! conn txs)) {:op :initial-tx})
              (finally (dc/release conn)))))
        config))))

(defn create-database [& args]
  (with-initial-tx (apply dw/create-database args)))

(defn ^:no-doc create-database-requiring
  "EXPERIMENTAL, internal. `create-database` for a local database whose store
   header requires the application capabilities `caps` (namespaced keywords
   outside the `datahike` namespaces, e.g. `#{:pg-datahike/constraints}`), so
   that processes that do not understand them refuse to open, write or collect
   it. Every capability must have been declared understood in this process
   (`datahike.store-header/declare-understood!`). Runs `:initial-tx` and
   returns what `create-database` returns."
  [config caps]
  (with-initial-tx (dw/create-database-requiring config caps)))

(defn delete-database [& args]
  #?(:clj @(apply dw/delete-database args)
     :cljs (apply dw/delete-database args)))

(defn database-exists? [config]
  #?(:clj  @(writing/database-exists? config)
     :cljs (writing/database-exists? config)))

;; Dispatch on the ARG SHAPE (map vs index+components), not the concrete map
;; class: a small map literal is PersistentArrayMap on the JVM but can be
;; PersistentHashMap on cljs, so the old `(type arg-map)`-keyed dispatch silently
;; missed the arg-map form there. `map?` is value-level and cross-platform.
(defmulti datoms
  (fn
    ([_db arg-map] (if (map? arg-map) ::arg-map ::index))
    ([_db _index & _components] ::index)))

(defmethod datoms ::arg-map
  [db {:keys [index components]}]
  (dbi/datoms db index components))

(defmethod datoms ::index
  [db index & components]
  (if (nil? components)
    (dbi/datoms db index [])
    (dbi/datoms db index components)))

(defmulti seek-datoms
  (fn
    ([_db arg-map] (if (map? arg-map) ::arg-map ::index))
    ([_db _index & _components] ::index)))

(defmethod seek-datoms ::arg-map
  [db {:keys [index components]}]
  (dbi/seek-datoms db index components))

(defmulti rseek-datoms
  (fn
    ([_db arg-map] (if (map? arg-map) ::arg-map ::index))
    ([_db _index & _components] ::index)))

(defmethod rseek-datoms ::arg-map
  [db {:keys [index components]}]
  (dbi/rseek-datoms db index components))

(defmethod rseek-datoms ::index
  [db index & components]
  (if (nil? components)
    (dbi/rseek-datoms db index [])
    (dbi/rseek-datoms db index components)))

(defmethod seek-datoms ::index
  [db index & components]
  (if (nil? components)
    (dbi/seek-datoms db index [])
    (dbi/seek-datoms db index components)))

(defn with
  ([db arg-map]
   (if (and (map? arg-map) (contains? arg-map :tx-data))
     (with db (:tx-data arg-map) (:tx-meta arg-map) (:tx-options arg-map))
     (with db arg-map nil nil)))
  ([db tx-data tx-meta]
   (with db tx-data tx-meta nil))
  ([db tx-data tx-meta tx-options]
   (if (dcore/is-filtered db)
     (log/raise "Filtered DB cannot be modified" {:error :transaction/filtered})
     ;; Operation provenance is carried only as far as writer-side transaction
     ;; predicates. Pure `with` has no writer boundary to perform that cleanup,
     ;; so keep its public report Datomic-shaped here.
     (-> (dbt/transact-tx-data (db/map->TxReport
                                {:db-before db
                                 :db-after  db
                                 :tx-data   []
                                 :tempids   {}
                                 :tx-meta   tx-meta}) tx-data tx-options)
         (dissoc :datahike/tx-ops)
         (update :db-after db/new-snapshot)))))

(defn db-with [db tx-data]
  (:db-after (with db tx-data)))

(defn db [conn]
  @conn)

(defn since [db time-point]
  (if (dbi/-temporal-index? db)
    (SinceDB. db time-point (volatile! nil))
    (log/raise "since is only allowed on temporal indexed databases." {:config (dbi/-config db)})))

(defn- point-filter? [db]
  ;; valid-all clears optimization markers, but retains the predicate.
  (cond
    (or (::dbi/point-filter (meta db)) (some? (:datahike/valid-at (meta db)))) true
    (instance? FilteredDB db) (recur (.-unfiltered-db ^FilteredDB db))
    (or (instance? HistoricalDB db) (instance? SinceDB db) (instance? AsOfDB db))
    (recur (dbi/-origin db))))

(defn as-of
  "Snapshot `db` at tx-time `time-point` (a `java.util.Date` or
   tx-id long). Returns an `AsOfDB` wrapper whose reads filter to
   datoms asserted by txes ≤ `time-point`. Composes with
   `d/history` and `d/valid-at`.

   Composition with `d/valid-at`: wrap `d/as-of` FIRST, then
   `d/valid-at` outermost — e.g. `(d/valid-at (d/as-of db t) v)`.
   The supersession check inside `d/valid-at`'s predicate captures
   whatever db it was passed; if you wrap `d/as-of` outside, the
   captured db has no tx-time bound and the supersession scan reads
   future txes, producing incorrect results. This wrapper throws
   when invoked on a `d/valid-at`-wrapped db to surface the
   inversion at call-site rather than silently."
  [db time-point]
  (when (point-filter? db)
    (log/raise (str "Cannot wrap d/as-of around a db already filtered by "
                    "d/valid-at — the supersession check would not see the "
                    "tx-time bound. Compose as (d/valid-at (d/as-of db t) v) "
                    "instead.")
               {:error :temporal/wrap-order
                :inner-marker :datahike/valid-at
                :outer-wrapper 'as-of}))
  (if (dbi/-temporal-index? db)
    (if (int? time-point)
      (if (<= const/tx0 time-point)
        (AsOfDB. db time-point (volatile! nil))
        (log/raise (str "Invalid transaction ID. Must be bigger than " const/tx0 ".")
                   {:time-point time-point}))
      (AsOfDB. db time-point (volatile! nil)))
    (log/raise "as-of is only allowed on temporal indexed databases." {:config (dbi/-config db)})))

(defn history [db]
  (cond
    ;; History of a history is just the history — return as-is rather than
    ;; double-wrapping. Besides being the correct idempotent semantics, the
    ;; redundant HistoricalDB-around-HistoricalDB pushes queries onto the
    ;; legacy lookup path on cljs (the fused temporal path needs the origin's
    ;; :eavt to be a real PersistentSortedSet, which a nested wrapper isn't).
    (instance? HistoricalDB db) db
    (dbi/-temporal-index? db) (HistoricalDB. db (volatile! nil))
    :else (log/raise "history is only allowed on temporal indexed databases." {:config (dbi/-config db)})))

(defn valid-at
  "Snapshot `db` at valid-time `time-point` with **supersession**
   semantics: among historical events about the same `(e, a, v)`, the
   tx with the greatest tx-id whose vt-window covers `time-point`
   wins. Earlier assertions whose vt-window also covers
   `time-point` are filtered out as superseded.

   This implements bitemporal supersession at the read layer: a
   back-correction that asserts a new value with an overlapping
   vt-window supersedes the prior claim at every vt-point ≥ the
   correction's vt-from, without rewriting history. Composes with
   `d/history` (recommended — exposes the events the supersession
   algorithm needs) and `d/as-of` (bounds the supersession horizon
   to a given tx-time).

   **Composition order matters.** Wrap `d/as-of` first, then
   `d/valid-at` outermost: `(d/valid-at (d/as-of db t) v)`. The
   supersession check captures whatever db it was passed; wrapping
   `d/as-of` *outside* leaves the inner predicate with an unbounded
   db and the supersession scan reads future txes. `d/as-of` will
   throw if invoked on a vt-marked db to catch this mistake at
   call-site.

   The result is a `FilteredDB` whose predicate enforces supersession
   per-datom on every read path (`d/q`, `d/datoms`, `d/pull`,
   `d/entity`, `d/seek-datoms`, `d/index-range`).

   Returns the unwrapped db when `time-point` is `nil`, after
   clearing any `:datahike/valid-at` meta marker. Carries
   `:datahike/valid-at <time-point>` on meta so vt-aware secondary
   indices (`IValidTimeAware`) can push the filter into a native
   `-search-at-vt` — those secondaries (e.g. stratum vt-mode) are
   the fast path; this FilteredDB predicate is the
   semantically-correct fallback.

   Non-vt-aware data (txes without `:db.valid/from`) is treated as
   having an open-ended `[-∞, ∞)` window — it remains visible at
   every valid-time. Mixing vt-aware and non-vt-aware data therefore
   degrades gracefully (the non-vt facts pass through).

   Performance note: the supersession check costs one EAVT scan per
   unique `(e, a, v)` triple in the result set, cached for the
   lifetime of the wrapper. For high-throughput vt queries, route
   through a vt-aware secondary index."
  [db time-point]
  (if (nil? time-point)
    (cond-> (vary-meta db dissoc :datahike/valid-at)
      (dcore/is-filtered db)
      (vary-meta assoc :datahike/secondary-filter-provenance :opaque))
    (let [composed? (dcore/is-filtered db)]
      (-> (dcore/filter db (bp.pred/mk-vt-pred time-point))
          (vary-meta assoc
                     ::dbi/point-filter true
                     :datahike/valid-at time-point
                     :datahike/secondary-filter-provenance
                     (if composed? :composed :valid-only))))))

(defn valid-between
  "Filter `db` to datoms whose asserting tx's vt-window *overlaps*
   `[from, to)`. SQL:2011 `FOR VALID_TIME BETWEEN from AND to`
   maps to this. Both endpoints are `java.util.Date`s.

   Carries `:datahike/valid-between [from to]` on the returned db
   for vt-aware secondary-index pushdown.

   Passing `nil` for either endpoint clears the marker only and
   does not narrow the FilteredDB predicate — to truly drop the
   filter start from the unwrapped db."
  [db from to]
  (if (or (nil? from) (nil? to))
    (cond-> (vary-meta db dissoc :datahike/valid-between)
      (dcore/is-filtered db)
      (vary-meta assoc :datahike/secondary-filter-provenance :opaque))
    (let [composed? (dcore/is-filtered db)]
      (-> (dcore/filter db (bp.pred/mk-vt-overlap-pred from to))
          (vary-meta assoc
                     :datahike/valid-between [from to]
                     :datahike/secondary-filter-provenance
                     (if composed? :composed :valid-only))))))

(defn valid-during
  "Filter `db` to datoms whose asserting tx's vt-window is *fully
   contained* in `[from, to)`. Stricter than `valid-between`:
   tx-windows that merely overlap the query window but extend past
   either endpoint are excluded. Useful for 'find all corrections
   whose effective period was wholly within Q2 2024' style queries.

   Carries `:datahike/valid-during [from to]` on the returned db."
  [db from to]
  (if (or (nil? from) (nil? to))
    (cond-> (vary-meta db dissoc :datahike/valid-during)
      (dcore/is-filtered db)
      (vary-meta assoc :datahike/secondary-filter-provenance :opaque))
    (let [composed? (dcore/is-filtered db)]
      (-> (dcore/filter db (bp.pred/mk-vt-during-pred from to))
          (vary-meta assoc
                     :datahike/valid-during [from to]
                     :datahike/secondary-filter-provenance
                     (if composed? :composed :valid-only))))))

(defn valid-all
  "Clear any active valid-time marker so the db sees its full
   vt-history. Equivalent to passing `nil` to `valid-at` /
   `valid-between` / `valid-during`: it strips the meta markers so
   vt-aware secondary indices stop routing, but does not unwrap a
   FilteredDB if one is already in place. Idempotent."
  [db]
  (cond-> (vary-meta db dissoc
                     :datahike/valid-at
                     :datahike/valid-between
                     :datahike/valid-during)
    (dcore/is-filtered db)
    (vary-meta assoc :datahike/secondary-filter-provenance :opaque)))

;; Names are those of the newest transaction, in a view of an earlier one too:
;; that is how queries and index lookups on the view read them.
(defn entid [db eid]
  (cond
    (number? eid) eid
    (and (keyword? eid) (not (instance? DB db))) (or (dbi/-ref-for db eid) (dbu/entid db eid))
    :else (dbu/entid db eid)))

(defn ident [db eid]
  (if (keyword? eid)
    eid
    (when-some [e (entid db eid)]
      (or (dbi/-ident-for db e)
          (:v (first (dbi/datoms db :eavt [e :db/ident])))))))

(defn index-range [db {:keys [attrid start end]}]
  (dbi/index-range db attrid start end))

(defn schema [db]
  (reduce-kv
   (fn [m k v]
     (cond
       (and (keyword? k) (not (const/system-idents k))) (update m k #(merge % v))
       (number? k)                                (update m v #(merge % {:db/id k}))
       :else                                      m))
   {}
   (dbi/-schema db)))

(defn reverse-schema [db]
  (reduce-kv
   (fn [m k v]
     (let [attrs (into #{} (remove const/system-idents) v)]
       (if (empty? attrs)
         m
         (assoc m k attrs))))
   {}
   (dbi/-rschema db)))

;; ---------------------------------------------------------------------------
;; Versioning Operations

(defn branches [conn]
  #?(:clj  (dv/branches conn {:sync? true})
     :cljs (dv/branches conn {:sync? false})))

(defn branch! [conn from new-branch]
  #?(:clj  (dv/branch! conn from new-branch {:sync? true})
     :cljs (dv/branch! conn from new-branch {:sync? false})))

(defn delete-branch! [conn branch]
  #?(:clj  (dv/delete-branch! conn branch {:sync? true})
     :cljs (dv/delete-branch! conn branch {:sync? false})))

(defn force-branch! [db branch parents]
  #?(:clj  (dv/force-branch! db branch parents {:sync? true})
     :cljs (dv/force-branch! db branch parents {:sync? false})))

(defn merge-db
  ([conn parents tx-data]
   (merge-db conn parents tx-data nil))
  ([conn parents tx-data tx-meta]
   #?(:clj  (dv/merge! conn parents tx-data tx-meta)
      :cljs (throw (ex-info "Synchronous merge not supported in ClojureScript, use merge-db! instead."
                            {:error :merge/sync-not-supported})))))

(defn merge-db!
  ([conn parents tx-data]
   (merge-db! conn parents tx-data nil))
  ([conn parents tx-data tx-meta]
   (dv/merge-async! conn parents tx-data tx-meta)))

(defn fast-forward! [conn target]
  (dv/fast-forward! conn target))

(defn compare-and-fast-forward! [conn expected-head target]
  (dv/compare-and-fast-forward! conn expected-head target))

(defn commit-id [db]
  (dv/commit-id db))

(defn parent-commit-ids [db]
  (dv/parent-commit-ids db))

(defn commit-as-db [conn-or-store cid]
  #?(:clj  (dv/commit-as-db conn-or-store cid {:sync? true})
     :cljs (dv/commit-as-db conn-or-store cid {:sync? false})))

(defn branch-as-db [conn-or-store branch]
  #?(:clj  (dv/branch-as-db conn-or-store branch {:sync? true})
     :cljs (dv/branch-as-db conn-or-store branch {:sync? false})))
