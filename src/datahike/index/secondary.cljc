(ns datahike.index.secondary
  "Pluggable secondary index protocol and registry.
   Secondary indices are declared through schema and maintained in-transaction.
   Anyone can register their own index type — the planner treats all uniformly."
  ;; protocol methods -as-transient / -persistent! shadow cljs.core's names
  #?(:cljs (:refer-clojure :exclude [-as-transient -persistent!]))
  (:require [replikativ.logging :as log]
            [hasch.core :as hasch]
            [datahike.value :as value]
            [datahike.datom :as dd #?@(:cljs [:refer [Datom]])]
            [datahike.db.interface :as dbi]
            [datahike.index.entity-set :as es])
  #?(:clj (:import [datahike.datom Datom])))

;; ---------------------------------------------------------------------------
;; The primary/secondary contract for `:db.secondary/only`

(defn secondary-only-hash
  "Content hash (string) of `v` — the value the PRIMARY indexes hold for a
   `:db.secondary/only` attribute, while the real value goes only to the
   secondary index.

   Here rather than in `datahike.db.transaction` because it is the term of a
   contract between the two sides, and three parties need it: the transactor
   (to project a datom on the way in), the retract handler (to find the stored
   datom), and export (to check that what a secondary index handed back is the
   value this datom actually names). Spelled in one place so those three cannot
   disagree about what the primary holds. Equal for values that are the same
   (`datahike.value`), so these dedup, and a retraction re-hashes to the datom it
   retracts. An attribute that is written again in another form, as 1.0 over 1,
   keeps the first one."
  [v]
  (str (hasch/uuid (value/hash-form v))))

;; A primary datom holds its attribute's id. An index is declared over names and
;; stores what it holds under names, so that is what it is given. A name cannot
;; change while an index is declared over it.
(defn named-datom
  "`d` with the name of its attribute, as `-transact` gets it."
  [^Datom d ident]
  (dd/datom (.-e d) ident (.-v d) (dd/datom-tx d) (dd/datom-added d)))

;; ---------------------------------------------------------------------------
;; Protocol

(defprotocol ISecondaryIndex
  (-search [this query-spec entity-filter]
    "Execute search, optionally filtered by an entity ID set.
     query-spec is index-type-specific (e.g., text query, vector, predicate).
     entity-filter is nil or a RoaringBitmap of entity IDs to intersect with.
     Returns an EntityBitSet (IDs only) or ColumnSlice (IDs + values).")

  (-estimate [this query-spec]
    "Estimate result cardinality for the given query-spec.
     Used by the planner for cost-based optimization.
     Returns a long (estimated number of matching entities).")

  (-can-order? [this attr direction]
    "Can this index produce results already sorted by attr in direction?
     direction is :asc or :desc.")

  (-slice-ordered [this query-spec entity-filter attr direction limit]
    "Like -search but guarantees results ordered by attr in direction.
     For sort pushdown. limit may be nil (unlimited) or a positive long.")

  (-indexed-attrs [this]
    "Returns the set of attributes covered by this index.")

  (-transact [this tx-report]
    "Update index with transaction data. Called in-transaction (synchronous).
     `tx-report` carries at minimum `:datom`, whose `:a` is the NAME of the
     attribute (a keyword) and not its id, and `:added?`. Since
     bitemporal-v1 it also carries `:tx-meta` — a map of the current
     transaction's meta-attrs (`:db/txInstant`, `:db.valid/from`,
     `:db.valid/to`) when present. Adapters that don't need vt simply
     ignore the key; adapters that DO want vt-pushdown read it here and
     persist alongside their content keys.
     Returns updated index instance (must be persistent/immutable)."))

(defprotocol ISecondaryCandidateScan
  "Optional, paged candidate API for secondary indexes.

   `ISecondaryIndex` deliberately remains unchanged: existing adapters keep
   working and query paths may adopt this richer API incrementally.  This
   protocol is for indexes which can expose enough information for Datahike to
   decide whether a primary-index recheck is required and whether exhausting
   the scan is guaranteed to find every match.

   The result of `-candidate-page` is validated by `candidate-page` and has:

     :candidates    vector of candidate maps
     :precision     :exact or :recheck
     :recall        :complete or :approximate
     :ordering      :exact, :approximate, or :none
     :exhausted?    boolean
     :continuation  opaque token when more pages remain, nil when exhausted
     :stop-reason   nil while resumable; a standard reason when exhausted
     :stats         optional non-negative numeric scan counters

   A candidate map contains at least `:entity-id` and `:attribute`.  Those two
   fields identify the primary datoms that core must inspect for an exact
   recheck.  `:value-hash` may additionally identify one value of a
   cardinality-many or `:db.secondary/only` attribute.  Adapters may attach
   result columns such as `:score` or `:distance`.

   Precision and recall are independent.  For example, a text index may return
   a complete superset (`:recheck` + `:complete`), while ANN typically has
   approximate recall even if every returned distance is subsequently
   rechecked.  Ordering describes the advertised result order, relative to the
   order requested by `query-spec`; it does not describe match precision."
  (-candidate-page [this query-spec entity-filter page-request]
    "Return one candidate page. `page-request` contains a positive `:limit`
     and optionally the opaque `:continuation` returned by the previous page."))

(defprotocol ISecondaryCandidateScanLifecycle
  "Optional lifecycle hook for candidate continuations that pin resources."
  (-close-candidate-scan [this continuation]
    "Cancel an unfinished continuation. Must be idempotent."))

(defprotocol IValidTimeCandidateScan
  "Optional candidate API for indices that retain historical value versions."
  (-candidate-page-at-vt [this query-spec entity-filter page-request temporal-request]
    "Return one page from the candidate universe selected by temporal-request."))

(def ^:private candidate-precisions #{:exact :recheck})
(def ^:private candidate-recalls #{:complete :approximate})
(def ^:private candidate-orderings #{:exact :approximate :none})
(def ^:private candidate-stop-reasons
  #{:source-exhausted
    :fixed-candidate-set
    :frontier-empty
    :visited-budget
    :distance-computation-budget
    :memory-budget
    :timeout})

(defn candidate-scannable?
  "Whether `index` implements the optional paged candidate contract."
  [index]
  (satisfies? ISecondaryCandidateScan index))

(defn candidate-recheck-required?
  "Whether candidates must be checked against canonical primary datoms."
  [page]
  (= :recheck (:precision page)))

(defn candidate-recall-complete?
  "Whether exhausting the scan is guaranteed to enumerate every match."
  [page]
  (= :complete (:recall page)))

(defn candidate-order-exact?
  "Whether the page's advertised ordering is exact."
  [page]
  (= :exact (:ordering page)))

(defn- invalid-candidate-page!
  [message data]
  (throw (ex-info message (assoc data :type :invalid-secondary-candidate-page))))

(defn validate-candidate-page
  "Validate and normalize a page returned by `ISecondaryCandidateScan`.

   Returns the page with `:candidates` realized as a vector.  Throws a typed
   `ExceptionInfo` for malformed adapter output, so a bad index cannot silently
   turn into incomplete query results."
  [page]
  (when-not (map? page)
    (invalid-candidate-page! "A secondary candidate page must be a map."
                             {:page page}))
  (let [{:keys [candidates precision recall ordering exhausted? continuation
                stop-reason stats]}
        page]
    (when-not (sequential? candidates)
      (invalid-candidate-page! "Secondary candidate :candidates must be sequential."
                               {:page page}))
    (when-not (contains? candidate-precisions precision)
      (invalid-candidate-page! "Secondary candidate :precision must be :exact or :recheck."
                               {:page page :precision precision}))
    (when-not (contains? candidate-recalls recall)
      (invalid-candidate-page! "Secondary candidate :recall must be :complete or :approximate."
                               {:page page :recall recall}))
    (when-not (contains? candidate-orderings ordering)
      (invalid-candidate-page! "Secondary candidate :ordering must be :exact, :approximate, or :none."
                               {:page page :ordering ordering}))
    (when-not (boolean? exhausted?)
      (invalid-candidate-page! "Secondary candidate :exhausted? must be boolean."
                               {:page page :exhausted? exhausted?}))
    (when (and exhausted? (some? continuation))
      (invalid-candidate-page! "An exhausted candidate page cannot have a continuation."
                               {:page page}))
    (when (and (not exhausted?) (nil? continuation))
      (invalid-candidate-page! "A non-exhausted candidate page must have a continuation."
                               {:page page}))
    (when-not (if exhausted?
                (contains? candidate-stop-reasons stop-reason)
                (nil? stop-reason))
      (invalid-candidate-page!
       "An exhausted candidate page requires a standard :stop-reason; a resumable page must not have one."
       {:page page :stop-reason stop-reason}))
    (when (and (some? stats)
               (not (and (map? stats)
                         (every? (fn [[_ value]]
                                   (and (number? value) (not (neg? value))))
                                 stats))))
      (invalid-candidate-page!
       "Secondary candidate :stats must contain only non-negative numeric counters."
       {:page page :stats stats}))
    (doseq [candidate candidates]
      (when-not (and (map? candidate)
                     (integer? (:entity-id candidate))
                     (keyword? (:attribute candidate)))
        (invalid-candidate-page!
         "Each secondary candidate must identify an integer :entity-id and keyword :attribute."
         {:page page :candidate candidate})))
    (assoc page :candidates (vec candidates))))

(defn- candidate-identity
  [candidate]
  (cond-> [(:entity-id candidate) (:attribute candidate)]
    (contains? candidate :value-hash) (conj (:value-hash candidate))))

(defn- invalid-candidate-scan!
  [message data]
  (throw (ex-info message (assoc data :type :invalid-secondary-candidate-scan))))

(defn validate-candidate-scan
  "Validate pages collected from one candidate scan and return them normalized.

   This is also the reusable adapter conformance assertion: Scriptum, Proximum,
   and third-party indexes can collect a small fixture scan by feeding each
   page's `:continuation` into the next request, then pass the pages here.

   A scan has stable precision, recall, and ordering declarations; every page
   except the last has a distinct continuation; the last is exhausted; and a
   candidate identity does not repeat across pages.  Identity is
   `[entity-id attribute]`, extended by `value-hash` when supplied."
  [pages]
  (when-not (seq pages)
    (invalid-candidate-scan! "A secondary candidate scan must contain at least one page."
                             {:pages pages}))
  (let [pages (mapv validate-candidate-page pages)
        declaration (select-keys (first pages) [:precision :recall :ordering])
        declarations (mapv #(select-keys % [:precision :recall :ordering]) pages)
        preceding (pop pages)
        final-page (peek pages)
        continuations (mapv :continuation preceding)
        identities (mapv candidate-identity (mapcat :candidates pages))]
    (when-not (every? #(= declaration %) declarations)
      (invalid-candidate-scan!
       "Secondary candidate precision, recall, and ordering must remain stable across pages."
       {:pages pages :declarations declarations}))
    (when (some :exhausted? preceding)
      (invalid-candidate-scan! "Only the final secondary candidate page may be exhausted."
                               {:pages pages}))
    (when-not (:exhausted? final-page)
      (invalid-candidate-scan! "The final secondary candidate page must be exhausted."
                               {:pages pages}))
    (when-not (= (count continuations) (count (distinct continuations)))
      (invalid-candidate-scan! "Secondary candidate continuations must not repeat."
                               {:pages pages :continuations continuations}))
    (when-not (= (count identities) (count (distinct identities)))
      (invalid-candidate-scan! "Secondary candidate identities must not repeat within a scan."
                               {:pages pages :candidate-identities identities}))
    pages))

(defn- unsupported-temporal!
  [operation index temporal-request reason]
  (throw (ex-info
          "This secondary generation cannot preserve the database view's temporal semantics."
          {:type :secondary/temporal-view-unsupported
           :operation operation
           :index-type (some-> index type)
           :temporal-request temporal-request
           :reason reason})))

(def ^:private valid-time-markers
  [[:datahike/valid-at :at]
   [:datahike/valid-between :between]
   [:datahike/valid-during :during]])

(defn- valid-selector
  [db]
  (let [db-meta (meta db)
        selectors
        (keep (fn [[marker mode]]
                (when-let [value (get db-meta marker)]
                  (case mode
                    :at {:mode :at :at value}
                    :between {:mode :between
                              :from (nth value 0)
                              :to (nth value 1)}
                    :during {:mode :during
                             :from (nth value 0)
                             :to (nth value 1)})))
              valid-time-markers)]
    (when (> (count selectors) 1)
      (unsupported-temporal! :normalize nil
                             {:valid selectors}
                             :ambiguous-valid-time-selectors))
    (first selectors)))

(defn secondary-view
  "Return the committed secondary generations and normalized database-view
   semantics for `db`. Database views implement this through the leaf
   `db.interface/ISecondaryView` protocol, avoiding unsafe map lookup on a
   FilteredDB and accidental loss of history/as-of/since semantics."
  [db]
  (when-not (satisfies? dbi/ISecondaryView db)
    (unsupported-temporal! :secondary-view nil nil :unknown-database-view))
  (let [{:keys [indices system filtered-depth] :as view}
        (dbi/-secondary-view db)
        valid (valid-selector db)
        provenance (:datahike/secondary-filter-provenance (meta db))
        temporal-request (cond-> {:system (or system {:mode :current})}
                           valid (assoc :valid valid))]
    (cond
      (= :composed provenance)
      (unsupported-temporal! :secondary-view nil temporal-request
                             :composed-filtered-db)

      ;; A plain d/filter predicate has no equivalent secondary operation.
      (and (pos? (or filtered-depth 0)) (nil? valid))
      (unsupported-temporal! :secondary-view nil temporal-request
                             :unrepresented-filtered-db)

      ;; A valid marker on a FilteredDB is trusted only when the valid-* API
      ;; created the sole predicate. FilteredDB flattens composed predicates,
      ;; so wrapper depth alone cannot prove that provenance.
      (and (pos? (or filtered-depth 0))
           (not= :valid-only provenance))
      (unsupported-temporal! :secondary-view nil temporal-request
                             :composed-filtered-db)

      :else
      (assoc view :indices indices :temporal-request temporal-request))))

(defn secondary-index
  "Resolve `idx-ident` through a DB/view without discarding view semantics."
  [db idx-ident]
  (get (:indices (secondary-view db)) idx-ident))

(defn- temporal-request
  [operation db index]
  (let [raw-request (:temporal-request (secondary-view db))
        ;; `valid-*` is intentionally evaluated over d/history so the
        ;; predicate can see every value version, then selects the current
        ;; system-time belief (the greatest known transaction covering the
        ;; requested valid time). It is not a request for raw system history.
        request (if (and (= :at (get-in raw-request [:valid :mode]))
                         (= {:mode :history} (:system raw-request)))
                  (assoc raw-request :system {:mode :current})
                  raw-request)]
    (when-not (= :current (get-in request [:system :mode]))
      (unsupported-temporal! operation index request :system-time-view))
    (when (:valid request)
      request)))

(declare require-query-eligible! close-candidate-scan! vt-stable?)

(defn candidate-page
  "Read and validate one candidate page from `index`.

   The database and index ident are mandatory so every core caller goes through
   the same lifecycle-readiness gate as existing external-engine queries.
   Direct calls to the adapter protocol are intentionally low-level."
  [db idx-ident index query-spec entity-filter page-request]
  (require-query-eligible! db idx-ident)
  (when-not (candidate-scannable? index)
    (throw (ex-info (str "Secondary index " (pr-str idx-ident)
                         " does not support candidate scans.")
                    {:type :secondary-candidate-scan-unsupported
                     :index-ident idx-ident})))
  (when-not (and (map? page-request)
                 (integer? (:limit page-request))
                 (pos? (:limit page-request)))
    (throw (ex-info "A secondary candidate page request requires a positive integer :limit."
                    {:type :invalid-secondary-candidate-request
                     :index-ident idx-ident
                     :request page-request})))
  (let [raw-page* (atom nil)
        request-continuation (:continuation page-request)]
    (try
      (let [temporal-request (temporal-request :candidate-page db index)
            raw-page (cond
                       (nil? temporal-request)
                       (-candidate-page index query-spec entity-filter page-request)

                       (and (= :at (get-in temporal-request [:valid :mode]))
                            (satisfies? IValidTimeCandidateScan index))
                       (-candidate-page-at-vt index query-spec entity-filter
                                              page-request temporal-request)

                       (vt-stable? index)
                       (-candidate-page index query-spec entity-filter page-request)

                       :else
                       (unsupported-temporal! :candidate-page index temporal-request
                                              :valid-time-candidate-scan))
            _ (reset! raw-page* raw-page)
            page (validate-candidate-page raw-page)]
        (when (> (count (:candidates page)) (:limit page-request))
          (invalid-candidate-page!
           "A secondary candidate page cannot exceed the requested :limit."
           {:page page :request page-request}))
        page)
      (catch #?(:clj Throwable :cljs :default) failure
        ;; The adapter may have advanced an affine continuation before returning
        ;; a malformed/oversized page. The caller cannot own a token it never
        ;; received, so core closes both sides. Lifecycle hooks are required to
        ;; be idempotent because they may share one underlying cursor.
        (close-candidate-scan! index (:continuation @raw-page*))
        (close-candidate-scan! index request-continuation)
        (throw failure)))))

(defn close-candidate-scan!
  "Cancel an unfinished candidate continuation when its adapter owns resources."
  [index continuation]
  (when (and (some? continuation)
             (satisfies? ISecondaryCandidateScanLifecycle index))
    (-close-candidate-scan index continuation))
  nil)

(defprotocol ISecondaryScannable
  "Optional: enumerate what this index holds, so a BACKUP can carry it.

   Exists for `:db.secondary/only` attributes and only for them. For such an
   attribute the primary EAVT/AEVT/AVET store a content hash — `project-primary`
   replaces the value on the way in — and the full value lives ONLY in the
   secondary index. `datahike.migrate/export-db` reads the primary indexes, so
   without this protocol a dump carries the hash and the value is simply absent
   from the backup: measured, a round trip produced `hasch(hasch(v))` in the
   primary and no way to recover `v` at all.

   An index that does not implement this cannot be backed up losslessly, and
   `export-db` REFUSES rather than writing a dump it knows is incomplete.

   A POINT LOOKUP, deliberately, not a scan. An earlier version returned every
   `[eid value]` pair at once and the caller held them in a map for the duration
   of the export — which for a full-text corpus is every document resident at
   once. Everything else in the export path is bounded by `:chunk-size` and
   `:sort-buffer`; a whole-index map beside them would have been the one
   unbounded term, and `:db.secondary/only` exists precisely for values too big
   to want in the primary index. One value at a time is the same bound the
   record stream already has.

   The cost is a random read per datom of such an attribute. That is the right
   trade here — these attributes are opt-in and rarely the bulk of a database —
   and a backend free to cache internally still can. It also happens to be the
   only shape proximum can serve: it fetches a vector BY external id and cannot
   list its ids."
  (-sec-value [this attr eid]
    "The full value this index holds for `[attr eid]`, or nil."))

(defprotocol ISecondaryBackfillPolicy
  "Optional declaration of which source can reconstruct a generation."
  (-backfill-policy [this]
    "Return `:current-values` when replaying current AEVT is complete, or
     `:transaction-history` when current-value replay would invent or discard
     temporal history. Indices without this protocol retain the established
     `:current-values` behavior."))

(defn current-value-backfill?
  "Whether generic AEVT replay can reconstruct `index` completely."
  [index]
  (or (not (satisfies? ISecondaryBackfillPolicy index))
      (= :current-values (-backfill-policy index))))

(defprotocol ISecondaryHashAddressable
  "OPTIONAL, and the answer to a question `ISecondaryScannable` cannot ask.

   `-sec-value` is keyed on `[attr eid]`, and that key does not identify a
   VALUE. Two shapes break it, both measured:

     * `:db.cardinality/many` — one entity, several values, one key. Export
       asked once per datom and got the same arbitrary value each time: a dump
       held `\"alpha\"` twice and `\"beta\"` not at all.
     * `{:history? true}` over an overwritten attribute — the index holds only
       the CURRENT value, so every historical assertion was written with
       today's value. `\"version-one\"` appeared nowhere in the backup.

   An index that stores its values individually and can find one by its content
   hash implements this and both shapes resolve exactly: the hash is what the
   PRIMARY datom carries, so the caller always knows which value it means.

   Implementing this is a claim about STORAGE, not about lookup. It says values
   are kept one per datom rather than one per entity — which is why declaring it
   is also what lets a `:db.secondary/only` attribute be cardinality-many at
   all. Of the three indices shipped beside datahike, only scriptum's shape
   admits it (one Lucene document per datom); stratum is columnar with one cell
   per `[eid column]` and proximum is keyed by external id, so for those a
   second value overwrites the first at WRITE time, and no read protocol can
   recover it.

   Returning nil is a legitimate answer — the value is not (or is no longer)
   held — and export REFUSES rather than writing a dump it knows is wrong."
  (-sec-value-by-hash [this attr eid hash]
    "The value whose `secondary-only-hash` is `hash`, for `[attr eid]`, or nil."))

(defn hash-addressable?
  "Whether `idx` can resolve a value by its content hash. One predicate so the
   export path and the schema check agree about what an index can do."
  [idx]
  (satisfies? ISecondaryHashAddressable idx))

(defprotocol ITransientSecondaryIndex
  "Optional protocol for secondary indices that support batch-mode transients.
   When supported, the transaction loop makes the index transient once at the
   start, calls -transact! per datom (mutable, no return value), then calls
   persistent! at the end. This avoids O(n) persistent rebuilds per datom."

  (-as-transient [this]
    "Return a transient (mutable) version of this index for batch updates.")

  (-transact! [this tx-report]
    "Mutably update the transient index. Does not return a new instance.")

  (-persistent! [this]
    "Freeze the transient index back to a persistent/immutable instance."))

(defprotocol ISecondaryPurge
  "Optional protocol of an index, or its transient, that keeps a value after it
   was retracted or replaced: rows of a past window, a dictionary of the values
   a column held. A retraction ends a value there and does not erase it, so
   erasing is an operation of its own. An index without this protocol gets a
   purge of a current value as a retraction."

  (-purge! [this tx-report]
    "Erase the value of the `:datom` in `tx-report` (see `-transact!`) from every
     row of its entity and attribute, past and current. Called when the primary
     indexes hold no assertion of that value any more. `:other-value?` in the
     report says that the entity has another current value of the attribute,
     which must stay. Mutates a transient."))

(defn transact-or-purge!
  "Apply `tx-report` to a transient index, as a purge if it is one."
  [index tx-report]
  (if (and (:purge? tx-report) (satisfies? ISecondaryPurge index))
    (-purge! index tx-report)
    (-transact! index tx-report)))

(defprotocol IDurableSecondaryTransient
  "Internal capability of a transaction-local mutable view whose
   `ITransientSecondaryIndex/-persistent!` result is a durable secondary.

   This marker is intentionally separate from `IDurableSecondaryIndex`: an open
   mutable generation cannot be prepared, restored, or named by a key-map. It
   only proves that a `:db.secondary/only` value accepted while the DB is in its
   transient transaction phase will become part of the durable generation that
   is prepared before the primary head moves."
  (-durable-persistent-result? [this]
    "True when -persistent! returns an IDurableSecondaryIndex."))

(defprotocol IPureSecondaryMutation
  "Capability of a durable index whose transient is entirely in memory.

   Such an index may participate in pure `d/db-with`: mutation neither writes
   storage nor acquires external resources, and `-persistent!` returns an
   immutable value. Durable CAS objects are produced later by `-sec-prepare`
   when a writer commits that value. This must not be inferred from
   `:storage-owner`: Scriptum stores generations in Datahike's konserve but
   still writes them while its transient is open."
  (-pure-secondary-mutation? [this]
    "True only when -as-transient/-transact!/-persistent! have no external effects."))

(defn pure-secondary-mutation? [index]
  (and (satisfies? IPureSecondaryMutation index)
       (-pure-secondary-mutation? index)))

(defprotocol IAbortableSecondaryTransient
  "A transaction-local secondary builder that owns resources until frozen.

   Core calls `-abort-transient!` when primary transaction validation fails.
   Implementations must be idempotent and must not invalidate a generation
   already returned successfully by `-persistent!`."
  (-abort-transient! [this]
    "Release guards, writers, and private files owned by an abandoned builder."))

(def ^:dynamic *durable-secondary-write-context*
  "`:pure` for immutable `d/db-with`; `:commit` while a writer owns cleanup and
   publication. Durable external builders are forbidden in the pure context
   until an adapter can represent an in-memory immutable delta overlay."
  :pure)

(def ^:dynamic *secondary-transient-tracker* nil)

(defn track-secondary-transient!
  "Register an abortable transaction-local builder with the current owner."
  [idx]
  (when (and *secondary-transient-tracker*
             (satisfies? IAbortableSecondaryTransient idx))
    (swap! *secondary-transient-tracker* conj idx))
  idx)

(defn abort-tracked-secondary-transients!
  "Abort and forget every builder registered in the current transaction."
  []
  (when *secondary-transient-tracker*
    (let [tracked (rseq (vec @*secondary-transient-tracker*))]
      (reset! *secondary-transient-tracker* [])
      (doseq [idx tracked]
        (try
          (-abort-transient! idx)
          (catch #?(:clj Throwable :cljs js/Error) failure
            (log/warn :datahike/secondary-transient-abort-failed
                      {:error failure})))))))

(defprotocol IColumnarAggregate
  "Optional protocol for secondary indices that can execute columnar aggregates
   directly on their native storage, bypassing PSS scan + column extraction."

  (-columnar-aggregate [this query-spec] [this query-spec entity-filter]
    "Execute a columnar aggregate query directly on the index's native storage.
     query-spec: {:group [col-kw ...], :agg [[op col-kw] ...],
                  :where [[op col val] ...], :having [...], :order [...], :limit n}
     entity-filter: nil or a RoaringBitmap of entity IDs to restrict aggregation to.
                    When non-nil, only rows whose :eid is in the bitmap are included.
     Returns a seq of result maps, e.g. [{:dept \"eng\" :avg 7500.0 :count 100} ...]"))

(defn query-eligible?
  "Whether the secondary index identified by `idx-ident` may answer queries.

   `nil` remains eligible for legacy databases and hand-assembled indexes that
   predate lifecycle status. A declared lifecycle state is fail-closed: only
   `:ready` may answer. Keeping this rule here gives aggregate, full-text,
   vector, and future query paths one correctness gate."
  [db idx-ident]
  (contains? #{nil :ready}
             (get-in (dbi/-schema db) [idx-ident :db.secondary/status])))

(defn require-query-eligible!
  "Raise a typed error when an explicitly requested secondary index is not
   queryable. Optimizations with an exact primary-index fallback should use
   `query-eligible?` and decline instead."
  [db idx-ident]
  (let [status (get-in (dbi/-schema db) [idx-ident :db.secondary/status])]
    (when-not (query-eligible? db idx-ident)
      (throw (ex-info (str "Secondary index " (pr-str idx-ident)
                           " cannot answer queries while its status is "
                           (pr-str status) ".")
                      {:type :secondary-index-unavailable
                       :index-ident idx-ident
                       :status status})))))

(defprotocol IDurableSecondaryIndex
  "A secondary index that prepares and restores immutable generations.

   Preparation seals a generation before Datahike publishes its root. Indices
   that do not implement this protocol are transient, contain no authoritative
   values, and are rebuilt from the primary AEVT index on connect.

   A stored key-map must identify one exact immutable generation. It may not
   name a mutable native branch, `latest` pointer, filesystem path whose visible
   contents advance, or any other adapter-owned publication cell.

   `context` contains `:store`, `:branch`, `:index-ident`, `:attempt-id`, and
   `:base-primary-commit-id`. `:attempt-id` is shared by every secondary in one
   primary attempt, so private resources must also include `:index-ident`."

  (-sec-generation-key-map [this]
    "Return the key-map for this exact pinned generation. A dirty/unsealed or
     empty skeleton may return nil. Core obtains the committed key-map from the
     prepared index itself so a preparation cannot pair one address with a
     different live view.")

  (-sec-prepare [this context]
    "Asynchronously seal this index without moving an adapter-owned mutable
     ref. Returns an awaitable yielding an IPreparedSecondaryGeneration.")

  (-sec-restore [this store key-map]
    "Restore exactly the immutable generation named by key-map.
     Called on a skeleton instance (from create-index with nil db).
     Returns a fully populated index instance.
     store: konserve store.
     key-map: the opaque map returned by the preparation."))

(defprotocol ISecondaryWarmable
  "EXPERIMENTAL. Optional protocol for secondary indices whose storage can be
   prefetched ahead of demand. A SEPARATE protocol rather than a method on
   `IDurableSecondaryIndex`, deliberately: adding a method to a protocol
   breaks every existing implementer at call time, and warmth is orthogonal to
   versioning anyway — an index that does not implement this is simply skipped
   by `datahike.api/warm-db`'s `:secondary` pass (a transient index rebuilt
   from AEVT is already in memory and has nothing to warm).

   BUDGETS ARE IN THE INDEX'S OWN UNITS and deliberately do not translate:
   stratum counts tree nodes, scriptum counts Lucene segment files, proximum
   counts tree nodes over what its eager restore already loaded. One number
   spanning those would mean nothing. What IS shared is the report envelope —
   at least {:fetched :ms :budget-exhausted?} — so one caller can log one
   decay metric across every index family."

  (-sec-warm! [this opts]
    "Prefetch this index's storage. `opts` is index-family-specific but every
     family accepts `:budget` (a hard ceiling in its own units). Returns the
     warm-report envelope; synchronous."))

(defn sec-warm!
  "EXPERIMENTAL. `-sec-warm!` if `idx` implements it, a zero envelope marked
   `:unsupported?` otherwise — so `warm-db`'s `:secondary` pass reports every
   index it was asked about rather than silently skipping the ones that cannot
   answer."
  [idx opts]
  (if (satisfies? ISecondaryWarmable idx)
    (-sec-warm! idx opts)
    {:fetched 0 :ms 0.0 :budget-exhausted? false :unsupported? true}))

(defprotocol IPreparedSecondaryGeneration
  "A durable secondary generation prepared for one primary commit.

   Only the Datahike head publishes this generation. `-sec-release` is an
   idempotent asynchronous cleanup/reconciliation hook, never a visibility
   boundary. Its outcome map has `:status` equal to `:committed`, `:aborted`, or
   `:unknown`; committed outcomes also carry `:primary-commit-id`, aborted ones
   carry `:cause`. Unknown means the head write may have landed and therefore
   MUST retain generation readability."

  (-sec-generation-index [this]
    "Immutable/pinned live view of the prepared generation. It must satisfy
     ISecondaryIndex and IDurableSecondaryIndex; later commits may not mutate
     this view or its candidate cursors.")

  (-sec-release [this outcome]
    "Asynchronously release or reconcile preparation resources for outcome.
     Must not move an authoritative native ref. A cleanup failure after a
     committed or unknown head outcome cannot make the generation unreadable."))

(defn durable-secondary?
  "Whether idx claims durable restoration from an immutable generation."
  [idx]
  (satisfies? IDurableSecondaryIndex idx))

(defn transactionally-durable-secondary?
  "Whether an index is durable already or is a transaction-local view that
   freezes to a durable index before commit preparation."
  [idx]
  (or (durable-secondary? idx)
      (and (satisfies? IDurableSecondaryTransient idx)
           (-durable-persistent-result? idx))))

(defn validate-generation-key-map
  "Validate the portable envelope every newly prepared durable generation uses.

   Adapter-specific identity fields remain opaque to core, but the envelope is
   deliberately strict: format evolution must be explicit and storage ownership
   determines whether Datahike GC is responsible for tracing the generation."
  [key-map]
  (when-not (and (map? key-map)
                 (keyword? (:type key-map))
                 (pos-int? (:format-version key-map))
                 (contains? #{:datahike :external} (:storage-owner key-map)))
    (throw (ex-info
            "A prepared secondary generation key-map requires a keyword :type, a positive integer :format-version, and :storage-owner of :datahike or :external."
            {:type :invalid-secondary-generation-key-map
             :key-map key-map})))
  key-map)

(defprotocol IValidTimeAware
  "Optional protocol for secondary indices that natively understand the
   tx-meta valid-time axis (`:db.valid/from` / `:db.valid/to`).

   Indices that implement this and return true from `-native-valid-time?`
   can push the `valid-at` / `valid-between` filter into their own query plan
   — for example, stratum can range-prune on `_valid_from` / `_valid_to`
   columns at scan time; a scriptum implementation can search per-vt-period
   segments.

   A current-value generation cannot answer historical queries by filtering
   entity IDs after search: the old value may be absent, and a current hit may
   belong to a different historical value. Non-native generations therefore
   fail closed for valid-time queries unless they declare `IValidTimeStable`."
  (-native-valid-time? [this]
    "True when this particular index generation/configuration can execute
     `-search-at-vt` natively. This is per-instance because one adapter type
     may create both temporal and ordinary generations.")
  (-search-at-vt [this query-spec entity-filter temporal-request]
    "Like `-search`, with temporal visibility applied before matching.
     `temporal-request` is tagged, for example
     `{:valid {:mode :at :at instant} :system {:mode :current}}` or a
     `:between` / `:during` valid selector. Returns the same shape as
     `-search` — an EntityBitSet or ColumnSlice."))

(defprotocol IValidTimeOrdered
  "Optional ordered-search capability for a valid-time-aware generation."
  (-slice-ordered-at-vt
    [this query-spec entity-filter attr direction limit temporal-request]
    "Like `-slice-ordered`, with row-version visibility applied before LIMIT.
     Core currently dispatches only point `:at` selectors because interval
     views may expose multiple versions of one entity/attribute."))

(defprotocol IValidTimeStable
  "Optional opt-out protocol for secondary indices whose data is
   semantically invariant under every valid-time selector. Storage or
   generation immutability alone does not imply this property. When
   `(-vt-stable? this)` returns true,
   `search-with-vt` / `slice-ordered-with-vt` bypass the post-hoc vt
   filter entirely (the data has no vt-shadowing to compute).

   Default for indices that don't implement this protocol: NOT
   vt-stable (the safe assumption — apply the filter)."
  (-vt-stable? [this]
    "True iff this index returns the same complete result for every
     valid-time selector. This never opts out of system-time restrictions."))

(defn vt-aware?
  "True iff `index` implements and enables native valid-time search."
  [index]
  (and (satisfies? IValidTimeAware index)
       (boolean (-native-valid-time? index))))

(defn vt-stable?
  "True iff `index` opts out of vt-filtering via `IValidTimeStable`."
  [index]
  (and (satisfies? IValidTimeStable index)
       (boolean (-vt-stable? index))))

(defn search-with-vt
  "Dispatch a secondary-index search with valid-time routing.

   Routing when the db carries a `:datahike/valid-at` marker
   (set by `d/valid-at`):

     1. index satisfies `IValidTimeAware` and enables it for this generation
          → `-search-at-vt` (native fast path)
     2. index satisfies `IValidTimeStable` (returns true)
          → `-search` (no filtering needed — data is vt-invariant)
     3. otherwise
          → fail closed; a current-value generation cannot reconstruct history

   No marker → `-search` directly.

   Callers with an exact primary implementation should decline the secondary
   before reaching this function when case 3 applies."
  [db index query-spec entity-filter]
  (if-let [request (temporal-request :search db index)]
    (cond
      (vt-aware? index)  (-search-at-vt index query-spec entity-filter request)
      (vt-stable? index) (-search index query-spec entity-filter)
      :else              (unsupported-temporal! :search index request
                                                :valid-time-search))
    (-search index query-spec entity-filter)))

(defn slice-ordered-with-vt
  "Like `search-with-vt` but for `-slice-ordered`. Same routing rules.
   Used by `:retrieval`-mode plan nodes that want both eids and a
   per-result column (score/distance)."
  [db index query-spec entity-filter attr direction limit]
  (if-let [request (temporal-request :slice-ordered db index)]
    (cond
      (and (= :at (get-in request [:valid :mode]))
           (vt-aware? index)
           (satisfies? IValidTimeOrdered index))
      (-slice-ordered-at-vt index query-spec entity-filter attr direction limit request)

      (vt-stable? index)
      (-slice-ordered index query-spec entity-filter attr direction limit)

      :else
      (unsupported-temporal! :slice-ordered index request
                             :valid-time-ordered-search))
    (-slice-ordered index query-spec entity-filter attr direction limit)))

;; ---------------------------------------------------------------------------
;; Registry: index type → lifecycle descriptor

(defonce ^:private index-types (atom {}))

(defn- storage-owners
  "The set of storage owners an adapter descriptor allows, or nil."
  [{:keys [storage-owner]}]
  (cond
    (nil? storage-owner) nil
    (set? storage-owner) storage-owner
    :else #{storage-owner}))

(defn register-index-type!
  "EXPERIMENTAL. Register one secondary adapter descriptor.

   A descriptor has a mandatory `:create` function of `[config db]`. Durable
   adapters also register their static generation operations here:

     :validate-generation  validate and return one stored generation key-map
     :mark-generation      return primary-Konserve keys reachable from it
     :external-root        return its external-store root descriptor
     :storage-owner        `:datahike` or `:external`, or a set of both for an
                           adapter whose generations can be in either place

   Keeping these operations beside creation makes storage ownership and GC
   participation properties of one adapter, rather than independent extension
   points an adapter can accidentally forget. `mark-generation` is mandatory
   for every durable type (it returns the empty set for an externally owned
   generation); `external-root` is mandatory exactly when `:storage-owner` is or
   contains `:external`.

   Passing a factory function remains shorthand for `{:create factory}` and is
   suitable for transient/rebuildable adapters. This integration surface has
   no compatibility guarantee until the lifecycle conformance suite is stable.

   Example:
     (register-index-type! :my-geo-index
       {:create (fn [config db] (->MyGeoIndex config))
        :storage-owner :datahike
        :validate-generation validate-geo-generation
        :mark-generation mark-geo-generation})"
  [type-keyword descriptor]
  (when-not (keyword? type-keyword)
    (throw (ex-info "A secondary index type must be a keyword."
                    {:type :secondary/invalid-adapter-type
                     :index-type type-keyword})))
  (let [descriptor (if (fn? descriptor) {:create descriptor} descriptor)
        operations [:create :validate-generation :mark-generation :external-root]
        storage-owner (:storage-owner descriptor)
        owners (storage-owners descriptor)
        lifecycle-operations (select-keys descriptor
                                          [:validate-generation
                                           :mark-generation
                                           :external-root])]
    (when-not (and (map? descriptor) (fn? (:create descriptor)))
      (throw (ex-info "A secondary adapter descriptor requires a :create function."
                      {:type :secondary/invalid-adapter-descriptor
                       :index-type type-keyword
                       :descriptor descriptor})))
    (doseq [operation operations
            :let [implementation (get descriptor operation)]
            :when (and (some? implementation) (not (fn? implementation)))]
      (throw (ex-info (str "Secondary adapter operation " operation " must be a function.")
                      {:type :secondary/invalid-adapter-operation
                       :index-type type-keyword
                       :operation operation})))
    (when (and (seq lifecycle-operations)
               (not (and (seq owners) (every? #{:datahike :external} owners))))
      (throw (ex-info "A durable secondary adapter descriptor requires :storage-owner of :datahike, :external or a set of both."
                      {:type :secondary/invalid-adapter-storage-owner
                       :index-type type-keyword
                       :storage-owner storage-owner})))
    (when storage-owner
      (doseq [operation [:validate-generation :mark-generation]]
        (when-not (fn? (get descriptor operation))
          (throw (ex-info (str "A durable secondary adapter requires " operation ".")
                          {:type :secondary/incomplete-durable-adapter
                           :index-type type-keyword
                           :storage-owner storage-owner
                           :missing-operation operation}))))
      (when (and (contains? owners :external)
                 (not (fn? (:external-root descriptor))))
        (throw (ex-info "An externally owned secondary adapter requires :external-root."
                        {:type :secondary/incomplete-durable-adapter
                         :index-type type-keyword
                         :storage-owner storage-owner
                         :missing-operation :external-root}))))
    (swap! index-types assoc type-keyword descriptor)))

(defn registered-types
  "Returns the set of currently registered secondary index type keywords."
  []
  (set (keys @index-types)))

(defn- adapter-for-key-map
  [key-map]
  (or (and (map? key-map) (get @index-types (:type key-map)))
      (throw (ex-info (str "No secondary adapter is registered for key-map type "
                           (pr-str (:type key-map)) ".")
                      {:type :secondary/missing-generation-adapter
                       :key-map-type (:type key-map)}))))

(defn- validated-adapter-generation
  [key-map adapter]
  (let [key-map (validate-generation-key-map
                 (if-let [validate (:validate-generation adapter)]
                   (validate key-map)
                   key-map))
        owners (storage-owners adapter)]
    (when (and owners (not (contains? owners (:storage-owner key-map))))
      (throw (ex-info "A secondary generation's storage owner does not match its registered adapter."
                      {:type :secondary/generation-storage-owner-mismatch
                       :key-map-type (:type key-map)
                       :expected-storage-owner (:storage-owner adapter)
                       :actual-storage-owner (:storage-owner key-map)})))
    key-map))

(defn mark-from-key-map
  "Return the primary-Konserve keys reachable from one stored immutable
   generation without instantiating the live index. Fails closed when the
   adapter did not register a marker."
  [key-map store]
  (let [adapter (adapter-for-key-map key-map)
        key-map (validated-adapter-generation key-map adapter)]
    (if-let [mark (:mark-generation adapter)]
      (mark key-map store)
      (throw (ex-info (str "No secondary GC marker is registered for key-map type "
                           (pr-str (:type key-map)) ". Refusing to sweep because an "
                           "empty mark could delete a committed generation.")
                      {:type :secondary/missing-generation-marker
                       :key-map-type (:type key-map)})))))

(defn external-root-from-key-map
  "Return the durable external-store root described by `key-map`, or nil for a
   generation owned by Datahike's primary Konserve store.

   External roots are discovery data, not permission to sweep. A collector
   needs the complete set from one fenced Datahike GC snapshot before it may
   delete from the external store."
  [key-map]
  (let [adapter (adapter-for-key-map key-map)
        key-map (validated-adapter-generation key-map adapter)]
    (when (= :external (:storage-owner key-map))
      (if-let [external-root (:external-root adapter)]
        (external-root key-map)
        (throw
         (ex-info
          (str "No external GC root exporter is registered for key-map type "
               (pr-str (:type key-map)) ". Refusing to treat an externally owned "
               "generation as unrooted.")
          {:type :secondary/missing-external-root-exporter
           :key-map-type (:type key-map)}))))))

(defn create-index
  "Create a secondary index instance from a registered type.
   config is the index-specific configuration map.
   db is the current database (for initial population if needed).
   Auto-requires the integration namespace if the type is namespace-qualified.

   A factory receives ephemeral `::index-ident` and `::store` keys. During an
   asynchronous backfill it also receives `::build-attempt`. An adapter must use
   the attempt identity for private workspaces rather than reopening mutable
   state left by a crashed replay. These keys are runtime context and are not
   stored in schema."
  [type-keyword config db]
  #?(:clj
     (when-not (get @index-types type-keyword)
       ;; Try auto-requiring the namespace for qualified keywords
       (when-let [ns-sym (and (qualified-keyword? type-keyword)
                              (symbol (namespace type-keyword)))]
         (try (require ns-sym)
              (catch Exception e
                (log/warn :datahike/secondary-index-require-failed {:ns ns-sym :error (.getMessage e)})))))
     :cljs nil)
  (if-let [adapter (get @index-types type-keyword)]
    ((:create adapter) config db)
    (throw (ex-info (str "Unknown secondary index type: " type-keyword
                         ". Registered types: " (registered-types)
                         ". Did you require the integration namespace?")
                    {:type type-keyword
                     :registered (registered-types)}))))
