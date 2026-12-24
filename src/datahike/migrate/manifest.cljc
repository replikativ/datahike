(ns ^:no-doc datahike.migrate.manifest
  "Everything about a dump that is a pure function of a database or a manifest:
   what a dump DECLARES, what it takes to read one, which records it contains,
   and how much heap importing it will want.

   Extracted from `datahike.migrate` because none of it touches the dump
   MEDIUM, and therefore none of it needed the async treatment the orchestration
   does. (`export-records`/`export-records-streaming` do read the database, via
   `api/datoms` — so the claim is about the filesystem and the store, not about
   IO in general.) That split is worth having on its own terms — this is the
   part with the rules in it, and it is testable without a dump — but the
   immediate reason is that it made the portable/non-portable boundary visible
   instead of implied.

   Two things here are unavoidably platform-specific and are marked as such:
   provenance metadata (`datahike.tools/meta-data` is a JVM-only macro reading
   build-time version constants) and the current heap (there is no
   `Runtime.maxMemory` in a browser). Both are diagnostics; neither changes what
   a dump contains or whether it can be read."
  (:require [datahike.api :as api]
            [datahike.connector :as dconn]
            [datahike.constants :as c]
            [datahike.datom :as d]
            [datahike.db.interface :as dbi]
            [datahike.db.utils :as dbu]
            [datahike.index.secondary :as sec]
            [datahike.schema :as ds]
            [datahike.migrate.blobs :as mblobs]
            [datahike.migrate.cbor :as mcbor]
            [datahike.migrate.compress :as mz]
            [datahike.migrate.store :as mstore]
            [clojure.edn :as edn]
            #?(:clj [datahike.tools :as dt])))

(def format-version 1)

(def blob-plan-key
  "Where `export-db` stashes the blob plan in `opts` for `build-manifest` to read.

   Spelled out rather than written `::blob-plan`, because an auto-resolved keyword
   is relative to the namespace it is READ in. When `build-manifest` moved here
   from `datahike.migrate`, `::blob-plan` silently became
   `:datahike.migrate.manifest/blob-plan` while the writer still set
   `:datahike.migrate/blob-plan` — so the plan was never seen, the manifest
   declared no `:store-refs` and no blob capabilities, and `verify` reported
   `:ok? true` for a dump missing its blobs. 39 tests caught it. A named constant
   cannot drift that way again."
  :datahike.migrate/blob-plan)
(def manifest-key :datahike.migrate/format-version)

(def ^:private source-config-allowlist
  "Source config recorded in the manifest, for diagnostics and for the
   compatibility check below."
  #{:attribute-refs? :keep-history? :schema-flexibility :index})

(def config-must-match
  "The subset of `source-config-allowlist` an import REFUSES to cross.

   `:index` is deliberately absent, and that absence used to be silent — the
   allowlist listed four keys and the check looped over three, so a reader had
   to diff them to discover the difference was intentional. It is: a dump holds
   datoms, and `load-entities` builds whatever index the target was created
   with, so importing a persistent-set dump into a hitchhiker-tree database is
   a supported thing to do. The other three change what the datoms MEAN."
  [:attribute-refs? :keep-history? :schema-flexibility])

;; ---------------------------------------------------------------------------
;; small helpers

(defn ensure-db
  "The read side of migration takes a database SNAPSHOT, not a connection.

   This used to be `->db`, `(if (dbu/db? x) x @x)`, which silently accepted a
   connection and derefed it. Nothing downstream ever wanted the connection —
   export reads `(:store db)`, `(dbi/-config db)` and the index roots, all of
   which are on the db — so the coercion bought one character over `@conn` and
   cost a wider contract than the code needs:

     * it hid a choice of TIME. `(export-db conn …)` reads as \"export the
       connection\", but exports whichever snapshot happened to be current at
       that instant; `@conn` puts that instant at the call site, where a reader
       can see it.
     * it is ambiguous under branching, where a connection and a db can disagree
       about which branch was meant.
     * a permissive published contract can only ever widen.

   `dbu/db?` is the gate rather than a class check, so `d/history`, `d/as-of`
   and `d/since` views pass — they are snapshots too, and exporting one is
   legitimate. A connection is not a `db?`, so it lands in the refusal, and
   being an `IDeref` is what lets the message name the fix instead of
   complaining abstractly.

   This does NOT make a long export safe on its own: a reader holding an old
   snapshot is protected by `d/gc-storage`'s grace period, not by holding a
   connection, and the guard in `datahike.gc-guard` is writer-side only
   (\"Readers are unconstrained\"). See doc/gc.md."
  [x who]
  (cond
    (dbu/db? x) x

    #?(:clj (instance? clojure.lang.IDeref x) :cljs (satisfies? IDeref x))
    (throw (ex-info (str who " takes a database snapshot, not a connection. "
                         "Pass `@conn` (or `(d/db conn)`) — which also makes it "
                         "explicit which snapshot is being read.")
                    {:type :datahike/db-expected :fn who :got (type x)}))

    :else
    (throw (ex-info (str who " takes a database snapshot; got " (pr-str (type x)) ".")
                    {:type :datahike/db-expected :fn who :got (type x)}))))

(defn ensure-conn
  "The mirror of `ensure-db`, for the WRITE side.

   It exists because `ensure-db` trains a habit. Once `export-db` refuses a
   connection and tells you to pass `@conn`, the natural next thing a caller
   writes is `(import-db @conn source)` — and a snapshot has nothing to write
   into. Without this, that died as a bare ClassCastException from inside
   `config-compat!`, several frames below anything the caller wrote.

   A one-sided tightening is worse than none: it teaches a rule and then
   punishes the symmetric application of it."
  [x who]
  (cond
    (dconn/connection? x) x

    (dbu/db? x)
    (throw (ex-info (str who " takes a connection, not a database snapshot. "
                         "A snapshot is immutable and has nothing to write into "
                         "— pass the `conn` itself.")
                    {:type :datahike/conn-expected :fn who :got (type x)}))

    :else
    (throw (ex-info (str who " takes a connection; got " (pr-str (type x)) ".")
                    {:type :datahike/conn-expected :fn who :got (type x)}))))

(defn attribute-refs? [db] (boolean (:attribute-refs? (dbi/-config db))))

(defn a-ident
  "Attribute as a keyword ident (resolve numeric refs in attribute-refs dbs)."
  [db a]
  (if (and (number? a) (attribute-refs? db)) (dbi/-ident-for db a) a))

(defn system-idents
  "Map of source system-entity eid -> ident, for attribute-refs dumps (else {})."
  [db]
  (if (attribute-refs? db)
    (into (sorted-map)
          (keep (fn [e] (when-let [i (dbi/-ident-for db e)] [e i])))
          (dbi/-system-entities db))
    {}))

(defn ident-timeline
  "Map of attribute-entity -> [[t ident] ...] ascending, for attribute-refs dumps
   whose history contains a RENAME. `{}` otherwise, which is the overwhelmingly
   common case and keeps those dumps byte-identical to before.

   ## Why a dump needs this at all

   A datom records its attribute, and how it records it differs by config:

     :attribute-refs? true    the datom holds the attribute ENTITY id
     :attribute-refs? false   the datom holds the KEYWORD itself

   An entity id is stable; a `:db/ident` is not — it is a property of that entity
   that can change over time. So under attribute-refs the NAME of a datom`s
   attribute is not in the datom, and the exporter has to look it up. `a-ident`
   looks it up in the CURRENT database, i.e. against the FINAL name.

   That is fine until an attribute is renamed. Then a datom written at t2 is
   exported carrying a name that did not exist until t3, while the `:db/ident`
   records still replay the rename in causal order. Replaying the dump, the
   importer meets that datom BEFORE the name it carries has been installed, and
   the import fails. Measured: a datahike -> datahike round-trip of a renamed
   attribute under `:attribute-refs?` fails with `:transact/unknown-attribute`.

   With the timeline the exporter can name each datom as of its OWN `t`, which is
   resolvable by construction: the name a datom carries is the one asserted at the
   latest t0 <= t, and that assertion is replayed first.

   ## Why it is empty without :attribute-refs?

   Not an optimisation — applying it there would be WRONG. In keyword mode the
   datom holds the name, so the name IS the ground truth and nothing is resolved
   at either end; the round trip is the identity and cannot mislabel anything. A
   keyword database can still carry a two-entry timeline (an import can install
   one, since the import path bypasses the deferred schema validators), but its
   datoms record the name they were written with. Resolving those through a
   timeline would emit a name the datom does not hold — turning a working path
   into a corrupt one. Measured on such a database: the timeline reads
   `[[t1 :p/name] [t3 :p/renamed]]` while the datom is `[2 :p/renamed \"Ann\"]`.

   Built from the `:db/ident` datoms the history already holds, so it costs one
   `:aevt` slice of a single attribute and needs no extra bookkeeping. Assertions
   only: a retraction is implied by the assertion that supersedes it."
  [db]
  (if-not (and (attribute-refs? db) (dbi/-keep-history? db))
    {}
    (let [by-e (->> (api/datoms (api/history db) :aevt :db/ident)
                    (filter (fn [dm] (d/datom-added dm)))
                    (reduce (fn [m dm]
                              (update m (nth dm 0) (fnil conj [])
                                      [(d/datom-tx dm) (nth dm 2)]))
                            {}))]
      ;; only the attributes that actually changed name: a single-entry timeline
      ;; says nothing a reader cannot already see, and emitting one for every
      ;; attribute would put a table in every attribute-refs dump for nothing.
      (into (sorted-map)
            (keep (fn [[e entries]]
                    (let [sorted (vec (sort-by first entries))]
                      (when (> (count (distinct (map second sorted))) 1)
                        [e sorted]))))
            by-e))))

(defn dump-timeline
  "The ident timeline a dump of `db` carries: `ident-timeline` for a history
   dump, none for a current-only one.

   A current-only dump holds an attribute's current `:db/ident` only, so the
   names a timeline would resolve to before a rename are never installed by
   its import (and, when a later attribute took an old name, they resolve to
   that one instead). It names a renamed attribute by its final name
   throughout, installed from its first transaction: see `name-from-the-start`."
  [db history?]
  (if history? (ident-timeline db) {}))

(defn final-names
  "`timeline` naming each attribute by its final ident at every `t`. A
   current-only dump written before `dump-timeline` carries a timeline; its
   import resolves by this one, the only names that dump installs."
  [timeline]
  (into {} (map (fn [[e entries]] [e [[0 (second (last entries))]]])) timeline))

(defn- name-from-the-start
  "For a current-only dump of an `:attribute-refs?` database: an attribute's
   current `:db/ident` datom moved to the transaction of its `:db/valueType`,
   which cannot change and so dates the attribute's installation. A renamed
   attribute's final name is then installed before any datom written under an
   earlier one. An attribute installed the usual way got both in one
   transaction and is unchanged; one named after its `:db/valueType` (or
   whose ident was retracted and asserted again) is dated to its installation
   too, which restores the same. The restore is the current database with that one datom's
   transaction moved: a projection, as a current-only dump is. Identity for
   anything else, and for keyword databases, whose datoms hold the name."
  [db]
  (if-not (attribute-refs? db)
    identity
    (fn [dm]
      (if (= :db/ident (a-ident db (nth dm 1)))
        (let [vt (first (api/datoms db :eavt (nth dm 0) :db/valueType))]
          (if (and vt (< (long (d/datom-tx vt)) (long (d/datom-tx dm))))
            (d/datom (nth dm 0) (nth dm 1) (nth dm 2) (d/datom-tx vt) true)
            dm))
        dm))))

(defn ident-at
  "The ident attribute-entity `e` carried at time `t`, or nil when `timeline` does
   not cover `e` (which means the name never changed — the caller`s current
   resolution is already right)."
  [timeline e t]
  (when-let [entries (get timeline e)]
    (second (last (take-while (fn [[t0 _]] (<= (long t0) (long t))) entries)))))

;; ---------------------------------------------------------------------------
;; the records a dump contains

(defn datom->record
  "Convert a datom to an EDN-encodable record vector [e a v t added]. `a` becomes a
   keyword ident; ref values pointing at a system entity become #datahike/sysref."
  ([db sys-ents sys-idents datom] (datom->record db sys-ents sys-idents nil datom))
  ([db sys-ents sys-idents sec-read datom] (datom->record db sys-ents sys-idents sec-read nil datom))
  ([db sys-ents sys-idents sec-read renamed-attrs datom]
   (let [e (nth datom 0)
         raw-a (nth datom 1)
         ;; A RENAMED attribute is recorded by ENTITY, not by name.
         ;;
         ;; `a-ident` resolves against the current database, i.e. the FINAL name,
         ;; which is right for every attribute whose name never moved — and wrong
         ;; for one whose did: a datom written before the rename comes out
         ;; carrying a name that did not exist yet, and replaying the dump meets
         ;; it before that name is installed. Recording the entity instead defers
         ;; the choice of name to the reader, which knows what its target needs
         ;; (see `migrate/resolve-attr-refs`).
         ;;
         ;; Only for attributes in `renamed-attrs`, so a dump with no rename —
         ;; and every keyword-attribute dump, where `ident-timeline` is empty by
         ;; construction — is byte-identical to one written before this existed.
         a (if (and renamed-attrs (number? raw-a) (contains? renamed-attrs raw-a))
             (mcbor/->AttrRef raw-a)
             (a-ident db raw-a))
        ;; For a `:db.secondary/only` attribute the primary holds a content hash,
        ;; so the real value comes from the secondary index instead — see
        ;; `secondary-only-values`. Falls back to the primary's value, which is
        ;; correct for a RETRACTION (those already carry the stored hash) and for
        ;; an entity the scan did not cover.
        ;; Read from the SECONDARY index for a `:db.secondary/only` attribute —
        ;; the primary holds a content hash. Falls back to the primary's value,
        ;; which is right for a RETRACTION (those already carry the stored hash)
        ;; and for an entity the index has no row for.
         ;; The primary's value IS the content hash for a `:db.secondary/only`
         ;; attribute, so it is passed along as the thing to check the index's
         ;; answer against — see `secondary-only-reader`. Retractions keep the
         ;; primary value unchanged: they already carry the stored hash, which
         ;; is what the import re-transacts.
         v (or (when (and sec-read (nth datom 4)) (sec-read a (nth datom 0) (nth datom 2)))
               (nth datom 2))
         t (nth datom 3)
         op (nth datom 4)
         sysref? (fn [val] (when (and (dbu/ref? db a) (contains? sys-ents val))
                             (get sys-idents val)))]
     [e a (mcbor/encode-value v sysref?) t op])))

(defn- refuse-unresolvable!
  "Refuse an export that cannot recover the value a datom names.

   Never a warning and never a silent skip: the caller asked for a backup, and
   the failure mode this replaces is a dump that restores to DIFFERENT data
   while reporting success. `:reason` separates the two cases an operator can
   act on differently — `:not-addressable` is a property of the index type (the
   attribute is cardinality-many, or the export asked for history, and this
   index stores one value per entity), `:not-held` means the index is
   hash-addressable but no longer holds this particular value, which for a
   historical assertion means it was never retained."
  [attr eid stored-hash idx reason]
  (throw (ex-info
          (str "Cannot export " attr " for entity " eid " losslessly: it is "
               ":db.secondary/only, so the primary indexes hold only a content "
               "hash and the value must come from the secondary index — but the "
               (case reason
                 :not-addressable
                 (str "index covering it answers per ENTITY, not per datom, so it "
                      "cannot say which value this datom names. That happens when "
                      "the attribute is :db.cardinality/many, or when exporting "
                      "{:history? true} over a value that has since been "
                      "overwritten. An index that stores values per datom can "
                      "implement ISecondaryHashAddressable to serve both.")
                 :not-held
                 (str "index does not hold the value with this hash. For a "
                      "historical assertion that means the old value was not "
                      "retained; only an index that keeps superseded values can "
                      "export {:history? true} for such an attribute."))
               " Refusing to write a backup that would restore to different data.")
          {:error :export/secondary-only-unresolvable
           :attribute attr
           :entity eid
           :value-hash stored-hash
           :reason reason
           :index-type (type idx)})))

(defn secondary-only-reader
  "`nil` when the database has no `:db.secondary/only` attribute — the common
   case, one rschema lookup. Otherwise a `(fn [attr eid] -> value)` that reads
   the full value from the secondary index covering `attr`.

   ## Why export needs it

   For a `:db.secondary/only` attribute the primary EAVT/AEVT/AVET hold a CONTENT
   HASH — `project-primary` substitutes it on the way in — and the real value
   goes only to the secondary index. `export-records` reads the primary indexes,
   so a dump built from them carries the hash and the value is absent from the
   backup entirely. Measured before this existed: a round trip left
   `hasch(hasch(v))` in the restored primary and `v` was unrecoverable.

   With the real value in the dump the IMPORT needs no change: the transactor
   re-projects it, so the primary lands on `hasch(v)` (correct) and the secondary
   receives `v` (correct). The double-hash was a symptom of the missing value,
   not a separate defect.

   ## Why a function and not a map

   An earlier version read every `[eid value]` pair up front and held them in
   `{attr {eid value}}` for the whole export. That is every document of a
   full-text corpus resident at once — and `:db.secondary/only` exists precisely
   for values too large to want in the primary index. Everything else in the
   export path is bounded (`:chunk-size`, `:sort-buffer`); this would have been
   the single unbounded term. One value at a time is the same bound the record
   stream already has, at the price of a random read per such datom.

   ## Why it validates eagerly

   Scannability is checked HERE, before a single record is written, so an
   unsupported index refuses the export rather than failing partway through a
   dump that is already half on disk.

   Refusing at all is the point: an index whose values cannot be read cannot be
   backed up losslessly, and writing a dump we know is incomplete means the
   operator discovers it at RESTORE time. (An export-side transform would be the
   other way out — drop the attribute deliberately — but transforms are
   import-only today; `:xform` has no export counterpart.)"
  [db]
  (let [only-attrs (->> (:schema db)
                        (keep (fn [[k v]]
                                (when (and (keyword? k) (map? v) (:db.secondary/only v)) k)))
                        seq)]
    (when only-attrs
      (let [idx-for (reduce
                     (fn [acc attr]
                       (let [idx-idents (get-in db [:rschema :db.secondary/index attr])
                             idx (some (fn [i] (get (:secondary-indices db) i)) idx-idents)]
                         (when (nil? idx)
                           (throw (ex-info (str "Cannot export " attr ": it is :db.secondary/only, "
                                                "so its values live only in a secondary index, and "
                                                "no such index is loaded on this database.")
                                           {:error :export/secondary-only-unreadable
                                            :attribute attr})))
                         (when-not (satisfies? sec/ISecondaryScannable idx)
                           (throw (ex-info (str "Cannot export " attr " losslessly: it is "
                                                ":db.secondary/only, so its values live ONLY in the "
                                                "secondary index covering it, and that index does "
                                                "not implement ISecondaryScannable. The primary "
                                                "indexes hold a content hash, so a dump written "
                                                "from them would NOT contain this attribute's data "
                                                "— you would discover that when restoring. "
                                                "Refusing to write an incomplete backup.")
                                           {:error :export/secondary-only-unreadable
                                            :attribute attr
                                            :index-idents (vec idx-idents)})))
                         (assoc acc attr idx)))
                     {} only-attrs)]
        ;; `stored-hash` is the value the PRIMARY datom carries, which for a
        ;; `:db.secondary/only` attribute IS `(secondary-only-hash v)`. So the
        ;; caller already holds the authoritative answer to "which value is
        ;; this?" and can CHECK the index rather than trust it.
        ;;
        ;; It has to. `-sec-value` is keyed on `[attr eid]`, and that key does
        ;; not identify a value — measured, twice:
        ;;
        ;;   card-many, tags "alpha" and "beta" on one entity
        ;;     dump held [["alpha" true] ["alpha" true]]; "beta" absent
        ;;   card-one + {:history? true}, "version-one" then "version-two"
        ;;     dump held ["version-two" true] for the HISTORICAL assertion too;
        ;;     "version-one" absent, and the retraction beside it named a hash
        ;;     the dump never asserts
        ;;
        ;; Both are silent, and both produce a backup that restores to different
        ;; data. The hash check costs one `hasch` per secondary-only datom —
        ;; only for these opt-in attributes, on a path that is already doing a
        ;; random read per datom — and it is the difference between a wrong
        ;; backup and a refused one.
        (fn [attr eid stored-hash]
          (when-let [idx (get idx-for attr)]
            (let [v (sec/-sec-value idx attr eid)]
              (cond
                ;; The common case: card-one, current, unambiguous.
                (and (some? v) (= stored-hash (sec/secondary-only-hash v))) v

                ;; Ambiguous. An index that stores values per DATOM can still
                ;; answer, because the hash names exactly one of them.
                (sec/hash-addressable? idx)
                (or (sec/-sec-value-by-hash idx attr eid stored-hash)
                    (refuse-unresolvable! attr eid stored-hash idx :not-held))

                :else (refuse-unresolvable! attr eid stored-hash idx :not-addressable)))))))))

;; ---------------------------------------------------------------------------
;; same-transaction pairs

(defn- leaves-another-value?
  "Does transaction `tx` assert another value for the entity and attribute of
   `k` and not take it back?"
  [db ^datahike.datom.Datom k tx]
  (let [same?  (fn [^datahike.datom.Datom x ^datahike.datom.Datom y]
                 (zero? (d/compare-value (.-v x) (.-v y))))
        others (filter #(and (= tx (d/datom-tx %)) (not (same? k %)))
                       (dbu/temporal-datoms db :eavt [(.-e k) (.-a k)]))
        gone   (remove d/datom-added others)]
    (boolean (some (fn [x] (not-any? #(same? x %) gone))
                   (filter d/datom-added others)))))

(defn- net-run
  "One `[e a v]`'s history records, in transaction order, with every
   same-transaction pair replaced by its net effect and every retraction of an
   absent value left out. See `net-same-tx-pairs`."
  [db run]
  ;; HHT stores the signed transaction field: a retraction can precede
  ;; its older assertion in a single EAV run. Replay reasons in logical
  ;; transaction order, independent of the physical index comparator.
  (let [events (partition-by d/datom-tx (sort-by d/datom-tx run))
        pair?  (fn [event] (and (some d/datom-added event) (some (complement d/datom-added) event)))
        ^datahike.datom.Datom k (first run)
        ;; Can the value have been there after `event` and be asserted again? Only
        ;; for a cardinality-one valid-time attribute not left with another value.
        restatable? (fn [event]
                      (and db
                           (dbu/vt-mode-attr? db (.-a k))
                           (not (dbu/multival? db (.-a k)))
                           (not (leaves-another-value? db k (d/datom-tx (first event))))))]
    (loop [events events, present? false, out []]
      (if-let [event (first events)]
        (if (pair? event)
          (let [nxt   (second events)
                after (cond
                        ;; nothing later: the current index holds the answer
                        (nil? nxt) (boolean
                                    (some (fn [^datahike.datom.Datom c]
                                            (zero? (d/compare-value (.-v k) (.-v c))))
                                          (dbi/search db [(.-e k) (.-a k) (.-v k)])))
                        ;; another pair, or an assertion that may repeat the
                        ;; value: nothing settles it, taken as unchanged
                        (or (pair? nxt)
                            (and (d/datom-added (first nxt)) (restatable? event))) present?
                        ;; a lone retraction needs the value there, a lone
                        ;; assertion needs it gone
                        :else (not (d/datom-added (first nxt))))]
            (recur (rest events) after
                   (cond
                     (and after (not present?)) (conj out (first (filter d/datom-added event)))
                     (and present? (not after)) (conj out (first (remove d/datom-added event)))
                     :else out)))
          (if (and (not present?) (not (d/datom-added (first event))))
            (recur (rest events) present? out)
            (recur (rest events) (boolean (d/datom-added (last event))) (into out event))))
        out))))

(defn- same-eav?
  "Whether datoms `p` and `dm` are records of one `[e a v]`, as the index
   orders them."
  [^datahike.datom.Datom p ^datahike.datom.Datom dm]
  (and (== (.-e p) (.-e dm))
       (= (.-a p) (.-a dm))
       (try (zero? (d/compare-value (.-v p) (.-v dm)))
            ;; values a comparator cannot order (hash-equal maps under
            ;; `:db.type/any`) are not the same value
            (catch #?(:clj Exception :cljs :default) _ false))))

(defn net-same-tx-pairs
  "A transducer over a history in `:eavt` order: every value that one
   transaction both asserted and retracted is reduced to what that transaction
   did to it.

   A database written before transactions recorded their net effect can hold
   `[e a v t true]` and `[e a v t false]` side by side, and a history is a set:
   it does not say which came last. An import cannot know either, and read every
   such pair as \"ended present\" — wrong for a cardinality-one attribute set
   twice in one transaction, whose passing value came back as a second current
   value. The exporter can know, because it holds the database: what the value's
   NEXT record needed (a lone retraction needs it present, a lone assertion
   absent), or, when nothing follows, whether the current index holds it. So
   the dump is written without pairs: one assertion, one retraction, or nothing.

   Two cases are a guess, taken as having left the value as it found it: a pair
   followed directly by another pair, and, for a cardinality-one valid-time
   attribute, one followed by an assertion, which may repeat a value that is
   still there. (Not if the transaction left the attribute with another value.)

   A retraction of a value that is absent at that point is left out too. A
   history can hold one without the assertion before it: an attribute narrowed
   from cardinality many to one on older versions kept its earlier assertions only in
   the current index, a value written under `:db/noHistory` before #1217 had
   none, and `:db.history.purge/before` removes an assertion older than its
   cutoff while keeping a later retraction. An import cannot store a
   retraction of nothing, so the dump would declare a record its restore
   never holds.

   ONE pass, holding the records of one `[e a v]` at a time: they are adjacent
   in `:eavt`. They are told apart as the index does (`same-eav?`), not with
   `=`: a `##NaN`, or a tuple holding bytes, read back from a store is not `=`
   to itself, and its retraction would start a group of its own. A value without a
   pair, absent retraction or inversion of logical transaction order is passed
   on as it came. Only affected runs need chronological normalization."
  [db]
  (fn [rf]
    (let [run   #?(:clj (java.util.ArrayList.) :cljs (array))
          odd?  (volatile! false)
          size  (fn [] #?(:clj (.size ^java.util.ArrayList run) :cljs (alength run)))
          at    (fn [i] #?(:clj (.get ^java.util.ArrayList run (int i)) :cljs (aget run i)))
          flush (fn [acc]
                  (let [n (size)
                        records (if @odd? (net-run db (mapv at (range n))) nil)
                        acc (if records
                              (reduce (fn [acc dm] (let [r (rf acc dm)] (if (reduced? r) (reduced r) r)))
                                      acc records)
                              (loop [i 0, acc acc]
                                (if (and (< i n) (not (reduced? acc)))
                                  (recur (inc i) (rf acc (at i)))
                                  acc)))]
                    #?(:clj (.clear ^java.util.ArrayList run) :cljs (set! (.-length run) 0))
                    (vreset! odd? false)
                    acc))]
      (fn
        ([] (rf))
        ([acc] (rf (unreduced (flush acc))))
        ([acc dm]
         (let [n (size)]
           (if (zero? n)
             (do (when-not (d/datom-added dm) (vreset! odd? true))
                 #?(:clj (.add ^java.util.ArrayList run dm) :cljs (.push run dm)) acc)
             (let [p (at (dec n))]
               (if (same-eav? p dm)
                 (do (when (or (> (d/datom-tx p) (d/datom-tx dm))
                               (if (== (d/datom-tx p) (d/datom-tx dm))
                                 ;; a same-transaction pair
                                 (not= (d/datom-added p) (d/datom-added dm))
                                 ;; a retraction after a retraction
                                 (not (or (d/datom-added p) (d/datom-added dm)))))
                       (vreset! odd? true))
                     #?(:clj (.add ^java.util.ArrayList run dm) :cljs (.push run dm))
                     acc)
                 (let [acc (flush acc)]
                   (when-not (d/datom-added dm) (vreset! odd? true))
                   #?(:clj (.add ^java.util.ArrayList run dm) :cljs (.push run dm))
                   acc))))))))))

(defn export-datoms
  "The datoms an export of `db` reads, in `:eavt` order: the history with
   same-transaction pairs netted when `history?`, the current datoms otherwise.
   Lazy, and read from the index once."
  [db history?]
  (if history?
    (sequence (net-same-tx-pairs db) (api/datoms (api/history db) :eavt))
    (api/datoms db :eavt)))

(defn export-records
  "Lazy seq of encoded record vectors for `db` (UNSORTED — the external merge sort
   in `export-db` imposes the `(t, kind, e, a, op)` order). Emits only
   user-transaction datoms (tx > tx0): this drops the bootstrap in attribute-refs
   dbs — system entities are already present in the target, so refs to them are
   translated (#508/#531) rather than re-inserted — and is a no-op for plain dbs,
   whose bootstrap never appears in :eavt."
  [db {:keys [history?]}]
  (let [sys-ents (if (attribute-refs? db) (dbi/-system-entities db) #{})
        sidents  (system-idents db)
        sec-read (secondary-only-reader db)
        renamed  (not-empty (set (keys (dump-timeline db history?))))
        named    (if history? identity (name-from-the-start db))]
    (->> (export-datoms db history?)
         (filter (fn [dm] (> (d/datom-tx dm) c/tx0)))
         (map (fn [dm] (datom->record db sys-ents sidents sec-read renamed (named dm)))))))

(defn export-records-streaming
  "Lazy seq of encoded records for `db` in a load-safe order WITHOUT sorting (so
   export needs no scratch space — for hard read-only / diskless targets). Three
   lazy reads of `:eavt`, all user-transaction datoms only (tx > tx0):

     1. every transaction's own `:db/txInstant` (on the transaction entity), in
        transaction-id order. The replay
        hands out target transaction ids in the order it first meets a
        transaction, so meeting them all here, oldest first, keeps the restored
        transactions in the source's order. These sit at the end of `:eavt`
        (transaction ids start at tx0) and are read from there.
     2. the schema/ident and the other tx-entity (`meta-attr?`) datoms, so
        schema precedes the data that uses it (#262). A schema datom carries
        the transaction that last changed it, which can be later than data
        written under it; that is why the schema is not interleaved by
        transaction here.
     3. the data datoms.

   Load-entities tolerates the remaining EAVT ordering: cross-tx and intra-tx
   forward refs allocate on first sight, and ids remap consistently. The one shape
   this does NOT preserve is a *same-transaction* card-one replacement (retract +
   re-assert of the same [e a] in one tx), which the sorting exporter orders
   explicitly; if a history has those, use the default (sorted) export."
  [db {:keys [history?]}]
  (let [sys-ents (if (attribute-refs? db) (dbi/-system-entities db) #{})
        sidents  (system-idents db)
        user?    (fn [dm] (> (d/datom-tx dm) c/tx0))
        ;; a transaction's own instant; a `:db/txInstant` written on any other
        ;; entity stays where it was, in the second pass
        own-instant? (fn [dm] (and (= (nth dm 0) (d/datom-tx dm))
                                   (= :db/txInstant (a-ident db (nth dm 1)))))
        schema-or-meta? (fn [dm]
                          (let [a (a-ident db (nth dm 1))]
                            (or (ds/schema-attr? a) (ds/meta-attr? a))))
        sec-read (secondary-only-reader db)
        renamed  (not-empty (set (keys (dump-timeline db history?))))
        named    (if history? identity (name-from-the-start db))
        make     (fn [dm] (datom->record db sys-ents sidents sec-read renamed (named dm)))
        datoms   (fn [] (export-datoms db history?))
        ;; the transaction entities, from the end of `:eavt`, netted like `datoms`
        tx-datoms (fn [] (if history?
                           (sequence (net-same-tx-pairs db)
                                     (api/seek-datoms (api/history db) :eavt (inc (long c/tx0))))
                           (api/seek-datoms db :eavt (inc (long c/tx0)))))]
    (concat
     (->> (tx-datoms) (filter user?) (filter own-instant?) (map make))
     (->> (datoms) (filter user?) (filter schema-or-meta?) (remove own-instant?) (map make))
     (->> (datoms) (filter user?) (remove schema-or-meta?) (map make)))))

(defn ident-schema
  "The user schema as an ident->attr-map, keyed by keyword ident only (drops the
   numeric-eid mirror that attribute-refs dbs keep)."
  [db]
  (into {} (filter (fn [[k v]] (and (keyword? k) (map? v))) (:schema db))))

;; ---------------------------------------------------------------------------
;; capabilities — what it takes to READ a dump

(def ^:private base-capabilities
  "Capabilities every dump reader is assumed to have. Anything beyond these must
   be declared, so an older reader can refuse precisely."
  #{:datahike.migrate/cbor-seq})

(defn- dump-requires
  "The capability set needed to INTERPRET this dump.

   Version alone is too blunt for a dump. `connector/version-check` refuses a
   STORE written by a newer datahike, and that is right — the on-disk index is
   not forward compatible. A dump is different: it is logical, and a v3 dump that
   happens to use no v3-only feature is perfectly readable by v2. Refusing it on
   the version stamp would work against datahike's own commitment to backwards
   compatibility, while accepting a dump whose features we cannot represent would
   silently drop data. So the dump declares what it NEEDS, and the reader
   compares that against what it HAS.

   Value-type capabilities are derived from the schema rather than hand-listed:
   a type added in a later version appears here automatically, and an older
   reader — whose `ds/builtin-value-types` does not contain it — refuses by
   construction rather than by anyone remembering to update a table."
  [db {:keys [history?]} blob-plan]
  (into base-capabilities
        cat
        [(when history? [:datahike.migrate/history])
         (when (seq (:carried blob-plan)) [:datahike.migrate/store-ref-blobs])
         (when (seq (:external blob-plan)) [:datahike.migrate/external-blobs])
         (when (:attribute-refs? (dbi/-config db)) [:datahike.migrate/attribute-refs])
         ;; Declared only when the dump actually CONTAINS a rename. A reader
         ;; without this capability would resolve those datoms against the final
         ;; name and meet one before it is installed, so refusing by name beats
         ;; failing mid-import — and a dump with no rename never declares it, so
         ;; older readers keep reading everything they can read today.
         (when (seq (dump-timeline db history?)) [:datahike.migrate/ident-timeline])
         ;; every declared value type in play
         (into #{}
               (keep (fn [[_ attr]] (:db/valueType attr)))
               (dbi/-schema db))]))

(def ^:private supported-capabilities
  "What THIS version can interpret. Derived, so it tracks the schema."
  (into (conj base-capabilities
              :datahike.migrate/history
              :datahike.migrate/store-ref-blobs
              :datahike.migrate/external-blobs
              :datahike.migrate/attribute-refs
              :datahike.migrate/ident-timeline)
        ds/builtin-value-types))

(defn check-capabilities!
  "Raise unless every capability the dump declares is one we can honour.

   Names the specific missing capabilities: \"this dump requires
   :db.type/double-array\" is actionable, where \"version mismatch\" is not. A
   dump with no `:requires` predates the declaration and is read as before."
  [manifest]
  (when-let [required (:requires manifest)]
    (let [missing (remove supported-capabilities required)]
      (when (seq missing)
        (throw (ex-info (str "This dump requires capabilities this version of datahike "
                             "cannot interpret: " (pr-str (vec (sort missing)))
                             ". It was written by datahike "
                             (get-in manifest [:datahike/meta :datahike/version] "?")
                             "; upgrade to import it, or re-export from a database that "
                             "does not use these features.")
                        {:error :import/unsupported-capabilities
                         :missing (vec (sort missing))
                         :required (vec (sort required))
                         :supported (vec (sort supported-capabilities))})))))
  nil)

(defn build-manifest [db {:keys [history?] :as opts} digest chunks]
  (let [cfg (dbi/-config db)]
    (merge
     (array-map
      manifest-key                    format-version
      :history?                       (boolean history?)
      :serialization                  :cbor-seq
     ;; Provenance in the SAME shape the store carries (`datahike.tools/meta-data`,
     ;; which `connector/version-check` enforces), so a dump and a store can be
     ;; reasoned about with one vocabulary.
     ;;
     ;; JVM only: `meta-data` is a macro over build-time version constants read
     ;; from the classpath, which has no ClojureScript counterpart. A dump written
     ;; from a browser or Node carries no provenance — diagnostics, not something
     ;; `check-capabilities!` decides on, which is exactly why the two are
     ;; separate keys.
      :datahike/meta                  #?(:clj (dt/meta-data) :cljs nil)
     ;; …and, separately, what is needed to READ this dump. See `dump-requires`:
     ;; provenance is for diagnostics, capabilities are for the accept/reject
     ;; decision, and conflating them is what makes a version stamp too blunt.
      :requires                       (vec (sort (dump-requires db opts (get opts blob-plan-key))))
      :source-config                  (into (array-map :store-backend (get-in cfg [:store :backend]))
                                            (map (fn [k] [k (get cfg k)]))
                                            (sort source-config-allowlist))
      :schema                         (ident-schema db)
      :system-idents                  (system-idents db)
     ;; :max-eid / :max-tx let an importer estimate the O(entities) id-remap map
     ;; (and thus the heap to give the import) without scanning the dump.
     ;; `:datom-count` is what was WRITTEN; `:source-datom-count` is what the
     ;; database HELD. Both, because one alone cannot tell a complete dump from a
     ;; short one: every other integrity field — the count, the semantic digest —
     ;; is derived from the write path, so a dump that lost records agrees with
     ;; itself perfectly. Measured before this: a 205-datom database exported to a
     ;; 120-datom dump whose manifest said 120 and which `verify` passed as `:ok?
     ;; true`.
     ;;
     ;; `:transformed?` says the shortfall is EXPLAINED. An `:xform` that filters a
     ;; tenant out is a legitimately smaller dump; a shortfall with no xform is
     ;; unaccounted-for loss, and `import-db` refuses that.
     ;;
     ;; `:source-datom-count` is nil when `:count-source? false` — one extra index
     ;; scan is real cost on a large database, and "unknown" is an honest answer
     ;; where "equal" would be a guess.
      :stats                          {:datom-count        (:count digest)
                                       :source-datom-count (:source-datom-count opts)
                                       :transformed?       (boolean (:xform opts))
                                       :max-eid            (:max-eid db)
                                       :max-tx             (:max-tx db)}
      ;; Whether this exporter sorted the records (`:sort?`). An importer sorts
      ;; a history written without it before replaying it.
      :sorted?                        (boolean (:sort? opts))
      :semantic-digest                digest
     ;; Which `:db.type/store-ref` blobs this dump carries, and which it could
     ;; not. A store-ref names an object without saying where the bytes live, so
     ;; a dump is self-contained only for blobs that were IN the source store;
     ;; anything held in a raw bucket the browser PUT to never transits our JVM
     ;; and cannot be copied. Recording both halves means an import can refuse a
     ;; dump whose referents it cannot place, instead of restoring datoms that
     ;; name objects which are not there.
      :store-refs                     (when-let [p (get opts blob-plan-key)]
                                        (mblobs/manifest-entry p))
      :chunks                         (vec chunks))
    ;; APPENDED, and only when non-empty. A dump with no renamed attribute is
    ;; byte-identical to one written before this key existed, which is what keeps
    ;; the change invisible to the overwhelmingly common case (and to every
    ;; keyword-attribute dump, where `ident-timeline` is empty by construction —
    ;; see its docstring on why applying one there would be wrong).
     (let [tl (dump-timeline db history?)]
       (cond-> {}
         (seq tl) (assoc :ident-timeline tl)
         (and (seq tl) (:sort? opts)) (assoc :schema-order :release-idents-first))))))

;; ---------------------------------------------------------------------------
;; sizes and names

(def default-chunk-size
  "Datoms per chunk file, and therefore the import's per-chunk memory: a chunk is
   read whole (see `migrate/reduce-dump-records`), so this is the knob that
   bounds it.

   100k datoms is roughly 2.7 MB of records. The filesystem medium used to
   default to 1,000,000 — 25.7 MB — because it streamed within a chunk and never
   held one; the store medium already used 50,000 because it always did. Now
   that both read a chunk at a time the two defaults had no reason to differ, and
   the larger one was the outlier: at 100k entities a 25.7 MB chunk was FOUR
   TIMES the id-remap map, i.e. the dominant term, in exactly the small-heap
   setting where that hurts.

   Not smaller than this: chunks are independent gzip streams, so a chunk below
   ~1 MB starts losing ratio to dictionary resets (measured at +2.4% for 64 KiB
   blocks against +0.1% for 1 MiB)."
  100000)

(def default-sync?
  "Whether an entry point runs synchronously when the caller does not say.

   True on the JVM, false on ClojureScript — the same platform split
   `datahike.api`'s versioning operations use (`branches`, `branch!` pass
   `{:sync? true}` on clj and `{:sync? false}` on cljs). Existing JVM callers
   keep the blocking behaviour they have; a browser or Node caller gets a
   channel, because there is nothing else it could get."
  #?(:clj true :cljs false))

(defn assert-sync-supported!
  "Refuse `{:sync? true}` where nothing can block.

   ClojureScript has no blocking take and no blocking deref, so a synchronous
   import cannot be implemented there — `load-batch!` would have to `@` a
   `promise-chan`. Refusing by name beats failing inside the batcher with
   something about `IDeref`, and mirrors `api/transact`, which throws
   \"Synchronous transact not supported in ClojureScript, use transact!
   instead.\""
  [opts]
  #?(:clj (do opts nil)
     :cljs (when (:sync? opts)
             (throw (ex-info (str "Synchronous export/import is not supported in "
                                  "ClojureScript — there is no blocking take. Omit "
                                  ":sync? (the default here is false) and take from "
                                  "the returned channel.")
                             {:error :migrate/sync-not-supported})))))

(defn assert-jvm-only!
  "Refuse a function that has no ClojureScript form at all — BY NAME, and
   without giving advice that cannot work.

   These used to call `assert-sync-supported!` with a hardcoded `{:sync? true}`,
   so a ClojureScript caller was told \"Omit :sync? (the default here is false)
   and take from the returned channel.\" There is no `:sync?` to omit — the
   argument is a literal — and no channel to take from. The message described
   `export-db`/`import-db`, which really are `async+sync`, and sent the reader
   looking for an async form of a function that has none.

   `:sync? false` is refused on the JVM too, where it would otherwise be
   silently ignored: portable code that passes it should fail the same way on
   both runtimes rather than working on one and throwing on the other."
  ([fn-name] (assert-jvm-only! fn-name nil))
  ([fn-name opts]
   (when (false? (:sync? opts))
     (throw (ex-info (str "`" fn-name "` is synchronous — it has no asynchronous "
                          "form, so {:sync? false} cannot be honoured. Drop the "
                          "option, or use export-db / import-db, which are "
                          "async+sync throughout.")
                     {:error :migrate/sync-only :fn fn-name})))
   #?(:clj nil
      :cljs (throw (ex-info (str "`" fn-name "` runs on the JVM only: it opens the "
                                 "dump medium synchronously throughout and has not "
                                 "been through async+sync. There is no ClojureScript "
                                 "form of it to call. export-db and import-db do run "
                                 "on ClojureScript.")
                            {:error :migrate/jvm-only :fn fn-name})))))

(defn assert-sizes-positive!
  "Refuse non-positive window sizes.

   `:sort-buffer`, `:chunk-size` and `:batch-size` all drive a
   `take`/`drop` recurrence — `spill-runs`, `write-chunks!`, the import
   batcher. At zero every pass takes nothing, drops nothing and makes no
   progress, while still creating an empty run file or writing an empty chunk
   each time round, so the loop never terminates and the output grows without
   bound. A negative value does the same.

   Checked at the public entry rather than defended at each recurrence: there
   are three of them, and a caller who passes 0 wants to hear about it before
   the export starts, not to watch a directory fill."
  [opts]
  (doseq [k [:sort-buffer :chunk-size :batch-size]]
    (when-let [v (get opts k)]
      (when-not (and (integer? v) (pos? v))
        (throw (ex-info (str k " must be a positive integer, got " (pr-str v)
                             ". A non-positive window makes no progress and would "
                             "loop forever.")
                        {:error :migrate/bad-size :option k :value v}))))))

(defn validate-record!
  "Refuse a record that is not `[e a v t op]` with the right shapes. Throws;
   returns nil. ~65 ns, i.e. 0.3% of a streaming import — which is the whole
   argument for running it always rather than behind a flag.

   Applied AFTER sysref resolution and AFTER `:xform`, so it also catches a
   transducer that emits something malformed.

   Each clause is a measured silent corruption, not a hypothetical:

   `boolean? op` — the one that matters most. `op` is consumed by TRUTHINESS
     everywhere (`(if (nth r 4) …)`, six places across three namespaces), and in
     Clojure the integer `0` is truthy. A producer in another language emitting
     CBOR `0`/`1` — the natural encoding, and the documented seam invites foreign
     producers — therefore has EVERY RETRACTION SILENTLY ASSERTED. Measured on
     the index-build path: `:verified? true` over a database whose current state
     differs from the dump's.

   `some? v` — a nil value reaches the indexes on both paths. `validate-val`
     (which would reject it) is on the transact path only; `with-datom` calls
     `validate-datom`, which checks uniqueness and not much else.

   `integer? e` — a nil `e` is worse than it looks: `(or (migrated-eid m nil)
     max-eid)` allocates ONE id for the nil key and remembers it, so every
     nil-`e` record becomes an attribute of the SAME entity.

   `t >= tx0` — `record->datom` passes `t` straight to `dd/datom`'s 5-arity,
     which encodes `added` in the SIGN of tx. So `t=0` makes an assertion into a
     retraction sitting in the current index, and `0 < t < tx0` yields a
     plausible datom at a transaction id inside the entity id space. The
     streaming path is immune (it remaps `t` through `:tids` first); the index
     build is not.

   `keyword? a` and the arity check turn two unattributable crashes — a bare
     `IndexOutOfBoundsException` from the batcher, a `ClassCastException` from
     inside `cmp_attr_quick` — into an error naming the record."
  [record]
  (letfn [(bad! [why]
            (throw (ex-info (str "Malformed dump record: " why ". Records are "
                                 "[e a v t op] with e/t integers, a a keyword ident "
                                 "(or an attribute reference), "
                                 "v non-nil and op a boolean.")
                            {:error :import/malformed-record
                             :reason why
                             :record record})))]
    (when-not (and (vector? record) (= 5 (count record))) (bad! "not a 5-element vector"))
    (let [[e a v t op] record]
      (when-not (integer? e) (bad! (str "e is not an integer: " (pr-str e))))
      ;; An attribute is normally a keyword ident. A dump that renamed an
      ;; attribute records THAT one by entity instead, so the reader can choose
      ;; the name its target needs — see `ident-timeline`. Both are well-formed;
      ;; anything else is not.
      (when-not (or (keyword? a) (mcbor/attr-ref? a))
        (bad! (str "a is neither a keyword ident nor an attribute reference: " (pr-str a))))
      (when (nil? v) (bad! "v is nil"))
      (when-not (integer? t) (bad! (str "t is not an integer: " (pr-str t))))
      (when (< (long t) (long c/tx0))
        (bad! (str "t " t " is below tx0 (" c/tx0 "); dd/datom encodes `added` in "
                   "the sign of tx, so such a t cannot mean what it says")))
      (when-not (boolean? op)
        (bad! (str "op is not a boolean: " (pr-str op)
                   " — op is read by truthiness, so a non-boolean (CBOR 0/1 from a "
                   "foreign producer) silently asserts retractions"))))))

(defn assert-codec-supported!
  "Refuse a `:compression` this version cannot write.

   `mz/supported` was documented as the READ guard — a dump naming an unknown
   codec is refused by name rather than failing inside the decoder. Writing had
   no such check, so the value reached `mz/compress-bytes`, a `case` with no
   default clause, and surfaced as `No matching clause: :zstd` from inside the
   block compressor. By then the first chunk's `.tmp` file was already on disk.

   `nil` is rejected explicitly rather than treated as \"use the default\":
   `export-db` merges its defaults BEFORE this runs, so a caller who passed
   `{:compression nil}` meaning \"whatever you normally do\" has overridden the
   default with nil, and `No matching clause: ` — with nothing after the colon —
   is the worst possible way to find that out."
  [opts]
  (when (contains? opts :compression)
    (let [v (:compression opts)]
      (when-not (contains? mz/supported v)
        (throw (ex-info (str ":compression " (pr-str v) " is not supported for writing. "
                             "This version writes " (pr-str (sort mz/supported)) ".")
                        {:error :migrate/unsupported-codec
                         :codec v
                         :supported mz/supported}))))))

(def default-batch-size
  "Datoms per `load-entities` call. One definition — it had three, two of them
   spelled `(:batch-size (merge {:batch-size 100000} opts))`."
  100000)

(def chunk-re
  "A chunk file name. The optional suffix is the compression codec's, so a dump
   directory says what it holds — `datoms-000001.cbor.gz` is a gzip file to every
   tool on the machine.

   SIX OR MORE digits, not exactly six. `chunk-name` pads to six and then lets
   the number grow, so chunk 1000000 is `datoms-1000000.cbor` — which this
   rejected while the writer happily produced it. Export succeeded and import
   failed on its own output, with \"Illegal chunk file name in manifest\".
   Unreachable at the default `:chunk-size` (it would need 10^12 datoms) but
   `:chunk-size` is a caller option, and a small one reaches it.

   Do not sort chunk files by name past that point — `datoms-1000000` orders
   before `datoms-999999` lexicographically. Nothing does: the manifest's
   `:chunks` is an ordered vector and that is the authority."
  #"^datoms-\d{6,}\.cbor(\.gz)?$")

(defn unexplained-shortfall
  "How many records a dump is missing WITHOUT an explanation, or nil.

   `:datom-count` says what was written and `:source-datom-count` what the
   database held. They may legitimately differ: an `:xform` that filters one
   tenant out of a shared database produces a smaller dump on purpose, and that
   dump carries `:transformed? true`.

   A shortfall with no xform is unaccounted-for loss. It has to be caught HERE,
   from the two counts, because every other integrity signal is derived from the
   write path and therefore agrees with a short dump: measured, a 205-datom
   database exported short to 120 produced a manifest saying 120, a matching
   semantic digest, and `verify` `:ok? true`.

   nil when the counts agree, when an xform explains the gap, or when
   `:source-datom-count` is absent — a dump written with `{:count-source? false}`
   is UNVERIFIABLE on this axis, which is not the same as verified."
  [manifest]
  (let [{:keys [datom-count source-datom-count transformed?]} (:stats manifest)]
    (when (and source-datom-count datom-count
               (not transformed?)
               (< (long datom-count) (long source-datom-count)))
      (- (long source-datom-count) (long datom-count)))))

(defn assert-format-version!
  "Refuse a manifest that is not ours, or that is NEWER than we can read.

   Its own function because both media must run it and they open a dump by
   different routes: the store medium through `assert-dump-manifest!`, the
   filesystem through `migrate/open-dump`. Spelled twice it would be enforced
   once — which is exactly how the fail-open on `:sha256` came to hold on one
   medium and not the other, and how `verify` on a filesystem dump came to
   report `:ok? true` for a format it had never seen.

   Presence used to be the whole check: the key was read for existence and its
   VALUE ignored, so a dump written by a FUTURE datahike — the one case the key
   exists to catch — was read under version-1 rules. Whatever a later version
   changes about chunk or record layout, reading it that way is a silent
   misread.

   Only NEWER is refused. An older dump stays readable; that is the promise the
   version number makes, and there is nothing below 1 to read yet."
  [manifest source]
  (when-not (contains? manifest manifest-key)
    (throw (ex-info (str "Not a datahike dump: " (pr-str source) " has a manifest with no "
                         manifest-key ", so it was not written by datahike's export.")
                    {:error :import/not-a-dump :source source
                     :manifest-keys (vec (sort (keys manifest)))})))
  (let [v (get manifest manifest-key)]
    ;; Two faults, two errors. A non-integer under the key is not a version at
    ;; all — the manifest was not written by our export — and saying "newer than
    ;; this datahike understands" would send the reader off to upgrade for
    ;; nothing.
    (when-not (int? v)
      (throw (ex-info (str "Not a datahike dump: " (pr-str source) " has " manifest-key " = "
                           (pr-str v) ", which is not a format version.")
                      {:error :import/not-a-dump :source source :found v})))
    ;; Before the version test, so the refusal names what the dump is.
    (when (= :graph-dump (get manifest :datahike.migrate/dump-kind))
      (throw (ex-info (str (pr-str source) " is a commit-graph dump (format version " v
                           ", written by export-graph-dump). Datahike 0.9 imports it; "
                           "0.8 has no graph import. Check it with verify-graph-dump.")
                      {:error :import/unsupported-format-version
                       :dump-kind :graph-dump
                       :source source
                       :found v
                       :supported format-version})))
    (when (> (long v) (long format-version))
      (throw (ex-info (str "Dump format version " v " is newer than this datahike "
                           "understands (" format-version "). Upgrade datahike to import it; "
                           "reading it under the older rules would misread the dump rather "
                           "than fail.")
                      {:error :import/unsupported-format-version
                       :source source
                       :found v
                       :supported format-version})))))

(defn assert-dump-manifest!
  "Guards that a manifest must pass before ANY chunk of it is read, on EVERY
   medium. Throws; returns nil.

   ## Why this is here and not in the filesystem reader

   These three checks existed only on the filesystem path, inside `manifest-of`
   and `open-dump`. The konserve-store path read its manifest with a bare `k/get`
   and proceeded, so every one of them was absent for exactly the deployment that
   most needs them — an S3 backup an operator cannot inspect by hand. Measured
   before the fix, on a store dump:

     * a chunk entry with `:sha256` deleted → tampered bytes imported,
       `{:datom-count 15, :verified? true, :errors []}`, and `verify` `:ok? true`.
       The same two edits to a filesystem dump threw `:import/missing-checksum`.
     * a MISSING manifest key → `k/get` returns nil, every guard no-ops on nil,
       `expected` and `live` are both 0, so the count check compared 0 against 0
       and passed. An import of nothing reported success. Since the manifest is
       written LAST as the commit marker, that is the normal shape of an export
       that died midway — not operator error.

   Keeping the rule in one medium-independent place is the point: the filesystem
   fix was written, documented, and then not carried across, and nothing failed.

   `:checksums :skip` is the only way past the hash requirement, and the caller
   warns when it is used."
  [manifest source opts]
  (when (nil? manifest)
    (throw (ex-info (str "Not a datahike dump: " (pr-str source)
                         " has no manifest. A dump's manifest is written LAST as its"
                         " commit marker, so a source without one is either not a dump"
                         " or an export that did not finish.")
                    {:error :import/not-a-dump :source source})))
  (assert-format-version! manifest source)
  (doseq [{:keys [file sha256]} (:chunks manifest)]
    (when-not (and (string? file) (re-matches chunk-re (str file)))
      (throw (ex-info (str "Dump manifest names a chunk this version will not read: "
                           (pr-str file))
                      {:error :import/bad-chunk-path :file file :source source})))
    (when (and (nil? sha256) (not= :skip (:checksums opts)))
      (throw (ex-info (str "Dump manifest has no :sha256 for chunk " (pr-str file)
                           ". Integrity checking fails CLOSED: a chunk with no declared"
                           " hash is refused rather than treated as unhashed. Pass"
                           " {:checksums :skip} to import it anyway.")
                      {:error :import/missing-checksum :file file :source source})))))

(def chunk-name
  "One spelling for both media — see `datahike.migrate.store/chunk-name`."
  mstore/chunk-name)

(defn read-manifest-map [s]
  ;; The manifest is plain EDN — no #datahike/* tags survive the move to CBOR,
  ;; but an unknown tag still degrades to a tagged-literal rather than throwing,
  ;; so a manifest written by a NEWER datahike stays readable far enough to reach
  ;; `check-capabilities!` and produce its precise refusal.
  (edn/read-string {:default (fn [t v] (tagged-literal t v))} s))

(defn codec-of
  "The compression codec a manifest declares. `:none` when absent — dumps written
   before compression existed have no such key and are stored verbatim."
  [manifest]
  (let [c (get manifest :compression :none)]
    (mz/check-supported! c)
    c))

;; ---------------------------------------------------------------------------
;; memory estimation — tell the user how much heap to give an import

(defn- round1
  "One decimal place, without `format` — which ClojureScript does not have."
  [x]
  (/ (#?(:clj Math/round :cljs js/Math.round) (* 10.0 (double x))) 10.0))

(defn- round0 [x] (#?(:clj Math/round :cljs js/Math.round) (double x)))

(defn bytes->human [b]
  (let [b (double b)]
    (cond
      (>= b 1073741824) (str (round1 (/ b 1073741824.0)) " GB")
      (>= b 1048576)    (str (round0 (/ b 1048576.0)) " MB")
      :else             (str (round0 (/ b 1024.0)) " KB"))))

(def ^:private idmap-bytes-per-entry
  "Conservative heap cost of one source->target id-map entry (boxed longs + Clojure
   persistent-map node overhead)."
  64)

(defn- max-heap
  "The runtime's heap ceiling, or nil where there is no such notion.

   JVM only, deliberately. Node reports `process.memoryUsage()` and a browser
   reports nothing comparable, and inventing a number for them would make
   `:sufficient?` a guess wearing the same name as a fact."
  []
  #?(:clj (.maxMemory (Runtime/getRuntime)) :cljs nil))

(defn estimate-from-manifest
  "Estimate from a manifest and the dump's total byte size (medium-agnostic)."
  [manifest total-bytes batch-size]
  (let [stats    (:stats manifest)
        datoms   (long (or (:datom-count stats) 0))
        entities (long (or (:max-eid stats) datoms 0))
        txs      (long (max 0 (- (long (or (:max-tx stats) c/tx0)) c/tx0)))
        ;; UNCOMPRESSED bytes per record. `total-bytes` is what is stored, which
        ;; with gzip on is ~7x smaller than what a batch or a chunk occupies in
        ;; memory; `:raw-bytes` is recorded per chunk precisely so this term does
        ;; not silently shrink when someone turns compression on. Dumps written
        ;; before `:raw-bytes` existed fall back to the stored size.
        raw-total (reduce + 0 (map (fn [c] (long (or (:raw-bytes c) (:bytes c) 0)))
                                   (:chunks manifest)))
        avg-rec  (cond
                   (and (pos? datoms) (pos? raw-total)) (/ (double raw-total) datoms)
                   (pos? datoms)                        (/ (double total-bytes) datoms)
                   :else                                64.0)
        idmap    (long (* (+ entities txs) idmap-bytes-per-entry))
        ;; a batch plus the tx-report / index-delta churn it drives (~3x)
        batch    (long (* batch-size avg-rec 3))
        ;; ...and the CHUNK held while it is decoded. `reduce-dump-records` reads
        ;; one chunk at a time, so this is a live term and it was missing: below
        ;; about a million entities it is the LARGEST of the three, which is
        ;; precisely the small-heap case the estimate exists to warn about. Taken
        ;; from the manifest's own chunk records rather than from a default,
        ;; since the dump states what it actually used. Compressed chunks also
        ;; hold the compressed copy briefly; `:bytes` covers that.
        chunk    (long (reduce max 0 (map (fn [c] (+ (long (or (:bytes c) 0))
                                                     (long (or (:raw-bytes c)
                                                               (* (or (:count c) 0) avg-rec)))))
                                          (:chunks manifest))))
        ;; What this import actually needs...
        required (long (* 1.6 (+ idmap batch chunk)))
        ;; ...and what to ASK for, which is never less than a working heap. The
        ;; floor belongs to the advice, not to the test: `:sufficient?` used to
        ;; compare the heap against `recommend`, so a three-datom import
        ;; "needed" 512 MB and any JVM below that got a stderr warning about a
        ;; dump it could import a thousand times over. A warning that fires on
        ;; trivial input is a warning people learn to ignore.
        recommend (max (* 512 1024 1024) required)
        maxheap  (max-heap)]
    (cond-> {:datoms datoms
             :entities entities
             :id-map-bytes idmap
             :batch-bytes batch
             :chunk-bytes chunk
             :required-heap-bytes required
             :required-heap (bytes->human required)
             :recommended-heap-bytes recommend
             :recommended-heap (bytes->human recommend)}
      ;; nil where the runtime has no heap ceiling to report — see `max-heap`.
      maxheap (assoc :current-max-heap-bytes maxheap
                     :current-max-heap (bytes->human maxheap)
                     :sufficient? (>= maxheap required)))))

;; ---------------------------------------------------------------------------
;; the tier-2 fingerprint: id-independent, so a dump compares to a live database

(def norm-val
  "Moved to `datahike.migrate.cbor` so `datahike.migrate.sort` can use it for
   the sort key without requiring this namespace, which drags `datahike.api`
   into a leaf. Re-exported here because it is referred by name elsewhere."
  mcbor/norm-val)
