(ns datahike.migrate
  "Robust, type-exact, verifiable export/import for datahike databases.

   The 3-arity `export-db`/`import-db` produce and consume a *type-exact* CBOR
   dump (see `doc/import-export-design.md` and `datahike.migrate.cbor`) that
   round-trips full history, every builtin value type (fixing #633), schema
   ordering (#262), the tx log (#377), and attribute-refs databases (#508)
   without re-inserting system datoms (#531).

   The dump is a CBOR sequence (RFC 8742): one datom per top-level item, no
   delimiter, encoded with boring's `:archival` profile — sorted map keys so two
   exports are byte-identical, and fixed-width floats so a `:db.type/double` does
   not come back a `Float`. An earlier iteration used EDN-lines, which existed
   only to work around clj-cbor narrowing three double values; boring removed the
   reason, and with it the base64 wrapper every binary value used to need.

   Old single-file CBOR dumps — the format released datahike wrote — are still
   READ on import; a dump is chosen by the shape of the source, not by an arity.
   Import runs through `load-entities`, which remaps entity/tx ids while
   preserving `[e a v t op]` structure — a restored db is semantically
   equivalent, never id-identical.

   NEITHER export nor import is resumable. The import's id-remap (`:migration`)
   is memory-only and dropped on reconnect, so a partial import must be recreated
   and restarted; a partial export leaves a directory with no manifest, since the
   manifest is written last as the commit marker, and is restarted the same way.
   (This used to claim export was resumable because completed chunks were
   content-addressed. They are not — they are numbered `datoms-NNNNNN`, and
   `write-chunked!` always restarts at 1.)

   A `:history? true` export resurrects retracted data — see the data-protection
   note in `import-db`/the backup guide."
  (:require [datahike.api :as api]
            [datahike.store :as dh-store]
            [datahike.writer :as dwriter]
            [datahike.constants :as c]
            [datahike.datom :as d]
            [datahike.db :as ddb]
            [datahike.db.interface :as dbi]
            [datahike.db.utils :as dbu]
            [datahike.db.transaction :as dbt]
            [datahike.schema :as ds]
            [datahike.tools :as dt]
            [datahike.gc-guard :as guard]
            [replikativ.logging :as log]
            [datahike.index.interface :as di]
            [datahike.gc-roots :as roots]
            [datahike.writing :as dwriting]
            [datahike.migrate.cbor :as mcbor]
            [datahike.migrate.ids :as ids]
            [datahike.migrate.init :as init]
            [datahike.migrate.digest :as dig]
            [datahike.array :as da]
            [datahike.migrate.compress :as mz]
            [datahike.migrate.fs :as fs]
            ;; JVM-only by nature: a legacy single-file dump can only have been
            ;; written by an old JVM datahike.
            #?(:clj [datahike.migrate.legacy :as mlegacy])
            [datahike.migrate.schema :as msch]
            [datahike.migrate.manifest :as mman
             :refer [a-ident attribute-refs? build-manifest
                     chunk-re codec-of config-must-match datom->record
                     assert-sync-supported! assert-jvm-only! assert-sizes-positive!
                     assert-codec-supported!
                     default-batch-size default-chunk-size
                     default-sync? estimate-from-manifest
                     export-records export-records-streaming
                     ident-schema manifest-key norm-val read-manifest-map
                     system-idents bytes->human]]
            [datahike.migrate.graph :as mg]
            [datahike.migrate.sort :as msort]
            [datahike.versioning :as dv]
            [datahike.migrate.store :as mstore]
            [datahike.migrate.blobs :as mblobs]
            [clojure.edn :as edn]
            [clojure.core.async :as async]
            [konserve.core :as k]
            [konserve.binary :as kb]
            #?(:clj  [konserve.utils :refer [async+sync *default-sync-translation*]]
               :cljs [konserve.utils :refer [*default-sync-translation*]
                      :refer-macros [async+sync]])
            #?(:clj  [superv.async :refer [go-try- <?-]]
               :cljs [superv.async :refer-macros [go-try- <?-]])
            ;; load-bearing on ClojureScript: `go-try-` expands into
            ;; `clojure.core.async/go`, and without this refer the compiler picks
            ;; the CLOJURE macro, whose `go-impl` walks `&env` expecting symbol
            ;; keys — cljs `&env` is the compiler map, with keyword keys.
            #?(:cljs [clojure.core.async :refer-macros [go]])))

(def ^:dynamic *import-batch-size*
  "Transactions per batch when `import-db` reads a LEGACY single-file dump.
   Has no effect on the manifest-and-chunks format, which takes `:batch-size`
   as an option instead.

   Defined here rather than beside the legacy reader it governs, and that is
   deliberate. The CHANGELOG announced this var by its fully-qualified name —
   `datahike.migrate/*import-batch-size*` ([#845]) — so this is its published
   home, and a `binding` written against that announcement must keep working.

   It cannot simply be `def`-ed in `datahike.migrate.legacy` and referred to
   here: `datahike.migrate` already requires that namespace, so the reverse
   require would be a cycle. Nor can it be aliased — an alias is a NEW var, so
   `(binding [datahike.migrate/*import-batch-size* 5] …)` would set something
   nothing reads, turning today's loud compile error into a silent no-op. So
   the var lives here and its value is passed to `import-db-legacy` as an
   argument, which is read at the call site and therefore inside the caller's
   binding scope."
  10000)

;; Public names that used to be defined here and now live in
;; `datahike.migrate.manifest`. Re-exported rather than left to `:refer`, which
;; maps a symbol into this namespace WITHOUT interning a var — so `m/format-version`
;; and `m/check-capabilities!` would have stopped resolving for anyone outside.
;; Defined below, next to `user-datom-count` which it uses; needed by the two
;; manifest-building call sites above it.
(declare with-source-count refuse-incomplete-dump!)

(def format-version mman/format-version)
(def check-capabilities! mman/check-capabilities!)

(defn- warn!
  "Operator-facing warning on stderr.

   One helper rather than two hand-written `(binding [*out* *err*] (println
   (format …)))` forms, because neither `*err*` nor `format` exists in
   ClojureScript — `console.warn` is the counterpart, and a warning that throws
   is worse than no warning."
  [msg]
  #?(:clj (binding [*out* *err*] (println msg))
     :cljs (js/console.warn msg)))

(defn- write-chunk-stream!
  "Write up to `limit` records from the (lazy) seq `records` to `f` as a CBOR
   sequence, updating the semantic-digest accumulator `dacc` and computing the
   chunk SHA-256 incrementally — memory bounded by one compression block. Returns
   [remaining-records count sha256-hex dacc' raw-bytes].

   No delimiter is written: consecutive top-level CBOR items ARE an RFC 8742
   sequence, so the framing is a property of the encoding rather than something
   this loop maintains. The same bytes feed the file, the chunk hash and the
   semantic digest, so all three agree by construction."
  [p records limit dacc codec]
  (let [md (dig/sha256-accumulator)
        sink (fs/open-sink p)
        ;; The digest is fed the RAW record bytes, before compression — see
        ;; `migrate.compress`. Records accumulate into a block and the block is
        ;; compressed as a unit, so memory is bounded by the block rather than
        ;; by the chunk, on both runtimes and with one implementation.
        flush-block! (fn [block n]
                       (when (pos? (long n))
                         (fs/write! sink (mz/compress-bytes codec (mcbor/concat-records block)))))]
    (try
      (loop [rs (seq records) c 0 da dacc block [] bn 0 raw 0]
        (if (and rs (< c limit))
          (let [bs (mcbor/encode-record (first rs))
                len (alength ^bytes bs)
                bn' (+ (long bn) (long len))
                block' (conj block bs)]
            (dig/sha256-update! md bs)
            (if (>= bn' mz/default-block-size)
              (do (flush-block! block' bn')
                  (recur (next rs) (inc c) (dig/add-record da bs) [] 0 (+ (long raw) (long len))))
              (recur (next rs) (inc c) (dig/add-record da bs) block' bn' (+ (long raw) (long len)))))
          (do (flush-block! block bn)
              [rs c (dig/sha256-finalize md) da raw])))
      (finally (fs/close-sink! sink)))))

(defn- write-chunked! [db opts dir sorted-records chunk-size progress]
  (fs/mkdirs! dir)
  (when-not (fs/directory? dir)
    (throw (ex-info (str "Could not create the dump directory " dir)
                    {:error :export/mkdir-failed :dir (str dir)})))
  (fs/restrict-perms! dir true)
  (let [codec (get opts :compression mz/default-codec)]
    (loop [ls (seq sorted-records) n 1 chunks [] dacc (dig/accumulator)]
      (if (nil? ls)
      ;; `:compression` is stamped by the WRITER, so the codec recorded is the
      ;; one that was used. See `migrate.store/write-chunks!` for why that
      ;; matters: a manifest that disagrees with the bytes reports corruption on
      ;; an intact dump.
        (let [manifest (assoc (build-manifest db (with-source-count db opts) (dig/finalize dacc) chunks)
                              :compression codec)]
          (fs/spit-text! (fs/join dir "manifest.edn") (pr-str manifest))
          (fs/restrict-perms! (fs/join dir "manifest.edn") false)
          (progress {:phase :done :datoms (:count (dig/finalize dacc))})
          manifest)
        (let [fname (mstore/chunk-name n codec)
              tmp   (fs/join dir (str fname ".tmp"))
              final (fs/join dir fname)
              [rem cnt sha dacc' raw] (write-chunk-stream! tmp ls chunk-size dacc codec)]
          (when-not (fs/rename! tmp final)
            (throw (ex-info (str "Could not move the finished chunk into place: "
                                 tmp " -> " final ". The manifest would name a file "
                                 "that is not there.")
                            {:error :export/rename-failed :from (str tmp) :to (str final)})))
          (fs/restrict-perms! final false)
          (progress {:phase :chunk :datoms cnt})
          (recur (seq rem) (inc n)
                 (conj chunks (mstore/chunk-descriptor
                               fname cnt (fs/file-size final) raw sha))
                 dacc'))))))

(defn- blob-dir
  "The directory carried blobs live in for a filesystem dump."
  [target]
  (fs/join target mblobs/dir-name))

(defn- with-blob-writer
  "Call `f` with `(fn [id bytes opts])` writing one blob into `target`'s blob
   area, releasing the medium afterwards.

   Takes a callback rather than returning the function because a store target
   has to be OPENED, and the previous shape — return a closure over an open
   store — had nowhere to close it. `blob-writer`, `blob-reader` and
   `verify-blobs` each leaked one connection per call, so an export plus an
   import plus a verify against a `{:backend ...}` config opened three stores and
   released none.

   `opts` carries `:sync?`, and it is load-bearing twice over. This used to call
   the ONE-arity `mstore/open`/`close`, which force `{:sync? true}` — so against
   a `{:backend ...}` target it could not connect on Node at all, and worse, the
   release sat in an ordinary `finally`. `f` returns a CHANNEL in async mode, so
   that `finally` fired the moment the channel was handed back, releasing the
   store before a single blob had been written. That is the same use-after-release
   `import-db` documents twenty lines below; it simply had a second home here.
   Hence the explicit close on both the success and failure path, INSIDE the go
   block, since core.async cannot park in a `finally`."
  [target opts f]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (if (mstore/store-target? target)
      (let [m (<?- (mstore/open target opts))
            res (try
                  ;; `async+sync` rather than `<??`: this closure is called from
                  ;; `mblobs/copy-out!`, which is itself async+sync, so a blocking
                  ;; take here would have pinned the whole blob path to the JVM
                  ;; even though `migrate.blobs` is portable — portability
                  ;; stopping one layer short of where it is used.
                  (<?- (f (fn [id bytes o]
                            (async+sync (:sync? o) *default-sync-translation*
                                        (go-try-
                                         (<?- (k/bassoc (:store m) (mstore/blob-key (:prefix m) id)
                                                        bytes o)))))))
                  (catch #?(:clj Exception :cljs :default) e e))]
        (<?- (mstore/close m opts))
        (if (instance? #?(:clj Throwable :cljs js/Error) res) (throw res) res))
      (let [dir (blob-dir target)]
        (when-not (fs/mkdirs! dir)
          (when-not (fs/directory? dir)
            (throw (ex-info (str "Could not create the blob directory " dir)
                            {:error :export/blob-dir-failed :dir (str dir)}))))
        ;; The filesystem writes are synchronous on both runtimes, but the shape
        ;; still has to match what `copy-out!` awaits — value in sync mode, channel
        ;; otherwise — or the async branch would await a plain value.
        (<?- (f (fn [id bytes o]
                  (async+sync (:sync? o) *default-sync-translation*
                              (go-try-
                               (let [sink (fs/open-sink (fs/join dir (str id)))]
                                 (try (fs/write! sink bytes)
                                      (finally (fs/close-sink! sink))))))))))))))

(defn- with-blob-reader
  "Call `f` with `(fn [id opts]) -> bytes-or-nil` reading blobs out of a dump,
   releasing the medium afterwards. See `with-blob-writer`, including why `opts`
   and the explicit close are load-bearing rather than tidiness."
  [source opts f]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (if (mstore/store-target? source)
      (let [m (<?- (mstore/open source opts))
            res (try
                  ;; `to-bytes` rather than a hand-rolled callback: `bget`'s handle
                  ;; has four different shapes across backends and platforms, and
                  ;; that knowledge now lives in konserve
                  ;; (replikativ/konserve#162) instead of being re-derived at every
                  ;; call site — this was one of them.
                  (<?- (f (fn [id o]
                            (async+sync (:sync? o) *default-sync-translation*
                                        (go-try-
                                         (<?- (k/bget (:store m) (mstore/blob-key (:prefix m) id)
                                                      (kb/to-bytes o) o)))))))
                  (catch #?(:clj Exception :cljs :default) e e))]
        (<?- (mstore/close m opts))
        (if (instance? #?(:clj Throwable :cljs js/Error) res) (throw res) res))
      (<?- (f (fn [id o]
                (async+sync (:sync? o) *default-sync-translation*
                            (go-try-
                             (let [f' (fs/join (blob-dir source) (str id))]
                               (when (fs/exists? f') (fs/read-bytes f'))))))))))))

(defn- tx-aligned-chunks
  "LAZY seq of chunks of `records`, each at least `n` long, never splitting a
   transaction.

   `n` is a MINIMUM: a chunk takes whole `t` runs until it reaches `n`, so it
   overshoots rather than cutting one in half. A split transaction would hand a
   sink a fragment to transact, and hand the importer's batcher — which flushes
   on `t` changing — a group it cannot recognise as complete.

   Lazy on purpose. Realizing every chunk would materialize the whole database,
   which is what `:chunk-size` exists to avoid.

   BOUNDED BY ONE TRANSACTION, NOT BY `n`. `partition-by` streams, so this holds
   one chunk at a time only while `t` VARIES. A stream whose `t` never changes —
   a database built by one large `transact`, or by `load-entities` — is a single
   `partition-by` group, and `into` materializes all of it. Measured: 3M records
   at a constant `t` OOM at -Xmx256m even when the result is consumed lazily;
   the same 3M with `t` changing every 1000 records is fine.

   Note `:max-pending` does NOT cover this. That backstop lives in the importer's
   batcher, downstream of here, so a caller who reads `import-source` rule 3 and
   sets it is not protected against this.

   Never-splitting and bounding a single transaction are in tension: one
   transaction is the unit a sink can commit, so cutting it would hand a sink a
   fragment. The bound is therefore the largest transaction, and that is the
   contract rather than an oversight."
  [records n]
  (letfn [(step [groups]
            (lazy-seq
             (when (seq groups)
               (loop [acc [] cnt 0 gs groups]
                 (if (and (seq gs) (< cnt (long n)))
                   (let [g (first gs)]
                     (recur (into acc g) (+ cnt (count g)) (next gs)))
                   (cons acc (step gs)))))))]
    (step (partition-by (fn [r] (nth r 3)) records))))

(defn- export-record-seq
  "The record stream an export writes, before it is sorted or chunked.

   Shared by `export-db` and `export-to-sink` deliberately: they differ only in
   WHERE the records go, and letting each build its own stream is how the two
   would come to disagree about `:xform` or about which builder `:sort?` selects.

   `:sort? true` uses `export-records` (unsorted; the external sort imposes the
   dump's order); `:sort? false` uses `export-records-streaming`, which is
   already in a load-safe order and needs no scratch space.

   `:xform` is applied HERE and ONLY here — before the sort and before the
   digest, so the manifest describes what the dump actually holds and counts,
   semantic digest and `:stats` all fall out of the transformed stream rather
   than needing adjustment afterwards.

   ONE instance for the whole export, so a stateful transducer sees one stream.
   It must be PURE: `:sort? false` makes two passes over `:eavt`.

   That \"one instance\" is why the application lives in one place. `export-db`
   also applied it at its call site after this helper was extracted, so every
   dump was transformed TWICE: a source of 1,2 with an incrementing `:xform`
   exported as 3,4, and the manifest, digest and `verify` all agreed with the
   wrong values because each is derived from the doubly-transformed stream. No
   test caught it because every export-`:xform` test used an idempotent
   transducer — a `take` or a `filter`.

   The motivating case is splitting one database into per-tenant dumps. Two
   things such a filter must get right, neither enforced because both are
   legitimate choices: KEEP THE SCHEMA DATOMS (a dump of data with no schema
   imports into a database that declares nothing), and expect refs OUT of the
   retained set to dangle — `import-db`'s `:check-refs?` reports those."
  [db opts]
  (cond->> (if (:sort? opts)
             (export-records db opts)
             (export-records-streaming db opts))
    (:xform opts) (sequence (:xform opts))))

(defn- sorted-record-seq
  "The record stream an export writes, sorted if `:sort?` — CREATED AT THE POINT
   OF USE, never bound to a name.

   That is not style. core.async only decomposes subforms that CONTAIN a park,
   but once a park anywhere in the enclosing form forces decomposition, EVERY
   `let`/`loop` binding in that region becomes a local inside the state machine's
   `try`, where Clojure's locals-clearing does not apply — and one read from a
   second block goes into the state array, which is never nulled. So a named
   record stream is retained for the whole go block: the entire database.

   Measured, 400k records, used heap sampled inside the block (baseline 15 MB):

       bind -> park -> consume                     63 MB
       bind -> consume SYNCHRONOUSLY -> park       63 MB   <- no park in between
       bind -> if(parking arm NOT taken) -> use    63 MB   <- untaken arm still leaks
       inlined into the arm                        15 MB
       loop parking every iteration, seq unnamed   14 MB

   Two rules follow, and both are easy to undo by accident:

     * REORDERING DOES NOT HELP. Moving the park earlier leaves the binding in
       the same decomposed region. Only having no name works.
     * A CALLEE MAY REFERENCE THE SEQ PARAMETER ONCE. `mstore/write-chunks!` and
       `write-chunked!` each mention it exactly once, in a loop init that then
       advances — safe. A second mention (a `(when (seq records) …)` guard, say)
       reintroduces the leak with no other symptom.

   `async+sync` compiles the same source to a plain `let` under `:sync? true`, so
   none of this shows on the JVM default; `default-sync?` is FALSE on
   ClojureScript, so async is the only mode there.

   ## `:xform` is applied here, and therefore once PER CALL

   Because this is called at the point of use, \"one instance for the whole
   export\" is no longer structural — it holds because only one arm of a
   `store-target?` fork runs. Do not call this twice on one export. That exact
   defect already shipped once (`:xform` applied twice, dumps transformed twice,
   invisible because every test used an idempotent transducer), which is why
   `migrate-export-xform-test` drives a STATEFUL one through every path."
  [db opts tmp-dir]
  (let [rs (export-record-seq db opts)]
    (if (:sort? opts)
      (msort/external-sort rs (:sort-buffer opts) tmp-dir)
      rs)))

(declare export-db*)

(defn export-db
  "Export a database SNAPSHOT to `target`. Pass `@conn`, not `conn` — a
   connection is refused by name rather than derefed, so which snapshot is being
   read stays visible at the call site. `d/history`, `d/as-of` and `d/since`
   views are snapshots too and are accepted.

   Writes a DIRECTORY: `manifest.edn`, `datoms-NNNNNN.cbor`, and `store-refs/`
   when the database has `:db.type/store-ref` blobs. Opts:
     :history?     false        include full history (asserts+retracts+tx entities)
     :compression  :gzip         :gzip or :none. gzip is ~7x on a real dump and
                                needs no dependency on any runtime; see
                                `datahike.migrate.compress` for why not zstd.
     :chunk-size   100000       datoms per chunk file, and therefore the import's
                                per-chunk memory (~2.7 MB of records). Same for
                                both media — see `manifest/default-chunk-size`
                                for why they were unified.
     :sort-buffer  1000000      datoms per in-memory external-sort run. The sort
                                decorates each resident record with its sort key
                                (`migrate.sort/export-order`), so a run costs the
                                records PLUS the keys — measured at 147 bytes per
                                record for string values, 194 for longs and 241
                                for `:db.type/bytes`, where the key carries the
                                value's hash as a string. At this default that is
                                ~150-240 MB on top of the window itself; lower it
                                if the export runs in a small heap. The keys are
                                freed as soon as the run is sorted, so this is the
                                sort phase's live set, not the export's.
     :sort?        true         false ⇒ no-scratch streaming order (see below)
     :progress-fn  nil          (fn [{:keys [phase datoms]}]). `:datoms` means one
                                of two things, and `:phase` says which: a
                                PER-UNIT phase (`:chunk`, `:sink-chunk`,
                                `:batch`) reports the datoms in that unit, so
                                they sum to the total; a MILESTONE phase
                                (`:normalise`, `:build-indexes`,
                                `:sink-complete`, `:done`) reports the running
                                total so far. Summing the milestones would
                                double-count.
     :xform        nil          a TRANSDUCER over `[e a v t op]` records, the
                                mirror of `import-db`'s. Applied BEFORE the sort
                                and before the digest, so the manifest describes
                                what the dump actually holds — count, semantic
                                digest and `:stats` all fall out of the
                                transformed stream rather than being adjusted
                                afterwards.

                                The motivating case is splitting one database
                                into per-tenant dumps. Two things such a filter
                                must get right, neither enforced because both are
                                legitimate choices: KEEP THE SCHEMA DATOMS (a
                                dump of data with no schema imports into a
                                database that declares nothing), and expect refs
                                OUT of the retained set to dangle —
                                `import-db`'s `:check-refs?` reports those.

                                One instance for the whole export, so a stateful
                                transducer sees one stream. It must be PURE:
                                `:sort? false` makes two passes over `:eavt`.
   `target` may be a filesystem path/dir OR a konserve store (S3 / S3-compatible /
   JDBC / mem). Returns the manifest map.

   By default ordering uses an external merge sort, so peak memory is bounded by
   :sort-buffer, independent of database size — but it spills sorted runs to local
   temp files. With `:sort? false` the export uses **no scratch at all** (for hard
   read-only / diskless targets): it streams the transactions' instants, then
   schema/tx-entity datoms, then data, in `:eavt` order straight to the target. The dump is then not in replay order and
   its manifest says so (`:sorted? false`); `import-db` sorts a history dump like
   that before replaying it, which needs scratch space on the importing side for
   a dump larger than one `:sort-buffer` window.

   The manifest is written LAST as the commit marker.

   NOTE: with :history? true this dump contains every value ever asserted,
   including retracted (\"deleted\") data — treat it as sensitive."
  ([db target] (export-db* db target {} "export-db"))
  ([db target opts]
   ;; `:xform` is NOT an option here. See `export-transformed`: the transform is
   ;; positional there precisely so that forgetting it cannot yield a complete
   ;; dump that every integrity signal then certifies as correct.
   (when (contains? opts :xform)
     (throw (ex-info (str "export-db does not take :xform — it produces a FAITHFUL dump. "
                          "Use `export-transformed`, which takes the transducer as a "
                          "required positional argument, so omitting it is an error "
                          "rather than a silent full export.")
                     {:error :migrate/xform-not-an-option :fn "export-db"})))
   (export-db* db target opts "export-db")))

(defn export-transformed
  "Export a database SNAPSHOT that is deliberately NOT a faithful copy —
   filtered to a subset, or with values redacted — through `xform`, a transducer
   over `[e a v t op]` records.

   Same as `export-db` in every other respect, and it sets `:transformed? true`
   in the manifest, which is the manifest's existing word for \"a smaller dump is
   expected here\".

   ## Why the transducer is positional, and required

   `export-db` and this function are the same machinery doing two jobs whose
   SAFE DEFAULTS POINT IN OPPOSITE DIRECTIONS:

     * a backup wants everything. More data than expected is fine; missing data
       is the failure.
     * a subset or a redaction wants less. More data than expected is a
       DISCLOSURE; that is the failure.

   As an option, the transform was omissible, and omitting it means \"no
   transform\" — so for the second job the failure mode of forgetting it was
   identical to the default behaviour. `{:xfrom …}` produced a successful
   export, a manifest saying `:transformed? false`, and `verify` saying
   `:ok? true`, over a dump holding every tenant. Every signal agreed, because
   the dump WAS a correct full backup. It just was not what was asked for.

   A positional argument cannot be misspelled, cannot be dropped by a map merge,
   and omitting it is an arity error rather than a full dump. That is the whole
   of the reason for a second entry point.

   It does NOT make a wrong transducer safe — one that keeps more than intended
   still keeps more than intended. It removes only the \"forgot it entirely\"
   path, which is the one that fails silently.

   ## Which transforms belong here, and which belong on import

   Here: anything whose omission would let data OUT that should not — filtering
   to a tenant, redacting a value in place, replacing it with a tombstone.
   The export side is the disclosure boundary; doing it on import is too late,
   because the dump already exists with the data in it.

   On `import-db`'s `:xform` instead: reshaping that should happen when data
   LANDS — renaming an attribute for a schema change, rewriting a value
   representation, splitting one record into several. Omitting those yields
   visibly un-migrated data rather than silent over-disclosure, which is why
   they do not need this treatment; and keeping them on import means the dump
   stays a faithful artifact you can re-run the transform against without
   re-exporting, with the original still intact if the transform was wrong.

   Nothing prevents a rewrite here if you want one — this takes any transducer.
   The doctrine is about where each kind is best placed, not a restriction."
  ([db target xform] (export-transformed db target xform {}))
  ([db target xform opts]
   (when-not (ifn? xform)
     (throw (ex-info (str "export-transformed needs a transducer as its third argument; got "
                          (pr-str (type xform)) ". For a faithful dump use `export-db`.")
                     {:error :migrate/xform-required :fn "export-transformed"})))
   (when (contains? opts :xform)
     (throw (ex-info "export-transformed takes the transducer positionally; drop :xform from opts."
                     {:error :migrate/xform-not-an-option :fn "export-transformed"})))
   (export-db* db target (assoc opts :xform xform) "export-transformed")))

(defn- quiet-release-root!
  "Release a root and stop its renewal without letting cleanup mask the real
   result — the store may already be closed, in which case the lease expires on
   its own and the next collector reaps it. Synchronous by design: it runs in
   positions (a go block's finally) where parking is not allowed."
  [db root-id stop-renewal!]
  (when stop-renewal! (stop-renewal!))
  (when root-id
    (try (roots/release! db root-id {:sync? true})
         (catch #?(:clj Throwable :cljs :default) e
           (log/warn :datahike/gc-root-release-failed
                     {:id root-id :error #?(:clj (.getMessage ^Throwable e) :cljs (str e))})))))

(defn- quiet-root!
  "Best-effort durable root for a long operation, with background renewal and
   loss tracking. Returns [root-id stop-renewal! lost-atom]; [nil nil nil] when
   the store cannot take one — protection then falls back to what it was (the
   guard, the floor), with a warning, rather than failing an operation that had
   no durable protection before this existed. Synchronous: called from
   positions that cannot park."
  [db kind record note]
  (try
    (let [id (roots/root! db {:kind kind :record record :note note} {:sync? true})
          lost (atom nil)]
      [id (roots/start-renewal! db id {:on-lost #(reset! lost %)}) lost])
    (catch #?(:clj Throwable :cljs :default) e
      (log/warn :datahike/gc-root-declare-failed
                {:note note :error #?(:clj (.getMessage ^Throwable e) :cljs (str e))})
      [nil nil nil])))

(defn- assert-root-kept!
  "The publish gate: a lease lost mid-operation means what the root protected
   may already be swept, and the operation must fail rather than hand back a
   result that names deleted objects."
  [lost note]
  (when-let [e (some-> lost deref)]
    (throw (ex-info (str "The GC root protecting this " note " was lost while it ran; "
                         "its data may have been swept. Re-run it.")
                    {:type :gc/root-lost :note note} e))))

(defn- export-db*
  "The shared implementation of `export-db` and `export-transformed`. `who` is
   the public name to blame in errors."
  ([db target opts who]
   (assert-sync-supported! opts)
   (assert-sizes-positive! opts)
   (msch/validate-opts! msch/ExportOpts opts who)
   (let [db       (mman/ensure-db db who)
         opts     (merge {:history? (boolean (:keep-history? (dbi/-config db)))
                          :chunk-size default-chunk-size
                          :sort-buffer 1000000
                          :compression mz/default-codec
                          :sync? default-sync?
                          :sort? true}
                         opts)
         progress (or (:progress-fn opts) (constantly nil))
         _        (assert-codec-supported! opts)]
     (async+sync
      (:sync? opts) *default-sync-translation*
      (go-try-
       (let [;; Only walk for blobs when the schema can actually have them. Two
             ;; reasons, and the second is not an optimisation:
             ;;   * `reachable-store-refs` is a full reachability mark — pointless
             ;;     when no attribute is a `:db.type/store-ref`;
             ;;   * it walks index ADDRESSES, so it requires a flushed index and
             ;;     raises "Index needs to be properly flushed before marking" on
             ;;     an unflushed in-memory db. Plenty of legitimate exports are of
             ;;     such a db (`db-with`, a `:memory` store mid-test), and those
             ;;     cannot hold in-store blobs anyway.
             ;; Pin the exported snapshot for the export's duration: an export
             ;; can read for hours, and `remove-before` retention or another
             ;; process's collector must not sweep under it. Best-effort — a
             ;; `db-with` value or an unflushed :memory db has no commit record
             ;; to pin and exports exactly as before.
             [export-root stop-export-renewal! _export-lost]
             (if-let [record (and (:store db)
                                  (try (roots/commit-record db {:sync? true})
                                       (catch #?(:clj Throwable :cljs :default) _ nil)))]
               (quiet-root! db :pin record (str who " snapshot"))
               [nil nil nil])]
         ;; Blob carriage. Planned BEFORE anything is written so the manifest can
         ;; declare it, and the bytes are written before the manifest — which is
         ;; the commit marker — so a dump that has a manifest has its blobs. Same
         ;; ordering the konserve-sync walker needs when it ships blobs ahead of
         ;; the branch head: nothing may name an object that is not there yet.
         (try
           ;; Everything from the blob PLAN on sits inside the releasing try:
           ;; the plan walks index addresses and can throw, and a throw before
           ;; the release would leave the renewal pinning this snapshot for
           ;; the process lifetime.
           (let [blob-plan (when (mblobs/schema-has-store-refs? db)
                             (<?- (mblobs/plan db (:store db) opts)))
                 opts (cond-> opts
                        (seq (:carried blob-plan)) (assoc mman/blob-plan-key blob-plan)
                        (seq (:external blob-plan)) (assoc mman/blob-plan-key blob-plan))]
             (when-let [plan (get opts mman/blob-plan-key)]
               (<?- (with-blob-writer target opts #(mblobs/copy-out! (:store db) plan % opts))))
         ;; The records to write. `:sort? true` spills sorted runs to local temp
         ;; files and k-way merges them; `:sort? false` needs no scratch at all
         ;; but cannot order a same-transaction card-one replacement, because it
         ;; makes two passes over `:eavt` instead of sorting.
         ;;
         ;; Both are portable now. The sort was JVM-only while it spoke
         ;; `java.io.File` and `java.util.PriorityQueue`; the seq-over-open-files
         ;; shape it was ALSO blamed for was never the obstacle, since every read
         ;; in the merge is a synchronous local file read and no channel op ever
         ;; occurs inside it.
             (let [tmp-dir (when (:sort? opts) (fs/temp-dir! "dh-export"))]
               (try
             ;; NOT a `write-to!` closure any more. It held the konserve write,
             ;; and a closure is exactly what the `go` state machine cannot enter
             ;; — the same rule that reshaped the importer. Inlined so the awaits
             ;; sit at statement positions.
             ;; No `sorted` binding, and no `records` binding above: BOTH arms
             ;; build their own. The store arm's park decomposes this `if`, which
             ;; promotes a shared binding for the FILESYSTEM arm too — measured,
             ;; a seq consumed in the non-parking arm is retained just the same.
             ;; Fixing only the store arm would have left write-chunked! holding
             ;; the whole dump, with nothing in the suite to notice.
                 (do
                   (if (mstore/store-target? target)
                     (let [m (<?- (mstore/open target opts))]
                       (try
                         (<?- (mstore/write-chunks! m (sorted-record-seq db opts tmp-dir)
                                                    (:chunk-size opts)
                                                    (fn [digest chunks]
                                                      (build-manifest db (with-source-count db opts) digest chunks))
                                                    progress opts
                                                    (get opts :compression mz/default-codec)))
                         (finally (<?- (mstore/close m opts)))))
                     (write-chunked! db opts target (sorted-record-seq db opts tmp-dir)
                                     (:chunk-size opts) progress)))
                 (finally
                   (when tmp-dir
                     (doseq [n (or (fs/list-names tmp-dir) [])]
                       (fs/delete! (fs/join tmp-dir n)))
                     (fs/delete! tmp-dir))))))
           (finally
             (quiet-release-root! db export-root stop-export-renewal!)))))))))

(defn export-to-sink
  "Stream a database's records into a caller-supplied SINK. **Experimental.**

   The mirror of `import-source`. Where that lets a caller supply records from
   anywhere, this lets a caller receive them anywhere — another database, a
   custom file format, a socket. `export-db` remains the way to produce a
   datahike DUMP; this is for everything that is not one.

   `sink` is

     {:open  (fn [opts]          -> ctx)
      :write (fn [ctx records]   -> ctx)
      :close (fn [ctx]           -> result)}

   `export-to-sink` returns whatever `:close` returns.

   ## What a sink gets, and what it does NOT get

   It gets the same `[e a v t op]` records `export-db` writes, in the same
   `(t, kind, e, a, op)` order, transformed by the same `:xform`.

   It does NOT get what makes a dump a dump: no manifest, no per-chunk SHA-256,
   no semantic digest, nothing `verify` can later read back. Those are properties
   of BYTES AT REST, and a sink writing into a live database has none of them to
   offer. Do not read a successful `export-to-sink` as a verified backup — it is
   a transfer, and the target defines what fidelity means. `export-db` is the
   verifiable artefact.

   ## Chunks are transaction-aligned, and `:sort? false` is REFUSED

   A chunk holds at least `:chunk-size` records and then grows to the next change
   of `t`, so a transaction is never split across two `:write` calls. That costs
   a little chunk-size overshoot and buys the property every live-target sink
   needs: a sink that transacts can transact what it is handed. `export-db`'s own
   chunking does not do this — a dump chunk is a byte-range and its reader
   reassembles the stream — so this is a property of THIS seam, not of the dump.

   `:sort? false` cannot provide it and is refused rather than silently breaking
   it. That mode uses `export-records-streaming`, which walks `:eavt`: `t`
   interleaves arbitrarily, so `partition-by` yields runs of about one record and
   a transaction lands in many chunks. Measured on a database where entity order
   and transaction order disagree, `:chunk-size 40`: `:sort? true` split nothing
   across 9 chunks, while `:sort? false` put TWO transactions in all nine. It is
   not the two-pass meta/data split alone — merging those would not fix it.

   The cost is real and worth naming: `:sort? false` exists for hard read-only
   and diskless targets, and this is the only diskless route to a non-dump
   target. A sink that does not transact per chunk — a socket, a columnar
   writer — does not need the alignment and is nonetheless refused. If that
   becomes a real need, the shape is a sink declaring `:tx-aligned? false`
   rather than dropping the guarantee for everyone.

   ## Async

   `:open`, `:write` and `:close` may all do IO and are each awaited, so under
   `:sync? false` each must return a channel. `default-sync?` is FALSE on
   ClojureScript, so that is the default there.

   `:close` is called on the FAILURE path too, and deliberately not from a
   `finally`: in async mode this function returns a channel, and a `finally`
   would fire the moment it is handed back — before a single record had been
   written. `import-db` carries the same scar, where that mistake read every
   chunk against a released store and still reported `:verified? true`.

   The three run in ONE go block, so under `:sync? false` a sink written to
   return plain values will not work and one written to return channels will not
   work under `:sync? true`. To write a sink that serves both, wrap each body the
   way this namespace does — `(async+sync (:sync? opts) *default-sync-translation*
   (go-try- …))` — and note `:open` and `:write` are handed the OPTS, so `:sync?`
   is available to them.

   `:close` is called EXACTLY ONCE, on the success and the failure path alike,
   and is handed the LATEST context — the one the last successful `:write`
   returned, not the one `:open` produced. A sink that rotates a resource through
   its context can therefore close the right one. If `:close` itself throws while
   an earlier failure is already in flight, the EARLIER failure is what surfaces;
   a broken close must not hide the reason it was reached.

   ## `:db.type/store-ref` blobs

   Warned about, not refused. The records carry blob REFERENCES and their bytes
   are not written here, because a record sink has nowhere to put them. That is
   a limitation the caller may well have already handled — copying the objects
   separately (`datahike.gc/reachable-store-refs` gives the live set), or
   targeting something where the reference is the point. `export-db` is the path
   that carries the bytes for you.

   Opts are `export-db`'s: `:history?` `:xform` `:chunk-size` `:sort-buffer`
   `:sync?` `:progress-fn`. `:compression` is ignored — nothing here writes
   bytes — and `:sort? false` is refused, see above."
  ([db sink] (export-to-sink db sink {}))
  ([db sink opts]
   (assert-sync-supported! opts)
   (assert-sizes-positive! opts)
   (when-not (and (ifn? (:open sink)) (ifn? (:write sink)) (ifn? (:close sink)))
     (throw (ex-info "A sink must supply :open, :write and :close functions."
                     {:error :export/malformed-sink :got (keys sink)})))
   ;; Before anything is read. `:sort? false` cannot keep a transaction in one
   ;; chunk — see the docstring for the measurement — and this seam's whole
   ;; contract is that a sink can transact what it is handed.
   (when (false? (:sort? opts))
     (throw (ex-info (str "export-to-sink cannot honour {:sort? false}: without the sort, "
                          "records arrive in :eavt order and a transaction is split across "
                          "many chunks, which breaks the transaction alignment a sink relies "
                          "on. Use export-db for a no-scratch export.")
                     {:error :export/sort-required})))
   (msch/validate-opts! msch/SinkOpts opts "export-to-sink")
   (let [db       (mman/ensure-db db "export-to-sink")
         opts     (merge {:history? (boolean (:keep-history? (dbi/-config db)))
                          :chunk-size default-chunk-size
                          :sort-buffer 1000000
                          :sync? default-sync?
                          :sort? true}
                         opts)
         progress (or (:progress-fn opts) (constantly nil))]
     (when (mblobs/schema-has-store-refs? db)
       (warn! (str "[datahike.migrate] this database has :db.type/store-ref attributes. The "
                   "records carry blob REFERENCES; their BYTES are not written here, because a "
                   "record sink has nowhere for them to go. Copy them yourself (see "
                   "datahike.gc/reachable-store-refs) or use export-db, which carries them "
                   "alongside the dump.")))
     (async+sync
      (:sync? opts) *default-sync-translation*
      (go-try-
       ;; `tmp-dir` stays out here so the `finally` below can clean it. It is a
       ;; path, not a stream, so naming it costs nothing.
       (let [tmp-dir (when (:sort? opts) (fs/temp-dir! "dh-export-sink"))]
         (try
           (let [ctx0   (<?- ((:open sink) opts))
                 ;; The LATEST ctx, not `ctx0`. `:write` returns a new context,
                 ;; so a sink that rotates a resource through it — a file handle,
                 ;; an open transaction — would otherwise be handed a stale one to
                 ;; close. A `loop` binding is invisible to the code that runs
                 ;; after it, hence the volatile.
                 latest (volatile! ctx0)
                 ;; A loop over tx-aligned chunks rather than a reduce: the state
                 ;; machine cannot enter a reducing closure, the same constraint
                 ;; that shaped the importer. The error comes back as a VALUE
                 ;; rather than being handled in the `catch`, because nothing may
                 ;; park there — the shape `import-db` uses for the same reason.
                 err (try
                       ;; The stream is built HERE, in the loop init, and never
                       ;; bound to a name — see `sorted-record-seq`. Creating it
                       ;; "after the park" would not be enough: the binding would
                       ;; still live in the region this go block decomposes.
                       (loop [cs  (seq (tx-aligned-chunks
                                        (sorted-record-seq db opts tmp-dir)
                                        (:chunk-size opts)))
                              ctx ctx0
                              n   0]
                         (if (nil? cs)
                           (do (progress {:phase :sink-complete :datoms n}) nil)
                           (let [chunk (first cs)
                                 ctx'  (<?- ((:write sink) ctx chunk))]
                             (vreset! latest ctx')
                             ;; THIS chunk's count, not the running total. Every
                             ;; other per-unit event (`:chunk`, `:batch`) reports
                             ;; the unit, and a caller cannot tell which it is
                             ;; getting from a bare number — one that summed
                             ;; these would have counted a 3-chunk dump six
                             ;; times. The running total is still available: it
                             ;; is what `:sink-complete` carries.
                             (progress {:phase :sink-chunk :datoms (count chunk)})
                             (recur (next cs) ctx' (+ n (count chunk))))))
                       (catch #?(:clj Exception :cljs :default) e e))
                 ;; ONCE, on both paths. Closing inside the loop's success branch
                 ;; AND in a catch would double-close whenever `:close` itself
                 ;; threw: the catch would see its own exception and run again.
                 closed (try (<?- ((:close sink) @latest))
                             (catch #?(:clj Exception :cljs :default) e {::close-failed e}))]
             (cond
               ;; A failing close must not MASK the failure that caused it.
               (some? err) (throw err)
               (and (map? closed) (contains? closed ::close-failed))
               (throw (::close-failed closed))
               :else closed))
           (finally
             (when tmp-dir
               (doseq [n (or (fs/list-names tmp-dir) [])]
                 (fs/delete! (fs/join tmp-dir n)))
               (fs/delete! tmp-dir))))))))))

;; ---------------------------------------------------------------------------
;; reading dumps

(defn- chunk-bytes
  "The UNCOMPRESSED records of a chunk file.

   Bounded by one chunk, which `:chunk-size` already bounds. Streaming inside a
   chunk was possible while chunks were stored verbatim; a compressed chunk is
   read whole because neither runtime offers a streaming synchronous gunzip, and
   the bound is the same either way."
  [p codec]
  (if (= :none codec)
    (fs/read-bytes p)
    (mz/decompress-bytes codec (fs/read-bytes p) {:file (fs/file-name p)})))

(defn- sha256-of-chunk
  "Hex SHA-256 of a chunk's RECORDS — not of the file.

   The manifest's `:sha256` is over uncompressed bytes so that the codec stays a
   transport detail (see `migrate.compress`), which means verification has to
   decompress before hashing. An uncompressed chunk streams, so a dump written
   with `:compression :none` still verifies in memory bounded by one block."
  [p codec]
  (if (= :none codec)
    (let [{:keys [pull close]} (fs/puller p)]
      (try
        (loop [acc (dig/sha256-accumulator)]
          (if-let [b (pull)]
            (recur (dig/sha256-update! acc b))
            (dig/sha256-finalize acc)))
        (finally (close))))
    (dig/sha256-hex (chunk-bytes p codec))))

(defn- validate-chunk-file [dir fname]
  (when-not (re-matches chunk-re fname)
    (throw (ex-info (str "Illegal chunk file name in manifest: " fname)
                    {:error :import/bad-chunk-path :file fname})))
  (let [f (fs/join dir fname)
        canon (fs/canonical f)
        base  (fs/canonical dir)]
    (when-not (= base (fs/parent canon))
      (throw (ex-info (str "Chunk path escapes dump directory: " fname)
                      {:error :import/bad-chunk-path :file fname})))
    f))

(defn- manifest-of
  "Return {:manifest m :legacy? bool :files [path...]} WITHOUT hashing —
   reads the manifest and validates chunk paths only. Cheap enough for estimation."
  [source]
  (let [f (str source)]
    (cond
      (fs/directory? f)
      ;; A directory that is not a dump used to surface as whatever the read
      ;; happened to throw — `FileNotFoundException` on manifest.edn for an
      ;; empty or unrelated directory, `EOF while reading` from the EDN reader
      ;; for a truncated one. Neither says what was actually wrong, and `verify`
      ;; is the call an operator makes to ask exactly that.
      (let [mf (fs/join f "manifest.edn")
            manifest (try
                       (read-manifest-map (fs/slurp-text mf))
                       (catch #?(:clj Exception :cljs :default) e
                         (throw (ex-info (str "Not a datahike dump: " f
                                              ". A dump directory contains manifest.edn and "
                                              "datoms-NNNNNN.cbor; this one has no readable "
                                              "manifest.edn.")
                                         {:error :import/not-a-dump :source f}
                                         e))))
            ;; The SAME check the store medium gets from `assert-dump-manifest!`.
            ;; Present and parseable is not enough — any EDN map got this far and
            ;; was then treated as a dump with no chunks, which `verify` reported
            ;; as intact. It also refuses a dump from a NEWER datahike, which
            ;; this arm did not: `assert-dump-manifest!` is not on the filesystem
            ;; route at all, so a version-2 dump verified `:ok? true` here while
            ;; the store medium refused it.
            _ (mman/assert-format-version! manifest f)
            files    (mapv #(validate-chunk-file f (:file %)) (:chunks manifest))]
        {:manifest manifest :legacy? false :files files})

      (not (fs/exists? f))
      (throw (ex-info (str "No dump at " f ". A dump is a DIRECTORY containing "
                           "manifest.edn and datoms-NNNNNN.cbor.")
                      {:error :import/no-such-dump :source (str f)}))

      :else
      ;; An existing non-directory: the legacy single-file format released
      ;; datahike wrote. A path that does not exist at all is caught above, so
      ;; a typo no longer reaches the legacy reader and surfaces as a bare
      ;; FileNotFoundException — the one error in this namespace that had no
      ;; `:error` key.
      {:manifest {manifest-key 0 :serialization :cbor :legacy? true}
       :legacy? true :files []})))

(defn- open-dump
  "Like `manifest-of`, but for a chunked directory dump additionally validates chunk
   paths and verifies per-chunk SHA-256 by STREAMING each file (bounded memory)
   before any import touches the database.

   `:checksums` is `:require` (default) or `:skip`.

   `:require` FAILS CLOSED, and the distinction matters more than it looks. The
   loop used to carry `:when sha256`, which skips a chunk whose manifest entry
   has no hash — so deleting one key from manifest.edn turned integrity checking
   off entirely and the dump still verified clean with corrupt bytes in it.
   Nothing this exporter writes omits a hash: `chunk-descriptor` takes one as a
   required argument and both writers always compute it. An entry without one is
   an edited or foreign manifest.

   `:skip` exists because importing a modified or hand-built dump is a real
   thing to want — filtering records, or a dump produced by another tool. It is
   spelled as a deliberate value rather than a boolean flag so it cannot arrive
   by a stray `true`, and `import-db` logs a warning every time it is used."
  ([source] (open-dump source {}))
  ([source {:keys [checksums] :or {checksums :require}}]
   (let [dump   (manifest-of source)
         chunks (:chunks (:manifest dump))
         check? (and (not (:legacy? dump)) (not= :skip checksums))]
     (when check?
        ;; FAIL CLOSED. This used to be `:when sha256`, which SKIPS a chunk whose
        ;; manifest entry has no hash — so deleting one key from manifest.edn
        ;; turned integrity checking off and `verify` still reported the dump
        ;; intact, corrupt bytes and all. Nothing datahike writes omits a hash
        ;; (`chunk-descriptor` takes it as a required argument and both writers
        ;; always compute one), so an entry without one is an edited or foreign
        ;; manifest, which is exactly the case worth refusing.
       (doseq [{:keys [file sha256]} chunks]
         (when-not sha256
           (throw (ex-info (str "Chunk " file " has no :sha256 in the manifest. "
                                "Every chunk datahike writes carries one; a manifest "
                                "missing them has been edited or was not written by "
                                "this exporter, and its contents cannot be trusted.")
                           {:error :import/missing-checksum :file file})))
         (let [cf (validate-chunk-file (str source) file)]
            ;; A chunk the manifest names and the directory does not hold is the
            ;; most ordinary corruption there is — a file lost in transfer. The
            ;; store medium has said `:import/missing-chunk` for it all along
            ;; (`store/read-chunk`), and every catch set here already lists that
            ;; error; only the throw site was missing, so on a filesystem dump it
            ;; surfaced as a raw `FileNotFoundException` from `io/input-stream`
            ;; two frames down. `verify` turned that into an exception escaping
            ;; the call an operator makes to ASK whether a backup is intact,
            ;; while the identical damage on a store came back as a finding.
            ;;
            ;; Checked HERE rather than in `validate-chunk-file`, which is also
            ;; called by `manifest-of` — including from `verify`'s own catch, to
            ;; recover a manifest for the finding. Throwing there would throw out
            ;; of the handler that exists to report this.
           (when-not (fs/exists? cf)
             (throw (ex-info (str "Missing chunk file: " file
                                  ". The manifest names it, but the dump directory "
                                  "does not hold it.")
                             {:error :import/missing-chunk :file file})))
           (when (not= sha256 (sha256-of-chunk cf (codec-of (:manifest dump))))
             (throw (ex-info (str "Checksum mismatch for chunk " file)
                             {:error :import/checksum-failed :file file})))))
        ;; A manifest that lists FEWER chunks than the directory holds is also
        ;; not a dump this exporter wrote: `:chunks []` with datoms-*.cbor files
        ;; present verified clean, because the loop above had nothing to iterate.
        ;;
        ;; NOT mirrored on the store medium, and that asymmetry is deliberate
        ;; rather than the usual filesystem-first oversight. `konserve.core/keys`
        ;; yields every TOP-LEVEL key in the store, not the keys under a prefix,
        ;; so the store equivalent would enumerate a store that commonly also
        ;; holds a live database — every index node — and on S3 that is a full
        ;; bucket listing on a call an operator may run often. The motivating
        ;; case is covered there anyway, though NOT the way this note first
        ;; claimed: it said `:chunks []` leaves `:checksums :none` and `:ok?`
        ;; refuses it — and then the fix that stopped calling a legitimately
        ;; empty dump broken removed that refusal, so the note outlived its
        ;; reason for a commit. It is `:stats :datom-count` against the digest's
        ;; `:count` that catches a manifest truncated to zero chunks; see
        ;; `stats-agree?` in `verify`. What remains uncovered is a manifest that
        ;; declares a PROPER SUBSET of the chunks present and has had its stats,
        ;; counts AND digest adjusted to match — internally consistent, and so
        ;; indistinguishable from a legitimately smaller dump. That is a
        ;; completeness question, answered at export.
       (let [declared (set (map :file chunks))
             extra    (->> (fs/list-names (str source))
                           (filter #(re-matches chunk-re %))
                           (remove declared)
                           sort vec)]
         (when (seq extra)
           (throw (ex-info (str "Dump directory holds chunk files the manifest does not "
                                "list: " (pr-str extra)
                                ". The manifest is the authority on what a dump contains, "
                                "so this one is truncated or edited.")
                           {:error :import/undeclared-chunks
                            :undeclared extra})))))
     (assoc dump :chunks-verified (if check? (count chunks) 0)))))

;; ---------------------------------------------------------------------------
;; memory estimation — tell the user how much heap to give an import

(defn- manifest-total-bytes
  "Total dump bytes from the manifest's chunk `:bytes` (present in v1 dumps); falls
   back to on-disk file sizes for a filesystem dump that predates `:bytes`."
  [manifest files]
  (let [from-manifest (reduce + 0 (keep :bytes (:chunks manifest)))]
    (if (pos? from-manifest)
      from-manifest
      (reduce + 0 (map fs/file-size (or files []))))))

(defn estimate-import-memory
  "Estimate the JVM heap an `import-db` of `source` needs, so you can size `-Xmx`
   before running it. Reads only the dump's manifest (no scan, no hashing).
   `source` may be a filesystem path/dir OR a konserve store target.

   JVM-only, for two reasons: it opens the medium synchronously (so it is
   refused by name on ClojureScript, like `verify`), and `:sufficient?` /
   `:current-max-heap` have no meaning where there is no `Runtime.maxMemory` —
   they are absent from the result there rather than nil.

   Three terms. The O(entities) id-remap map the import holds for its whole
   duration dominates ABOVE about a million entities; below that the
   `:chunk-size` worth of records held while a chunk is decoded is the largest,
   which is why it is counted rather than assumed negligible. The third is one
   `:batch-size` of records plus the tx-report churn it drives. Returns e.g.
     {:datoms .. :entities .. :id-map-bytes .. :batch-bytes .. :chunk-bytes ..
      :required-heap-bytes .. :required-heap \"180 MB\"
      :recommended-heap-bytes .. :recommended-heap \"512 MB\"
      :current-max-heap-bytes .. :current-max-heap \"512 MB\" :sufficient? bool}"
  ([source] (estimate-import-memory source {}))
  ([source opts]
   (assert-jvm-only! "estimate-import-memory" opts)
   ;; Every sibling entry point validates its sizes; this one did not, so
   ;; `{:batch-size 0}` returned a confident under-estimate — and the whole
   ;; point of this function is that an operator sizes `-Xmx` from what it says.
   (msch/validate-opts! msch/EstimateOpts opts "estimate-import-memory")
   (let [batch-size (get opts :batch-size default-batch-size)]
     (if (mstore/store-target? source)
       (let [m (mstore/open source)]
         (try
           (let [manifest (mstore/read-manifest m)]
             (estimate-from-manifest manifest (manifest-total-bytes manifest nil) batch-size))
           (finally (mstore/close m))))
       (let [{:keys [manifest files]} (manifest-of source)]
         (estimate-from-manifest manifest (manifest-total-bytes manifest files) batch-size))))))

(defn- fs-desc-id
  "A dump directory's chunk path -> the chunk's file name as the manifest
   lists it: what a resumable import's cursor identifies the chunk by, so the
   same dump moved, or named by a relative path, resumes."
  [dump]
  (zipmap (:files dump) (map :file (:chunks (:manifest dump)))))

(defn- fs-read-chunk
  "The records of ONE chunk file. The filesystem counterpart to
   `migrate.store/read-chunk` — same unit, so the importer's loop does not care
   which medium it is reading."
  [manifest file opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (mcbor/decode-records-from (chunk-bytes file (codec-of manifest))))))

(defn- reduce-dump-records
  "Reduce `rf` over every record of the dump, one CHUNK at a time.

   Memory is bounded by `:chunk-size`, which is the knob for it — see
   `estimate-import-memory`, which counts this term.

   An uncompressed chunk used to stream record by record through a pull-backed
   lazy seq, bounded by one 64 KiB block instead of one chunk. That is gone, for
   three reasons that compound:

   * It only ever applied to `:compression :none`. A compressed chunk cannot
     stream without a streaming inflater, and Node has none synchronously — so
     since gzip became the default, the streaming path was the exception.
   * A lazy seq that performs IO cannot be made async. `async+sync` compiles ONE
     source into both branches, and the async branch is a `go` block whose state
     machine does not reach inside a `lazy-seq` body — the same constraint that
     turned `migrate.store`'s `reduce` into a `loop`.
   * With the chunk default now sized for it, the saving is ~2.6 MB against
     terms measured in hundreds. It was buying a second code path.

   `rf` must be pure: it is applied inside the reduction, so IO in it would be
   invisible to the go block. This is `verify`'s path; the importer uses
   `chunk-src` directly, because its per-record work writes datoms."
  [{:keys [files manifest]} rf init]
  (let [codec (codec-of manifest)]
    (reduce (fn [acc file]
              (reduce rf acc (mcbor/decode-records-from (chunk-bytes file codec))))
            init
            files)))

;; ---------------------------------------------------------------------------
;; import

(defn- system-ids
  "How this import names system entities: `{:resolve :seed :renumbered?}`.

   A record's ids are SOURCE ids until the id mapping translates them, so a
   `#datahike/sysref` has to become a source id too. It used to become the
   TARGET's eid, seeded `{eid eid}` into the mapping — which put target ids into
   the source id space. Wherever the two databases number their system entities
   differently, a source USER entity that shares a number with a target system
   entity was then mapped onto it. Every attribute-refs database created before
   the system schema last grew is such a source: its user ids start where the
   current system schema still runs.

     :resolve    ident -> the id a record carries for that system entity
     :seed       {that id -> the target's eid}, merged into the id mapping
     :strict?    the seed is the source's own numbering, so a system id it does
                 not cover is an error rather than a target id
     :overlaps?  some target system entity is not a system entity in the source,
                 i.e. its id may be a source USER id; preserving source ids would
                 then collide with it. Conservative: a source that numbers the
                 same system ids differently is still safe, and is not flagged.

   A source that does not declare its numbering (`:system-idents`) keeps the old
   behaviour: target ids, seeded to themselves."
  [db source-idents]
  (when-not (every? integer? (keys source-idents))
    (throw (ex-info ":system-idents must map integer source ids to idents."
                    {:error :import/bad-system-idents
                     :keys (vec (remove integer? (keys source-idents)))})))
  (cond
    (not (attribute-refs? db))
    {:resolve #(dbi/-ref-for db %) :seed nil :strict? false :overlaps? false}

    (empty? source-idents)
    {:resolve #(dbi/-ref-for db %)
     :seed (into {} (map (fn [e] [e e])) (dbi/-system-entities db))
     :strict? false
     :overlaps? false}

    :else
    (let [source (into {} (map (fn [[e i]] [(long e) i])) source-idents)
          by-ident (into {} (map (fn [[e i]] [i e])) source)]
      {:resolve (fn [ident]
                  (let [e (get by-ident ident)]
                    (when (or (nil? e) (nil? (dbi/-ref-for db ident)))
                      (throw (ex-info (str "The dump refers to system entity " ident
                                           ", which "
                                           (if (nil? e)
                                             "its manifest's :system-idents does not list."
                                             "this database does not have."))
                                      {:error :import/unknown-system-entity
                                       :ident ident})))
                    e))
       ;; idents only, not `-ref-for`: that warns for each ident this target
       ;; lacks, and a newer source naming one is only an error if a record
       ;; actually uses it
       :seed (let [target (into {} (map (fn [[e i]] [i e])) (system-idents db))]
               (into {} (keep (fn [[e i]] (when-let [t (get target i)] [e t]))) source))
       :strict? true
       :overlaps? (not-every? #(contains? source %) (keys (system-idents db)))})))

(defn- resolve-sysrefs
  "Replace any SysRef value in a record with the id `system-ids` gives it."
  [sids record]
  (let [v (nth record 2)]
    (if (mcbor/sysref? v)
      (assoc record 2 ((:resolve sids) (:ident v)))
      record)))

(defn- refuse-preserve-renumbered!
  "`:eids :preserve` keeps source ids, so it cannot be right for a source whose
   system entities are numbered differently: its user ids overlap the target's
   system entities."
  [sids]
  (when (:overlaps? sids)
    (throw (ex-info (str ":eids :preserve cannot import this dump: it numbers its system"
                         " entities differently from this database, so its entity ids"
                         " overlap this database's system entities. Use :eids :allocate.")
                    {:error :import/preserve-renumbered-system}))))

(defn- resolve-attr-refs
  "Replace an `AttrRef` in a record's attribute slot with the ident this TARGET
   needs, using the dump's `:ident-timeline`.

   The dump records a renamed attribute by ENTITY precisely so that this choice
   is the reader's. There are two right answers and which one is right depends on
   how the target stores an attribute:

     :attribute-refs? true    PERIOD-CORRECT — the name in force when the datom
                              was written. The target resolves that ident to its
                              own attribute entity, and it is installed by then
                              BY CONSTRUCTION: the name a datom carries is the one
                              asserted at the latest t0 <= t (t0 < t for a
                              retraction, which is replayed before the schema
                              records of its transaction), and that assertion
                              is replayed first. Naming it with the FINAL ident is
                              exactly the bug — the importer meets a datom before
                              its name exists.

     :attribute-refs? false   FINAL — the target stores the KEYWORD in the datom,
                              so a period-correct name would split the attribute
                              across both names, which is the outcome
                              `validate-ident-renames!` refuses on the live path.
                              Flattening keeps every datom under one name and the
                              database queryable; what is lost is the rename as an
                              EVENT, which a keyword-attribute database cannot
                              represent at all.

   A dump with no renamed attribute carries no timeline and no `AttrRef`, so this
   is a `nth` and a type check on that path."
  [db timeline record]
  (let [a (nth record 1)]
    (if-not (mcbor/attr-ref? a)
      record
      (let [e (:eid a)
            entries (get timeline e)
            t (nth record 3)
            ident (if (:attribute-refs? (dbi/-config db))
                    ;; a retraction removes a value written before its
                    ;; transaction, and is replayed before that transaction's
                    ;; schema records (`sort/sort-key`): it carries the name in
                    ;; force before a rename in the same transaction
                    (or (when (and (false? (nth record 4)) (number? t))
                          (mman/ident-at timeline e (dec t)))
                        (mman/ident-at timeline e t))
                    (second (last entries)))]
        (when (nil? ident)
          (throw (ex-info (str "The dump names attribute entity " e
                               " by reference, but its ident timeline does not cover"
                               " transaction " t ". The dump is inconsistent"
                               " with its own manifest.")
                          {:error :import/unresolvable-attr-ref
                           :attribute-entity e :t t
                           :timeline entries})))
        (assoc record 1 ident)))))

(defn- user-datom-count
  "Count user-transaction datoms (tx > tx0), i.e. everything an export writes. With
   `history?` the full temporal set is enumerated, matching a :history? true dump."
  ([db] (user-datom-count db false))
  ([db history?]
   ;; netted like the export itself: a same-transaction pair the dump does
   ;; not carry is not a record it lost
   (count (filter #(> (d/datom-tx %) c/tx0) (mman/export-datoms db history?)))))

(defn- imported-datom-count
  "Count user-transaction datoms (tx > tx0) as the database holds them, for an
   import to compare with the records its source declares. NOT netted like
   `user-datom-count`: replay writes one datom per record, a same-transaction
   pair included, and a source may carry such pairs — a record source, or a dump
   written before the export netted them. Netting only this side counted fewer
   datoms than records and failed a complete import."
  [db history?]
  (let [src (if history? (api/history db) db)]
    (count (filter #(> (d/datom-tx %) c/tx0) (api/datoms src :eavt)))))

(defn- with-source-count
  "Add an INDEPENDENT witness of how much the source held.

   Every other integrity field — `:datom-count`, the semantic digest — is derived
   from what was WRITTEN, so a dump that lost records agrees with itself perfectly
   and `verify` passes it. Measured: a 205-datom database exported short to 120
   produced a manifest saying 120, and `verify` returned `:ok? true`.

   `db` is an immutable value, so counting it after the write is the same count as
   before. It costs one extra index scan; `{:count-source? false}` skips it and
   records nil — \"unknown\", which an importer must treat as unverifiable rather
   than as agreement."
  [db opts]
  (cond-> opts
    (not (false? (:count-source? opts)))
    (assoc :source-datom-count (user-datom-count db (boolean (:history? opts))))))

(defn- refuse-incomplete-dump!
  "Refuse a dump that holds fewer records than its source held, with no `:xform`
   recorded to explain it.

   Called by BOTH import media. It was written for one of them first, and the
   filesystem dump sailed straight through — the same shape as the `:sha256`
   fail-closed rule, which was written for the filesystem, documented, and not
   carried across to the store. That is what a `store-target?` fork costs each
   time (see the open item on collapsing them into one medium seam)."
  [manifest opts]
  (when-let [missing (and (not (:allow-partial? opts))
                          (mman/unexplained-shortfall manifest))]
    (throw (ex-info
            (str "Dump is incomplete: it holds "
                 (get-in manifest [:stats :datom-count])
                 " records but its source held "
                 (get-in manifest [:stats :source-datom-count])
                 " — " missing " unaccounted for, and no :xform was recorded to"
                 " explain the difference. This is what a partially-written export"
                 " looks like. Re-export, or pass `:allow-partial? true` to import"
                 " it anyway.")
            {:error :import/incomplete-dump
             :missing missing
             :stats (:stats manifest)}))))

(defn- has-user-datoms?
  "Does `db` hold any user-transaction datom? Stops at the FIRST one.

   `user-datom-count` walks the entire `:eavt` index and boxes a lazy seq of
   Datoms to answer this. That is free on an empty target — which is the only
   kind `import-db` used to accept — and becomes the dominant cost of a small
   import the moment `:merge? true` allows a populated one: a full, cold-cache
   index read before a single datom is written."
  [db]
  (boolean (some #(> (d/datom-tx %) c/tx0) (api/datoms db :eavt))))

(defn- await-writer
  "Wait for writer promise `p` — sync or async per `opts`, bounded by
   `:writer-timeout-ms` when given. `async+sync`.

   The bound exists because a writer can fail without answering — a JVM `Error`
   lost inside the commit pipeline's go blocks never reaches the callback, and
   the caller's wait then never returns. An import that runs for hours should
   fail loudly instead, with `:writer/timeout`. The clock covers the whole
   wait, INCLUDING time queued behind other transactions on the same
   connection; size it for that.

   A timeout does NOT mean the write was dropped: it may still be queued, and
   land later. So the promise is recorded in `opts`'s `::pending-write` atom,
   and the callers' cleanups (`release-when-landed!`) keep their GC protection
   until it resolves. Nothing in this process can make that write safe to
   ignore: `release` does not wait for a commit in flight, so a reconnect can
   be overwritten by it. The error says what is safe — wait for the write, or
   restart the process.

   A JVM `Error` from the writer is raised wrapped (`dt/error->ex-info`) on
   both paths, so the import classifies it as `:import/apply-failed` instead of
   letting a bare `Error` escape every `Exception` handler on the way out.

   Unbounded by default — a slow but healthy commit must not be cut off by a
   guess."
  [p opts what]
  (let [ms (:writer-timeout-ms opts)
        timeout! (fn []
                   (when-let [a (::pending-write opts)] (reset! a p))
                   (throw (ex-info (str "The writer did not answer within " ms " ms (" (name (:op what))
                                        "; the wait includes queueing behind other transactions). "
                                        "It may have died on an Error, or still be working: the write "
                                        "in flight may yet land. The import is stopped. Do not write "
                                        "to this database again until the writer that owns it has "
                                        "stopped: releasing the connection does not stop a commit in "
                                        "flight, and a late one can replace newer commits. With a local "
                                        "writer, restart this process; with a remote one (kabel), the "
                                        "server's writer holds the batch and must be stopped or drained "
                                        "there. Then retry into a fresh target.")
                                   (merge {:error :writer/timeout :timeout-ms ms} what))))]
    (async+sync
     (:sync? opts) *default-sync-translation*
     (go-try-
      #?(:clj (if (:sync? opts)
                (try
                  (if ms
                    (let [v (deref p ms ::timeout)]
                      (if (= ::timeout v) (timeout!) v))
                    @p)
                  ;; `deref` rethrows a delivered `Error` as itself; wrap it so
                  ;; it is classified like the channel side's (see
                  ;; `dt/throwable-promise`).
                  (catch Error e (throw (dt/error->ex-info e))))
                (if ms
                  (let [[v port] (async/alts! [p (async/timeout ms)])]
                    (if (= port p) v (timeout!)))
                  (async/<! p)))
         ;; ClojureScript has no blocking deref, and `:sync? true` is refused
         ;; there by `assert-sync-supported!` at the entry points.
         :cljs (if ms
                 (let [[v port] (async/alts! [p (async/timeout ms)])]
                   (if (= port p) v (timeout!)))
                 (async/<! p)))))))

(defn- release-when-landed!
  "Run `release!` — the cleanup that drops an import's GC protection — now, or,
   if a wait on the writer timed out (`await-writer`), once that write resolves.

   A timed-out write may still be queued. Releasing the guard and the root while
   it can land lets a concurrent collector delete what it is about to name: the
   late commit then points the head at swept nodes. If the writer never answers
   at all, the protection stays until the process ends (the guard) or the lease
   lapses after the connection is released (the root)."
  [opts release!]
  (if-let [p (some-> (::pending-write opts) deref)]
    (async/take! p (fn [_] #?(:clj (future (release!)) :cljs (release!))))
    (release!)))

(defn- load-batch!
  "One `load-entities` call, awaited. `async+sync`: yields the tx-report in sync
   mode, a channel of it otherwise.

   Its own function because the await must sit where the `go` block can SEE it —
   a helper that awaited on the caller's behalf would be a closure, and the go
   state machine does not reach inside one.

   `api/load-entities` returns a datahike promise, which on the JVM implements
   BOTH `IDeref` and core.async's `ReadPort` (`datahike.tools/throwable-promise`)
   and on ClojureScript is a `promise-chan`. So the same object can be `@`-ed or
   parked on; the only platform difference is that cljs has no blocking deref,
   and `:sync? true` is refused there at the public entry points."
  ([conn batch migration opts] (load-batch! conn batch migration opts nil))
  ([conn batch migration opts cursor]
   (async+sync
    (:sync? opts) *default-sync-translation*
    (go-try-
    ;; `load-entities-migrating` rather than `api/load-entities`, because the id
    ;; mapping travels WITH the call and `load-entities` is a published 2-arity
    ;; function — widening it in place would have changed a public contract for
    ;; the sake of an internal one. The tx-report carries the UPDATED mapping
    ;; back out; see `transact-entities-directly` for why it does not live on
    ;; the database value.
    ;; `cursor` (a resumable import only) is a function of the batch's
    ;; resulting mapping; the writer applies it and stores the result in the
    ;; commit's `:meta`. See `run-import*`, "Resuming".
     (let [p (if cursor
               (dwriter/load-entities-migrating conn batch migration cursor)
               (dwriter/load-entities-migrating conn batch migration))
           r (<?- (await-writer p opts {:op :load-entities :batch-size (count batch)}))]
      ;; A JVM `Error` the writer delivered used to arrive here as a VALUE:
      ;; superv.async rethrows only `Exception`s (#971). `throwable-promise`
      ;; now wraps it on the channel side and `await-writer` on the deref side,
      ;; so this is a backstop. It throws an `ex-info`, never the raw `Error`:
      ;; `go-try-` catches only `Exception`, and a raw `Error` thrown here would
      ;; kill the go block and close its channel empty.
       (when (instance? #?(:clj Throwable :cljs js/Error) r)
         (throw #?(:clj (dt/error->ex-info r) :cljs r)))
      ;; nil is left to the callers' `delivered!`; anything else without the
      ;; `:db-after` and `:migration` a batch report carries (a `false`, an
      ;; empty map) is not a batch that applied either
       (when (and (some? r) (not (and (map? r) (contains? r :db-after) (contains? r :migration))))
         (throw (ex-info (str "The writer answered a batch with " (pr-str r) " instead of a report.")
                         {:error :writer/malformed-reply :reply r})))
       r)))))

(defn- verification-result
  "Decide, ONCE, whether an import verified — for both import paths.

   It was decided twice, and the two disagreed on the case that matters. Given a
   source declaring no record count, the streaming path threw
   `:import/verify-failed` (\"datom count mismatch\", comparing `live` against
   `(- 0 dropped)` — a mismatch that says nothing about the data), while the
   index-build path had `(or (nil? (:expected-count source-meta)) …)` and
   returned **`:verified? true`**. Same input, one fails closed with a false
   description, the other certifies. Measured on both.

   `:verified?` alone could not express any of this. It is `true` / `false` /
   `nil`, and `nil` covered THREE unrelated situations — verification was
   switched off, nothing to compare against, or `:collect` swallowing the
   result — all of which read, in a report otherwise full of successes, as
   \"fine\". So the report now also carries `:verification`, which says which:

     {:status :ok | :failed | :skipped | :unavailable
      :expected N :actual N :missing K :reason kw}

   `:verified?` keeps its old shape and meaning for callers that test it as a
   boolean — deliberately NOT widened to a keyword, since `:not-checked` would
   be TRUTHY and every `(if (:verified? rep) …)` in the wild would start reading
   an unchecked import as a verified one.

   Throws unless `:on-error :collect`, whose contract is to report rather than
   abort."
  [{:keys [verify? source-count dropped live on-error]}]
  (let [collect? (= :collect on-error)]
    (cond
      (not verify?)
      {:verified? nil :verification {:status :skipped :actual live}}

      (nil? source-count)
      (let [v {:status :unavailable :reason :no-source-count :actual live}]
        ;; Fail CLOSED, like the streaming path did — but saying the true thing.
        ;; "The source declares no count" is not "the counts disagree", and an
        ;; operator sent to inspect a dump over the latter is being sent to
        ;; inspect an artefact that may be perfectly intact.
        (when-not collect?
          (throw (ex-info (str "Cannot verify this import: the source declares no record "
                               "count, so there is nothing to compare the "
                               live " restored datoms against. Pass {:verify? false} "
                               "to import without this check.")
                          {:error :import/verify-unavailable
                           :live-count live
                           :verification v})))
        {:verified? nil :verification v})

      :else
      (let [expected (- (long source-count) (long dropped))
            ok? (= expected (long live))
            v (cond-> {:status (if ok? :ok :failed)
                       :expected expected :actual live}
                (not ok?) (assoc :missing (- expected (long live))))]
        (when (and (not ok?) (not collect?))
          (throw (ex-info (str "Post-import verification failed: the source declares "
                               source-count " record(s), " dropped " were dropped by "
                               ":xform, so " expected " datom(s) were expected and "
                               live " are present. Either the source holds less than it "
                               "declares or the import did not apply everything it read.")
                          {:error :import/verify-failed
                           :dump-count source-count
                           :dropped-by-xform dropped
                           :expected-count expected
                           :live-count live
                           :verification v})))
        {:verified? ok? :verification v}))))

#?(:clj
   (defn- legacy-import-report
     "The report map for a LEGACY single-file import, from the facts
      `import-db-legacy` hands back.

      `import-db` returns one shape whatever it was given. It used to return the
      report map for a manifest-and-chunks dump and the final `TxReport` for a
      legacy one — two types from one function, while the docstring promised the
      map unconditionally.

      IT IS NOT VERIFIED, and says so rather than manufacturing a check.

      The obvious move is to compare records decoded against datoms present
      afterwards. It does not work, and how it fails is instructive: the two are
      not the same quantity. Measured on the 44-record golden fixture, a
      faithful import leaves 45 — the legacy path replays through `api/transact`,
      which stamps its OWN `:db/txInstant`, one per batch. So a correct restore
      does not satisfy `records = datoms`, and the expectation that would
      satisfy it (`records + batches`) is derived from the import's own
      behaviour: an integrity signal computed from the write path, which is the
      defect class this seam exists to avoid.

      Nor would the count be independent. A manifest records what the EXPORTER
      counted; decoding a legacy dump says only what is in the bytes just read,
      so a truncated dump agrees with itself.

      So `:verification` is `{:status :unavailable :reason :legacy-format}` and
      `:verified?` is nil — NOT CHECKED, which is what happened.
      `verification-result`'s own `:unavailable` branch is deliberately not
      reused: it THROWS, because there a source that should declare a count did
      not, which is suspicious. Here the format never had the concept and no
      operator can supply it. `verify` is the tool that inspects a legacy dump,
      and says the same thing in the same words.

      Keys absent by construction are absent rather than nil-filled:
      `:transformed?`/`:dropped` need an `:xform` this path does not support,
      `:eid-range`/`:id-map-size` need the id machinery it does not use, and
      `:max-tx-drift` needs a source max-tx no legacy dump records."
     [conn {:keys [record-count tx-count]} opts]
     ;; The TEMPORAL set where the target has one: a legacy `export-db` wrote
     ;; `(api/history db)` whenever the source kept history, and the format
     ;; carries no flag saying whether it did, so counting only current datoms
     ;; would undercount a history dump. Conditional because `api/history`
     ;; THROWS on a database without a temporal index — "history is only allowed
     ;; on temporal indexed databases" — which an unconditional `true` turned
     ;; into an uncaught exception on every `:keep-history? false` import.
     (let [live (user-datom-count @conn (boolean (:keep-history? (:config @conn))))]
       (cond-> {:datom-count live
                :tx-count tx-count
                :max-tx (:max-tx @conn)
                :verified? nil
                :verification (if (get opts :verify? true)
                                {:status :unavailable :reason :legacy-format
                                 :actual live :records-read record-count}
                                {:status :skipped :actual live})
                :errors []}
         (:merge? opts) (assoc :merged? true)))))

(def ^:private record-fault-namespaces
  "Error namespaces that mean *datahike judged this datom*.

   `:on-error :collect`'s contract is to survive a bad RECORD and name it. That
   is only meaningful for failures a record can be responsible for, and these
   are the namespaces datahike uses to say so — `:transact/unique`,
   `:transact/schema`, `:entity-id/missing`, `:lookup-ref/syntax`,
   `:import/malformed-record`, and their siblings.

   A whitelist rather than a blacklist of infrastructure errors, because the two
   fail in opposite directions. An unrecognised INFRASTRUCTURE error under a
   blacklist would be collected — the store blamed on the data, silently, which
   is the bug this exists to stop. An unrecognised DATA error under this
   whitelist aborts the import with the original exception as the cause: noisier
   than it needs to be, and nothing is hidden or misattributed."
  #{"transact" "entity-id" "lookup-ref" "retract" "search" "schema" "import" "db"})

(defn- record-fault?
  "Whether `ex` is a failure the offending record can be held responsible for."
  [ex]
  (let [e (dt/ex-error ex)]
    (and (keyword? e) (contains? record-fault-namespaces (namespace e)))))

(defn- abort-not-a-record-fault!
  "Refuse to file a systemic failure as a bad datom.

   Measured before this existed: an `IOException` out of `writing/commit!` under
   `:on-error :collect` killed the writer, after which the narrowing retry
   attempted every remaining datom individually against a dead one and filed all
   74 as `:import/corrupt-datom` — the first of them a `:db/txInstant` the
   EXPORTER wrote. `import-db` then returned normally with 10 of 84 datoms
   restored, and the only signal was `:verified? false`.

   Two things were wrong and both are fixed by stopping here: the datoms were
   blamed for the store, and the narrowing did 74 pointless writes against a
   writer that could not accept any of them."
  [ex context]
  (throw (ex-info (str "Import aborted: the failure is not attributable to any "
                       "record, so :on-error :collect cannot survive it — "
                       (ex-message ex))
                  (merge {:error :import/apply-failed
                          :cause-error (dt/ex-error ex)}
                         context)
                  ex)))

(defn- collect-apply!
  "Apply a tx-aligned batch under :on-error :collect. Fast path applies the whole
   batch; on failure it narrows to per-transaction, then per-datom, so exactly the
   offending datoms are recorded and skipped while everything else still lands
   (id-consistency holds because the :migration id-map persists in the db value
   across load-entities calls).

   The narrowing retry is safe because a FAILED load-entities call applies
   nothing: the writer's transaction loop builds the new db value purely and only
   a successful result reaches the commit queue / `(reset! connection ...)` — on
   Exception it recurs with the old db (src/datahike/writer.cljc:105-112, commit
   at :140-143). So re-attempting a tx/datom after a failed batch cannot
   double-apply anything. Returns the errors collected.

   ## Why this is shaped the way it is

   The narrowing used to live INSIDE the `catch`: catch the batch failure, then
   `mapcat` over transactions retrying each, then `reduce` over datoms retrying
   each. Neither survives the move to async, for two independent reasons —
   core.async cannot park inside a `catch`, and `mapcat`/`reduce` bodies are
   closures the `go` state machine does not enter.

   So each attempt now records only WHETHER it succeeded, and every retry happens
   outside the handler in a `loop`. Behaviour is identical; the shape is one the
   async branch can compile."
  [conn batch migration progress opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    ;; Each successful call yields an updated mapping; a FAILED one yields
    ;; none, because the writer returns the old db and allocates nothing.
    (let [r0 (try {:rep (dt/delivered! (<?- (load-batch! conn batch migration opts))
                                       {:op :load-entities :batch-size (count batch)}
                                       "a batch was applied but the writer returned no report")}
                  (catch #?(:clj Exception :cljs :default) e {:ex e}))
          rep (:rep r0)]
      ;; Checked BEFORE narrowing, not after. Narrowing a systemic failure costs
      ;; one write per datom against something that cannot accept any of them,
      ;; and then reports each as corrupt.
      (when (and (:ex r0) (not (record-fault? (:ex r0))))
        (abort-not-a-record-fault! (:ex r0) {:batch-size (count batch)}))
      (if rep
        (do (progress {:phase :batch :datoms (count batch)})
            {:errors [] :migration (:migration rep)})
        (loop [groups (seq (partition-by #(nth % 3) batch)) errs [] m migration]
          (if (nil? groups)
            {:errors errs :migration m}
            (let [tx-group (vec (first groups))
                  ;; `delivered!` here and below as on the first attempt: a
                  ;; retry the writer answers with nothing is not a retry that
                  ;; applied, and it is not a bad record either.
                  rt (try {:rep (dt/delivered! (<?- (load-batch! conn tx-group m opts))
                                               {:op :load-entities :tx-size (count tx-group)}
                                               "a batch was applied but the writer returned no report")}
                          (catch #?(:clj Exception :cljs :default) e {:ex e}))
                  tx-rep (:rep rt)]
              (when (and (:ex rt) (not (record-fault? (:ex rt))))
                (abort-not-a-record-fault! (:ex rt) {:tx (nth (first tx-group) 3)
                                                     :tx-size (count tx-group)}))
              (if tx-rep
                (recur (next groups) errs (:migration tx-rep))
                (let [[errs' m'] (loop [ds (seq tx-group) errs errs m m]
                                   (if (nil? ds)
                                     [errs m]
                                     (let [d (first ds)
                                           r (try {:rep (dt/delivered!
                                                         (<?- (load-batch! conn [d] m opts))
                                                         {:op :load-entities :datom d}
                                                         "a batch was applied but the writer returned no report")}
                                                  (catch #?(:clj Exception :cljs :default) e {:ex e}))]
                                       (when (and (:ex r) (not (record-fault? (:ex r))))
                                         (abort-not-a-record-fault! (:ex r) {:datom d}))
                                       (recur (next ds)
                                              (if-let [ex (:ex r)]
                                                ;; `dt/ex-error`, not `(:error (ex-data ex))`:
                                                ;; the writer boundary wraps twice, so the
                                                ;; latter is nil even for a `:transact/unique`
                                                ;; that said exactly what was wrong — which is
                                                ;; how every collected error came back labelled
                                                ;; `:import/corrupt-datom`.
                                                (conj errs {:error (or (dt/ex-error ex) :import/corrupt-datom)
                                                            :datom d :message (ex-message ex)})
                                                errs)
                                              (if (:ex r) m (:migration (:rep r)))))))]
                  (recur (next groups) errs' m')))))))))))

(defn- flush-batch!
  "Apply one tx-aligned batch via load-entities. Under :on-error :abort a failure
   throws; under :collect the offending datoms are skipped and returned as errors
   (per-datom granularity, see `collect-apply!`)."
  ([conn batch on-error migration progress opts]
   (flush-batch! conn batch on-error migration progress opts nil))
  ([conn batch on-error migration progress opts cursor]
   (async+sync
    (:sync? opts) *default-sync-translation*
    (go-try-
     (if (seq batch)
       (if (= :collect on-error)
         (<?- (collect-apply! conn batch migration progress opts))
        ;; the failure is captured and RETHROWN outside the handler: core.async
        ;; cannot park inside a `catch`, and the throw has to follow the await
         (let [r (try {:rep (<?- (load-batch! conn batch migration opts cursor))}
                      (catch #?(:clj Exception :cljs :default) e {:ex e}))]
           (if-let [ex (:ex r)]
            ;; `:import/corrupt-datom` only when the failure IS about a record.
            ;; The old spelling was `(merge (ex-data ex) {:error :import/corrupt-datom})`,
            ;; which stamps that label over whatever the failure actually said —
            ;; and since the writer boundary leaves `(ex-data ex)` empty, that
            ;; label was ALWAYS the answer. A store outage aborted the import
            ;; with `:error :import/corrupt-datom`, sending an operator to look
            ;; at their dump.
             (throw (if (record-fault? ex)
                      (ex-info (str "Import aborted: " (ex-message ex))
                               (merge (ex-data ex) {:error :import/corrupt-datom
                                                    :cause-error (dt/ex-error ex)})
                               ex)
                      (ex-info (str "Import aborted: " (ex-message ex))
                               (merge (ex-data ex) {:error :import/apply-failed
                                                    :cause-error (dt/ex-error ex)
                                                    :batch-size (count batch)})
                               ex)))
            ;; A nil `rep` has no `:ex`, so without this the batch reports SUCCESS
            ;; — `progress` fires with its full count and `:migration` becomes
            ;; nil, which restarts the id map and leaves DANGLING REFS in the
            ;; restored database. Guarded outside the `try` so it is not
            ;; misfiled as `:import/corrupt-datom`: the datoms were fine, the
            ;; writer did not answer.
             (let [rep (dt/delivered! (:rep r)
                                      {:op :load-entities :batch-size (count batch)}
                                      "a batch was applied but the writer returned no report")]
               (progress {:phase :batch :datoms (count batch)})
               {:errors [] :migration (:migration rep)
                ;; What the next batch's cursor expects the head to hold: the
                ;; :max-tx the writer put in the cursor it committed, taken
                ;; from THIS batch's own database. Not `(:max-tx (:db-after
                ;; rep))`: the writer group-commits, and hands every report in
                ;; a group the group's final database — an ordinary
                ;; transaction committed after this batch in the same group
                ;; would become the expectation, and the next compare-and-set
                ;; would pass over it.
                :max-tx (get-in (:db-after rep) [:meta :datahike.import/cursor :max-tx])}))))
       {:errors [] :migration migration})))))

(defn- config-compat! [manifest conn]
  (let [tgt (dbi/-config @conn)
        src (:source-config manifest)
        ;; A history dump needs a target that keeps history, whatever its
        ;; config says. A manifest without `:keep-history?` (or with a false
        ;; one) passed the check below, and the import committed into a
        ;; historyless target before failing on the history it could not
        ;; count.
        src (cond-> src (:history? manifest) (assoc :keep-history? true))]
    (doseq [k config-must-match]
      (when (and (contains? src k) (not= (get src k) (get tgt k)))
        (throw (ex-info (str "Config mismatch on " k
                             ": dump=" (get src k) " target=" (get tgt k))
                        {:error :import/config-mismatch :key k
                         :expected (get src k) :actual (get tgt k)}))))))

(defn- import-cursor
  "The resumable-import cursor the head commit of `db` carries, or nil. Written
   by every batch of a `:resume? true` import, atomically with that batch's
   datoms (see `run-import*`, \"Resuming\")."
  [db]
  (get-in db [:meta :datahike.import/cursor]))

(defn- check-target!
  "Refuse an import this target cannot accept — BEFORE anything is written.

   Split out of `run-import`, which performed these checks under a comment
   reading \"guard rails (all before touching the db)\" while `import-db` had
   already called `restore-blobs!`. Importing a blob-carrying dump into a
   non-empty database therefore wrote every blob into the target store and only
   then refused. The objects are content-addressed and unreferenced, so the GC
   reclaims them eventually, but the refusal should come first — and on a large
   blob set that is gigabytes written to be told the target was never eligible."
  [conn manifest opts]
  (when-let [fv (get manifest manifest-key)]
    (when (> fv format-version)
      (throw (ex-info (str "Unsupported dump format-version " fv)
                      {:error :import/format-version :version fv}))))
  (config-compat! manifest conn)
  (when (= :preserve (:eids opts))
    (refuse-preserve-renumbered! (system-ids @conn (:system-idents manifest))))
  ;; ---- a history source into a target that keeps none ----
  ;; A dump says this through `config-compat!` (`:keep-history?` is in
  ;; `config-must-match`); a record source has no manifest and says it only as
  ;; `:source-meta {:history? true}`. Unchecked, the import wrote every record —
  ;; retractions applied, so the current state even came out right — and then
  ;; threw "history is only allowed on temporal indexed databases" from the
  ;; report's count, which reads the history the target does not have. The data
  ;; was committed and the report lost. Refused here, before anything is
  ;; written, the same way the dump path refuses it.
  ;; Manifest-less only: a dump answers this through `config-compat!` above, and
  ;; a stray `:source-meta` passed to `import-db` must not refuse it.
  (when (and (nil? manifest)
             (:history? (:source-meta opts))
             (not (dbi/-keep-history? @conn)))
    (throw (ex-info (str "The source carries history (:source-meta {:history? true}) but the target"
                         " database does not keep history (:keep-history? false). Import into a"
                         " database created with :keep-history? true, or supply a source of"
                         " current datoms only.")
                    {:error :import/config-mismatch :key :keep-history?
                     :expected true :actual false})))
  ;; ---- machine-local paths inside a portable dump ----
  ;; Secondary indexes ARE recreated automatically on import: their declaration
  ;; lives in the schema, the schema datoms are replayed like any others, and
  ;; transacting `:db.secondary/type` instantiates the index. What does NOT
  ;; travel is `:db.secondary/config`, which may name an absolute path on the
  ;; machine the dump came from — a lucene directory, a stratum root. Restoring
  ;; that onto a different host writes the index somewhere the operator did not
  ;; choose, or fails at the first write, long after the import reported success.
  ;;
  ;; A warning rather than a refusal: the path may well be right — restoring onto
  ;; the same host is the common case — and the caller has `:xform` to rewrite it
  ;; if it is not.
  (doseq [[ident entry] (or (:schema manifest) {})]
    (when-let [p (and (map? entry) (:db.secondary/type entry)
                      (get-in entry [:db.secondary/config :path]))]
      (warn! (str "[datahike.migrate] the dump's secondary index " ident
                  " carries an absolute path from the machine it was exported on: "
                  (pr-str p) ". It will be recreated pointing THERE. Rewrite it with"
                  " :xform if this database is being restored somewhere else."))))
  ;; ---- an :eids policy aimed at ids that are already taken ----
  ;; `:preserve` refuses on collision, and a caller-supplied map or function gets
  ;; the same courtesy: `transact-entities-directly` does not check, so a mapping
  ;; onto an occupied eid MERGES the dump's entity into an existing one and the
  ;; import reports success. Only checkable against a target that has data, which
  ;; is `:merge?`.
  (when (and (:merge? opts) (:eids opts)
             (not (contains? #{:allocate :offset :preserve} (:eids opts))))
    (warn! (str "[datahike.migrate] a caller-supplied :eids mapping is NOT checked for"
                " collisions with entity ids already in this database. Mapping onto an"
                " occupied id silently merges the dump's entity into the existing one."
                " :preserve refuses instead; :offset cannot collide by construction.")))
  ;; The format and config checks above are about COMPATIBILITY and apply
  ;; whatever the target holds. Only emptiness is negotiable.
  ;; A target holding a resumable import's cursor is not "non-empty" in the
  ;; sense this guards: its data is the import's own, and `run-import` decides
  ;; — against the cursor — whether this call may continue it.
  (when-not (or (:merge? opts)
                (and (:resume? opts) (import-cursor @conn)))
    (when (has-user-datoms? @conn)
      (throw (ex-info (str "Target database is not empty"
                           (if (:resume? opts)
                             " and holds no resumable import (an import is resumable only when its first run already passed `:resume? true`)"
                             "")
                           " — recreate and restart, or pass `:merge? true` to ADD this "
                           "dump to what is already there (append-only; see `import-db`).")
                      {:error :import/non-empty-target})))))

(defn- offset-delta
  "`:eids :offset`'s shift for `db`: everything lands above its current ids."
  [db]
  (- (long (:max-eid db)) (long c/e0)))

(defn- eid-policy
  "Resolve the `:eids` option into what `:migration`'s `:eids` slot should hold,
   or nil to leave the default (allocate fresh ids) alone.

   The lever is `transact-entities-directly`, which does
   `(or (migrated-eid migration-state e) max-eid)` — a pre-seeded answer wins
   over allocation. `run-import` already seeds that map for system entities;
   this generalises it to the caller's own.

     :allocate   (default) fresh target ids; source ids irrelevant.
     :offset     e -> e + delta, delta above the target's :max-eid, so the two
                 id spaces cannot overlap. For a database you know to be
                 disjoint from the dump.
     :preserve   e -> e. For a dump whose ids are already correct — an exact
                 restore. Refuses when the target has allocated past `e0`,
                 because preserving into occupied space would silently merge
                 two different entities.
     a map       {source-eid target-eid}, e.g. from `migrate.ids/build-mapping`.
     a function  (fn [source-eid] -> target-eid).

   `:offset` and `:preserve` are FUNCTIONS, so they cost O(1) rather than the
   O(entities) map the default builds — which is the memory ceiling
   `estimate-import-memory` warns about. Nothing else changes: `max-eid` still
   advances from each datom's own `e` inside `with-datom`.

   Transaction ids are NOT covered. They keep their existing allocation, which
   starts above the target's `:max-tx`; preserving source tx ids into a
   populated database is a different problem with its own collision rules."
  ([eids db] (eid-policy eids db nil))
  ([eids db resumed-delta]
   (cond
     (nil? eids) nil
     (= :allocate eids) nil
     (= :preserve eids)
    ;; Not on a RESUMED import: the entities above `e0` are the ones this import
    ;; wrote before it was interrupted, not a collision risk.
     (do (when (and (nil? resumed-delta) (> (long (:max-eid db)) (long c/e0)))
          ;; A WARNING, not a refusal. `:preserve` is the caller asserting that
          ;; the source ids are correct for this target, and only they can know
          ;; that. Refusing on `max-eid > e0` would reject every
          ;; `:schema-flexibility :write` database, since schema attributes are
          ;; entities and occupy ids — i.e. the common case — while still not
          ;; proving anything about whether the ranges actually overlap.
           (warn! (str "[datahike.migrate] :eids :preserve into a target that has "
                       "allocated entities already (max-eid " (:max-eid db)
                       "). Source ids are used as-is, so any that collide will "
                       "MERGE with the existing entity rather than being added. "
                       "Use :offset if the two id spaces are meant to be disjoint.")))
         identity)
    ;; The delta is taken from `:max-eid` when the import STARTS. A resumed one
    ;; must reuse that delta — by then `:max-eid` has moved past its own
    ;; entities — so it arrives from the cursor (`offset-delta`).
     (= :offset eids)
     (let [delta (if resumed-delta
                   (long resumed-delta)
                   (offset-delta db))]
       (fn [e] (+ (long e) delta)))
    ;; A map, a function, or any `ILookup` — see `ids/lookup-id`, which is what
    ;; both import paths read a mapping through. `ILookup` is the COMPUTED case:
    ;; a mapping with a handful of entries instead of one per entity, which is
    ;; the whole point for a source whose id space is dense and huge.
     (or (map? eids) (fn? eids)
         (instance? #?(:clj clojure.lang.ILookup :cljs ILookup) eids)) eids
     :else (throw (ex-info (str "Unknown :eids strategy " (pr-str eids)
                                ". Expected :allocate, :offset, :preserve, a map or a function.")
                           {:error :import/bad-eid-strategy :value eids})))))

(defn- manifest->source-meta
  "The three things `run-import` needs from a dump's manifest.

   The whole of the importer's dependency on the dump FORMAT, in one place. A
   source that is not a datahike dump — a CSV reader, a triple stream,
   pre-sorted synthetic data — builds this map directly and never produces a
   manifest at all.

   Every key is optional. Without `:expected-count` the post-import count check
   has nothing to compare against (so pass `:verify? false`, or supply a count);
   without `:max-tx` there is no drift warning; `:history?` defaults to false,
   which is right for any source that has no retractions."
  [manifest]
  {:history?       (boolean (:history? manifest))
   ;; What a resumed import is checked against: the same dump, chunk for chunk.
   :source-id      {:semantic-digest (:semantic-digest manifest)
                    :chunks (mapv (juxt :file :sha256) (:chunks manifest))}
   ;; Whether the exporter sorted the records (`:sort?`). `:unknown` for a dump
   ;; written before the manifest recorded it: its order is checked on the way
   ;; in. See `open-import-sorter`.
   :sorted?        (cond
                     ;; Earlier sorted histories ordered schema by entity id.
                     ;; A lower eid could claim a renamed ident before its
                     ;; release. Reuse the bounded sorter for those old dumps.
                     (and (:history? manifest) (seq (:ident-timeline manifest))
                          (not= :release-idents-first (:schema-order manifest))) false
                     (contains? manifest :sorted?) (true? (:sorted? manifest))
                     :else :unknown)
   :expected-count (:count (:semantic-digest manifest))
   :max-tx         (:max-tx (:stats manifest))
   ;; Present only for a dump that renamed an attribute; see
   ;; `manifest/ident-timeline`. A source that is not a dump has none, and
   ;; `resolve-attr-refs` is then a type check that never fires.
   ;; A current-only dump written before `manifest/dump-timeline` carries one
   ;; too, though it installs only the final names: resolved by those.
   :ident-timeline (cond-> (:ident-timeline manifest)
                     (and (:ident-timeline manifest) (not (:history? manifest)))
                     mman/final-names)
   ;; {source eid -> ident} for the source's system entities, so a #sysref
   ;; resolves within the source's own id space; see `system-ids`.
   :system-idents  (:system-idents manifest)})

(defn- dangling-refs
  "Ref values in `db` that name an entity holding no datoms.

   A POST-PASS over the target, not bookkeeping during the import, and that is a
   deliberate trade. Collecting \"every eid referenced\" and \"every eid asserted\"
   as records stream past is O(entities) in memory — the same term
   `estimate-import-memory` already warns about for the id map, and the reason
   the `:eids` policy went to trouble to make `:offset`/`:preserve` functions.
   This walks the ref datoms the import produced and probes each value instead:
   bounded memory, one index probe per ref.

   It is therefore OPT-IN. It costs a pass proportional to the ref count, and an
   import that does not ask should not pay for it.

   A dangling ref is NOT necessarily corruption. It is normal for a filtered
   import — an `:xform` that drops the entities being pointed at leaves the
   pointers behind, and the caller may well intend that. It is also what a wrong
   `:eids` mapping produces, which is the case worth catching. So this reports;
   it never refuses.

   `sample` bounds what is carried back, because a mapping that is wrong is
   usually wrong for everything and nobody wants a million eids in a report."
  [db sample]
  (let [ref-attrs (into #{} (keep (fn [[a m]]
                                    (when (and (keyword? a)
                                               (= :db.type/ref (:db/valueType m)))
                                      a)))
                        (:schema db))
        exists? (fn [e] (boolean (seq (dbi/datoms db :eavt [e]))))]
    (reduce (fn [acc a]
              (reduce (fn [acc dm]
                        (let [v (:v dm)]
                          (if (exists? v)
                            acc
                            (-> acc
                                (update :count inc)
                                (cond-> (< (count (:sample acc)) sample)
                                  (update :sample conj [(:e dm) a v]))))))
                      acc
                      (dbi/datoms db :aevt [a])))
            {:count 0 :sample []}
            ref-attrs)))

(defn- canonical
  "A value with every map and set put in a stable order and every byte array
   spelled out, so `pr-str` of it is the same bytes for the same content — on
   every JVM and on ClojureScript. Clojure's `hash` is neither: it is 32 bits,
   it differs between the runtimes, and it hashes a byte array by IDENTITY."
  [x]
  (cond
    (da/bytes? x) [::bytes (dig/hex (dig/sha256-bytes x))]
    (map? x) (into [::map] (sort-by first (map (fn [[k v]] [(pr-str (canonical k)) (canonical v)]) x)))
    (set? x) (into [::set] (sort (map #(pr-str (canonical %)) x)))
    (sequential? x) (mapv canonical x)
    (inst? x) [::inst (inst-ms x)]
    :else x))

(defn- digest-of
  "SHA-256 over `canonical` — the identity digests a resumed import is checked
   against."
  [x]
  (dig/sha256-hex (pr-str (canonical x))))

(defn- resume-identity
  "What a resumed import must agree on with the run it continues, as two
   SHA-256 digests.

   `:source-id` digests the SOURCE's own statement of identity (`:source-meta
   :source-id`; a dump's manifest supplies its digest and chunk list) or, absent
   one, the descriptor list itself — exact for `records->chunk-src`, whose
   descriptors ARE the records.

   `:opts-digest` digests what decides WHAT lands: the actual `:eids` (a map's
   content, a policy keyword, or for a function or an ILookup the caller's
   `:resume-key`), the `:xform` (by `:resume-key`), `:merge?` and history. Not
   `:batch-size`: transaction ids do not depend on it, so a resume may change
   it.

   A source must SAY who it is. Descriptors alone (a `t` range, a file name)
   are the same for two different databases, and a resume would then join one
   source's prefix to another's suffix and still pass a count check. Only
   `records->chunk-src`, whose descriptors ARE the records, identifies itself
   by them; any other source without `:source-meta :source-id` is refused."
  [source-meta chunk-src opts]
  (when-not (or (:source-id source-meta) (:descriptors-are-records? chunk-src))
    (throw (ex-info (str "Cannot make this import resumable: the source does not identify itself. "
                         "Pass :source-meta {:source-id …}, a value that differs whenever the "
                         "source's content does (a database id and basis, a backup's digest).")
                    {:error :import/resume-needs-source-id})))
  {:source-id (digest-of (or (:source-id source-meta) [:chunks (vec (:chunks chunk-src))]))
   :opts-digest (digest-of {:eids (let [e (:eids opts)]
                                    (cond (nil? e) :allocate
                                          (keyword? e) e
                                          (map? e) [:map e]
                                          :else [:key (:resume-key opts)]))
                            :xform (when (:xform opts) [:key (:resume-key opts)])
                            :merge? (boolean (:merge? opts))
                            :history? (boolean (:history? source-meta))})})

(defn- resume-refuse! [msg data]
  (throw (ex-info (str "Cannot make this import resumable: " msg) data)))

(defn- cursor-pos
  "Where `cursor` says its import stands — what the next batch's commit
   compare-and-sets against (`writing/load-entities-migrating`)."
  [cursor]
  (when cursor [(:import-id cursor) (:status cursor) (:chunk cursor) (:offset cursor)]))

(defn- resume-cursor!
  "Refuse what a resumable import cannot honour, then return the cursor to
   continue from — nil for a fresh start. Runs before anything is written."
  [db ident source-meta opts]
  ;; The cursor travels to the writer as a FUNCTION of the batch's mapping
  ;; (`load-batch!`), which a remote writer cannot be sent.
  (when-not (= :self (get-in db [:config :writer :backend] :self))
    (resume-refuse!
     (str "the connection's writer is remote (" (get-in db [:config :writer :backend])
          "); the cursor is computed inside a local writer only. Import through a "
          "connection with the default local writer.")
     {:error :import/resume-needs-local-writer
      :writer (get-in db [:config :writer :backend])}))
  (let [eids (:eids opts)]
    (when (or (nil? eids) (= :allocate eids))
      (resume-refuse!
       (str ":eids :allocate keeps its source->target id map in memory only, so an "
            "interrupted import cannot be continued — the ids it handed out are gone. "
            "Use :preserve (a dump into an empty target), a map, or a computed mapping "
            "(an ILookup or a function) that names EVERY id.")
       {:error :import/resume-needs-deterministic-mapping :eids (or eids :allocate)}))
    (when (and (:xform opts) (not (:xform-stateless? opts)))
      (resume-refuse!
       (str "an :xform may hold state across records (dedupe, partition-all), and that "
            "state cannot be restored at the resume point. Pass :xform-stateless? true "
            "if this one keeps none.")
       {:error :import/resume-stateful-xform}))
    (when (and (or (:xform opts) (not (or (keyword? eids) (map? eids))))
               (not (string? (:resume-key opts))))
      (resume-refuse!
       (str "a function, an ILookup or an :xform cannot be compared between runs, so a "
            "resume could not tell whether it is the same one. Pass :resume-key, a string "
            "you change whenever the mapping or the transform changes.")
       {:error :import/resume-needs-key}))
    (when (= :collect (:on-error opts))
      (resume-refuse!
       (str ":on-error :collect retries a failed batch as several commits, which leaves "
            "no single position to resume from. Use :on-error :abort.")
       {:error :import/resume-collect-unsupported}))
    ;; `:sorted? false` is what makes a non-resumable import sort the source
    ;; first (`open-import-sorter`); a resumable one cannot, see `run-import*`.
    (when (false? (:sorted? source-meta))
      (resume-refuse!
       (str "this source is not in replay order (a dump exported with {:sort? false}, "
            "or a history written before renamed attributes were ordered for replay), "
            "so the import would have to sort it first; a position in the sorted "
            "stream cannot be resumed from. Re-export with the default {:sort? true}, "
            "or import without :resume?.")
       {:error :import/resume-unordered-source})))
  (when-let [cursor (import-cursor db)]
    (let [same? (every? #(= (get cursor %) (get ident %)) [:source-id :opts-digest])]
      (cond
        ;; A FINISHED import of something else is history, not a claim on the
        ;; target: ignore it (`check-target!` still refuses a non-empty target
        ;; without :merge?).
        (and (= :complete (:status cursor)) (not same?))
        (if (:merge? opts)
          nil
          (throw (ex-info "Target database is not empty; it holds a finished import of another source."
                          {:error :import/non-empty-target})))

        (not same?)
        (throw (ex-info (str "Cannot resume: the target's import cursor was written for a different "
                             "source or different options than this call's. Resume with the same "
                             "source and options, or recreate the target.")
                        {:error :import/resume-mismatch
                         :fields (vec (remove #(= (get cursor %) (get ident %)) [:source-id :opts-digest]))
                         :import-id (:import-id cursor)}))

        ;; Something else wrote to the target since the cursor's commit: its
        ;; transaction ids would collide with the source's, which a resumable
        ;; import keeps.
        (and (= :in-progress (:status cursor))
             (:max-tx cursor) (not= (long (:max-tx db)) (long (:max-tx cursor))))
        (throw (ex-info (str "Cannot resume: the target was written to after the interrupted import's "
                             "last batch (max-tx " (:max-tx db) ", the import left " (:max-tx cursor)
                             "). Recreate the target.")
                        {:error :import/resume-target-changed
                         :import-id (:import-id cursor)
                         :max-tx (:max-tx db) :expected-max-tx (:max-tx cursor)}))

        :else cursor))))

(def ^:private malformed-key-t
  "Transaction position of a record the replay key cannot be read from: before
   every real transaction."
  #?(:clj Long/MIN_VALUE :cljs js/Number.MIN_SAFE_INTEGER))

(defn- replay-order-key
  "Replay order for one record: the order a sorted export writes
   (`sort/sort-key`), so an unsorted dump restores exactly as a sorted one
   does. The importer does not choose an order inside a transaction of its own;
   a dump does not record the order a transaction applied its datoms in.

   A record whose transaction or entity is not a number has no key to read; it
   sorts before everything else, for the importer's validation and `:on-error`
   to judge."
  [record]
  (if (and (vector? record) (<= 5 (count record))
           (number? (nth record 3)) (number? (nth record 0)))
    (msort/sort-key record)
    [malformed-key-t 0 0 "" 0 ""]))

(defn- open-import-sorter
  "Put a history source into replay order before it is replayed.

   A history written with `{:sort? false}` holds the schema records first and
   then the data in index order, so one attribute's values arrive by value
   rather than by transaction. Replayed as written, a later value can be
   applied before an earlier one and the retraction of the earlier one then
   removes it: the restore loses a current value, and the count can still
   match. The records are all there; only their order is wrong, so they are
   sorted here (`replay-order-key`).

   `:force?` false is for a dump that does not say whether it is sorted
   (written before the manifest recorded it). If its transactions arrive in
   order, as in every sorted dump, it is handed on exactly as it came.

   Memory is one window of `:sort-buffer` records. A source that fits in one is
   sorted in memory; a larger one is spooled to scratch files and merge-sorted
   there, as the index-building import does.

   Returns `{:add! (fn [records]) :finish! (fn [] -> chunk-src) :close! (fn [])}`.
   The chunk source reads the records in order, once. `:close!` releases the
   scratch, never throws, and may be called at any point, more than once."
  [opts force?]
  (let [window (long (get opts :sort-buffer 200000))
        size   (max 1000 (long (get opts :batch-size default-batch-size)))
        buf    (volatile! [])
        scratch (volatile! nil)
        merged (volatile! nil)
        n      (volatile! 0)
        last-t (volatile! nil)
        in-order? (volatile! (not force?))
        spill! (fn []
                 (when (nil? @scratch)
                   (let [tmp (if-let [d (:scratch-dir opts)]
                               (fs/temp-dir-under! d "dh-import-sort")
                               (fs/temp-dir! "dh-import-sort"))]
                     (vreset! scratch
                              {:tmp tmp
                               :spool (init/open-spool!
                                       tmp mz/default-codec
                                       (max 1000 (min window (long init/default-spool-chunk-size))))})))
                 (run! (:add! (:spool @scratch)) @buf)
                 (vreset! buf []))]
    {:add! (fn [records]
             (doseq [r records]
               (vswap! n inc)
               (when @in-order?
                 (let [t (when (and (vector? r) (<= 4 (count r))) (nth r 3))]
                   (if (number? t)
                     (do (when (and @last-t (< t @last-t)) (vreset! in-order? false))
                         (vreset! last-t t))
                     (vreset! in-order? false))))
               (when (>= (count @buf) window) (spill!))
               (vswap! buf conj r)))
     :finish!
     (fn []
       (let [order {:datahike.migrate.sort/key-fn replay-order-key}
             spooled (when-let [{:keys [spool]} @scratch]
                       (spill!)
                       (init/spool-records ((:close! spool)) mz/default-codec))
             {:keys [records close!]}
             (cond
               @in-order? {:records (or spooled @buf) :close! (fn [])}
               spooled    (msort/open-sorted-records! spooled window (:tmp @scratch) order)
               :else      (msort/open-sorted-records! @buf (max 1 (count @buf)) nil order))
             remaining (volatile! records)]
         (vreset! buf nil)
         (vreset! merged {:close! close! :remaining remaining})
         {:chunks (range (quot (+ (long @n) size -1) size))
          :read (fn [_ o]
                  (let [chunk (into [] (take size) @remaining)]
                    (vswap! remaining #(drop size %))
                    (async+sync (get o :sync? default-sync?)
                                *default-sync-translation*
                                (go-try- chunk))))}))
     :close! (fn []
               (try
                 (when-let [{:keys [close! remaining]} @merged]
                   (vreset! merged nil)
                   (vreset! remaining nil)
                   (close!))
                 (catch #?(:clj Throwable :cljs :default) e
                   (log/warn :datahike/import-sort-close-failed {:error (ex-message e)})))
               (when-let [{:keys [tmp]} @scratch]
                 (vreset! scratch nil)
                 (try
                   (doseq [nm (or (fs/list-names tmp) [])]
                     (when (false? (fs/delete! (fs/join tmp nm)))
                       (log/warn :datahike/import-sort-scratch-left {:file (fs/join tmp nm)})))
                   (when (false? (fs/delete! tmp))
                     (log/warn :datahike/import-sort-scratch-left {:dir tmp}))
                   (catch #?(:clj Throwable :cljs :default) e
                     (log/warn :datahike/import-sort-scratch-left {:dir tmp :error (ex-message e)})))))}))

(defn- run-import*
  "Medium-agnostic import core.
   `chunk-src` yields the dump's records a CHUNK at a time:
   `{:chunks [descriptor…] :read (fn [descriptor opts] -> records)}`, supplied by
   whichever medium the source names.
   `mem` is the memory estimate. Handles guards, attribute-refs seeding, the
   tx-aligned batcher, verification, finalization, and the report.

   ## Why chunks and not a reducer

   The old seam was `reduce-source`, `(fn [rf init] -> acc)`: the medium drove the
   fold and the caller supplied a reducing function. That works only while `rf`
   is PURE, and this one is not — it writes datoms. A reducing function is a
   closure, and the `go` state machine does not enter one, so an async import
   could never have been expressed through it. Yielding chunks instead puts the
   read AND the write at statement positions the state machine can see.

   `verify` still uses `reduce-source`, because its folds really are pure.

   ## Why `source-meta` and not the manifest

   This used to take the dump's manifest and read five keys out of it. Those
   five are the whole of its dependency on the dump FORMAT — everything else it
   needs comes from `conn` or `opts` — so it takes them directly now:

     :history?       was `(:history? manifest)`
     :expected-count was `(:count (:semantic-digest manifest))`
     :max-tx         was `(:max-tx (:stats manifest))`

   That is what makes a non-dump source possible. A CSV reader, a triple stream
   or pre-sorted synthetic data can supply `{:chunks … :read …}` plus whatever
   of those three it knows, and needs no manifest at all. Every one of them is
   optional here: absent `:expected-count` only means count verification has
   nothing to compare against, and absent `:max-tx` only means no drift warning.

   The dump-specific checks stay with the CALLER — `check-capabilities!`,
   `config-compat!` and `restore-blobs!` each already no-op on an absent
   manifest, so a non-dump caller simply does not call them.

   ## Resuming (`:resume? true`)

   The database is the checkpoint. Every batch of a resumable import commits a
   CURSOR in the commit's `:meta` (`:datahike.import/cursor`), in the same head
   write as the batch's datoms, so after a crash the head names exactly the
   batches that landed and the position after them. A later call with
   `:resume? true` reads the cursor and continues:

     :chunk/:offset   the next RAW record (before the `:xform`); a batch only
                      ends on a raw-record boundary
     :chunk-desc      digest of the descriptor there, re-checked on resume
     :source-id       digests (SHA-256 over a canonical encoding) of the source
     :opts-digest     and of what decides what lands — see `resume-identity`
     :tx-floor        the target's :max-tx when the import began; the import
                      KEEPS the source's transaction ids above it, so neither a
                      split transaction nor a ref to an earlier one needs the
                      O(transactions) source->target map that lives in memory
     :max-tx          the head's :max-tx after the batch, as the writer found
                      it in the database the batch produced: a resume refuses
                      a target something else has written to since
     :t-split         the backstop split the last transaction across batches
     :offset-delta    `:offset`'s shift, frozen when the import began
     :counts          dropped, removed, tx-count, and the target as the FIRST
                      run found it — what verification compares against

   No per-entity or per-transaction state: the cursor is a few hundred bytes,
   and every later commit carries it. The mapping must therefore name EVERY id
   (`:import/resume-partial-mapping` otherwise). Each batch compare-and-sets the
   cursor's position (`:resume/conflict`), so two resumers cannot both apply
   one batch, and the head's `:max-tx` (`:import/resume-target-changed`), so
   an ordinary transaction between two batches stops the import. The last batch commits `:status :complete`; resuming a complete
   import only verifies. Refused up front, before any write: `:eids
   :allocate`, a function/ILookup/`:xform` without `:resume-key`, an `:xform`
   not declared `:xform-stateless?`, `:on-error :collect`, a source that does
   not identify itself (`resume-identity`), a remote writer, and a
   source the importer would have to reorder (`:sorted? false`: a `{:sort?
   false}` dump, or a history whose schema order predates
   `:release-idents-first`; an older dump that does not say is caught when its
   transactions go backwards). A resumable import never runs the pre-replay
   sort (`open-import-sorter`): a cursor is a position in the source AS
   WRITTEN, and the sorted stream has no positions a re-read can skip to."
  [conn source-meta mem chunk-src opts sorter-cell]
  (let [opts     (merge {:batch-size default-batch-size :verify? true
                         :on-error :abort :sync? true} opts)
        progress (or (:progress-fn opts) (constantly nil))
        xform    (:xform opts)
        batch-size (:batch-size opts)
        ;; The backstop for a stream that never reaches a transaction boundary.
        ;; A multiple of `:batch-size` rather than an absolute, so raising the
        ;; batch size raises the ceiling with it and one knob still governs
        ;; memory. `:max-pending` overrides for a caller who wants the ceiling
        ;; tighter than the flush point.
        hard-max (long (or (:max-pending opts) (* 4 batch-size)))
        on-error (:on-error opts)]
    (async+sync
     (:sync? opts) *default-sync-translation*
     (go-try-
    ;; ---- heap preflight: tell the operator how much RAM to give this ----
    ;; `false?`, not `when-not`. `:sufficient?` is ABSENT where the runtime has
    ;; no heap ceiling to report — ClojureScript, see `manifest/max-heap` — and
    ;; `(when-not nil ...)` fires, so every Node import would have printed a heap
    ;; warning full of nils through `format` and `*err*`, neither of which exists
    ;; there. Three cljs-incompatible constructs on one line, reachable only once
    ;; this file becomes .cljc: a bug placed one commit before the commit that
    ;; would have detonated it.
      (when (false? (:sufficient? mem))
        (warn! (str "[datahike.migrate] heap warning: importing " (:datoms mem)
                    " datoms (~" (:entities mem) " entities) needs about "
                    (:recommended-heap mem) "; this runtime's limit is "
                    (:current-max-heap mem)
                    ". Raise it (the id-remap map is held for the whole import) or"
                    " expect OutOfMemoryError.")))
    ;; Guard rails already ran in `check-target!`, before any blob was written.
    ;; ---- the id-mapping seed, carried WITH every load-entities call ----
    ;; Not swapped onto the connection: the writer loop carries its own db value
    ;; and refreshes only `:max-tx` from it (see the TODO in `datahike.writer`),
    ;; so a connection-level seed is not reliably visible to the transactor.
    ;; That is also why the attribute-refs system seed moved here — it had the
    ;; same exposure, silently.
      (let [db @conn
            ;; ---- resumable import: identity, refusals, the cursor to continue ----
            ;; Before ANY write, so a refused resume touches nothing.
            resumable? (boolean (:resume? opts))
            ident    (when resumable? (resume-identity source-meta chunk-src opts))
            ;; any cursor on the head, ours or a finished foreign one: the
            ;; first batch compare-and-sets against it
            head-cursor (import-cursor db)
            cursor0  (when resumable? (resume-cursor! db ident source-meta opts))
            counts0  (:counts cursor0)
            done?    (= :complete (:status cursor0))
            ;; A resumable import KEEPS the source's transaction ids (the
            ;; index-build path does too): ids above `tx-floor`, the target's
            ;; `:max-tx` when the import started, are this import's own. That is
            ;; what makes a resume exact without the source->target tx map,
            ;; which is O(transactions) and lives only in memory — a ref to an
            ;; earlier transaction resolves to the same id in both runs.
            tx-floor (when resumable? (long (if cursor0 (:tx-floor cursor0) (:max-tx db))))
          ;; Under `:merge?` the count check has to be a DELTA: `expected` is a
          ;; property of the SOURCE, while the live count is a property of the
          ;; whole database. Taken before anything is written, and only when it
          ;; will be used — on an empty target it is 0 and the scan is free,
          ;; but on a populated one it is a full index read and paying for it
          ;; when `:verify? false` would be waste.
          ;;
          ;; A RESUMED import takes both from the cursor: they describe the
          ;; target as the FIRST run found it, which is what the report and the
          ;; count check are about.
            live-before (cond
                          cursor0 (long (:live-before counts0))
                          ;; A RESUMABLE merge records it even under `:verify?
                          ;; false`: the cursor persists it, and a resume may
                          ;; verify.
                          (and (:merge? opts) (or (:verify? opts) resumable?))
                          (long (imported-datom-count db (boolean (:history? source-meta))))
                          :else 0)
            max-eid-before (if cursor0 (long (:max-eid-before counts0)) (:max-eid db))
            off-delta (when (= :offset (:eids opts))
                        (if cursor0 (:offset-delta cursor0) (offset-delta db)))
          ;; system entities are TRANSLATED, never re-allocated (#508), and
          ;; from the source's own numbering — see `system-ids`
            sids (system-ids db (:system-idents source-meta))
            sys (:seed sids)
            _ (when (= :preserve (:eids opts)) (refuse-preserve-renumbered! sids))
            policy (eid-policy (:eids opts) db (when cursor0 (or off-delta 0)))
            eids (cond
                 ;; A policy is about the caller's OWN entities. System entities
                 ;; are translated regardless, or `:offset` would shift the
                 ;; targets of system refs and break them.
                   (and (fn? policy) (seq sys)) (fn [e] (if-some [t (get sys e)] t (policy e)))
                   (fn? policy) policy
                   ;; the seed wins here too, as in the function case above
                   (and (map? policy) (seq sys)) (merge policy sys)
                   ;; a lookup-only `ILookup` cannot be merged into
                   (and policy (seq sys)) (fn [e] (if-some [t (get sys e)] t (ids/lookup-id policy e nil)))
                   policy policy
                   (seq sys) sys)
          ;; THE id mapping for this import, owned here and threaded through the
          ;; batcher. It is not on the database value and not on the connection:
          ;; an import is many `load-entities` calls and a late batch may name an
          ;; entity from an early one, so the mapping has to survive between
          ;; calls — but the db value has two holders (the connection atom and
          ;; the writer's own loop), and putting it there cost three bugs.
          ;; Owning it here also means it needs no clearing: it goes out of
          ;; scope when this function returns.
            migration0 (cond-> (if eids {:eids eids} {})
                         ;; resumable: source tx ids kept, and every id named by
                         ;; the mapping (what the importer would allocate for an
                         ;; unnamed one exists only in this process)
                         resumable? (assoc :tx-floor tx-floor :require-total? true)
                         ;; a caller's mapping: allocations for ids it does not
                         ;; name are checked against the ids it does
                         (and policy (not resumable?)) (assoc :caller-mapping? true)
                         (:strict? sids) (assoc :system-seed sys))
            ;; Transactions in all: those counted before the resume point plus
            ;; this run's `:tids`, less the split transaction when BOTH halves
            ;; counted it. Either half may hold nothing but ignored records
            ;; (`:db.install/attribute`), which never enter `:tids`, so neither
            ;; "counted before" nor "counted again" can be assumed.
            ;; What a chunk descriptor is identified by in the cursor: the
            ;; source's `:desc-id` of it (a dump directory's chunk FILE NAME, so
            ;; a moved dump or a relative path still resumes), else itself.
            desc-key (or (:desc-id chunk-src) identity)
            tx-total (fn [tids]
                       (- (+ (long (if cursor0 (:tx-count counts0) 0)) (count tids))
                          (if (and (:t-split-counted? cursor0)
                                   (contains? tids (:t-split cursor0)))
                            1 0)))
            import-id (or (:import-id cursor0) (when resumable? (str (random-uuid))))
            start-chunk (long (or (:chunk cursor0) 0))
            start-offset (long (or (:offset cursor0) 0))]
    ;; ---- stream records through a tx-aligned batcher (bounded memory) ----
    ;; System-entity idents are stable across the import, so resolve #sysref
    ;; against a captured db value.
    ;;
    ;; The batcher only flushes at a `t` boundary, so a RUN of one transaction's
    ;; records is never split — including across a chunk or file boundary, since
    ;; the batcher state carries over. That is not the same as "a transaction is
    ;; never split", which this used to claim: under `:sort? false` a
    ;; transaction's records arrive in two separate runs (schema/meta in the
    ;; first :eavt pass, data in the second) and a flush can land between them.
    ;; Harmless for content — the id-remap maps a source `t` to the same target
    ;; transaction whichever call it arrives in — but it is why the transaction
    ;; count is taken from the id map rather than from the batcher.
        (let [sref-db @conn
          ;; ONE stepper for the whole import, not one per chunk. A transducer
          ;; applied per chunk resets its state at every boundary — and chunk
          ;; boundaries are an artefact of how the dump was written, not of the
          ;; data — so `dedupe`, `partition-all` and `take` would be quietly
          ;; wrong in a way that a single-chunk test would not show. `step`
          ;; closes over that state and outlives the chunk loop.
          ;;
          ;; The transform runs at the CHUNK
          ;; boundary, after the read has been awaited and before the batching
          ;; loop, so the loop below and its parked flush are unchanged. One
          ;; input record may expand to zero or more outputs.
              step    (when xform (xform conj))
          ;; NET records removed, not "dropped": a transducer may EXPAND as well
          ;; as filter, and `expected` below is `declared - this`. One input
          ;; becoming three makes it -2, which raises the expectation, which is
          ;; right. Counted here because `prepare` is where records disappear —
          ;; the batching loop never sees them.
              removed (volatile! (long (or (:removed counts0) 0)))
              ;; A VALUE, not a boolean — `:validate-records? :skip`, the way
              ;; `:checksums :skip` is spelled. An opt-out that costs 0.3% should
              ;; not be reachable by a stray `true` or a typo'd key.
              ;;
              validate? (not= :skip (:validate-records? opts))
              ;; `:collect` COLLECTS malformed records rather than aborting on
              ;; them — a bad record must surface either way, and `:collect`'s
              ;; whole contract is to survive one and name it. An earlier version
              ;; simply disabled validation here, which quietly reintroduced the
              ;; two shapes this check exists for (a non-boolean `op`, a nil `e`)
              ;; for anyone using `:collect`.
              collect? (= :collect on-error)
              bad (volatile! [])
              check (fn [rs]
                      (cond
                        (not validate?) rs
                        collect? (into [] (remove
                                           (fn [r]
                                             (try (mman/validate-record! r) false
                                                  (catch #?(:clj Exception :cljs :default) e
                                                    (vswap! bad conj
                                                            {:error (or (:error (ex-data e))
                                                                        :import/malformed-record)
                                                             :datom r
                                                             :message (ex-message e)})
                                                    true))))
                                       rs)
                        :else (do (run! mman/validate-record! rs) rs)))
              ;; A source that declared no system numbering is taken to share the
              ;; target's. If it does not — an :attribute-refs? database older than
              ;; the system schema's last addition, read without a manifest — one
              ;; of its own entities sits on a target system id, and its data would
              ;; be attached to that system entity. A system entity only ever holds
              ;; system attributes, so anything else there is such an entity.
              ;; Only the undeclared case: a declared numbering, an `:eids` mapping
              ;; or an `:xform` that puts an entity there says so on purpose.
              sys-attrs (when (and (:seed sids) (not (:strict? sids)))
                          (set (vals (mman/system-idents sref-db))))
              undeclared-system-entity!
              (fn [r]
                (let [e (nth r 0) a (nth r 1)]
                  (when (and sys-attrs (contains? (:seed sids) e) (keyword? a)
                             (not (contains? sys-attrs a)))
                    (throw (ex-info (str "The source holds " a " on entity " e ", which is a system"
                                         " entity of this database. Its system entities are numbered"
                                         " differently: supply the source's numbering as"
                                         " :source-meta {:system-idents {id ident}}.")
                                    {:error :import/system-entity-collision
                                     :entity-id e :attribute a :datom r})))
                  r))
              ;; ONE RAW RECORD at a time, so the batching loop below knows
              ;; which raw record each output came from: a resumable import's
              ;; cursor is a RAW position, taken before the `:xform`, because
              ;; that is what can be skipped on a re-read.
              tl (:ident-timeline source-meta)
              prepare-one (fn [record]
                            (let [;; a record naming a system entity the source
                                  ;; did not declare is a bad RECORD: under
                                  ;; `:collect` it is reported like any other
                                  r (try (->> record (resolve-sysrefs sids)
                                              (resolve-attr-refs sref-db tl)
                                              undeclared-system-entity!)
                                         (catch #?(:clj Exception :cljs :default) e
                                           (if (and collect?
                                                    (= :import/unknown-system-entity
                                                       (:error (ex-data e))))
                                             (do (vswap! bad conj
                                                         {:error :import/unknown-system-entity
                                                          :datom record
                                                          :message (ex-message e)})
                                                 nil)
                                             (throw e))))]
                              (cond
                                (nil? r) []
                                step
                                (let [o (step [] r)
                                      out (if (reduced? o) @o o)]
                                  (vswap! removed + (- 1 (count out)))
                                  ;; AFTER the transducer, so an `:xform` can repair a
                                  ;; malformed record before it is judged — and so a
                                  ;; transducer that PRODUCES one is caught.
                                  (check out))
                                :else (check [r]))))
              ;; The cursor a batch commits WITH. A function of the mapping the
              ;; batch produces, applied by the writer: the transaction count is
              ;; only known once the batch has been applied. SMALL on purpose —
              ;; every later commit carries it in `:meta`: digests, a position,
              ;; counters, and no per-entity or per-transaction state. `:prev`
              ;; is the position the head must still be at for this batch to
              ;; land (compare-and-set in `writing/load-entities-migrating`), and
              ;; `:prev-max-tx` the head's `:max-tx` it must still have: an
              ;; ordinary transaction between two batches moves that and not the
              ;; position. The writer drops both before storing, and sets
              ;; `:max-tx` from the database the batch produced — not from the
              ;; batch's records, some of which (`:db.install/attribute`) write
              ;; nothing.
              cursor-fn (fn [status ci desc pos snap split-t prev prev-max-tx]
                          (fn [m]
                            (cond-> {:import-id import-id
                                     :status status
                                     :source-id (:source-id ident)
                                     :opts-digest (:opts-digest ident)
                                     :chunk ci
                                     :chunk-desc (when desc (digest-of (desc-key desc)))
                                     :offset pos
                                     :tx-floor tx-floor
                                     :counts (assoc snap
                                                    :live-before live-before
                                                    :max-eid-before max-eid-before
                                                    :tx-count (tx-total (:tids m)))
                                     :prev prev
                                     :prev-max-tx prev-max-tx}
                              off-delta (assoc :offset-delta off-delta)
                              ;; the transaction the backstop split, and
                              ;; whether this half counted it
                              ;; Counted by this run, or — the same split
                              ;; transaction interrupted again — by the run
                              ;; this one resumed: a half of only ignored
                              ;; records must not forget an earlier count.
                              split-t (assoc :t-split split-t
                                             :t-split-counted?
                                             (or (contains? (:tids m) split-t)
                                                 (and (= split-t (:t-split cursor0))
                                                      (boolean (:t-split-counted? cursor0))))))))
          ;; TWO NESTED LOOPS, not a reduce. The outer reads one chunk, the inner
          ;; batches its records and flushes — and both the read and the flush are
          ;; awaits, which must sit at statement positions the `go` state machine
          ;; can see. A reducing function would hide the flush inside a closure.
          ;;
          ;; Memory is unchanged: one chunk (bounded by `:chunk-size`) plus one
          ;; batch (bounded by `:batch-size`), exactly as before.
              ;; A history that is not in replay order is sorted first; see
              ;; `open-import-sorter`. Only when the source says so: a record
              ;; source that states nothing is taken to be in order, as before.
              ;; Never for a resumable import: its cursor is a position in the
              ;; source as written (`resume-cursor!` refuses `:sorted? false`,
              ;; and an undeclared order is checked as the records arrive).
              sorted (when (and (not resumable?)
                                (:history? source-meta)
                                (contains? #{false :unknown} (:sorted? source-meta)))
                       (let [sorter (open-import-sorter opts (false? (:sorted? source-meta)))]
                         (vreset! sorter-cell (:close! sorter))
                         (loop [cs (seq (:chunks chunk-src))]
                           (when cs
                             ((:add! sorter)
                              (dt/delivered!
                               (<?- ((:read chunk-src) (first cs) opts))
                               {:op :read-chunk :chunk (first cs)}
                               "a dump chunk could not be read"))
                             (recur (next cs))))
                         ((:finish! sorter))))
              chunk-src (or sorted chunk-src)
              final (loop [cs (seq (drop start-chunk (:chunks chunk-src)))
                           ci start-chunk
                           skip start-offset
                           acc {:batch [] :n 0 :last-t ::start :errors []
                                :dropped (long (or (:dropped counts0) 0))
                                :migration migration0
                                ;; the head's :max-tx the next batch must find
                                :head-max-tx (long (:max-tx db))
                                ;; the head position the next batch must find
                                :prev (cursor-pos head-cursor)}]
                      (if (nil? cs)
                        (assoc acc :chunk ci)
                        (let [desc (first cs)
                              ;; The descriptor the cursor names must be the one
                              ;; this source hands back at that position, or the
                              ;; offset means nothing.
                              _ (when (and cursor0 (= ci start-chunk) (:chunk-desc cursor0)
                                           (not= (digest-of (desc-key desc)) (:chunk-desc cursor0)))
                                  (throw (ex-info (str "Cannot resume: chunk " ci " of this source is not the chunk the "
                                                       "interrupted import was reading. The source changed.")
                                                  {:error :import/resume-mismatch :field :chunk-desc :chunk ci})))
                              raw (vec (dt/delivered!
                                        (<?- ((:read chunk-src) desc opts))
                                        {:op :read-chunk :chunk desc}
                                        "a dump chunk could not be read"))
                              n-raw (count raw)
                              ;; The whole chunk is PREPARED before any of it is
                              ;; batched, as it always was: a malformed record
                              ;; fails the import before this chunk's batches
                              ;; commit. Per record, with the net-removed count as
                              ;; it stood BEFORE that record — what a resumable
                              ;; cursor taken at its first output covers.
                              prepared (into []
                                             (map (fn [r] (let [before @removed]
                                                            [before (prepare-one r)])))
                                             (subvec raw (min (long skip) n-raw)))]
                          (recur
                           (next cs)
                           (inc ci)
                           0
                           ;; raw records [skip, n-raw) of this chunk
                           (loop [ri (long skip) acc acc]
                             (if (>= ri n-raw)
                               acc
                               (let [[removed-before outs] (nth prepared (- ri (long skip)))
                                     ;; counters as they stand BEFORE this raw record:
                                     ;; what a cursor taken at its first output covers
                                     snap {:dropped (:dropped acc) :removed removed-before}]
                                 (recur
                                  (inc ri)
                                  (loop [os (seq outs) first? true acc acc]
                                    (if (nil? os)
                                      acc
                                      ;; Already resolved and transformed by `prepare-one`.
                                      ;; The xform sees a plain [e a v t op] with source ids
                                      ;; and never an internal SysRef; dropping is
                                      ;; expressed by emitting nothing.
                                      (let [rec (first os)]
                                        (if rec
                                          (let [t (nth rec 3)
                                                ;; A position in a stream means "everything
                                                ;; before it" only when transactions arrive
                                                ;; in order; a resumable import refuses one
                                                ;; whose `t` goes backwards (an old
                                                ;; `:sort? false` dump that predates the
                                                ;; manifest's `:sorted?`).
                                                _ (when (and resumable? (number? (:last-t acc))
                                                             (< (long t) (long (:last-t acc))))
                                                    (throw (ex-info (str "Cannot import this source resumably: its transactions "
                                                                         "arrive out of order (t " t " after " (:last-t acc)
                                                                         "), as a {:sort? false} dump does. Re-export it "
                                                                         "with {:sort? true}, or import without :resume?.")
                                                                    {:error :import/resume-unordered-source
                                                                     :t t :after (:last-t acc)})))
                                                ;; Flush at a TRANSACTION boundary once the
                                                ;; batch is full — but never wait forever for
                                                ;; one. A stream whose records all carry the
                                                ;; same `t` (a database built by ONE large
                                                ;; `transact`, or by `load-entities`, exported
                                                ;; and re-imported) never satisfies
                                                ;; `(not= t last-t)`, so without the second
                                                ;; clause nothing flushes and the whole dump
                                                ;; accumulates here — defeating the
                                                ;; `:chunk-size` + `:batch-size` bound this
                                                ;; loop exists to provide, on exactly the
                                                ;; databases big enough to need it.
                                                ;;
                                                ;; Splitting a transaction across two
                                                ;; `load-entities` calls is safe: the target
                                                ;; tx id lives in `migration-state[:tids]`,
                                                ;; which is threaded across calls, so both
                                                ;; halves land on ONE transaction with order
                                                ;; and grouping intact.
                                                ;;
                                                ;; A resumable import flushes only at the
                                                ;; FIRST output of a raw record, so a batch
                                                ;; always ends on a raw-record boundary —
                                                ;; the only kind of position a cursor can
                                                ;; name.
                                                acc (if (and (or first? (not resumable?))
                                                             (or (and (>= (long (:n acc)) batch-size)
                                                                      (not= t (:last-t acc)))
                                                                 (>= (long (:n acc)) hard-max)))
                                                      (let [b (:batch acc)
                                                            cur (when resumable?
                                                                  (cursor-fn :in-progress ci desc ri snap
                                                                             (when (= t (:last-t acc)) t)
                                                                             (:prev acc) (:head-max-tx acc)))
                                                            r (<?- (flush-batch! conn b
                                                                                 on-error (:migration acc)
                                                                                 progress opts cur))]
                                                        (-> acc
                                                            (update :errors into (:errors r))
                                                            (assoc :migration (:migration r))
                                                            (assoc :head-max-tx (or (:max-tx r) (:head-max-tx acc)))
                                                            (assoc :prev [import-id :in-progress ci ri])
                                                            (assoc :batch [] :n 0)))
                                                      acc)]
                                            (recur (next os) false
                                                   (-> acc
                                                       (update :batch conj rec)
                                                       (update :n inc)
                                                       (assoc :last-t t))))
                                          (recur (next os) false (update acc :dropped inc))))))))))))))
          ;; The completion arity, once, after the last chunk. A transducer
          ;; holding a partial group — `partition-all`, or a custom one buffering
          ;; until some boundary — emits it here and nowhere else; without this
          ;; the tail of the stream is silently dropped.
          ;; The completion arity emits any partial group the transducer held.
          ;; Those are outputs with no corresponding input in this pass, so they
          ;; reduce the net-removed count.
              residue (if step (vec (step [])) [])
              _ (vswap! removed - (count residue))
              last-batch (into (:batch final) residue)
              ;; The last batch commits the cursor as COMPLETE, so a run
              ;; interrupted after it resumes straight into verification.
              last-flush (<?- (flush-batch! conn last-batch
                                            on-error (:migration final)
                                            progress opts
                                            (when resumable?
                                              (cursor-fn :complete (:chunk final) nil 0
                                                         {:dropped (:dropped final) :removed @removed}
                                                         nil (:prev final) (:head-max-tx final)))))
              errors (-> (into (:errors final) (:errors last-flush))
                         (into @bad))
          ;; the mapping the whole import built — the `:tids` half is where the
          ;; transaction count comes from
              migration (:migration last-flush)
              hist?  (boolean (:history? source-meta))
          ;; What this import ADDED. Identical to the whole-database count for
          ;; the ordinary empty-target import, where `live-before` is 0.
              live   (- (long (imported-datom-count @conn hist?)) live-before)
              dropped (long (+ (long (:dropped final)) (long @removed)))
          ;; A translator that DROPS records makes the dump's own count the wrong
          ;; expectation — the mismatch is the transformation working, not a
          ;; failure. Subtracting the drops keeps the check meaningful (records
          ;; that should have landed and did not are still caught) instead of
          ;; either failing spuriously or being switched off, which is how people
          ;; learn to ignore verification output.
              ;; A FINISHED import whose target has been written to since can no
              ;; longer be counted against its source: the count would be the
              ;; import's plus everything after it. Say so instead of failing.
              vres (if (and done? (not= (long (:max-tx @conn)) (long (:max-tx cursor0))))
                     {:verified? nil
                      :verification {:status :skipped :reason :target-changed-since-import
                                     :actual live}}
                     (verification-result {:verify? (:verify? opts)
                                           :source-count (:expected-count source-meta)
                                           :dropped dropped :live live :on-error on-error}))
              verified? (:verified? vres)
          ;; The EXACT number of source transactions, taken from the id mapping's
          ;; `:tids` — one entry per distinct source `t`, already in hand, so
          ;; this costs nothing.
          ;;
          ;; The batcher's own counter cannot do this. It counts TRANSITIONS
          ;; between adjacent `t` values, which equals the transaction count only
          ;; when every transaction's records are contiguous — true for a sorted
          ;; dump and false for `:sort? false`, where `export-records-streaming`
          ;; makes two passes over :eavt and emits a transaction's schema/meta
          ;; datoms in the first and its data datoms in the second. Measured: a
          ;; 13-transaction database reported 25.
              tx-count (tx-total (:tids migration))]
      ;; Same cljs hazards as the heap warning above — `*err*` and `format` exist
      ;; on neither path — and this one had no guard at all. Left as-is until the
      ;; move to .cljc, where both warnings become one portable helper rather
      ;; than two hand-written `binding` forms.
      ;; `max-tx` drift compares the restored database's numbering against the
      ;; source's. That is a meaningful claim about a RESTORE and a meaningless
      ;; one about a merge, where the target's numbering was never supposed to
      ;; match.
          (when-let [src-max-tx (and (not (:merge? opts)) (:max-tx source-meta))]
            (let [drift (- (long (:max-tx @conn)) (long src-max-tx))]
              (when-not (zero? drift)
                (warn! (str "[datahike.migrate] max-tx drifted by "
                            (if (pos? drift) "+" "") drift
                            " (source " src-max-tx ", restored " (:max-tx @conn)
                            "): the restored database numbers its transactions"
                            " differently, so datom `tx` components differ from the"
                            " source's and `as-of` / `since` / `tx-range` shift with"
                            " them. Entity ids, attributes and values are unaffected."
                            " A faithful restore drifts by 0.")))))
          (let [refs (when (:check-refs? opts)
                       (dangling-refs @conn (get opts :dangling-sample 10)))]
            (when (and refs (pos? (long (:count refs))))
              (warn! (str "[datahike.migrate] " (:count refs) " ref value(s) in the imported "
                          "database name an entity that holds no datoms. This is expected "
                          "when an :xform dropped the entities being pointed at; it is also "
                          "what a wrong :eids mapping produces. Sample: "
                          (pr-str (:sample refs)))))
            (cond-> {:datom-count live
       ;; "The records were transformed", which is what makes `:dropped` and any
       ;; count mismatch expected rather than a fault.
                     :transformed? (boolean xform)
                     :dropped     dropped
       ;; ZERO for a faithful restore. It used to be +1 per `load-entities`
       ;; CALL -- so +N for N batches -- because `transact-entities-directly`
       ;; bumped max-tx once per call on top of the correct bump per source
       ;; transaction. That skipped an id at every batch boundary and stretched
       ;; the numbering, which is not cosmetic: a datom carries its `tx`, so
       ;; the same dump imported at two `:batch-size` settings produced
       ;; databases whose datoms differed, and `as-of` / `since` / `tx-range`
       ;; with them. The per-call bump is gone; this stays because a non-zero
       ;; drift now means something real (a merge, or a target that was not
       ;; empty) and an operator should be told. nil when the dump records no
       ;; source max-tx.
                     :max-tx-drift (when-let [src-max-tx (and (not (:merge? opts)) (:max-tx source-meta))]
                                     (- (long (:max-tx @conn)) (long src-max-tx)))
                     :merged?     (boolean (:merge? opts))
       ;; How many entity ids the import had to REMEMBER. Zero under a function
       ;; policy (`:offset`, `:preserve`), which is the whole reason a function
       ;; is allowed: the default accumulates one entry per source entity, and
       ;; that map is what the heap warning above is about. A count rather than
       ;; the map itself, so reporting it retains nothing.
                     :id-map-size (let [m (:eids migration)] (if (map? m) (count m) 0))
       ;; Which entity ids this import created, so a caller that merged can find
       ;; what it just added without diffing the database.
                     :eid-range   (let [after (:max-eid @conn)]
                                    (when (> (long after) (long max-eid-before))
                                      [(inc (long max-eid-before)) (long after)]))
                     :tx-count    tx-count
                     :max-tx      (:max-tx @conn)
                     :verified?   verified?
                     :verification (:verification vres)
                     :recommended-heap (:recommended-heap mem)
                     :errors      errors}
              refs (assoc :dangling-refs refs)
              resumable? (assoc :import-id import-id
                                :resumed? (boolean cursor0)
                                :resumed-from (when cursor0
                                                (select-keys cursor0 [:status :chunk :offset])))))))))))

(defn- run-import
  "`run-import*`, releasing the scratch of a pre-replay sort on both the success
   and the failure path. Here rather than in a `finally`, for the reason
   `run-index-build` gives."
  [conn source-meta mem chunk-src opts]
  (let [sorter-cell (volatile! nil)]
    (async+sync
     (get opts :sync? true) *default-sync-translation*
     (go-try-
      (let [res (try (dt/delivered!
                      (<?- (run-import* conn source-meta mem chunk-src opts sorter-cell))
                      {:op :import} "the import ended without a result")
                     (catch #?(:clj Throwable :cljs :default) e e))]
        (when-let [close! @sorter-cell] (close!))
        (if (instance? #?(:clj Throwable :cljs js/Error) res) (throw res) res))))))

;; ---------------------------------------------------------------------------
;; the index-build path (opt-in, `:build-indexes? true`)

(defn build-indexes-refusal
  "Why this import cannot take the index-build path, as a sentence, or nil.

   Every clause is a property the bulk builder cannot REPRODUCE, not a feature
   it merely lacks — the point of refusing rather than degrading is that an index-build
   import must be indistinguishable from the transact import it replaces, and
   the four traps below are the ways it would not be:

   `:merge?` / a non-empty target — building index trees from sorted input
     cannot apply the upsert semantics `load-entities` applies when datoms meet
     data that is already there. A complement, not a temporary gap.

   a non-persistent-set index — `di/init-index-sorted` is implemented for
     persistent-set only; hitchhiker-tree is deprecated.

   `:attribute-refs? true` — a fresh database of that shape already holds
     implicit system datoms. `export-records` filters them out of the dump,
     so the bulk builder would need to supply them when constructing the indexes.

   a secondary index in the dump's schema — `build-family!` builds the six
     primary trees and nothing else, and `db->stored` would then publish a db
     whose `:secondary-index-keys` are absent while its schema declares them.

   Two clauses that USED to be here are gone, and neither was a property the
   builder cannot reproduce — they were descriptions of an implementation:

   `:sync? false` said \"the sort and the tree build are blocking\". The sort is,
     on both runtimes, because every read in it is a synchronous local file read;
     the tree build is not, and `di/init-index-sorted` has had a partial-cps
     ClojureScript arm for as long as this refusal existed.

   ClojureScript said \"`datahike.migrate.init` is `.clj`\". It is `.cljc`.

   Note there is nothing left to refuse on that axis: `assert-sync-supported!`
   refuses `{:sync? true}` on ClojureScript at the public entry points, so cljs
   necessarily arrives here async, and the JVM keeps its synchronous path
   through the same `async+sync` source.

   Refusals are checked and reported TOGETHER as one message rather than
   one-at-a-time, so a caller learns everything blocking them in a single run."
  [conn manifest opts]
  (let [config (:config @conn)
        schema (or (:schema manifest) {})
        reasons
        (cond-> []
          (:merge? opts)
          (conj ":build-indexes? builds indexes from scratch and cannot merge into existing data")

          (not= :datahike.index/persistent-set (:index config))
          (conj (str ":build-indexes? needs the persistent-set index, this database uses "
                     (:index config)))

          (:attribute-refs? config)
          (conj ":build-indexes? does not support :attribute-refs? true")

          (some (fn [[_ entry]] (and (map? entry) (:db.secondary/type entry))) schema)
          (conj ":build-indexes? does not build secondary indexes, and this dump's schema declares one")

          ;; Not defensiveness for its own sake: `ids/build-mapping` decides
          ;; whether a VALUE is a ref by looking the attribute up in this schema,
          ;; and a ref value may point forward to an entity whose own datoms come
          ;; later. With no schema every ref value passes through unmapped, which
          ;; is invisible whenever the mapping happens to be the identity — the
          ;; usual case for an empty target — and silently produces dangling refs
          ;; when it is not. Every dump this exporter writes carries `:schema`.
          ;;
          ;; Keyed on the KEY's absence, not on an empty map: a
          ;; `:schema-flexibility :read` database declares no attributes, so its
          ;; `ident-schema` is legitimately `{}` — and it can hold no refs
          ;; either, since `:db.type/ref` requires a declaration. Empty is fine;
          ;; missing means the manifest is not one of ours.
          (not (contains? manifest :schema))
          (conj ":build-indexes? needs the dump's schema to remap ref values, and this manifest carries none")

          ;; `:offset` is the one policy this path cannot honour: it positions a
          ;; dump ABOVE the target's current `:max-eid`, which only means something
          ;; when the target has data — and a non-empty target is refused by
          ;; `check-target!`, `:merge?` on the line above.
          ;;
          ;; A caller-supplied mapping used to be refused alongside it, on the
          ;; reasoning that both are for fitting a dump around existing data. True
          ;; of `:offset` and not of a mapping: a mapping is how a caller states
          ;; final ids UP FRONT, which is precisely what a bulk build needs — the
          ;; sort order is over those ids, so they must be known before the sort,
          ;; and `ids/build-mapping` exists only because the streaming path cannot
          ;; supply them. A caller who already had them was made to pay for the
          ;; O(entities) map anyway; `estimate-import-memory` calls that map the
          ;; dominant, unavoidable term, and at ~1e8 entities it is what puts the
          ;; import out of reach of the machine running it.
          (= :offset (:eids opts))
          (conj (str ":build-indexes? does not support :eids :offset; it positions a dump"
                     " above a target's existing ids, and this path only ever builds into"
                     " an empty database")))]
    (when (seq reasons)
      (apply str "cannot build indexes directly: " (interpose "; " reasons)))))

(defn- reduce-source-records
  "Reduce `rf` over the dump's sysref-resolved, `:xform`ed records, ONE CHUNK AT
   A TIME. `async+sync`: the accumulator in sync mode, a channel of it otherwise.

   ## Why a fold and not a seq

   This used to be `source-records`, returning a fresh lazy seq that each pass
   reduced over. That cannot survive `:sync? false`: `((:read chunk-src) c opts)`
   returns a CHANNEL there, and a `go` state machine does not park inside a
   `lazy-seq` body — the identical constraint `run-import` documents under \"Why
   chunks and not a reducer\", and the reason `reduce-dump-records` lost its
   streaming arm. So the read moves to a statement position in an explicit chunk
   `loop`, and the caller is handed a fold instead of a seq.

   The chunk loop is also what keeps the memory bound the seq had. Emphatically
   not

     (mapcat #((:read chunk-src) % opts) (:chunks chunk-src))

   which is what this was two revisions ago and which read the WHOLE dump into
   memory before the sort saw a record: `mapcat` is `(apply concat (map f coll))`
   and `map` over a CHUNKED collection evaluates `f` for a whole 32-element block
   at once, while a dump has far fewer than 32 chunk files — 14 for the
   1.4M-datom database this was measured on. Measured: pulling ONE record decoded
   14 of 14 chunks; one chunk at a time, the same import decoded 4 and completed
   in a 256 MB heap where the eager version died. That is also why the OOM was
   insensitive to `:sort-buffer`.

   `rf` must not PARK. It is applied inside a `reduce` here, so an await in it
   would be invisible to the go block — the same rule `reduce-dump-records`
   states for its own `rf`. Both callers only compute and write to the spool,
   which is what makes the fold seam sufficient: the spool is read back with
   synchronous `fs` primitives on both runtimes, so everything downstream of this
   function can go back to being a lazy seq.

   Called ONCE PER PASS, and each call builds a FRESH transducer instance. That
   is sound only because `:xform` is documented as pure: two instances see the
   same input in the same order, so they produce the same output.

   `counter`, when given, is a volatile incremented once per record BEFORE the
   transducer sees it — the pre-transform count, which is what makes verification
   meaningful after a dropping `:xform`.

   The transducer is stepped ONE RECORD AT A TIME from a fresh `[]`, which is
   exactly what `run-import`'s `prepare-one` does, rather than through `sequence`.
   Two reasons, and the first is a bug this had:

     * `sequence` SHORT-CIRCUITS. `(take 25)` stops pulling after 25 records, so
       the counter above saw 25 inputs instead of the dump's 55, `dropped` came
       out 0, and verification failed on a transducer that had worked perfectly.
       Stepping explicitly always consumes the whole input.
     * it makes `:xform` semantics identical between the two import paths by
       construction, rather than by two implementations agreeing.

   `reduced?` is unwrapped per record, and the completion arity runs once after
   the last chunk so a transducer holding a partial group flushes it."
  [sref-db chunk-src opts counter rf init]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [read-chunk (:read chunk-src)
          ;; the index-build path refuses :attribute-refs?, so this resolves
          ;; against the target exactly as before
          sids (system-ids sref-db nil)
          step (when-let [xf (:xform opts)] (xf conj))
          ;; wrapped ONCE, around `rf` — so it covers the transducer's output and
          ;; the completion arity's residue without a second call site to forget
          rf (if (or (= :skip (:validate-records? opts))
                     (= :collect (:on-error opts)))
               rf
               (fn [a r] (mman/validate-record! r) (rf a r)))]
      (loop [cs (seq (:chunks chunk-src)) acc init]
        (if (nil? cs)
          ;; The completion arity, once, at the end of the PASS — not per chunk,
          ;; where a stateful transducer would flush a group the stream had not
          ;; finished.
          (if step (reduce rf acc (step [])) acc)
          (let [records (dt/delivered! (<?- (read-chunk (first cs) opts))
                                       {:op :read-chunk :chunk (first cs)}
                                       "a dump chunk could not be read")]
            (recur (next cs)
                   (reduce (fn [a record]
                             (let [r (->> record (resolve-sysrefs sids)
                                          (resolve-attr-refs sref-db (:ident-timeline opts)))]
                               (when counter (vswap! counter inc))
                               (if step
                                 (let [o (step [] r)]
                                   (reduce rf a (if (reduced? o) @o o)))
                                 (rf a r))))
                           acc records)))))))))

;; Distinct transaction ids, for the report's `:tx-count`.
;;
;; This exists because the obvious cheap trick does not work: a dump carries NO
;; `:db/txInstant` records at all — measured, 0 of them in a 24-record dump
;; spanning 6 transactions — so counting tx entities counts nothing.
;; `export-records` projects datoms, and datahike keeps txInstant in the tx
;; entity rather than in the datom stream this reads.
;;
;; Two implementations, and they do NOT cost the same. On the JVM it is a
;; `java.util.BitSet` offset by `tx0`: a transaction id IS `tx0 + k` for a small
;; k, so one bit per POSSIBLE transaction is exact and costs ~125 KB per million
;; transactions, where a `HashSet` of boxed Longs would cost a few hundred times
;; that. ClojureScript has no BitSet, and a hand-rolled one over a typed array is
;; not worth writing for a counter, so it is a `js/Set` of the ids themselves:
;; O(DISTINCT TRANSACTIONS) boxed numbers rather than one bit per possible
;; transaction. That is a real asymmetry, not parity — a million-transaction
;; dump costs tens of megabytes on Node against 125 KB on the JVM — and it is
;; accepted only because the term stays well under the spool and the sort's own
;; window, both of which are proportional to the whole database.
(defn- tx-counter [] #?(:clj (java.util.BitSet.) :cljs (js/Set.)))

(defn- tx-seen! [counter t]
  #?(:clj (.set ^java.util.BitSet counter (int (- (long t) (long c/tx0))))
     :cljs (.add counter t))
  nil)

(defn- tx-seen?
  "Has the fold marked `x` as a transaction? Any value: a tuple's ref slot can
   hold any integer, so the range is checked before anything is subtracted."
  [counter x]
  (and (integer? x)
       #?(:clj (and (<= (long c/tx0) x (+ (long c/tx0) Integer/MAX_VALUE))
                    (.get ^java.util.BitSet counter (int (- (long x) (long c/tx0)))))
          :cljs (.has counter x))))

(defn- tx-cardinality [counter]
  #?(:clj (.cardinality ^java.util.BitSet counter)
     :cljs (.-size counter)))

(defn- run-index-build
  "Build all six index trees from the dump directly and publish them in ONE
   commit, instead of replaying the dump through `load-entities`.

   ## Two passes over the dump, three over a normalised file

   1. `ids/build-mapping` — the COMPLETE id mapping, before anything is
      written. A bulk build needs final ids before sorting, because the sort
      order is over those ids; the incremental allocation
      `transact-entities-directly` does cannot supply them. Skipped entirely
      under `:eids :preserve`, which is the default here.
   2. Rewrite every record through that mapping and write the result to a
      temporary chunked CBOR spool. The dump is not read again: the three sorts
      read the spool, which is already sysref-resolved, transformed and remapped.
      `:hash` and the schema datoms are collected in the same pass, since the
      records are streaming past anyway.
   3. Three external sorts of the spool — one per index family — each feeding
      both trees of its family (see the namespace docstring on why six trees
      need three sorts).

   ## Where the asynchrony is, and where it is not

   `async+sync`, so one source compiles into a synchronous JVM path and a
   ClojureScript one. Only TWO things in the sequence are ever asynchronous:

     * the dump read, which is why passes 1 and 2 go through
       `reduce-source-records`' chunk loop rather than a lazy seq;
     * the tree build, which on ClojureScript is partial-cps (see
       `init/build-index!`).

   Everything between them is synchronous on both runtimes, and the SPOOL is
   what makes that true: it is written once from the async read and then read
   back with `fs` synchronous primitives (`readSync` on Node), so the three
   sorts and the currentness folds stay ordinary lazy seqs. That property is
   worth preserving — losing it would mean pushing `go` state machines through
   the merge sort.

   ## The guard, and why it is not a `finally`

   `guard/writing!` is taken BEFORE the first tree is built and released only
   after the commit that publishes the root. Everything in between is written to
   the store while the branch head still names the previous (empty) snapshot, so
   a concurrent collector would classify it as garbage. The commit runs inside
   the writer, and the writer delivers its callback only after `reset!`ing the
   connection — so awaiting the publish is exactly the right span.

   The release is explicit on both the success and the failure path, INSIDE the
   go block, and NOT a `try/finally` — for the reason `import-db` records at its
   store arm: in async mode the body hands back a channel, so a `finally` fires
   the moment it is handed back, which here would drop the guard before a single
   node had been written and delete the spool out from under the sorts. Same for
   the temp-directory cleanup.

   ## `source-schema` does NOT install the schema

   It was called `schema`, which reads as \"the schema this build installs\" and
   is not what it is. The installed schema is derived from the schema DATOMS in
   the record stream, by `init/schema-from-records` below — so a source must
   emit its own schema datoms, and this argument cannot substitute for them.

   What it IS: how to READ the records. Two uses, both about interpretation
   rather than declaration:

     * `ref?`, on every record, to decide whether a ref VALUE should raise
       `:max-eid`. An entity that is only ever pointed AT — never the `e` of any
       datom — still occupies an id, and missing it lets a later transact
       allocate that id and silently resurrect the reference.
     * `ids/build-mapping` and `ids/apply-mapping`, under `:eids :allocate`
       only, which must rewrite ref values as ids rather than leave them as
       opaque numbers.

   For a datahike dump the two agree by construction: the manifest's `:schema`
   and the schema datoms come from the same database. Nothing CHECKS that they
   agree, which does not matter yet and will as soon as a caller supplies both
   independently — see the record-source seam work, where a source declaring one
   schema and emitting another would compute `:max-eid` from the wrong ref set."
  [conn source-meta source-schema mem chunk-src opts]
  ;; The SAME defaults `run-import` applies, and for the same reason: they are
  ;; applied here rather than in `import-db` because `run-import` is also
  ;; called directly. Missing them once already cost this path its
  ;; verification — `:verify?` read as nil, so every index-build import reported
  ;; `:verified? nil` and checked nothing.
  ;; `:eids :preserve` by DEFAULT, unlike the streaming path, whose default is
  ;; `:allocate`. The target is empty, so there is nothing for a source id to
  ;; collide with, and preserving them is both the cheaper and the more
  ;; faithful answer: no O(entities) map, one less read of the dump, and a
  ;; restore that reproduces its source's ids exactly. `:allocate` remains
  ;; available for a caller who wants the dump renumbered densely.
  (let [opts       (merge {:verify? true :on-error :abort :sync? true
                           :eids :preserve
                           ;; see `await-writer` / `release-when-landed!`;
                           ;; `import-db` passes its own
                           ::pending-write (atom nil)}
                          opts)
        opts       (update opts :eids #(or % :preserve))
        ;; `reduce-source-records` reads the timeline from `opts`; it arrives in
        ;; `source-meta`, which is where a dump's format dependencies live.
        opts       (cond-> opts
                     (:ident-timeline source-meta)
                     (assoc :ident-timeline (:ident-timeline source-meta)))
        db0        @conn
        config     (:config db0)
        keep-hist? (boolean (:keep-history? config))
        store      (:store db0)
        ;; The build's nodes go through a pending buffer of its own. The
        ;; connection's is shared with every transaction committing on it
        ;; meanwhile, and a flush draining it wrote (or, failing, lost) nodes
        ;; of a commit that was not the build's.
        own-store (dwriting/with-own-pending-writes store)
        store-id   (dh-store/canonical-store-id store (:store config))
        ;; 200k, not the export path's 1,000,000.
        ;;
        ;; `spill-runs` holds `run-size` records in memory, sorts them, and
        ;; spills — so this number IS the sort's peak heap, and at a million
        ;; five-element vectors it is the largest term in the whole import
        ;; now that the id map is gone under `:preserve`. Worse, `spill-runs`
        ;; does not spill at all when the input fits in one run, so a
        ;; million-record default means every database up to a million
        ;; records is sorted ENTIRELY in memory — exactly the case a bounded
        ;; heap cannot afford.
        ;;
        ;; Lower is not free: fewer records per run means more runs and a
        ;; deeper merge (`reduce-runs` handles the fan-in). 200k trades a
        ;; little merge depth for a bound an operator can reason about, and
        ;; `:sort-buffer` raises it for anyone who has the heap.
        run-size   (get opts :sort-buffer 200000)
        progress   (or (:progress-fn opts) (constantly nil))
        spool-codec (get opts :spool-codec mz/default-codec)
        ;; The index BUILDER's mode, which is NOT the import's — and this is the
        ;; one place the two must not be conflated. `psset/from-sorted-seq` is
        ;; synchronous on the JVM whatever `:sync?` says: it calls `(flush-fn)`
        ;; and ignores the result (persistent_sorted_set.clj:398). So a `false`
        ;; here under a JVM `:sync? false` import would hand the builder channels
        ;; nobody ever takes — the konserve writes would still run, out of band,
        ;; with their errors dropped on the floor and no backpressure at all.
        ;; The ClojureScript builder is partial-cps and does await the flush, and
        ;; `:sync? true` never reaches this function there
        ;; (`assert-sync-supported!` refuses it at the entry points).
        build-sync? #?(:clj true :cljs false)]
    (when (false? (:sufficient? mem))
      (warn! (str "[datahike.migrate] heap warning: importing " (:datoms mem)
                  " datoms needs about " (:recommended-heap mem)
                  "; this runtime's limit is " (:current-max-heap mem) ".")))
    (async+sync
     (:sync? opts) *default-sync-translation*
     (go-try-
      (let [tmp   (if-let [d (:scratch-dir opts)]
                    (fs/temp-dir-under! d "dh-index-build")
                    (fs/temp-dir! "dh-index-build"))
            token (guard/writing! store-id)
            ;; A build writes trees for hours that nothing names until the
            ;; publishing commit. The checkpoint root starts empty and gains
            ;; each family's key as it completes (`:on-family-built` below), so
            ;; a collector in any process spares finished work; the family in
            ;; flight is covered by the guard (this process) and the sweep
            ;; floor (others).
            checkpoint-record (atom {:meta {:datahike/commit-id (random-uuid)}
                                     :config (:config @conn)})
            ;; The database the root is taken on is also the one it is released
            ;; on. A cleanup can run after a writer timeout, when dereferencing
            ;; the connection may reload the head from the storage that is
            ;; failing, or after the connection was released, when it throws.
            root-db @conn
            [build-root stop-build-renewal! build-lost]
            (quiet-root! root-db :checkpoint @checkpoint-record "index build")
            ;; The family IN FLIGHT flushes nodes for possibly longer than any
            ;; sweep floor. Capture every key the build writes (a konserve
            ;; write hook) and fold them into the checkpoint's
            ;; :datahike.gc/keys on a short cadence; a completed family's tree
            ;; then covers them and the set is dropped (:on-family-built).
            captured-keys (atom #{})
            checkpoint-degraded (atom nil)
            ;; ONE writer path for the checkpoint record, serialized by a lock:
            ;; the 2-second folder and the family-completion callback otherwise
            ;; interleave — a fold prepared before a completion could land after
            ;; it and resurrect a stale record, and their separate resets could
            ;; drop the next family's first keys. A failed write is remembered
            ;; (:degraded) and surfaced at publish.
            checkpoint-lock #?(:clj (Object.) :cljs nil)
            write-checkpoint! #?(:clj (fn []
                                        (locking checkpoint-lock
                                          (let [rec (assoc @checkpoint-record
                                                           :datahike.gc/keys @captured-keys)]
                                            (try (roots/set-record! @conn build-root rec {:sync? true})
                                                 (catch Throwable e
                                                   (reset! checkpoint-degraded (.getMessage ^Throwable e))
                                                   (log/warn :datahike/gc-root-checkpoint-failed
                                                             {:error (.getMessage ^Throwable e)}))))))
                                 :cljs (fn [] nil))
            ;; held here: the hook is removed by a cleanup that can run after
            ;; the connection is released
            build-store (:store @conn)
            hook-id #?(:clj (when build-root
                              (let [store (:store @conn)
                                    id (keyword "datahike.migrate" (str "build-capture-" (random-uuid)))]
                                (k/add-write-hook! store id
                                                   (fn [{:keys [key]}]
                                                     (when (uuid? key)
                                                       (swap! captured-keys conj key))))
                                id))
                       :cljs nil)
            stop-capture! #?(:clj (when build-root
                                    (let [stop (async/chan)
                                          folded (atom 0)]
                                      (async/go-loop []
                                        (let [[_ port] (async/alts! [stop (async/timeout 2000)])]
                                          (when-not (= port stop)
                                            (let [n (count @captured-keys)]
                                              (when (> n @folded)
                                                (reset! folded n)
                                                (write-checkpoint!)))
                                            (recur))))
                                      (fn []
                                        (async/close! stop)
                                        (when hook-id (k/remove-write-hook! build-store hook-id)))))
                             :cljs nil)
            res
            (try
              (let [;; ---- pass 1, ONLY under :allocate ----
                    ;; `:preserve` needs no mapping at all, and skipping it
                    ;; removes BOTH the O(entities) map and one of the two reads
                    ;; of the dump. That is not a micro-optimisation:
                    ;; `estimate-import-memory` calls the id map "the dominant,
                    ;; unavoidable term", and it is what would put a big restore
                    ;; over a bounded heap. It is avoidable here precisely
                    ;; because the target is empty — there is nothing for a
                    ;; source id to collide with.
                    ;;
                    ;; `build-mapping`'s body is `(reduce-records rf init)`, so
                    ;; handing it the async fold makes it return that fold's
                    ;; channel unchanged. The park happens inside
                    ;; `reduce-source-records`' own go block, not inside this
                    ;; closure — which the state machine could not enter.
                    ;; A caller-supplied mapping is used AS the mapping and pass 1 is
                    ;; skipped entirely — that is the point of supplying one. It needs no
                    ;; `:tids`: transaction ids are not remapped by an `:eids` policy on
                    ;; either path (`eid-policy` says so), so `lookup-id` on an absent
                    ;; `:tids` returns them unchanged, and a caller who wants them moved
                    ;; owes that in the records themselves.
                    caller-mapping (let [m (:eids opts)]
                                     (when-not (keyword? m) m))
                    txs      (tx-counter)
                    mapping  (cond
                               ;; a ref to a transaction the dump has reached keeps
                               ;; its id, as the transaction does; the caller's
                               ;; mapping is for entities
                               caller-mapping {:eids caller-mapping
                                               :tids (fn [x] (when (tx-seen? txs x) x))}
                               (= :allocate (:eids opts))
                               (<?- (ids/build-mapping
                                     {:schema source-schema
                                      :system-entities (:system-entities db0)
                                      :max-eid (:max-eid db0)
                                      :max-tx (:max-tx db0)}
                                     (fn [rf init]
                                       (reduce-source-records db0 chunk-src opts nil rf init))))
                               :else nil)
                    ;; ---- pass 2: normalise to the spool, collecting what we can see ----
                    ;; COMPRESSED scratch. This spool holds the whole database,
                    ;; and it used to be raw CBOR while the dump it came from was
                    ;; gzipped — several times the dump's size in scratch, which
                    ;; an operator had to discover rather than be told.
                    spool    (init/open-spool! tmp spool-codec
                                               (get opts :spool-chunk-size
                                                    init/default-spool-chunk-size))
                    raw-n    (volatile! 0)
                    schema?  (fn [record] (let [a (nth record 1)]
                                            (or (ds/schema-attr? a) (ds/entity-spec-attr? a))))
                    ref?     (fn [a] (= :db.type/ref (:db/valueType (get source-schema a))))
                    tuple-slots (memoize #(ids/tuple-ref-slots source-schema %))
                    ;; No `try/finally` around the fold to close the spool. In
                    ;; async mode the fold IS a channel, so a `finally` would
                    ;; flush the spool before a record had been read; and there
                    ;; is nothing to release on the failure path anyway — a spool
                    ;; file is a file in `tmp`, which the cleanup below removes
                    ;; whichever way this ends.
                    state    (<?- (reduce-source-records
                                   db0 chunk-src opts raw-n
                                   (fn [acc record]
                                     ;; seen before its records are mapped, so a ref
                                     ;; to its own transaction is recognised
                                     (let [t0 (nth record 3)]
                                       (when (and caller-mapping (integer? t0) (>= t0 (long c/tx0)))
                                         (tx-seen! txs t0)))
                                     (let [r (if mapping
                                               (ids/apply-mapping mapping source-schema record)
                                               record)
                                           n (inc (long (:n acc)))
                                           e (nth r 0) a (nth r 1) v (nth r 2) t (nth r 3)]
                                       ;; `tx0` PARTITIONS the id space — entity ids below
                                       ;; it, transaction ids at or above — and every
                                       ;; consumer downstream reads it that way, the running
                                       ;; `:max-eid` below included. A caller-supplied
                                       ;; mapping is the one thing that can land an ENTITY
                                       ;; above the line, and nothing further on would
                                       ;; notice: the datom is written, `:max-eid` counts it
                                       ;; as 0, and the import reports success while
                                       ;; publishing a `:max-eid` a later transact will
                                       ;; allocate straight through, on top of live data.
                                       ;; Sizing a mapping against `emax` rather than `tx0`
                                       ;; is the easy way to get here — it looks like four
                                       ;; times the room — so it is checked, not documented.
                                       ;;
                                       ;; One entity above the line is legitimate: a
                                       ;; transaction this import has already seen. A
                                       ;; source may write a fact LATER about a past
                                       ;; transaction (Datomic allows
                                       ;; `[:db/add old-tx :tx/note "x"]`), and its `e`
                                       ;; is that transaction's id. Records arrive in `t`
                                       ;; order, so a past transaction is always seen
                                       ;; before such a fact.
                                       (when (and caller-mapping
                                                  (not= (long e) (long t))
                                                  (>= (long e) (long c/tx0))
                                                  (not (tx-seen? txs e)))
                                         (throw (ex-info
                                                 (str "The :eids mapping put entity " e
                                                      " at or above tx0 (" c/tx0 "), and it is"
                                                      " not a transaction seen earlier. Entity ids"
                                                      " must stay below it — that is where"
                                                      " transaction ids begin, and an entity"
                                                      " there is indistinguishable from one.")
                                                 {:error :import/eid-above-tx0 :entity-id e
                                                  :tx0 c/tx0 :record record})))
                                       ;; Below `e0` is no entity id at all. A caller
                                       ;; mapping that does not name an id passes it
                                       ;; through unchanged on this path, and a source
                                       ;; may use negative ids for entities it only needs
                                       ;; to be DISTINCT (the Datomic source's provenance
                                       ;; schema does) — written as is, they would be
                                       ;; datoms on a negative entity.
                                       (when (and caller-mapping
                                                  (or (neg? (long e))
                                                      (and (ref? a) (number? v) (neg? (long v)))))
                                         (throw (ex-info
                                                 (str "The :eids mapping left a negative id in record "
                                                      (pr-str r) ". On the index-build path an id the"
                                                      " mapping does not name is written as is; the"
                                                      " mapping must name every id, negative ones"
                                                      " included.")
                                                 {:error :import/eid-below-e0 :record record})))
                                       ((:add! spool) r)
                                       (when (>= (long t) (long c/tx0))
                                         (tx-seen! txs t))
                                       (when (zero? (rem n 100000))
                                         ;; `{:phase .. :datoms ..}` — the shape
                                         ;; every other progress callback in this
                                         ;; namespace uses, so one progress-fn
                                         ;; serves both import paths.
                                         (progress {:phase :normalise :datoms n}))
                                       (-> acc
                                           (update :n inc)
                                           (update :hash + (if (nth r 4)
                                                             (hash (d/datom e a v))
                                                             0))
                                           ;; O(1) running maxima, so `:preserve`
                                           ;; needs no mapping to derive them
                                           ;; from. `tx0` PARTITIONS the id space
                                           ;; — entity ids below it, transaction
                                           ;; ids at or above — which is what
                                           ;; makes a single comparison enough.
                                           ;; Ref VALUES count towards max-eid
                                           ;; too: a ref may name an entity that
                                           ;; holds no datoms of its own, and a
                                           ;; later allocation landing on that id
                                           ;; would silently resurrect the
                                           ;; reference.
                                           ;; A tuple's ref elements the same.
                                           (update :max-eid max
                                                   (if (< (long e) c/tx0) (long e) 0)
                                                   (if (and (ref? a) (number? v) (< (long v) c/tx0))
                                                     (long v) 0)
                                                   (reduce (fn [m x] (if (< (long x) c/tx0) (max m (long x)) m))
                                                           0
                                                           (some-> (tuple-slots a) (ids/tuple-refs v))))
                                           (update :max-tx max (long t))
                                           (cond-> (schema? r) (update :schema-recs conj r)))))
                                   {:n 0 :hash 0 :schema-recs []
                                    :max-eid (long (:max-eid db0)) :max-tx (long (:max-tx db0))}))
                    ;; flushes the tail chunk; the files are the spool
                    spool-files ((:close! spool))
                    ;; ---- the schema-derived fields, from the dump's own datoms ----
                    sfields  (init/schema-from-records db0 (:schema-recs state))
                    rschema  (:rschema sfields)
                    index-config (assoc (:index-config config)
                                        :indexed (:db/index rschema)
                                        :sync? build-sync?
                                        :flush-fn (dwriting/bulk-flush-fn own-store build-sync?)
                                        ;; Grow the checkpoint root as families
                                        ;; complete. Non-parking, synchronous —
                                        ;; the seam's contract in init.cljc.
                                        :on-family-built
                                        #?(:clj (when build-root
                                                  (fn [family current temporal]
                                                    ;; Record-field spelling: :eavt -> :eavt-key /
                                                    ;; :temporal-eavt-key, matching db->stored.
                                                    ;; Families are sequential, so every key
                                                    ;; captured so far belongs to the family
                                                    ;; just completed: its detached tree now
                                                    ;; covers them and the set is dropped —
                                                    ;; under the same lock as the folder, so
                                                    ;; no stale fold can land after this.
                                                    (let [k (keyword (str (name family) "-key"))
                                                          tk (keyword (str "temporal-" (name family) "-key"))
                                                          idx-name (:index (:config @conn))]
                                                      (locking checkpoint-lock
                                                        (reset! captured-keys #{})
                                                        (swap! checkpoint-record
                                                               (fn [r]
                                                                 (cond-> (assoc r k (di/with-storage idx-name current nil))
                                                                   temporal (assoc tk (di/with-storage idx-name temporal nil))))))
                                                      (write-checkpoint!))))
                                           :cljs nil))
                    ;; ---- three sorts, six trees ----
                    ;; Announced, because this is the long phase and it emits
                    ;; nothing while it runs: three external sorts and six tree
                    ;; builds over the whole database, with no per-record
                    ;; callback to hang progress on.
                    _        (progress {:phase :build-indexes :datoms (:n state)})
                    ;; `(:sync? opts)`, NOT `build-sync?`: the last argument is
                    ;; the SHAPE `build-indexes!` hands back, and this import
                    ;; awaits it. The builder's own mode travels in
                    ;; `index-config` above. Passing `build-sync?` here meant a
                    ;; JVM `:sync? false` import awaited a plain map — "No
                    ;; implementation of method: :take! of protocol: ReadPort".
                    indexes  (<?- (init/build-indexes! own-store (:index config) index-config rschema
                                                       keep-hist?
                                                       #(init/spool-records spool-files spool-codec)
                                                       run-size tmp (:sync? opts)))
                    fields   (merge sfields
                                    ;; Rebound from the build's storage to the
                                    ;; connection's: a transaction on the
                                    ;; published database writes its nodes
                                    ;; through the tree's storage, and only the
                                    ;; connection's buffer is drained by a commit.
                                    (into {} (map (fn [[k idx]]
                                                    [k (di/with-storage (:index config) idx (:storage store))]))
                                          indexes)
                                    ;; The running maxima from pass 2, for EVERY
                                    ;; mapping. They are folded over the records
                                    ;; AFTER remapping and already count ref values,
                                    ;; so they are exact by construction and do not
                                    ;; scan the finished trees.
                                    ;;
                                    ;; This used to read `(dec (:next-eid mapping))`
                                    ;; whenever a mapping existed, on the grounds that
                                    ;; an allocator knows its own maxima. True, and
                                    ;; equal to the fold — asserted below in
                                    ;; `migrate-init-import-test` so the two cannot
                                    ;; drift — but it made the field depend on the
                                    ;; mapping's SHAPE rather than on the records: a
                                    ;; computed mapping has no `:next-eid`, so
                                    ;; `(long nil)` threw. One source for both.
                                    {:max-eid (:max-eid state)
                                     :max-tx  (:max-tx state)
                                     :hash    (:hash state)
                                     ;; inert for persistent-set (every index op
                                     ;; takes it as `_op-count`), and
                                     ;; hitchhiker-tree — the only index that
                                     ;; reads it — is refused above.
                                     :op-count (:n state)})
                    ;; ---- verified BEFORE the publish ----
                    ;; The database the publish would commit, counted while
                    ;; nothing names it yet: a failed check throws here and
                    ;; publishes nothing, and the unnamed trees are left to the GC
                    ;; like those of any other failed build. It used to be
                    ;; counted after the publish, so a failure left the import
                    ;; committed behind the exception. Reading it needs the
                    ;; build's last nodes written first: the cache may have
                    ;; evicted them, and the commit has not written them yet.
                    _        (<?- (dwriting/flush-pending-nodes! own-store (:sync? opts)))
                    live (long (imported-datom-count (merge db0 fields)
                                                     (boolean (:history? source-meta))))
                    ;; NET removed by the transducer, exactly as `run-import`
                    ;; counts it — a transducer may expand as well as filter, so
                    ;; an input becoming three makes this negative, which RAISES
                    ;; the expectation. Subtracting it keeps the check meaningful
                    ;; (records that should have landed and did not are still
                    ;; caught) rather than either failing spuriously on a working
                    ;; transformation or being switched off.
                    dropped (- (long @raw-n) (long (:n state)))
                    vres (verification-result {:verify? (:verify? opts)
                                               :source-count (:expected-count source-meta)
                                               :dropped dropped :live live
                                               :on-error (:on-error opts)})
                    verified? (:verified? vres)
                    ;; Awaited the way `flush-batch!` awaits the writer, and for
                    ;; the same reason: `throwable-promise` is derefable AND
                    ;; parkable on the JVM, while ClojureScript has only the
                    ;; promise-chan. A bare `deref` here would not compile there.
                    _        #?(:clj (do (assert-root-kept! build-lost "index build")
                                          ;; The atom only hears renewals; read the
                                          ;; registry itself at the gate.
                                         (when build-root
                                           (roots/assert-live! @conn build-root nil {:sync? true}))
                                         (when-let [why @checkpoint-degraded]
                                           (warn! (str "[datahike.migrate] a checkpoint update failed during this "
                                                       "build (" why "); a collector in another process may have "
                                                       "swept unpublished nodes older than its sweep floor. "
                                                       "If the imported database reads back wrong, re-run the import."))))
                                :cljs nil)
                    p        (dwriter/publish-built-db! conn fields)
                    ;; Captured and rethrown outside the handler (core.async
                    ;; cannot park inside a `catch`). Every publish failure is
                    ;; the store's or the writer's, never a record's, so it is
                    ;; `:import/apply-failed` — a timeout included.
                    pub      (try {:rep (dt/delivered!
                                         (<?- (await-writer p opts {:op :publish-built-db}))
                                         {:op :publish-built-db}
                                         "the writer answered the publish without a report")}
                                  (catch #?(:clj Exception :cljs :default) e {:ex e}))
                    _        (when-let [e (:ex pub)]
                               (throw (ex-info (str "Import aborted: publishing the built indexes failed — "
                                                    (ex-message e)
                                                    (when (= :writer/timeout (dt/ex-error e))
                                                      (str " This import keeps its GC guard and renews its "
                                                           "GC root until the publish resolves. A collector "
                                                           "in another process spares the built trees only "
                                                           "while that root's lease holds; if this process "
                                                           "stalls past it, a late publish can name swept "
                                                           "nodes.")))
                                               {:error :import/apply-failed
                                                :cause-error (dt/ex-error e)
                                                :op :publish-built-db}
                                               e)))
                    report   (:rep pub)
                    _        (when-not (or (and (map? report) (contains? report :db-after))
                                           (instance? #?(:clj Throwable :cljs js/Error) report))
                               (throw (ex-info (str "Import aborted: the writer answered the publish with "
                                                    (pr-str report) " instead of a report.")
                                               {:error :import/apply-failed
                                                :cause-error :writer/malformed-reply
                                                :op :publish-built-db})))
                    _        (when (instance? #?(:clj Throwable :cljs js/Error) report)
                               (throw #?(:clj (dt/error->ex-info report) :cljs report)))
                    refs (when (:check-refs? opts)
                           (dangling-refs @conn (get opts :dangling-sample 10)))]
                (when (and refs (pos? (long (:count refs))))
                  (warn! (str "[datahike.migrate] " (:count refs) " ref value(s) in the imported "
                              "database name an entity that holds no datoms. Sample: "
                              (pr-str (:sample refs)))))
                (cond-> {:datom-count live
                         :build-indexes?       true
                         :transformed? (boolean (:xform opts))
                         :dropped     dropped
                         ;; The index-build path does not transact, so `max-tx`
                         ;; is exactly the source's — none of the +1 the
                         ;; streaming import reports, because nothing bumps it on
                         ;; the way in.
                         :max-tx-drift (when-let [src (:max-tx source-meta)]
                                         (- (long (:max-tx @conn)) (long src)))
                         :merged?     false
                         ;; ZERO under `:preserve`, which is the point of it: the
                         ;; heap warning is about this number.
                         ;; `map?`-guarded, mirroring the streaming path's own
                         ;; `:id-map-size`: a computed mapping is not counted, and
                         ;; `count` on one throws rather than answering 0. Reporting 0
                         ;; is right in substance — no id map exists, which is the
                         ;; reason to supply one.
                         :id-map-size (let [m (:eids mapping)] (if (map? m) (count m) 0))
                         :eid-range   (let [after (long (:max-eid @conn))
                                            before (long (:max-eid db0))]
                                        (when (> after before) [(inc before) after]))
                         :tx-count    (tx-cardinality txs)
                         :max-tx      (:max-tx @conn)
                         :verified?   verified?
                         :verification (:verification vres)
                         :recommended-heap (:recommended-heap mem)
                         :errors      []}
                  refs (assoc :dangling-refs refs)))
              ;; Throwable: an Error must still release the root, the renewal,
              ;; the guard and the scratch — same posture as import's cleanup.
              (catch #?(:clj Throwable :cljs :default) e e))]
        ;; The guard closes and the scratch goes away on BOTH paths, here rather
        ;; than in a `finally` — see the docstring. The guard and the root must
        ;; outlive the publish. Awaited, they do: `publish-built-db!`'s promise
        ;; resolves only after the writer has committed and `reset!` the
        ;; connection. A publish that TIMED OUT has not resolved and may still
        ;; land, so `release-when-landed!` defers the release until it does.
        ;; The spool is local scratch the publish never reads; it goes now.
        (let [db root-db]
          (release-when-landed!
           opts
           (fn []
             (try
               #?(:clj (when stop-capture! (stop-capture!)) :cljs nil)
               (quiet-release-root! db build-root stop-build-renewal!)
               (finally (guard/done! store-id token))))))
        (doseq [n (or (fs/list-names tmp) [])] (fs/delete! (fs/join tmp n)))
        (fs/delete! tmp)
        (if (instance? #?(:clj Throwable :cljs js/Error) res) (throw res) res))))))

(defn- refuse-resumable-index-build!
  "`:resume?` is implemented for the streaming import only. The index-build path
   publishes in ONE commit at the end, so there is no committed batch to resume
   from; its checkpoints are a separate design."
  [opts]
  (when (and (:resume? opts) (:build-indexes? opts))
    (throw (ex-info (str "{:resume? true} is not supported with {:build-indexes? true} yet: the "
                         "index build publishes in one commit at the end, so there is no "
                         "committed batch to resume from. Use the streaming import to resume.")
                    {:error :import/resume-unsupported-on-index-build}))))

(defn- resume-preflight!
  "Every refusal a resumable import makes up front, run before the import
   writes ANYTHING — the carried blobs included, which `import-db` restores
   before the first batch. `run-import*` repeats the same checks; they read and
   never write. That includes the descriptor the cursor stands at: the chunk
   this source hands back there must be the one the interrupted run read."
  [conn source-meta chunk-src opts]
  (when (:resume? opts)
    (refuse-resumable-index-build! opts)
    (let [c (resume-cursor! @conn (resume-identity source-meta chunk-src opts) source-meta opts)]
      (when (and c (:chunk-desc c))
        (let [d (nth (vec (:chunks chunk-src)) (long (:chunk c)) ::none)]
          (when (or (= ::none d)
                    (not= (digest-of ((or (:desc-id chunk-src) identity) d)) (:chunk-desc c)))
            (throw (ex-info (str "Cannot resume: chunk " (:chunk c) " of this source is not the chunk the "
                                 "interrupted import was reading. The source changed.")
                            {:error :import/resume-mismatch :field :chunk-desc :chunk (:chunk c)}))))))))

(defn ^:no-doc resume-baseline
  "The target's `:max-eid` when the resumable import its head cursor records
   began — nil unless `opts` resume THAT import (same source, same options).
   For a source that checks its id layout against the target before importing
   (`datahike.migrate.datomic/import-from-datomic!`): by the resume the
   import's own entities sit above that baseline."
  [db source-meta chunk-src opts]
  (when (:resume? opts)
    (when-let [c (import-cursor db)]
      (let [ident (resume-identity source-meta chunk-src opts)]
        (when (and (= (:source-id c) (:source-id ident))
                   (= (:opts-digest c) (:opts-digest ident)))
          (get-in c [:counts :max-eid-before]))))))

(defn- import-via
  "Pick the import path. `:build-indexes? true` REFUSES rather than falls back: silently
   taking the slow path when the caller asked for the fast one turns a
   configuration mistake into a mysterious performance report, and every reason
   in `build-indexes-refusal` is something the caller can act on."
  [conn manifest mem chunk-src opts]
  (refuse-resumable-index-build! opts)
  (if (:build-indexes? opts)
    (if-let [why (build-indexes-refusal conn manifest opts)]
      (throw (ex-info why {:error :import/build-indexes-refused :reason why}))
      (run-index-build conn (manifest->source-meta manifest)
                       (or (:schema manifest) {}) mem chunk-src opts))
    (run-import conn (manifest->source-meta manifest) mem chunk-src opts)))

(defn records->chunk-src
  "Wrap a seq of records as a `chunk-src`, splitting ONLY at transaction boundaries.

   For a source small enough to hold, or one that is already a lazy seq from
   somewhere cheap. A source that can address its own storage — a dump's chunk
   files, a Datomic `t` range — should build `{:chunks … :read …}` directly
   instead, because descriptors it computes itself are cheap where these are not
   (see the memory note on `import-source`).

   `n` is a MINIMUM, not a maximum: a chunk grows past it until `t` changes, so a
   transaction is never split across chunks. Splitting one would hand the
   importer a partial transaction, and the batcher's flush rule keys on `t`
   changing."
  ([records] (records->chunk-src records default-batch-size))
  ([records n]
   ;; `vec`, not the lazy seq: `:chunks` IS the descriptor list here — each chunk
   ;; is its own descriptor — and the importer holds it for the whole run.
   ;;
   ;; SO THIS HELPER MATERIALIZES THE WHOLE SOURCE, and it is the one place that
   ;; breaks `import-source`'s own rule that a descriptor be "small, data-free
   ;; metadata … never the records themselves". Measured: 3M records OOM at
   ;; -Xmx256m before the importer reads one. It is a CONVENIENCE for a source
   ;; small enough to hold, not a way to stream — a source that can address its
   ;; own storage (a file offset, a `t` range) must build cheap descriptors and
   ;; a `:read` that fetches, which is the whole point of the two-key shape.
   ;;
   ;; The tx-alignment rule lives in `tx-aligned-chunks`, shared with
   ;; `export-to-sink`, so the two cannot disagree about what a chunk is.
   (let [chunks (vec (tx-aligned-chunks records n))]
     {:chunks chunks
      ;; the descriptors are the records, so they identify the source exactly
      ;; (`resume-identity`)
      :descriptors-are-records? true
      ;; `:read` is `<?-`'d by the importer, so under `:sync? false` it must
      ;; return a CHANNEL — a plain collection raises
      ;; "No implementation of method: :take! of protocol: ReadPort".
      ;; `default-sync?` is FALSE on ClojureScript, so returning the vector
      ;; directly broke every Node caller by default. Measured before this.
      :read   (fn [chunk opts]
                (async+sync (get opts :sync? default-sync?)
                            *default-sync-translation*
                            (go-try- chunk)))})))

(defn import-source
  "Import records from ANY source into `conn`. **Experimental.**

   The medium-agnostic core `import-db` uses for dumps, exposed so a caller can
   supply records from somewhere that is not a datahike dump — Datomic, a
   triple stream, pre-sorted synthetic data. `import-db` is this function plus a
   dump-specific preamble (manifest, checksums, capabilities, blobs); both meet
   at the same importer, so neither can drift from the other.

   `chunk-src` is `{:chunks [descriptor …] :read (fn [descriptor opts] -> records)}`.

   ## What the source owes

   1. Records are `[e a v t op]`: `a` a keyword ident, `v` a real value (`nil` is
      not storable), `t` the source's transaction id, `op` a boolean.
   2. ORDER is `(t, kind, e, a, op)` — the same order `export-db` writes and
      `datahike.migrate.sort/sort-key` documents. Inside a transaction, `kind`
      is: its `:db/txInstant`, then data retractions, ident retractions, remaining
      schema records, and data assertions. This releases a name before another
      entity claims it, regardless of entity id.
      Records are applied one at a time; a source in plain `(t, e, a, op)`
      order can fail a transaction that changes the schema and writes data, or
      hands a unique value to an entity with a lower id.

      Within each group, order records with the same entity and attribute
      by `op` so a retraction precedes its replacement.
   3. `t` MUST VARY. The batcher flushes on `(and (>= n batch-size) (not= t last-t))`,
      so a source that stamps every record with one `t` never reaches a flush and
      buffers the whole stream. `:max-pending` is the backstop, not the design.
   4. The source EMITS ITS OWN SCHEMA DATOMS. The installed schema is derived from
      the record stream; `:schema` here only feeds ref detection on the
      index-build path.
   5. `:read` must be RE-ENTRANT — `verify` and the index build read chunks more
      than once — and should return a realized, bounded collection. The importer
      `mapv`s it immediately, so laziness buys nothing and a lazy read holding a
      file handle across chunks would be a leak.

   ## Async: `:read` may park, `:xform` may not

   This is the whole reason the seam yields CHUNKS rather than taking a reducing
   function. `run-import`'s docstring has the history: a reducing function is a
   closure, the `go` state machine does not enter one, and an async import could
   never have been expressed through it. Chunks put the read and the write at
   statement positions the machine can see.

   So:

     :read    is `<?-`'d. Under `:sync? false` it MUST return a channel — a plain
              collection raises \"No implementation of method: :take! of protocol:
              ReadPort\". That is also the licence to do real IO in it: a Datomic
              log read, an HTTP fetch, a file read. `default-sync?` is FALSE on
              ClojureScript, so this is the DEFAULT path there, not the exotic one.
     :xform   runs synchronously inside the importer's `go` block and must be
              PURE — no IO, no parking. A parked take inside a transducer cannot
              be reached by the state machine.

   `records->chunk-src` handles the `:read` side for you; a hand-written source
   must do it, and `async+sync` + `go-try-` is how the rest of this namespace does.

   ## Memory

   RECORDS stream: one chunk plus one batch is live at a time. DESCRIPTORS do
   not — the importer holds `chunk-src` for the whole run, so a realized
   descriptor list stays reachable. `:chunks` may be lazy, but a descriptor must
   be small, data-free metadata (a file name, a `t` range), never the records
   themselves.

   ## Opts

   Everything `import-db` takes (`:batch-size` `:xform` `:eids` `:merge?`
   `:build-indexes?` `:on-error` `:sync?` …) plus:

     :source-meta  {:history? :sorted? :expected-count :max-tx :ident-timeline
                    :system-idents}, all
                   OPTIONAL. `:sorted? false` with `:history? true` says the
                   records are not in transaction order; they are then sorted
                   before the replay (see `open-import-sorter`). Saying nothing
                   means they are in order. Absent `:expected-count` only means the count check
                   has nothing to compare against; absent `:max-tx` only means no
                   drift warning. A source that knows none of them passes none.

                   `:ident-timeline` is `{attribute-entity [[t ident] ...]}` and
                   is needed only by a source that names a RENAMED attribute by
                   entity — a `#datahike/attr` in the `a` slot — which is how a
                   source avoids baking a naming decision into its records. See
                   `manifest/ident-timeline`; `resolve-attr-refs` then picks the
                   name this target needs, which differs by `:attribute-refs?`.
                   A source that names attributes by keyword needs none of it.

                   `:system-idents` is `{source-eid ident}` for the source's
                   system entities, as a dump's manifest carries it. With it, a
                   SysRef and a schema value name system entities in the
                   source's own numbering, and the import translates them by
                   ident. Without it, they must already be the target's ids.
     :schema       source schema map, index-build path only (ref detection).

   ## Verification is DECLINED, not defaulted away

   `:verify?` stays `true` by default here, exactly as for a dump: a source that
   declares an `:expected-count` is held to it, and one that declares none must
   pass `{:verify? false}` and thereby say so. That is the existing contract —
   see `migrate-source-test/a-source-that-knows-no-count-can-still-import` — and
   it is deliberate: a caller who simply forgot `:expected-count` should be told,
   not quietly given an unverified import.

   ## What this does NOT do

   Does NOT do what only a dump needs: no manifest, no checksums, no blob
   restore, no capability or format-version check. A non-dump caller has nothing
   to check them against."
  ([conn chunk-src] (import-source conn chunk-src {}))
  ([conn chunk-src opts]
   (mman/ensure-conn conn "import-source")
   (assert-sync-supported! opts)
   (assert-sizes-positive! opts)
   (msch/validate-opts! msch/ImportOpts opts "import-source")
   ;; `:on-error :collect` has no meaning on the index-build path, so it is
   ;; REFUSED rather than quietly ignored. `run-index-build` carries none of the
   ;; streaming path's `collect-apply!` / `record-fault?` machinery, and
   ;; `reduce-source-records` SKIPS `validate-record!` entirely under `:collect`.
   ;; Measured, one source and one set of opts through both paths: streaming gave
   ;; `[:OK 10 [{:error :import/malformed-record …}]]`, the index build gave
   ;; `[:OK 11 []]` — a nil-valued datom written into the index and zero errors
   ;; claimed. That was reachable only through a corrupt dump; making
   ;; `:build-indexes?` reachable from a record source would have made it routine.
   (when (and (:build-indexes? opts) (= :collect (:on-error opts)))
     (throw (ex-info (str "{:on-error :collect} is not supported with {:build-indexes? true}: "
                          "the index-build path neither validates records nor collects faults, "
                          "so a malformed record is written into the index and reported as no "
                          "error at all. Use the streaming import to collect faults.")
                     {:error :import/collect-unsupported-on-index-build})))
   (refuse-resumable-index-build! opts)
   (let [smeta (:source-meta opts)
         opts (merge {:sync? default-sync?} opts)]
     (async+sync
      (:sync? opts) *default-sync-translation*
      (go-try-
       ;; `nil` manifest throughout: every check inside degrades to a no-op on an
       ;; absent manifest, which is what makes this callable at all.
       (check-target! conn nil opts)
       (if (:build-indexes? opts)
         ;; `(select-keys opts [:schema])`, NOT `{:schema (:schema opts)}` and not
         ;; `nil`. The clause tests `(contains? manifest :schema)`, so a literal
         ;; map is ALWAYS true and turns the guard into a no-op — measured, a
         ;; source with no schema under `:eids :allocate` then produced a ref
         ;; pointing at an entity that does not exist (`#{[3 101]}` where the
         ;; schema gives `#{[3 4]}`), the exact silent dangling ref that clause
         ;; exists to prevent. `nil` was wrong the other way: always true, so this
         ;; branch was DEAD and refused by naming a manifest a record source can
         ;; never have.
         (if-let [why (build-indexes-refusal conn (select-keys opts [:schema]) opts)]
           (throw (ex-info why {:error :import/build-indexes-refused :reason why}))
           ;; `mem` is nil: it feeds only the heap warning and the report's
           ;; `:recommended-heap`, and `(false? (:sufficient? nil))` is false, so
           ;; a source with no size estimate simply gets no heap advice.
           (<?- (run-index-build conn smeta (or (:schema opts) {}) nil chunk-src opts)))
         (<?- (run-import conn smeta nil chunk-src opts))))))))

(defn- restore-blobs!
  "Put the dump's carried `:db.type/store-ref` bytes into the target store, before
   any datom that names them is loaded.

   Order matters and is the same rule the sync walker follows: a reference must
   never exist without its referent, or a reader between the two steps sees a
   dangling pointer. Blobs are content-addressed, so restoring one twice is
   idempotent and a re-run cannot corrupt anything.

   A dump that declares blobs it could NOT carry (`:external` — bytes that lived
   outside the source store, e.g. a bucket a browser PUT to directly) is refused
   unless the caller passes `:accept-external-blobs? true`. The restored database
   would name objects this import did not place, and that has to be a decision
   rather than something discovered later by a failing read."
  [conn manifest source opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (when-let [store-refs (:store-refs manifest)]
      (mblobs/check-importable store-refs opts)
      (when (seq (:carried store-refs))
        (<?- (with-blob-reader source opts #(mblobs/copy-in! (:store @conn) store-refs % opts))))))))

;; ---------------------------------------------------------------------------
;; the commit graph: export and replay
;;
;; `export-graph` writes every branch as a commit graph, like `git
;; fast-export`; `import-db` recognises such a dump and replays it. The graph
;; logic itself is in `datahike.migrate.graph`; this is the IO around it.
;; doc/migration.md, "Exporting branches", is the user-facing account.

(def ^:private dump-kind-key :datahike.migrate/dump-kind)

(defn- graph-manifest?
  "Whether `m` is the top-level manifest of a commit-graph dump."
  [m]
  (= mg/kind (get m dump-kind-key)))

(defn- refuse-graph-on-cljs!
  "The commit-graph export and replay are JVM-only for now: they are exercised
   and verified on the JVM alone (branch!/merge! replay, pin enumeration, the
   per-line history scans), and a half-working cljs path would write or
   restore a graph nobody has checked."
  [what]
  #?(:clj nil
     :cljs (throw (ex-info (str what ": commit-graph dumps are supported on the JVM only. "
                                "Export or import them with JVM datahike; on ClojureScript, "
                                "export-db/import-db handle one branch's snapshot dump.")
                           {:error :migrate/graph-unsupported-platform}))))

(defn- read-graph-manifest
  "The top-level manifest of a commit-graph dump at directory `source`, or nil
   when `source` is not a directory holding one (a snapshot dump, a legacy
   file, anything else: the snapshot reader then reports what it is)."
  [source]
  ;; a store target first, before any filesystem path is built: in a
  ;; browser there is no filesystem, and a store import must not need one
  (when-not (mstore/store-target? source)
    (let [f (str source)
          mf (fs/join f "manifest.edn")]
      (when (and (fs/directory? f) (fs/exists? mf))
        (let [m (try (read-manifest-map (fs/slurp-text mf))
                     (catch #?(:clj Exception :cljs :default) _ nil))]
          (when (graph-manifest? m) m))))))

(defn- delete-tree!
  "Remove a directory and everything below it. For a line the exporter writes
   again after deciding differently about it."
  [p]
  (when (fs/directory? p)
    (doseq [n (or (fs/list-names p) [])]
      (delete-tree! (fs/join p n))))
  (fs/delete! p))

(defn- line-dir-name [i]
  (let [s (str i)]
    (str "lines/" (apply str (repeat (- 6 (count s)) "0")) s)))

(defn- commit-db
  "The database stored at commit `cid`, read-only. A commit the export
   captured and can no longer read is an error, never a nil to compute with."
  [store cid opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (or (<?- (dv/commit-as-db store cid opts))
        (throw (ex-info (str "export-graph: commit " cid " vanished while the export ran "
                             "(a collection with a cutoff?). Export again.")
                        {:error :export/graph-commit-vanished :commit cid}))))))

(defn- graph-heads
  "`{branch commit-id}` for the selected branches (all when `selected` is
   nil), read from the branch heads."
  [store selected opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [all (set (<?- (k/get store :branches nil opts)))
          wanted (if selected (set selected) all)
          unknown (remove all wanted)]
      (when (seq unknown)
        (throw (ex-info (str "export-graph: no such branch " (pr-str (vec (sort unknown)))
                             ". This database has " (pr-str (vec (sort all))) ".")
                        {:error :export/unknown-branch :unknown (vec (sort unknown))
                         :branches (vec (sort all))})))
      (loop [bs (seq (sort wanted)) heads (sorted-map)]
        (if-let [b (first bs)]
          (let [rec (<?- (k/get store b nil opts))
                cid (get-in rec [:meta :datahike/commit-id])]
            (when-not cid
              (throw (ex-info (str "export-graph: branch " b " has no head commit in the store.")
                              {:error :export/branch-without-head :branch b})))
            (recur (next bs) (assoc heads b cid)))
          heads))))))

(def ^:private graph-root-note
  "The note on the `:ref` roots an export takes on the graph it reads: another
   export leaves them out of its own roots."
  "export-graph: the captured graph")

(defn- graph-pins
  "The live durable roots that name a commit: `[{:id :kind :commit}]`, by id.
   A `:checkpoint` names partial state rather than a commit, and is left out,
   and so are the roots a running export holds on its own graph."
  [store opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [live (<?- (roots/live-roots store opts))]
      (vec (sort-by (comp str :id)
                    (for [[id entry] live
                          :when (and (contains? #{:pin :ref} (:kind entry))
                                     (uuid? (:commit-id entry))
                                     (not= graph-root-note (:note entry)))]
                      {:id id :kind (:kind entry) :commit (:commit-id entry)})))))))

(defn- gather-commits
  "Walk the commit records reachable from `root-cids` through parents that
   name commits. `{cid {:id :parents-raw :max-tx}}`; a cid whose record is gone
   is absent, and `resolve-edges` reports the edge that named it."
  [store root-cids opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (loop [queue (vec (distinct root-cids)) seen #{} commits {}]
      (if-let [cid (peek queue)]
        (let [queue (pop queue)]
          (if (contains? seen cid)
            (recur queue seen commits)
            (let [rec (<?- (k/get store cid nil opts))]
              (if (nil? rec)
                (recur queue (conj seen cid) commits)
                (let [raw (vec (get-in rec [:meta :datahike/parents]))]
                  (recur (into queue (filter uuid?) raw)
                         (conj seen cid)
                         (assoc commits cid {:id cid
                                             :parents-raw raw
                                             :max-tx (long (:max-tx rec))
                                             :max-eid (long (or (:max-eid rec) 0))})))))))
        commits)))))

(defn- tx-entity
  "The datoms of transaction entity `t` as comparable vectors: the point read
   the in-line continuity check compares."
  [db t]
  (when (> (long t) (long c/tx0))
    (mapv (fn [dm] [(nth dm 0) (a-ident db (nth dm 1)) (nth dm 2)
                    (d/datom-tx dm) (d/datom-added dm)])
          (api/datoms db :eavt t))))

(defn- broken-pairs
  "The `[parent child]` pairs whose point-read continuity check fails: the
   child's `max-tx` is lower, or the parent's last transaction entity is not
   the same in both snapshots."
  [store commits pairs opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (loop [ps (seq pairs) broken #{}]
      (if-let [[p ch :as pair] (first ps)]
        (let [pt (long (:max-tx (get commits p)))
              ct (long (:max-tx (get commits ch)))]
          (if (< ct pt)
            (recur (next ps) (conj broken pair))
            (let [pdb (<?- (commit-db store p opts))
                  cdb (<?- (commit-db store ch opts))]
              (recur (next ps)
                     (if (= (tx-entity pdb pt) (tx-entity cdb pt)) broken (conj broken pair))))))
        broken)))))

;; --- the consistency check -------------------------------------------------

(defn- nh-attrs
  "The `:db/noHistory` attributes other than `:db/txInstant`: an overwrite
   removes their older values, so a history comparison leaves them out."
  [db]
  (disj (set (dbi/-attrs-by db :db/noHistory)) :db/txInstant))

(defn- digest-tap
  "A digest per threshold `T` over the history records with `t <= T`, leaving
   out `excluded` attributes. Records, not datoms: they carry the entity,
   attribute ident, value, transaction id and added flag, so the digest is
   sensitive to ids, which is what the check needs."
  [thresholds excluded]
  {:ts (vec thresholds) :excluded excluded
   :accs (volatile! (zipmap thresholds (repeat (dig/accumulator))))})

(defn- tap-record!
  "Fold record `r` into `tap`. `bs`, when given, is a delay of its encoding,
   shared by the taps of one scan."
  ([tap r] (tap-record! tap r (delay (mcbor/encode-record r))))
  ([{:keys [ts excluded accs]} r bs]
   (when (and (seq ts) (not (contains? excluded (nth r 1))))
     (let [t (long (nth r 3))]
       (doseq [th ts]
         (when (<= t (long th))
           (vswap! accs update th dig/add-record @bs)))))))

(defn- tap-result [{:keys [accs]}]
  (into {} (map (fn [[th acc]] [th (dig/finalize acc)])) @accs))

(defn- history-digests
  "One scan of `db`'s records (its history when `history?`): a digest per
   threshold."
  [db thresholds excluded history?]
  (let [tap (digest-tap thresholds excluded)]
    (run! #(tap-record! tap %) (export-records db {:history? (boolean history?)}))
    (tap-result tap)))

(defn- datoms-or-nil
  "`api/datoms`, nil when `db` cannot answer the pattern at all (an attribute
   it does not have)."
  [db & components]
  (try (apply api/datoms db :eavt components)
       (catch #?(:clj Exception :cljs :default) _ nil)))

(defn- holds-exact?
  "Whether `db` holds the current datom `e a v` with transaction `t`."
  [db e a v t]
  (boolean (some #(== (long (d/datom-tx %)) (long t)) (datoms-or-nil db e a v))))

(defn- nh-new-ok?
  "False when the END holds a current `:db/noHistory` datom written at or
   below the start's `max-tx` that the start lacks: two lines can differ in
   such a value under one transaction id, and replaying the range after the
   start cannot produce it."
  [start end start-max-tx]
  (every? (fn [a]
            (every? (fn [dm]
                      (or (> (long (d/datom-tx dm)) (long start-max-tx))
                          (holds-exact? start (nth dm 0) a (nth dm 2) (d/datom-tx dm))))
                    (api/datoms end :aevt a)))
          (nh-attrs end)))

(defn- nh-removals
  "The start's current datoms of `attrs` (the `:db/noHistory` attributes of
   BOTH the start and the end) that the end no longer holds exactly: no
   history records their removal, so the line carries it. `[[ident datom] ..]`,
   each datom at its own transaction; `place-removals` decides at which commit
   of the line it is applied."
  [start end attrs]
  (vec (for [a (sort attrs)
             dm (api/datoms start :aevt a)
             :when (not (holds-exact? end (nth dm 0) a (nth dm 2) (d/datom-tx dm)))]
         [a dm])))

(defn- place-removals
  "Where each removal of `removals` (from `nh-removals`) happened: the first
   commit of the line `ids` whose snapshot no longer holds the datom, found by
   bisection over point reads. A removed datom never comes back at its own
   transaction, so 'no longer holds it' is monotone along a line. Returns the
   removal datoms, each retracting at that commit's `max-tx`, or `::invalid`
   when one lands at or below the start's `max-tx` (no transaction of the line
   removed it)."
  [store commits ids removals start-max-tx opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [n (count ids)
          ;; an atom, not a volatile: inside `go` the volatile's type hint is
          ;; lost and `vswap!` reflects
          dbs (atom {})]
      (loop [rs (seq removals) out []]
        (if-let [[a dm] (first rs)]
          (let [k (loop [lo 0 hi (dec n)]
                    (if (< lo hi)
                      (let [mid (quot (+ lo hi) 2)
                            db (or (get @dbs mid)
                                   (let [x (<?- (commit-db store (nth ids mid) opts))]
                                     (swap! dbs assoc mid x)
                                     x))]
                        (if (holds-exact? db (nth dm 0) a (nth dm 2) (d/datom-tx dm))
                          (recur (inc mid) hi)
                          (recur lo mid)))
                      lo))
                t (long (:max-tx (get commits (nth ids k))))]
            (if (<= t (long start-max-tx))
              ::invalid
              (recur (next rs) (conj out (d/datom (nth dm 0) (nth dm 1) (nth dm 2) t false)))))
          out))))))

(defn- removal-records
  "`datoms` as the records an export of `db` would carry."
  [db datoms]
  (let [sys-ents (if (attribute-refs? db) (dbi/-system-entities db) #{})
        sidents (system-idents db)
        renamed (not-empty (set (keys (mman/dump-timeline db true))))]
    (mapv #(datom->record db sys-ents sidents nil renamed %) datoms)))

(defn- live-records
  "`db`'s current datoms of `attrs`, as the records an export of `db`
   carries. Range reads on those attributes only."
  [db attrs]
  (removal-records db (vec (for [a (sort attrs) dm (api/datoms db :aevt a)] dm))))

(defn- live-acc
  "The accumulator of `records` (encoded) at or below `th`."
  [records th]
  (reduce (fn [acc r]
            (if (<= (long (nth r 3)) (long th)) (dig/add-record acc (mcbor/encode-record r)) acc))
          (dig/accumulator) records))

;; --- the state of a commit ---------------------------------------------------

(def ^:private zero-digest
  "The digest of no records."
  (dig/finalize (dig/accumulator)))

(defn- system-schema-keys
  "The keys of a stored schema the bootstrap installs: the implicit schema's
   attributes, and in an attribute-refs database the system entities and their
   idents. Which of them a database holds is the datahike version's, not the
   data's."
  [db]
  (let [si (system-idents db)]
    (-> (into #{} (concat (keys c/non-ref-implicit-schema) (keys c/ref-implicit-schema)))
        (into (keys si))
        (into (vals si)))))

(defn- user-schema
  "`db`'s stored schema map without the entries the bootstrap installs."
  [db]
  (let [sys (system-schema-keys db)]
    (into {} (remove (fn [[k _]] (contains? sys k))) (:schema db))))

(defn- canonical
  "`x` with every map and set in one order, so that equal values print
   equally."
  [x]
  (cond (map? x) (into [:map] (sort-by pr-str (map (fn [[k v]] [(canonical k) (canonical v)]) x)))
        (set? x) (into [:set] (sort-by pr-str (map canonical x)))
        (sequential? x) (mapv canonical x)
        :else x))

(defn- schema-digest
  "The hex SHA-256 of a schema map in canonical form."
  [schema]
  (dig/sha256-hex (pr-str (canonical schema))))

(defn- bootstrap-datom?
  "A datom the target's bootstrap installs: a system entity's, at `tx0`
   (attribute-refs databases only; a plain database's bootstrap is in no
   index)."
  [sys-ents dm]
  (and (contains? sys-ents (nth dm 0)) (<= (long (d/datom-tx dm)) (long c/tx0))))

(defn- schema-record? [a]
  (or (ds/schema-attr? a) (ds/entity-spec-attr? a) (ds/secondary-index-attr? a)))

(defn- commit-scan
  "One read of `db`'s current index and its temporal index: the commit's STATE
   and what the export predicts from it. Returns

     :state        the state digest (`state-digest`): `:current` and
                   `:temporal`, digests of the raw index datoms `[e a v tx
                   added]` (attribute as ident, the bootstrap left out),
                   `:schema` (`schema-digest` of `user-schema`), `:max-tx`,
                   `:max-eid`. With `:exclude {:floor f :end edb}`, the
                   current datoms of `:db/noHistory` attributes (other than
                   `:db/txInstant`) written after `f` that `edb` does not hold
                   are left out of `:current`: a value written and
                   overwritten inside a line, which no history keeps.
     :future       the datoms dated after the commit's `max-tx`
     :anomalies    with `:predict?`, where the state is not what replaying
                   its own history produces: `:fold` (the current index
                   against the fold of the history), `:dedup` (history records
                   the temporal and current index both hold, which the history
                   view shows once), `:netting` (records the export's netting
                   changes: same-transaction pairs, retractions of absent
                   values), `:past` (datoms dated at or before `tx0` that are
                   not the bootstrap). A replay carries a start's anomalies
                   unchanged, and cannot make new ones.
     :digests      with `:taps {k {:th :live-attrs}}`, per `k` the RETAINED
                   digest: of the history records at or below `th` (as
                   `export-records` writes them), without the CURRENT values
                   of `live-attrs` (`:db/noHistory` attributes), which no
                   history records and which are compared on their own
                   (`nh-new-ok?`, the removals). The history such an
                   attribute retained from before it became noHistory stays
                   in, so a purge of it shows.
     :schema-txs   with `:predict?`, the transactions of schema records

   History-view records are read once, merged from the two scans as
   `api/history` merges them."
  [db {:keys [predict? taps exclude]}]
  (let [sys-ents (if (attribute-refs? db) (dbi/-system-entities db) #{})
        sidents (system-idents db)
        max-tx (long (:max-tx db))
        enc (fn [dm] (mcbor/encode-record (datom->record db sys-ents sidents nil nil dm)))
        boot? (partial bootstrap-datom? sys-ents)
        acc #(volatile! (dig/accumulator))
        cur (acc) tmp (acc) crc (acc) past (acc) excl (acc)
        hraw (acc) hnet (acc) fold (acc)
        future (volatile! 0)
        history? (some? (:temporal-eavt db))
        predict? (and predict? history?)
        nh (when exclude (nh-attrs db))
        rc-cache (volatile! {})
        rc? (fn [a] (let [c @rc-cache]
                      (if (contains? c a)
                        (get c a)
                        (let [r (boolean (dbu/history-reads-current? db a))]
                          (vswap! rc-cache assoc a r)
                          r))))
        range! (fn [dm bs]
                 (let [t (long (d/datom-tx dm))]
                   (cond (<= t (long c/tx0)) (vswap! past dig/add-record @bs)
                         (> t max-tx) (vswap! future inc))))
        tap-c (fn [dm]
                (when-not (boot? dm)
                  (let [bs (delay (enc dm))]
                    (vswap! cur dig/add-record @bs)
                    (range! dm bs)
                    (when (and predict? (rc? (nth dm 1)))
                      (vswap! crc dig/add-record @bs))
                    (when exclude
                      (let [a (a-ident db (nth dm 1))]
                        (when (and (contains? nh a)
                                   (> (long (d/datom-tx dm)) (long (:floor exclude)))
                                   (not (holds-exact? (:end exclude) (nth dm 0) a (nth dm 2) (d/datom-tx dm))))
                          (vswap! excl dig/add-record @bs))))))
                dm)
        tap-t (fn [dm]
                (when-not (boot? dm)
                  (let [bs (delay (enc dm))]
                    (vswap! tmp dig/add-record @bs)
                    (range! dm bs)))
                dm)
        cs (map tap-c (di/-all (:eavt db)))
        ts (map tap-t (when history? (di/-all (:temporal-eavt db))))
        prefix (into {} (for [k (keys taps)] [k (acc)]))
        schema-txs (volatile! (sorted-set))]
    (if-not predict?
      (do (run! identity cs) (run! identity ts))
      (let [rec (mman/record-fn db true)
            merged (map (fn [dm] (when-not (boot? dm) (vswap! hraw dig/add-record (enc dm))) dm)
                        (dbu/merge-datoms :eavt (filter #(rc? (nth % 1)) cs) ts))
            ;; the fold: per `[e a v]`, present when its last record asserts
            last-of (volatile! nil)
            close! (fn [] (when-let [l @last-of]
                            (when (d/datom-added l) (vswap! fold dig/add-record (enc l)))))]
        (run! (fn [dm]
                (when-not (boot? dm)
                  (vswap! hnet dig/add-record (enc dm))
                  (when-not (and @last-of (mman/same-eav? @last-of dm)) (close!))
                  (vreset! last-of dm)
                  (let [t (long (d/datom-tx dm))]
                    (when (schema-record? (a-ident db (nth dm 1))) (vswap! schema-txs conj t))
                    (when (and (seq taps) (> t (long c/tx0)))
                      (let [bs (delay (mcbor/encode-record (rec dm)))]
                        (doseq [[k {:keys [th]}] taps]
                          (when (<= t (long th)) (vswap! (get prefix k) dig/add-record @bs))))))))
              (sequence (mman/net-same-tx-pairs db) merged))
        (close!)))
    (cond-> {:state {:current (dig/finalize (dig/subtract @cur @excl))
                     :temporal (dig/finalize @tmp)
                     :schema (schema-digest (user-schema db))
                     :max-tx max-tx
                     :max-eid (long (:max-eid db))}
             :future @future
             :anomalies (cond-> {:past (dig/finalize @past)}
                          predict? (assoc :fold (dig/finalize (dig/subtract @cur @fold))
                                          :dedup (dig/finalize (dig/subtract (dig/combine @tmp @crc) @hraw))
                                          :netting (dig/finalize (dig/subtract @hraw @hnet))))}
      predict? (assoc :schema-txs @schema-txs)
      (seq taps) (assoc :digests (into {} (for [[k {:keys [th live-attrs]}] taps]
                                            [k (dig/finalize (dig/subtract @(get prefix k)
                                                                           (live-acc (live-records db live-attrs) th)))]))))))

(defn- state-digest
  "What a restored commit must reproduce, as `commit-scan` digests it."
  [db]
  (:state (commit-scan db {})))

(defn- needs-raw?
  "Whether replaying `scan`'s commit from nothing cannot reproduce it: it holds
   an anomaly (`commit-scan`) or a datom dated after its `max-tx`."
  [scan]
  (or (pos? (long (:future scan)))
      (some #(not= zero-digest %) (vals (:anomalies scan)))))

(defn- continues?
  "Whether replaying the records of `scan`'s commit after `lo` onto its
   predecessor (`prev`, its scan) reproduces its state, as far as the
   export can tell: no datom dated after its `max-tx`, the same datoms dated
   at or before `tx0` (a replay carries the predecessor's and writes none),
   and, unless a schema record was written in the range, the same anomalies
   (a replay carries them and makes no new ones) and the same schema. A
   schema write can change both legitimately (an attribute that becomes
   cardinality-many keeps its current value in the temporal index too); there
   the import's state check is what stands behind the replay."
  [prev scan lo]
  (and (zero? (long (:future scan)))
       (= (get-in prev [:anomalies :past]) (get-in scan [:anomalies :past]))
       (or (boolean (some #(> (long %) (long lo)) (:schema-txs scan)))
           (and (= (:anomalies prev) (:anomalies scan))
                (= (get-in prev [:state :schema]) (get-in scan [:state :schema]))))))

(defn- start-checks
  "Everything the check needs from each candidate start: its history digest and
   its `commit-scan` (one read), the noHistory removals and the noHistory rule
   (range reads on those attributes only). `{cand {:digest :scan :live-attrs
   :removals :viable?}}`.

   The digest leaves out the CURRENT values of the attributes that are
   `:db/noHistory` at BOTH ends (`:live-attrs`), and keeps the history they
   retained from before they became noHistory: a purge of that history
   inside the line shows as a mismatch. An attribute that changed its policy
   inside the line stays in whole: a value it lost without history while it
   was noHistory then shows as a mismatch, and the line is cut there instead
   of replaying a value that is gone."
  [store commits cands end-db opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (loop [cs (seq cands) out {}]
      (if-let [p (first cs)]
        (let [sdb (<?- (commit-db store p opts))
              pt (long (:max-tx (get commits p)))
              end-nh (nh-attrs end-db)
              both (into #{} (filter end-nh) (nh-attrs sdb))
              scan (commit-scan sdb {:predict? true :taps {::start {:th pt :live-attrs both}}})]
          (recur (next cs)
                 (assoc out p {:digest (get-in scan [:digests ::start])
                               :scan (dissoc scan :digests)
                               :live-attrs both
                               :nh-union (into (nh-attrs sdb) end-nh)
                               :viable? (nh-new-ok? sdb end-db pt)
                               :removals (nh-removals sdb end-db both)
                               :threshold pt})))
        out)))))

(defn- passing
  "The candidates whose start history is a prefix of the end's: the
   noHistory rules hold and the digests agree. With `end-scan` (the end
   directly follows the start), also those the end `continues?`."
  [checks end-digests end-scan]
  (vec (for [[p {:keys [viable? digest scan threshold]}] checks
             :when (and viable? (= digest (get end-digests p))
                        (or (nil? end-scan) (continues? scan end-scan threshold)))]
         p)))

(defn- probe
  "The consistency check of `cands` against commit `end-id` alone, without
   exporting it: `(mg/choose-first-parent commits passing)`. One read per
   candidate, and one of the end."
  [store commits cands end-id opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [edb (<?- (commit-db store end-id opts))
          checks (<?- (start-checks store commits cands edb opts))
          end-scan (commit-scan edb {:predict? true
                                     :taps (into {} (for [[p {:keys [live-attrs threshold]}] checks]
                                                      [p {:th threshold :live-attrs live-attrs}]))})]
      (mg/choose-first-parent commits (passing checks (:digests end-scan) end-scan))))))

;; --- writing a line ----------------------------------------------------------

(def ^:private all-t
  "A threshold above every transaction: the digest of a whole history."
  #?(:clj Long/MAX_VALUE :cljs js/Number.MAX_SAFE_INTEGER))

(defn- line-xform
  "The transducer a line's export runs its END snapshot's records through, in
   the one scan the export makes:

     * a digest per candidate start, over the records at or below its
       `max-tx` (the end's half of the consistency check);
     * the digest of every record, which the import checks the restored end
       against;
     * the entities that are or ever were an attribute (`:db/valueType` or
       `:db/cardinality` asserted on them), for the manifest;
     * the records per commit, for the manifest;
     * with `buckets?`, an accumulator per commit of the records it adds,
       for `inner-commits-exact`;
     * per attribute entity, the transactions inside the line (after
       `floor`) that wrote its `:db/valueType`, `:db/cardinality` or
       `:db/noHistory`, for `cheap-check-sound?`;
     * a reified reference (`:dh.ref/temporal`) that pins a commit of
       `graph-commits` fails the export: the restore gives that commit a new
       id, and the reference would name the old one;
     * only the records after `floor` pass on."
  [{:keys [floor checks highs state count-excluded buckets? graph-commits]}]
  (let [taps (into {} (for [[p {:keys [threshold]}] checks]
                        [p (digest-tap [threshold] #{})]))
        all (digest-tap [all-t] #{})
        ;; per commit, the history records of attributes outside
        ;; `count-excluded`: what each commit should hold, as the end sees it
        hist! (fn [r]
                (when (and count-excluded (seq highs)
                           (not (contains? count-excluded (nth r 1))))
                  (vswap! state update-in [:hist (mg/commit-index-for-t highs (nth r 3))]
                          (fnil inc 0))))
        bucket! (fn [r bs]
                  (when (and buckets? (seq highs))
                    (vswap! state update-in [:buckets (mg/commit-index-for-t highs (nth r 3))]
                            (fnil dig/add-record (dig/accumulator)) @bs)))
        policy! (fn [r]
                  (when (and floor (> (long (nth r 3)) (long floor))
                             (contains? #{:db/valueType :db/cardinality :db/noHistory} (nth r 1)))
                    (vswap! state update-in [:policy (nth r 0)] (fnil conj #{}) (nth r 3))))
        ref! (fn [r]
               (when (and (seq graph-commits) (= :dh.ref/temporal (nth r 1)) (string? (nth r 2)))
                 (when-let [[_ u] (re-find #"(?:^|&)commit=([0-9a-fA-F-]{36})" (nth r 2))]
                   (let [c (parse-uuid u)]
                     (when (contains? graph-commits c)
                       (throw (ex-info (str "export-graph: entity " (nth r 0) " is a reified reference "
                                            "pinning commit " c " of the exported graph (:dh.ref/temporal "
                                            (pr-str (nth r 2)) "). A restore gives that commit a new id, "
                                            "and the reference would still name the old one; references "
                                            "are not translated. Export without that reference, or use "
                                            "export-db.")
                                       {:error :export/graph-commit-reference
                                        :entity (nth r 0) :commit c})))))))
        count! (fn [r]
                 (when (seq highs)
                   (vswap! state update-in [:counts (mg/commit-index-for-t highs (nth r 3))]
                           (fnil inc 0))))]
    (vswap! state assoc :taps taps :all all)
    (fn [rf]
      (fn
        ([] (rf))
        ([acc] (rf acc))
        ([acc r]
         (let [bs (delay (mcbor/encode-record r))]
           (doseq [tap (vals taps)] (tap-record! tap r bs))
           (tap-record! all r bs)
           (bucket! r bs))
         (ref! r)
         (hist! r)
         (policy! r)
         (when (and (contains? #{:db/valueType :db/cardinality} (nth r 1)) (nth r 4))
           (vswap! state update :attrs conj (nth r 0)))
         (if (or (nil? floor) (> (long (nth r 3)) (long floor)))
           (do (count! r) (rf acc r))
           acc))))))

(defn- export-line!
  "Export `db`'s records after `floor` (all of them for nil) to `dir`, through
   `line-xform`. Returns `{:manifest :state :end-digest :manifest-sha256}`."
  [db dir xopts opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [state (volatile! {:attrs #{} :counts {}})
          xf (line-xform (assoc xopts :state state :graph-commits (::graph-commits opts)))
          manifest (<?- (export-db* db dir
                                    (-> (select-keys opts [:sync? :chunk-size :sort-buffer :compression
                                                           :progress-fn])
                                        (assoc :history? (:history? xopts)
                                               :xform xf
                                               :count-source? false
                                               :sort? true))
                                    "export-graph"))]
      {:manifest manifest :state @state
       :end-digest (get (tap-result (:all @state)) all-t)
       ;; binds the line's dump (whose manifest holds its chunks' digests) to
       ;; its entry in the graph manifest
       :manifest-sha256 (dig/sha256-hex (fs/read-bytes (fs/join dir "manifest.edn")))}))))

(def ^:private removals-file
  "The noHistory removals of a line, beside its dump: a CBOR sequence of
   `[e a v t false]` records. Not records OF the dump, because the history
   never held them: a dump's retraction is replayed into history, these are
   applied without one, as the source's transaction applied them."
  "removals.cbor")

(defn- write-removals!
  "Write a line's noHistory removals beside its dump; the manifest entry, or
   nil when there are none."
  [ldir records]
  (when (seq records)
    (let [bs (mcbor/concat-records (mapv mcbor/encode-record records))
          f (fs/join ldir removals-file)
          sink (fs/open-sink f)]
      (try (fs/write! sink bs) (finally (fs/close-sink! sink)))
      (fs/restrict-perms! f false)
      {:file removals-file :count (count records) :sha256 (dig/sha256-hex bs)})))

(defn- read-removals
  "A line's noHistory removals, checked against the manifest's hash."
  [ldir entry]
  (when entry
    (let [bs (fs/read-bytes (fs/join ldir (:file entry)))]
      (when (not= (:sha256 entry) (dig/sha256-hex bs))
        (throw (ex-info (str "Checksum mismatch for " (fs/join ldir (:file entry)))
                        {:error :import/checksum-failed :file (:file entry)})))
      (let [rs (vec (mcbor/decode-records-from bs))]
        (when (not= (count rs) (:count entry))
          (throw (ex-info (str "Line removals at " ldir " hold " (count rs) " records, the manifest says "
                               (:count entry) ".")
                          {:error :import/graph-damaged :file (:file entry)})))
        rs))))

(defn- end-digests-of
  "The end's half of each candidate's check, the retained digest (`commit-scan`):
   the line scan's digest without the end's current values of the
   candidate's `:live-attrs`."
  [state checks edb]
  (into {} (for [[p tap] (:taps state)
                 :let [{:keys [threshold live-attrs]} (get checks p)]]
             [p (dig/finalize (dig/subtract (get @(:accs tap) threshold)
                                            (live-acc (live-records edb live-attrs) threshold)))])))

(defn- line-entry
  "The manifest's description of one written line."
  [i dir kind start ids written removals]
  {:line i :dir dir :kind kind :start start :commits (vec ids)
   ;; how the commits inside the line were verified: `:exact` (each
   ;; against its own history, or a line of one commit) or `:counts`
   ;; (`:verify-commits? false`, `inner-commits-hold?`)
   :inner-check :exact
   :records (get-in written [:manifest :stats :datom-count])
   :manifest-sha256 (:manifest-sha256 written)
   :end-digest (:end-digest written)
   :removals removals})

(defn- commit-entry [commits id line role parents [lo hi] records state]
  {:id id :line line :role role :parents parents
   :max-tx (long hi) :max-eid (long (:max-eid (get commits id)))
   :tx-range [(long lo) (long hi)] :records records
   ;; what the restored commit must reproduce (`commit-scan`), which the
   ;; import checks after replaying it
   :state-digest state})

(defn- raw-loadable?
  "Whether a direct load of `db`'s indexes (`export-raw!`) restores all of
   its state: not where an attribute is a ref (`:attribute-refs?`, whose
   ident maps the load does not build), a secondary index holds values, or a
   datom names a blob the dump would have to carry."
  [db]
  (not (or (attribute-refs? db)
           (seq (:secondary-indices db))
           (mblobs/schema-has-store-refs? db))))

(defn- export-raw!
  "Export `db`'s indexes as they are: its current datoms, then its temporal
   ones, each `[e a v tx added]` (`:current` says how many lead), through
   `line-xform`. For a commit no replay of its history reproduces
   (`needs-raw?`) and whose indexes hold all of its state
   (`raw-loadable?`); the import loads the datoms into the indexes
   directly."
  [db dir opts]
  (let [state (volatile! {:attrs #{} :counts {}})
        xf (line-xform {:floor nil :checks {} :highs [] :state state
                        :graph-commits (::graph-commits opts)})
        n-current (volatile! 0)
        rec (fn [dm] (datom->record db #{} {} nil nil dm))
        manifest (write-chunked! db (assoc (select-keys opts [:compression])
                                           :history? true :count-source? false :sort? false)
                                 dir
                                 (sequence xf (concat (map (fn [dm] (vswap! n-current inc) (rec dm))
                                                           (di/-all (:eavt db)))
                                                      (map rec (some-> (:temporal-eavt db) di/-all))))
                                 (:chunk-size opts)
                                 (or (:progress-fn opts) (constantly nil)))]
    {:manifest manifest :state @state :current @n-current
     :end-digest (get (tap-result (:all @state)) all-t)
     :manifest-sha256 (dig/sha256-hex (fs/read-bytes (fs/join dir "manifest.edn")))}))

(defn- export-full!
  "Export commit `db` with its full content to line directory `ldir` of
   `dir`: its history (or its current datoms without `history?`) to replay,
   or, where that does not reproduce it, its indexes (`export-raw!`) if they
   hold all of its state (`raw-loadable?`). Else the replay is exported, and
   the import's state check refuses it if it does not reproduce the commit.
   `{:written :scan :entry-keys}`, the last to merge into the line entry: the
   schema map a reset restores, and for a direct load its shape."
  [db dir ldir history? opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [scan (commit-scan db {:predict? history?})
          ;; where a direct load cannot be used, the replay is exported all
          ;; the same: the import's state check decides
          raw? (and (needs-raw? scan) (raw-loadable? db))
          written (if raw?
                    (export-raw! db (fs/join dir ldir) opts)
                    (<?- (export-line! db (fs/join dir ldir)
                                       {:floor nil :checks {} :highs [(long (:max-tx db))] :history? history?}
                                       opts)))]
      {:written written :scan scan
       :entry-keys (cond-> {:schema (user-schema db)}
                     raw? (assoc :load :raw :current (:current written) :hash (:hash db)))}))))

(defn- export-whole!
  "Export commit `c` with its full content: a reset, or the root."
  [store commits parents dir c i reason opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [c-max (long (:max-tx (get commits c)))
          root? (= :root reason)
          ldir (line-dir-name i)
          {:keys [written scan entry-keys]} (<?- (export-full! (<?- (commit-db store c opts)) dir ldir true opts))
          role (if root? :root :reset)]
      {:lines [(merge (line-entry i ldir role nil [c] written nil) entry-keys)]
       :commits [(commit-entry commits c i role (mg/ordered-parents commits (get parents c) nil)
                               [c/tx0 c-max] (get-in written [:manifest :stats :datom-count])
                               (:state scan))]
       :resets (if root? [] [{:commit c :reason reason}])
       :attrs (get-in written [:state :attrs])}))))

(defn- history-count
  "The datoms of `db`'s history view whose attribute is outside `excluded`:
   the temporal datoms, plus the live datoms of cardinality-many attributes,
   which never reach the temporal index (`history/temporal-from-eavt-sorted`
   says why). For an attribute that is not `:db/noHistory`, that is its whole
   history. For an attribute of `temporal-only` (`:db/noHistory` at both ends
   of the line) only its temporal datoms count: the history it retained, not
   its current values. From the subtree counts, O(#attributes log n); nil
   when the indexes have none (then only the point reads vouch for the
   commits inside a line)."
  [db excluded temporal-only]
  (let [taevt (:temporal-aevt db)
        aevt (:aevt db)]
    (when (and taevt (di/-has-subtree-counts? taevt) (di/-has-subtree-counts? aevt))
      (let [many (set (dbi/-attrs-by db :db.cardinality/many))
            sum (fn [counts keep?]
                  (reduce + 0 (for [[a n] counts
                                    :when (and (keep? a) (not (contains? excluded a)))]
                                n)))]
        (+ (long (sum (ddb/attr-counts db taevt (:temporal-eavt db) true) any?))
           (long (sum (ddb/attr-counts db aevt (:eavt db) false)
                      #(and (contains? many %) (not (contains? temporal-only %))))))))))

(defn- cheap-check-sound?
  "Whether the preconditions of `inner-commits-hold?` that the line's scan and
   point reads can establish hold (see its docstring): no attribute changes
   its schema policy inside the line. `policy` is the line scan's
   `{attribute-entity #{t ..}}` of `:db/valueType`, `:db/cardinality` and
   `:db/noHistory` records after the start (`line-xform`); `nh-changed` the
   attributes noHistory at one end only."
  [sdb edb policy nh-changed]
  (and
   ;; (b) every attribute whose policy is written inside the line is created
   ;; there, by that one transaction
   (every? (fn [[e ts]] (and (= 1 (count ts)) (empty? (datoms-or-nil sdb e)))) policy)
   ;; (c) an attribute noHistory at one end only is such a new attribute
   (every? (fn [a] (let [e (:db/id (api/entity edb a))]
                     (and e (contains? policy e))))
           nh-changed)))

(defn- inner-commits-hold?
  "The cheap check of the commits inside a line, used only when the export
   opts out of the exact one (`:verify-commits? false`): whether every commit of
   `ids` holds as many history-view datoms (`history-count`) as the replay
   gives it, the end's records at or below the commit's `max-tx`. Both sides
   count the same bootstrap, so they are compared by their offset from the
   end's. `excluded` are left out on both sides; `temporal-only` count only
   their temporal datoms (`history-count`).

   It is sound, in the sense that a commit whose history lacks records the
   replay gives it or holds records it does not is found, only when:

     (a) every commit of the line has subtree counts on its current and
         temporal AEVT indexes (else nil: the counts are unknown);
     (b) no attribute changes its schema policy inside the line: an attribute
         whose `:db/valueType`, `:db/cardinality` or `:db/noHistory` is
         written inside the line did not exist at its start and was created
         by that one transaction (`cheap-check-sound?`). A count follows the
         policy (temporal or current, kept or not); a change inside the line
         lets a commit's records move between counted and uncounted;
     (c) the attributes noHistory at one end only are such new attributes,
         so `excluded` (those, and `:db/txInstant`) leaves out only values
         that no commit kept in history.

   Under them it still proves a count, not content. Known to pass a commit
   restored with other content than its own:
     - a commit replaced by one with the same number of records in each
       attribute and transaction (a same-shape `force-branch!`);
     - an assertion purged and replaced, in a later commit of the line, by
       another value asserted with the purged one's explicit transaction id
       (`[[:db/purge e a v] [:db/add e a v2 t]]`): the earlier commit is
       restored with the later value.
   The import refuses such a commit: its restored state differs from the
   state digest its entry records (`check-state!`). The export cannot tell,
   which is why this is not the default. `try-chunk!` runs the exact check
   (`inner-commits-exact`, one read per commit) unless the export opts out,
   and also then whenever a precondition does not hold. Returns true, false,
   or nil when (a) does not hold."
  [store commits ids hist excluded temporal-only opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [n (count ids)
          cum (vec (reductions + (map #(get hist % 0) (range n))))
          end-own (when (>= n 2)
                    (history-count (<?- (commit-db store (peek ids) opts)) excluded temporal-only))]
      (cond
        (< n 2) true
        (nil? end-own) nil
        :else
        (let [offset (- (long end-own) (long (peek cum)))]
          (loop [k 0]
            (if (< k (dec n))
              (let [own (history-count (<?- (commit-db store (nth ids k) opts)) excluded temporal-only)]
                (cond
                  (nil? own) nil
                  (not= (- (long own) (long (nth cum k))) offset) false
                  :else (recur (inc k))))
              true))))))))

(defn- inner-commits-exact
  "The exact check of `:verify-commits? true`: every commit of `ids` but the
   last (the line's end, whose own check covers its history) has the history
   digest that the replay of the line gives it, the end's records at or below
   the commit's `max-tx`, as the retained digest forms them (without the
   current values of `live-attrs`), and `continues?` the commit before it
   (the first: `start-scan`). One `commit-scan` per commit, which also
   yields its state (`:exclude` the values written and overwritten inside
   the line, after `floor`, that the end `edb` lacks). `buckets` holds the
   end's records per commit index (`line-xform`) with the end's current
   values of `live-attrs` already taken out, folded here into each commit's
   prefix. The scans of the commits but the last, or nil when one fails."
  [store ids highs buckets live-attrs start-scan floor edb opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [n (count ids)]
      (loop [k 0 acc (dig/accumulator) prev start-scan lo floor scans []]
        (if (< k (dec n))
          (let [acc (dig/combine acc (get buckets k (dig/accumulator)))
                th (nth highs k)
                kdb (<?- (commit-db store (nth ids k) opts))
                scan (commit-scan kdb {:predict? true
                                       :taps {::own {:th th :live-attrs (into #{} (filter (nh-attrs kdb)) live-attrs)}}
                                       :exclude {:floor floor :end edb}})]
            (if (and (= (get-in scan [:digests ::own]) (dig/finalize acc))
                     (continues? prev scan lo))
              (recur (inc k) acc scan th (conj scans (dissoc scan :digests)))
              nil))
          scans))))))

(defn- inner-states
  "The `commit-scan` of each commit of `ids` but the last, for its state
   only (`:verify-commits? false`)."
  [store ids floor edb opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (loop [ks (seq (butlast ids)) out []]
      (if-let [c (first ks)]
        (recur (next ks) (conj out (commit-scan (<?- (commit-db store c opts))
                                                {:exclude {:floor floor :end edb}})))
        out)))))

(defn- try-chunk!
  "Export the run `ids` of a line as ONE replay from the best candidate start
   in `cands`: a read of the start (`commit-scan`), the export of the end and
   a read of its state, and a read of each commit between (the exact check,
   or with `:verify-commits? false` its state only). `{:ok part}` when the check passes, else `{:failed choice}` with
   nothing written, `choice` being what `mg/choose-first-parent` made of the
   candidates that passed (nil, `{:first ..}` or `{:ambiguous ..}`)."
  [store commits parents dir ids cands i opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [end-id (peek ids)
          edb (<?- (commit-db store end-id opts))
          checks (<?- (start-checks store commits cands edb opts))
          viable (vec (for [[p m] checks :when (:viable? m)] p))
          pick (mg/choose-first-parent commits viable)
          tentative (:first pick)
          start-max (when tentative (long (:max-tx (get commits tentative))))
          placed (when tentative
                   (<?- (place-removals store commits ids (:removals (get checks tentative)) start-max opts)))
          tentative (when-not (= ::invalid placed) tentative)
          ldir (line-dir-name i)
          highs (mapv #(long (:max-tx (get commits %))) ids)
          live-attrs (:live-attrs (get checks tentative))
          ;; `:db/txInstant` is noHistory too: its datoms are in no temporal
          ;; index, so it is counted on neither side. An attribute noHistory
          ;; at one end only is left out; one noHistory at both is counted
          ;; by the history it retained.
          count-excluded (when tentative
                           (conj (reduce disj (:nh-union (get checks tentative)) live-attrs) :db/txInstant))
          verify? (not (false? (:verify-commits? opts)))
          ;; the end's current values of `live-attrs`, per commit index: the
          ;; line scan counts them, the inner checks leave them out
          end-live (when tentative
                     (group-by #(mg/commit-index-for-t highs (nth % 3)) (live-records edb live-attrs)))
          written (when tentative
                    (<?- (export-line! edb (fs/join dir ldir)
                                       {:floor start-max :checks checks :highs highs :history? true
                                        :count-excluded count-excluded
                                        :buckets? (> (count ids) 1)}
                                       opts)))
          ;; the cheap check where its preconditions hold, the exact one
          ;; wherever one does not (`inner-commits-hold?`)
          sound? (when (and written (> (count ids) 1) (not verify?))
                   (cheap-check-sound? (<?- (commit-db store tentative opts)) edb
                                       (get-in written [:state :policy])
                                       (reduce disj (:nh-union (get checks tentative)) live-attrs)))
          counted (when (and written sound?)
                    (<?- (inner-commits-hold? store commits ids
                                              (reduce-kv (fn [m k rs] (update m k (fnil - 0) (count rs)))
                                                         (get-in written [:state :hist]) end-live)
                                              count-excluded live-attrs opts)))
          inner-check (if (and (> (count ids) 1) (true? counted)) :counts :exact)
          start-scan (:scan (get checks tentative))
          ;; the end's state, and what the export predicts from it
          end-scan (when written (commit-scan edb {:predict? true}))
          ;; the scans of the commits inside the line: their states, and in
          ;; the exact check what it found (nil: a commit failed)
          inner-scans (cond
                        (nil? written) nil
                        (<= (count ids) 1) []
                        (false? counted) nil
                        (true? counted) (<?- (inner-states store ids start-max edb opts))
                        :else
                        (<?- (inner-commits-exact
                              store ids highs
                              (reduce-kv (fn [m k rs]
                                           (assoc m k (dig/subtract (get m k (dig/accumulator))
                                                                    (live-acc rs all-t))))
                                         (get-in written [:state :buckets]) end-live)
                              live-attrs start-scan start-max edb opts)))
          ;; the end continues the commit before it (in the cheap check, the
          ;; start: the commits between were not read for that); a line of
          ;; one commit is checked with its start, in `passing`
          end-ok? (or (<= (count ids) 1)
                      (and end-scan
                           (continues? (if (= :exact inner-check) (peek inner-scans) start-scan)
                                       end-scan
                                       (if (= :exact inner-check) (nth highs (- (count ids) 2)) start-max))))
          inner-ok? (or (nil? written) (and (some? inner-scans) end-ok?))
          choice (if written
                   (mg/choose-first-parent commits (passing checks (end-digests-of (:state written) checks edb)
                                                            (when (== 1 (count ids)) end-scan)))
                   (when (:ambiguous pick)
                     ;; several viable at the top: which of them really pass
                     (<?- (probe store commits cands end-id opts))))]
      (if (and tentative inner-ok? (= tentative (:first choice)))
        (let [ranges (mg/commit-ranges commits ids start-max)
              counts (get-in written [:state :counts])
              removals (write-removals! (fs/join dir ldir) (removal-records edb placed))]
          {:ok {:lines [(assoc (line-entry i ldir :replay tentative ids written removals)
                               :inner-check inner-check)]
                :commits (vec (map-indexed
                               (fn [k cid]
                                 (let [[lo hi] (nth ranges k)
                                       ps (get parents cid)]
                                   (commit-entry commits cid i
                                                 (cond (> (count ps) 1) :merge
                                                       (== (long lo) (long hi)) :empty
                                                       :else :linear)
                                                 (mg/ordered-parents commits ps (if (zero? (long k)) tentative (first ps)))
                                                 [lo hi] (get counts k 0)
                                                 (:state (if (< k (dec (count ids))) (nth inner-scans k) end-scan)))))
                               ids))
                :resets []
                :attrs (get-in written [:state :attrs])}})
        (do (when written (delete-tree! (fs/join dir ldir)))
            ;; the ends agree but a commit between them does not: no other
            ;; start would help, so the boundaries decide
            {:failed (when inner-ok? choice)}))))))

(defn- failing-boundaries
  "The commits of `ids` that do NOT continue their predecessor (the first: any
   of `cands`), by the full consistency check of each boundary on its own. Two
   scans per commit, and only for a line whose whole-range check failed: no
   assumption that continuity is monotone along it. `{commit choice}` for the
   failing ones, plus `::first` the choice for the first commit."
  [store commits ids cands opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (loop [k 0 out {}]
      (if (< k (count ids))
        (let [c (nth ids k)
              r (<?- (probe store commits (if (zero? k) cands [(nth ids (dec k))]) c opts))]
          (recur (inc k) (cond-> out
                           (zero? k) (assoc ::first r)
                           (not (:first r)) (assoc c r))))
        out)))))

(defn- add-part
  "Fold one exported part (`export-whole!`, `try-chunk!`) into the result."
  [out part]
  (-> out
      (update :lines into (:lines part))
      (update :commits into (:commits part))
      (update-in [:report :resets] into (:resets part))
      (update-in [:report :ambiguous] into (:ambiguous part))
      (update :attrs into (:attrs part))))

(defn- export-segments!
  "Export one line of the graph, cutting it where the consistency check says
   it must be cut. Returns `{:lines [..] :commits [..] :report {..} :attrs #{..}
   :next i}`.

   A line `[c1 .. cn]` is exported as ONE replay from its first commit's best
   candidate start when the check passes: two history scans. When it does
   not, every boundary is checked on its own (`failing-boundaries`); a commit
   that does not continue its predecessor is exported as a reset (its full
   content, its parents recorded, nothing replayed) and the runs between are
   replayed. A run that still fails (it should not: continuity of each
   boundary implies it for the run) is exported commit by commit."
  [store commits parents dir commits-in cands i opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (loop [todo (vec commits-in) cands cands i (long i) mode :whole failing {}
           out {:lines [] :commits [] :report {:resets [] :ambiguous []} :attrs #{}}]
      (if (empty? todo)
        (assoc out :next i)
        (let [c1 (first todo)
              c1-max (long (:max-tx (get commits c1)))
              cands (vec (filter #(<= (long (:max-tx (get commits %))) c1-max) cands))
              fail1 (get failing c1)
              chunk (case mode
                      :whole todo
                      :checked (into [c1] (take-while #(not (contains? failing %))) (rest todo))
                      :single [c1])]
          (if (or (empty? cands) fail1)
            (let [amb (:ambiguous fail1)
                  reason (cond (empty? (:parents-raw (get commits c1))) :root
                               (empty? (get parents c1)) :no-parents
                               amb :ambiguous-first-parent
                               :else :not-continuing)
                  part (<?- (export-whole! store commits parents dir c1 i reason opts))]
              (recur (subvec todo 1) [c1] (inc i) mode (dissoc failing c1)
                     (add-part out (cond-> part amb (assoc :ambiguous [{:commit c1 :candidates amb}])))))
            (let [r (<?- (try-chunk! store commits parents dir chunk cands i opts))]
              (cond
                (:ok r)
                (recur (subvec todo (count chunk)) [(peek chunk)] (inc i) mode failing (add-part out (:ok r)))

                ;; another candidate passes: retry the same run from it alone
                (and (:first (:failed r)) (not= [(:first (:failed r))] cands))
                (recur todo [(:first (:failed r))] i mode failing out)

                (== 1 (count chunk))
                (recur todo cands i mode (assoc failing c1 (or (:failed r) {})) out)

                (= :whole mode)
                (let [fb (<?- (failing-boundaries store commits chunk cands opts))
                      first-choice (::first fb)]
                  (recur todo (if (:first first-choice) [(:first first-choice)] cands) i :checked
                         (dissoc fb ::first) out))

                :else
                (recur todo cands i :single failing out))))))))))

(defn- graph-source-config [db]
  (let [cfg (dbi/-config db)]
    (into (array-map :store-backend (get-in cfg [:store :backend]))
          (map (fn [k] [k (get cfg k)]))
          [:attribute-refs? :index :keep-history? :schema-flexibility])))

(defn- write-graph-manifest! [dir manifest]
  (let [tmp (fs/join dir "manifest.edn.tmp")]
    (fs/spit-text! tmp (pr-str manifest))
    (fs/rename! tmp (fs/join dir "manifest.edn"))
    (fs/restrict-perms! (fs/join dir "manifest.edn") false)
    manifest))

(defn export-graph
  "Export a database's BRANCHES as a commit graph, like `git fast-export`.
   **Experimental.** Takes the CONNECTION: a graph is a property of the store,
   not of one snapshot, which is what `export-db` reads.

   Writes a DIRECTORY: `manifest.edn` (format version 2, `:datahike.migrate/
   dump-kind :commit-graph`) and one snapshot dump per line under `lines/`.
   `import-db` recognises it and replays it. See doc/migration.md, \"Exporting
   branches\", for the format and the meaning of each report entry.

   What is exported:

     * the commit graph reachable from the selected branch heads and from the
       durable pins and refs (`datahike.gc-roots`) that name a commit, when the
       store keeps commit records and history. Each line (a run of commits in
       which each continues the one before; a merge is a line of its own) is
       written as the transactions after its start. Every commit's STATE is
       digested (its current and temporal index datoms, its schema map, its
       counters: `commit-scan`), stored in its manifest entry, and checked by
       the import after the commit is replayed. The export predicts, per
       commit, whether replaying its line reproduces that state, and cuts the
       line where it does not: such a commit is exported whole (a reset),
       as its indexes where no replay of its history reproduces it
       (`export-raw!`). Every commit is read once, the end of a line twice; a
       line whose check fails is checked boundary by boundary. The captured
       heads and roots are held by durable `:ref` roots while the export
       runs.
     * otherwise each selected branch as one independent line from its head:
       its full history, or its current value when the database keeps no
       history (`:report :fallback` says which and why).

   Opts:
     :branches       nil    a set of branch keywords; all when nil. Everything
                            the selected heads descend from comes along.
     :pins?          true   include the commits durable pins and refs name.
                            false does not leave out a pinned commit a head
                            descends from: release the root for that
     :commit-graph?  true   false: each branch as one independent line
     :verify-commits? true  predict for every commit inside a line whether
                            the replay reproduces it (its history against
                            the line's, an id-sensitive digest, and its
                            state, `continues?`); a commit that fails cuts
                            the line. false: the commits inside a line are
                            read for their state digest only, and predicted
                            by point reads and datom counts where those can
                            be trusted (`inner-commits-hold?`, which names
                            what they miss), else exactly. What they miss
                            the import refuses instead of restoring. Each
                            line entry's `:inner-check` says which.
     :chunk-size :sort-buffer :compression :progress-fn :sync?   as `export-db`

   Returns the manifest. Its `:report` names every edge dropped (a keyword
   parent), every missing parent, every cycle cut, every commit exported as a
   reset and why, every ambiguous first parent and every root skipped."
  ([conn target] (export-graph conn target {}))
  ([conn target opts]
   (refuse-graph-on-cljs! "export-graph")
   (mman/ensure-conn conn "export-graph")
   (assert-sync-supported! opts)
   (assert-sizes-positive! opts)
   (msch/validate-opts! msch/GraphExportOpts opts "export-graph")
   (when (mstore/store-target? target)
     (throw (ex-info "export-graph writes a directory; a konserve store target is not supported."
                     {:error :export/graph-target-unsupported})))
   (let [db @conn
         store (:store db)
         cfg (dbi/-config db)
         opts (merge {:sync? default-sync? :compression mz/default-codec
                      :chunk-size default-chunk-size :sort-buffer 1000000
                      :pins? true :commit-graph? true :verify-commits? true}
                     opts)
         dir (str target)
         _ (assert-codec-supported! opts)
         fallback (cond
                    (false? (:commit-graph? opts)) :not-requested
                    (false? (get cfg :commit-graph? true)) :no-commit-graph
                    (not (:keep-history? cfg)) :no-history
                    :else nil)]
     (async+sync
      (:sync? opts) *default-sync-translation*
      (go-try-
       (when (seq (fs/list-names dir))
         (throw (ex-info (str "export-graph: " dir " is not empty.")
                         {:error :export/target-not-empty :dir dir})))
       (fs/mkdirs! dir)
       (fs/restrict-perms! dir true)
       (let [heads (<?- (graph-heads store (:branches opts) opts))
             base (array-map
                   manifest-key mg/format-version
                   dump-kind-key mg/kind
                   :datahike/meta #?(:clj (dt/meta-data) :cljs nil)
                   :source-config (graph-source-config db)
                   ;; the exported store's own id, which tells a `:dh.ref/db`
                   ;; reference to this store from one to another
                   :source-store-id (get-in cfg [:store :id])
                   :system-idents (system-idents db)
                   :heads heads)]
         (if fallback
           ;; each head on its own: full history, or the current value
           (let [hist? (boolean (:keep-history? cfg))
                 cids (vec (distinct (vals heads)))]
             (loop [cs (seq cids) i 1 lines [] commits [] attrs #{}]
               (if-let [cid (first cs)]
                 (let [hdb (<?- (dv/commit-as-db store cid opts))
                       ;; a store without commit records still has the heads
                       hdb (or hdb (<?- (dv/branch-as-db store (key (first (filter #(= cid (val %)) heads))) opts)))
                       ;; read through the branch, which may have moved since
                       ;; its head was captured: never new content under the
                       ;; captured id
                       _ (when-not (and hdb (= cid (dv/commit-id hdb)))
                           (throw (ex-info (str "export-graph: a branch moved from " cid " to "
                                                (some-> hdb dv/commit-id) " while the export ran. "
                                                "Export again.")
                                           {:error :export/graph-head-moved :commit cid
                                            :found (some-> hdb dv/commit-id)})))
                       ldir (line-dir-name i)
                       {:keys [written scan entry-keys]} (<?- (export-full! hdb dir ldir hist? opts))]
                   (recur (next cs) (inc i)
                          (conj lines (merge (line-entry i ldir :reset nil [cid] written nil) entry-keys))
                          (conj commits {:id cid :line i :role :reset :parents []
                                         :max-tx (long (:max-tx hdb)) :max-eid (long (:max-eid hdb))
                                         :tx-range [c/tx0 (long (:max-tx hdb))]
                                         :records (get-in written [:manifest :stats :datom-count])
                                         :state-digest (:state scan)})
                          (into attrs (get-in written [:state :attrs]))))
                 (write-graph-manifest!
                  dir (assoc base
                             :history? hist?
                             :graph? false
                             :roots []
                             :commits commits
                             :lines lines
                             :attribute-eids (vec (sort attrs))
                             :report {:fallback fallback :dropped-parents [] :missing-parents []
                                      :cut-cycles [] :resets [] :ambiguous [] :skipped-roots []})))))
           ;; the commit graph
           (let [pins (if (:pins? opts) (<?- (graph-pins store opts)) [])
                 root-cids (vec (distinct (concat (vals heads) (map :commit pins))))
                 ;; Heads and roots are captured once, above. A `:ref` root per
                 ;; captured tip keeps what they reach for the export's
                 ;; duration, whatever happens to the branches meanwhile; a
                 ;; cutoff collection can still drop old commits, which the
                 ;; check before the manifest is written catches. Each root
                 ;; is recorded the moment it is taken, and taking them is
                 ;; inside the scope that releases them.
                 protections (atom [])
                 res
                 (try
                   (loop [cs (seq root-cids)]
                     (when-let [c (first cs)]
                       (let [rec (<?- (k/get store c nil opts))]
                         (when (map? rec)
                           (swap! protections conj (quiet-root! db :ref rec graph-root-note)))
                         (recur (next cs)))))
                   (let [commits (<?- (gather-commits store root-cids opts))
                         opts (assoc opts ::graph-commits (set (keys commits)))
                         ;; every captured head resolves: a manifest never
                         ;; names a head its dump lacks
                         _ (doseq [[b c] heads]
                             (when-not (contains? commits c)
                               (throw (ex-info (str "export-graph: the head " c " of branch " b
                                                    " vanished while the export ran (a collection "
                                                    "with a cutoff?). Export again.")
                                               {:error :export/graph-commit-vanished :commit c :branch b}))))
                         skipped (vec (for [p pins :when (not (contains? commits (:commit p)))]
                                        (assoc p :reason :commit-not-found)))
                         pins (vec (filter #(contains? commits (:commit %)) pins))
                         edges (mg/resolve-edges commits)
                         topo (mg/topo-order commits (:parents edges))
                         parents (:parents topo)
                         children (mg/children-of parents)
                         roots (set (concat (vals heads) (map :commit pins)))
                         pairs (mg/continuity-pairs (:order topo) parents children roots)
                         broken (<?- (broken-pairs store commits pairs opts))
                         lines (mg/form-lines (:order topo) parents children roots broken)
                         out (loop [ls (seq lines) i 1 out {:lines [] :commits [] :attrs #{}
                                                            :report {:resets [] :ambiguous []}}]
                               (if-let [line (first ls)]
                                 (let [seg (<?- (export-segments! store commits parents dir line
                                                                  (get parents (first line)) i opts))]
                                   (recur (next ls) (:next seg)
                                          (-> out
                                              (update :lines into (:lines seg))
                                              (update :commits into (:commits seg))
                                              (update :attrs into (:attrs seg))
                                              (update-in [:report :resets] into (get-in seg [:report :resets]))
                                              (update-in [:report :ambiguous] into (get-in seg [:report :ambiguous])))))
                                 out))]
                     ;; every captured commit is still there, and so are the
                     ;; roots that protected them
                     (loop [cs (seq (distinct (concat (vals heads) (keys commits))))]
                       (when-let [c (first cs)]
                         (when-not (<?- (k/exists? store c opts))
                           (throw (ex-info (str "export-graph: commit " c " vanished while the export "
                                                "ran (a collection with a cutoff?). Export again.")
                                           {:error :export/graph-commit-vanished :commit c})))
                         (recur (next cs))))
                     (doseq [[_ _ lost] @protections] (assert-root-kept! lost "graph export"))
                     (write-graph-manifest!
                      dir (assoc base
                                 :history? true
                                 :graph? true
                                 :roots pins
                                 :commits (:commits out)
                                 :lines (:lines out)
                                 :attribute-eids (vec (sort (:attrs out)))
                                 :report {:fallback nil
                                          :dropped-parents (:dropped edges)
                                          :missing-parents (:missing edges)
                                          :cut-cycles (:cycles topo)
                                          :resets (get-in out [:report :resets])
                                          :ambiguous (get-in out [:report :ambiguous])
                                          :skipped-roots skipped})))
                   (catch #?(:clj Throwable :cljs :default) e e))]
             (doseq [[id stop _] @protections] (quiet-release-root! db id stop))
             (if (instance? #?(:clj Throwable :cljs js/Error) res) (throw res) res)))))))))

;; --- replaying a graph dump ---------------------------------------------------

(def ^:private base-keys
  "The fields of a database value that hold its CONTENT, as opposed to its
   config, store, writer and commit metadata: what a reset replaces."
  [:schema :eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet
   :max-eid :max-tx :op-count :rschema :hash :system-entities
   :ident-ref-map :ref-ident-map :secondary-indices])

;; --- checking a graph dump before anything is written --------------------------

(defn- graph-damaged [msg data]
  (ex-info (str "This commit-graph dump is damaged or was edited: " msg)
           (assoc data :error :import/graph-damaged)))

(def ^:private roles #{:root :reset :linear :merge :empty})

(defn- validate-graph-manifest!
  "The graph manifest on its own: every commit after its parents, every
   parent, head and root a commit of the dump, every commit in exactly one
   line, each line's commits joined by first parents and transaction ranges,
   record counts that add up, and every parent (a line's start, a merge's or
   a reset's parents) produced by an earlier line in the order the lines are
   replayed, or earlier in the same line. Pure; throws `:import/graph-damaged`."
  [m]
  (let [commits (:commits m)
        _ (when-not (and (vector? commits) (seq commits) (every? #(uuid? (:id %)) commits))
            (throw (graph-damaged "the commit list is missing or malformed." {})))
        pos (zipmap (map :id commits) (range))
        by-id (into {} (map (juxt :id identity)) commits)]
    (when-not (= (count pos) (count commits))
      (throw (graph-damaged "a commit is listed twice." {})))
    (doseq [{:keys [id parents role max-tx max-eid records tx-range state-digest]} commits]
      (when-not (and (contains? roles role) (vector? parents) (int? max-tx) (int? max-eid)
                     (int? records) (vector? tx-range) (= 2 (count tx-range))
                     (map? state-digest))
        (throw (graph-damaged (str "commit " id " is malformed.") {:commit id})))
      (doseq [p parents]
        (when-not (contains? pos p)
          (throw (graph-damaged (str "a parent of commit " id " is not in the dump.") {:commit id :parent p})))
        (when-not (< (long (pos p)) (long (pos id)))
          (throw (graph-damaged (str "commit " id " is listed before its parent " p ".")
                                {:commit id :parent p})))))
    (doseq [[b c] (:heads m)]
      (when-not (contains? pos c)
        (throw (graph-damaged (str "the head of " b " is not in the dump.") {:branch b}))))
    (doseq [r (:roots m)]
      (when-not (contains? pos (:commit r))
        (throw (graph-damaged (str "root " (:id r) " names a commit that is not in the dump.") {:root (:id r)}))))
    (let [lines (:lines m)
          seen (volatile! #{})
          ;; the commits replayed so far, in the order the replay runs
          produced (volatile! #{})]
      (when-not (= (count lines) (count (set (map :line lines))))
        (throw (graph-damaged "a line is listed twice." {})))
      (doseq [{:keys [line kind start dir records] ids :commits :as l} lines]
        (when-not (and (int? line) (string? dir) (re-matches #"lines/[0-9]{6,}" dir)
                       ;; the name the export gives the line, and no other
                       (= dir (line-dir-name line))
                       (seq ids) (string? (:manifest-sha256 l)) (map? (:end-digest l))
                       (contains? #{:exact :counts} (:inner-check l)))
          (throw (graph-damaged (str "line " line " is malformed.") {:line line})))
        (doseq [c ids]
          (doseq [p (:parents (by-id c))]
            (when-not (contains? @produced p)
              (throw (graph-damaged (str "line " line " is replayed before the line that produces "
                                         p ", a parent of its commit " c ".")
                                    {:line line :commit c :parent p}))))
          (vswap! produced conj c))
        (doseq [c ids]
          (when (or (contains? @seen c) (not (contains? by-id c)) (not= line (:line (by-id c))))
            (throw (graph-damaged (str "commit " c " is not in line " line " exactly once.")
                                  {:line line :commit c})))
          (vswap! seen conj c))
        (when-not (== (long records) (long (reduce + (map #(:records (by-id %)) ids))))
          (throw (graph-damaged (str "the record counts of line " line " do not add up.") {:line line})))
        (case kind
          (:root :reset)
          (let [e (by-id (first ids))]
            (when-not (and (= 1 (count ids)) (nil? start) (= kind (:role e))
                           (= [c/tx0 (:max-tx e)] (:tx-range e))
                           (map? (:schema l))
                           (case (:load l)
                             nil true
                             :raw (and (int? (:current l)) (<= 0 (long (:current l)) (long records))
                                       (int? (:hash l)))
                             false))
              (throw (graph-damaged (str "line " line " is not one commit loaded whole.") {:line line}))))
          :replay
          (do
            (when-not (and (contains? pos start) (< (long (pos start)) (long (pos (first ids))))
                           (nil? (:load l)) (nil? (:schema l)))
              (throw (graph-damaged (str "line " line " starts at a commit that is not before it.") {:line line})))
            (loop [prev start ks (seq ids)]
              (when-let [c (first ks)]
                (let [{:keys [parents role tx-range max-tx]} (by-id c)
                      [lo hi] tx-range]
                  (when-not (and (= prev (first parents))
                                 (== (long lo) (long (:max-tx (by-id prev))))
                                 (== (long hi) (long max-tx))
                                 (<= (long lo) (long hi))
                                 (= role (cond (> (count parents) 1) :merge
                                               (== (long lo) (long hi)) :empty
                                               :else :linear)))
                    (throw (graph-damaged (str "commit " c " of line " line " does not continue "
                                               "its predecessor (first parent, range or role).")
                                          {:line line :commit c})))
                  (recur c (next ks))))))
          (throw (graph-damaged (str "line " line " has kind " kind ".") {:line line}))))
      (when-not (= (count @seen) (count commits))
        (throw (graph-damaged "a commit is in no line." {}))))
    by-id))

(defn- validate-graph-lines!
  "Every line's dump against its entry: the hash of its manifest, its chunks'
   hashes (`open-dump`), its record count and end, its removals. Reads the
   whole dump once; writes nothing. Returns `{line-number manifest}`."
  [dir m by-id opts]
  (into {}
        (for [{:keys [line records removals] ldir* :dir :as l} (:lines m)]
          (let [ldir (fs/join dir ldir*)
                mf (fs/join ldir "manifest.edn")
                _ (when-not (fs/exists? mf)
                    (throw (graph-damaged (str "line " line " has no manifest.") {:line line})))
                _ (when (not= (:manifest-sha256 l) (dig/sha256-hex (fs/read-bytes mf)))
                    (throw (graph-damaged (str "line " line "'s dump is not the one its entry names "
                                               "(manifest hash).")
                                          {:line line})))
                dump (open-dump ldir (select-keys opts [:checksums]))
                lm (:manifest dump)
                end (by-id (peek (:commits l)))
                start-max (if (= :replay (:kind l)) (long (:max-tx (by-id (:start l)))) c/tx0)]
            (when (or (:legacy? dump)
                      (not= (long records) (long (get-in lm [:stats :datom-count] -1)))
                      (not= (long (:max-tx end)) (long (get-in lm [:stats :max-tx] -1))))
              (throw (graph-damaged (str "line " line "'s dump does not match its entry (records or end).")
                                    {:line line})))
            (let [carried (get-in lm [:store-refs :carried])]
              (when-not (or (nil? carried) (sequential? carried) (set? carried))
                (throw (graph-damaged (str "line " line "'s carried blobs are not a list.") {:line line}))))
            (doseq [r (read-removals ldir removals)]
              (when-not (and (> (long (nth r 3)) start-max) (<= (long (nth r 3)) (long (:max-tx end)))
                             (false? (nth r 4)))
                (throw (graph-damaged (str "a removal of line " line " lies outside its range.") {:line line}))))
            [line lm]))))

;; --- replaying -----------------------------------------------------------------

(defn- replay-commit!
  "Apply records to `conn` as ONE target commit, keeping the source's entity
   and transaction ids. Returns the new commit id."
  [conn records commit-opts sids opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [sys (:seed sids)
          eids (if (seq sys) (fn [e] (if-some [t (get sys e)] t e)) identity)
          floor (long (if-let [b (:base commit-opts)] (:max-tx b) (:max-tx @conn)))
          migration (cond-> {:eids eids :tx-floor floor :require-total? true}
                      (:strict? sids) (assoc :system-seed sys))
          p (dwriter/load-entities-migrating conn records migration nil commit-opts)
          r (<?- (await-writer p opts {:op :replay-commit :records (count records)}))]
      (when (instance? #?(:clj Throwable :cljs js/Error) r)
        (throw #?(:clj (dt/error->ex-info r) :cljs r)))
      (when-not (and (map? r) (contains? r :db-after))
        (throw (ex-info (str "The writer answered a replayed commit with " (pr-str r)
                             " instead of a report.")
                        {:error :writer/malformed-reply :reply r})))
      (get-in r [:db-after :meta :datahike/commit-id])))))

(defn- own-branch!
  "Create branch `b` at `from`, and record it in `opts`'s `::owned` the
   moment it exists: the import deletes what it created, whatever happens
   after."
  [conn from b opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (<?- (dv/branch! conn from b {:sync? (:sync? opts)}))
    (vswap! (::owned opts) conj b)
    b)))

(defn- graph-conn!
  "The connection replaying on branch `w`: `conn` itself for `:db`, else one
   opened (and the branch created from `from`) on first use."
  [conn conns w from opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (cond
      (= :db w) conn
      (contains? @conns w) (get @conns w)
      :else
      (do (<?- (own-branch! conn from w opts))
          (let [c (<?- (api/connect (assoc (dbi/-config @conn) :branch w) {:sync? (:sync? opts)}))]
            (vswap! conns assoc w c)
            c))))))

(defn- import-branch-names
  "The branches of the import's own: a temporary branch per chain no source
   branch names, and the scratch branch where a commit too large for one load
   is built in batches before it is committed whole. Named with a random
   nonce, drawn again while any of them is a branch of the dump or of the
   target. `{:assign :temp :scratch}`."
  [manifest target-branches]
  (let [taken (into (set target-branches) (keys (:heads manifest)))]
    (loop []
      (let [nonce (subs (str (random-uuid)) 0 8)
            plan (mg/assign-branches manifest #(mg/temp-branch % nonce))
            scratch (keyword "datahike.import" (str "scratch-" nonce))]
        (if (some taken (conj (:temp plan) scratch))
          (recur)
          (assoc plan :scratch scratch))))))

(defn- open-scratch!
  "The scratch branch (`::scratch` of `opts`) forked at `from`, and a
   connection to it, registered in `conns` so that a failing import releases
   it with the others."
  [conn conns from opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [b (<?- (own-branch! conn from (::scratch opts) opts))
          c (<?- (api/connect (assoc (dbi/-config @conn) :branch b) {:sync? (:sync? opts)}))]
      (vswap! conns assoc b c)
      c))))

(defn- close-scratch!
  [conn conns scratch opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [b (::scratch opts)]
      (api/release scratch)
      (vswap! conns dissoc b)
      (<?- (dv/delete-branch! conn b {:sync? (:sync? opts)}))
      (vswap! (::owned opts) disj b)))))

(defn- line-end-digest
  "The digest of every record of `db`, as the export took it of the line's end."
  [db history?]
  (get (history-digests db [all-t] #{} history?) all-t))

(defn- check-state!
  "Throw `:import/graph-state-mismatch` unless restored commit `db` has the
   state its source's entry records (`state-digest`): a full read of its
   current and temporal indexes."
  [entry db]
  (let [want (:state-digest entry)
        found (state-digest db)]
    (when (not= want found)
      (let [parts (vec (for [k (sort (into (set (keys want)) (keys found)))
                             :when (not= (get want k) (get found k))]
                         k))]
        (throw (ex-info (str "Graph replay: commit " (:id entry) " was restored with a different state "
                             "than its source's (" (pr-str parts) " differ). The dump does not "
                             "reproduce it; nothing about the restore can be trusted from this commit on.")
                        {:error :import/graph-state-mismatch :commit (:id entry) :parts parts
                         :expected want :found found}))))))

(defn- raw-insert
  "`db` with datom `dm` in its current indexes (`current?`) or its temporal
   ones, as a transaction would place it, without the transaction. `db` is
   the content fields of a database (`base-keys`) of a plain (keyword
   attribute) database, `export-raw!` refuses the others."
  [db dm current?]
  (let [idx? (contains? (get-in db [:rschema :db/index]) (nth dm 1))
        n (:op-count db)]
    (if current?
      (cond-> (-> db
                  (update :eavt di/-insert dm :eavt n)
                  (update :aevt di/-insert dm :aevt n))
        idx? (update :avet di/-insert dm :avet n)
        true (update :op-count inc))
      (cond-> (-> db
                  (update :temporal-eavt di/-temporal-insert dm :eavt n)
                  (update :temporal-aevt di/-temporal-insert dm :aevt n))
        idx? (update :temporal-avet di/-temporal-insert dm :avet n)
        true (update :op-count inc)))))

(defn- carried-schema
  "The schema a reset restores: `schema`'s bootstrap entries (the target's
   own) with the source's `carried` user entries."
  [sys schema carried]
  (into (into {} (filter (fn [[k _]] (contains? sys k))) schema) carried))

(defn- replay-line!
  "Replay one line of a graph dump on `w`. Updates `cmap`, old commit id to
   new. A commit's records are held in memory up to `batch` at a time: a
   larger one is built in batches on a scratch branch (cut at transaction
   boundaries) and then committed whole, with its source parents, as one
   commit. A reset loaded directly (`:load :raw`, `export-raw!`) is built
   into the indexes the same way, in batches. Checks that every commit lands
   at its source's counters and with its source's state (`check-state!`), and
   that a replayed line's end has the source's history records
   (`:end-digest`)."
  [conn conns cmap w line lm by-id init dir history? opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [ldir (fs/join dir (:dir line))
          dump (open-dump ldir {:checksums :skip})
          ids (:commits line)
          entries (mapv by-id ids)
          full? (not= :replay (:kind line))
          start (:start line)
          batch (long (or (:batch-size opts) 100000))
          root-on-init? (and (= :root (:kind line)) (= :db w)
                             (= (:cid init) (dv/commit-id @conn))
                             (zero? (long (get-in lm [:stats :datom-count] 0)))
                             (== (long (:max-tx (first entries))) (long (:max-tx (:db init)))))]
      (if root-on-init?
        ;; the source's creation commit IS the target's
        (do (check-state! (first entries) @conn)
            (vswap! cmap assoc (first ids) (:cid init)))
        (let [from (if full? (:cid init) (get @cmap start))
              wconn (<?- (graph-conn! conn conns w from opts))
              _ (when (and (not full?) (not= from (dv/commit-id @wconn)))
                  (throw (ex-info (str "Graph replay: branch " w " is at " (dv/commit-id @wconn)
                                       ", not at the start of line " (:line line) ".")
                                  {:error :import/graph-replay-order :line (:line line)})))
              _ (check-capabilities! lm)
              _ (config-compat! lm wconn)
              _ (<?- (restore-blobs! wconn lm ldir opts))
              sids (system-ids @wconn (:system-idents lm))
              tl (:ident-timeline (manifest->source-meta lm))
              sref-db @wconn
              highs (if full? [(long (:max-tx (first entries)))] (mapv #(long (:max-tx %)) entries))
              sys-keys (system-schema-keys @wconn)
              schema-fn (when (and full? (:schema line))
                          (let [carried (:schema line)] (fn [s] (carried-schema sys-keys s carried))))
              prep (fn [r] (let [r (->> r (resolve-sysrefs sids) (resolve-attr-refs sref-db tl))]
                             (mman/validate-record! r)
                             r))
              removals (group-by #(mg/commit-index-for-t highs (nth % 3))
                                 (mapv prep (read-removals ldir (:removals line))))
              commit-opts (fn [k]
                            (let [e (nth entries k)
                                  mp (mapv #(get @cmap %) (:parents e))]
                              (when (some nil? mp)
                                (throw (ex-info (str "Graph replay: a parent of commit " (:id e)
                                                     " has not been replayed.")
                                                {:error :import/graph-replay-order :commit (:id e)})))
                              (cond-> {:max-eid (:max-eid e) :max-tx (:max-tx e)}
                                (or full? (= :merge (:role e))) (assoc :merge-parents (set mp))
                                full? (assoc :base (:db init))
                                schema-fn (assoc :schema-fn schema-fn)
                                (seq (get removals k)) (assoc :removals (get removals k)))))
              landed! (fn [k cid]
                        (let [e (nth entries k)
                              db @wconn]
                          (when (or (not= (long (:max-tx e)) (long (:max-tx db)))
                                    (not= (long (:max-eid e)) (long (:max-eid db))))
                            (throw (ex-info (str "Graph replay: commit " (:id e) " landed at max-tx "
                                                 (:max-tx db) " / max-eid " (:max-eid db)
                                                 ", its source is at " (:max-tx e) " / " (:max-eid e) ".")
                                            {:error :import/graph-diverged :commit (:id e)})))
                          (check-state! e db)
                          (vswap! cmap assoc (:id e) cid)))
              n (count entries)]
          (if (= :raw (:load line))
            ;; the source's indexes, loaded directly: its current datoms,
            ;; then its temporal ones. Built in batches, each committed to
            ;; the scratch branch, then committed whole with its parents.
            (let [n-current (long (:current line))
                  schema (carried-schema sys-keys (get-in init [:db :schema]) (:schema line))
                  base (assoc (:db init) :schema schema :rschema (dbu/rschema schema))
                  cid (loop [files (seq (:files dump)) recs nil i 0 built base in-batch 0 scratch nil]
                        (cond
                          (seq recs)
                          (let [r (prep (first recs))
                                built (raw-insert built (d/datom (nth r 0) (nth r 1) (nth r 2) (nth r 3) (nth r 4))
                                                  (< i n-current))]
                            (if (>= (inc in-batch) batch)
                              (let [sc (or scratch (<?- (open-scratch! conn conns (:cid init) opts)))]
                                (<?- (replay-commit! sc [] {:base built} sids opts))
                                (recur files (next recs) (inc i) (select-keys @sc base-keys) 0 sc))
                              (recur files (next recs) (inc i) built (inc in-batch) scratch)))

                          files
                          (recur (next files) (seq (<?- (fs-read-chunk lm (first files) opts))) i built in-batch scratch)

                          :else
                          (do (when scratch (<?- (close-scratch! conn conns scratch opts)))
                              (<?- (replay-commit! wconn [] (assoc (dissoc (commit-opts 0) :schema-fn)
                                                                   :base (assoc built :hash (:hash line)))
                                                   sids opts)))))]
              (landed! 0 cid))
          ;; records, commit by commit; `scratch` is the connection of a
          ;; commit being built in batches, nil while it fits in one
          (loop [files (seq (:files dump)) recs nil cur 0 acc [] scratch nil]
            (cond
              (seq recs)
              (let [r (prep (first recs))
                    ci (long (if full? 0 (mg/commit-index-for-t highs (nth r 3))))]
                (cond
                  (not= ci (long cur))
                  ;; commit `cur` is complete
                  (let [cid (if scratch
                              (do (<?- (replay-commit! scratch acc {} sids opts))
                                  (let [built (select-keys @scratch base-keys)]
                                    (<?- (close-scratch! conn conns scratch opts))
                                    (<?- (replay-commit! wconn [] (assoc (dissoc (commit-opts cur) :removals)
                                                                         :base built)
                                                         sids opts))))
                              (<?- (replay-commit! wconn acc (commit-opts cur) sids opts)))]
                    (landed! cur cid)
                    (loop [k (inc (long cur))]
                      (when (< k ci)
                        (landed! k (<?- (replay-commit! wconn [] (commit-opts k) sids opts)))
                        (recur (inc k))))
                    (recur files (next recs) ci [r] nil))

                  ;; a full batch, at a transaction boundary: into the scratch
                  (and (>= (count acc) batch) (not= (nth r 3) (nth (peek acc) 3)))
                  (let [sc (or scratch (<?- (open-scratch! conn conns (if full? (:cid init) (dv/commit-id @wconn)) opts)))
                        first? (nil? scratch)]
                    (<?- (replay-commit! sc acc (if first? (select-keys (commit-opts cur) [:removals]) {})
                                         sids opts))
                    (recur files (next recs) cur [r] sc))

                  :else
                  (recur files (next recs) cur (conj acc r) scratch)))

              files
              (recur (next files) (seq (<?- (fs-read-chunk lm (first files) opts))) cur acc scratch)

              :else
              (let [cid (if scratch
                          (do (<?- (replay-commit! scratch acc {} sids opts))
                              (let [built (select-keys @scratch base-keys)]
                                (<?- (close-scratch! conn conns scratch opts))
                                (<?- (replay-commit! wconn [] (assoc (dissoc (commit-opts cur) :removals)
                                                                     :base built)
                                                     sids opts))))
                          (<?- (replay-commit! wconn acc (commit-opts cur) sids opts)))]
                (landed! cur cid)
                (loop [k (inc (long cur))]
                  (when (< k n)
                    (landed! k (<?- (replay-commit! wconn [] (commit-opts k) sids opts)))
                    (recur (inc k))))))))
          ;; a replayed line's end has the source's history, record for
          ;; record (a direct load's records are its indexes, which
          ;; `check-state!` compared)
          (when (and (not= :raw (:load line))
                     (not= (:end-digest line) (line-end-digest @wconn history?)))
            (throw (ex-info (str "Graph replay: the end of line " (:line line) " does not have its "
                                 "source's content.")
                            {:error :import/graph-diverged :line (:line line)})))))))))

(defn- refuse-remote-writer!
  "The replay sends functions (the id mapping) and live index values (a reset's
   content) to the writer, which a remote writer cannot be sent."
  [db]
  (when-not (= :self (get-in (dbi/-config db) [:writer :backend] :self))
    (throw (ex-info (str "A commit-graph import needs the connection's local writer; this one's "
                         "writer is remote (" (get-in (dbi/-config db) [:writer :backend]) "). "
                         "Import through a connection with the default local writer.")
                    {:error :import/graph-needs-local-writer
                     :writer (get-in (dbi/-config db) [:writer :backend])}))))

(defn- graph-cleanup!
  "The end of a graph import, on success and on failure: release the working
   connections, delete the branches the import created (`::owned` of `opts`)
   other than those in `keep`, then `release!` the GC protection, which runs
   even if a deletion throws. Returns `{:error e}`, the first error a release
   or deletion threw (nil when none did): a value, never a thrown one."
  [conn conns keep release! opts]
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (let [err (atom nil)]
      (try
        (doseq [[_ c] @conns]
          (try (api/release c)
               (catch #?(:clj Throwable :cljs :default) e (compare-and-set! err nil e))))
        (loop [bs (seq (sort-by str (remove keep @(::owned opts))))]
          (when-let [b (first bs)]
            (try (<?- (dv/delete-branch! conn b {:sync? (:sync? opts)}))
                 (catch #?(:clj Throwable :cljs :default) e (compare-and-set! err nil e)))
            (recur (next bs))))
        (finally (release!)))
      {:error @err}))))

(defn- import-graph*
  "Replay a commit-graph dump into the empty database behind `conn`. See
   `import-db`."
  [conn source manifest opts]
  (refuse-graph-on-cljs! "import-db")
  (refuse-remote-writer! @conn)
  (async+sync
   (:sync? opts) *default-sync-translation*
   (go-try-
    (when (:resume? opts)
      (throw (ex-info (str "{:resume? true} is not supported for a commit-graph dump: its replay "
                           "keeps no cursor. Recreate the target and import again.")
                      {:error :import/resume-unsupported-graph-dump})))
    (when-not (= mg/format-version (get manifest manifest-key))
      (throw (ex-info (str "This commit-graph dump has format version " (pr-str (get manifest manifest-key))
                           "; this datahike reads version " mg/format-version " only.")
                      {:error :import/unsupported-format-version
                       :found (get manifest manifest-key) :supported mg/format-version})))
    (doseq [k (keys (dissoc opts :sync? :checksums :progress-fn :writer-timeout-ms :batch-size
                            :accept-external-blobs? ::pending-write))]
      (warn! (str "[datahike.migrate] option " k " has no effect on a commit-graph import.")))
    (config-compat! manifest conn)
    (when (has-user-datoms? @conn)
      (throw (ex-info "Target database is not empty. A commit-graph dump replays into an empty database."
                      {:error :import/non-empty-target})))
    ;; the replay builds the graph from the target's `:db` branch, and a
    ;; graph needs a target that records commits
    (let [tcfg (dbi/-config @conn)]
      (when-not (= :db (get tcfg :branch :db))
        (throw (ex-info (str "A commit-graph import replays through the target's :db branch; this "
                             "connection is on " (pr-str (:branch tcfg)) ". Import through a "
                             "connection to :db.")
                        {:error :import/graph-needs-db-branch :branch (:branch tcfg)})))
      (when (and (:graph? manifest) (false? (get tcfg :commit-graph? true)))
        (throw (ex-info (str "This dump is a commit graph, and the target keeps no commit records "
                             "(:commit-graph? false): its commits, parents and branches could not be "
                             "restored. Import into a target created with commit records, or export "
                             "with {:commit-graph? false}.")
                        {:error :import/graph-target-without-commit-graph}))))
    (let [dir (str source)
          ;; everything checked before the first write
          by-id (validate-graph-manifest! manifest)
          lms (validate-graph-lines! dir manifest by-id opts)
          history? (boolean (:history? manifest))
          init {:cid (dv/commit-id @conn) :db (select-keys @conn base-keys)}
          {:keys [assign scratch]} (import-branch-names manifest (<?- (dv/branches conn {:sync? (:sync? opts)})))
          opts (assoc opts ::scratch scratch ::owned (volatile! #{}))
          cmap (volatile! {})
          conns (volatile! {})
          ;; the same protection `import-db` gives a dump's blobs: the
          ;; in-process guard, and a root for every other collector, from
          ;; before the first blob is written until the last commit names it
          carried (into #{} (mapcat #(get-in % [:store-refs :carried])) (vals lms))
          gc-sid (dh-store/canonical-store-id (:store @conn) (get-in @conn [:config :store]))
          root-db @conn
          ;; nothing that can throw between the guard and the scope whose
          ;; cleanup releases it; the root is taken inside that scope
          gc-token (guard/writing! gc-sid)
          blob-prot (atom [nil nil nil])
          ;; the cleanup's own connection, opened before the first write: a
          ;; cleanup that waits for a late write must not depend on `conn`,
          ;; which the caller may release meanwhile
          own (atom nil)
          res (try
                (reset! own (<?- (api/connect (dbi/-config @conn) {:sync? (:sync? opts)})))
                (when (seq carried)
                  (reset! blob-prot (quiet-root! root-db :checkpoint
                                                 {:meta {:datahike/commit-id (random-uuid)} :datahike.gc/keys carried}
                                                 "import-db graph carried blobs")))
                (loop [ls (seq (:lines manifest))]
                  (when-let [line (first ls)]
                    (<?- (replay-line! conn conns cmap (get assign (:line line)) line
                                       (get lms (:line line)) by-id init dir history? opts))
                    ((or (:progress-fn opts) (constantly nil)) {:phase :line :line (:line line)})
                    (recur (next ls))))
                ;; branch heads: a head no chain was replayed on is created
                ;; from its commit, which is then its head exactly
                (loop [hs (seq (:heads manifest))]
                  (when-let [[b cid] (first hs)]
                    (let [existing (set (<?- (dv/branches conn {:sync? (:sync? opts)})))
                          ;; a target without commit records cannot branch
                          ;; from a commit id: an alias of a restored head
                          ;; is branched from that head's branch instead
                          from (or (when (false? (get (dbi/-config @conn) :commit-graph? true))
                                     (some (fn [[b2 c2]]
                                             (when (and (= c2 cid) (or (= :db b2) (contains? existing b2))) b2))
                                           (:heads manifest)))
                                   (get @cmap cid))]
                      (when-not (or (= :db b) (contains? existing b))
                        (<?- (own-branch! conn from b opts)))
                      (recur (next hs)))))
                ;; every head, as the store records it, names the commit its
                ;; source head maps to
                (loop [hs (seq (:heads manifest))]
                  (when-let [[b cid] (first hs)]
                    (let [at (get-in (<?- (k/get (:store @conn) b nil opts)) [:meta :datahike/commit-id])]
                      (when (not= at (get @cmap cid))
                        (throw (ex-info (str "Graph replay: branch " b " is at " at
                                             ", not at the commit its head maps to.")
                                        {:error :import/graph-replay-order :branch b})))
                      (recur (next hs)))))
                ;; every commit records the mapped parents of its source (a
                ;; target that keeps no commit records has none to check)
                (loop [es (when-not (false? (get (dbi/-config @conn) :commit-graph? true))
                            (seq (:commits manifest)))]
                  (when-let [{:keys [id parents]} (first es)]
                    (let [rec (<?- (k/get (:store @conn) (get @cmap id) nil opts))
                          want (set (map @cmap parents))
                          got (set (get-in rec [:meta :datahike/parents]))]
                      (when (or (nil? rec) (not= want got))
                        (throw (ex-info (str "Graph replay: commit " id " was restored with parents "
                                             got ", not " want ".")
                                        {:error :import/graph-diverged :commit id})))
                      (recur (next es)))))
                (let [[blob-root _ blob-lost] @blob-prot]
                  (assert-root-kept! blob-lost "graph import")
                  (when blob-root (roots/assert-live! root-db blob-root nil {:sync? true})))
                nil
                (catch #?(:clj Throwable :cljs :default) e e))]
      ;; The connections, the import's own branches (all of them on failure,
      ;; the temporary ones on success) and the GC protection. A write that
      ;; timed out (`await-writer`) may still land: then all of it waits for
      ;; that write, as `import-db`'s own cleanup does (`release-when-landed!`).
      (let [failed? (instance? #?(:clj Throwable :cljs js/Error) res)
            keep (if failed? #{} (set (keys (:heads manifest))))
            release! (fn []
                       (try (let [[blob-root stop! _] @blob-prot]
                              (quiet-release-root! root-db blob-root stop!))
                            (finally (guard/done! gc-sid gc-token))))
            ;; without its own connection the import wrote nothing, so no
            ;; write can be pending and `conn` is still the caller's to use
            cconn (or @own conn)
            release-own! (fn [] (when-let [c @own] (api/release c)))
            cleanup-err (if (some-> (::pending-write opts) deref)
                          (do (release-when-landed!
                               opts
                               (fn []
                                 (when-let [e (try (:error (graph-cleanup! cconn conns keep release!
                                                                           (assoc opts :sync? true)))
                                                   (catch #?(:clj Throwable :cljs :default) e e)
                                                   (finally (release-own!)))]
                                   (warn! (str "[datahike.migrate] graph import cleanup after a late write: "
                                               (ex-message e))))))
                              nil)
                          (try (:error (<?- (graph-cleanup! cconn conns keep release! opts)))
                               (finally (release-own!))))]
        (when (and (not failed?) cleanup-err) (throw cleanup-err)))
      (if (instance? #?(:clj Throwable :cljs js/Error) res)
        (throw res)
        {:graph? (boolean (:graph? manifest))
         ;; checked: the dump against its manifest before writing; each
         ;; replayed commit's max-tx and max-eid, and its state; each line
         ;; end's content; every commit's parents; every head
         :verified? true
         :verification {:status :ok
                        :checked [:dump-integrity :commit-counters :commit-state :line-end-content
                                  :commit-parents :heads]
                        ;; how the export verified the commits inside each
                        ;; line: the lines it checked by counts only
                        ;; (`export-graph` with `:verify-commits? false`)
                        :inner-checks (into (sorted-map) (frequencies (map :inner-check (:lines manifest))))
                        :counts-only-lines (vec (for [l (:lines manifest)
                                                      :when (= :counts (:inner-check l))]
                                                  (:line l)))}
         :max-tx (:max-tx @conn)
         :commit-map @cmap
         :heads (into (sorted-map) (map (fn [[b cid]] [b (get @cmap cid)])) (:heads manifest))
         :roots (mapv (fn [r] (assoc r :new-commit (get @cmap (:commit r)))) (:roots manifest))
         :lines (count (:lines manifest))
         :commits (count (:commits manifest))
         :report (:report manifest)})))))

(defn import-db
  "Import a dump produced by `export-db` into connection `conn`.

   `source` may be a filesystem path/dir OR a konserve store target (an open store
   `{:store s :prefix ..}` or a `{:backend :s3 ..}`-style config). The target db
   SHOULD be freshly created with a config compatible with the dump's
   :source-config. 2-arity keeps the legacy surface; 3-arity opts:
     :batch-size   100000   datoms per load-entities call (tx-aligned, never split)
     :verify?      true      after import, check the datom count against the
                             manifest's and throw on mismatch. NOT the `verify`
                             function — that reads the dump; this checks the
                             database that came out of it.
     :on-error     :abort    :abort | :collect  (never silently skip)
     :xform        nil       a TRANSDUCER over records. Each record is
                             `[e a v t op]` with the SOURCE's ids, system
                             entities included — it runs after sysref
                             resolution, so a user function never sees an
                             internal SysRef. One input may produce zero or more
                             outputs; producing none drops it.

                             ONE instance spans the whole import, so stateful
                             transducers work across chunk boundaries: `(take n)`
                             takes n from the STREAM, not n per chunk, and the
                             completion arity runs at the end so a transducer
                             holding a partial group flushes it rather than
                             losing the tail.

                               :xform (comp (remove schema-datom?)
                                            (filter mine?)
                                            (map rewrite-value))

                             It must be PURE — no IO, no parking. It runs inside
                             the import's `go` block in async mode, where a
                             parked take in a closure cannot be reached by the
                             state machine.
                             `verify`'s tier-2 digest compares the DUMP against
                             the live db, so a transformed import will differ there
                             by design — that comparison is not meaningful after a
                             transformation.
     :merge?       false     ADD this dump to a target that already holds data,
                             instead of refusing it. APPEND-ONLY: every source
                             entity gets a fresh target entity, so importing the
                             same dump twice DUPLICATES it.
                             `transact-entities-directly` does not resolve
                             `:db.unique/identity` (unlike `transact-tx-data`),
                             so there is no upsert-by-key here and re-importing
                             is not idempotent. The report carries `:merged?
                             true` and `:eid-range [from to]` — the ids this
                             import created — so a caller can find what it just
                             added. Verification becomes a DELTA (what the
                             import added, not the whole database), and the
                             `max-tx` drift warning is suppressed because the
                             target's numbering was never meant to match the
                             source's. Refs INSIDE the dump are remapped
                             consistently; refs from the dump to entities that
                             were already in the target are not resolved — use
                             `:eids` for that.
     :eids         :allocate how source entity ids bind to target ones —
                             :allocate (fresh ids), :offset (e + delta, above the
                             target's max-eid, for a database known to be
                             disjoint), :preserve (e as-is, for a dump whose ids
                             are already correct), or a map/function of your own.
                             :offset and :preserve are FUNCTIONS and so cost
                             O(1) rather than the O(entities) map :allocate
                             builds — the memory ceiling the heap warning above
                             is about. Transaction ids are not covered; they are
                             always allocated above the target's :max-tx.
                             See `eid-policy`.
     :build-indexes? false    BETA. Create the database by building its index
                             trees directly from the dump — sort it three times
                             and construct all six trees from sorted input —
                             instead of replaying it datom by datom. One commit,
                             at the end.

                             This is the FRESH-DATABASE case, not bulk ingestion
                             in general: it refuses a non-empty target and
                             refuses `:merge?`, because building trees from
                             sorted input cannot apply the upsert semantics
                             `load-entities` applies when datoms meet existing
                             data.

                             The result is a database equal field-for-field to
                             the one the default path produces, EXCEPT that
                             `:max-tx` is the source's exactly rather than one
                             higher (nothing transacts, so nothing bumps it) and
                             `:op-count` differs, which is inert for
                             persistent-set.

                             `:eids` defaults to `:preserve` HERE, unlike the
                             streaming path: an empty target has nothing for a
                             source id to collide with, so the dump's ids are
                             kept as they are. That removes the O(entities) id
                             map — the term `estimate-import-memory` calls the
                             dominant one — and one of the two reads of the
                             dump, and makes a `:history? true` restore
                             id-identical to its source. `:eids :allocate` opts
                             back into the pre-pass and the map.

                             Runs on ClojureScript/Node too, under `:sync? false`
                             — the only mode there is. The dump read and the tree
                             build are awaited; the sorts in between read a local
                             scratch spool with synchronous primitives on both
                             runtimes.

                             Refused, with the reason, for a merge, a non-empty
                             target, a non-persistent-set index,
                             `:attribute-refs? true`, a dump whose schema
                             declares a secondary index, an `:eids` policy other
                             than `:preserve`/`:allocate`, and a manifest with no
                             schema. See `build-indexes-refusal`.

                             No speedup figure is quoted here on purpose — the
                             earlier one was withdrawn as unsound and has not
                             been re-measured end to end.
     :scratch-dir  nil       where `:build-indexes?` puts its spool and sort
                             runs, and where an unsorted history dump is
                             sorted before replay; the system temp directory
                             when nil
     :resume?      false     make the import RESUMABLE, and continue an
                             interrupted one. Pass it on the FIRST run too: each
                             batch then commits a cursor with its datoms, and a
                             later call with the same dump and options continues
                             after the last batch that landed. Keeps the
                             source's transaction ids. Needs an `:eids` that names
                             every id (`:preserve`, `:offset`, a map, or a
                             computed mapping with `:resume-key` — not
                             `:allocate`); refuses an `:xform` unless
                             `:xform-stateless? true` (and `:resume-key`),
                             `:on-error :collect`, a dump the import would
                             have to sort first (`{:sort? false}`) and
                             `:build-indexes?`. See `run-import*`, \"Resuming\".
                             Adds `:import-id`, `:resumed?` and `:resumed-from`
                             to the report.
     :resume-key   nil       a string naming the mapping function/ILookup and the
                             `:xform`, which cannot be compared between runs;
                             change it whenever either changes
     :progress-fn  nil
   RETURNS a report map — always, whichever format `source` turned out to be.
   Always present:

     :datom-count      datoms in the target afterwards
     :tx-count         transactions the import performed
     :max-tx           the target's :max-tx afterwards
     :verified?        true | false | nil — see `verification-result`; nil
                       means NOT CHECKED, which is not the same as passing
     :verification     {:status :ok|:failed|:skipped|:unavailable ..}, which
                       says WHICH of those nil covers
     :errors           [] unless :on-error :collect collected any

   From the manifest-and-chunks path, additionally: `:transformed?`, `:dropped`
   (what an :xform removed), `:max-tx-drift`, `:merged?`, `:id-map-size`,
   `:eid-range`, `:recommended-heap`, and `:dangling-refs` when any were found.
   A LEGACY single-file dump supports none of the features those describe, so
   they are absent rather than nil-filled, and it is NOT verified: its
   `:verification` is `{:status :unavailable :reason :legacy-format}` with
   `:verified?` nil. The format carries no count to check against, and the
   records it holds are not one-for-one with the datoms a correct import
   leaves — so there is no honest comparison to make. Use `verify` to inspect
   such a dump.

   Prints a heap warning if the current -Xmx looks too small for the id-remap
   map (see `estimate-import-memory`).
   Refuses a non-empty target unless `:merge? true` (above) or it holds a
   resumable import's cursor and `:resume? true` (above)."
  ([conn source] (import-db conn source {}))
  ([conn source opts]
   (mman/ensure-conn conn "import-db")
   (assert-sync-supported! opts)
   (assert-sizes-positive! opts)
   (msch/validate-opts! msch/ImportOpts opts "import-db")
   (let [opts (merge {:sync? default-sync?
                      ;; A write that timed out (`await-writer`) is recorded
                      ;; here, so the blob root and guard below outlive it.
                      ::pending-write (atom nil)}
                     opts)
         batch-size (get opts :batch-size default-batch-size)]
     (async+sync
      (:sync? opts) *default-sync-translation*
      (go-try-
       ;; Warned for BOTH media, above the branch. It used to sit in the
       ;; filesystem arm only, so a store-medium import with `:checksums :skip`
       ;; ran silently — and the store medium is the one an operator cannot open
       ;; by hand to inspect. That is the same one-sided treatment of this option
       ;; that `store/read-chunk` records fixing on the enforcement side; this is
       ;; the reporting side of it.
       (when (= :skip (:checksums opts))
         (warn! (str "[datahike.migrate] importing WITHOUT verifying chunk "
                     "checksums (:checksums :skip). Corruption in this dump "
                     "will be loaded silently: " source)))
       (if-let [graph (read-graph-manifest source)]
         ;; a commit-graph dump (`export-graph`): replayed commit by commit
         (<?- (import-graph* conn source graph opts))
         (if (mstore/store-target? source)
       ;; NOT `try/finally`. `run-import` returns a CHANNEL in async mode, so a
       ;; `finally` fires the moment it is handed back — before a single chunk
       ;; has been read. Instrumented, the order was
       ;; `[:CLOSE :READ :READ :READ …]`: every chunk read against a released
       ;; store, and the import still reported `:verified? true`. It looked fine
       ;; only because `:memory` and `:file` release is near-nil; on a pooled
       ;; backend (JDBC, RocksDB, S3) that is a use-after-release.
       ;;
       ;; The close is therefore explicit on both the success and the failure
       ;; path, INSIDE the go block, since core.async cannot park in a `finally`.
           (let [m (<?- (mstore/open source opts))
               ;; A manifest that cannot be read or sized must still close the
               ;; source — a pooled backend handle leaks otherwise.
                 [manifest mem] (try
                                  (let [manifest (<?- (mstore/read-manifest m opts))]
                                  ;; The SAME guard the filesystem arm gets from
                                  ;; `open-dump`, and the target's refusals — all
                                  ;; before the GC root below, so a refused dump
                                  ;; writes nothing.
                                    (mman/assert-dump-manifest! manifest source opts)
                                    (refuse-incomplete-dump! manifest opts)
                                    (check-capabilities! manifest)
                                    (check-target! conn manifest opts)
                                    (resume-preflight! conn (manifest->source-meta manifest)
                                                       {:chunks (:chunks manifest)} opts)
                                    [manifest (estimate-from-manifest manifest (manifest-total-bytes manifest nil) batch-size)])
                                  (catch #?(:clj Throwable :cljs :default) e
                                    (<?- (mstore/close m opts))
                                    (throw e)))
               ;; GC guard across restore-blobs! AND the datom import. A carried
               ;; blob is written under its content id before any datom names
               ;; it, and the datom that finally does may be in the LAST batch —
               ;; so for the whole import the blob is an object reachable from
               ;; nothing, which is exactly what a sweep deletes. `run-index-build`
               ;; guards its own trees; the commits guard themselves; nothing
               ;; guarded the blobs. Released explicitly below on both paths,
               ;; for the same reason the store close is (no `finally` here).
                 gc-sid (dh-store/canonical-store-id (:store @conn)
                                                     (get-in @conn [:config :store]))
                 gc-token (guard/writing! gc-sid)
               ;; The blobs restore-blobs! writes are reachable from nothing
               ;; until a datom names them, possibly in the LAST batch. The
               ;; in-process guard above covers this process; the root covers
               ;; every other collector.
               ;; taken once and used to release the root too; see the index
               ;; build's `root-db`
                 root-db @conn
                 [blob-root stop-blob-renewal! blob-lost]
                 (if-let [carried (seq (get-in manifest [:store-refs :carried]))]
                   (quiet-root! root-db :checkpoint
                                {:meta {:datahike/commit-id (random-uuid)}
                                 :datahike.gc/keys (set carried)}
                                "import-db carried blobs")
                   [nil nil nil])
                 res (try
                       (<?- (restore-blobs! conn manifest source opts))
                       (<?- (import-via conn manifest mem
                                        {:chunks (:chunks manifest)
                                       ;; The `:read` seam is where a caller-supplied
                                       ;; function will run once the record source is
                                       ;; public, and on ClojureScript a throw that is
                                       ;; not an Error kills the process rather than
                                       ;; failing the import — see the helper.
                                         :read (fn [c o]
                                                 (dt/call-reporting-foreign-throws
                                                  #(mstore/read-chunk m manifest c o)
                                                  {:op :read-chunk :chunk c}))}
                                        opts))
                     ;; Throwable, not Exception: an Error (an AssertionError
                     ;; from a :progress-fn, say) must still release the guard
                     ;; and close the store, or the token pins every later
                     ;; sweep to this import's start for the process lifetime.
                       (catch #?(:clj Throwable :cljs :default) e e))]
           ;; The gate runs BEFORE the release: it reads the registry itself
           ;; (the lost atom only hears renewals), and a root we released would
           ;; trivially be gone. Then release inside the guard, like every
           ;; other write this import makes.
           ;; A gate failure becomes the result rather than escaping, so the
           ;; release and the close below still run.
             (let [res (if (instance? #?(:clj Throwable :cljs js/Error) res)
                         res
                         (try (assert-root-kept! blob-lost "import")
                              (when blob-root (roots/assert-live! @conn blob-root nil {:sync? true}))
                              res
                              (catch #?(:clj Throwable :cljs js/Error) e e)))]
             ;; Deferred past a timed-out write that may still land and name a
             ;; carried blob (`release-when-landed!`).
               (let [db root-db]
                 (release-when-landed! opts (fn []
                                              (try (quiet-release-root! db blob-root stop-blob-renewal!)
                                                   (finally (guard/done! gc-sid gc-token))))))
               (<?- (mstore/close m opts))
               (if (instance? #?(:clj Throwable :cljs js/Error) res) (throw res) res)))
           (let [dump (open-dump source opts)]
             (if (:legacy? dump)
             ;; `*import-batch-size*` read HERE, so the value is the caller's
             ;; `binding` rather than a root value captured further in.
               #?(:clj (do
                       ;; The legacy importer writes no cursor: a retry would
                       ;; replay from the start. Refused, not ignored.
                         (when (:resume? opts)
                           (throw (ex-info (str "{:resume? true} is not supported for a legacy single-file "
                                                "dump: its importer keeps no cursor. Import it without "
                                                ":resume?, or export it again with this version.")
                                           {:error :import/resume-unsupported-legacy-dump})))
                         (legacy-import-report
                          conn (mlegacy/import-db-legacy conn source *import-batch-size*) opts))
                  :cljs (throw (ex-info (str "This is a legacy single-file dump, readable only on the "
                                             "JVM — it can only have been written by an old JVM datahike.")
                                        {:error :import/legacy-not-portable})))
               (let [manifest (:manifest dump)
                     mem (estimate-from-manifest manifest (manifest-total-bytes manifest (:files dump)) batch-size)]
                 (refuse-incomplete-dump! manifest opts)
                 (check-capabilities! manifest)
                 (check-target! conn manifest opts)
                 (resume-preflight! conn (manifest->source-meta manifest)
                                    {:chunks (:files dump) :desc-id (fs-desc-id dump)} opts)
             ;; AWAITED. `restore-blobs!` is `async+sync`, so under `:sync? false`
             ;; a bare call hands back a channel that nobody takes: every blob
             ;; failure is discarded and the datom import starts anyway. Since
             ;; post-import verification is count-based, `import-db` then reports
             ;; `:verified? true` for a database whose store-refs point at blobs
             ;; that were never written. The store arm above always awaited this;
             ;; only the filesystem arm did not.
               ;; Same GC guard as the store arm, for the same blob window.
                 (let [gc-sid (dh-store/canonical-store-id
                               (:store @conn) (get-in @conn [:config :store]))
                       gc-token (guard/writing! gc-sid)
                       root-db @conn
                       [blob-root stop-blob-renewal! blob-lost]
                       (if-let [carried (seq (get-in manifest [:store-refs :carried]))]
                         (quiet-root! root-db :checkpoint
                                      {:meta {:datahike/commit-id (random-uuid)}
                                       :datahike.gc/keys (set carried)}
                                      "import-db carried blobs")
                         [nil nil nil])
                       res (try
                             (<?- (restore-blobs! conn manifest source opts))
                             (<?- (import-via conn manifest mem
                                              {:chunks (:files dump)
                                               :desc-id (fs-desc-id dump)
                                               :read (fn [f o]
                                                       (dt/call-reporting-foreign-throws
                                                        #(fs-read-chunk manifest f o)
                                                        {:op :read-chunk :chunk f}))}
                                              opts))
                             (catch #?(:clj Throwable :cljs :default) e e))]
                 ;; as on the store arm: a gate failure still releases
                   (let [res (if (instance? #?(:clj Throwable :cljs js/Error) res)
                               res
                               (try (assert-root-kept! blob-lost "import")
                                    (when blob-root (roots/assert-live! @conn blob-root nil {:sync? true}))
                                    res
                                    (catch #?(:clj Throwable :cljs js/Error) e e)))]
                     (let [db root-db]
                       (release-when-landed! opts (fn []
                                                    (try (quiet-release-root! db blob-root stop-blob-renewal!)
                                                         (finally (guard/done! gc-sid gc-token))))))
                     (if (instance? #?(:clj Throwable :cljs js/Error) res) (throw res) res)))))))))))))

;; ---------------------------------------------------------------------------
;; verify

(defn- id-free-value
  "`(fn [a v] -> v')`: a value as verify compares it, with the ids that may
   legitimately differ between a dump and its restore taken out. Two kinds:

     a schema value naming a system entity — `:db/valueType`, `:db/cardinality`,
       `:db/unique` under `:attribute-refs?` hold that entity's id, and a dump
       holds the SOURCE's, while `pull` answers `{:db/id … :db/ident …}`.
       `sys-ident` turns an id into the ident: for the dump
       side through the dump's own `:system-idents` (never the target's — a
       database created before #828 numbers them differently), for the live
       side through the live db. Compared raw, every schema entity was a tier-3
       `:field-mismatch` against `pull`'s keyword.
     a tuple's ref elements — ids, which a restore is free to move exactly like
       a ref attribute's value (which verify already leaves out of the value
       comparison). Masked, so the rest of the tuple is still compared."
  [schema sys-ident]
  (fn [a v]
    (let [vt (:db/valueType (get schema a))]
      (cond
        (#{:db.type/valueType :db.type/cardinality :db.type/unique} vt)
        (cond (number? v) (or (sys-ident v) v)
              ;; how `pull` answers it under attribute-refs
              (map? v)    (or (:db/ident v) v)
              :else       v)

        (= :db.type/tuple vt)
        (if-let [slots (ids/tuple-ref-slots schema a)]
          (ids/map-tuple-refs slots (constantly ::ref) v)
          v)

        :else v))))

(defn- fp-init [] {:acc (dig/accumulator) :refc {} :outd {}})
(defn- fp-ref [fp k e]
  (-> fp (update-in [:refc k] (fnil inc 0)) (update-in [:outd e] (fnil inc 0))))
(defn- fp-step
  "`norm` is the side's `id-free-value`; `slots-of` answers an attribute's
   tuple ref slots (`ids/tuple-ref-slots`) or nil."
  [fp [e a v op] ref? norm slots-of]
  (if (ref? a)
    (fp-ref fp a e)
    ;; Hash the CBOR encoding of the normalised tuple rather than its `pr-str`.
    ;; This fingerprint compares a DUMP against a LIVE database, so it must be a
    ;; function of the values alone — and `:archival` gives that by construction,
    ;; where `pr-str` does not: it renders a Double and a Float identically and
    ;; differs between JVM and ClojureScript for several types.
    (let [fp (update fp :acc dig/add-record (mcbor/encode-record [a (norm-val (norm a v)) op]))]
      ;; A tuple's ref elements are masked out of the digest, so they get the
      ;; structural check a plain ref gets instead: counted per [attribute
      ;; slot], and into the entity's out-degree.
      (if-let [slots (and (vector? v) (slots-of a))]
        (reduce (fn [fp i] (fp-ref fp [a i] e))
                fp
                (keep-indexed (fn [i x] (when (and (get slots i) (number? x)) i)) v))
        fp))))
(defn- fp-final [fp]
  {:digest (dig/finalize (:acc fp))
   :ref-counts (:refc fp)
   :out-degree (frequencies (vals (:outd fp)))})

(defn- with-source-records
  "Call `(f manifest reduce-source)` where `reduce-source` is `(fn [rf init] -> acc)`
   streaming the dump's records, for either medium (filesystem or store).
   `reduce-source` may be invoked several times (each pass re-opens/re-reads).

   `opts` reaches `open-dump` on the filesystem side. It exists for ONE caller:
   `verify` has already hashed every chunk by the time it recomputes the digest,
   and `open-dump` defaults to `:checksums :require`, so the default would hash
   the whole dump a second time and then read it a third to decode. Measured on a
   20k-record dump: 3 ms of hashing became 54 ms. Callers that have NOT already
   verified the bytes — `verify-against` — must keep the default."
  ([source f] (with-source-records source f {}))
  ([source f opts]
   (if (mstore/store-target? source)
     (let [m (mstore/open source)]
       (try (let [manifest (mstore/read-manifest m)]
              ;; Without this every tier folded over zero records and compared
              ;; empty against empty, so `verify` returned a fully green report
              ;; for a store prefix that is not a dump at all.
              (mman/assert-dump-manifest! manifest source {})
              (f manifest (fn [rf init] (mstore/reduce-records m manifest rf init))))
            (finally (mstore/close m))))
     (let [dump (open-dump source opts)]
       (f (:manifest dump) (fn [rf init] (reduce-dump-records dump rf init)))))))

(defn- verify-sample
  "Tier 3 — sampled structural diff. Pick up to `n` entities by a `:db.unique`
   attribute value that is CURRENT in the dump, reconstruct their non-ref
   attributes from the dump, and diff against `pull '[*]'` on the live db.
   `dump-v`/`live-v` are each side's `id-free-value`.

   `:sampled` is the number of entities actually compared. A history dump holds
   unique values that later transactions replaced or retracted; those name
   nothing live, so they are not candidates. Candidates are the first `8n`
   distinct asserted `[a v e]`, netted (asserts minus retracts) over the whole
   dump — bounded memory, and order-independent within the dump."
  [manifest reduce-source db ref? dump-v live-v n]
  (let [schema (:schema manifest)
        ;; Not a ref (recon leaves refs out, so it could never compare one), and
        ;; not a tuple with ref elements (its value holds source ids, so it
        ;; cannot be looked up in a restore that moved them).
        uniq   (set (for [[a m] schema
                          :when (and (#{:db.unique/identity :db.unique/value} (:db/unique m))
                                     (not (ref? a))
                                     (not (ids/tuple-ref-slots schema a)))] a))
        budget (* 8 n)]
    (if (empty? uniq)
      {:sampled 0 :ok? true :note "no :db.unique attrs — content covered by tiers 1–2"}
      (let [cands (reduce-source
                   (fn [{:keys [net] :as acc} record]
                     (let [[e a v _t op] record
                           k [a v e]]
                       (cond
                         (not (uniq a)) acc
                         (contains? net k) (update-in acc [:net k] (if op inc dec))
                         (and op (< (count net) budget))
                         (-> acc (assoc-in [:net k] 1) (update :order conj k))
                         :else acc)))
                   {:net {} :order []})
            picks (->> (:order cands)
                       (filter #(pos? (long (get-in cands [:net %]))))
                       (reduce (fn [acc [a v e]]
                                 (if (or (>= (count acc) n) (some #(= e (second %)) acc))
                                   acc
                                   (conj acc [[a v] e])))
                               []))
            pick-es (set (map second picks))
            ;; net *current* state per picked entity: asserts add, retracts remove
            recon (reduce-source
                   (fn [acc record]
                     (let [[e a v _t op] record]
                       (if (and (contains? pick-es e) (not (ref? a)))
                         ;; the values as the dump holds them: with ids
                         ;; masked first, two values of a card-many tuple can
                         ;; look the same, and retracting one would remove the
                         ;; other
                         (update-in acc [e a] (fnil (if op conj disj) #{}) (norm-val v))
                         acc)))
                   {})
            recon (into {} (for [[e am] recon
                                 :let [am (into {} (for [[a vs] am :when (seq vs)]
                                                     [a (into #{} (map #(norm-val (dump-v a %))) vs)]))]
                                 :when (seq am)] [e am]))
            many? (fn [la] (= :db.cardinality/many (:db/cardinality (get schema la))))
            diffs (reduce
                   (fn [ds [[a v] e]]
                     (let [cur  (get recon e)
                           live (api/q '[:find (pull ?e [*]) . :in $ ?a ?v :where [?e ?a ?v]] db a v)]
                       (if (nil? live)
                         (conj ds {:unique [a v] :error :missing-in-live})
                         ;; pull returns a vector for card-many AND for a tuple
                         ;; value — disambiguate by declared cardinality, never
                         ;; by value shape (a tuple is ONE value).
                         (let [live-attrs (into {} (for [[la lv] (dissoc live :db/id)
                                                         :when (not (ref? la))]
                                                     [la (if (many? la)
                                                           (set (map #(norm-val (live-v la %)) lv))
                                                           #{(norm-val (live-v la lv))})]))]
                           (if (= live-attrs cur) ds
                               (conj ds {:unique [a v] :error :field-mismatch}))))))
                   [] picks)]
        {:sampled (count picks) :ok? (empty? diffs) :diffs (vec (take 5 diffs))}))))

(defn- verify-blobs*
  [store-refs read-blob]
  (let [declared (vec (:carried store-refs))
        results  (mapv (fn [id]
                         (let [bytes (read-blob id {:sync? true})]
                           (cond
                             (nil? bytes)                        [:missing id]
                             (not (mblobs/verify-blob id bytes)) [:corrupt id]
                             :else                               [:ok id])))
                       declared)
        missing  (mapv second (filter #(= :missing (first %)) results))
        corrupt  (mapv second (filter #(= :corrupt (first %)) results))]
    {:ok?             (and (empty? missing) (empty? corrupt))
     :declared        (count declared)
     :verified        (count (filter #(= :ok (first %)) results))
     :missing         missing
     :corrupt         corrupt
     :external        (count (:external store-refs))
     :self-contained? (boolean (:self-contained? store-refs))}))

(defn- verify-blobs
  "Check that a dump holds every blob it declares, and that each one's bytes hash
   to the id it is filed under.

   Blobs are verified at the SAME tier as the datom chunks, not reported
   alongside: a dump whose `store-refs/` is short is incomplete, and a
   verification that says `:ok? true` about it would be exactly the reassurance
   nobody should get. Because the file name IS the content hash, this needs
   nothing from the manifest beyond the id — and it catches a truncated or torn
   object, which a count could not.

   `:external` ids are counted, never checked: those bytes were never ours to
   carry (see `datahike.migrate.blobs`). They make a dump not self-contained,
   which the manifest states, and it is the operator who must place them."
  [manifest source]
  (if-let [store-refs (:store-refs manifest)]
    ;; `verify` is sync-only (`verify-blobs*` reads with `{:sync? true}`), so the
    ;; reader is opened in the same mode and hands back a value rather than a
    ;; channel.
    (with-blob-reader source {:sync? true} #(verify-blobs* store-refs %))
    ;; no store-refs section: either no blobs, or a dump predating blob carriage
    {:ok? true :declared 0 :verified 0 :missing [] :corrupt []
     :external 0 :self-contained? true}))

(defn- recompute-digest
  "Fold the manifest's OWN semantic digest over the dump's actual records.

   The same fold the export ran (`write-chunk!` / `write-chunks!`, both
   `(dig/add-record acc (mcbor/encode-record record))`), so a match means the
   records present are the records the manifest describes. `reduce-records`
   hands back DECODED records, so this re-encodes — safe because `:archival`
   makes a record's bytes a function of the record alone, which is the same
   property the chunk `:sha256` already rests on.

   This is the check that catches an altered VALUE. A count cannot: substituting
   one record for another of the same shape leaves every count intact."
  [source]
  (with-source-records
    source
    (fn [_manifest reduce-source]
      (dig/finalize (reduce-source
                     (fn [acc record] (dig/add-record acc (mcbor/encode-record record)))
                     (dig/accumulator))))
    ;; `verify` reaches this only AFTER every chunk's SHA-256 matched. Re-hashing
    ;; them here made one `verify` read each chunk three times and hash it twice.
    {:checksums :skip}))

(defn verify
  "Compare a dump against its own manifest (integrity) and, given a live db
   snapshot (`@conn`, not `conn`), against that database (id-independent
   semantic equivalence). Returns a tiered
   report: tier0 = checksums/paths (validated on open), tier1 = counts,
   tier2 = multiset digest over `[a v op]` + ref-topology counts, tier3 = sampled
   structural diff of unique entities. `source` may be a path or a konserve store.

   JVM-only for now: it opens the medium synchronously throughout. Unlike
   `export-db`/`import-db` it has not been through `async+sync`, so on
   ClojureScript it is refused by name rather than failing somewhere inside
   konserve's sync branch.

   NOT the same thing as `import-db`'s `:verify?` option, which is a datom-count
   delta check on the imported database. This reads the DUMP."
  ([source] (verify source {}))
  ([source opts]
   (assert-jvm-only! "verify" opts)
   (let [{:keys [manifest legacy-count chunks-verified finding recomputed]}
         (if (mstore/store-target? source)
           (let [m (mstore/open source)
                 ;; Carried out of the `try` below rather than returned from it:
                 ;; that form's value is the FINDING, where `nil` means "no
                 ;; integrity failure". A volatile keeps the two answers apart
                 ;; without a second pass over the dump.
                 recomputed (volatile! nil)]
             (try
               (let [manifest (mstore/read-manifest m)
                     ;; REPORTS rather than throws, matching the filesystem
                     ;; branch below — this is the call an operator makes to ASK
                     ;; about a dump, and "it threw" is a worse answer than "here
                     ;; is what is wrong with it". Both the manifest guard and
                     ;; `reduce-records`' per-chunk hash check are caught: before
                     ;; this, a store dump with a corrupt chunk threw out of
                     ;; `verify` while the same dump on disk came back as a
                     ;; finding.
                     finding (try
                               (mman/assert-dump-manifest! manifest source {})
                               ;; This pass ALREADY decoded every record and threw
                               ;; the lot away — `(fn [acc _] acc)`. Folding the
                               ;; digest into it costs one re-encode per record
                               ;; and no extra IO, which on a store medium is the
                               ;; difference between a free check and a second
                               ;; round trip per chunk.
                               (vreset! recomputed
                                        (dig/finalize
                                         (mstore/reduce-records
                                          m manifest
                                          (fn [acc r] (dig/add-record acc (mcbor/encode-record r)))
                                          (dig/accumulator))))
                               nil
                               (catch #?(:clj clojure.lang.ExceptionInfo :cljs :default) e
                                 (let [{:keys [error]} (ex-data e)]
                                   (if (#{:import/missing-checksum :import/checksum-failed
                                          :import/missing-chunk
                                          :import/bad-chunk-path :import/not-a-dump
                                          ;; A broken gzip member is corruption too.
                                          ;; `compress/decompress-bytes` says so
                                          ;; itself: "a hash mismatch and a broken
                                          ;; member are both corruption; they differ
                                          ;; only in which one the reader notices
                                          ;; first". It threw out of `verify` while
                                          ;; a hash mismatch beside it was a finding.
                                          :import/corrupt-chunk} error)
                                     {:error error
                                      :message #?(:clj (.getMessage e) :cljs (.-message e))
                                      :data (ex-data e)}
                                     (throw e)))))]
                 ;; Read every chunk. `mstore/reduce-records` verifies each one's
                 ;; SHA-256 as it goes, which is what makes the `:checksums :ok`
                 ;; below true.
                 ;;
                 ;; This used to read only the manifest and then report
                 ;; `:tier0 {:checksums :ok}` regardless — so a store dump with a
                 ;; corrupted chunk came back `{:ok? true}` from the very call an
                 ;; operator makes to find out whether a backup is intact. The
                 ;; same corruption on a filesystem dump threw, because
                 ;; `open-dump` hashes every chunk. Verified both ways before
                 ;; changing it.
                 {:manifest (or manifest {})
                  :chunks-verified (when (nil? finding) (count (:chunks manifest)))
                  :recomputed @recomputed
                  :finding finding})
               (finally (mstore/close m))))
           ;; REPORTS rather than enforces. `open-dump` throws on a bad or
           ;; missing checksum, which is right for an import — but this is the
           ;; call an operator makes to ASK about a dump, and "it threw" is a
           ;; worse answer than "here is what is wrong with it". So the integrity
           ;; failures become findings and `:ok?` goes false; nothing is hidden
           ;; and nothing needs an opt-out to get an answer.
           (let [[dump finding]
                 (try [(open-dump source) nil]
                      (catch #?(:clj clojure.lang.ExceptionInfo :cljs :default) e
                        (let [{:keys [error]} (ex-data e)]
                          (if (#{:import/missing-checksum :import/checksum-failed
                                 :import/missing-chunk
                                 :import/undeclared-chunks :import/corrupt-chunk} error)
                            [(manifest-of source) {:error error :message #?(:clj (.getMessage e)
                                                                            :cljs (.-message e))
                                                   :data (ex-data e)}]
                            (throw e)))))]
             (if (:legacy? dump)
               ;; Nothing above has looked at this file. `manifest-of` classifies
               ;; ANY existing non-directory as the legacy single-file format and
               ;; synthesises a manifest with no chunks, so `open-dump` has no
               ;; checksums to verify and the report below said `{:ok? true}` for
               ;; a plain text file — from the one call an operator makes to ask
               ;; whether a backup is intact. Decoding it is the only check the
               ;; format admits: it carries no manifest, no chunk list, no hashes.
               ;; `count-records` THROWS `:import/not-a-dump` here, and that is
               ;; deliberate rather than an oversight — `verify-refuses-things-
               ;; that-are-not-dumps` pins it. The findings-not-exceptions rule
               ;; above is about a DAMAGED dump, where an operator asked a
               ;; question and deserves an answer; "this file is not a dump at
               ;; all" is a different category, and the caller pointed at the
               ;; wrong thing. Now that `count-records` also checks record
               ;; SHAPE, arbitrary CBOR joins plain text in that category
               ;; instead of counting as a backup.
               {:manifest (:manifest dump)
                :legacy-count #?(:clj (mlegacy/count-records (str source))
                                 :cljs (throw (ex-info
                                               (str "This is a legacy single-file dump, readable only "
                                                    "on the JVM — it can only have been written by an "
                                                    "old JVM datahike.")
                                               {:error :import/legacy-not-portable})))}
               {:manifest (:manifest dump)
                :chunks-verified (:chunks-verified dump)
                ;; A SECOND pass, unlike the store branch. `open-dump` streams
                ;; each chunk through SHA-256 without decoding it, so there is no
                ;; existing decode to fold into — and decoding inside the hash
                ;; loop would make the cheap tier pay for the expensive one even
                ;; when the bytes are already wrong. Only reached when the hashes
                ;; passed, so the common case is one extra read of a dump already
                ;; known to be intact, on a tool that is not on any hot path.
                ;; Not gated on `(seq chunks)`. A dump with NO chunks is a real
                ;; dump — `export-transformed` with an `:xform` that filters
                ;; everything writes one — and folding over zero records gives
                ;; the same empty digest the export recorded, so it verifies
                ;; rather than being indistinguishable from a broken one.
                :recomputed (when (nil? finding) (recompute-digest source))
                :finding finding})))]
     (let [blobs (verify-blobs manifest source)
           declared (:semantic-digest manifest)
        ;; The legacy single-file format carries no manifest, no chunk list and
        ;; no hashes, so none of the checks below apply to it. `legacy-count` is
        ;; set only on that branch, and decoding the file IS the only check the
        ;; format admits.
           legacy? (some? legacy-count)
        ;; `:checksums` used to be the literal `:ok`, so "40 chunks matched" and
        ;; "there were no chunks and nothing was checked" read identically. It is
        ;; now derived, and `:chunks-verified` says how much was actually read.
           checksums (cond finding                          :failed
                           (and chunks-verified
                                (pos? chunks-verified))     :ok
                           :else                            :none)
        ;; Manifest-internal, and free: the per-chunk counts must add up to the
        ;; declared total. No IO at all, and it catches an edited chunk
        ;; descriptor before a single byte is read.
        ;; `keep`, then a check that we kept them ALL. A chunk descriptor with no
        ;; `:count` makes the sum a number that means nothing, and reporting
        ;; `:counts-add-up? false` for it says the arithmetic is wrong when the
        ;; truth is that it is unknown. The digest below is the fail-closed
        ;; check; this one is the free arithmetic beside it.
           chunk-counts (keep :count (:chunks manifest))
           chunk-sum (when (and (seq (:chunks manifest))
                                (= (count chunk-counts) (count (:chunks manifest))))
                       (reduce + 0 chunk-counts))
           counts-add-up? (when (and chunk-sum (:count declared))
                            (= (long chunk-sum) (long (:count declared))))
        ;; A SECOND COPY of the record count, not a second witness — and the
        ;; difference is worth stating plainly, because the obvious reading is
        ;; the wrong one. `build-manifest` writes `:stats {:datom-count (:count
        ;; digest) …}`: one accumulator, two keys. So this cannot disagree on an
        ;; honest manifest and carries no information the digest does not.
        ;;
        ;; What it catches is an EDIT that misses one of the two copies — which
        ;; is what a manifest truncated to `:chunks []` looks like when the
        ;; forger empties the digest and leaves `:stats` remembering the 103
        ;; records the export wrote. Redundancy against a careless edit, not
        ;; independent evidence. A forger who zeroes both walks past it, and
        ;; nothing here can tell that dump from a legitimately empty one — the
        ;; question "did this export capture everything from its source" is
        ;; answered at export and refused at import, not here.
        ;;
        ;; The filesystem medium catches the truncation properly, by listing the
        ;; directory (`:import/undeclared-chunks`); the store medium cannot
        ;; afford to, because `konserve.core/keys` is store-wide. `open-dump`'s
        ;; note on that asymmetry rested on `:chunks []` leaving `:checksums
        ;; :none` and `:ok?` refusing it — and then the fix that stopped calling
        ;; a legitimately empty dump broken removed exactly that refusal, leaving
        ;; the two media disagreeing about a two-key manifest edit. This narrows
        ;; that gap without any IO; it does not close it.
           stats-count (get-in manifest [:stats :datom-count])
           stats-agree? (when (and stats-count (:count declared))
                          (= (long stats-count) (long (:count declared))))
        ;; The dump against what the manifest SAYS about it. `verify` used to
        ;; hash the bytes and then echo the manifest's own numbers back as if
        ;; they had been checked — so a manifest claiming 999999 records for a
        ;; 29-record dump, or carrying a garbage `:xor`/`:sum`, came back
        ;; `:ok? true` from the one call an operator makes to ask whether a
        ;; backup is intact.
           digest-match? (when (and recomputed declared) (= recomputed declared))
        ;; FAIL CLOSED on an absent digest, for the reason `open-dump` fails
        ;; closed on an absent chunk `:sha256`: everything datahike writes
        ;; carries one, so a manifest without it has been edited. Failing OPEN
        ;; here would have made `(dissoc manifest :semantic-digest)` — a cheaper
        ;; edit than any this function now catches — defeat all of them at once,
        ;; since `declared` nil leaves every comparison nil.
           declared? (some? declared)
        ;; "Nothing was checked" is not "everything matched" — but it is also
        ;; not "this is broken". Three different things reach `:checksums :none`
        ;; and they need three answers: an empty FILE (no records, no manifest:
        ;; not a backup), a LEGACY dump (no chunks to hash by construction, and
        ;; it decoded), and a chunked dump with an empty `:chunks` (a real
        ;; manifest that declares zero records, which the digest confirms).
        ;; Keying `:ok?` off `:none` alone called all three broken, which
        ;; regressed the latter two.
           anything-verified? (if legacy?
                                (pos? (long legacy-count))
                                ;; `:stats` fails closed for the same reason
                                ;; `:semantic-digest` does, and it has to: the
                                ;; guard below reads `stats-count` with
                                ;; `get-in`, so an ABSENT `:stats` left
                                ;; `stats-agree?` nil and the whole check
                                ;; evaporated — the one-key edit that defeated
                                ;; the digest check, repeated one commit later
                                ;; on its replacement. Every export since
                                ;; format-version 1 writes `:stats`, so a
                                ;; manifest without it has been edited.
                                (and declared?
                                     (some? stats-count)
                                     (not= :failed checksums)))]
       (cond-> {:ok? (and (nil? finding)
                          (:ok? blobs)
                          anything-verified?
                          (not (false? counts-add-up?))
                          (not (false? stats-agree?))
                          (not (false? digest-match?)))
                :tier0 {:checksums checksums
                        :chunks-verified (or chunks-verified 0)
                        :format (get manifest manifest-key)}
                :tier1 (cond-> {:manifest-count (or (:count declared) legacy-count)
                                :recomputed-count (:count recomputed)
                                :digest-match? digest-match?}
                         chunk-sum   (assoc :chunk-count-sum chunk-sum
                                            :counts-add-up? counts-add-up?)
                         stats-count (assoc :stats-count stats-count
                                            :stats-agree? stats-agree?))
                :blobs blobs}
         finding (assoc :integrity finding)
         ;; The comparison keys are present-but-nil so that ONE handler works
         ;; over either function's report. They were absent here and present in
         ;; the comparison, so `(:match? (:tier1 r))` was nil half the time for
         ;; two different reasons — "not compared" and "compared, no answer".
         true    (update :tier1 merge {:live-count nil :match? nil})
         true    (merge {:tier2 nil :tier3 nil}))))))

(declare verify-against*)

(defn verify-against
  "`verify`, plus an id-independent comparison against a LIVE database snapshot
   (`@conn`, not `conn`).

   Split from `verify` rather than being its 2-arity. As one function the first
   argument changed meaning with the arity — `(verify a b)` gave a reader no way
   to tell whether `b` was the source or the opts map every sibling puts there —
   and the leading slot being taken meant `verify` could never gain opts at all.

   The two also disagreed about the same fault: a corrupt chunk was a FINDING
   from `verify` and a THROWN exception from the comparison, though `verify`'s
   own docstring argues that \"it threw\" is the wrong answer to \"is my backup
   intact?\". They now share it — see the catch below — and return the same key
   set, with the comparison keys nil when there was nothing to compare.

   Tiers: tier0 = checksums/paths, tier1 = counts, tier2 = multiset digest over
   `[a v op]` plus ref-topology counts, tier3 = sampled structural diff of unique
   entities.

   JVM-only, for the same reason `verify` is."
  ([db source] (verify-against db source {}))
  ([db source opts]
   (assert-jvm-only! "verify-against" opts)
   (let [db (mman/ensure-db db "verify-against")]
     (try
       (verify-against* db source opts)
       (catch #?(:clj clojure.lang.ExceptionInfo :cljs :default) e
         ;; A dump that fails its own integrity check cannot be meaningfully
         ;; compared, and throwing here would answer a different question than
         ;; the one asked. Fall back to `verify` for the detailed finding: it
         ;; re-reads, which costs a second pass, but only on a dump already
         ;; known to be corrupt. The success path still reads once.
         (if (#{:import/missing-checksum :import/checksum-failed
                :import/missing-chunk
                :import/undeclared-chunks :import/bad-chunk-path :import/not-a-dump
                :import/corrupt-chunk}
              (:error (ex-data e)))
           (verify source opts)
           (throw e)))))))

(defn- verify-against*
  "The comparison itself, on a dump that opened cleanly."
  ([db source opts]
   (with-source-records source
     (fn [manifest reduce-source]
       (let [schema (:schema manifest)
             ref?   (fn [a] (= :db.type/ref (:db/valueType (get schema a))))
             hist?  (boolean (:history? manifest))
             sidents (:system-idents manifest)
             dump-v (id-free-value schema #(get sidents %))
             live-v (id-free-value schema #(dbi/-ident-for db %))
             slots-of (memoize #(ids/tuple-ref-slots schema %))
             ;; A renamed attribute's records name it by entity (`AttrRef`); the
             ;; live side and the manifest schema use its CURRENT ident, which
             ;; is the timeline's last entry.
             timeline (:ident-timeline manifest)
             reduce-source (if (empty? timeline)
                             reduce-source
                             (fn [rf init]
                               (reduce-source
                                (fn [acc record]
                                  (let [a (nth record 1)]
                                    (rf acc (if (mcbor/attr-ref? a)
                                              (assoc record 1 (or (second (last (get timeline (:eid a)))) a))
                                              record))))
                                init)))
               ;; tier 1 — counts
             dump-count (long (or (:count (:semantic-digest manifest)) 0))
             live-count (long (user-datom-count db hist?))
               ;; tier 2 — id-independent fingerprint, dump vs live
               ;; `:db.secondary/only` attributes compare on the HASH, because
               ;; the two sides legitimately hold different things: the dump
               ;; carries the real value (export reads it from the secondary
               ;; index — without that the backup would not contain the data at
               ;; all), while the live primary holds `project-primary`'s content
               ;; hash. Projecting the dump side is what makes them comparable;
               ;; the alternative would be reading every live secondary index
               ;; back during verification.
             sec-only? (fn [a] (dbu/secondary-only? db a))
             dump-fp (fp-final (reduce-source
                                (fn [fp record]
                                  (let [[e a v _t op] record
                                        v (if (and op (sec-only? a))
                                            (dbt/secondary-only-hash v)
                                            v)]
                                    (fp-step fp [e a v op] ref? dump-v slots-of)))
                                (fp-init)))
             live-fp (fp-final (reduce (fn [fp dm]
                                         (if (> (d/datom-tx dm) c/tx0)
                                           (let [a (a-ident db (nth dm 1))]
                                             (fp-step fp [(nth dm 0) a (nth dm 2) (nth dm 4)] ref? live-v slots-of))
                                           fp))
                                       (fp-init)
                                       (mman/export-datoms db hist?)))
             t2-ok  (and (= (:digest dump-fp) (:digest live-fp))
                         (= (:ref-counts dump-fp) (:ref-counts live-fp))
                         (= (:out-degree dump-fp) (:out-degree live-fp)))
               ;; tier 3 — sampled structural diff
             t3     (verify-sample manifest reduce-source db ref? dump-v live-v 25)
               ;; blobs — same tier as the chunks, and part of :ok?
             blobs  (verify-blobs manifest source)]
         {:ok? (and (= dump-count live-count) t2-ok (:ok? t3) (:ok? blobs))
            ;; DERIVED, not the literal `:ok` this used to be. The 1-arity was
            ;; fixed to distinguish "every chunk was hashed" from "there were no
            ;; chunks and nothing was checked"; forty lines below its comment
            ;; saying so, this arity still hardcoded `:ok` — and reported it for
            ;; a store prefix that was not a dump, with every tier folding over
            ;; zero records and comparing empty against empty.
            ;;
            ;; `with-source-records` now refuses a non-dump outright, so reaching
            ;; here means a real manifest; this says how much of it was covered.
          :tier0 {:checksums (if (pos? (count (:chunks manifest))) :ok :none)
                  :chunks-verified (count (:chunks manifest))
                  :format (get manifest manifest-key)}
          :tier1 {:manifest-count dump-count :live-count live-count :match? (= dump-count live-count)}
          :tier2 {:match? t2-ok
                  :value-digest-match? (= (:digest dump-fp) (:digest live-fp))
                  :ref-counts-match? (= (:ref-counts dump-fp) (:ref-counts live-fp))
                  :out-degree-match? (= (:out-degree dump-fp) (:out-degree live-fp))}
          :tier3 t3
          :blobs blobs})))))

;; ---------------------------------------------------------------------------
;; legacy CBOR path (backward compatibility for old dumps)
