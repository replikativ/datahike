# Migration: backup, restore, and moving data

`datahike.migrate` reads and writes a database as a stream of **records** —
`[e a v t op]`, entity, attribute, value, transaction, asserted-or-retracted.
That one mechanism covers three jobs that are usually separate tools:

| | |
|---|---|
| **Backup and restore** | `export-db` / `import-db` to a portable, type-exact, verifiable dump. Snapshot before a risky change; restore after one. |
| **Moving between stores** | the same dump, written to a filesystem path *or* a konserve store — file, S3, JDBC, in-memory, IndexedDB. Change backend by exporting from one and importing to another. |
| **Moving between systems** | `import-source` / `export-to-sink` hand you the record stream itself, so the other side can be a live database rather than a file — see [Migrating from Datomic](./migrate-datomic.md). PostgreSQL goes a different way, over SQL and `pg_dump` — see [PostgreSQL](#postgresql). |

**Experimental.** Tested and functional across both runtimes — the suites cover
every builtin value type, full history, both runtimes, and fault injection — but
nobody outside the project has used it yet, and the API is open to change.

Beta is a promise about a contract, and this contract is still being found: the
work that introduced it also found a short export certifying itself as intact, a
failed chunk read becoming an empty one, an `:xform` applied twice, and an
`import-db` that returned two different types depending on the format it was
given. All are fixed and guarded, and each was invisible until someone looked.
That is the argument for field use before the promise, not against the code.

Please try it on real data and report what breaks. It moves to Beta once it has
survived that.

Within it, the dump format and `export-db` / `import-db` are the settled part;
the record seam (`import-source` / `export-to-sink`) is the newest surface and
the likeliest to move, since each new adapter written against it is a fresh test
of whether its shape is right.

They are the same code path. A dump is just the record stream with a manifest
and checksums around it; a foreign system is the record stream with an adapter
around it. Anything true of one — bounded memory, `:xform`, verification,
history fidelity — is true of the others, which is why they are documented
together.

Start with **[Export](#export)** and **[Restore](#restore)** for backups,
**[Migrating a live database](#migrating-a-live-database)** to change storage
backend, and **[Beyond dumps](#beyond-dumps-import-source-and-export-to-sink)**
to read from or write to something that is not a dump at all.

## Flow

The diagram renders on GitHub / cljdoc; the ASCII version below it reads anywhere
(terminals, plain-text viewers).

```mermaid
flowchart TD
  subgraph BACKUP["Backup — export-db(db, target, opts)"]
    E0["@conn → immutable db value"]
    E1{":history?"}
    E2["src = history db<br/>asserts + retracts + tx entities"]
    E3["src = current db"]
    E4{":sort?"}
    E5["sorted (default): stream :eavt, encode by class,<br/>spill runs to /tmp, k-way merge<br/>(bounded memory, needs scratch)"]
    E6["no-scratch (:sort? false): two :eavt passes —<br/>schema+tx-entity, then data<br/>(zero temp files, diskless)"]
    E7["stream records → chunks<br/>per-chunk SHA-256 + semantic digest"]
    E8{"target"}
    E9["filesystem<br/>datoms-NNNNNN.cbor.gz"]
    E10["konserve store: chunk keys<br/>S3 / R2 / MinIO / JDBC / mem"]
    E11(["manifest written LAST = commit marker"])
    E0-->E1
    E1-- true -->E2
    E1-- false -->E3
    E2-->E4
    E3-->E4
    E4-- "true" -->E5
    E4-- "false" -->E6
    E5-->E7
    E6-->E7
    E7-->E8
    E8-- path -->E9
    E8-- store -->E10
    E9-->E11
    E10-->E11
  end

  subgraph RESTORE["Restore — import-db(fresh-conn, source, opts)"]
    I0["estimate-import-memory → recommended -Xmx"]
    I1["open medium (filesystem OR store)"]
    I2["read manifest + heap preflight"]
    I3{"guards"}
    I4["✗ import/format-version · config-mismatch ·<br/>non-empty-target · checksum-failed"]
    I5{":attribute-refs?"}
    I6["seed :migration system ids, source to target by ident<br/>(#508, #1122: translate, not insert)"]
    I7["stream records → resolve #sysref →<br/>tx-aligned batcher"]
    I8["@load-entities(batch)<br/>remap e/tx ids; id-map O(entities)"]
    I9{":verify?"}
    I10["✗ import/verify-failed"]
    I13(["report: datom-count, verified?, ..."])
    I0-->I1-->I2-->I3
    I3-- fail -->I4
    I3-- ok -->I5
    I5-- yes -->I6-->I7
    I5-- no -->I7
    I7-->I8
    I8-- "more batches" -->I7
    I8-- done -->I9
    I9-- ok -->I13
    I9-- mismatch -->I10
  end

  E11 -. "dump on disk or in store" .-> I0
```

```
╔══════════════════════════ BACKUP (export-db) ══════════════════════════╗
  export-db(db, TARGET, opts)
        │
  @conn ─► immutable db value          (consistent snapshot)
        │
  :history? ── true ─► src = history db (asserts + retracts + tx entities)
        └── false ─► src = current db
        │
  ┌───────────────── choose ORDER (opts :sort?) ──────────────────┐
  │  :sort? true (default)          :sort? false (no-scratch)     │
  │  needs writable scratch         zero temp files               │
  │        │                              │                       │
  │  stream (datoms :eavt)          two lazy :eavt passes:        │
  │  encode by CLASS (#633)          pass1 schema + tx-entity     │
  │  spill runs → /tmp               pass2 data                   │
  │  k-way merge (bounded)           (schema-before-data)         │
  │  → t-ordered lines               → :eavt-ordered lines        │
  │        └──────────────┬───────────────┘                       │
  └───────────────────────┼───────────────────────────────────────┘
                          ▼
      stream records → chunks, incremental per-chunk SHA-256 + digest
                          │
        ┌─────────────────┴──────────── choose TARGET ─────────────┐
        ▼                                                          ▼
   FILESYSTEM (path/dir)                       KONSERVE STORE {:store}/{:backend :s3}
    datoms-000001.cbor.gz (tmp→rename)              key [.. prefix "datoms-000001"]
    ...                                         ...  (S3 / R2 / MinIO / JDBC / mem)
        │                                             │
        ▼                                             ▼
   manifest.edn written LAST ◄─ commit marker ─► manifest key written LAST
   (stats+max-eid/max-tx, config, digest, chunk index+sha)
        │
        ▼
   BACKUP COMPLETE   (no manifest = incomplete dump, by definition)
╚═════════════════════════════════════════════════════════════════════════╝
                          │
                   dump (disk or store)
                          │
╔══════════════════════════ RESTORE (import-db) ═════════════════════════╗
                          ▼
  estimate-import-memory(SOURCE) ─► reads manifest only (no scan)
        │                           {:entities :recommended-heap :sufficient?}
        ▼   size -Xmx accordingly
  import-db(fresh-conn, SOURCE, opts)
        │
  open medium (filesystem OR konserve store)  ── same code path
        │
  read manifest ; heap preflight warning if -Xmx looks too small
        │
  GUARDS (before touching the db):
     format-version? · config-compat? · target-empty? · per-chunk SHA-256?
        │  fail ─► throw :import/{format-version,config-mismatch,
        │                         non-empty-target,checksum-failed}
        ▼ ok
  attribute-refs? ─ yes ─► seed :migration source→target system ids by ident (#508, #1122)
        │
        ▼
  STREAM record lines  (fs: scoped readers │ store: whole-chunk values)
        │   resolve #datahike/sysref → source system id (the seed translates it)
        ▼
  tx-aligned batcher ─► @(load-entities conn batch)   remap e/tx ids; max-tx
        │   ▲   (tx-aligned unless a batch reaches :max-pending)
        │   └── next batch      id-remap map O(entities), held for the import
        ▼ done
  :verify?  ─► dump count == live count   else ► throw :import/verify-failed
        │
        ▼
  REPORT {:datom-count :tx-count :max-tx :verified?
          :recommended-heap :errors}
╚═════════════════════════════════════════════════════════════════════════╝
```

## Export

```clojure
(require '[datahike.migrate :as m])

;; snapshot of the current value (no history)
(m/export-db @conn "/backups/mydb")

;; full history — every assertion, retraction, and tx entity
(m/export-db @conn "/backups/mydb" {:history? true})
```

Export always writes a DIRECTORY: `manifest.edn` plus numbered chunks
(`datoms-NNNNNN.cbor.gz` — the suffix is the compression codec's, `.cbor` with
`{:compression :none}`). There is no single-file write path; old flat dumps are
still READ on import, but nothing produces them. The manifest is written last
and is the commit marker — a dump directory without a `manifest.edn` is
incomplete. Export holds an immutable db value, so it is
consistent even under concurrent writes.

A sorted dump holds the records in transaction order. Inside a transaction it
writes the transaction's instant first, then the data retractions, then the
schema datoms, then the data assertions. A retraction is replayed under the
schema from before the transaction and an assertion under the schema after it.
A transaction that installs or widens an attribute and writes to it restores
correctly, and so does a unique value moved from one entity to another in one
transaction. A dump does not record the order a transaction's operations were
written in. A transaction that asserts a value and turns `:db/index` or
`:db/noHistory` on or off at once restores as if the setting changed first.

Sorted dumps written by earlier versions order a transaction's records by
entity id instead. They replay as before, so a transaction of the kind above
can fail to import from them. One case that imported from them before no
longer does: under `:attribute-refs? true`, a retraction of an attribute
renamed in the same transaction. Export such a database again.

### Transforming on the way out: `export-transformed`

`export-db` produces a **faithful** dump and does not take a transform. To
filter, redact, or otherwise emit something that is deliberately not a copy, use
`export-transformed`, where the transducer is a required positional argument:

```clojure
(m/export-transformed @conn "/backups/acme" only-acme {:history? true})
```

That is not ceremony. As an option a transform is omissible, and omitting it
means "no transform" — so for a per-tenant dump the failure mode of forgetting
it was a complete, valid, *verified* dump of every tenant, with
`:transformed? false` in the manifest and `verify` reporting `:ok? true`. Every
signal agreed, because the result was a correct full backup; it just was not the
one that was asked for. A positional argument cannot be misspelled, cannot be
dropped by a map merge, and omitting it is an arity error.

**Which side to transform on.** The export transform is the *disclosure
boundary* — filtering to a tenant, redacting a value, replacing it with a
tombstone: anything whose omission would let data out that should not. Doing
that on import is too late, because the dump already exists with the data in it.
`:db.type/store-ref` blobs follow the records: the dump holds the bytes of those
that a transformed record still names, and nothing of the others.

Reshaping that should happen when data *lands* — renaming an attribute for a
schema change, rewriting a value representation, splitting one record into
several — belongs on `import-db`'s `:xform`, which is still an ordinary option.
Omitting those yields visibly un-migrated data rather than silent
over-disclosure, and keeping them on import leaves the dump a faithful artifact
you can re-run the transform against, with the original intact if the transform
was wrong.

### Export to an external store (S3 / S3-compatible / no local disk)

For diskless deployments (e.g. Docker with no persistent volume), the dump target
can be a **konserve store** instead of a path — the same storage abstraction
datahike uses for its own data, so any backend works (S3, S3-compatible like MinIO
/ R2 / B2 via `konserve-s3`, JDBC, Redis, in-memory). The dump chunks and manifest
become keys under a prefix; the manifest key is written last as the commit marker,
and per-chunk SHA-256 guards against partial/eventually-consistent reads.

```clojure
;; an already-open konserve store — YOU own it, and you close it. Datahike will
;; not release a store it was lent: another export may still be using it.
(m/export-db @conn {:store my-store :prefix "backup-2026-07"} {:history? true})
(m/import-db fresh-conn {:store my-store :prefix "backup-2026-07"})

;; or a konserve store-config map — DATAHIKE opens it and releases it, on every
;; path including failure. Use this when the caller has no place to construct a
;; store: a config file, a CLI flag, a language binding (an open store is not
;; data, so it cannot cross a wire; a config can).
(m/export-db @conn {:backend :s3 :bucket "my-bucket" :region "..." :id #uuid "..."
                   :prefix "backup-2026-07"} {:history? true})
```

Both shapes require the store to **already exist** — konserve's `connect-store`
opens, it does not create. That is not only an S3 bucket thing: a `:file` or
`:memory` config for a store that was never created is refused by konserve
before datahike sees it, so create it once with `konserve.store/create-store` if
you are not pointing at a store some other part of your system already made.

`konserve-s3` accepts a custom `endpoint` + path-style addressing, which is how you
target S3-compatible stores (MinIO, R2, B2, Wasabi, Ceph, Spaces) — nothing here is
AWS-specific, and the S3 dependency is optional (loaded only when you use `:s3`).
The bucket/store must already exist.

### Hard read-only / zero-disk targets (`:sort? false`)

By default only the **dump** lives in the store, but the export's sort **scratch**
uses local temp files (ephemeral — fine in a normal container; point it at a RAM
mount if needed). For a container with **no writable filesystem at all**, pass
`:sort? false` to export with **no scratch**:

```clojure
(m/export-db @conn {:store my-store :prefix "backup"} {:history? true :sort? false})
```

It streams each transaction's own `:db/txInstant` in transaction-id order, then
the schema and the other transaction-entity datoms, then the data, each in
`:eavt` order, straight to the target — no temp files, bounded memory. The dump
holds the same records as a sorted one, not in transaction order, and its
manifest says so (`:sorted? false`). Meeting the transactions first is what
keeps a current-only restore's transactions in the source's order. That covers
transactions whose instant the source keeps (`:keep-history? false` keeps
none). A current-only dump written by an earlier version restores them in dump
order, which leaves `as-of` and `since` on the restore wrong although its data
is right. An export `:xform` sees the records in this order.

The sort an unsorted **history** dump skipped happens on import instead:
`import-db` puts the records into transaction order before replaying them.
Inside a transaction, records take the order a sorted export writes, so the
restore is the same as from a sorted dump. A dump that fits in one `:sort-buffer` window (200 000 records
by default) is sorted in memory; a larger one is spooled to scratch files in
the system temp directory (or `:scratch-dir`) and merge-sorted there. The sorted runs are not
compressed, so allow scratch space of several times the dump's size. Memory is
about one window, plus one chunk and one batch. Things to know:

- An `:xform` on such an import sees the records in transaction order, not in
  the order the dump holds them, with any record that has no readable
  transaction or entity first. (`:build-indexes?` still passes dump order.)
- An import with no writable filesystem (a browser) can only handle a dump that
  fits in one window.
- A history dump written before the manifest recorded its order is checked on
  the way in. If its transactions are already in order, as in every sorted
  dump, it is replayed exactly as it was written; one larger than a window is
  still spooled first, so it needs scratch space too.

A current-only dump (`:history? false`) is replayed as written.

> **Do not run datahike GC during a long export** on a lazy-loading backend. GC
> marks reachability from branch heads only and does not pin a reader-held
> snapshot, so it can sweep index segments the in-flight export still needs.

### Memory at scale

Export orders the dump with an external merge sort and import streams it, so both
run in memory bounded by `:sort-buffer` (export run size), `:chunk-size`, and
`:batch-size` (import) — **not** by database size. A database many times larger
than the JVM heap exports and imports fine (validated: a 1.2 GB / 8.5×-heap store
exported to a 285 MB dump and re-imported, verified, under a 144 MB heap).

Two knobs matter when the heap is tight relative to the data:

- **`:store-cache-size` (connection config), for databases with large *values***.
  This is the resident index-node cache and it is bounded by node **count**, not
  bytes — so with large values (long strings, `bytes`, embedding arrays) a
  thousand cached leaf nodes can dwarf the heap. Connect the source with a small
  `:store-cache-size` (e.g. `32`) for a low-heap export; it is unrelated to the
  export/import buffers below.
- **`:sort-buffer` / `:batch-size`**, sized to your heap: peak export memory is
  roughly `:sort-buffer` records plus the merge fan-in; peak import memory is one
  `:batch-size` batch plus the O(entities) id-remap map, which the import holds
  for its whole duration.

  Note `:sort-buffer` has **two different defaults**, because it names two
  different sorts: **1 000 000** records for an export's external merge sort, and
  **200 000** for the scratch sort the `:build-indexes?` import runs. The import
  table below lists the latter; if you are tuning an *export*, the number to
  start from is the former. That map is the one part that grows with entity count —
  budget for it on very large imports, or use `:build-indexes?`, whose default
  `:eids :preserve` needs no map at all.

**How much RAM to give an import.** You don't have to work this out by hand — call
`estimate-import-memory` on the dump *before* importing:

```clojure
(datahike.migrate/estimate-import-memory "/backups/mydb")
;; => {:datoms 41231884 :entities 8123402
;;     :id-map-bytes 553_000_000 :batch-bytes 30_000_000
;;     :recommended-heap-bytes .. :recommended-heap "1.2 GB"
;;     :current-max-heap "512 MB" :sufficient? false}
```

It reads only the manifest (no scan) and returns the `-Xmx` to set. `import-db`
runs the same check itself and prints a heap warning to stderr when the current
`-Xmx` looks too small, and echoes `:recommended-heap` in its result. Pass the
`:batch-size` you intend to use so the estimate matches (`estimate-import-memory
source {:batch-size N}`).

### Where to run a large import

**On the machine that owns the writer.** An import is many writer calls, and the
id-remap map travels out on each tx-report and back in on the next call — it has
to, because the writer owns the database and the caller cannot reach into its
loop (see `transact-entities-directly`). With a local (`:self`) writer that is a
reference passed in-process and costs nothing.

Against a **remote** writer — `:kabel` or `:datahike-server` — the same map is
serialised on every batch, and it *accumulates*: measured at 119 KB of wire for
20 000 entities, so a million-entity restore at the default `:batch-size` moves
several MB per batch and tens of MB overall, on top of the records themselves.
It works (there is an integration test importing through a `KabelWriter`), but it
is the slow way to do it. Restore locally, then let the store replicate.

**At very large scale, the map is the problem, not the wire.** It costs about 64
bytes per entity for the whole duration of the import, so a database with 100
million entities wants ~6 GB of heap for bookkeeping alone — and running it
locally does not change that. The answer there is `:build-indexes? true`, whose
default `:eids :preserve` needs **no map at all**: source ids are kept as they
are, which an empty target has nothing to collide with. That is the path for
restoring a large backup into a fresh database.

`import-db` does not return the mapping itself — the report carries
`:id-map-size`, a count, so that reporting it retains nothing. If you need to
know which source entity became which target entity (the usual reason is a
`:merge?` import), that is not available today; please open an issue describing
the use, since it is cheap to add as an opt-in and pointless to add by default.

## Restore

```clojure
(def report (m/import-db fresh-conn "/backups/mydb"))
;; => {:datom-count .. :tx-count .. :max-tx .. :verified? true :errors []}
```

Restore into a **freshly created, empty** database whose config is compatible with
the dump's `:source-config` (the manifest records it). Import:

- runs through `load-entities`, which **remaps** entity/tx ids — a restored
  database is *semantically equivalent*, never id-identical. (`:build-indexes? true`
  below is the exception: from a `:history? true` dump it reproduces the
  source's ids and `:max-tx` exactly, because it allocates the mapping up front
  and never transacts.)
- **refuses a non-empty target** (`:import/non-empty-target`), unless it holds
  an interrupted `:resume? true` import of the same dump — see
  [Resuming an interrupted import](#resuming-an-interrupted-import);
- **refuses a dump that holds fewer records than its source did, with nothing to
  explain the gap** (`:import/incomplete-dump`, carrying `:missing`) — see
  [Detecting an incomplete dump](#detecting-an-incomplete-dump) below;
- verifies itself against the manifest by default (`:verify? true`). The
  streaming import commits batch by batch and verifies at the end, so a failed
  import, a failed verification included, can leave a **partially written
  target**: delete it and import again. The index build (`:build-indexes? true`)
  verifies the built database before publishing it, so a verification failure
  that throws publishes nothing (under `:on-error :collect` it does not throw:
  the database is published and the report says `:failed`). On ClojureScript
  the count reads the built database synchronously, so on a store that can
  only be read asynchronously a node missing from the cache fails the import
  before the publish.

Options:

| option | default | what it does |
|---|---|---|
| `:verify?` | `true` | check the imported datom count against the manifest's. A history import counts every assertion and retraction, a value asserted and retracted in one transaction as two, on both sides. A count cannot tell how such a pair ended: a dump written before export netted them (#1188) is read as if each ended present, so re-export it |
| `:on-error` | `:abort` | `:abort` or `:collect` — never silently skips |
| `:batch-size` | 100k | datoms per `load-entities` call (default path; a batch is cut at a transaction boundary once it reaches this size, and cut wherever it reaches `:max-pending`, which can split a transaction) |
| `:xform` | — | a transducer over `[e a v t op]` records |
| `:check-refs?` | `false` | report ref values naming an entity that holds no datoms |
| `:merge?` | `false` | add this dump to a non-empty target (append-only) |
| `:eids` | `:allocate` | how source ids bind to target ids (`:preserve` by default under `:build-indexes?`) |
| `:build-indexes?` | `false` | build a fresh database from sorted input — see below |
| `:checksums` | `:require` | `:skip` imports **without** verifying chunk hashes, and warns |
| `:sort-buffer` | 200k | records held in memory per sort run (`:build-indexes?`, and the sort of an unsorted history dump) |
| `:spool-codec` | `:gzip` | compression for the index-build scratch spool; `:none` to disable |
| `:spool-chunk-size` | 100k | records per spool file |
| `:dangling-sample` | 10 | how many dangling refs `:check-refs?` includes in its report |
| `:allow-partial?` | `false` | import a dump with an unexplained shortfall anyway |
| `:progress-fn` | — | called with `{:phase … :datoms …}` (see below) |
| `:resume?` | `false` | make the import resumable, and continue an interrupted one — see below |
| `:xform-stateless?` | `false` | declare that `:xform` keeps no state across records (required with `:resume?`) |
| `:scratch-dir` | system temp | where `:build-indexes?` puts its spool and sort runs, and where an unsorted history dump is sorted before replay |
| `:writer-timeout-ms` | — (unbounded) | fail with `:import/apply-failed` / `:writer/timeout` when the writer does not answer a batch (or the index build's publish) in time, instead of waiting forever. The clock includes time queued behind other transactions on the connection. The write in flight may still land, and releasing the connection does not stop it: stop the writer that owns the database first (restart this process for a local writer; stop or drain the server's writer for kabel), then retry. Batches already committed stay (part of a source transaction, if it was split). Without `:resume?` there is no resume cursor, so a restore into a fresh target starts over; with it (local writers only), a later call continues after the last committed batch, and a late write that lands meanwhile stops it with `:resume/conflict` rather than being applied twice. Not applied to a legacy single-file dump, which is imported with blocking transactions |

`:progress-fn` receives `{:phase … :datoms …}`, where `:datoms` means one of two
things and `:phase` tells you which:

| kind | phases | `:datoms` is |
|---|---|---|
| per-unit | `:chunk`, `:sink-chunk`, `:batch` | the datoms in THAT unit — these sum to the total |
| milestone | `:normalise`, `:build-indexes`, `:sink-complete`, `:done` | the running total so far — summing these double-counts |

Failures are `ex-info` with a namespaced `:error` (e.g.
`:import/config-mismatch`, `:import/checksum-failed`, `:import/missing-chunk`,
`:import/unsupported-format-version`, `:import/bad-chunk-path`,
`:import/incomplete-dump`, `:import/apply-failed`, `:import/verify-unavailable`,
`:import/build-indexes-refused`).

### What the report says about verification

`:verified?` is `true`, `false`, or `nil` — and `nil` alone cannot tell you
whether verification was switched off, had nothing to compare against, or failed
under `:on-error :collect`. The report therefore also carries `:verification`,
which says which:

| `:status` | `:verified?` | meaning |
|---|---|---|
| `:ok` | `true` | the restored count matched what the source declared |
| `:failed` | `false` | it did not; `:missing` says by how much |
| `:skipped` | `nil` | you passed `:verify? false`; nothing is claimed |
| `:unavailable` | `nil` | the source declares no record count, so there was nothing to check against |

`:failed` and `:unavailable` **throw** unless `:on-error :collect`, whose whole
contract is to report rather than abort. Under `:collect`, `:missing` and the
length of `:errors` should agree — each missing datom accounted for by a
collected error.

### What `:on-error :collect` will and will not survive

`:collect` exists to survive a bad **record** and name it, so it applies only to
failures a record can be responsible for — datahike's own `:transact/…`,
`:entity-id/…`, `:lookup-ref/…`, `:schema/…` and `:import/…` rejections. Each
appears in `:errors` under the error key datahike raised, together with the
datom it blames.

Anything else — a store outage, a shut-down writer — aborts with
`:import/apply-failed`, carrying the original exception as its cause. It is not
filed against your data, and the import does not continue retrying records one
at a time against something that cannot accept any of them.

### Resuming an interrupted import

A large import can take hours, and a store restart in the middle of it used to
mean starting again from zero. With `:resume? true` the database itself is the
checkpoint:

```clojure
(def opts {:resume? true :eids :preserve})
(m/import-db conn "/backups/mydb" opts)
;; … the process dies at 57% …
(m/import-db (d/connect cfg) "/backups/mydb" opts)   ; same dump, same options
;; => {:resumed? true :resumed-from {:status :in-progress :chunk 412 :offset 3100}
;;     :verified? true …}
```

Every batch commits a small cursor in the commit's metadata, **in the same
commit as the batch's datoms**. After a crash, the head commit therefore names
exactly the batches that landed and the position after them; the two cannot
disagree. A commit that failed halfway (a PostgreSQL restart in the middle of a
konserve-jdbc transaction, a torn write to S3) never moved the head, so it is
simply redone. A commit that landed but whose reply was lost is not redone: the
cursor already moved past it. Each batch also compare-and-sets the cursor's
position, so a second resumer running at the same time stops with
`:resume/conflict` instead of applying a batch twice.

**What a resumable import does differently.** It keeps the **source's
transaction ids**, as `:build-indexes?` does, instead of numbering transactions
afresh. That is what makes a resume exact without remembering a
source-to-target transaction map, which would be O(transactions): a ref to an
earlier transaction resolves to the same id before and after a resume. For a
dump into an empty target the numbering is the same as a non-resumable import's.
A source whose transaction ids the target already uses is refused
(`:import/resume-tx-collision`). The resumed import ends identical to an
**uninterrupted resumable** import of the same source with the same options:
datom for datom, entity and transaction ids included. It verifies against the
same count.

Pass `:resume? true` on the **first** run as well: an import that did not ask to
be resumable writes no cursor and cannot be continued. Then:

- **The mapping must name every id.** Use `:preserve` (the natural choice for a
  dump into an empty target), a map, or a computed mapping (an `ILookup` or a
  function). What the importer would allocate for an unnamed id exists only in
  memory, so an unnamed id stops the import (`:import/resume-partial-mapping`),
  and `:allocate` (the default) is refused up front
  (`:import/resume-needs-deterministic-mapping`).
- **The same source and the same options.** The cursor records SHA-256 digests
  of the source (the dump's digest and chunk list, or `:source-meta :source-id`
  for `import-source`) and of what decides what lands: the `:eids` map's content
  or policy, `:merge?`, history. A function, an `ILookup` or an `:xform` cannot be
  compared, so it needs a `:resume-key` string that you change whenever it
  changes (`:import/resume-needs-key`). A mismatch is refused
  (`:import/resume-mismatch`). `:batch-size` may change. A source has to say
  who it is: `import-source` refuses a resumable import without
  `:source-meta :source-id` (`:import/resume-needs-source-id`), except from
  `records->chunk-src`, whose descriptors are the records. Descriptors alone (a
  `t` range, file names) are the same for two different databases. A dump
directory's chunks are identified by their file names in the manifest, so the
same dump moved elsewhere, or named by a relative path, still resumes.
- **A stateless `:xform` only**, declared with `:xform-stateless? true`.
- **Not with `:on-error :collect`**, whose per-transaction retries are several
  commits for one batch.
- **Not from a dump the import would sort first.** A `{:sort? false}` dump
  (`:sorted? false` in its manifest) is put into transaction order before a
  non-resumable import replays it (see above), but a cursor is a position in
  the dump as written, and the sorted stream has none to skip to. So it is
  refused up front (`:import/resume-unordered-source`), and so is a history with
  renamed attributes written before their releases were ordered first. A dump
  written before the manifest recorded its order is not sorted by a resumable
  import: it is refused when its first transaction arrives out of order.
- **Nothing else writes to the target** until the import completes. A resume
  refuses a target whose `:max-tx` moved since the cursor's commit
  (`:import/resume-target-changed`), and so does each batch, inside the writer:
  a transaction landing between two batches stops the import.
- **A local writer only.** The cursor is computed inside the writer, which a
  remote (Kabel) writer cannot be sent (`:import/resume-needs-local-writer`).
- **Not from a legacy single-file dump**, whose importer keeps no cursor
  (`:import/resume-unsupported-legacy-dump`).

All of these refusals come before the import writes anything, the carried blobs
of a dump included.

The last batch marks the cursor `:complete`. Calling again only re-verifies, or
reports `:verification {:status :skipped :reason :target-changed-since-import}`
once the database has been written to since. The cursor stays in the
database's metadata afterwards. It is a few hundred bytes of digests and
counters, carried by later commits. A finished cursor from another source does
not block a later resumable `:merge?` import.

### Entity-id headroom: `tx0`, not `emax`

Entity ids and transaction ids share one 31-bit space, split at
`tx0` = `0x20000000` = **536 870 912**: entities below it, transactions at or
above. So when you size an `:eids` mapping, the limit is `tx0`, not
`emax` = 2 147 483 647. An import that would place an entity at or above `tx0`
is refused (`:import/eid-above-tx0`) on both paths; on the streaming path it used
to drop such datoms and fail only the count check. The 0.9 format step moves to a Datomic-like
53-bit layout with a 42-bit `t`, which removes this squeeze.

### Detecting an incomplete dump

Every other integrity signal a dump carries — `:datom-count`, the semantic
digest, the per-chunk SHA-256 — is computed from what was **written**. A dump
that lost records therefore agrees with itself perfectly, so checking it against
itself proves nothing: a 205-datom database exported short to 120 produced a
manifest saying 120, a matching digest, and `verify` returning `:ok? true`.

The manifest's `:stats` therefore also carries an **independent** witness:

| key | meaning |
|---|---|
| `:datom-count` | records written to the dump |
| `:source-datom-count` | records the source database held, counted from the database — `nil` if the export was run with `{:count-source? false}` |
| `:transformed?` | true when an `:xform` was applied, i.e. a smaller dump is expected |

`import-db` refuses a dump where `:source-datom-count` exceeds `:datom-count`
and `:transformed?` is false, since that is what a truncated export looks like.
An `:xform` dump is smaller *and says so*, and imports normally. Pass
`{:allow-partial? true}` to restore a short dump deliberately — it is the right
call when the alternative is no restore at all, and it is your decision rather
than a silent one.

Counting the source costs one index scan at export time; `{:count-source? false}`
skips it and records `:source-datom-count nil`, which reads as *unknown* and
disables the check for that dump.

Old flat **CBOR** dumps (produced by pre-1.0 datahike) still import through the
legacy path automatically.

### Building a fresh database from a dump (`:build-indexes? true`) — beta

```clojure
(m/import-db fresh-conn "/backups/mydb" {:build-indexes? true})
;; => {:build-indexes? true :datom-count .. :max-tx-drift 0 :verified? true ..}
```

Instead of replaying the dump datom by datom, this **builds the index trees
directly from sorted input** — the case a B-tree's insertion cost exists to
avoid when the data is already known in full. The dump is read twice (once to
compute the complete id mapping, once to normalise it to a single file), sorted
three times, and all six trees are constructed from sorted streams and published
in **one commit**.

The result is a database equal field-for-field to the one the default path
produces — every index, `:hash`, `:schema`, `:rschema`, `:max-eid`, the ident
maps — with two differences, both by design:

* **`:max-tx` is the dump's exactly**, not one higher. The streaming import ends
  via a transaction, which bumps it; this one never transacts. With
  `:history? true` that makes an index-build restore *id-identical* to its source,
  which the streaming path cannot manage.
* **`:op-count` differs**, which is inert for the persistent-set index (every
  index operation takes it as an unused argument) and matters only to the
  deprecated hitchhiker-tree, which is refused anyway.

It is **opt-in and refused rather than downgraded**. `:build-indexes? true` that cannot
be honoured throws with the reason, because an import that silently took the
slow path would look like a mysterious performance result rather than a
configuration mistake. The reasons: `:merge?` or a non-empty target (building
trees from sorted input cannot apply upsert semantics against existing data —
index-building and `:merge?` are complements), a non-persistent-set index,
`:attribute-refs? true`, a dump whose schema declares a secondary index, and
a caller-supplied `:eids`.

It runs on **ClojureScript/Node** too, under `:sync? false` — the only mode
there is. Both of the refusals that used to name a runtime are gone: neither
described something the builder could not reproduce. The dump read and the tree
build are awaited; the three sorts in between read a local scratch spool with
synchronous primitives on both runtimes, which is what keeps them ordinary lazy
seqs.

**No speedup figure is quoted here.** The earlier one was withdrawn as unsound
and has not been re-measured end to end.

An **aborted** index build is destructive under `:crypto-hash? false`: flushed
index nodes may reuse freelist addresses, so a build that fails midway has
already overwritten them. Restore into a database you are willing to recreate —
which, for a restore, is the normal case.

## Migrating a live database

Export/import moves a database that is standing still. A production migration is
the other case: the source keeps taking writes, so the dump is stale before it
finishes, and the delta grows for as long as the migration runs.

The recipe below reduces downtime to the final catch-up window. Everything it
uses already exists; nothing here is a separate feature.

> **Catching up without a listener.** The recipe below holds a `d/listen!` open
> on the source for the whole migration, which means the source machine buffers
> the backlog. If that is not acceptable —  a large delta, or a production box
> you would rather not add memory pressure to — `datahike.experimental.diff`
> can compute the same catch-up window *after the fact* from two database
> values, at a cost proportional to the delta rather than the database:
>
> ```clojure
> (require '[datahike.experimental.diff :as xd])
> (xd/tx-range db-before db-after)  ;=> [{:t 536870915 :data [...]} ...]
> ```
>
> It needs `:keep-history? true`, and it needs the older version's index nodes
> to still be in the store — `d/gc-storage` reclaims exactly those, so do not
> collect past the point you intend to catch up from. *Experimental*; see the
> namespace docstring.

```clojure
(require '[datahike.api :as d] '[datahike.migrate :as m])

;; 1. LISTENER FIRST — before the snapshot, deliberately
(def backlog (atom []))
(d/listen conn ::migration (fn [report] (swap! backlog conj report)))

;; 2. then the snapshot: a plain db VALUE, not the connection
(def snapshot @conn)
(def watermark (:max-tx snapshot))

;; 3. export the snapshot while the source keeps taking writes
(m/export-db snapshot "/backups/cutover" {:history? true})

;; 4. restore, PRESERVING entity ids
(m/import-db new-conn "/backups/cutover" {:build-indexes? true})

;; 5. catch up: everything newer than the watermark
(defn catch-up! []
  (let [[pending _] (reset-vals! backlog [])]
    (doseq [r pending
            :when (> (long (:max-tx (:db-after r))) (long watermark))
            :let [ops (->> (:tx-data r)
                           (remove (fn [d] (= (:e d) (:tx d))))   ; skip tx entities
                           (mapv (fn [d] [(if (:added d) :db/add :db/retract)
                                          (:e d) (:a d) (:v d)])))]
            :when (seq ops)]
      (d/transact new-conn ops))))

(catch-up!)          ; repeat while the backlog is still large
;; ... stop writes ...
(catch-up!)          ; final, short window
(d/unlisten conn ::migration)
```

### Why the listener goes first

**Registration does not need to be atomic with the snapshot**, which is what
makes this simple. Register first and a transaction landing in the gap appears
in *both* the snapshot and the backlog; `:max-tx` is an exact watermark, so the
replay filter drops it. Register *after* the snapshot and such a transaction
appears in neither — it is lost.

So the ordering is load-bearing in one direction only, and the cost of getting
it right is remembering to filter.

### Why `:build-indexes?`

It preserves entity ids. The backlog's datoms carry the *source's* eids, so they
are only replayable if the restored database uses the same ones — and the
default import path allocates fresh ids and does not hand back the mapping (it
is O(entities), so the report carries only its size). `:build-indexes?` defaults
to `:eids :preserve` for an empty target, which is exactly what this needs.

### What is preserved, and what is not

Measured on a source taking writes throughout — five transactions racing the
snapshot, eleven more during the migration:

| | |
|---|---|
| `[e a v]` including **entity ids** | identical |
| history, excluding tx entities | identical |
| `as-of` on the target | works |
| transaction granularity | preserved **if** you replay one target transaction per source transaction |
| `:db/txInstant` of replayed transactions | **differs** — they are genuinely new transactions with their own timestamps |

Batching the replay collapses transaction structure: batching 200 datoms at a
time turned 18 source transactions into 3 in the target. Content and ids were
still identical — but `history` and `as-of` on the delta then see coarser
transactions than the source had. Replay per source transaction if that matters,
and pass explicit `:tx-meta` if wall-clock provenance does.

### Two constraints

**Do not write to the target from inside the callback.** `listen`'s contract is
explicit: inside the callback use only async operations — a synchronous writer
call deadlocks. Append to a queue, as above, and drain it elsewhere.

**The backlog is memory.** It holds every transaction since the snapshot, so it
grows with migration time and write rate. Draining into a durable queue rather
than an atom is the obvious change for a long migration; `reset-vals!` above is
what keeps a drained batch from being replayed twice.

### When to use this instead of store sync

konserve-sync replicates the **store**: same ids, same structure, continuously.
Prefer it whenever the target should be a copy.

This recipe reconstructs a database from its datoms, which is slower but can
**transform on the way** — a different config, a different index, or a per-tenant
split via `export-transformed` (below). Use it when the target is meant to differ
from the source, not when it is meant to match.

## The commit-graph dump (for Datahike 0.9)

**Experimental. JVM only.** `export-graph-dump` writes *every retained commit*
of a store — all branches, merges, pinned commits — so that Datahike 0.9 can
import the history with its shape. `export-db` writes one database value;
this writes the graph. There is no graph import in 0.8: the dump is the
boundary between the 0.8 and 0.9 storage formats (0.9 refuses to open a 0.8
store and names this step), and 0.8's `import-db` refuses a graph dump by
name.

```clojure
(require '[datahike.migrate :as m])

(m/export-graph-dump conn "/backups/graph")          ; takes the CONNECTION
(m/verify-graph-dump conn "/backups/graph" {:verify-every 100})
;; => {:ok? true :source-comparison :complete :entries 20014 :compared 20014
;;     :checked 202 :unavailable 0 :config nil
;;     :heads {:missing [] :differs []} :pins {:missing [] :differs []} ...}
```

### What the dump holds

A directory: `manifest.edn` (format version 3, `:datahike.migrate/dump-kind
:graph-dump`) and `entries-NNNNNN.cbor.gz` chunk files, each bound in the
manifest by the SHA-256 of its raw bytes and its item count. The manifest
holds the store's config, the branch heads, whether pins were exported
(`:pins?`) and which, the root commits, the counts and the report; nothing per
commit.

The chunks are a stream of **entries, parents before children**. Each entry
is a header item, data items, and an end item:

| item | fields |
|---|---|
| `:commit` | `:id` (source commit id), `:base` (difference base), `:base-rule`, `:parents` (the other parents), `:branch` (the branch the record names), `:max-tx`, `:max-eid`, `:meta` (the commit's metadata), `:children` (how many exported commits name it as a parent), `:full?`, and, when the schema differs from the base's, `:schema` (the complete stored schema map) and `:ident-ref-map` (under `:attribute-refs?`) |
| `:datoms` | `:index` (`:eavt` or `:temporal-eavt`), `:op` (`:add` or `:remove`), `:datoms`: up to `:part-size` stored five-tuples `[e a v tx added]`, the attribute as stored (an id under `:attribute-refs?`) |
| `:secondary-only` | `:values`: up to `:secondary-part-size` `[hash value]` pairs (or about 4 MB), the values of the `:db.secondary/only` datoms the entry adds to the current EAVT, read from the commit's own secondary generation |
| `:secondary-only-lost` | `:items`: `[e a hash reason]` (the attribute as stored) for each such value that could not be recovered (`:not-held`, `:not-addressable`, `:hash-mismatch`, `:unreadable`), and, for a full state with history, each historical value the secondary no longer holds (`:superseded`) |
| `:end` | `:counts` (datoms per index and op), and `:digest`, the state digest: the additive digests of the current and the temporal EAVT, the schema hash, `max-tx`, `max-eid` |

A commit without an exported parent (the first commit, a commit whose parents
are gone, every head of a `:commit-graph? false` store) carries its full
state instead of a difference. Removals are meant to be read under the
base's schema, additions under the commit's.

Nothing is inferred from transactions. Each difference is read from the two
commits' stored trees (`psset/diff`, which reads only the nodes that differ),
so purges, noHistory overwrites, cardinality changes, `force-branch!`
replacements and explicit transaction ids need no special case. The entry is
an aggregate difference, not a list of transactions.

**The difference base** is chosen by a fixed rule, recorded in the entry:
1. the one parent whose record names the same branch as the commit's own
   record;
2. otherwise the parent with the smallest difference (datoms added and removed
   in both indexes), among the parents on that branch if there are several,
   else among all;
3. ties by commit id order.

Rule 2 scores the candidates with the sizes of their fast (`psset/diff`)
differences. Only when the winner's difference fails its digest are the
candidates scored again with canonical differences. A fast difference that
overstates a losing candidate's size is not noticed: the entry is still
exact, but its base may not be the parent with the smallest difference.

The branch a record names is a hint, not a proof of lineage: `branch!` writes
no commit record, so the first commit on a new branch has a parent whose
record names the branch it was forked from, and after a branch is deleted and
recreated an unrelated older commit can name it too. Rule 1 therefore does
not always pick the previous head of the branch. It does not have to: any
exported parent gives an exact difference, and the base only decides whose id
map the 0.9 importer continues and how large the entry is.

**What is exported.** Every commit reachable from the branch heads and from
the durable pins and refs (`datahike.gc-roots`) that name a commit (`:pins?
false` leaves the latter out). A keyword parent (`force-branch!` stores what
it is given), a missing parent and a parent of a `:commit-graph? false` store
are cut; the manifest counts them under `:report :cut-edge-count` and lists
the first 1 000 under `:report :cut-edges`. A cycle fails the export. Several
branch names on one commit give one entry.

### Checks

* **Two digests per commit, before the entry is written.** The running digest
  (the base's, plus what was added, minus what was removed) is compared with a
  digest computed from the commit's own trees: per node, memoized by node
  address in a bounded LRU, so the cost follows the nodes the commit wrote.
  This catches a missed addition whose missed removal a later commit would
  cancel, which a check at the heads alone cannot see.
* **Canonical retry.** When a `psset/diff` difference does not match, or
  throws, the commit is retried with the canonical scan (counted under
  `:report :canonical-retries`); when rule 2 chose its base, the choice is
  made again with canonical differences, so the recorded base is the one the
  rule names. When the canonical difference does not match either, the export
  fails. `:on-canonical-retry :fail` makes any retry fail the export, to find
  out whether one is ever needed.
* **Every node is in the store** (`:check-node-existence?`, default true).
  Each node the digest has not seen before is checked with `konserve/exists?`
  against the store, because the storage's own node cache can still serve a
  node a collection has deleted. A root that a record embeds
  (`:fuse-index-roots?`) has no key of its own and is not checked; its stored
  descendants are. The check asks konserve, so for a tiered store it can be
  answered by the frontend: there it proves the frontend holds the node, not
  the durable backend. It costs one existence call per node not seen before;
  on a local file store that is a file-system lookup, on a remote store a
  round trip each, about 17 minutes for a million new nodes at 1 ms (the
  20 014-commit database below has about 150 000).
* **A full scan at every head and pin**, and at every Nth commit with
  `:verify-every`.
* **One setting for the whole store.** Every commit record's history,
  attribute-refs and index settings must match the connection's (a record with
  temporal trees under a no-history connection would lose them); otherwise the
  export fails with `:export/graph-mixed-config`, naming the commit.
* **Secondary-only values** are read per attribute, from the secondary that
  serves it, and checked against the hash the datom holds. When the secondary
  of an attribute is not available in a commit, the export fails
  (`:export/graph-secondary-unavailable`); with `:on-unreadable-secondary
  :report` that attribute's values are recorded as lost (`:unreadable`) and
  every other attribute's are still exported.

### Verifying a dump

`verify-graph-dump` is there to catch exporter errors and accidental
corruption. With a source it checks the dump against the source's own records
and trees, which the exporter's difference path never touches. It is not a
signature: without a source, someone who rewrites the dump and its checksums
consistently is not detected.

It streams the dump once and checks
- each chunk's hash and count, the manifest's counts, and the entry grammar:
  known ops and indexes, well-formed five-tuples, entry counts, no duplicate
  entries or parents, a full state has no base, no tuple both added to and
  removed from one index in one entry, and the manifest's `:roots` are exactly
  the full entries;
- every entry folded onto its base's digest (a digest is kept only for commits
  whose children are still to come) against the digest it states, the schema
  hash covering the schema and the ident-ref-map;
- every `:db.secondary/only` value against its hash; every value the entry's
  datoms require is there or reported lost, each loss names a datom of the
  entry by entity, attribute and hash (a `:superseded` loss a historical one),
  and the losses add up to the manifest's count;
- the cut edges: each entry's metadata names its parents, so the edges the
  export cut follow from the entries, and they must add up to the manifest's
  count and contain its sample.

With a source (a connection, a database or a konserve store) it also
- takes the settings that decide how the dump is read (history, commit graph,
  attribute refs, index) from the source's own records; a dump that declares
  others is reported under `:config`;
- reads the source's branch registry and reports source heads the dump lacks
  and dump heads whose commit differs (`:heads`); and, when pins were exported
  (the manifest's `:pins?`), reads the source's live roots and reports pins the
  dump lacks or whose kind or commit differs (`:pins`);
- compares every entry's identity, parents, recorded branch, metadata,
  counters and schema with the source record, and checks that record's
  settings (history and temporal trees, commit graph, attribute refs, index)
  against the store's. A source parent the dump lacks
  must be absent from the source: a key that holds something else is a
  finding, not a cut;
- opens every Nth source commit (`:verify-every`, default 1000), and every
  head, pin and root, and compares a full scan of its current and temporal
  EAVT with the entry.

`:source-comparison` is `:complete` when every entry was compared,
`:incomplete` when some source record was unavailable, and `:none` without a
source (then the manifest's own settings are all there is). With a source,
`:ok?` is false for different settings, for an incomplete comparison unless
`:allow-unavailable? true`, for a head that differs (including one that moved
after the export) unless `:allow-head-changes? true`, for a pin that differs
unless `:allow-pin-changes? true`, and whenever no entry could be compared.

The verifier holds the digests of the open commits, the ids of the entries
seen, and, for one entry at a time, the set of its `:db.secondary/only`
datoms and values (for a full state with history also its historical ones)
and the tuples of its difference.

### Consistency while it runs

The export holds a renewed durable `:ref` root on every captured head and pin
before it reads anything; when a root cannot be registered or its renewal
cannot start, the export fails (and a registered root is released).

Publication runs in a fixed order: the last chunk is finished; the manifest is
built, printed without printer limits, read back and written to a temp file;
every renewal is stopped and joined (a renewal that does not end within five
seconds fails the publication, and its root is left to expire by its lease
rather than released under it); every root must still be registered, not
expired, and renewed within its lease; the heads and the cutoff collections
are checked again; and only then is the manifest renamed into place. The roots
are released at the end.

It fails, and writes no manifest, when a branch head moves or a branch appears
or disappears, when a commit record or index node it needs is missing, when a
root is lost, or when a collection with a cutoff (`gc-storage!` with
`remove-before`) is running in this process when it starts or has started in
this process by its last check. That last successful check before the rename
is the boundary of the snapshot: a collection that registers, or a head that
moves, after it is not seen, and cannot change the chunks, which are finished
by then.

**Collections in other processes are not seen.** The cutoff tracking is a
counter in this JVM. A collection with a cutoff in another process can delete
a parent the walk has not reached yet; the export then records it as a cut
edge, exactly like a parent collected before the export, and still succeeds.
It fails only when such a collection deletes something the export has
already decided to read. Run no collection with a cutoff, in any process,
while exporting.

### Limits

* Persistent-sorted-set indexes only (the default). Other indexes are refused;
  export each branch with `export-db`.
* AEVT and AVET are not written; the importer rebuilds them, and secondary
  indexes.
* A commit unrelated to its parent (a `force-branch!` of foreign content)
  costs its full size: its trees share no node, so both are walked.
* `psset/diff` is used only when both records name the same
  persistent-sorted-set version (`:persistent.set/version` in their
  metadata). Otherwise, and when either record has no version marker, the
  difference is a scan of both sides, holding one side in memory: a store
  written before the marker existed exports at the cost of two full scans per
  commit.
* A `:db.secondary/only` value that was superseded before any exported commit
  held it (inside one commit, or before the first exported commit) has only
  its hash left; it is reported, not exported. So is a value the secondary
  index cannot return or returns with a different hash. Any other failure to
  read one fails the export.
* **`:db.type/store-ref` objects are not carried.** Such a datom holds the
  content id of an object stored elsewhere (often under that id in the same
  konserve store); the dump carries the id, not the object. By default
  (`:store-refs :fail`) the export refuses a store when the schema of any
  exported commit, not only the head's, has a store-ref attribute
  (`:export/graph-store-ref-unsupported`, naming the attribute and a commit).
  With `:store-refs :external` it exports, and the manifest declares
  `:store-refs {:policy :external :attributes [..]}`, the store-ref attributes
  of every exported schema. It does not count or list the objects; they must be
  moved separately: `datahike.gc/reachable-store-refs` lists the ones still
  referenced, across branches and retained history, and `export-db` carries
  the in-store ones of one branch in its `store-refs/` directory. The verifier
  checks the declaration against the entries and returns it as `:store-refs`.
* The dump copies what the store retains, including data a purge removed only
  from later commits. To have it gone, collect with a cutoff *before*
  exporting, as in [Erasing before you export](#erasing-before-you-export).

### Cost and memory

Memory is bounded by **the largest single commit's difference** —
`psset/diff` returns it realised, and a merge whose base is chosen by size
holds the best candidate's difference and the one being computed — plus the
frontier of open commits (one digest per commit whose children are still to
come), the node digest cache (`:node-cache-size`, default 200 000 entries)
and the compact commit index (ids and parents in primitive arrays). A commit
that rewrote millions of datoms holds them all; a full state is streamed.
Secondary-only values are read and written one batch at a time, and the
report keeps counts and at most 1 000 examples of each kind.

Measured on one machine (JVM, `:file` store, 2026-12-15), a database of
200 023 current and 220 008 temporal datoms (60 000 entities bulk-loaded,
then 20 000 one-datom commits; 20 014 commits in all):

| | |
|---|---|
| export | 101.3 s, about 5 ms per commit |
| one full scan of the current and temporal EAVT (warm) | 0.38 s, so the export costs about 265 scans |
| dump | 4.5 MB gzip (35 MB raw), 100 076 items |
| `verify-graph-dump`, default sampling (every record compared, 22 source scans) | 20.8 s |
| commit index | 33 B per commit while emitting; 75 B per commit at its peak during the walk (arrays at doubling capacity) |
| heap | 102 MB before, 159 MB at the highest sample during the export, most of it the node digest cache at 150 000 entries |

Most of the time goes to the per-node digest: a commit that changes one
datom rewrites a leaf, and every datom of a new leaf is hashed again.

On a 20 000-commit linear history the heap after collection measured
145.2 MB at commit 2 000 and 147.0 MB at commit 19 000, with one open commit
throughout. The test that checks this shape
(`datahike.test.migrate-graph-dump-test`, `^:slow`, run with
`bb test migrate-slow`) uses 3 000 commits, a store of about 45 MB.

A `:memory` store never stores its index nodes, so they have no addresses and
`psset/diff` cannot prune: every difference walks both trees. The graph dump
is meant for durable stores.

## Data protection (PII / right-to-erasure)

**A `:history? true` export resurrects retracted data.** Retraction is not erasure
in an immutable database, so every value ever asserted — including "deleted"
personal data — is written into the dump. If a dump may leave your trust boundary,
export with `:history? false`. The manifest records `:history?` so a receiving
system can tell which kind it holds.

### Erasing before you export

Datahike **does** have excision primitives, and they remove data from the
temporal index rather than merely retracting it:

| operation | removes |
|---|---|
| `[:db/purge e a v]` | one datom, current and historical |
| `[:db.purge/entity e]` | every datom of an entity, across history |
| `[:db.purge/attribute e a]` | every value an entity ever held for one attribute |
| `[:db.history.purge/before t]` | all history older than `t` |

Measured on a `:keep-history? true` database: an entity whose email was
asserted, changed, then purged with `[:db.purge/entity e]` leaves **no** value
of that attribute in `d/history`, and **none** in a subsequent
`{:history? true}` export.

So the sequence for a right-to-erasure request is purge first, export second —
in that order, because a dump taken before the purge still holds the data and is
not retroactively cleaned. See [Time variance](./time_variance.md) for the
purge operations in full.

Two limits worth keeping in view. Purging rewrites the index but does **not** by
itself reclaim the old index nodes from the store — that is what
[GC](./gc.md) is for, and an un-collected store can still hold the superseded
nodes. And a dump already written elsewhere is beyond datahike's reach entirely.

## Integrity & signing

Each chunk carries a SHA-256 in the manifest, and both are recomputed on read —
but *when* differs by medium, and it matters if you are restoring a backup.

* **`verify`** reads and rehashes the whole dump, on either medium. This is the
  pre-flight check: run it before a restore you care about.
* **`import-db` from a directory** rehashes every chunk before it writes
  anything, so a corrupt dump is refused with the target untouched.
* **`import-db` from a konserve store** verifies each chunk as it is consumed,
  because a pre-pass would mean reading the entire dump twice over the network.
  A corruption found late therefore leaves a partially populated target and any
  restored blobs behind it. Import requires an empty target, so the remedy is to
  delete it and start again — or to run `verify` first. Exports are deterministic (identical source db ⇒
byte-identical chunks), so a dump can be signed by external tooling (GPG, cosign,
KMS). The manifest's semantic digest is for order-independent content comparison,
not tamper-evidence.


## Beyond dumps: `import-source` and `export-to-sink`

A dump is a convenience, not the interface. Underneath, export and import both
speak a stream of **records** — `[e a v t op]`, the same tuples a dump holds —
and both ends of that stream are public.

    (require '[datahike.migrate :as m])

    ;; anything -> datahike
    (m/import-source conn {:chunks [descriptor …]
                           :read   (fn [descriptor opts] …)}
                     {:source-meta {:history? true :expected-count n}})

    ;; datahike -> anything
    (m/export-to-sink @conn {:open  (fn [opts] ctx)
                             :write (fn [ctx records] ctx')
                             :close (fn [ctx] result)}
                      {:history? true :chunk-size 1000})

Use these when the other side is a live system rather than a file: a Datomic
database, a CSV reader, a triple stream, a socket. They compose directly — out
through a sink and back in through a source reproduces a database with no dump
anywhere in between.

### What a source owes

1. **Records are `[e a v t op]`** — `a` a keyword ident, `v` a real value (`nil`
   is not storable), `t` the source's transaction id, `op` a boolean.
2. **Order is `(t, kind, e, a, op)`.** Inside a transaction, `kind` is: its
   `:db/txInstant`, then data retractions, then schema datoms, then data
   assertions. Records are applied one at a time, so this gives each one the
   schema it was written under. A data retraction sees the schema from before
   the transaction, a data assertion the schema after it.
3. **`t` must vary.** The batcher flushes when `t` changes; a source stamping
   every record with one `t` never flushes and buffers the whole stream.
4. **The source emits its own schema datoms.** The installed schema is derived
   from the stream.
5. **`:read` must be re-entrant** — verification and the index build read chunks
   more than once — and should return a realized, bounded collection.
6. **Descriptors are metadata, not records.** The importer holds the descriptor
   list for the whole run, so a descriptor should be a file name or a `t` range,
   never the records themselves. `records->chunk-src` is the exception, and a
   convenience only for a source small enough to hold in memory.

`:read` may park, which is what lets it do real IO. Under `{:sync? false}` — the
default on ClojureScript — it **must** return a channel.

### What a sink gets

`:open`, `:write` and `:close` are each awaited, so each may do IO. Chunks are
**transaction-aligned**: `:chunk-size` is a minimum that grows to the next change
of `t`, so a sink that transacts what it is handed never commits a fragment of a
transaction. (`export-db`'s own chunking does not do this and does not need to —
a dump chunk is a byte range whose reader reassembles the stream.)

`:close` runs on the failure path as well, and receives the latest context. A
`{:sort? false}` export is refused here, because without the sort a transaction
is split across many chunks and the alignment guarantee cannot hold.

## Laying out large replicas

**One database per tenant.** A store per tenant (with konserve-jdbc, one table
per store id — the table is the store identity boundary, so two stores must not
share one) keeps each database's id space, index depth and import time small.
Tenants import in parallel, and a failure in one stays confined to that tenant. A
query that spans tenants takes each database as its own input:

```clojure
;; people who appear in both tenants, joined on email
(d/q '[:find ?name
       :in $acme $globex
       :where [$acme ?a :person/email ?mail]
              [$globex ?g :person/email ?mail]
              [$acme ?a :person/name ?name]]
     @acme @globex)
```

**A tiered store is a mirror, not a cache.** A `:tiered` store fills its frontend
with every backend key when it connects, because datahike's engine is
synchronous and must never fall through to an asynchronous backend. Size the
frontend (a Redis in front of S3, say) for the **whole** store, with eviction
off. An evicted key is a hole, not a slow read.

**Peers that read the store directly, and GC.** Online GC deletes, or recycles,
index nodes once they are older than `:grace-period-ms`. A peer that reads a
snapshot from the store for longer than that loses nodes under it. With
`:crypto-hash? false` it is worse than a missing node: online GC puts freed
addresses on a freelist, so a later write can **reuse an address with different
content**, and a slow reader can then read the wrong node rather than fail. For
peers that read the store directly:

- prefer `:crypto-hash? true`, where addresses are content hashes and are never
  reused, so a deleted node is a loud miss, not a silent wrong answer; or
- keep online GC off and run `d/gc-storage` periodically with `:min-age-ms`
  above your longest read; or
- have each long reader hold a durable `:pin` root on its snapshot
  (`datahike.gc-roots`). Online GC pauses while any root is live, and offline GC
  spares what a root names.

Keep-history stores also accumulate one commit record per commit until a
`gc-storage` run with a `remove-before` cutoff removes them. Schedule one.

## PostgreSQL

Moving between Datahike and PostgreSQL goes through
[pg-datahike](https://github.com/replikativ/pg-datahike), which speaks the
PostgreSQL wire protocol from inside a Datahike process. For an ongoing
read-only copy of a PostgreSQL 18 publication, run
[Datahike Server in mirror mode](./http-routes.md#follow-a-postgresql-18-primary-beta).
For a one-time SQL transfer, use `pg_dump`:

- **PostgreSQL → Datahike.** `pg_dump` output replays straight in through `psql`
  or any PG client, including `COPY … FROM stdin` in text and CSV form. Its
  `{:compat :pg-dump}` preset accepts the rest of `pg_dump`'s output — ownership,
  tablespaces, encodings — with a NOTICE instead of an error, so a dump loads
  without hand-editing.
- **Datahike → PostgreSQL.** `datahike.pg.dump/dump` walks a Datahike database
  and emits `pg_dump`-shaped SQL that real PostgreSQL restores.

Because tables and Datahike schemas are the same datoms, a database that arrived
over SQL is queryable with `d/q`, and history/`as-of` apply to it like any other
Datahike data.

> **Beta.** pg-datahike is not a full PostgreSQL dialect, and its API may still
> change — see its README for the compatibility matrix and the fixtures it is
> tested against (Chinook and Pagila `pg_dump` files load end to end). Reports of
> what fails on your schema are welcome.
