# Migrating between Datomic and datahike

`datahike.migrate.datomic` moves a database **in either direction** between
Datomic Pro and datahike, over the same record seam dumps use (see
[Migration](./migration.md)).

**Experimental**, and deliberately at arm's length: it lives on its own source
path, takes no dependency datahike itself carries, and is reachable only if you
put the Datomic peer jar on your classpath. It may well move out of datahike
into a library of its own — nothing in datahike depends on it, which is what
would make that move cheap. Treat the API as likely to change.

```clojure
(require '[datahike.migrate.datomic :as dtm])

(dtm/import-from-datomic! dh-conn datomic-conn)   ; Datomic  -> datahike
(dtm/export-to-datomic!   @dh-conn datomic-conn)  ; datahike -> Datomic
```

## Getting the namespace

datahike takes **no Datomic dependency**. The namespace requires `datomic.api`,
so it loads only when you put the peer jar on your own classpath:

```clojure
{:deps {org.replikativ/datahike {:mvn/version "…"}
        com.datomic/peer        {:mvn/version "1.0.7622"}}}
```

Nothing else in datahike requires it, so if you never add the dependency you
never pay for it.

## Scope: Pro, via the peer API

The peer API (`datomic.api`) is **Pro only**. Datomic Cloud and Datomic Local
speak the *client* API (`datomic.client.api`), which has no `d/log` — and the
transaction log is what the source reads to reproduce history. Supporting them
means a different namespace and a different strategy for history, not a
different `require`.

`datomic:mem://` works, which is what the test suite uses: no licence key, no
transactor, no container.

## What survives, and what cannot

**Values, history and transaction times survive. Entity and transaction ids do
not.** That is not a shortcut; it is arithmetic.

| | Datomic | datahike |
|---|---|---|
| user entity id | ~1.76e13 | `emax` = 2 147 483 647 |
| transaction entity id | ~1.3e13 | `txmax` = 2 147 483 647 |

Datomic's ids are four orders of magnitude above what datahike can represent, so
`{:eids :preserve}` is **refused** rather than silently downgraded — datahike
does not range-check an incoming eid, it simply reallocates, so passing them
through would look like it had worked. `:eids` still accepts a map or a function
if you know how the two id spaces should relate.

In the other direction Datomic refuses explicit entity ids outright
(`:db.error/invalid-entity-id`), so a datahike → Datomic export always
reallocates too.

datahike also assigns its own `t`: a stream is renumbered sequentially in source
order. What is preserved is the transaction **order** and every
`:db/txInstant`, which is what history actually depends on.

## Provenance: which transaction was which

Because the ids do not survive, the correspondence is recorded as data. Each
imported transaction carries two datoms **on the transaction entity**:

| attribute | value |
|---|---|
| `:datomic/t` | the source `t` (e.g. `1004`) |
| `:datomic/tx-eid` | the source transaction entity id |

So the question is a query rather than arithmetic:

```clojure
(d/q '[:find ?tx :in $ ?t :where [?tx :datomic/t ?t]] @conn 1004)
;=> #{[536870917]}
```

Pass `{:provenance? false}` to leave them out.

## Round trips

Both directions are covered by tests that compare against the original rather
than merely checking the result is non-empty.

**Datomic → datahike → Datomic** is datom-for-datom identical to the source,
with exactly one difference: one extra transaction, and its timestamp — however
many schema transactions the source had.

Datomic will not let an attribute be **used** — appear as the attribute of a
datom — in the same transaction that **installs** it. datahike will, and the
import relies on that: it emits the schema for `:datomic/t` and
`:datomic/tx-eid` with the log's *first* transaction and stamps that same
transaction with them. So it is the **provenance** that forces the split, not
anything the Datomic source did — a Datomic source could not have produced such
a transaction, since Datomic would have refused it. `{:provenance? false}`
removes the cause and the extra transaction with it.

The schema half is stamped one millisecond before the source instant, so the two
still ascend; its content and ordering are exact, its installation time is
approximate.

Every other schema transaction comes back whole. The sink splits on a transaction
that installs an attribute *and uses it*, not on the mere presence of schema — an
earlier version split on presence, which cost one wasted transaction per schema
transaction (measured: four came back as six).

**datahike → Datomic → datahike** preserves current values and history.

## Limits worth knowing before you start

**Export into a *fresh* Datomic database.** `:db/txInstant` must be monotonic and
at or after the database basis. A fresh database's basis instant is
`1970-01-01`, so real historical times replay from the first transaction onward.
Appending into a populated database whose basis is newer than your oldest record
cannot work, and Datomic says so with `:db.error/past-tx-instant`.

**Re-asserting a `:db.unique/identity` value upserts.** Exporting into a
non-empty Datomic database merges onto existing entities rather than
duplicating, which may or may not be what you want.

**datahike-only schema is stripped.** Datomic answers `:db/maxLength`,
`:db.valid/from`, `:db.valid/to`, `:db.secondary/*` and datahike's extra value
types with `:db.error/not-an-entity`, which would fail the transaction.
`{:strip-datahike-schema? false}` keeps them and lets Datomic refuse. Unknown
*application* attributes are fine either way.

**Datomic-only vocabulary is dropped**, with a warning: transaction functions
(`:db/fn`, `:db.fn/cas`), `:db/fulltext`, `:db/lang`, and the excision
vocabulary have no datahike equivalent. `:db.type/uri` values arrive as their
string form, losing the type ([#135](https://github.com/replikativ/datahike/issues/135)).

**Excised data cannot be recovered** by any reader — it is absent from the log
by definition.

## Importing into a database that already has data

`{:merge? true}` lifts the empty-target refusal. It is **append-only**:
`transact-entities-directly` does not resolve `:db.unique/identity`, so
importing the same Datomic database twice adds the entities twice rather than
upserting onto the existing ones.

## Building the database directly (`:build-indexes? true`)

For a large database, replaying the log one transaction at a time is the slow
path. `{:build-indexes? true}` instead sorts the records and builds the index
trees from sorted input, writing each node once:

```clojure
(dtm/import-from-datomic! dh-conn dtm-conn {:build-indexes? true})
```

The spool and the sorted files go to `java.io.tmpdir`; for a large database
that is tens of gigabytes, so point `-Djava.io.tmpdir` at a disk with room.

That path needs final entity ids before it sorts. `import-from-datomic!`
supplies them by default with `dtm/partition-mapping`, a computed mapping that
holds no per-entity map entry:

- Datomic ids are `(partition << 42) | n`, and `n` comes from one counter
  shared by transactions and every partition. A partition's ids are therefore
  spread over everything minted while it was in use, and a layout of one
  `[min max]` range per partition can need many times the ids it has entities
  (three partitions written alternately need about three times).
- So the mapping is by **rank**: the k-th distinct id of a partition becomes
  its region's start + k. The target id space is exactly the number of distinct
  source ids. The ids are every entity in the history EAVT index and every id a
  ref names in the history VAET index, so a ref to an id with no datoms of its
  own (never minted, excised, or in a partition holding nothing else) is
  covered too.
- Building it reads both history indexes once, partition by partition. They
  arrive sorted, so nothing is sorted or spilled.
- Each partition keeps the smallest of three encodings of its id set: a plain
  range (contiguous ids, no memory), a rank bitmap (span/8 bytes plus 6 %), or
  a block table of varint gaps (about 1.2 bytes per id when gaps are below
  128). `(dtm/mapping-bytes pm)` reports the total. Measured on a synthetic
  layout shaped like a 110 M-entity database (~155 M counter values, ~45 M of
  them transactions, 39 partitions): 140 MB (1.27 bytes per id) with all 39
  partitions fully interleaved, 60 MB when one partition holds 80 % of the
  entities. A `[min max]` layout of the same ids would have needed 6.0 billion
  target ids, eleven times what fits below `tx0`. A per-entity `:allocate`
  map would be several gigabytes.
- An id it was not built from throws. It is never passed through.
- The layout must end below `tx0` = 536 870 912, where datahike's transaction
  ids begin. Because the packing is exact, this is a limit on the number of
  distinct source ids, and a database over it is refused when the mapping is
  built.

The import reads the source at one basis-t. The mapping, the record count and
the log replay all use it, so a Datomic database that keeps taking writes is
imported as of the start of the call. `{:basis-t t}` imports as of an earlier
`t`.

A mapping can be built yourself and passed in, e.g. to run the same ids
through both paths, or to merge into a populated target from a `:base` above
its ids:

```clojure
(def pm (dtm/partition-mapping dtm-conn {:base (inc (:max-eid @dh-conn))}))
(dtm/import-from-datomic! dh-conn dtm-conn {:eids pm :merge? true})  ; streaming
(spit "mapping.edn" (pr-str (dtm/mapping-params pm)))
(dtm/params->mapping (clojure.edn/read-string (slurp "mapping.edn")) dtm-conn)
```

`mapping-params` is EDN: the layout, each partition's encoding, bounds, count
and a digest, and the basis-t it was built at. The id sets themselves are not
in it, so `params->mapping` re-reads them from the Datomic database at that
basis-t and refuses if they do not match. Before anything is scanned or
written, `import-from-datomic!` refuses a mapping whose basis-t is not the
import's (`:datomic/partition-mapping-stale`; pass `{:basis-t t}` to import as
of the mapping), whose per-partition bounds do not cover the source's, or
whose `:base` overlaps the target's ids.

What a saved mapping does **not** give you: an incremental import. `source`
replays the whole log every time, and a mapping only knows the ids that existed
at its basis-t. An import on this path can be made resumable, see
[Resuming](#resuming).

On this path transaction ids are `tx0 + t`, the source's own `t` offset into
datahike's range. On the streaming path, and on the bulk path with
`{:eids :allocate}`, they are sequential. `:datomic/t` records the
correspondence on all of them. The ident-keyed `:schema` the bulk path needs,
to tell a ref value from a number, is derived from the Datomic database
(`dtm/attribute-schema`); an explicit `{:schema nil}` is refused, since it
would turn ref remapping off. The derived schema carries tuple declarations
(`:db/tupleAttrs`, `:db/tupleTypes`) too.

An id in the transaction partition follows its transaction on both paths: a
ref to a transaction (an attribute pointing at a tx entity) names it, and a
fact written later about a past transaction (`[:db/add old-tx :tx/note "x"]`)
lands on it, and so does a tuple's ref slot that names a transaction. They
used to name a phantom entity, and the bulk path aborted on the second and the
third.

Ref **elements** inside tuples (a ref component of a composite
`:db/tupleAttrs`, a `:db.type/ref` slot of `:db/tupleTypes`) are remapped by
datahike's importer on both paths: the streaming path reads the tuple
declarations from the target's schema, the bulk path from the derived
`:schema` above.

A Datomic database whose entity counter has passed 536 870 912 (`tx0`) is
refused on this path (`:datomic/partition-0-reaches-tx0`): its partition-0 ids
from there on look like datahike transaction ids.

## Resuming

`{:resume? true}` makes the import resumable: a crash, or a storage restart,
costs the batch in flight rather than the whole run. Run again with the same
Datomic database (the same restored backup) and the same options. A resumable
import keeps Datomic's own `t`, offset into datahike's transaction range
(`tx0 + t`), as `:build-indexes?` does.

It needs a mapping that names **every** id: a computed one (an `ILookup` or a
function) that packs Datomic's partitions below `tx0` (536 870 912), with a
`:resume-key`. The default `:allocate` cannot be resumed, and **`:offset` is
refused for a Datomic source**: it shifts ids that are already ~1.76e13, which
puts every entity above `tx0`. See
[Resuming an interrupted import](migration.md#resuming-an-interrupted-import).

On the bulk path, `{:build-indexes? true :resume? true :scratch-dir dir}`
resumes from per-tree checkpoints instead (see
[Resuming an index build](migration.md#resuming-an-index-build-build-indexes-true-resume-true)).
The default `partition-mapping` is a computed mapping, so it needs a
`:resume-key` too; change the key whenever you pass a different mapping.

A resumed run is checked against the source the first run read: the log
range and Datomic's database id (which a backup and restore keep), so another
database with the same log bounds is refused. Excision rewrites history under
the same id, and is not detected. Each call reads the source at its own
basis-t (above). If the Datomic database takes
writes between the two runs, pass the same `{:basis-t t}` to both, or the resume
is refused as a different source (`:import/resume-mismatch`).

## Memory

Descriptors are `t` *windows*, not records, and `:read` fetches one window at a
time, so neither the descriptor list nor a read holds the log. Measured on 3000
transactions / 12 012 datoms under `-Xmx700m`: 60 descriptors, heap 61 → 63 MB
across the whole import, and 0 MB to build the source.

`:window` (default 100) sets transactions per chunk. A chunk is whole
transactions by construction, so transaction alignment is free.

## Verification

`import-from-datomic!` counts the source by default so the import can be
verified, which costs one extra pass over the log. `{:count? false}` skips it —
and then requires `{:verify? false}`, so an unverified import is always
something you asked for rather than something that quietly happened.

## Running the tests

```
bb test datomic
```

Needs the `:datomic` alias for the peer jar. The tests live on their own source
path (`test-datomic`) precisely because the namespace fails to *load* without
Datomic rather than skipping, so it must be unreachable from every other tier.
