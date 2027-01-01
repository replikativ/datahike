# Reducing write amplification

A datahike commit does not just write your new datoms. The indices are
persistent trees, so changing one datom gives new nodes along the path from the
touched leaf up to the root. On a local filesystem the extra objects are nearly
free. On a **request-priced object store** (S3, R2, Tigris, GCS) every object is
a separate network round-trip and a separate billed request, so the number of
objects per commit, the *write amplification*, is the dominant cost and the
dominant latency.

So a small commit usually writes no index node at all. Its record holds what
changed, and the nodes are written every 128 commits or so, see below. That
leaves two objects per commit: the commit record and the branch head. A store
that does not need the commit records can opt out of them
(`:commit-graph? false`). Then a small commit usually is a **single object
write**, the round-trip floor for a durable acknowledgement.

For 50,000 entities of four attributes with history in a file store, commits of
one datom wrote this much new data on average, after compression:

| `:diff-buf-size` | update of a value | new entity |
|---|---|---|
| 0 | 39 KB in 10.7 objects | 56 KB in 16.1 objects |
| 128 | 3.0 KB in 1.8 objects | 2.6 KB in 1.5 objects |

Each commit also overwrites the branch head, which has a copy of its record of
about 1.5 KB.

Updates cost more once the history is long and the changes hit many different
nodes: with the default and after 120,000 updates at random places, 10 KB in 4.3
objects, with 1 million datoms as with 4 million. A new entity took 3.0 KB.

## Checkpoints and changes

Every commit writes two records: the immutable commit record (keyed by the
commit id) and the mutable branch head. They name the roots of all indexes, and
these roots change with almost every commit. So most commits do not store them.
Their record holds how each root differs from the one in an earlier commit. Now
and then a commit is a **checkpoint**, which stores the roots as nodes and
starts over. The root of an index then still holds up to 2,048 changes for the
nodes below it (256 with `:crypto-hash?`); if there are more, the nodes with the most changes are written.

Which commit a record refers to depends on its number after the checkpoint: it is
that number without its lowest bit. So 7 refers to 6, 6 to 4, and 4 to the
checkpoint.

| commit | its record holds the changes of | records a reader applies |
|---|---|---|
| 1 | 1 | 1 |
| 2 | 1 and 2 | 2 |
| 3 | 3 | 2, 3 |
| 4 | 1 to 4 | 4 |
| 5 | 5 | 4, 5 |
| 6 | 5 and 6 | 4, 6 |
| 7 | 7 | 4, 6, 7 |
| 8 | 1 to 8 | 8 |

A reader needs at most 7 records, 3 to 4 on average, instead of up to 127. In
return a change is stored about three times. Every record lists all the records it needs.
So a reader fetches the record, then the checkpoint's roots together with the
listed records, and applies the changes. That takes two round trips for any
commit.

A commit is a checkpoint when

- 128 commits have passed since the last one,
- its record would hold more than about 256 KB of changes, before compression,
- it purges data, so that no later commit builds on a record with that data, or
- the process does not know the parent's roots, as after `force-branch!`.

After a purge the roots hold no changes: all of them are in their nodes, and
nothing refers to the nodes with the old values any more. The same happens at the
first checkpoint after a value was replaced or retracted that no history keeps:
with `:keep-history? false`, or of an attribute with `:db/noHistory`.

There is nothing to configure. What you may notice is that a commit needs the
records it lists, so [garbage collection](./gc.md) keeps these and their trees
even if they are older than its cutoff: at most 6 commits besides each one it
keeps.

## Diff buffering

```clojure
{:store {:backend :s3 ...}
 :index-config {:diff-buf-size 128}}   ;; the default; 0 = off
```

Instead of rewriting a small commit's entire root-to-leaf path, diff buffering
records the **content-only change** as a compact diff *inside* the nearest
ancestor node that has to be rewritten anyway, and re-points that child at its
existing durable node rather than writing a fresh one. The buffered diffs
accumulate there; when they are too many, or a structural change (a node split or
merge) occurs, that child is flushed to its own object as usual.

In a Datahike index only the root buffers changes. They go into the commit record
with the root's own change, so a stream of small commits writes **hardly any
nodes** until the next checkpoint. Reads transparently project the buffered diffs
back onto the durable nodes as they are loaded.

**Tradeoffs and behaviour**

- **Point lookups and counts are unaffected** — counts stay exact, and a point
  lookup projects only the nodes on its path.
- **On or off.** Any value but 0 has the same effect: how many changes a root
  holds is described [above](#checkpoints-and-changes).
- **Cold full-range scans do more work** — the first scan over a subtree has to
  project the buffered diffs, roughly doubling that scan's node work versus an
  unbuffered store. Warm scans are unaffected.
- **Create-time-fixed.** `:diff-buf-size` shapes the on-disk representation, so
  it is fixed when the database is created and adopted automatically from the
  store on reconnect. Passing a conflicting value on connect raises (override
  with `:allow-unsafe-config`).
- **Works with `:crypto-hash?`.** A node's address covers its buffered diffs, so
  the merkle audit (`datahike.audit/verify-chain`) detects a tampered buffered
  diff like any other content change.
- **Reader requirement.** The on-disk format needs persistent-sorted-set ≥
  0.4.126 (older readers refuse a diff-buffered store via the version guard);
  correct concurrent reads require ≥ 0.4.137, and the supported floor is ≥ 0.5.140,
  which carries the diff-buf and B-tree correctness pass.

## Commit-graph opt-out

```clojure
{:store {:backend :s3 ...}
 :keep-history? false
 :commit-graph? false}                 ;; default true
```

Every commit normally also writes an immutable **provenance record** keyed by its
commit id. That record is what `datahike.audit/verify-chain`, ancestry walks,
branching from a commit id, and `dh://…?commit=<id>` references read. A store that
needs none of those — a typical `:keep-history? false` tenant — can skip writing
it, so a commit writes only its branch head.

The commit id is still computed and stamped in the db metadata, so one-step
lineage, streaming-reader deduplication, and the writer's head tracking are
unchanged. **Time travel is unaffected** — `as-of`/`history` read the temporal
indices, not the commit graph. What you give up is the ability to audit, walk
ancestry, branch from a bare commit id, or resolve `?commit=` references on that
store.

**Behaviour**

- Store-fixed and adopted from the store on reconnect, like `:diff-buf-size`.
- Cannot be combined with `:crypto-hash? true` (an audit chain with no persisted
  chain is rejected at creation).
- Branching from a branch keyword still works; branching from a commit id fails
  with an explanatory error.

## Putting it together for object storage

For a single-writer tenant on an object store that does not need history or an
audit trail, the combination below makes a small commit approach the one-write
round-trip floor while keeping full query and time-independent semantics:

```clojure
{:store {:backend :s3 :bucket "tenant-42" :id tenant-id ...}
 :keep-history? false
 :commit-graph? false}
```

What remains is the branch-head write. Storage still grows with superseded nodes
over time; reclaim it with [garbage collection](./gc.md).

Try this against a representative workload and measure — see
[Benchmarking](./benchmarking.md) — rather than assuming; the win depends on
commit size, tree depth, and your provider's per-request cost and latency.
