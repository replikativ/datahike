# Incremental GC: retention contract

Status: draft v4, after three review rounds and a survey of the secondary-index
providers. This page fixes **what** the incremental collector guarantees and
**what** it requires from writers and providers. Each mechanism must name the
failing schedule it prevents.

## Starting point

The runtime collector (`datahike.gc/gc-storage!`) marks from the branch heads in
`:branches`, their commit ancestry back to `remove-before`, and durable roots
(`datahike.gc-roots`: pins, checkpoints, refs with leases). It sweeps unmarked
objects whose Konserve `:last-write` is older than `min(safe-point, now −
min-age-ms)` on the write clock. It skips the sweep while a retained head has a
building secondary index (#1267), and exempts `:branches` and the root registry.

Every pass marks and lists the whole store, and cannot be resumed. Review found
races in it that this design must not inherit (section 10).

## 1. The reference graph

Retention is reachability in a typed graph. Each edge type has a decoder:

| Edge | From → to | Decoder |
|---|---|---|
| tree | commit record → primary and temporal index roots, schema | commit record |
| child | index node → children, including diff-buffer anchors | node |
| store pointer | datom of a store-ref attribute → blob | schema and datom |
| commit pointer | datom of a commit-pointer attribute → commit (snapshot only, not its ancestry) | schema and datom |
| secondary | commit record → secondary generation → its pages in the same store | provider (section 6) |
| external | commit record → secondary generation in another store | provider; the owner of that store collects it (section 6) |

A **retained root** is:
1. the head of every branch in `:branches`;
2. a commit reachable from such a head through the commit graph, down to the
   round's retention cutoff;
3. a durable root (pin, checkpoint, ref) whose lease has not expired, plus the
   reap grace.

Everything reachable from a retained root is retained, **transitively through
pointers**: a commit pointed to by a retained commit is retained, whatever its
age.

## 2. Key classes

| Class | Examples | Deleted by the incremental collector? |
|---|---|---|
| **I. Fresh** | index nodes and secondary pages written by a fresh allocator (a new random UUID per write) | Yes, under section 7. A key never names two objects, so a replayed delete can only hit garbage. |
| **II. Content-derived** | store-ref blobs, schema metadata, commit records, Scriptum blobs and snapshots, anything under `:crypto-hash? true` | No. A later writer can write the same key again, and Konserve deletes unconditionally. |
| **III. Mutable** | branch heads, `:branches`, the root registry and root records, collector state | Never by any sweep. |

A listed key is class I only with **allocation provenance**: fresh allocation
writes into a recognizable key namespace (for example reserved UUID bits),
enabled when a store is created. Keys without that marker are treated as
class II. Existing stores become collectable incrementally after a one-time
adoption pass, which runs the full collector. A conditional delete in Konserve
(delete only the incarnation that was selected) would let class II join later.

## 3. Per-root closures

The collector keeps, per retained root, the closure it reaches, as persistent
sorted sets of addresses that share pages between roots. A closure is computed
**by the collector**, never by a writer:

- **Lazily from structural diffs.** A commit's closure is its parent's closure
  minus the replaced nodes plus the new ones, computed from the index diff
  (the existing new-side walk) when the collector first needs it.
- **Shared by identity.** A secondary generation, a commit named by a pointer,
  and an immutable subtree are each one closure, reused by every root that
  reaches them.
- **Candidates** for a round are the closures of roots that left retention
  since the last round, minus the closures of all retained roots. An address in
  a released closure can be tested against a live tree by descending that tree
  along the node's key range. No round lists the store.

A slow background listing finds crash orphans (objects written by a publication
that never landed). It is the only full scan, and it only proposes candidates.

## 4. Root capture

Every root source (each branch head, `:branches`, the root registry, each root
record) has a Konserve revision, a token minted on every write that never
repeats. A capture:

1. reads `:branches` and the registry with their revisions, then each listed
   head and record with its own revision;
2. rereads every token;
3. is **coherent** when every token is unchanged. The boundary between the two
   passes is the snapshot instant. The mark walks exactly the captured bytes.

Because revisions never repeat, no chain of changes can return the state to
an identical one unnoticed. A missing listed record, a store without
revisions, or an exhausted retry budget prevents the next delete, also on
resume. An absent registry is created empty once and never removed, so its
absence cannot repeat.

The retention cutoff and the sweep cutoff are fixed at the start of a round
and persisted with its checkpoint before its first delete. Once a delete was
issued, no later round may move the retention cutoff back behind it.

## 5. Root operations

Operations that can make an old object newly reachable are **root operations**:

- fork, branch reset, branch deletion;
- pin, ref, checkpoint creation and update, root release;
- a commit that **adds a pointer** to something its parent does not reach.

Root operations and the collector's destructive phase exclude each other
through **one control record** with a revision:

- A root operation registers an intent (a CAS on the control record), performs
  its writes, then clears the intent. While a delete batch is armed, it waits.
- The collector arms a delete batch only by a CAS that finds no intent, takes a
  coherent capture while armed, deletes, then disarms.
- An intent or armed batch older than the floor counts as dead, under the same
  timing assumption as section 7. A stalled operation that resumes past that
  age must re-register before writing.

Within a root operation, the source must be retained **through** its
publication: a branch head, a live pin or ref, or a commit inside retention.
A pin retains a snapshot without its parent edges, so a branch or ref created
from a pin retains only that snapshot. No rollback is ever needed, because no
delete can run while the operation's intent is registered.

**Ordinary commits** (no new pointers) never touch the control record. Branch
deletion writes the branch's head key as well, so a commit racing it fails its
head CAS instead of being acknowledged on a withdrawn branch.

**Pointer targets.** A commit may add a pointer only to:
- something its parent snapshot already reaches (an ancestor within retention,
  or a target its data already points to; pointer attributes must be indexed
  so this is a lookup), with no coordination; or
- a commit given as a **handle**: a branch name, resolved to its head at
  publication, or a pin ID. That commit takes the root-operation path.

A bare commit ID outside retention is refused, even if its bytes still exist.

## 6. Provider contract

A secondary-index provider registers, in addition to today's descriptor:

- **`:allocation`** — `:fresh` or `:content` for its pages. Only fresh pages,
  written in the fresh-key namespace, are collected incrementally.
- **A generation closure** keyed by the generation descriptor. Generations are
  immutable, so the closure is computed once and shared by every commit naming
  it.
- **`:delta`** (optional) — the pages a generation replaced relative to its
  parent, so its closure follows from the parent's.
- **Building generations** are covered by a validated checkpoint root, not by
  a store-wide sweep deferral (#1267).
- **External generations.** After a coherent mark, the collector durably
  publishes the retained external generations per external store, in a record
  with a revision. The owner's collector takes that record as its root set,
  under the same floor and window (#1266).
- **No native collection of a shared store.** A provider's own collector
  refuses a store it does not exclusively own (stratum#45, scriptum#9).

No provider page may point at Datahike objects. A store-ref attribute that is
only stored in a secondary index is refused, because the primary indexes would
not carry the edge.

## 7. Timing assumption

The sweep cutoff of a round is `T₀ − F`, taken on the collector's write clock
before its capture, where `F` is the floor. Every publication, including
staging steps of long builds and root operations, starts a window at its first
write and checks its elapsed time on its own clock before publishing. Past `W`
it discards the staged objects and restages.

> **Assumption:** `W + D + S < F`. `D` bounds the delay from passing the window
> check to the publication landing (pauses, storage latency, retries). `S`
> bounds the difference between any writer's clock and the collector's,
> including forward steps of the collector's clock, since Konserve stamps
> writes with `max(wall clock, previous stamp)`.

Defaults keep `F` in hours and `W` in seconds to minutes, as Iceberg's
`olderThan` and Delta's `VACUUM` retention do. A deployment that cannot accept
the assumption collects in its exclusive writer's process, where the safe point
is exact.

**Long builds** (`import-db`, bulk index builds, secondary backfills) keep
their staged objects inside a registered checkpoint: each staging step lands in
the checkpoint within `W` of its first write, and the final commit holds the
checkpoint as its source through head publication. A build whose checkpoint
cannot be registered aborts.

## 8. What the collector guarantees

- **Safety:** after any completed or interrupted step, every object reachable
  from a retained root still exists, under sections 2–7.
- **Liveness, weak:** an unreachable class I object older than the floor is
  eventually deleted while collection keeps being scheduled and coherent
  captures succeed. An exact reconciliation runs at least once per configured
  interval, also on an idle store.
- **Crash tolerance:** a resumed round reuses its persisted cutoffs, repeats
  work, and never deletes what the interrupted run would not have.
- **Writers:** ordinary commits read and write no collector state, take no
  locks and add only the window check. Root operations, which are rare, take
  the control record.

## 9. Cost budgets

| Operation | Budget |
|---|---|
| Round after sparse edits | ∝ pages changed since the last round |
| Round with nothing changed | ∝ number of roots (the capture), no index reads |
| Root withdrawal | ∝ that root's private closure |
| Sweep | ∝ garbage produced; no store listing in steady state |
| Orphan discovery | full listing, rare, background, resumable |
| Writer, GC idle or active | p99 unchanged within noise |
| Root operation during an armed batch | waits at most one batch |

Mark and sweep steps have a configurable bound on work per slice and persist
progress at slice boundaries.

## 10. Existing bugs found while reviewing

Code-evident and filed:
- stratum#45, scriptum#9: provider collectors delete Datahike's data on a
  shared store.
- #1266: Proximum's external store is never collected.
- #1267: a building secondary index pauses all sweeps.

To be verified with repro tests before filing:
1. `gc-storage!` reads `:branches` once and rereads only the root registry; a
   fork from a pin followed by releasing the pin can fall between its reads.
2. Konserve's sweep deletes unconditionally after selecting from its listing,
   so a blob or schema-metadata key rewritten in between loses its new
   incarnation under a concurrent full GC.
3. `force-branch!` registers the name before replacing its head, briefly
   republishing a withdrawn name's stale head.
4. A commit racing branch deletion passes its head CAS and is acknowledged.
5. `import-db` checkpoints: the cadence can skip a smaller family, creation and
   update fail open, a write does not check its registry entry is still live,
   and blob import names manifest IDs before restoring the bytes.

## 11. Out of scope for the prototype

- Class II collection (needs a conditional delete in Konserve).
- Exactness without a timing bound: the fixed-round prototype on
  `formal/gc-publication` remains the reference for that.
- Online migration of stores with older collectors still running.
