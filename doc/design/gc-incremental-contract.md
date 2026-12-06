# Incremental GC: retention contract (Phase 0)

Status: draft v3, after two review rounds. This page fixes **what** the
incremental collector guarantees and **what it requires** from writers.
Mechanisms come later, and each one must name the failing schedule it prevents.

## Starting point

The runtime collector (`datahike.gc/gc-storage!`) is a mark-and-sweep over the
whole store:

- **Mark roots:** the branch heads listed in `:branches`, their commit ancestry
  back to `remove-before`, and durable roots (`datahike.gc-roots`: pins,
  checkpoints, refs, each with a lease).
- **Sweep cutoff:** an unmarked object is deleted only if its Konserve
  `:last-write` is older than `min(safe-point, now − min-age-ms)` on the write
  clock. The safe point (`datahike.gc-guard`) is exact for writers in the
  collector's process. `min-age-ms` defaults to 15 minutes under shared writers
  and to zero for an exclusive local writer.
- **Deferral:** while a retained head has a `:building` secondary index, the
  sweep is skipped.
- **Exempt keys:** the branch list and the root registry are never swept.

Its cost grows with the store, not with the change, and a pass cannot be
resumed. Review also found that a single pass can miss a root that moves from
one source to another between its reads (section 4); this affects the
current collector as well.

## 1. What is retained

An object must survive while it is reachable from a **retained root**:

1. the head of every branch in `:branches`;
2. commits reachable from such a head through the commit graph, down to the
   round's retention cutoff;
3. every durable root whose lease has not expired, plus the reap grace the
   collector grants after expiry.

"Reachable" is the closure the full mark computes today: primary and temporal
index trees including diff-buffer anchors, schema, store-refs named by datoms,
and same-store secondary-index state. External stores are their owner's
responsibility.

## 2. Key classes

The sweep treats keys according to how they are produced:

| Class | Examples | May the sweep delete it? |
|---|---|---|
| **I. Fresh** | primary and temporal PSS nodes, including diff-buffer anchors, written by the fresh allocator (a new `squuid` per write, address recycling off) | Yes, under section 5. A key never names two different objects, so a replayed delete can only hit garbage. |
| **II. Content-derived** | store-ref blobs (caller-chosen or content UUIDs), schema metadata, commit records (`squuid` of content), nodes under `:crypto-hash? true`, same-store secondary keys (adapter-defined) | Not by the incremental collector. A later writer can write the same key again, and Konserve deletes unconditionally. |
| **III. Mutable** | branch heads, `:branches`, the root registry and root records, collector state | Never by the sweep. |

A key is class I only if its **allocation provenance** is established, i.e. the
collector can tell it was produced by the fresh allocator. Unknown and legacy
keys are treated as class II and skipped. The incremental collector refuses to
run on a store with address recycling or `:crypto-hash? true`.

Consequence for coverage: the incremental collector reclaims obsolete index
nodes, usually the bulk of garbage by count. Commit records, blobs, schema
metadata and secondary keys stay with the full collector, which needs its own
fix first (section 9). Making commit IDs fresh for new stores is a possible
format change for 0.9.

## 3. What publications may reference

A publication (commit, branch creation or reset, pin, ref, checkpoint) may make
a class I object reachable only if it is:

- **Inherited** from a source that stays retained **through the publication
  point**, or
- **Freshly allocated** by this publication within its window `W` (section 5).

Index writes satisfy this by construction: a new tree consists of fresh nodes
and nodes of the tree it was derived from. What needs enforcement is that the
source stays retained. Every root source carries a **non-repeating revision**
(section 4). A publication:

1. reads the source's revision `r` before it starts deriving;
2. publishes (head CAS, registry write, record write);
3. rereads the source's revision. If it is still `r`, the source was
   continuously retained across the handoff. Otherwise it rolls back what it
   published and fails.

This covers forks from branches, pins and refs, commits whose branch is
withdrawn meanwhile (the commit must not be acknowledged), lease expiry
(reaping changes the registry revision), and checkpoint updates whose entry
was reaped (the build aborts). Because a rolled-back publication was briefly
visible, the destination of a fork or branch reset must be unreadable until its
validation completes.

Consequences:

- **No resurrection.** A bare commit ID outside retention is refused, even if
  its bytes still exist.
- **Long builds** (`import-db`, bulk index builds, secondary backfills) keep
  their staged objects inside a **registered, validated** checkpoint: each
  staging step lands in a checkpoint within `W` of its first write, and the
  final commit holds that checkpoint as its source through head publication.
  A build that cannot validate its checkpoint aborts. Until a backfill's
  output is checkpointed, the `:building` and `:avet-build` deferrals stay,
  and a stalled build must eventually release them.

## 4. Root capture

Every root source (each branch head, `:branches`, the root registry and each
root record) has a revision that changes on every write and never repeats. A
round captures its roots by reading all of them, then reading all revisions
again; the capture is **coherent** when every revision is unchanged. This is
the double-collect snapshot, which is sound only with non-repeating
revisions: with values instead, a chain of handoffs can return the state to
an identical one between the reads. The mark walks exactly the captured
versions. A collector that cannot get a coherent capture after a bounded
number of attempts gives up the round; it never sweeps on an incoherent one.

A handoff that completes after a coherent capture is safe for class I
objects: by section 3 its source was retained in the capture, so the objects
it can reach were marked, and anything new is younger than the floor. Before
each sweep batch the collector takes a new coherent capture and marks newly
seen roots first.

The retention cutoff (`remove-before`) and the sweep cutoff are fixed when a
round starts and persisted with its checkpoint, so a resumed round uses the
same values. Once a round has issued its first delete, the retention cutoff
of any later round may not move back behind it.

## 5. Timing assumption and deletion

The sweep cutoff of a round is `T₀ − F`, taken on the write clock **before**
the round's root capture, where `F` is the floor.

A publication starts its window at its first write. Before its final CAS it
checks elapsed time on its own clock; past `W`, it discards the staged
objects and restages.

The stated assumption, like Iceberg's `olderThan` and Delta's `VACUUM`
retention:

> `W + D + S < F`, where `D` bounds the delay from passing the window check
> to the CAS landing (pauses, storage latency, retries) and `S` bounds the
> clock difference between any writer and the collector.

Defaults keep `F` in hours and `W` in seconds to minutes. A deployment that
cannot accept the assumption collects only in its exclusive writer's process,
where the safe point is exact.

Collecting class II keys would additionally require deleting only the
incarnation that was selected, which Konserve 0.9.416 cannot express. A
conditional delete (compare a revision at execution) is the Konserve
extension this design would ask for.

## 6. What the collector guarantees

- **Safety:** after any completed or interrupted step, every object reachable
  from a retained root still exists, under sections 2–5.
- **Liveness, weak:** an unreachable **class I** object older than the floor is
  eventually deleted while collection keeps being scheduled and coherent
  captures keep succeeding. An exact reconciliation runs
  at least once per configured interval, also on an idle store, so stale
  marks cannot hold garbage forever. Reclamation may lag; it never runs ahead
  of reachability.
- **Crash tolerance:** a resumed round reuses its persisted cutoffs and
  repeats work, but never deletes what the interrupted run would not have.
- **Little effect on writers:** ordinary commits read and write no collector
  state and take no extra locks. They add the window check and one revision
  reread of their branch's membership after the head CAS.

## 7. Cost budgets

| Operation | Budget |
|---|---|
| Round after sparse edits | ∝ pages changed since the last round |
| Round with nothing changed and an unchanged retention cutoff | ∝ number of roots (the capture reads), no index reads |
| Branch or pin withdrawal | ∝ that root's private closure |
| Sweep | ∝ garbage produced since the last sweep; no full store listing in steady state |
| Orphan discovery (crashed writers) | full listing, rare, background, resumable |
| Writer, GC idle or active | p99 unchanged within noise |

Mark and sweep steps have a configurable bound on work per slice and persist
progress at slice boundaries.

## 8. Out of scope for the prototype

- Collecting class II keys (until Konserve supports conditional deletes).
- Same-store secondary-index keys, whose allocation the adapter defines.
- External secondary generations owned by another store.
- Exactness without a timing bound: the fixed-round prototype on
  `formal/gc-publication` remains the reference for that.
- Online migration of stores with active older collectors.

## 9. Existing bugs found while reviewing

To be verified with repro tests and fixed independently of the prototype:

1. **Root handoff between reads.** `gc-storage!` reads `:branches` once and
   rereads only the root registry, so a fork from a pinned snapshot followed by
   releasing the pin can fall between its reads.
2. **Content-addressed keys under concurrent collection.** Konserve's sweep
   selects a key from its listing and deletes it unconditionally later. A blob
   or schema-metadata key rewritten in between loses its new incarnation.
3. **`force-branch!` registers the name before replacing its head.** Reusing a
   withdrawn name briefly republishes its stale head, whose nodes may already
   have been swept.
4. **A commit to a concurrently withdrawn branch** can pass its head CAS,
   because withdrawal only changes `:branches`; the commit is acknowledged and
   its objects later swept.
5. **`import-db` checkpoints:** the capture cadence remembers the previous key
   count across family completion, so a smaller next family can go unfolded;
   checkpoint creation and update fail open with a warning; a checkpoint write
   does not check that its registry entry is still live; blob import publishes
   a checkpoint naming manifest IDs before restoring the bytes.
