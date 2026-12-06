# Incremental GC: retention contract (Phase 0)

Status: draft v2, after the first review round. This page fixes **what** the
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
| **I. Fresh** | index nodes with default addressing and address recycling off (a new `squuid` per write) | Yes, under section 5. A key never names two different objects, so replaying a delete can only hit garbage. |
| **II. Content-addressed** | store-ref blobs, schema metadata, commit records (`squuid` of content), index nodes under `:crypto-hash? true` | Only with a deletion fence against the selected incarnation (section 5). A later writer can write the same key again. |
| **III. Mutable** | branch heads, `:branches`, the root registry and root records, collector state | Never by the sweep. A withdrawn branch head stays as a small object, or is compacted by a separate conditional write. |

The incremental collector refuses to run on a store with address recycling
enabled.

## 3. What publications may reference

A publication (commit, branch creation or reset, pin, ref, checkpoint) may make
an object reachable only if it is:

- **Inherited** from a source that stays retained **through the publication
  point**:
  - a commit's source is the head its CAS compares against, and the CAS must
    also fail if the branch was withdrawn meanwhile;
  - a fork, pin or ref names a retained snapshot and registers itself **before**
    the source's retention can end. A lease-retained source qualifies only if
    its remaining lease covers the publication window `W`. A pin strips parent
    edges, so a ref created from a pin retains only that commit, never
    ancestry the pin did not retain; or
- **Freshly written** by this publication within its window `W` (section 5):
  a class I key, or a class II key written (not skipped) by this publication.

Consequences:

- **No resurrection.** A bare commit ID outside retention is refused, even if
  its bytes still exist.
- **Store-refs** must name a blob that this writer wrote within `W`, or one
  already named in the parent snapshot. The parent check is a lookup over the
  store-ref attributes in the current and temporal indexes, not a scan.
- **A writer must not skip writing a class II key** because it believes the
  key exists, unless the key is inherited.
- **Long builds** (`import-db`, bulk index builds, secondary backfills) write
  objects long before their final commit. Each bounded staging step must be
  covered by a durable checkpoint within `W` of its first write; a failed
  checkpoint aborts the build instead of warning. The final commit inherits
  from the live checkpoint. Until a backfill's output is checkpointed, the
  `:building` deferral stays in force, and a build that stops making progress
  must eventually release it.

## 4. Root capture

A round captures its roots from **all** sources (`:branches` and the root
registry) by rereading them until two consecutive full reads agree, and marks
the union of everything seen. Because every handoff in section 3 registers the
new root before the old one ends, a handoff between two sources appears in at
least one of the reads. Before each sweep batch, the collector repeats the
capture and marks any newly seen root first.

The retention cutoff (`remove-before`) and the sweep cutoff are fixed when a
round starts and persisted with its checkpoint, so a resumed round uses the
same values. A later round may move the retention cutoff forward; moving it
back is refused for objects a completed round may already have deleted.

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

**Deleting class II keys** additionally requires that the delete removes only
the incarnation the round selected. Konserve 0.9.416 deletes unconditionally.
Until it offers a conditional delete (compare `:last-write` or a revision at
execution), class II keys are only collected by the full `gc-storage!`.

## 6. What the collector guarantees

- **Safety:** after any completed or interrupted step, every object reachable
  from a retained root still exists, under sections 2–5.
- **Liveness, weak:** an unreachable object older than the floor is eventually
  deleted while collection keeps being scheduled. An exact reconciliation runs
  at least once per configured interval, also on an idle store, so stale
  marks cannot hold garbage forever. Reclamation may lag; it never runs ahead
  of reachability.
- **Crash tolerance:** a resumed round reuses its persisted cutoffs and
  repeats work, but never deletes what the interrupted run would not have.
- **No effect on writers:** ordinary commits read and write no collector
  state, take no extra locks, and do no extra storage round trips beyond the
  window check and the branch-membership condition of their CAS.

## 7. Cost budgets

| Operation | Budget |
|---|---|
| Round after sparse edits | ∝ pages changed since the last round |
| Round with nothing changed and an unchanged retention cutoff | O(1) storage operations |
| Branch or pin withdrawal | ∝ that root's private closure |
| Sweep | ∝ garbage produced since the last sweep; no full store listing in steady state |
| Orphan discovery (crashed writers) | full listing, rare, background, resumable |
| Writer, GC idle or active | p99 unchanged within noise |

Mark and sweep steps have a configurable bound on work per slice and persist
progress at slice boundaries.

## 8. Out of scope for the prototype

- Collecting class II keys (until Konserve supports conditional deletes).
- External secondary generations owned by another store.
- Exactness without a timing bound: the fixed-round prototype on
  `formal/gc-publication` remains the reference for that.
- Online migration of stores with active older collectors.

## 9. Existing bugs found while reviewing

To be verified with repro tests and fixed independently of the prototype:

1. `gc-storage!` reads `:branches` once and rereads only the root registry, so
   a fork from a pinned snapshot followed by releasing the pin can fall
   between its reads (section 4).
2. `import-db`'s checkpoint cadence remembers the previous key count across
   family completion, so a smaller next family can go unfolded; checkpoint
   creation and update fail open with a warning.
3. Blob import publishes a checkpoint naming manifest IDs before restoring
   the bytes.
4. Whether a commit to a concurrently withdrawn branch is acknowledged and its
   objects later swept.
