# Commit tail: logging slot diffs instead of rewriting the tree per commit

Status: **design sketch under discussion, 2026-11-18. Not implemented.** Companion to `memory-model.md` (retention and GC).

## Problem

Datahike's indices are copy-on-write B-trees (persistent-sorted-set, "PSS") whose nodes are immutable objects in a key-value store (konserve: file, JDBC, S3). Every commit stores the dirty root-to-leaf paths of up to six covering indices.

Measured on main (c8e52df3), 200k datoms, branching factor 512, file backend, uncompressed, random single-datom updates:

| Updates per tree flush | Default | `:diff-buf-size 1024` |
|---|---|---|
| 1 (today: every commit) | 117 KB, 17 objects | 320 KB at steady state (65 KB over the first 250 commits) |
| 10 | 38 KB per update | 54 KB |
| 100 | 24 KB | 8.4 KB |
| 1,000 | 12.6 KB | 4.2 KB |

- Default: 6 leaves (41 KB) and 9 branches (73 KB) per one-datom commit. A level-1 branch is about 10 KB (260 children, each a full separator datom plus a UUID). EAVT and AEVT each write two paths, because the tx-instant datom lands at the append edge.
- diff-buf (PSS `doc/diff-buffering.md`) buffers content-only changes as per-child "slots" in the nearest written ancestor. It writes only roots while the buffer fills, but re-serializes the whole buffer on each commit; at steady state each commit rewrites four roots (~35 KB) and four or five level-1 branches (~40 KB), each with its whole buffer.
- Batching flushes (emulated by putting K updates into one transaction) makes diff-buf 3x better than default.

Every retained commit record pins its whole tree, so this is also the garbage production rate.

## Requirements

1. Plain B-tree during operation: no overlay consulted per read, no merge on each lookup.
2. Loading a db value must not touch cold nodes below the roots. (A datom-level write-ahead log fails this: replaying a datom runs the normal PSS mutation, which descends to the leaf.)
3. Cold scans must not need more GETs than today.
4. Every commit stays a snapshot and a valid branch point.
5. Storage offers single-key put and compare-and-set only; objects are immutable; replication (konserve-sync) ships objects.
6. Garbage is bounded and reclaimable in time proportional to the garbage (see `memory-model.md`).

## Proposal

A commit writes a small description of what changed, in the writer's slot terms. The tree is written only at checkpoints.

### Objects

**Delta** — one commit's changes, keyed by the path of child indices from the index root:

```clojure
{:tx 536870934
 :eavt {:root #uuid "6afe…ced7"            ; the root these paths refer to
        :diffs {[0 2]   {:count 256 :max-key [156 :e/n 250077 …]
                         :present [[129 :e/n 777777 tx934]]
                         :absent  [[129 :e/n 6193 tx914]]}
                [2 268] {:count 358 :max-key [tx934 :db/txInstant …]
                         :present [[tx934 :db/txInstant #inst "…"]]}
                [0] {:count 65536}
                [2] {:count 68966 :max-key [tx934 :db/txInstant …]}}}
 :aevt {…} :temporal-eavt {…} :temporal-aevt {…}}
```

About 1 KB for a one-datom update (simulated by diffing consecutive roots' `slotsForStorage`).

**Segment** — an immutable object holding a vector of deltas, oldest first.

**Db record** (exists today; the tail is new):

```clojure
{:max-tx 536870935
 :eavt-key #uuid "6afe…ced7" :aevt-key …  ; roots as of the last checkpoint
 :tail {:segments [#uuid "S1" #uuid "S2"]  ; sealed, oldest first
        :inline   [delta-934 delta-935]}}  ; commits since the last seal
```

### Events

| Event | When | Writes |
|---|---|---|
| Commit | every transaction | commit record with its delta; db record with the delta appended to `:inline` |
| Seal | `:inline` passes a size limit (say 16 KB) | one segment object |
| Checkpoint | tail passes a byte budget, a commit count, or on release | the trees, with diff-buf deciding which leaves to flush; new roots; empty tail |
| Structural change | a commit splits or merges a node | that path's nodes; the delta records `{[2] {:replace #uuid "new-branch" :count … :max-key …}}` |

If a root's own child list changes, that index is checkpointed, so paths never go stale. A `:replace` drops earlier tail entries under that path, because the new node is written with its own buffer.

### Writer

During the transaction the writer mutates its in-memory tree as now; PSS already deposits each change as a diff in the parent's slot on the return path. At commit, instead of storing dirty nodes, it extracts the diffs deposited since the last commit and appends them to the tail. Dirty nodes stay resident until the checkpoint.

### Reader

1. GET the db record.
2. GET segments (and roots) in parallel.
3. Per index, start from the root's stored slots and fold the deltas in order: skip entries whose `:root` is not the current root; a `:replace` swaps the child address and drops what was buffered under the path; otherwise merge present/absent per datom, latest wins; `:count`/`:max-key` are absolute, latest wins.
4. Install the result as the root's slot map (`Branch.installSlots`).

No node below the root is read until a query descends into it. It is then projected once (existing diff-buf projection: one level per node load) and is a plain node afterwards.

### Expected cost (derived, not built)

Per one-datom commit with a checkpoint every 100 commits: commit record 2.7 KB + db record 1.7 KB plus about 8 KB average inline + 1 KB amortized segments + 8.4 KB amortized checkpoint ≈ 21 KB, in 2 PUTs on the commit path, against 117 KB in 17 PUTs. Listing commit ids in the db record instead of inlining gives ≈ 13 KB.

Cold load: 1 GET, then up to about 6 segments in parallel. Lookups and scans: the same GETs as today; branches are larger after a checkpoint because they carry buffers. A reader following the head fetches only the db record; its node cache stays valid until the next checkpoint.

## Known open points

1. **Two-level buffers.** A level-1 branch written at a checkpoint carries its own stored slots; tail entries for its leaves arrive from above through the root. The reader must merge stored and pushed-down slots. Today the push-down installs the diff from above. Unverified whether that is a replacement and whether the writer compensates by re-buffering the branch's whole diff in the root.
2. **Extracting one commit's diff** without storing the tree is new PSS work.
3. **Repeated projection.** Projected nodes are private to a db value; a follower re-merges pending leaves per new head.
4. **Checkpoint on the commit path** versus in the background.
5. **Old commits.** The commit record holds only its own delta; loading a historical commit walks parents back to the last seal.
6. **GC under diff-buf.** PSS `markFreed` hints are unsound when two versions share an anchor (datahike #951). The dead list must be derived from durable addresses at checkpoint.
7. **Secondary indices** (stratum, scriptum, proximum) seal per transaction today.
8. **Buffer budget versus branch size** on object stores.

## Review findings (external review, 2026-11-18)

Verified against `Branch.java` by the reviewer; not yet re-checked by us.

1. **The fold as written loses data.** `projectBranch` replaces a restored branch's slots with what is pushed down. Today the writer makes that safe by serializing the branch's whole accumulated buffer into the ancestor (`assembleNested`). An incremental delta pushed onto a branch that has its own stored slots drops them.
2. **Fold under the index comparator.** Datom equality ignores tx and added, which the temporal comparators distinguish. A set- or hash-based fold conflates entries.
3. **`installSlots` is not enough for the root.** The reader must rebuild a private root with updated addresses, separators, counts and measures; a stale root maximum makes `contains` reject a newly inserted maximum.
4. **Paths are not stable under the stated rule.** A split absorbed inside a branch shifts its siblings' indices without changing the root. A `:replace` must cover the whole subtree at the lowest position above every changed child list.
5. **Publication.** Await segment, replacement nodes and secondary generations, then the commit descriptor, then CAS the head. An ambiguous CAS needs reconciliation. Merge commits have several parents, so replay needs an explicit predecessor. Each retained commit needs a bounded descriptor naming its checkpoint and exact tail prefix; a fork pins it.
6. **Measurement gaps.** Batching K updates into one transaction removes K-1 tx-instant datoms and changes the split schedule. `tail_sim` estimates payload size and never tests replay.
7. **Suggested first prototype:** checkpoint bases without slots, and checkpoint the affected index on any structural change. That removes layered slots and nested replacement from the first experiment. Compare against compressed copy-on-write with root fusion and dead lists, which is the simpler baseline.

## Alternatives considered

- Smaller nodes (bf 64: 35 KB per commit, but 7.5x the objects and slower scans).
- One packed object per commit (hurts fine-grained replication; needs compaction).
- Datom-level WAL with replay (cold reads at load) or a root-level sorted overlay merged on each read (per-read cost; slow in hitchhiker-tree).
- Separate buffer object per node (the buffered root is already almost all buffer; saves nothing).
- Staying pure copy-on-write and only shrinking the constant: compression (zstd 2.5–5.3x on leaves, 1.8x on branches) and a compact branch encoding, estimated ~30 KB per commit, plus timely GC.
