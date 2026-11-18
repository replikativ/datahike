# Storage memory model and garbage collection

Status: **design draft for review, 2026-11-18. Nothing here is implemented unless marked "today".** It replaces the proposal sections of `gc-memory-model.md` (the September audit); that file's description of current behaviour stays valid.

## Goal

Durable storage should stay within a bounded, predictable factor of the live data, and reclaiming garbage should cost work proportional to the garbage, not to the store. Today neither holds:

- A 1-datom commit writes about 121 KB in 17 objects (default config, 200k datoms, file backend), and every retained commit record pins its whole tree. A 22 MB database grows about 287 KB per small commit without bound.
- The only collector that is safe in general, `gc-storage`, walks every retained commit's full trees and lists every key in the store. Its cycle time grows with the store, so it falls behind.
- Online GC is proportional to garbage, but it is only sound for one case (below) and is used outside it.

## One mechanism

A commit *supersedes* nodes: addresses the previous tree referenced and the new tree does not. Every piece of garbage in the store is either a superseded node or an orphan (written but never referenced by a durable head). The model handles superseded nodes exactly and leaves orphans to a rare tracing pass.

What differs between deployments is only *when* a superseded node may be deleted. That is set by which snapshots are retained.

## Retention contract

A **snapshot** is the set of trees a commit points to. A commit's snapshot is retained while any of these holds:

1. It is a branch head.
2. It is the fork point of an existing branch.
3. It is pinned in the `:datahike/gc-roots` registry (pins, checkpoints, leases; exists today).
4. It stopped being a branch head less than the **reader grace** ago. The grace runs from when the snapshot was replaced, not from when it was committed: a head can be a month old when a reader picks it up a moment before the next commit.
5. The **thinning schedule** keeps it (for example one per hour for a day, one per day for a week).

When none holds, the snapshot is **dropped**: the commit record keeps its metadata and lineage (id, parents, tx, time, tx-meta) and loses its tree pointers. Records are small and kept indefinitely.

Consequences for users:

- **History is not affected.** With `:keep-history? true`, `as-of`, `since` and `history` are answered from the head's temporal indices, which are part of the head snapshot. Retention only decides how long old *trees* stay directly readable.
- `commit-as-db` on a dropped commit returns `as-of` at that commit's tx when history is kept, and fails with "snapshot expired" otherwise.
- A reader holding a db value older than the grace must hold a lease or pin. This is the existing 15-minute rule for shared writers, stated as a contract.

Proposed defaults (to decide):

| Setting | Default | Notes |
|---|---|---|
| Reader grace | 15 min | every commit retained; matches today's shared sweep floor |
| Thinning | hourly for 1 day, daily for 1 week | cheap rollback and inspection points |
| Exclusive import | grace 0, no thinning | garbage bounded by one commit's writes |
| Commit metadata | forever | |

All are per-database config. A user who wants little disk use sets a short grace and no thinning; a production system can keep a week.

## Exact freeing

The rules are those of ZFS snapshots and dead lists, applied to index nodes.

**Birth.** Every pointer to a node (a branch's child entry, a commit record's root entry) stores the tx of the commit that wrote the node. Birth lives in the parent so a superseded node's age is known without reading it. In a copy-on-write tree a child is never younger than its parent.

**On commit C**, for each superseded node with birth *b*, let P be the latest retained snapshot before C on the same lineage:

- *b* > tx(P): no retained snapshot can see the node. Free it once C is durable.
- otherwise: append `(address, b)` to C's **dead list**, a durable object named by C's commit record and bucketed by birth range.

**On dropping snapshot S** between retained neighbours P and N:

- entries of N's dead list with birth > tx(P) were visible only in S. Free them.
- S's dead list is merged into N's.

With bucketing this is a move of sub-lists plus one free pass, independent of tree size.

**Branches.**

- A lineage frees only nodes born on it. For a branch forked at F, entries with birth ≤ tx(F) are owned by the parent lineage, where F is retained (rule 2).
- Deleting a branch frees everything reachable from its head with birth > tx(F), found by a traversal that stops at any pointer with birth ≤ tx(F), plus its dead-list entries with birth > tx(F). F then becomes an ordinary snapshot of the parent.
- `merge!` applies tx-data to the target branch and records extra parents. It shares no trees across lineages, so it needs no special rule.
- `force-branch!` installs a db from another lineage. It must record that db's commit as a fork point; otherwise the branch is excluded from exact freeing and left to the backstop.

**Online GC is the grace-zero case.** With grace 0 and no thinning, P is always the previous commit, every superseded node satisfies *b* > tx(P) or is in a dead list that is freed at the next commit, and nothing needs to be durable. That is what online GC does today from its in-memory freed list, and it is sound for the case it was built for: an exclusive writer, one branch, no readers. Its three known bugs come from combining it with retained commit records that still name freed trees, and from address recycling. Under this model a dropped commit names no trees, and recycling is confined to the import mode.

**Deletes, not recycling.** Outside exclusive imports, freed addresses are deleted and never reused. Reuse breaks direct-reading peers and makes a repeated delete after a crash unsafe.

## Crash safety with single-key writes

Two orderings, both achievable with put and compare-and-set on single keys:

- **Retain before reference.** Write new nodes, then the dead-list object, then the commit record, then the branch head. A crash before the head update leaves orphans only.
- **Unreference before free.** A node is deleted only when the durable head's lineage no longer references it. Deletion works through a dead list with a persisted cursor; deletes are idempotent, so a crash is repaired by repeating the pass.

## Tracing backstop

Mark and sweep (today's `gc-storage`) remains for what exact freeing cannot see:

- orphans from crashed or fenced-off writers,
- stores with `:crypto-hash? true`, where one address can be written by several commits and "born once" does not hold,
- branches excluded by `force-branch!`,
- one pass when migrating an existing store, whose pointers carry no birth.

It runs rarely, so its cost matters less, but it must be correct and not quadratic. The pending work belongs here: stored-walk mark (#1102), cross-commit dedup of the mark, paginated listing in konserve, the sweep gate (#1103), #960.

## Secondary indices

The contract is the same for every index: a seal reports the storage keys it superseded, and those enter the commit's dead list with the commit's birth rules.

| Index | Storage | Today | Needed |
|---|---|---|---|
| stratum | datahike's store, PSS nodes and column chunks | no freed list | report superseded keys per seal |
| scriptum | datahike's store, content-addressed segment blobs | no freed list | superseded = file-map diff; a blob can reappear under the same key, so check the new file map before freeing |
| proximum | its own store | never collected by datahike | same retention contract, driven by retain and release calls from datahike |

An index that does not implement the report is covered by the backstop only. The standalone collectors of stratum and scriptum must not be run against a datahike store; they would treat datahike's nodes as garbage.

## Distributed operation

- **One freer per lineage.** Only the holder of a branch's write authority appends to and processes its dead lists. This needs head fencing (#878), which also turns a displaced writer's output into orphans rather than corruption.
- **Readers that coordinate** (kabel peers, same-process connections) register leases in the gc-roots registry.
- **Readers that do not coordinate** (direct store readers) are covered by the reader grace alone, as in SlateDB, Delta and Iceberg. The grace must exceed their longest read.
- A collector process separate from the writer is possible: it processes dead lists named by the durable head and needs no view of the writer's memory.

## Bounds

- Garbage on disk ≤ nodes superseded within the reader grace, plus nodes unique to thinned snapshots, plus orphans since the last backstop pass.
- Work per commit: one dead-list write, sized by the commit's own superseded nodes.
- Work per GC step: proportional to nodes freed.

Example at one small commit per minute and 121 KB per commit: the 15-minute grace holds about 1.8 MB. The thinned tiers have not been measured; a retained snapshot costs the nodes that differ from its neighbours, which for an hour of small commits is far less than the sum of the commits.

## diff-buf

diff-buf keeps a changed leaf's address and stores the change in an ancestor branch's buffer. Supersession is defined over durable addresses, so the dead list must be derived at flush from the addresses the commit stops referencing, not from in-memory hints, which are unsound when two versions share an anchor (#951). At grace zero on a linear history the earlier version is never retained and the hints measured clean. **A test must confirm this before imports rely on it.**

## Per-commit overhead

Separate from GC but part of the same budget, in the 0.9 format step:

- compression on by default (zstd measured 2.5 to 5.3x on leaves, 1.8x on branches),
- a compact branch-node encoding (branches are 60% of a small commit's bytes; each child carries a full separator datom and a UUID),
- #1093,
- birth stamps in pointers, which is the one format change this model requires.

Not pursued: smaller nodes (hurts scans, multiplies object count), one packed object per commit (hurts fine-grained replication, needs compaction), a write-ahead log (cold readers would have to replay).

## Process memory

Unchanged by this design and stated for completeness: the node cache is an LRU of strong references shared per store (1000 nodes by default, counted in nodes, not bytes); tree children are soft references; diff-buf projections are private copies. A byte-based cache bound is a separate item.

## Invariants

1. A node referenced by a retained snapshot is never deleted.
2. A commit record names trees only while its snapshot is retained.
3. Only the lineage that wrote a node frees it, and only while holding that lineage's write authority.
4. Everything a durable head references was durable before the head was written.
5. An address is never reused outside an exclusive, reader-free import.
6. Every superseded node is in exactly one place: freed, or in one dead list.
7. The backstop treats anything reachable from a retained snapshot, a dead list, or a registered root as live, subject to a minimum age.

## Landing order

1. Repro tests and guards for the three online-GC bugs; land #1102 and #1101 as backstop hardening.
2. Retention contract on today's machinery: commit records drop tree pointers past the window; config-driven background GC. This alone bounds growth, at tracing cost.
3. Format step: birth stamps, compression default, branch encoding, #1093.
4. Dead lists and exact freeing for a single branch; online GC re-expressed as grace zero.
5. Branch rules, thinning, secondary-index reports.
6. Head fencing (#878) and separate-process collection.

## Open decisions

1. Defaults for reader grace and thinning.
2. Whether old trees are needed anywhere outside the window, pins and fork points. If some API depends on them, it changes rule 2 of the invariants.
3. Giving up address recycling outside imports.
4. Tracing-only collection for `:crypto-hash? true` stores, or reference counts there.
5. `force-branch!`: record a fork point, or exclude from exact freeing.
