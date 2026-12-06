# Incremental GC: retention contract (Phase 0)

Status: draft for review. This page fixes **what** the incremental collector
guarantees and **what it requires** from writers. Mechanisms come later, and
each one must name the failing schedule it prevents.

## Starting point

The runtime collector (`datahike.gc/gc-storage!`) is a mark-and-sweep over the
whole store. It already has the fences this design keeps:

- **Mark roots:** current branch heads, their commit ancestry back to
  `remove-before`, and durable roots (`datahike.gc-roots`: pins, checkpoints,
  refs, each with a lease).
- **Sweep floor:** an object is deleted only if it is unmarked **and** its
  Konserve `:last-write` is older than the safe point (`datahike.gc-guard`,
  exact for writers in the collector's process) minus `:min-age-ms` (15
  minutes by default under shared writers).
- **Deferral:** while a retained head has a `:building` secondary index, the
  sweep is skipped.

What it lacks: every pass marks and lists the whole store, so cost grows with
the store rather than with the change, and a pass cannot be interrupted and
resumed. Two hazards are documented but not closed: a suspended writer
resuming after the floor (#960), and a transaction referencing an old object
that its parent snapshot does not reach.

The incremental collector keeps the safety argument of `gc-storage!` and
changes its cost model. It adds no coordination to ordinary commits.

## 1. What is retained

An object must survive while it is reachable from a **retained root**:

1. the head of every branch;
2. every commit reachable from a branch head through the commit graph whose
   commit time is not before the retention cutoff (`remove-before`);
3. every live durable root (pin, checkpoint, ref) until its lease expires.

"Reachable" means the same closure the full mark computes today: index trees
(primary and temporal), schema, store-refs named by datoms, and same-store
secondary-index state. External stores (for example a Proximum generation in
its own store) are out of scope: their owner collects them.

Everything else may be deleted, subject to the floor in section 3.

## 2. What writers may reference

A publication (a commit, a branch creation, a pin) may make an object
reachable only if the object is one of:

- **Inherited:** reachable from the snapshot the publication builds on, which
  is itself retained at that moment: the branch head the commit's CAS
  compares against, or the retained snapshot a fork or pin names.
- **Fresh:** written by this publication under a key that has never existed in
  the store before.

Consequences:

- **No resurrection.** A branch or pin can be created only from a retained
  snapshot (a branch head, a live pin, or a commit inside the retention
  window). A bare commit ID outside retention is refused, even if its bytes
  happen to still exist.
- **Store-refs to foreign old objects are refused or copied.** A transaction
  may not name a blob that its parent snapshot does not reach and that it did
  not write itself. `with-unreferenced-writes` keeps covering the case where a
  blob is written just before the datom that names it: that blob is fresh.
- **Keys are never reused.** The default index addressing (`squuid` per
  write) satisfies this. Two configurations do not: `:crypto-hash? true`
  (content-addressed nodes) and online GC's address recycling (deprecated,
  removed in 0.9). The incremental collector refuses to run on such stores;
  the full `gc-storage!` remains available there.

Why this rule: every object a new root can reach is then either already
covered by a retained root, or younger than the floor. Nothing old and
unprotected can be brought back into scope, which is the case that otherwise
needs coordination between writers and the collector.

## 3. Timing assumption

The collector never deletes an object written within the last `F` (the
floor), measured on Konserve's write clock, as `gc-storage!` does today.

A writer publishes only within a **publication window** `W < F` measured from
the first write of that publication, on its own clock. Before the head CAS,
the writer checks its elapsed time; if `W` has passed, it discards the
staged objects and restages. This closes the suspended-writer case up to the
remaining window between that check and the CAS landing.

The stated assumption, like Iceberg's `olderThan` and Delta's `VACUUM`
retention: **no process pauses for longer than `F - W` between its window
check and its head CAS landing, and clocks of all participants differ by less
than that margin.** Defaults are chosen so this margin is hours, while `W` is
seconds to minutes. A deployment that cannot accept the assumption uses an
exclusive writer and collects in that process, where the in-process safe
point is exact.

## 4. What the collector guarantees

- **Safety:** after any completed or interrupted collection step, every
  object reachable from a retained root (section 1) still exists, under the
  assumptions of sections 2 and 3.
- **Liveness, weak:** an object that is unreachable from every retained root
  and older than the floor is eventually deleted, provided collection keeps
  being scheduled. Reclamation may lag (stale marks, see below); it never
  runs ahead of reachability.
- **Crash tolerance:** a collector can stop at any point. Restarting from its
  last durable checkpoint repeats work but never deletes something the
  previous run would not have deleted. Deletes may be replayed; because keys
  are never reused, a replayed delete can only hit garbage.
- **No effect on writers:** ordinary commits do not read or write collector
  state, take no additional locks and perform no extra storage round trips
  beyond the window check.

## 5. Cost budgets

| Operation | Budget |
|---|---|
| Round after sparse edits | ∝ pages changed since the last round |
| Round with nothing changed | O(1) storage operations |
| Branch or pin withdrawal | ∝ that root's private closure |
| Sweep | ∝ garbage produced since the last sweep; no full store listing in steady state |
| Orphan discovery (crashed writers) | full listing, rare, background, resumable |
| Writer, GC idle or active | p99 unchanged within noise |

A mark or sweep step has a configurable bound on work per slice, and it
persists progress at slice boundaries.

## 6. Out of scope for the prototype

- Collecting stores written with `:crypto-hash? true`.
- External secondary generations owned by another store.
- Exactness without a timing bound (the fixed-round prototype on
  `formal/gc-publication` remains the reference for that).
- Online migration of stores with active older collectors; the opt-in is per
  store and requires all collectors to be upgraded.

## 7. Open questions for review

1. Is `W` enforceable at every publication path (`commit!`, `branch!`,
   `force-branch!`, pins, checkpoints, imports, secondary installs), or does
   one of them write objects long before publishing (backfills, `import-db`)?
   Those currently rely on durable checkpoints; the contract must say how
   they fit.
2. How does a transaction's store-ref check stay cheap: is "reachable from
   the parent" decidable from the transaction delta alone?
3. Which stale-mark lag is acceptable before an exact rebuild is scheduled?
