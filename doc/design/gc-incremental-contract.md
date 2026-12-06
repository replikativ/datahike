# Incremental GC: retention contract

Status: draft v5, after four review rounds and a survey of the secondary-index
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
| parent | commit record → each parent commit, including explicit merge and reset parents | commit record |
| literal keys | checkpoint root → the keys it lists (e.g. an import's in-flight pages) | checkpoint record |

A **retained root** is:
1. the head of every branch in `:branches`;
2. a commit reachable from such a head through the commit graph, down to the
   round's retention cutoff;
3. a durable root (pin, checkpoint, ref) whose lease has not expired, plus the
   reap grace.

Everything reachable from a retained root is retained, **transitively through
pointers**: a commit pointed to by a retained commit is retained, whatever its
age. The retention boundary is the one the current walker uses: a commit inside
the window keeps its first parent outside the window.

Both pointer types must be decodable from the primary indexes. A store-ref or
commit-pointer attribute stored only in a secondary index is refused. A commit
pointer requires a durable commit record (`:commit-graph? true`).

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
**by the collector**, never by a writer, and always **exactly**:

- **From durable edges.** A commit's closure follows from its parent's by an
  index diff over both durable edge sets, so a changed child that still
  cold-reads from its old diff-buffer anchor keeps that anchor, and roots
  inlined into the commit (fused roots) are seeded from the record.
- **Never by subtracting an edge's target.** Removing one pointer to `T` does
  not remove `closure(T)`: another datom, another root or an ancestor may still
  reach it. Membership is decided against all current edges.
- **Shared by identity.** A secondary generation, a commit named by a pointer,
  and an immutable subtree are each one closure, reused by every root that
  reaches them.
- **Checked against a full durable walk** in tests and as the fallback whenever
  a derivation step is unsupported.

**Candidates** are addresses in closures of roots that left retention, minus
the closures of all retained roots, with membership tested exactly (for an
index node, by descending each live tree along the node's key range). A
candidate that is still younger than the floor stays in a **persisted pending
set** until it is old enough or reachable again; pending candidates are
rechecked against the current capture on every resume.

A **periodic reconciliation** lists all class I objects and deletes those
unreachable from the current capture and older than the floor. It catches
crash orphans and anything the release-driven path missed (a checkpoint created
and released between two captures). It is the only full scan; it runs rarely,
in the background, and resumably.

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

- fork, branch reset, branch deletion, and any commit with an **explicit
  parent** (`merge!`, a parent UUID passed to `transact`);
- pin, ref, checkpoint creation and update, root release;
- a commit that **adds a pointer** to something its parent does not reach
  directly (below).

Root operations and the collector's destructive phase exclude each other
through **one control record** with a revision:

- A root operation registers an intent (a CAS on the control record), reads and
  validates its source, writes its objects first and the pointer that makes
  them reachable last, then clears the intent. A partial operation therefore
  leaves only unreachable objects, never a visible half state.
- The collector arms a delete batch by a CAS that finds no intent, takes a
  coherent capture while armed, computes the batch, deletes, then disarms. An
  intent registered after the arm loses its CAS and retries after the disarm.
  Neither side waits while holding the record, so there is no deadlock; a
  collector arms again only after a pending intent was given a turn, so a root
  operation waits at most one batch.
- Intents and armed batches carry the registering process's epoch and expire
  at the floor, under the timing assumption of section 7. An operation that
  finds its intent expired restarts from source validation.

**The key safety argument.** A batch only names objects unreachable from a
capture taken with no root operation in flight. After it, a valid root
operation can make reachable only objects retained in that capture or written
fresh after it. Neither is in the batch. So a delete is harmless whenever it
lands, including after collector takeover, and no bound on delete delivery is
needed. This is the first statement to prove in the formal model.

**Ordinary commits** (no explicit parents, no new pointers) never touch the
control record. Branch deletion also writes the branch's head key, so a commit
racing it fails its head CAS instead of being acknowledged on a withdrawn
branch.

**Pointer targets.** A commit may add a pointer, with no coordination, only to
a target its parent already names **directly**: a datom of a pointer attribute
in the parent with that value, found by an indexed lookup (pointer attributes
must be indexed). Anything else, including a target reachable only through
another pointer or through ancestry, must be given as a **handle**: a branch
name, resolved to its head at publication, or a pin ID. That commit takes the
root-operation path. A bare commit ID is refused, even if its bytes still
exist. A branch created from a pin records that pin's commit as its ancestry
boundary, which persists across its later commits.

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
  with a revision and its capture instant. The owner's collector retains that
  set **plus every generation sealed after the capture instant**, so a
  generation published after the last report is never swept before a later
  report decides it (#1266).
- **No native collection of a shared store.** A provider's own collector
  refuses a store it does not exclusively own (stratum#45, scriptum#9).

No provider page may point at Datahike objects.

**Physical-page invariant.** Every class I page newly named by an ordinary
commit is inherited from its fenced parent, freshly written within the window,
or covered by a validated checkpoint through publication. This holds for index
nodes by construction. A provider must guarantee it for its generation, or
the commit naming that generation takes the root-operation path. Incremental
mode requires the fresh-key allocator with its freelist disabled, and head
fencing on every writer (no unconditional head writes).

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
