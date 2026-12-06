# Incremental GC: retention contract

Status: draft v10, after seven review rounds and a survey of the
secondary-index providers. This page fixes **what** the incremental collector
guarantees and **what** it requires from writers and providers. Each mechanism
must name the failing schedule it prevents.

**The executable model** in `formal/gcmodel` replays those schedules. For
each rule below that names a model switch, its scenario is safe with the rule
on and loses data with it off, and the scenario's legitimate operations still
publish in some interleaving. That is evidence for those schedules, at those
sizes, not a proof of the rule in general. The oracle checks, after every
step, that:
- no class I object reachable from a retained root is deleted **or has a
  delete pending**;
- no published commit drops ancestry its parent promised.

Capture reads one key per step, intents expire, commit records are class II,
ancestry is dated against a durable retention cutoff, and root operations,
collectors and an external owner run concurrently. Every actor has its own
clock, offset from the collector's by up to `S`: objects are stamped and
windows measured on the writer's clock, ages and expiries judged on the
judge's. Branches have their own windows and marks, and introduced edges
carry floors. The capture reads the control record, and an expired arm can be
taken over by a root operation or another collector while its collector is
paused or crashed. The large scenarios run with a fingerprinted visited set
(`GCMODEL_FP=1`); the two-collector report scenario runs at clock bound 3
(26.5 million states). One scenario is a progress check, not a safety check:
a root operation takes over a crashed collector's arm, and without takeover
nothing publishes.

Not modeled yet:
- waiters;
- root records separate from registry entries;
- pointer datoms, reset, bulk installation and writer crash recovery (a
  crashed writer is a writer paused forever, which the interleavings cover
  for safety; recovery code is not modeled).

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
| commit pointer | datom of a commit-pointer attribute → commit (snapshot mode) | schema and datom |
| secondary | commit record → secondary generation → its pages in the same store | provider (section 6) |
| external | commit record → secondary generation in another store | provider; the owner of that store collects it (section 6) |
| parent | commit record → each parent commit, **with a mode** | commit record |
| literal keys | checkpoint root → the keys it lists (e.g. an import's in-flight pages) | checkpoint record |

**Traversal modes.** A commit is visited in one of two modes:
- **snapshot**: its tree, secondary, external and pointer edges;
- **ancestry**: all of that, plus each parent edge, which is then walked in the
  mode the edge itself carries.

Every other edge leads to a snapshot visit. A commit pointer retains its
target's snapshot, never its ancestry.

**A parent edge carries the mode of the handle it came from.** A branch head
carries a mode too: ancestry normally, snapshot when the branch was forked
from a snapshot root (a pin). The first commit on such a branch records its
parent edge in snapshot mode, and so does a merge that takes that branch's
head as a parent. The boundary therefore travels with the edge, through later
commits, forks and merges, and never cuts another path's ancestry: if `C` is
reached both through a snapshot edge and through a branch's own history, the
ancestry path still retains `C`'s parents. (Model: `:typed-parents`.)

Two edges to the same parent **combine to the stronger mode**: merging a
snapshot-derived branch whose head is already in the destination's own history
must not truncate that history. (Model: `:parent-join`; without it the model
finds a commit that drops ancestry its parent promised.)

**Compatibility.** The public parent-ID set (`:datahike/parents`) is unchanged;
modes are stored beside it. A legacy record without modes decodes every edge as
ancestry. Two readers become boundary-aware:
- `branch-history` stops at a snapshot edge, deduplicates by commit, and
  continues the other arms of a merge when one arm ends;
- `commit-as-db` on a commit whose snapshot was collected (its record is
  class II and can outlive its pages) fails with a specific "pruned" error
  instead of reading missing pages. It establishes readability by reading the
  record's index roots before it constructs the DB.

**Walkers upgrade modes.** In a diamond, a commit first visited as a snapshot
must still be expanded when an ancestry path reaches it later. A walker
emits each commit once, tracks the strongest mode it expanded, and expands
again on an upgrade. A reused ancestry closure is keyed by commit, mode
**and** retention cutoff.

A **retained root** is:
1. the head of every branch in `:branches`, in the head's mode;
2. a commit reachable from such a head in ancestry mode, down to the round's
   retention cutoff. A commit inside the window keeps **each** of its
   immediate parents, including every parent outside the window;
3. a registry entry (pin, checkpoint, ref) that is **present**, in the mode
   recorded in the entry (section 4 on leases).

Everything reachable from a retained root is retained, **transitively through
pointers**: a commit pointed to by a retained commit is retained, whatever its
age.

Both pointer types must be decodable from the primary indexes. A store-ref or
commit-pointer attribute stored only in a secondary index is refused. A commit
pointer requires a durable commit record (`:commit-graph? true`); a target
without one is refused rather than published.

## 1a. Retention policy and reader windows

**Per-branch windows.** Retention is configured per branch, with a default:
`{:default R, :branches {b R_b}}`. A window is a duration, or `:forever` for
opt-in full history (for example an audit branch). The round's cutoff for
branch `b` is `T₀ − R_b`; a `:forever` branch walks its whole ancestry. Each
branch has its own durable high-water mark (section 4). A registry entry
(pin, ref, checkpoint) is retained while present, and a ref walks its
ancestry under the default window. Today's single `remove-before` is the
special case of one window for all branches.

**Windows never widen through an edge.** Forking a short-window branch into a
`:forever` audit branch must not bring back history the source's window has
already released: a grandparent's page may already be in a batch. So every
coverage check of section 5 yields a **floor**, the effective cutoff at which
its witness reaches the target: for a handle, the source branch's durable mark
raised to the floor its head carries, both taken from the same
revision-bearing read as the head's commit (a later head may have moved that
floor onto an edge; model: `:bound-floor`); for a bare commit ID, the cutoff
of the walk's ancestry visit to that commit, the earliest if several roots
witness it, never merely the witnessing root's mark (model:
`:target-cutoff`). A `:forever` branch has no mark of its own, but a floor it
inherited (it was forked from a short-window branch) stays in force: its
effective cutoff is that floor, and an edge from it carries the floor on.
Only a source with neither a mark nor an inherited floor yields no floor. The introduced edge persists that floor with its mode:
a typed parent is `{commit [mode floor]}`, a ref records it beside its
target. A walk through an edge uses the later of its own cutoff and the
edge's floor, and passes that on along the edge's ancestry. An audit branch
forked from a short-window branch therefore keeps its full history from the
fork onward, and the source's window before it. Merging into an audit branch
works the same way. A commit on a head that carries a floor moves the floor
onto its parent edge, and so does every other commit-writing path, provider
generation commits included (model: `:floor-on-base`). Two edges to the same
parent join to the stronger mode, and between equal modes to the earlier
floor, since each edge is independently covered. A walker indexes its visits
by commit, mode and effective cutoff: a commit reached again at an earlier
cutoff is expanded again, in GC and in `branch-history` alike. (Model: `:edge-floor`; forking or merging a short-window
branch into a `:forever` branch otherwise deletes a grandparent's page that
the new edge reaches.)

**Reader guarantee.** A commit inside the window keeps each immediate parent,
so a commit stays retained for `R_b` after the commit that **superseded** it,
not after its own creation:

> A snapshot that was a branch head at time `t` stays fully readable at least
> until `t + R_b − (W + D + S)`, without any coordination with the collector,
> unless the branch is deleted or reset past it in the meantime.

The slack is the publication delay of section 7. The walker dates a commit by
its record's stamp, which its writer takes before the head CAS, so the
superseding commit can carry a stamp up to `W + D` older than the moment it
became head, and the collector's clock may differ from the writer's by `S`.
Choose `R_b` with that margin. The stamp the walker dates by must be taken
inside the superseding commit's publication window: a path that copies an
older stamp (today a secondary-index installation copies the old
`txInstant` into `updated-at`) would let the next round skip the parent at
once, so retention dates come from a dedicated publication stamp. A commit is
inside the window when its stamp is strictly after the cutoff, as in the
durable walker (the model's discrete `born ≥ h` is the same rule). Reading
by commit ID needs the commit record (`:commit-graph? true`), and a check
that a snapshot's roots exist does not certify a lazy read that crosses the
window's end: the guarantee is the window, not the check.

This is what makes open-ended access to commit IDs and branches possible:
- another party can hold a commit ID and read it at any time within that
  window;
- a party that needs longer takes a pin or ref, which lasts until released
  (leases end only by reaping, section 4);
- with `R_b = 0`, only the current head is retained, and a reader of a
  superseded head has no guarantee: it must pin.

A deployment chooses `R_b` to cover its slowest expected reader. Readers
never write and never take intents.

**Scheduling.** A round's cost is proportional to what changed since the
previous round, plus a traversal of retained roots in memory. Its work is
sliced, and progress persists at slice boundaries. So rounds can run at any
interval: every few minutes, hourly or daily, from the background runner
(`start-background-gc!`) as configuration. The interval trades reclamation
latency against per-round overhead, never safety. Requirements on the
interval:
- reconciliation (the full listing) runs on its own, much longer interval;
- the floor `F` must exceed `W + D + S` whatever the interval;
- reclamation of an object takes at most one interval after it becomes
  eligible.

## 2. Key classes

| Class | Examples | Deleted by the incremental collector? |
|---|---|---|
| **I. Fresh** | index nodes and secondary pages written by a fresh allocator (a new random UUID per write) | Yes, under sections 5 and 7. A key never names two objects, so a replayed delete can only hit garbage. |
| **II. Content-derived** | store-ref blobs, schema metadata, commit records, Scriptum blobs and snapshots, anything under `:crypto-hash? true` | No. A later writer can write the same key again, and Konserve deletes unconditionally. |
| **III. Mutable** | branch heads, `:branches`, the root registry and root records, the control record, collector state | Never by any sweep. |

A listed key is class I only with **allocation provenance**: fresh allocation
writes into a recognizable key namespace (for example reserved UUID bits),
enabled when a store is created. Keys without that marker are treated as
class II. The namespace is **reserved**: no other writer, legacy path or
caller-supplied key may produce a key in it, and a store-ref value inside it
is refused. A conditional delete in Konserve (delete only the incarnation that
was selected) would let class II join later.

**Adoption.** An existing store becomes collectable incrementally after a
one-time adoption pass. That pass walks the **new typed graph** of section 1,
including commit pointers into their targets' snapshots and literal checkpoint
keys, under the capture rules of section 4. Today's `gc-storage!` walker does
not follow commit pointers and must not be used for adoption.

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
- **Per mode.** A commit's snapshot closure and its ancestry closure are
  different sets. A root contributes the closure of its mode only.
- **Shared by identity.** A secondary generation, a commit named by a pointer,
  and an immutable subtree are each one closure, reused by every root that
  reaches them.
- **Checked against a full durable walk** in tests and as the fallback whenever
  a derivation step is unsupported.

**Candidates** are addresses in closures of roots that left retention, minus
the closures of all retained roots, with membership tested exactly (for an
index node, by descending each live tree along the node's key range). A
candidate that is still younger than the sweep cutoff stays in a **persisted
pending set** until it is old enough or reachable again.

**Every delete batch is decided against its own capture.** A batch contains
only candidates that are unreachable from that batch's coherent capture and
older than that batch's persisted sweep cutoff. Pending candidates are
rechecked against the current capture on every resume; a listing only
proposes candidates.

A **periodic reconciliation** lists all class I objects and proposes those
unreachable from the current capture and older than the sweep cutoff, as
candidates for a batch like any other. It catches crash orphans, half-written
root operations and anything the release-driven path missed (a checkpoint
created and released between two captures). It is the only full scan; it runs
rarely, in the background, and resumably.

## 4. Root capture

Every root source (each branch head, `:branches`, the root registry, each root
record, and the control record of section 5) has a Konserve revision, a token
minted on every write that never repeats. A capture:

1. reads the control record, `:branches` and the registry with their
   revisions, then each listed head and record with its own revision;
2. rereads every token;
3. is **coherent** when every token is unchanged. The boundary between the two
   passes is the snapshot instant. The mark walks exactly the captured bytes.

Because revisions never repeat, no chain of changes can return the state to
an identical one unnoticed (model: `:capture :revisions`; with value
comparison and without intents the ABA chain of round 2 loses a page; with
intents that schedule is already safe, so revisions are the second line of
defense there, and the only one for heads that change without an intent). A missing listed record, a
store without revisions, or an exhausted retry budget prevents the next delete,
also on resume. An absent registry is created empty once and never removed, so
its absence cannot repeat.

**Leases end only by reaping.** A registry entry retains its targets while it
is **present**, whether or not its lease has expired. Expiry only permits a
reap: a revision-conditional removal of the entry. Renewal is a
revision-conditional write, so it either lands before the reap (the entry
stays) or fails. A capture never omits a present entry because of its expiry
time: otherwise an entry omitted as expired and then renewed would retain
pages the batch already deleted. The collector reaps before it captures.
(Model: `:lease-by-presence`.)

**Cutoffs.** The retention cutoffs and the sweep cutoff are fixed at the start
of a round and persisted with its checkpoint. A **retention high-water mark**
per window (one per branch with its own window, one for the default), kept in
one revisioned record, is the durable retention cutoff. A round advances the
marks by CAS to its cutoffs **while armed, before its capture**. A capture that
then fails leaves the marks advanced, which is only conservative. Every
coverage check of section 5 that depends on ancestry (bare commit IDs, handles
in ancestry mode) validates against the durable marks, read under its intent, and the effective
cutoff of the witnessing visit becomes the introduced edge's floor (section
1a).

Advancing the mark after the capture loses data:
1. the collector captures under the new cutoff `H1`, excludes an old commit
   `C` beyond the window, selects `C`'s page, and disarms;
2. `branch!` validates bare `C` under the still-durable `H0` and publishes it
   as a head;
3. the mark advances and the delete lands. (Model: `:hwm-before-capture`.)

A round whose cutoff is behind the mark (an older round resumed after a newer
one deleted history) is abandoned and restarted with a fresh capture; it never
reinstates a wider window.

## 5. Root operations and the edge-introduction rule

### The invariant

For a delete batch `B` with capture instant `t_B` and sweep cutoff `T_B`, write
`R(t_B)` for the set retained at `t_B`. The collector maintains:

> **I(B).** At every instant after `t_B`, every **local class I** object
> reachable from a retained root, in the mode it is retained in, is in
> `R(t_B)` or was written after `T_B`.

Class II objects are outside the invariant: a blob may sit unreferenced
through a capture and gain its first store-ref afterwards, which is harmless
because no batch contains it. A class II object is still a conduit: a commit
record or other envelope can make class I objects reachable, and every class I
object newly reachable through it falls under the rule below.

`B` contains only objects outside `R(t_B)` and written before `T_B`. So under
`I(B)` no object of `B` is ever reachable again, and a delete of `B` is
harmless **whenever it lands**: after the batch, after a disarm, after a
collector takeover. No bound on delete delivery is needed. This is the
statement to prove in the formal model; review round 5 showed that the
stronger "anything newly reachable is retained or fresh" is false, because an
ordinary commit may stage a page before `t_B` and publish it after.

`I(B)` holds at `t_B` by definition. A step can break it only by making
something reachable, which happens in exactly three ways:

1. **Publishing an edge.** A head CAS, a registry write, a checkpoint update,
   a pointer datom.
2. **Reviving a root.** A renewal of an entry the capture did not retain.
3. **Adding a retention mode.** Walking a retained commit's ancestry where it
   was retained as a snapshot.

### The edge-introduction rule

> Every edge a publication introduces, and every class I object it makes newly
> reachable through fresh or class II envelopes, must be
>
> - **covered**: reachable, in the mode the new edge will be walked in, from a
>   source that is retained **at an instant inside the operation, with no
>   capture between that instant and the publication landing**; or
> - **fresh**: written by this operation within its window (section 7).

Coverage by a retained source implies membership in `R(t_B) ∪ written after
T_B` by `I(B)`, for every batch whose capture precedes that instant. No
capture falls between that instant and the landing, so every later capture
sees the publication itself. Freshness implies "written after `T_B`" under the
timing assumption. Each operation below is an instance of the rule.

**Ordinary commits** need no coordination, provided the writer's cached state
is bound to the fenced bytes. The head's mode and branch incarnation come from
the same revision-bearing read as its revision, **also when the commit ID is
unchanged**. Today's reload reuses the cached DB when the commit ID matches,
and stamps it with the new revision. After a delete and re-creation from a
pin at the same commit, that would publish an ancestry edge the new head never
had.

For an ordinary commit the source is the parent, which is
the branch head at the instant of the head CAS, so the CAS itself supplies
the "no capture between" condition. Inherited pages are covered by the parent
in the parent's own mode. New pages are fresh. The rule therefore requires:
- head fencing on every writer, with no unconditional head writes;
- the fresh allocator with its freelist disabled;
- no reuse of a page or generation the parent does not name (section 6).

Branch deletion writes the branch's head key, so a commit racing it fails its
head CAS instead of being acknowledged on a withdrawn branch.

**Root operations** introduce edges whose source is not the destination head:
- fork, branch reset, any commit with an **explicit parent** (`merge!`, a
  parent passed to `transact`);
- pin, ref, checkpoint creation and update;
- a commit that adds a pointer its parent does not name directly.

Such an operation registers an **intent** on the control record before it
reads its source, and clears it after its publication lands.

**A source read must be coherent.** Concurrent intents exclude captures, not
each other. So a handle is read like a capture:
1. the branch head with its revision;
2. the branch list;
3. the head's revision again.

The mode is bound to exactly those head bytes. A registry entry and its
separate record are read the same way. Without the reread, the operation can
read a stale head left under a withdrawn name. Another operation then
re-creates the name, the list read sees the name, and the stale commit is
published, although an earlier batch selected its pages. (Model:
`:coherent-source`. Today `delete-branch!` only unregisters the name and leaves
the head.) The collector
captures only while no intent is registered, and the control record's revision
is part of the capture. So no capture instant falls inside an operation. An
operation writes its objects first and the edge that makes them reachable
last, so a crash leaves only unreachable objects, which reconciliation finds.

**What counts as coverage, per operation:**

| Operation | Introduced edge | Covered when |
|---|---|---|
| fork from a branch or root | new head → source commit | the source is retained; the new head takes the **source's mode** |
| merge, explicit parent | parent edge → source head | the source is named by a **handle** (a branch name resolved to its head, or a root ID), and the edge takes the handle's mode. Model: `:typed-parents` |
| bare commit ID as parent | parent edge in ancestry mode | the ID's **ancestry closure** is retained, not merely the commit: it is reached in ancestry mode from a retained root, found by a walk of the commit graph only. A commit retained only as a snapshot (a pin) is refused, so `branch!` and `merge!` keep accepting bare IDs that are in some retained branch's history. Model: `:same-mode` |
| pin, ref | entry → commit | the source is retained, and the entry's mode is **at most the source's mode**: a ref created from a snapshot pin is a snapshot. Model: `:mode-monotone` |
| checkpoint update | entry → each listed key | each key is fresh, staged by this build within its window, or covered in snapshot mode. Existence of the key proves nothing. Model: `:key-proof` |
| branch reset (`force-branch!`) | head → a **new** commit record built from a DB value and caller parents | the DB value came from a retained handle, and its trees and generations are those of the handle's commit or fresh; **each** supplied parent passes the explicit-parent row above and is **resolved to an immutable commit ID, mode and effective floor** before serialization (today a parent like `:db` is stored as the keyword, so it silently follows that branch). A bare value is refused |
| bulk installation (import) | head → a commit with installed trees | the destination head's floor, read with its fenced revision, moves onto the base edge as for any commit; the trees' pages are fresh and checkpoint-covered, **and** every typed edge in the installed datoms, including temporal datoms, passes its own row: a commit-pointer datom names a target through a handle or a pointer in a retained source |
| root record write | registry entry → record → targets | a record key is fresh per incarnation, or replaced only by a revision-fenced write of the same incarnation. Writing a record is itself a publication when its entry already exists, so it takes the intent and passes the rows above. Caller-supplied commit-shaped records are validated edge by edge |
| commit pointer | datom → target commit (snapshot) | the parent has a datom **of a commit-pointer attribute** with that value (typed direct proof), or the target is given as a handle on the root-operation path. A store-ref datom with the same UUID proves nothing |
| store-ref | datom → blob | blobs are class II and never deleted incrementally, so a first store-ref needs no proof. A fresh-allocated blob would need a checkpoint from upload to publication |
| provider generation | commit → generation | the parent commit names that generation, or the generation is fresh (section 6). Reusing a sealed generation the parent does not name is refused. |

**Withdrawals need no intent.** Root release, branch deletion and reaping
only shrink retention; they change a revision, so a capture they overlap is
incoherent and retries. (Model: withdrawals take no intent in the full rules.)

**The collector is armed only for the capture.** It arms by a CAS that finds
no live intent, captures, and disarms. It computes and issues the batch
unarmed: by `I(B)`, root operations after the capture are harmless. A root
operation therefore waits for at most **one capture**, never for a batch.
(Model: `:arm-spans :capture`.)

**Intents expire.** An intent records its owner's epoch and a stamp. Its
window starts at the intent CAS, not at its first staged write (model:
`:window-from-intent`; otherwise an operation that validated its source,
paused past expiry, and then staged and published within `W` publishes a
source the collector has since deleted): the operation checks, on its own clock,
that at most `W` has passed before its final publication, or it discards its
staged objects, re-registers and revalidates its source. The collector treats
an intent as expired after `W + D + S` on its clock, and may then arm over it.
Any publication of that operation has landed by then, or it will fail its
window check. Without the `S` margin, an operation whose clock runs behind the
collector's has its intent dropped while its publication is still in flight
(model: `:skew-margin`). A crashed collector's arm carries a stamp and expires
the same way; root operations and other collectors may take over an expired
arm. A takeover is safe without timing, because a batch's capture either
finished before the takeover or is incoherent: the capture reads the control
record first, must find its own arm there, and rereads its revision with the
other tokens. A collector that finds its arm gone abandons the round, and it
disarms only by a CAS on its arm's revision, so a late collector never
releases another's arm (model: `:capture-control`, `:arm-takeover`). A
collector paused past its arm's expiry, then resumed after a fork took the arm
over and its source pin was released, otherwise captures a coherent state
between the fork's validation and its landing.

**Fairness.** A root operation that finds the collector armed writes a
**waiter** into the control record. The collector does not arm again while a
waiter whose operation registered no intent yet is younger than `W`.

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
  a store-wide sweep deferral (#1267). A failed checkpoint update invalidates
  the staging proof: the build aborts rather than warning and publishing.
  Secondary backfill and the AVET backfill coordinator protect their private
  **output** pages durably by a checkpoint through installation, not only
  their input by a pin and their output by a process-local guard. Until they
  do, those paths keep the store-wide build deferral.

**Physical-page invariant.** Every class I page newly named by a commit is
inherited from the generation its parent names, freshly written within the
window, or covered by a validated checkpoint through publication. This holds
for index nodes by construction. A provider that cannot guarantee it for a
generation must rebuild the generation. Taking the root-operation path does
not help: an intent excludes captures, but it proves no provenance. Generation
markers, as Stratum and Scriptum expose them today, are not such a proof.

**External generations.** A commit that publishes a generation in another
store takes a **durable hold** on it in that store before the generation's first
write. The hold is released only when Datahike has published a retention report
whose capture started after the publication landed. After each coherent capture
the collector publishes the retained external generations per external store, in
a record with a revision and the capture's start. A report is installed **by CAS
over an older capture epoch only**, also on recovery. Otherwise this schedule
loses a generation:
1. a collector captures, then pauses before reporting;
2. a newer collector reports the new generation, and its hold is released;
3. the first collector installs its stale report.

(Model: `:report-epoch`.)

**Ordering across stores.** The model orders publications, capture starts and
external writes on one global revision sequence. Real stores have per-key
tokens only, so the implementation needs explicit witnesses:
- a **monotone capture epoch** in Datahike's store, sampled after the head
  publication is acknowledged; the hold stays until a report from a strictly
  later epoch;
- a **store-local ordering witness** in the external store, so the owner can
  tell writes after its hold read from writes before it.

External deletion stays disabled until both exist.

The owner's collector:
1. reads the holds;
2. reads the latest report;
3. deletes only generations that are absent from the report, are not held, and
   were written before its read of the holds.

A seal time does not replace the hold. Suppose a generation is sealed before a
capture, the capture misses it because the head does not name it yet, and the
head names it afterwards. Nothing orders that generation against the report
(#1266). (Model: `:ext-hold`.)

**No native collection of a shared store.** A provider's own collector
refuses a store it does not exclusively own (stratum#45, scriptum#9).

No provider page may point at Datahike objects.

## 7. Timing assumption

The sweep cutoff of a round is `T₀ − F`, taken on the collector's write clock
before its capture, where `F` is the floor. Every publication starts a window
at its first write, or at its intent CAS for a root operation. This covers
staging steps of long builds and root operations. Before publishing, it checks
its elapsed time on its own clock. Past `W` it discards the staged objects and
restages (and revalidates, for a root operation).

> **Assumption:** `W + D + S < F`. The model shows the bound is tight:
> with `W = D = S = 1`, `F = 4` is safe and `F = 3` lets a writer whose clock
> runs `S` behind the collector's lose its staged node. `D` bounds the delay from passing the window
> check to the publication landing (pauses, storage latency, retries). `S`
> bounds the difference between any writer's clock and the collector's,
> including forward steps of the collector's clock, since Konserve stamps
> writes with `max(wall clock, previous stamp)`.

Defaults keep `F` in hours and `W` in seconds to minutes, as Iceberg's
`olderThan` and Delta's `VACUUM` retention do. A deployment that cannot accept
the assumption collects in its exclusive writer's process, where the safe point
is exact.

**Long builds** (`import-db`, bulk index builds, secondary backfills) keep
their staged objects inside a registered checkpoint. Each staging step lands in
the checkpoint within `W` of its first write. The final commit holds the
checkpoint as its source through head publication. A build whose checkpoint
cannot be registered aborts.

## 8. What the collector guarantees

- **Safety:** after any completed or interrupted step, every object reachable
  from a retained root still exists, under sections 2–7.
- **Liveness, weak:** an unreachable class I object older than the floor is
  eventually deleted while collection keeps being scheduled and coherent
  captures succeed. An exact reconciliation runs at least once per configured
  interval, also on an idle store.
- **Crash tolerance:** a resumed round reuses its persisted cutoffs and its
  batch membership, rechecked against its own capture, and never deletes what
  the interrupted run would not have deleted from that capture. A round that
  restarts with a fresh capture may legitimately select different garbage,
  since roots may have been withdrawn in between.
- **Writers:** ordinary commits read and write no collector state, take no
  locks and add only the window check. Root operations, which are rare, take
  the control record and wait for at most one capture.

## 9. Cost budgets

| Operation | Budget |
|---|---|
| Round after sparse edits | ∝ pages changed since the last round |
| Round with nothing changed | ∝ number of roots (the capture), no index reads |
| Root withdrawal | ∝ that root's private closure |
| Sweep | ∝ garbage produced; no store listing in steady state |
| Orphan discovery | full listing, rare, background, resumable |
| Writer, GC idle or active | p99 unchanged within noise |
| Root operation during collection | waits at most one capture |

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
6. `renew!` accepts a present entry after its expiry, while readers already
   treat it as gone; a concurrent full GC can omit it and then see it renewed.
7. A `:ref` created from a pin keeps the commit's parent edges, while the pin
   strips them, so the ref retains ancestry the pin never protected.
8. `root!` accepts a caller-chosen ID and record; for an existing ID it
   overwrites the live record before the registry write, and `set-record!`
   replaces a live record independently.
9. Secondary backfill protects its output pages only with a process-local
   guard, so a collector in another process can sweep them before the
   backfill publishes.

10. `force-branch!` stores caller parents such as `:db` as keywords in
    `:datahike/parents`, so the stored parent follows that branch later;
    resetting a withdrawn name registers it before replacing its old head.
11. The AVET backfill coordinator checks its source pin but protects its
    output pages only with a process-local guard.

## 11. Out of scope for the prototype

- Class II collection (needs a conditional delete in Konserve).
- Exactness without a timing bound: the fixed-round prototype on
  `formal/gc-publication` remains the reference for that.
- Online migration of stores with older collectors still running.

## 12. Implementation order

Each step is safe on its own; deletion comes last.

1. **Shadow collector.** A read-only typed walker and revision capture. On an
   opt-in test store, compare each derived per-root closure and each proposed
   batch with a full durable walk. Missing records, unknown decoders or an
   incomplete capture invalidate the comparison. Ships before any writer
   change. Status: `datahike.gc.incremental`, compared root by root with the
   durable walker on seeded random histories; persistent-set only; captures
   by value propose nothing. Open before step 5: store-ref slices reread old
   AEVT leaves per new commit (cache store-refs per leaf address), external
   generations are not yet compared, and the building-head sweep deferral of
   `gc-storage!` is not reproduced.
2. **Store-format gate.** New stores only, with `:commit-graph? true`: a
   reader holding a superseded head is promised its window (section 1a), and
   without the parent's immutable record the walk stops at the head and a
   replaced page becomes garbage at once. A reserved fresh namespace, no
   freelist reuse. Legacy full sweeps, online GC and provider-native deletion
   on shared stores are excluded. Every writer and collector entry point
   checks the gate.
3. **Fenced heads and typed parents.** Fence every head write and bind branch
   registration and withdrawal to a head incarnation. Store parent IDs with
   modes and floors (section 1a), join to the stronger mode, upgrade readers,
   and bind cached writer
   state to the fenced bytes. Start the ordinary writer's window at its first
   physical write, including provider preparation. Test the incarnation race:
   pause `delete-branch!` after its tombstone, recreate and register the name,
   then resume the old unregister; it must not withdraw the new incarnation.
   `commit-as-db` cannot certify a snapshot by its roots: a fused root can
   outlive a pruned child page. Opening succeeds whenever the record exists,
   and the first read of a missing page raises the `pruned` error; test it
   with a fused root over a deleted leaf.
4. **Intents and coherent sources.** Intent and arm epochs, coherent source
   reads, and advancing the cutoff before the capture. Cover fork, reset,
   explicit parents, pointer introduction, registry-record writes, import and
   both backfills. Fence release, renewal and replacement by incarnation.
   Operations whose publication path does not yet satisfy section 5 are
   disabled on gated stores.
5. **Local class I deletion.** Persist cutoffs and batch identity, keep
   deferred candidates apart from issued deletes, recheck candidates per
   capture, and route reconciliation through the same batch path. External
   deletion and adoption of existing stores follow independently.

## 13. First proof target

Local safety of one arbitrary accepted batch, on a ghost graph:
- **State:**
  - allocated identities, each with an immutable class and birth stamp;
  - typed edges;
  - a set of physically present objects;
  - mode-bearing roots;
  - a monotone retention cutoff `H`;
  - staged publications carrying source witnesses.
- **`L(s)`:** exact local class I reachability at `H(s)`. Deletion changes
  only physical presence, so it cannot hide a counterexample from `L`.
- **Steps:**
  - fresh allocation and staging;
  - withdrawal and cutoff advancement;
  - fenced publication, which must carry, for every newly reachable class I
    identity, either a witness of prior reachability in a sufficient mode
    within the capture interval, or an operation-owned fresh write within the
    window;
  - delayed or repeated delivery of deletes of `B`.
- **Theorem:** at a coherent capture `c`, freeze `R = L(c)` and the sweep
  cutoff `T`, and choose any `B ⊆ {x ∈ I | x ∉ R ∧ born(x) < T}`. Then every
  later state satisfies `L(s) ⊆ R ∪ {x ∈ I | born(x) > T}`, so `B ∩ L(s) = ∅`
  at selection, issue, replay and landing.

Coherent capture, witness validity and the clock bound are separate
refinement obligations for later proofs. Konserve, provider reports and the
correctness of closure diffs stay out of this first theorem.

**Status: proved** in `formal/ib/src/gcproof/ib.clj`, kernel-checked by
Ansatz (`cd formal/ib && clojure -M:check`). The ghost graph is a fixed edge
function with typed edges (ref, snapshot parent, ancestry parent) and birth
stamps; liveness is an inductive `Reach` under the state's seeds and cutoff;
a trace is indexed from the capture. The edge-introduction rule enters as
two hypotheses: every seed of state `k+1` was reachable in its mode at some
state `j ≤ k` since the capture, or is staged fresh; every edge out of a
staged object leads to a staged object or to something reachable in the
edge's mode since the capture. Withdrawals satisfy it with `j = k`, ordinary
commits through their parent (the head they replaced), root operations
through their validated source. `batch-never-reachable` concludes that a
member of `B` (unreachable at the capture, `born ≤ T`) is unreachable in
every later state. The theorem uses `born ≤ T` for the batch, matching the
collector's `age ≥ F`. Cutoffs are discrete there and in the model: a
commit is kept when `born ≥ h`, where `h` is the contract's cutoff plus one
tick (the contract and the durable walker keep a stamp strictly after the
cutoff); captures and coverage checks use the same conversion, and no cutoff
is `h = 0` after shifting all stamps above zero.

Refinement obligations beyond the edge-introduction rule itself: the ghost
graph is immutable, so a root record rewritten in place (a checkpoint whose
targets change under one key) is modeled as a new identity per revision, or
its validated targets are projected into seeds directly; and one edge
function cannot carry both a snapshot pointer and an ancestry parent to the
same commit, so such a commit is split into a parent edge and a pointer
through an intermediate identity.

`formal/ib/src/gcproof/ib_floors.clj` generalizes it to the setting of
section 1a and the model's v11 walk: visits are (object, mode, effective
cutoff), seeds carry their own cutoffs, an ancestry parent edge raises the
cutoff to its floor, an ancestry visit implies a snapshot visit, and a
witness may dominate (any visit for a snapshot need, an ancestry visit at an
earlier or equal cutoff for an ancestry need). Edges out of staged objects may
also lead to class II leaves, which covers a fresh commit's first store-ref
to an old blob. `batch-never-visited` is the same conclusion for class I
objects.
