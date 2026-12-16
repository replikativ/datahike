# Local writer transition

The goal is one transaction language and one local writer contract. A CLJS
transaction must be able to wait for storage at any supported read. Keep
the transaction rules in CLJC, compile the JVM path to direct calls, and
let CLJS suspend inside those rules. The writer already owns queue order
and completion. Callers should never need to select an evaluator.

## What runs today

- JVM transactions still execute directly. The shared evaluator and
  persistent sorted index code have changed. Both can change what reaches
  disk even if the commit code stays identical.
- Embedded CLJS still uses the resident evaluator by default. Tests inject
  the suspendable candidate through the existing operation map. There is
  no new writer configuration, public return type or store format.
- CLJS connection, head refresh and commit can await schema and parent
  reads. These changes also affect the ordinary writer. A rejected
  `:initial-tx` now reaches the creator. Database creation can already be
  durable when initialization fails. Reopen and inspect before retrying.
- Pure `with` and `db-with` remain synchronous. Remote writers, bulk
  import, merges, maintenance and custom operations have separate entry
  points. Passing the local `transact!` tests does not establish cold
  storage support for them.

## Coverage of the CLJS candidate

| Area | Current boundary | Evidence needed before switching |
| --- | --- | --- |
| Basic updates | Adds, overwrites, lookup refs, map upserts, tempid retries, CAS, netting and history have cold-page fixtures. | Compare reports and all current and temporal indexes across generated transaction sequences. Exercise conflicts and invalid values as well as successful writes. |
| Retraction | Fact, attribute and entity retraction can read outgoing facts and indexed incoming references, including component cascades. An unindexed reverse lookup is refused. | Verify duplicate edges, cycles, large fan-out, nested maps and cancellation during traversal. |
| Schema | Initial schema, ordinary edits, renames, cardinality checks, index backfill and removal, uniqueness and history settings have cold-page tests. The existing backfill permission still applies. | Exercise generated migration sequences, interrupted publication and large attributes on a browser store. |
| Other constraints | Tuple definitions, entity specifications and valid-time metadata remain restricted. | Cover derived tuple values, entity checks, cross-transaction windows and historical reads before lifting each guard. |
| Extension code | Transaction functions, preparation hooks, custom clocks and predicates requiring database handles cannot assume resident data. The candidate accepts explicitly marked synchronous delta predicates. | Preserve all mandatory checks. Define how callbacks obtain data, propagate errors and behave during conflict retries. A closure can capture a DB independently of its arguments. |
| Storage | Plain persistent sorted indexes with offline GC are the test target. Buffered deltas, secondary indexes, online GC and purge remain excluded. | Exercise split, merge, flush, rejection, recovery and reclamation with retained historical roots. Test each supported backend and storage configuration. |
| Publication | The normal writer awaits evaluation in queue order. Successful evaluation still has to pass predicates and durable publication. | Inject failures around every write and the head update. Reopen from a fresh process, verify ownership and fencing, and check the result delivered to each caller and listener. |

The candidate returns `:transact/unsupported-async` with an operation for
known unsupported cases, even on warm stores. Guard expanded operations
as well as the input. Every reachable storage read must either suspend or
be excluded by a tested guard. A cache hit cannot prove coverage. Never
restart a transaction on a page miss. Replaying a callback or clock read
can change its meaning.

## Schema transitions

Use the ordinary writer queue for schema and data. During evaluation the
candidate reads the in-progress indexes directly. A check for existing
data can stop at the first current row, then consult history if the current
slice was empty. Rebuilding AVET consumes current and historical AEVT in
order. Validate uniqueness on the completed current AVET. A repeated value
in an older transaction alone cannot invalidate the new constraint.

Readers of the source database must still see its old schema and indexes
after a rejection or a failed page read. The cold tests compare the old
and new indexes, including transaction IDs and polarity. The tiered writer
test evicts an AEVT root, rejects duplicate values, corrects the data,
retries and reopens the durable backend without its frontend. These tests
exercise evaluation and successful publication. Interruption during a
head update remains a separate recovery case.

## Release gates

1. **Protect existing JVM databases first.** Compare a pinned previous
   version and the candidate on copies of the same closed fixture. Check
   transaction order, tempids, schema, hash, counters, current and history
   datoms including transaction IDs and polarity. Validate each commit ID
   against its own head and parent. Read and write the result with the
   previous version, then reopen it with the candidate. Include randomized
   workloads, schema migrations, GC, concurrent writers and older stores.
2. **Keep failures isolated.** Fail a read after partial edits and reject
   a fully evaluated transaction. The old database and its reachable pages
   must survive. Check pending writes, reclamation hints and the next
   queued transaction. A failed publication may leave unreachable pages.
   A lost acknowledgement after a head update requires reconciliation
   against the durable head before any retry.
3. **Run the same corpus through both CLJS paths.** Use an async-only
   store that fails on synchronous reads. Include creation, reconnect,
   moved heads, foreign parents and closed channels. Run development and
   optimized builds, a real browser with IndexedDB and a tiered remote
   store. Account for every baseline success before changing the default.
4. **Measure and review before rollout.** Run the full JVM tests and
   paired bench-compare write workloads on a quiet machine. Measure
   optimized warm and cold CLJS separately. Review generated hot paths,
   allocation and ordering in loops that replaced reducers. Rehearse
   rollback with disposable databases. Switch the built-in local CLJS
   operation only after the compatibility checks pass.

A rollback can restore earlier code. It cannot undo an incorrect committed
write. Keep production stores out of differential experiments.

## Reproducing the JVM file comparison

Run `bash dev/transaction_compatibility.sh` from a checkout with Java
classes compiled and the baseline commit `2f105b26` available. It requires
Bash, Git, tar, cp and the Clojure CLI. The harness uses a temporary
directory and four JVMs. It archives the baseline sources, reuses the same
Java classes and dependencies, and compares both versions on copies of a
closed database. It exercises all eight combinations of history, numeric
attribute references and root fusion. Each pair also enables and removes
an index on populated data, adds uniqueness and toggles history retention.
The rejected CAS in each run is intentional. Each phase should finish with
eight successful configurations.

This is a deterministic regression test. It covers a single writer and
ordinary file storage. It does not simulate crashes or establish
compatibility with versions that changed Java classes or dependencies.
