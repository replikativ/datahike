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
- CLJS connection, head refresh and commit can await schema, parent
  and buffered index reads. These changes also affect the ordinary writer. A rejected
  `:initial-tx` now reaches the creator. Database creation can already be
  durable when initialization fails. Reopen and inspect before retrying.
- Pure `with` and `db-with` remain synchronous. Remote writers, bulk
  import, merges, maintenance and custom operations have separate entry
  points. Passing the local `transact!` tests does not establish cold
  storage support for them.

## Coverage of the CLJS candidate

| Area | Current boundary | Evidence needed before switching |
| --- | --- | --- |
| Basic updates | Raw datom additions and retractions, adds, overwrites, lookup refs, map upserts, tempid retries, CAS, netting and history have cold-page fixtures. | Compare reports and all current and temporal indexes across generated transaction sequences. Exercise conflicts and invalid values as well as successful writes. |
| Retraction | Fact, attribute and entity retraction can read outgoing facts and indexed incoming references, including component cascades. An unindexed reverse lookup is refused. | Verify duplicate edges, cycles, large fan-out, nested maps and cancellation during traversal. |
| Schema | Initial schema, ordinary edits, renames, cardinality checks, index backfill and removal, uniqueness and history settings have cold-page tests. The existing backfill permission still applies. | Exercise generated migration sequences, interrupted publication and large attributes on a browser store. |
| Tuples | Cold tests exercise derived identities, reference lookup, upsert, uniqueness and changes to source fields. | Exercise generated changes to composite keys and rollback after a late conflict. |
| Valid time | Validate the final window even when changing an earlier transaction. Both endpoints can require storage reads. | Test conflicts between writers editing the same window. |
| Purge | Fact, attribute, entity and history cutoff operations can read cold indexes. Partial purges of tuple sources are refused. | Decide how to remove values from derived identities and their history. Measure memory on large histories. |
| Entity specifications | Required attributes are checked against the final entity, including inherited values and later retractions. Entity predicates are refused. | Exercise checks across conflict retries. Define a callback contract before enabling predicates. |
| Extension code | Transaction functions, preparation hooks, custom clocks and predicates requiring database handles cannot assume resident data. The candidate accepts explicitly marked synchronous delta predicates. | Preserve all mandatory checks. Define how callbacks obtain data, propagate errors and behave during conflict retries. A closure can capture a DB independently of its arguments. |
| Storage | Persistent sorted indexes support plain and buffered commits. Secondary indexes are still refused. Online GC is deprecated and outside the port. | Exercise split, merge, flush, rejection, recovery and reclamation with retained historical roots. Test each supported backend and storage configuration. |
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

## Tuple and history boundaries

When the first composite is declared and populated in one transaction,
both evaluators now flush its derived value before the next operation.
A lookup reference later in that transaction can use the new identity.
The baseline could finish with an unflushed tuple. The regression asserts
the expected value independently of the baseline.

Purge bypasses ordinary retractions. In the resident evaluator, purging
one source can leave that value in a surviving composite, including a
unique key. The same issue occurs when purging the target of a reference
used in another entity’s composite. The CLJS candidate rejects those
cases with `:transact/unsupported-async` and operation
`:partial-tuple-purge`. It can purge a complete entity with its own
tuples if no incoming reference is a tuple source. The resident behavior
remains an open issue.

A cutoff purge compares the full temporal and current indexes in memory.
It preserves reasserted values and current component links. Awaiting reads
does not bound memory or physically erase retained snapshots. A tiered
test evicts a temporal root, stages a purge and then rejects an invalid
window. It reopens the file backend directly before and after a successful
retry, checking history, the valid-time edit and a changed composite key.

## Buffered CLJS commits

A `:diff-buf-size` above zero lets a branch carry changes relative to a
stored child. A merge can put the combined changes over budget. Persisting
the branch may then require reading an unchanged child, applying its
changes and writing a replacement. This can happen after the transaction
has passed validation.

The local CLJS writer awaits that read inside the ordinary commit guard.
The flush stages nodes in a private buffer and adds them to the commit
only after all primary indexes have finished. Root fusion, hashing,
fencing and head publication use the same path as other commits. The
stored format and the JVM writer are unchanged.

Persistent Sorted Set updates branch addresses in place during a flush.
For buffered durable stores, the CLJS writer waits for each commit before
evaluating another transaction. This applies to shared and exclusive
ownership and to both CLJS evaluators. It limits throughput on queued
workloads. Other stores retain their existing batching policy. A commit
failure shuts down the writer. Reopen and inspect the durable head
before retrying.

The recovery test parks a child read during a merge, queues another
write, then fails the read. It checks both callers, the pending writes
and reclamation hints, the reopened contents and the result of retrying
on a fresh connection. A second test checks all six fused roots on the
file backend of a tiered store.

The candidate explicitly rejects `:online-gc {:enabled? true}`. This
deprecated mode is outside the compatibility target. The original writer
still runs its legacy tests. Offline reachability collection and the
commit guard remain part of the safety checks.

## Running the CLJS comparisons

Use fresh Node processes for the two evaluators. From a prepared checkout,
run the following for both `compile` and `release` builds.

```sh
npx shadow-cljs release node-test
node target/out/node-test.js
node target/out/node-test.js --async-transactor
```

The flag belongs to the test runner. It replaces the default local
`transact!` operation before the suite starts. Explicit operation maps
still apply. In particular the deprecated online GC test always uses
the original evaluator. A separate test checks that the candidate refuses
online GC before modifying a database. Check the test count in both runs.

The browser writer test needs a Konserve checkout that closes IndexedDB
handles on `release-store`. Version 0.9.418 leaves them open, blocking
database deletion. Run `clojure -T:build javac` in that checkout, then
`bash dev/indexeddb_writer.sh ../konserve` from Datahike, adjusting the
path as needed. Set `CHROME_BIN` if Karma cannot find Chrome. The test
evicts a page, rejects a speculative change, verifies the next queued
CAS, clears the memory tier and reopens to read both current and historical
values. A timeout on database deletion fails the test. Include the namespace
in the normal browser build once the fixed dependency is pinned.

## JVM scheduling

The JVM and CLJS share the transaction rules. On the JVM, `transact!`
enqueues work and returns a handle. The local writer evaluates an attempt
directly inside a core.async go block. A blocking read or user callback
can therefore occupy a dispatcher thread even when the caller runs on a
virtual thread.

One possible JVM change is to run the entire evaluation on a virtual
thread and park the writer until it finishes. Keep index operations direct,
preserve dynamic bindings and exception delivery, and retain one ordered
evaluation per writer. Before adopting this, test queue termination, writer
ownership changes, journal capture, background index builds and both warm
throughput and cold latency. The current JVM writer does not change.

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
closed database. It exercises all sixteen combinations of history,
numeric attribute references, root fusion and buffered writes. Each pair
also enables and removes an index on populated data, adds uniqueness,
toggles history retention and updates a composite identity via lookup.
History configurations also edit an existing valid-time window and purge
by value and by cutoff. The harness installs the tuple schema separately
to keep the first-composite fix independent of the differential check.
Each run also checks a required attribute against the final entity, rejects
a subsequent retraction of that attribute and rejects a stale CAS. Neither
rejection may advance the head or alter an index. Each phase should finish
with sixteen successful configurations.

This is a deterministic regression test. It covers a single writer and
ordinary file storage. It does not simulate crashes or establish
compatibility with versions that changed Java classes or dependencies.
