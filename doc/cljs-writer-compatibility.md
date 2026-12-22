# Embedded CLJS transactions

The local CLJS writer runs `transact!` on persistent sorted indexes and
can suspend on a missing page. Its queue owns the transaction until
evaluation succeeds or fails. A page fault resumes the pending operation.
Only a confirmed head conflict can trigger the writer's existing retry
policy. There is no writer option to select the evaluator.

The JVM, synchronous CLJS `with` and `db-with`, and the CLJS writer share
the transaction rules in `datahike.db.transaction`. The JVM compiles the
same rules to direct calls. The CLJS writer supplies read options to
index traversal, mutation and flush. A write attempt owns its pending
pages and reclamation hints. A failed attempt cannot make pages of the
original snapshot eligible for reuse.

The writer can apply ordinary `:db/add` operations directly when the
primary index reader is Konserve's native memory store. Custom readers
stay on the suspendable path, even after a write leaves a new root with
cold children. The writer still awaits transaction functions and predicate
checks before publishing.

This applies to **local transactions**. Remote writers, bulk import,
branch merges, custom operations and maintenance have separate entry
points. Synchronous APIs still need resident data or synchronous storage.
The database format, transaction channel and JavaScript Promise API are
unchanged. Creation and initialization are separate commits. A failed
`:initial-tx` reaches the caller and may leave an initialized store with
an empty database. Inspect the durable head before retrying.

## Supported operations and compatibility

| Area | Local CLJS writer |
| --- | --- |
| Updates | Adds, raw datoms, map upserts, reference-valued identities, tempids, CAS, netting and history. |
| Retraction | Facts, attributes, entities and component cascades. Incoming references require an indexed reverse lookup. |
| Schema | Renames, cardinality, indexing and backfill, uniqueness, history and derived tuples. Existing backfill permission still applies. |
| Valid time | Check the final window on every affected transaction entity, including explicit edits of the current transaction. |
| Purge | Fact, attribute, entity and history cutoff, including partial composite sources and incoming references. |
| Entity specifications | Check required attributes against the final entity, including inherited data and later retractions. JVM entity predicates remain unavailable in CLJS. |
| Extensions | Local transaction functions, installed operations, full-report predicates, preparation hooks and custom clocks. See below for reads that may suspend. |
| Storage | Plain and buffered persistent sorted indexes. Secondary schema declarations and immutable local adapters work. Durable generations, transient adapters, background index builds, secondary-only values and deprecated online GC require a different writer or configuration. |

Unsupported operations fail with `:error :transact/unsupported-async` and
`:operation` even when all pages are resident. CLJS does not instantiate
or restore JVM index adapters. A declaration alone does not build an index.

## Local functions and predicates

An existing synchronous function still returns ordinary transaction data.
A synchronous read needs resident pages or a synchronous store. If that
read fails, the writer rejects the attempt and propagates the error.
It never restarts a callback just to load a page.

For a read that may miss, define one function in a CLJC file. The macro
binds `sync?` in its body. JVM execution and synchronous CLJS `with` and
`db-with` use direct reads. The local CLJS writer awaits missing pages.

```clojure
(ns example.score
  (:require [datahike.api :as d #?@(:cljs [:include-macros true])]
            [is.simm.partial-cps.async :as pa #?@(:cljs [:include-macros true])]))

(d/def-tx-fn increment-by [db eid n]
  (let [m (pa/await (d/pull db {:selector [:score] :eid eid :sync? sync?}))]
    [[:db/add eid :score (+ (:score m) n)]]))

(defn increment! [conn eid]
  (d/transact! conn [[:db.fn/call increment-by eid 1]]))
```

For a query use the request map `(pa/await (d/q {:query q :args [db] :sync? sync?}))`.
The function sees earlier operations in this attempt. Its database handle
is valid only during the call. Do not retain it, mutate it or use it for
a nested `with`. Return additional transaction data, including nested calls.
`:db.fn/call-with-tempids` supplies the current tempid map immediately after
the database argument. An installed keyword operation resolves `:db/fn` on
the same basis. This requires a store that can retain that function value.
There is no new serialization or remote execution of closures.

For CLJS-only callbacks, `(d/async-tx-fn f)` expects `f` to return a
partial-cps expression such as `(pa/async ...)`. A direct call fails with
`:transact/async-callback`. Use `(d/async-tx-fn direct f)` to provide a
synchronous implementation too. A Promise or core.async channel is not a
partial-cps expression. An unmarked deferred result fails the transaction.

Store-level predicates registered via `datahike.tx-preds/register-tx-pred!`
receive the complete resolved report, including `:db-before`, `:db-after`
and `:datahike/tx-ops`. Throw to veto. Returning false is a successful
return under the existing contract. The local writer waits for each
predicate before publishing. Use the same macro or wrapper to await reads.
`datahike.tx-preds/delta-predicate` limits a synchronous predicate's input
to transaction data, metadata, tempids and operation kinds. The internal
exclusive-writer preparation hook receives the immutable pre-transaction
database instead of an open transaction.

Keep all callbacks free of external effects. Upsert resolution or a
confirmed head conflict can repeat an attempt on a different basis.
A callback that never settles blocks the writer queue.

## Publication and recovery

One evaluation batch can feed several commit groups. If another writer
wins the first conditional update, every unpublished descendant must
also fail or be evaluated again on a fresh head. The writer retries the
failed transactions in their original order, including after repeated
conflicts. A missing acknowledgement
is different. The write may have landed. The writer shuts down and the
caller must reconnect and inspect the head before retrying. Missing node,
schema, batch, commit record and head responses cannot produce a success
report. Fenced writes also require the new revision.

On final release the CLJS connection becomes unusable immediately.
The local writer queues transactions, loads, merges, fast-forwards and
garbage collection before their calls return. It finishes accepted work
before closing the store. A late commit cannot restore the released handle.
Await individual results to check for errors. Use
`(d/release conn {:sync? false})` to wait for cleanup.

An asynchronous reconnect to the same branch waits for cleanup. Both
this wait and the release channel report `:datahike/connection-closing`
after 60 seconds by default. A synchronous reconnect while replies are
outstanding throws `:writer-draining`. Deleting the database waits for
closing connections on all branches in the registry. After the same
timeout it logs a warning and proceeds with deletion.

## Schema transitions

Use the ordinary writer queue for schema and data. During evaluation the
writer reads the in-progress indexes directly. A check for existing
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

Keep each report together and in source order when replaying recorded
datoms. A transaction ID change after the recorded composites agree with
their sources preserves the intermediate history, even if transaction
metadata was filtered out. In a current EAVT snapshot the sources of one
tuple can have different ages. The evaluator collects them before checking
uniqueness. It releases superseded unique keys before assigning new owners.
A matching recorded composite supplies the transaction ID. Its value alone
can never create or retract a fact. Ordinary operations retain their existing
flush boundaries.

A source purge removes every matching occurrence in composite history.
Purging a referenced entity also checks former owners, even when the
source attribute no longer has history. This may scan the history of
each composite containing a reference. After component cascades finish,
surviving owners derive their new keys from the remaining source facts.
A uniqueness conflict rejects the whole attempt. Purge updates the
database hash once per removed assertion, including superseded values.

A cutoff purge compares the full temporal and current indexes in memory.
It preserves reasserted values and never follows a historical edge to delete a live child. Awaiting reads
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
fencing and head publication use the same path as other commits. The stored format is unchanged.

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

The local writer explicitly rejects `:online-gc {:enabled? true}`. This
deprecated mode is outside the compatibility target. The resident evaluator
still runs its legacy tests. Offline reachability collection and the
commit guard remain part of the safety checks.

## Running the CLJS comparisons

Use fresh Node processes for the two evaluators. From a prepared checkout,
run the following for both `compile` and `release` builds.

```sh
npx shadow-cljs release node-test
node target/out/node-test.js
node target/out/node-test.js --resident-transactor
```

CI runs `bb node-cljs-test` with the default async writer. The Node runner
submits a transaction function with separate direct and async bodies and
checks which one committed. The shared writer fixture uses `d/transact` on
the JVM and awaits `d/transact!` on CLJS. Transaction, numeric attribute
reference, tuple and upsert tests use this fixture. Tests of `d/with` and
`d/db-with` still exercise the synchronous API. Cold-index tests run the
async evaluator with a reader that requires suspension.

The test-only flag runs the resident evaluator for comparison. Explicit
operation maps still apply. In particular the deprecated online GC test always uses
the original evaluator. A separate test checks that the default refuses
online GC before modifying a database. Check the test count in both runs.

Run `bb browser-test` for the optimized browser suite. Set `CHROME_BIN`
if Karma cannot find Chrome. The IndexedDB writer test evicts a page,
rejects a speculative change and checks that the next queued CAS sees
the original value. It clears the memory tier and reopens the database
to verify the current value and history. Deletion must complete within
five seconds so that leaked IndexedDB handles fail the test.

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
throughput and cold latency. JVM evaluation remains direct.

## Regression checks

- `model-test` checks generated operations against a separate model.
  `transaction-invariants-test` asserts expected facts directly on both
  hosts. Agreement between the two evaluators alone can miss a shared bug.
- `async-transaction-test` uses cold, async-only backing reads.
  `cljs-tiered-storage-test` checks eviction and durable recovery.
- `split-batch-test` makes a peer win a conditional write and checks the
  reopened state with retries disabled and after one or two conflicts on both hosts.
- `commit-ack-test` injects closed channels and a lost response after
  publication. It also checks that a throwing connection watch cannot
  replay a committed increment. `writer-release-test` parks evaluation,
  commit and garbage collection separately and checks immediate release
  after loads and merges.

Use disposable stores for rollback tests. Reinstalling older software
cannot undo a committed write. Check JVM throughput independently of
correctness and repeat performance comparisons without competing builds.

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
by value and by cutoff. The baseline kept purged historical assertions
in its database hash. The comparison derives the expected hash change
from the asserted facts before and after those two purges. It checks
the candidate hash both live and after reopening, and compares all
physical indexes, transaction reports and other basis fields directly.
The harness installs the tuple schema separately
to keep the first-composite fix independent of the differential check.
Each run also checks a required attribute against the final entity, rejects
a subsequent retraction of that attribute and rejects a stale CAS. Neither
rejection may advance the head or alter an index. Each phase should finish
with sixteen successful configurations.

This is a deterministic regression test. It covers a single writer and
ordinary file storage. It does not simulate crashes or establish
compatibility with versions that changed Java classes or dependencies.
