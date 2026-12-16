# ADR-006 — Suspendable reads on embedded ClojureScript

## Status

Proposed for the experimental read API.

## Context

An immutable database can have a resident schema and index roots while a
Konserve backend holds the leaves in IndexedDB or a remote object store.
A page miss can occur during a seek, between chunks, in a lookup reference
or while following an edge in a pull. A variadic Datalog query can also
receive arbitrary maps as data. Inferring read options from a trailing
argument would change the meaning of existing queries.

## Decision

Select the execution mode on the outer request map for `q`, `pull` or
`pull-many`. Embedded CLJS accepts `:sync? false` and returns a partial-cps
expression. Starting it supplies the two continuations and a fresh execution
scope. The embedded JS adapter settles its existing Promise. Direct CLJS
and JVM callers keep their ordinary return values. Nested database
expressions inherit the enclosing mode.

Keep database views in charge of visibility and index implementations in
charge of physical reads. The CLJS options arities of `IIndex` support both
read modes. Share the logical planner, tuple operations, result shaping,
pull frame machine and recursive traversal. Keep specialized direct
cursor loops where suspending them would add costs to resident queries.
A suspendable driver can expand a fused operation into scans and joins.
When a plan cannot run this way, select the relational resolver before
execution. A failed storage read must propagate without retrying the whole
query through a different evaluator.

## Alternatives considered

* Replicating every page before the first read retains fully synchronous
  execution but ties startup cost and browser residency to the database size.
* A separate asynchronous query language or evaluator would duplicate the
  semantics of joins, rule scope, lookup equality and pull recursion.
* Making all callers await every operation would change existing direct
  contracts and put suspension machinery on the JVM's critical path.

## Consequences

An asynchronous request may complete inline. Blocking synchronous storage
probes remain possible when a backend offers them. Dynamic query bindings
must be restored across resumptions. Cancellation is cooperative and an
outstanding request can finish after the deadline. Callers keep the
snapshot's storage available until completion.

The [supported surface](../cljs-support.md#suspendable-reads-experimental)
documents current exclusions. The [read-cost harness](../../benchmark/read-cost.md)
compares the same requests across resident and cold stores. Cross-host
tests compare direct and suspendable results, with the planner both enabled
and disabled. Transaction evaluation and snapshot retention during garbage
collection remain separate decisions.
