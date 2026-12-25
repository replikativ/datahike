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

### Where the two modes meet

* `source-clause-body` interprets a source-qualified clause once the
  source is known. Its head determines whether the body is a rule,
  logical clause, pattern or binding. In CLJS, `execute/call-kind` lets
  validation and execution agree on which calls can read a database.
  Classification never invokes the user's function.
* The planner chooses a driving scan and merge order for an entity
  group. `plan/relation-ops` keeps the group for a driver that can fuse
  it, or emits the same scan and ordered merges separately for a driver
  that needs to suspend between reads. In either case attached predicates
  run once, after the group binds their inputs. Both modes share the
  translation between lookup inputs and scan slots.
* A CLJS query context carries one execution scope. It restores the
  resolver, planner setting, cancellation, resource limits and optional
  route observer when work resumes. Storage receives only the read options.
  A nested query can choose its own plan under the same policy.

For example, a recursive rule that follows ordinary edges can use the
planned fixpoint. A rule that calls a database function such as `get-else` can
instead require the relational resolver. Choose the route before running
the physical operations. A failed storage read must propagate without
retrying the whole query through a different evaluator.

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
