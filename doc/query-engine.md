# Compiled Query Engine

Datahike's query planner plans and executes Datalog queries using a fused scan+merge strategy over B-tree indices. For multi-clause entity joins it can be significantly faster than the relational (base) engine. **It is enabled by default.**

The planner runs for *eligible* queries (a single primary DB or temporal wrapper, non-stats); everything else — multi-source disjoint joins, nested temporal wrappers, stats — falls back to the relational engine. That engine is therefore a permanent fallback, not "legacy". The planner produces identical results to it for all supported query shapes.

## Disabling the planner

The planner is on by default. To run every query through the relational engine, set the environment variable before starting your JVM:

```bash
DATAHIKE_QUERY_PLANNER=false clj -M:dev
```

Or bind the dynamic var at runtime:

```clojure
(require '[datahike.query :as dq])

;; Disable for a specific query
(binding [dq/*disable-planner* true]
  (d/q '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]] @conn))

;; Disable globally (for the current thread)
(alter-var-root #'dq/*disable-planner* (constantly true))
```

## Performance

The compiled planner makes Datahike competitive with — and on most read-heavy
shapes faster than — embedded Datalog/temporal databases. The tables below are from
the in-repo cross-database suite (`benchmark.datascript-bench`) on a 20,000-entity
dataset, all times **wall-clock milliseconds, lower is better**, Datahike running the
compiled planner (the default).

> **Methodology / caveats.** Single machine, single run, query-result cache disabled,
> JIT pre-warmed; Datalevin 0.10.18, Datomic Peer 1.0.7387. Results are bit-for-bit
> identical across engines (verified by row count on every shape). These are
> *directional, reproducible* numbers from the bundled suite, not a controlled
> multi-run study — reproduce them yourself with the commands at the end of this
> section.

### Queries (vs Datalevin and Datomic)

Datahike wins 9 of 15 shapes; Datalevin edges it on simple multi-clause selections
and the non-recursive rule — cases where both are already fast (well under a few ms).

| Query | Datahike | Datalevin | Datomic |
|---|---:|---:|---:|
| simple lookup `[?e :name "Ivan"]` | **0.13** | 0.69 | 5.2 |
| two-clause join (name + age) | 0.62 | **0.56** | 8.8 |
| three clauses (reversed order) | 0.63 | **0.31** | 12.7 |
| value join (shared `?age`) | **7.9** | 231 | 217 |
| predicate `salary > ?min` | **1.5** | 2.5 | 19.6 |
| NOT negation | **3.8** | 148 | 49.6 |
| OR-join (name or name + age) | **5.5** | 228 | 70.7 |
| NOT-join | **6.0** | 146 | 47.8 |
| 5-clause entity merge | **2.4** | 2.9 | 138 |
| non-recursive rule | 3.6 | **2.5** | 8.3 |

### Cross-entity joins (vs Datalevin and Datomic)

Datahike wins every join shape, often decisively.

| Join | Datahike | Datalevin | Datomic |
|---|---:|---:|---:|
| ref join, 1 dept → people | **0.18** | 4.4 | 3.3 |
| ref join, 10 depts → people | **1.2** | 8.9 | 6.0 |
| ref join + predicate | **1.8** | 15.8 | 9.5 |
| 3-hop chain (person → dept → division) | **30.5** | 73.2 | 94.5 |
| selective (salary > 90k → dept) | **4.3** | 20.5 | 22.0 |

### Recursive rules (vs Datalevin and Datomic)

Datahike wins long chains; Datalevin wins the very-wide fan-out trees.

| Rule | Datahike | Datalevin | Datomic |
|---|---:|---:|---:|
| wide tree 3×3 | **0.23** | 1.2 | 5.3 |
| wide tree 7×3 | 23.4 | **13.1** | 163.7 |
| chain 10×3 | **0.34** | 1.5 | 5.7 |
| chain 30×5 | **3.3** | 5.7 | 64.2 |

### Temporal: as-of / history (vs Datomic)

Datahike wins all 9 temporal shapes — including the multi-clause history join, after
the temporal-merge cursor fast path (it cursor-drives the entity-group merge in one
pass instead of one index seek per entity).

| Temporal query | Datahike | Datomic |
|---|---:|---:|
| current: name = Ivan | **0.13** | 5.0 |
| current: name + age | **0.54** | 8.8 |
| as-of: name + age | **4.9** | 9.8 |
| as-of: name + age + sex | **6.4** | 13.5 |
| history: all names | **4.8** | 6.6 |
| history: age + tx | **7.3** | 13.4 |
| history: name + age join | **16.2** | 40.2 |
| history: retracted ages | **1.5** | 5.0 |

### Aggregates

PSS-based aggregates (the default) are mid-pack; with the **stratum** columnar
secondary index they are the fastest measured (10–50× the alternatives) because the
planner pushes the aggregate to native columnar storage.

| Aggregate | Datahike (PSS) | Datahike + stratum | Datalevin | Datomic |
|---|---:|---:|---:|---:|
| avg salary | 2.0 | **0.27** | 11.7 | 22.8 |
| avg + count by sex | 32.8 | **0.54** | 9.5 | 57.6 |
| avg / min / max (filtered) | 3.2 | **0.98** | 5.6 | 48.2 |
| avg salary > 50k by sex | 29.7 | **0.43** | 4.4 | 35.2 |
| avg salary by sex × name | 36.7 | **0.45** | 15.2 | 101.5 |
| variance + stddev + median | 8.1 | **4.9** | 12.0 | 55.7 |

(See [secondary-indices.md](secondary-indices.md) for the stratum index.)

### Writes

The planner is a read-path optimization and does not change write throughput. On bulk
insert (20k entities) Datahike is roughly on par with Datalevin and behind Datomic's
in-memory peer — the write path is not the focus of this suite, so those numbers are
not tracked here.

### Reproducing these numbers

```bash
# Full cross-database suite (Datahike vs Datalevin vs Datomic)
clj -M:bench-compare -m benchmark.datascript-bench all
# Or a single category: queries | writes | rules | aggregates | temporal | joins
clj -M:bench-compare -m benchmark.datascript-bench temporal

# Planner-vs-base-engine regression gate (CI): asserts the planner is never
# more than 2x slower than the relational engine on historically-tricky shapes.
clj -M:bench-compare -m benchmark.planner-regression --assert
```

### Reporting slow queries

**If a query is unexpectedly slow, please [open an issue](https://github.com/replikativ/datahike/issues).**

We hold ourselves to a simple standard: on the same data, a supported query should not
be meaningfully slower in Datahike than in any comparable database — and never slower
than Datahike's own relational fallback. Performance isn't Datahike's headline feature
(durable immutable history, time travel, flexible storage backends and distribution are),
but we take it seriously and treat a significant slowdown against *any* baseline as a bug
to fix, not a limitation to document. If you can show another database — Datalog, SQL,
document, anything — answering the same query faster on the same dataset, that is exactly
the kind of issue we want to see.

Two cases especially worth a report:

- a query **markedly slower with the planner on than off** — compare directly:
  ```clojure
  (require '[datahike.query :as dq])
  (time (d/q my-query @conn))                                       ;; planner (default)
  (time (binding [dq/*disable-planner* true] (d/q my-query @conn))) ;; relational fallback
  ```
  If the fallback is much faster, that is a planner regression.
- a query whose latency is far out of line with a comparable shape in the tables above,
  or with another database on the same data.

Include `(d/explain my-query @conn)` (the plan — see below), the schema for the attributes
involved, rough dataset size, and your timings. A reproducible case with a synthetic
dataset is ideal but not required.

## Architecture

### Required rule inputs

In `(reach [?from] ?to)`, the argument vector marks a required prefix.
A call to `(reach ?root ?node)` can run once the caller supplies `?root`
through a literal, an input binding, or another clause. A pattern inside
`reach` that mentions `?from` constrains that value. It cannot supply
the caller’s missing input. All branches of a rule share the same input
positions, even when their local parameter names differ.

Both engines use the same positional parameters for substitution. The
relational resolver defers a call with unavailable inputs. The planner
carries those input variables on the physical rule operation so ordering
and execution can enforce the declaration. Rules with ordinary heads keep
their existing scheduling heuristics.

A recursive rule can also need an argument without declaring it: it computes
with it, as in `[(dec ?budget) ?rest]`, or passes it on without ever finding a
value for it. The planner infers such arguments from the rule bodies and runs
the clauses that bind them first.

### Aggregates in rule heads

A parameter of a rule head can be an aggregate:

```clojure
[(callers ?f (count ?g)) [?g :calls ?f]]
```

The other parameters say what belongs together, so `(callers ?f ?n)` has one row for
each `?f`. All branches of a rule aggregate the same parameter in the same way. The
aggregates are `min`, `max`, `sum`, `count`, `count-distinct`, `avg`, `median`,
`variance`, `stddev` and `distinct`.

As in `:find`, an aggregate is over the distinct rows of the other parameters and
its own variable, so two calls that both cost 3 count once in
`(cost ?f (sum ?c))`. A rule head has no `:with` to keep them apart, so make such a sum
in the `:find` of the query. There is no row for a group without rows: nobody has 0 callers.

`min` and `max` also work inside of a recursion. This gives the shortest distances,
also in a graph with circles:

```clojure
[(dist ?a ?b (min ?km)) [?r :from ?a] [?r :to ?b] [?r :km ?km]]
[(dist ?a ?b (min ?km)) (dist ?a ?x ?so-far) [?r :from ?x] [?r :to ?b] [?r :km ?more]
                        [(+ ?so-far ?more) ?km]]
```

Only the best row of a group is kept, and only an improvement leads to more work.
Vectors of one length compare by their first element, then by the second. So a rule
can carry along what belongs to the best row, such as the stop before the last:
`(way ?a ?b (min ?t))` with `[(vector ?km ?x) ?t]`. The recursion takes the distance
out again with `[(identity ?t) [?km _]]`, if all these vectors are made by `vector` with
the same number of arguments: a shorter vector is less than any longer one.

While the recursion runs, a value can still get better. What is made of it then has
to get better as well, or the answer would keep what followed from the old value. So
inside of its own recursion, the value may

- go through `+`, `inc`, `dec`, `-` (as what is subtracted from), `*` and `/` with a
  literal that is not negative, `quot`, `identity`, `vector`, `long` or `double`
- be compared with `<` or `<=` for `min`, with `>` or `>=` for `max`
- end in an aggregate of the same kind

Anything else fails with `:query/unstratified-aggregate`, as does a recursion through
`count` or another aggregate that needs all rows. Rules outside of the recursion
can use the values in any way. An aggregate over rows that depend on their own negation,
like the won positions of a game, fails with `:query/unstratified-negation`.

A circle whose costs are negative has no shortest way, and the query does not end. Give
it a `:timeout` if the data may have one.

### Ident bindings

A query binding carries the value used by ordinary predicates and projection.
A pattern compares that value in the context of its source and slot. For
example, a keyword in an entity slot resolves through that database view's
`:db/ident`. The same keyword in an ordinary value slot compares as data.
An explicitly numeric binding retains numeric equality across sources.

Attribute positions compare ids: a keyword selects the attribute it names.
Projection keeps the value that established the binding: a scan that first
binds an attribute returns its id, and a caller-supplied value remains what the
caller supplied. A comparison of an attribute bound by a scan with a keyword,
like `[(= ?a :name)]`, can never hold and is refused
(`:query/attribute-compared-with-name`); join `[?a :db/ident ?name]` and compare
`?name`.

For a single three-position pattern with a fixed keyword attribute on an
ordinary database, the compiled relation executor can keep ident and lookup-ref
input rows intact. For example, if `:color/red` names entity `100`, the JVM
scan can use one index key for both inputs. The join still sees two input rows
and can project each original value with its associated columns.

When an input row binds both `?a` and `?v` in `[?e ?a ?v]`, the attribute
in that row determines how the scan and join compare its value. For example,
`[:color :color/red]` can select a reference while `[:db/ident :color/red]`
selects a stored keyword. A single scan can consume both rows and project
`?v` as `:color/red` for each match.

An ordinary named function call with literal arguments supplies a binding to its
conjunction. Evaluation uses the ordinary function evaluator, before the
conjunction's scans, so a scan cannot overwrite a keyword binding with a
source-local id. At the top level, the planner receives the realized input
relations, and independent query components share those relations. For a
nested conjunction containing such a binding, the planner uses the relational
path. External-engine operators can consume the current relation even when all
explicit arguments are literals. Their declared output columns identify entity ids. `explain` can list these binding expressions without evaluating them.

A cached query form can supply an argument directly to a function. Cache
hits must therefore preserve observable properties of embedded values,
including the sign of floating zero and the comparator of a sorted
collection. For example, two singleton sorted sets containing `1` can
produce opposite iteration orders after `(conj s 2)`. On the JVM,
`(int? x)` also distinguishes `1` from `1N`. A scalar `:in` binding can
supply either integer to the same physical plan when the function consumes
the argument as data. For an unqualified call such as `(kind ?n 1 ?v)`, the planner
can also bind the embedded argument per execution. This applies to direct clauses in
the query and in reached rule bodies on the default source when every branch
of the called rule consists of ordinary, unqualified function or predicate
clauses with no source arguments. The rule expansion still binds each
argument at its original position. The cached plan identifies that position,
and the execution context supplies the value.

In a default-source query made up of patterns and ordinary calls,
`[(vector ?age 1) ?out]` and `[(vector ?age 1N) ?out]` also share a
physical plan. The fused and relation executors bind the current arguments
before visiting the rows. This applies inside `and`, `not` and `not-join`.
Range predicates retain their literal bounds for index selection and selectivity
estimates. A scope that can expose producer arguments to a namespaced
function's cost model retains those concrete arguments during planning.

A source-qualified rule call such as `($archive named ?name)` expands in
the invoking database. Its compiled subplan inherits that source through
unqualified calls in the rule body. A database passed explicitly to a function still names its own
source. Each qualified pattern, compound clause, and rule call selects its own
planning database. The compiler uses that database for attribute references,
index selection, and estimates, including when the scope contains no rule.
A collection source has no database schema or index statistics. Physical
operators keep source names so execution reads the supplied snapshots.
The plan cache distinguishes source schemas, ident mappings and resolved rule bodies. An explicit qualifier on a nested rule applies to that call. The
remaining clauses continue in the caller’s source. A recursive rule
whose body calls rules of another source uses the relational evaluator.

A literal rule argument retains its value in ordinary function calls. Planning traces each parameter through forwarded
rule calls to the patterns that consume it. When those uses agree on both
the source and the slot, the compiler resolves the literal in the consuming
source and includes the result in the plan cache key. When two sources
interpret the same literal, or a function also needs its original value,
the relational engine can resolve it separately at each use.

A source-qualified `or-join` can still be planned. Each pattern in its
branches resolves literal lookup refs against the source for that pattern.
The entity slot accepts both `[:uid "a"]` and `(:uid "a")`. Planning
resolves that slot against the current source before consulting the plan cache.
Reachable rule bodies use the same resolution, so their plan keys include
the resolved constants. An input also used as ordinary data retains its
original value for that use.

A branch such as `[[:uid "a"]]` tests whether the entity named by that
lookup ref exists. Two lookup refs in the entity and attribute positions
also form one pattern. To group ambiguous clauses explicitly, write
`(and [:joe :db/ident])`.

An entity scan can establish a numeric binding. A later ordinary keyword
comparison still compares that numeric value as data. Conversely, a keyword
already supplied by a stored value or function can name an entity in a
subsequent pattern. The tested Datomic cases distinguish these orders. The
literal binding path applies to explicit inputs and leaves the order of
row-dependent computations to the normal clause resolver.

For a flat conjunction of supported scalar function bindings and fixed-attribute
patterns on the default database, the planner can preserve binding order by
assigning runnable clauses to stages before grouping scans. A function whose
arguments are unbound waits until the next pass. Independent scans can share
a stage and the planner can fuse them, select the cheapest index driver, and
reorder remaining operations within the stage. A late filter on an established
entity can run before a function. A late scan that may multiply the input rows
stays after it. A competing function output
and entity scan occupy different stages, so the next stage receives the
established binding. The same stages handle a stored keyword that a later entity
or ref pattern consumes. Reading the keyword first preserves it for projection.
Reading the entity first establishes its numeric id, which can miss when
compared to a stored keyword.

A rule or disjunction can use the cost planner for ordinary entity joins.
When a function produces an ident inside a branch, order can matter both inside
that branch and after its result joins the parent. Nested plans currently receive
the bound variable names without the binding stages or slot information that
established them. These comparisons use the relational evaluator. A named-source
comparison also needs the database of the consuming pattern, since one ident can
name different entity ids in two databases.

The planner can execute ordinary entity joins on either index. The direct
fused executor uses persistent-set point lookups and forward cursors.
Hitchhiker-tree executes those joins through the planner's relation path.
Both backends support exact two-component prefix lookups in EAVT, AEVT, and AVET.

### Planning and execution

The query planner is a multi-phase compiler that transforms Datalog queries into fused B-tree scan plans:

```
Query Text
    │
    ▼
┌─────────────────────────────────────────┐
│ analyze.cljc: Classify where-clauses    │
│   patterns, predicates, functions,      │
│   OR/NOT branches, rule calls           │
└─────────────────────┬───────────────────┘
                      │ classified clause-info records
                      ▼
┌─────────────────────────────────────────┐
│ logical.cljc: Build logical IR          │
│   Group by entity-var → LEntityJoin     │
│   Fold NOT → anti-scans                 │
│   OR → LUnion, rules → LRuleCall        │
│   Output: unordered bag of IR nodes     │
└─────────────────────┬───────────────────┘
                      │ LogicalPlan
                      ▼
┌─────────────────────────────────────────┐
│ lower.cljc: Lower to physical plan      │
│   Pushdown predicates → index bounds    │
│   Select indices (EAVT/AEVT/AVET)       │
│   DP merge ordering within groups       │
│   Pipeline annotation (fused path)      │
│   Inter-group join detection            │
│   Cost ordering (one cost model)        │
│   Output: ordered ops with pipelines    │
└─────────────────────┬───────────────────┘
                      │ plan map {:ops [...] :pipeline ...}
                      ▼
┌─────────────────────────────────────────┐
│ execute.cljc: Execute plan              │
│   Fused scan+merge (no intermediates)   │
│   Hash-probe value joins (multi-group)  │
│   Adaptive fn placement, post-filter    │
│   Project to find-vars                  │
│   fixpoint.cljc: recursive rules        │
└─────────────────────────────────────────┘
```

### Planning Primitives (plan.cljc, estimate.cljc)

The core optimization logic lives in plan.cljc as reusable primitives, called by the lowering pass:

- **Index selection** (`plan-pattern-op`) — Chooses EAVT, AEVT, or AVET per pattern based on which components are ground
- **DP merge ordering** (`dp-order-fuse-ops`) — For N patterns on the same entity, finds the optimal (scan, merge₁, merge₂, ...) ordering using a short-circuit AND cost model: `merge-cost / (1 - pass-rate)`
- **Entity group assembly** (`assemble-entity-group`) — Combines DP ordering, anti-merge selectivity sorting, cardinality estimation, and pipeline annotation into a single entity-group op
- **Inter-group join detection** (`detect-inter-group-joins`) — Finds shared variables between entity groups for hash-probe value joins
- **Inter-group ordering** (`dp-order-groups`) — Bitmask DP over entity-groups/pattern-scans, minimizing total intermediate join cardinality (Σ rows). Falls back to greedy (GOO) above `dp-group-threshold` (16) groups.
- **Cost-based operation ordering** (`order-plan-ops`) — Runs the inter-group DP, then greedily interleaves the non-group ops (functions, predicates, OR/NOT, rules) by **one cost model** — `cost = rows × per-unit` — subject to the hard readiness constraint (a consumer can't precede the producer of its inputs).

Cardinality estimation (estimate.cljc) uses two techniques:

1. **Count-slice** (O(log n)) — Counts datoms in an index range without scanning. Used for pattern cardinality: `[?e :name ?v]` → count all `:name` datoms; `[42 :name ?v]` → 1 for card-one.
2. **Sample-based selectivity** — For predicates, samples 64 datoms from the relevant index slice, applies the predicate, and computes the pass rate. Falls back to operator-based heuristics (`=` → 0.1, `>` → 0.33, etc.) when sampling isn't possible.

These feed a single `{var → cardinality}` map that the orderer threads through the join graph. The map is seeded from **three sources** (`source-cards` in plan.cljc), all reduced to the same shape:

- **Pattern** — attribute stats (above).
- **Function bind** — a function's `:datahike/output-cardinality` (see *Function cost model* below), so a downstream join on the bind's output is bounded by it.
- **`:in` input** — the binding's *shape*: a scalar/tuple seeds card 1, a collection/relation `[?x ...]` / `[[?a ?b]]` seeds a real multi-row default rather than 1.

A cached plan records the index counts used to estimate pattern sizes. On a new
source snapshot, the planner checks those counts before reusing the plan. It
replans when the larger count is at least 16 and at least four times the
smaller count, in either direction. Each comparison uses the counts from
compilation, so a series of small writes can eventually trigger a replan.
Repeated queries on the same marked snapshot skip the checks. Validation does
not repeat value sampling, so a change in the distribution of unindexed values
within a constant-size attribute can still go undetected.

### Function cost model (plan.cljc)

A function bind `[(f ?g $ ?x) [?n ...]]` can carry metadata the planner reads via `(meta (resolve fn-sym))`. This is the general mechanism graph algorithms use, and **any user function can opt in** by carrying the same keys:

- **`:datahike/output-cardinality`** — how many rows the bind produces (a number, or `(fn [ctx])`). Feeds the `{var → card}` map as the function `source-card`, so a downstream join on the output is bounded (e.g. a reachability result bounds the join by node count, not the whole attribute).
- **`:datahike/cost`** — per-invocation cost (a number, or `(fn [ctx])`). With it, `op-cost = invocations × per-call`; without it a function costs 1 (ordered eagerly).

Both can be *computed from the inputs*: a graph passed as `?g` is resolved back to its underlying edge attribute through **provenance** (`?g → (attr-graph :follows) → :follows`, descending `undirected`/`reverse`/`filtered`/`subgraph` wrappers), so a cost fn can read the graph's `[V E]`. The graph algorithms use this for complexity tiers (linear `V+E`, log-linear `E·log V`, quadratic `V·E`, iterative `k·(V+E)`), memoized per `(attr, db-version)`. When the graph isn't statically resolvable (weighted/multi/query graphs), both fall back to safe defaults.

There is **one cost** for every op: `cost = rows × per-unit` (scans: `rows × 1`; functions: `invocations × per-call`; predicates: 0). The three quantities for a function are distinct: *output cardinality* (a property of the function, feeds downstream), *per-call cost* (a property of the function), and *invocation count* (NOT a property of the function — it's the relation cardinality at the function's position, propagated through the joins). What the static cost cannot know — whether a join will *expand* or *reduce* a function's input — is corrected at execution time (see *Adaptive function placement*).

### Logical IR (ir.cljc, logical.cljc)

The logical IR is an algebraic representation of what to compute, with no physical decisions. Each where-clause maps to a typed record:

| IR Node | Source | Description |
|---------|--------|-------------|
| `LScan` | `[?e :attr ?v]` | Single data pattern with clause, free vars, optional source |
| `LEntityJoin` | Multiple patterns on same `?e` | Groups scans + anti-scans on the same entity variable |
| `LFilter` | `[(pred ?x ?y)]` | Predicate with function symbol and args |
| `LBind` | `[(fn ?x) ?y]` | Function binding producing output variable(s) |
| `LUnion` | `(or ...)` / `(or-join ...)` | OR branches, each a sub-plan |
| `LAntiJoin` | `(not ...)` / `(not-join ...)` | Negation with optional explicit join-vars |
| `LRuleCall` | Rule call | Expanded to a union, or evaluated by `fixpoint.cljc` if the rule is recursive |
| `LPassthrough` | Unsupported clause | Fallback to legacy engine |

`build-logical-plan` in logical.cljc:
1. Classifies each where-clause into clause-info records (via analyze.cljc)
2. Groups `LScan` nodes by entity variable into `LEntityJoin` records
3. Folds simple NOT clauses into entity groups as anti-scans (when the NOT has a single data pattern whose entity-var already has a scan group)
4. Remaining NOTs become standalone `LAntiJoin` nodes
5. Returns a `LogicalPlan` — an **unordered** bag of IR nodes (ordering is a physical decision)

### Lowering (lower.cljc)

The `lower` function converts a `LogicalPlan` into a physical plan map by calling the planning primitives:

1. **Pushdown detection** — Predicates like `[(> ?age 50)]` are pushed down to narrow the index slice bounds, eliminating rows before they enter the merge pipeline
2. **Per-node lowering** — Each IR node is converted to physical ops via the appropriate plan.cljc primitive
3. **Merge-lost predicate recovery** — Pushdown predicates that land on merge-ops (where they can't be applied) are restored as standalone filter ops
4. **Group-attached predicates** — Predicates whose free-var args are a subset of exactly one entity group's vars are attached to that group (`:attached-preds`). These are evaluated during or immediately after that group's execution, avoiding the global wide-tuple post-filter penalty. Predicates with variable fn-syms, source symbols, or non-scalar bindings are excluded (via `post-op-direct-eligible?`).
5. **Pipeline annotation** — Pre-computes the fused execution path as a `PPipeline` record, eliminating runtime dispatch

The lowering pass exploits the IR's explicit grouping structure: the logical IR groups patterns by entity-var (`LEntityJoin`) and keeps predicates as separate `LFilter` nodes, so lowering can analyze variable dependencies and attach predicates to their owning group — a decision the flat classified-clause list couldn't support.

### Pipeline DSL (ir.cljc)

Each entity group's `PPipeline` is a sequence of typed step records that describe exactly how to execute the fused scan:

```
PIndexScan(:eavt, ground-attr?)
  → PGroundFilter(check-e?, check-v?, pushdown-bounds)
  → PProbeFilter(field=:entity or :value)          [multi-group only]
  → PSortedMerge / PPerCursorMerge / PCardManyMerge
  → PEmitTuple(n-find-vars)
```

Fused execution paths:
- **`:scan-only`** — No merges, single pattern
- **`:sorted-merge`** — All merges card-one, uses B-tree cursors for O(log n) lookupGE
- **`:per-cursor-merge`** — Mixed cardinalities, per-cursor merge strategy
- **`:card-many-merge`** — Hash-based merge for many-cardinality attributes

### IR-Level Optimizations

The logical IR enables optimization passes that reason over the full query structure to make globally better decisions than the flat classified-clause list could support.

**Implemented:**

1. **Group-attached predicates** — Predicates whose input vars belong to a single entity group are attached to that group at lowering time and evaluated during group execution, not as global post-filters. This eliminates the wide-tuple penalty for single-group queries with predicates and reduces probe-set size in multi-group queries by filtering producers before the join.

2. **Multi-group find-var propagation** — The producer builds a `HashMap<probe-value → List<tuple>>` (probe-map) instead of a scalar `HashSet`. The consumer looks up producer values during tuple combination, enabling find-vars from any group. Queries like `[:find ?n1 ?n2 :where [?e :name ?n1] [?e :friend ?f] [?f :name ?n2]]` now use the fused scan path instead of falling back to the Relation engine.

**Planned:**

1. **Cross-group predicate placement** — Predicates on value-join variables (e.g., `[(> ?salary 50000)]` where `?salary` joins two entity groups) can be pushed into the producer group at IR level, reducing the probe-set size before the consumer group ever executes. Currently these are applied as post-filters on the final result list.

2. **3+ group probe-chain planning** — The current probe-map propagation supports 2-group plans. For 3+ groups, an IR-level planner could thread values through intermediate probe-maps, choosing producer/consumer roles by cost.

## How Execution Works

### Executor selection and fallback

**An executor may decline a plan before it starts executing it. Once execution
starts, the executor owns the result or the error.** Selection can inspect the
plan, input bindings, index capabilities and resource limits. For example, a
fused join that requires a PSS forward cursor can decline a Hitchhiker-tree
index before opening a scan. The planner can then run the join over relations.

Lowering propagates the first unsupported operator through disjunctions,
negations, rule bodies and ordered stages. Before executing a component,
engine selection checks its whole plan. A declined component runs on the
relational engine with the original input bindings. An empty branch is a
completed result and participates in the disjunction normally.

Reading rows or invoking a user predicate commits the executor to that path.
A scan that finds zero rows has completed successfully. An index failure, an
exception propagated by a predicate, a cancellation or a resource-limit error
must reach the caller. Retrying the query on another executor can invoke the
same predicate twice and even turn its first exception into a successful answer.

The fused relation executor checks the index before scanning and propagates
execution errors. The columnar aggregate path still catches execution errors
and can retry. The secondary-index aggregate path
can also read filter rows before deciding whether it supports a predicate.
These are known gaps in enforcement of this contract.

### Fused Scan+Merge (execute.cljc)

For the common case of multiple clauses on the same entity (`[?e :name ?n] [?e :age ?a]`), the engine:

1. **Scans** the lowest-cardinality attribute in the chosen index (e.g., AEVT on `:name`)
2. For each entity found, **merges** via `seekGE` lookups in other attributes' index ranges — no intermediate Relations, no hash-joining
3. **Projects** directly into the output set or QueryResult array

This avoids the dominant cost of the legacy engine: creating and hash-joining intermediate Relation tuples.

### Multi-Group Value Joins

When a query has patterns on different entity variables joined by a shared value (`[?e :friend ?f] [?f :name ?n]`), the engine:

1. Executes the **producer** group (lower cardinality) first
2. If the producer has find-vars not available from the consumer, builds a **probe-map** (`HashMap<join-var → List<producer-tuples>>`) that carries producer values forward. Otherwise, builds a scalar **probe-set** (`HashSet` of join-var values).
3. Executes the **consumer** group, filtering during scan to only entities whose join-var value appears in the probe-set
4. When a probe-map is present, **combines** consumer tuples with producer values: for each consumer tuple, looks up the probe-var in the map and merges producer find-var values into the output tuple. Handles card-many (one probe-value → multiple producer tuples) by emitting multiple combined tuples.

### Post-Processing Pipeline

Group-attached predicates are evaluated during or immediately after their owning group's execution, avoiding the global post-filter path. When a plan has *remaining* predicates or functions (cross-group predicates, variable fn-syms, or functions), the engine emits wide tuples (all group vars), then:

1. **Post-filter** — Applies remaining predicates in-place, compacting the result list
2. **Post-apply** — Evaluates functions, extending tuples with output vars (or filtering on already-bound vars)
3. **Project** — Narrows wide tuples to find-vars only

### Adaptive function placement (probe-and-sink)

Whether a join *expands* or *reduces* a function's input is a matter of data correlation/skew — invisible to per-attribute statistics, so no static cost model can place an expensive function correctly relative to such a join in general. The executor measures it instead, but only for functions that declare `:datahike/cost` (so ordinary queries pay nothing):

- **Sink** (at a function op) — if a row-*reducing* join on the function's input is still ahead in the plan, run it first, so the function then runs on fewer rows.
- **Hoist** (at a group op) — if the group would *expand* a pending downstream function's input, run the function first, so it isn't applied to the blown-up relation.

The decision uses a single index probe to get the *exact* post-join cardinality, then reorders the remaining ops (a one-shot `:probed?` flag prevents re-probing). Together they place each expensive function on its minimal input — after reducing joins, before expanding ones. Worked examples are the cost oracles in `test/datahike/test/experimental/graph_cost_oracle.clj` (FILTER/EXPAND/JOINFN/SINK/MUTUAL), which assert the optimal invocation counts.

### Recursive rules (fixpoint.cljc)

A call of a recursive rule is evaluated bottom-up, driven by what the call asks
for. It runs in two steps.

**The rules are rewritten for the call** (`fixpoint/program.cljc`):

- A constant that the recursion passes on unchanged moves into the rules.
  `(reach 10 ?y)` becomes a rule of one argument.
- An argument that changes along the recursion gets a relation of the values
  that were asked for, and the rule is evaluated for those only (magic sets).
  The values can come from a constant, or from the rows that the query already
  has for the variable. So `[?f :defines ?d] (reach ?f ?x)` starts from the `?f`
  that define `?d`. Rules that a recursion calls are asked for what it has found,
  if that started from a known value, but with one column of values only: pairs
  can be more than the rows of the rule. Otherwise the rule is computed in full.
- Where the recursion only changes the known argument, as in
  `(reach ?x ?y) :- [?x :edge ?z] (reach ?z ?y)`, the values that were asked for
  lead straight to the answers, and pairs of nodes in between are not derived. The same
  goes for such a call with a constant in the body of another rule.

**The program runs to a fixpoint** (`fixpoint.cljc`): in every round a rule reads
only what the round before has added (semi-naive evaluation). Values are
numbered, so rows are integers. A large relation with few keys is kept as one bit
set per key. The joins of a branch are ordered by the work of all their steps,
and anew as the relations grow.

A rule reads the database by key until that has cost as much as reading the whole
attribute, and then reads the attribute. The total is at most about twice the
better choice, without an estimate that has to be right. In the same way, a part
of a rule body that does not change during the recursion gets a relation of its
own, but only once the rule has read about as much as that costs. Where a body
compares a value with a number or string, as in `[?e :ts ?t] [(< ?t 20)]`, only that
range is read if the attribute has an index and its schema gives it a number or string
type. An index of mixed types is not in the order of `<`.

**Functions.** To do little work, the engine calls a function as soon as its arguments
are known, and it may compute a rule for more than was asked. So a function can get a
value that another clause excludes, as text for `inc` in
`[?x :kind :number] [?x :value ?v] [(inc ?v) ?n]`. If a function throws, the call is
evaluated again more carefully: only for what is asked, and with functions called after the
clauses that are written before them. Only if that throws as well does the query fail.

**Programs of many rules.** Where rules with several arguments call each other, a
call with known arguments can reach a rule in many ways: by its first argument, by
its second, by both. If these are more than two, and one already knows a part of what
another knows, only that one is used. Even so, the questions can lead nearly
everywhere, and then cost more than all answers. So once such a run has taken longer
than it takes to read the facts, a run that asks for nothing starts and takes turns with
it, and the first one that is done answers. The total is at most about three times the
better choice. The run that asks for nothing ends if it holds too many rows for the
heap. It does not start for a database that is read asynchronously, because it would
load all the facts.

A rule that is not recursive but calls the same recursion more than once, directly or
through others, is evaluated in the same way, so the recursion runs once.

The body of a recursive rule can hold any clause: patterns with an open
attribute, a transaction or another source, `or`, `not`, functions with one or
several results, database functions such as `get-else`, and calls of rules on
another source.

**Negation.** A rule may negate a rule of its own recursion:

```clojure
[(win ?a) [?a :move ?b] (not (win ?b))]
```

The answer is the well-founded one. A position wins if it has a move to one that
loses, and a circle is no problem as long as other moves decide it. If the facts
leave an answer open, as for two positions whose only moves lead to each other,
the query fails with `:query/unstratified-negation`.

**Aggregates.** Within its recursion, a rule with `min` or `max` in the head keeps one
value per group, and replaces it by a better one. The delta of a round is the groups
that improved. For other aggregates, the rows of the body become a relation of their
own, which is complete before the groups are made. The rewriting for known arguments
stays the same, except that a value to compare the aggregate with is looked at last.

**Limits.** A rule that computes new values, like `[(inc ?n) ?m]`, can go on
forever. Give it a condition that ends it, or the query a `:timeout`.

**Threads (JVM).** One call uses one thread. Binding
`datahike.query.fixpoint/*threads*` to a higher number lets large recursions use
more. It is *experimental* and pays off from some hundred thousand derived rows.

ClojureScript runs the same code, with 32 bits instead of 64 in a word of a bit set
and without threads. Where pages have to be read asynchronously, a rule notes the
keys that it lacks, they are read together, and the rule runs again. The rows and
the joins are in `fixpoint/kernel.cljc`, the arrays below them, where the platforms
differ, in `fixpoint/arrays.cljc`.

### Recursive rules in the relational engine

The planner uses this path only for what the fixpoint does not support:

- arguments that nothing binds, and symbols as arguments
- arrays and NaN among the values
- columns that hold equal values of different appearance, like `1.0M` and
  `1.00M`, because an answer has to show each as it is (integers of different
  classes, like `7` and `7N`, count as the same)
- an ident or a lookup ref in a rule call that the rule uses both as an entity and
  as a value, also in a predicate

On circular data this path may not end for a rule that calls itself inside a
`not`, or that computes new values. A rule that calls itself inside an `or` is
written out to one branch per combination of alternatives, so many of them in one
rule are slow here.

For a recursive group whose rules call each other directly, the relational solver keeps a table for each requested rule and its bound
arguments. A call starts the rule branches once and subscribes to their answers.
For example, in `(reach ?x ?z) [?z :edge ?y]`, each new `?z` resumes the edge
lookup. A branch can issue another call as soon as its required inputs are
available. Evaluation finishes when the work list is empty, including on cyclic
graphs with finitely many demands and answers. Each invocation owns its tables
in the scope of the caller's data source. The relational engine checks the
dependencies reachable from the invoked rule. Both engines use the same
stack-safe strongly connected component analysis.

Matching a rule argument uses relational equality. Sharing work and publishing
answers also have to preserve the values that later query functions can
observe. For example, `(str ?amount)` distinguishes decimal scales, and a
literal array can select a particular row in a JVM collection source. The
tables use query-local identity keys. Each invocation reads a collection row's cells once
and keeps one row per database fact it visits, identified by all five datom
fields. Repeated scans can then rediscover an answer even when an index
decodes fresh objects.

The tables accept distinct variables in the head, all of them bound by the body.
Besides the calls, a body can have patterns, predicates, `or` and `not`, as long as
these do not lead back into the group. Rules with functions that compute new
values, or with another source in a branch, go through the older relational rule
expander.

## Query Plan Visualization

Use `d/explain` to see the query plan for any query:

```clojure
(require '[datahike.api :as d])

(println (d/explain '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]] @conn))
;; === Query Plan ===
;; find: [?n ?a]
;; bound: #{}
;; engine: compiled
;; ---
;; ENTITY-GROUP on ?e (est. 1 rows)
;;   scan: [?e :name ?n] [aevt] card-one est=3
;;   merge[0]: [?e :age ?a] [card-one] est=3
```

`d/explain` works with recursive rules too:

```clojure
(println (d/explain '[:find ?n
                      :in $ ?start %
                      :where (follows ?start ?e2) [?e2 :name ?n]]
                    @conn 1
                    '[[(follows ?e1 ?e2) [?e1 :follows ?e2]]
                      [(follows ?e1 ?e2) [?e1 :follows ?t] (follows ?t ?e2)]]))
;; === Query Plan ===
;; find: [?n]
;; bound: #{?start}
;; rules: [follows]
;; engine: planned
;; path: relation — execute-plan over relations
;; ---
;; SCAN aevt [?e2 :name ?n] [card-one] (est. 3 rows)
;; RECURSIVE-RULE follows call-args=[?start ?e2]
```

## Supported Query Features

| Feature | Compiled Engine | Notes |
|---------|----------------|-------|
| Entity joins (`[?e :a ?v] [?e :b ?w]`) | Yes | Fused scan+merge via DP-ordered B-tree lookupGE |
| Value joins (`[?e :a ?x] [?e2 :b ?x]`) | Yes | Hash-probe between fused groups |
| `:in` bindings (scalar, tuple, collection) | Yes | |
| Predicates (`[(> ?a 50)]`) | Yes | Range predicates pushed into index slice |
| Functions (`[(str ?n " " ?a) ?s]`) | Yes | Post-applied on wide tuples |
| OR / OR-JOIN | Yes | Recursive sub-plans |
| NOT / NOT-JOIN | Yes | Anti-merge folding or subtraction |
| Non-recursive rules | Yes | Expanded to OR at plan time |
| Recursive rules | Yes | Semi-naive fixpoint with SCC detection and magic sets |
| Aggregates (`(avg ?x)`, `(count ?e)`) | Yes | Via unified fused-scan path |
| Pull expressions | Yes | |
| ORDER BY | Yes | Independent of engine choice |
| FindScalar / FindColl / FindTuple | Yes | |
| Temporal DBs (`as-of`, `since`, `history`) | Yes | Numeric and Date time-points |
| Nested temporal wrappers (`(history (as-of ...))`) | Fallback to base engine | |

When the query planner encounters an unsupported query shape, it automatically falls back to the relational (base) engine — no error, no configuration needed.

## Function clauses

Function arguments are flat. Bind each sub-expression in its own clause:

```clojure
[:find ?e :where
 [?e :item/id ?id]
 [(subs ?id 6 7) "4"]] ; keep rows whose substring equals "4"

[:find ?e ?score :where
 [?e :item/active? ?active]
 [(if ?active 1 0) ?score]]
```

A scalar constant in the output position is an equality constraint. Vectors
still describe tuple or collection bindings; quote a vector to compare against
it as a constant. These constraints work inside rules, disjunctions and negation.

`if` selects between already evaluated values. Only `nil` and `false` are false;
zero and empty collections are true. The two-argument form defaults to `nil`.
It does not short-circuit other clauses: compute branch values separately, or
use disjunctions to express conditional computation.

On the JVM, the safe resolver includes qualified deterministic `clojure.math`
functions such as `clojure.math/round`, `floor`, `ceil`, `pow` and `sqrt`.
They retain Clojure's numeric behavior and refuse database or reference arguments,
like the other curated functions.

A function returning `nil` discards that row; `false` is a valid function result.
A function or predicate that throws fails the query. Exceptions are not treated
as missing values or silently discarded rows. For example, `(subs "abc" 7 8)`
throws; it keeps Clojure semantics rather than SQL's `SUBSTR` semantics. Check
input bounds or supply an explicitly tolerant application function when needed.
Nested calls remain rejected; query clauses are not a general Clojure evaluation
context.

## ORDER BY

Sort query results with optional offset and limit:

```clojure
;; Single key ascending
(d/q {:query '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]
      :args [@conn]
      :order-by '?a})
;; => [["Bob" 25] ["Alice" 30] ["Charlie" 35]]

;; Multi-key: age descending, then name ascending
(d/q {:query '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]
      :args [@conn]
      :order-by '[?a :desc ?n :asc]})

;; With offset and limit (pagination)
(d/q {:query '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]
      :args [@conn]
      :order-by '[?a :asc]
      :offset 1
      :limit 2})
;; => [["Alice" 30] ["Charlie" 35]]

;; 0-based column index instead of variable name
(d/q {:query '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]
      :args [@conn]
      :order-by [1 :desc]})  ;; sort by second find-var (age) descending
```

Queries with `:order-by` return a vector (ordered). Without `:order-by`, queries return a set.
Column indices are 0-based: `0` names the first `:find` element, including an aggregate.

## Query Result Cache

Datahike can reuse a result when the database snapshot and the keyed input
values determine the answer. Data patterns, pull, and deterministic built-ins
such as `=`, `get-else`, and the `count` aggregate qualify. Results with known
attribute dependencies can also survive a transaction that touches only other
attributes.

Caller-supplied functions, resolver calls, `identical?`, random operations,
and queries taking rule definitions execute afresh. For example, a function
passed through `:in` can tell two separately allocated equal vectors apart.
Replaying the first answer for the second vector would skip that observation.
These queries can still reuse physical plans.

### Design constraints

Each cache has a different condition for reuse.

| Cached artifact | Condition for reuse |
| --- | --- |
| Normalized query or parsed expression | A reused artifact must deliver the current call's literal operands to the evaluator. An artifact that stores concrete operands can be shared for the same immutable form object. Structural reuse across freshly constructed forms requires rebinding every observable operand. |
| Physical plan | The logical operators, binding structure, schema and planning assumptions must still apply. Runtime slots receive the current literals and inputs. Operators that specialize on a value must account for that value in plan selection. |
| Completed answer on one snapshot | For every pair of invocations sharing a key, evaluating the query must produce the same answer. A deterministic function that observes object identity can violate this condition even on immutable inputs. |
| Completed answer carried across a transaction | The same-snapshot condition holds and the transaction leaves every dependency of the answer unchanged. An unknown set of database dependencies requires invalidation on any relevant write. |

Normalization keeps a bounded memo for repeated use of a query object. Parsed
aggregates and physical plans can retain a literal argument directly. A hit
checks the identity of such an operand. Variable names and runtime operand
slots can still match structurally. Direct calls through a function variable
and calls in ordinary function rules also bind literal slots per execution.
Data-pattern constants match datoms by
value. When an independent component uses a cached clause partition, it reads
the clauses at those positions from the current query.

The differential check for result reuse compares a warm answer with fresh evaluation of the **current** invocation. Turning off only the result cache still exercises the normalization and plan caches. To test operand binding, use two independently allocated equal inputs, repeat with the same values embedded in independently constructed query forms, and run both invocation orders on each engine.

### Configuration

```clojure
(require '[datahike.query :as dq])

;; Set cache size via environment variable (before JVM start)
;; DATAHIKE_QUERY_CACHE_SIZE=128

;; Or at runtime (clears existing cache)
(dq/set-query-cache-size! 128)

;; Clear all cached results
(dq/clear-query-cache!)

;; Disable caching (e.g. for benchmarking)
(binding [dq/*query-result-cache?* false]
  (d/q '[:find ?e :where [?e :name "Alice"]] @conn))

;; Inspect the cache
@dq/query-result-cache
```

The cache is:
- **Global** — shared across all connections in the JVM, portable across CLJ and CLJS
- **LRU-bounded** — retains up to `*query-cache-size*` DB snapshots (default 64)
- **Propagated** — surviving entries are carried from parent to child DB on each transaction via structural sharing
- **Attribute-selective** — only invalidates entries whose attribute dependencies overlap with the transaction's modified attributes

### Cache and `d/with`

Speculative queries via `d/with` also benefit from cache propagation:

```clojure
(let [report (d/with @conn [[:db/add [:name "Alice"] :age 31]])
      speculative-db (:db-after report)]
  ;; Cached queries on @conn that don't touch :age are available here
  (d/q '[:find ?n :where [?e :name ?n]] speculative-db))
```

## Cross-Platform Support (CLJ + CLJS)

The compiled engine works on both JVM Clojure and ClojureScript (Node.js / browser). The execution layer uses cross-platform abstractions for:

- **Result lists** — `ArrayList` on JVM, JS arrays on CLJS
- **Tuple arrays** — `object-array` / `aget` / `aset` on both platforms (with `^objects` type hints on JVM for correct reflection-free access)
- **Predicate resolution** — `requiring-resolve` on JVM, atom-based registration on CLJS (breaks circular dependency between query.cljc and execute.cljc)
- **Index comparators** — The persistent-sorted-set library accepts `:comparator` on both platforms for custom datom ordering

## Source Files

| File | Role |
|------|------|
| `src/datahike/query.cljc` | Entry point: parse, plan, execute, cache |
| `src/datahike/query/analyze.cljc` | Clause classification, pushdown detection |
| `src/datahike/query/ir.cljc` | IR record definitions (logical + pipeline DSL) |
| `src/datahike/query/logical.cljc` | Build logical IR from classified clauses |
| `src/datahike/query/lower.cljc` | Lower logical IR to physical plan |
| `src/datahike/query/plan.cljc` | Planning primitives: DP ordering, pipeline, cost model |
| `src/datahike/query/estimate.cljc` | Cardinality estimation (count-slice, sampling) |
| `src/datahike/query/execute.cljc` | Fused scan+merge execution, post-processing |
| `src/datahike/query/relation.cljc` | Legacy Relation data structure (used by fallback) |
