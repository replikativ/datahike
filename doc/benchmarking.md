# Benchmarking Datahike

The benchmarks live in `benchmark/src/benchmark/`:

| Command | What it measures |
|---|---|
| `bb bench` | Datahike, Datalevin and Datomic side by side: queries, writes, joins, recursive rules, aggregates and temporal workloads |
| `bb planner-bench` | The query planner against the base engine, per query shape |
| `bb join-bench` | The ordered join kernels |
| `bb footprint` | Bytes and objects that a fixed workload stores |

CI runs `bb planner-bench --assert` and `bb footprint --assert`.

## Comparison with other databases

```bash
bb bench            # everything
bb bench queries    # or writes, rules, aggregates, temporal, joins
```

This is the suite behind the numbers in
[query-engine.md](query-engine.md#performance). Without babashka it is
`clj -M:bench-compare -m benchmark.datascript-bench all`.

To compare two versions of Datahike, run it on both branches on the same
machine.

## Storage footprint

`bb footprint` runs one seeded workload (20 000 entities, then 300 small
commits) on the file backend for a few configurations — the default a new
database gets, uncompressed, and without history — and reports per
configuration: bytes and objects written while seeding and per commit, what
the head references (bytes, objects, bytes per datom), the whole store, and
the store after a GC that keeps only the head. Commit time and heap are
reported but not compared: they depend on the machine.

```bash
bb footprint                   # print the results
bb footprint --assert          # compare with benchmark/footprint-baseline.edn
bb footprint --write-baseline  # accept the results as the new baseline
```

CI runs `--assert` on every change and fails when a byte or object count grows
by more than 2% (`FOOTPRINT_TOLERANCE`). The counts repeat within about 0.3%
between runs: the data is seeded, and node addresses are random but of fixed
size. A change that makes the footprint smaller passes and says so; rewrite the
baseline in that change to keep the gain. A change that grows it on purpose
rewrites the baseline too, so the growth is visible in review.
