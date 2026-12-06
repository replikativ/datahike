# Formal status

One row per invariant. Written by hand for now; a generator with a staleness
test, as in spindel's `formal/`, follows once there are theorems to list.

**proved**: a kernel-checked theorem. **oracle only**: an executable
predicate checked against Datahike, no theorem. **open**: neither yet.
**out of scope**: not modelled, by design.

| Part | Invariant | Status | Where |
|---|---|---|---|
| Values | the order is a total order | open | |
| Values | equal equality keys are adjacent in the order | open | |
| Values | numeric comparison is consistent across carriers | open | |
| Values | the JVM and ClojureScript comparators agree with the model | open | |
| Schema | user ids never fall in reserved ranges; ids are never reused | open | |
| Schema | every ident resolves to exactly one attribute at a time (aliases) | open | |
| Database | cardinality one: at most one current value per entity and attribute | open | |
| Database | uniqueness: at most one entity per value of a unique attribute | open | |
| Database | declared attributes hold only their declared type | open | |
| Database | EAVT, AEVT and AVET views agree with the datom set | open | |
| Database | `noHistory` attributes never enter the temporal indexes | open | |
| Database | `as-of(t)` reconstructs the state at t | open | |
| Database | Datahike's `:tx-data` equals the model's, Datomic-compatible | open | |
| Database | replaying `:tx-data` reproduces the state | open | |
| Storage | replaying a descriptor gives its commit's snapshot | open | |
| Storage | an acknowledged commit is never lost | open | |
| Storage | every retained commit stays readable | open | |
| Storage | different snapshots never share a commit-id preimage | open | |
| GC | batch members are never reachable after capture (I(B)) | proved (single cutoff and per-visit cutoffs) | branch `proto/generational-gc`, `formal/ib` |
| GC | the collector protocol under skew, takeover and floors | model-checked (28 scenarios) | branch `proto/generational-gc`, `formal/gcmodel` |
| Trees | B-tree shape and node encoding | out of scope | covered by persistent-sorted-set's own tests and the abstraction function |
