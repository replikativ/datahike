# Measuring suspendable reads

Run from the repository root with the CLJS test dependencies installed and
`CHROME_BIN` pointing to Chrome or Chrome Headless Shell. These opt-in builds
use the same [cases](test/benchmark/read_cost.cljs) in Node and Chrome.
Compile first so the compiler does not compete with the measurements.

```sh
clojure -J-Xss4m -M:cljs:test -e "(require '[shadow.cljs.devtools.api :as sh]) (doseq [target [:node-read-cost :browser-read-cost]] (assert (= :done (sh/release target))))"
node target/read-cost.js > target/node-cost.log
node benchmark/read-cost.cjs > target/chrome-cost.log
for host in node chrome
do
  sed -n 's/^.*READCOST \({.*}\).*$/\1/p' "target/$host-cost.log" > "target/$host-cost.jsonl"
  test "$(wc -l < "target/$host-cost.jsonl")" -eq 1488 || exit 1
done
```

Each host produces 1,440 timed reads and 48 separate structural profiles.
Repeat in fresh processes and alternate host order. Compare individual
workloads. The fixture has 512 or 4,096 people, eight transactions that
update the first 64 names, an eight-person cycle and a 64-way fan-out to
scattered self-loops. Other nodes refer to themselves. Collection inputs
bind 2, 4, 8, 16, 32 or 64 adjacent or evenly scattered entity IDs. The default index
branching factor applies. Each size has one warmup round followed by five
measured rounds in rotating order. The result cache is disabled. Each
answer must agree with the direct implementation, allowing any valid row
for the unordered limit. Point, history and recursion cases also check
explicit expected answers.

## Reading one sample

- `direct` and `resident` use synchronous and suspendable reads over the
  original memory database. `cold` and `tiny` restore fresh roots on the
  stored pages with 1,000 and one cache entry respectively. `repeat` and
  `tiny-repeat` immediately reuse the same snapshot. The database basis,
  schema and root descriptors stay in memory. The page store is IndexedDB
  in Chrome and a file store in Node. The wrapper requires asynchronous
  reads even on Node, where synchronous files would otherwise be available.
- `reads`, `distinct`, `peak` and `bytes` count Konserve page requests,
  distinct addresses, maximum requests in flight and the sum of serialized
  object sizes including repeat fetches. They do not measure device traffic.
  The size pass reads IndexedDB blobs or checks file lengths before timing.
  Lower-level caches may be warm.
- `ms` runs through result settlement. `call` measures the initial call
  until return or inline completion. `inline` records whether the callback
  fired before return. `gap` is the longest interval between start, samples
  on a four-millisecond timer and settlement. Timer scheduling, GC and
  deserialization all contribute. It cannot count dropped frames.
- `heap` is the largest sampled JS heap increase in bytes relative to
  the start, floored at zero. Samples can miss allocations within a task,
  and collection can mask growth. Chrome uses precise memory reporting.
- `slots` records the maximum charged size **per guarded builder** in a
  separate resident async run. The probes wrap accounting only while the
  expression completes inline. A slot represents a reference. The maxima
  cannot be summed to give peak memory. Uninstrumented structures such as
  pull frames and decoded tree pages are outside these accounts.
- `reach` and `wide` use normal planning. `tabled` and `wide-tabled`
  disable planning for the same two requests, exercising the shared
  demand tables. The harness checks that both paths actually ran. Slot
  profiling enables a resource limit, so the planned recursive profiles
  use guarded, complete inputs. Timed runs can seek from a frontier.
