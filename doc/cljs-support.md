# ClojureScript Support

**This feature is in beta. Please try it out and provide feedback.**

Datahike runs in ClojureScript on Node.js and in browsers. Whether a read
can complete synchronously depends on the index pages available locally.

## Async Storage Model

Some stores deliver data through core.async channels. The index reader
uses partial-cps so that a traversal can continue inline on resident pages
and suspend when a page has to be fetched. The return convention depends
on the API operation. For example, callers can take the result of an
asynchronous connection from a channel.

### Suspendable reads (experimental)

In embedded CLJS, put `:sync? false` on the **outer request map**. The same
`q`, `pull` and `pull-many` functions return a partial-cps expression.
Run it with success and error callbacks or use `await` in a partial-cps
`async` block. Calling the expression starts a fresh execution on the
supplied immutable database value. Either callback may run inline.
Keep the connection and backing store available until the read settles.
Capturing the database value does not pin pages against storage retirement
or garbage collection.

On an index cache miss the reader first tries a synchronous Konserve
lookup. A tiered store can serve a warm entry immediately. If the store
cannot serve it synchronously, the reader can suspend for a cold page.
A synchronous Node file backend can still block during that first probe.

```clojure
(require '[datahike.api :as d])
(defn names [db]
  (d/q {:query '[:find ?e ?name :where [?e :name ?name]]
        :args [db]
        :sync? false}))

((names db) prn #(js/console.error %))
((d/pull db {:selector [:name] :eid 1 :sync? false}) prn #(js/console.error %))
((d/pull-many db {:selector [:name] :eids [2 1 2] :sync? false})
 prn #(js/console.error %))
```

To suspend `q`, pass `:sync? false` alongside `:query`. A map with `:find` and
`:where` describes the query itself. Putting `:sync? false` there has no
effect on execution. The following calls use the same query in embedded CLJS.

```clojure
(def names-query '{:find [?e ?name] :where [[?e :name ?name]]})

;; Returns the result directly.
(d/q (assoc names-query :sync? false) db)

;; Returns an expression that can wait for missing pages.
(d/q {:query names-query :args [db] :sync? false})
```

On the JVM, `q`, `pull` and `pull-many` ignore `:sync? false` and always
return direct results. In embedded CLJS, omit `:sync?` for a direct result.
A direct read that needs an unavailable page can raise
`:storage/sync-read-unavailable`. Positional query inputs, including maps
that contain `:sync?`, remain data.

Use `:eid` for one entity and `:eids` for a sequence. An empty sequence
is valid. The embedded JavaScript API keeps its Promise interface.

```javascript
const rows = await d.q({query: '[:find ?e ?n :where [?e :name ?n]]',
                        args: [db], 'sync?': false});
```

The experimental query path uses snapshots with persistent sorted indexes,
including `filter`, `history`, `as-of` and `since` views. It handles datom
patterns, joins, aggregates, pull expressions, and scalar, tuple,
collection and relation inputs, including input-only queries. A source can also be a local collection
of rows. Each database resolves lookup refs against its own snapshot.
Projecting the input variable keeps the caller's representation.

Source-qualified clauses accept either an outer list or an outer vector.
For example, `($old not [?e :friend ?e])` and `[$old not [?e :friend ?e]]`
both exclude entities that are their own friend in `$old`. Keep function
and predicate calls inside the clause in list form, as in
`[$old (identity ?name) ?copy]`. Argument vectors keep their usual meaning.

One existing ambiguity also applies to async reads. For a stored tuple
shaped like `[:uid "u1"]` that later occupies an entity position, the
planner normally treats the tuple as data. The reference batch matcher
can interpret it as a lookup ref. Use an explicit entity ID or a separate
lookup input when the distinction matters.

The planner can stage a function before a dependent scan. It also supports
`or`, `or-join`, `not`, `not-join`, and `and` inside branches. Portable
functions include `get`, `first`, `clojure.string/upper-case` and
`clojure.math/sqrt`. The CLJS resolver compiles the available functions
from the shared allowlist. A registered function or a function supplied
as a scalar input can operate on local values synchronously. Callbacks
that need to fetch database pages must use supported query forms.

Function bindings can call `q`, `datahike.query/q`, `datahike.api/q`,
`datahike.api/pull` or `datahike.api/pull-many`. The nested operation
inherits the outer read mode, cancellation and resource policy. A nested
request cannot override that mode with its own `:sync?` flag. For example,
the following subquery counts friends for named people with at least one friend.

```clojure
(d/q {:query '[:find ?name ?n
               :where [?e :name ?name]
                      [(q [:find (count ?f) . :in $ ?id
                           :where [?id :friend ?f]] $ ?e) ?n]]
      :args [db]
      :sync? false})
```

Queries and pull apply the source view before counting visible rows.
For example, this reads a past entity by its lookup ref.

```clojure
(d/pull (d/as-of db cutoff)
        {:selector [:name] :eid [:code "A"] :sync? false})
```

Valid-time views support `valid-at`, `valid-between` and `valid-during`.
Use `(d/valid-at (d/as-of db tx) at)` to see which facts applied at
`at` given what was known at transaction `tx`. Put `as-of` inside
`valid-at` so later corrections cannot affect the earlier answer.
`valid-all` clears the optimization markers and retains the predicate.
Use the original database to remove a filter.

The reader fetches transaction windows on demand. Point queries over
history can also read earlier versions of each fact to resolve overlapping
corrections. On current data, each visible fact has a single candidate.

A user filter predicate must be synchronous and work on local values. Calling
a database operation inside it can require a synchronous page fetch.
Time-selected views collect the bounded current and history slices before
assembly. They can read transaction metadata once per distinct transaction
in each slice, even for a small result limit. Date cutoffs use the actual
transaction timestamps, which can be out of order after imports.

Standalone pull supports nested and reverse references. `pull-many` keeps
input order and duplicates and omits missing maps. Inside query results, a
missing pull keeps its column as nil.

The same relation executor can bind `get-else` and `get-some` and test
`missing?` with literal or bound keyword attributes. Use positive entity
IDs or unique lookup refs and forward attributes for the two functions.
`missing?` also accepts reverse attributes and `:db/id`. A reverse lookup
on an unindexed attribute may scan the attribute until it finds a match.

```clojure
(d/q {:query '[:find ?e ?label
               :where [?e :name ?name]
                      [(missing? $ ?e :archived-at)]
                      [(get-else $ ?e :display-name ?name) ?label]]
      :args [db]
      :sync? false})
```

A rule can run on the default database or a named source. Its unqualified
patterns and nested calls inherit the invoking view. For example, this
expression finds the nonempty paths from entity 1 in an earlier snapshot,
including paths through cycles.

```clojure
(d/q {:query '[:find ?b :in $old % :where ($old reach 1 ?b)]
      :args [(d/as-of db earlier-tx)
             '[[(reach ?a ?b) [?a :friend ?b]]
               [(reach ?a ?b) [?a :friend ?c] (reach ?c ?b)]]]
      :sync? false})
```

An explicit source in a rule body overrides the inherited source for
that clause. The caller's source applies again after the clause returns.
Rules can also have repeated arguments, caller-supplied inputs and
branches with predicates or database function bindings.

### How a suspendable query runs

The direct and suspendable paths share the logical planner, physical
lowering, scan bounds, tuple filters, relation operations and result
collection. Pull uses one frame machine for both read modes. The direct
executor can fuse a group of patterns into a cursor loop. The suspendable
driver expands the group into scans and joins so it can wait for missing
pages between steps. It uses metadata for planning and checks the bindings
available at each step.

For example, consider the following query.

```clojure
(d/q {:query '[:find ?e ?name
               :where [?e :code "C1"] [?e :name ?name]]
      :args [db] :sync? false})
```

With an indexed unique code, the first scan can look up the code in AVET.
Given one or a few numeric entity IDs, the following scan can seek names
in EAVT. The variable `?e` stays in the relation, so a many-valued
attribute still returns every matching value. The decision uses actual
bindings. It considers at most 64 input rows and favors nearby IDs.
Scattered keys, mixed lookup references and pushed value ranges can
keep the original scan. These cost thresholds can change.

For example, a recursive rule may follow a reference from one entity
to all reachable entities. When the planner proves that each step follows
exactly the same reference, the executor can seek edges for just the
newly reached entities. If the frontier grows wide or the traversal
exhausts its seek budget, it reads the full edge relation once and
continues with the same visited set. A cycle can reach the start entity.
The zero-length path alone cannot.

Other planned rules with fixed scans, including calls with intermediate
slot limits, load those inputs once per call for the shared fixpoint
evaluator. For more complex bindings the query uses the existing
relational resolver. Its rule stack and demand tables can pause at
index reads. A failed read propagates without restarting the query.

Unsupported forms reject with `:query/unsupported-async`. These include
query statistics, arbitrary symbol resolvers, and direct calls to the
lazy entity or index APIs in a clause. The supported nested database
functions are listed above. Local callbacks are responsible for staying
synchronous.

The experimental path bypasses the query and plan caches.
Query deadlines cover suspended reads. Cancellation is cooperative and
does not abort an outstanding storage request. Async reads can still do
substantial CPU work and materialize entire intermediate relations.
This option does not change transaction or lazy entity access.

## Experimental local writer

On embedded ClojureScript, opt in when opening the local writer. This
lets transaction evaluation wait for missing index pages. The public
`transact!` API still returns a core.async channel. A transaction keeps
its place in the writer queue across each wait.

```clojure
;; Inside a go block, using an existing database with a :score attribute.
(let [cfg (assoc config :writer {:backend :self :async-transactions? true})
      conn (<! (d/connect cfg {:sync? false}))]
  (try
    (let [result (<! (d/transact! conn [[:db/add 17 :score 42]]))]
      (when (instance? js/Error result) (throw result))
      (:tx-data result))
    (finally (d/release conn))))
```

This first implementation supports additions, overwrites, simple entity
maps, tempids, lookup refs in vector operations, and compare-and-swap.
It updates current and history indexes and runs registered transaction
predicates before commit. A failed attempt discards its own pending
writes and page reclamation hints. Offline GC reclaims superseded pages.

Use persistent sorted indexes without secondary indexes, tuple attributes
or online GC. Schema changes, identity upserts in maps, tempid retries,
retraction operations, purges, transaction functions and valid-time
metadata are outside this subset. Unsupported operations return an
error with `:error :transact/unsupported-async`. Release all connections
to that database before changing the writer mode. The default writer,
`d/with` and `d/db-with` still evaluate synchronously.

A tiered store can serve missing pages during a write. Opening a
connection may still populate the frontend. This option does not enable
a direct IndexedDB connection or make application callbacks suspendable.

## Node.js

Node.js supports the file backend via
[konserve-node-filestore](https://github.com/replikativ/konserve):

```clojure
(ns my-app.core
  (:require [datahike.api :as d]
            [datahike.nodejs]  ;; Registers :file backend
            [cljs.core.async :refer [<!] :refer-macros [go]]))

(go
  (let [config {:store {:backend :file
                        :path "./my-database"
                        :id #uuid "550e8400-e29b-41d4-a716-446655440000"}
                :schema-flexibility :write}]
    (<! (d/create-database config))
    (let [conn (<! (d/connect config))]
      (<! (d/transact! conn [{:name "Alice"}]))
      (println (d/q '[:find ?n :where [?e :name ?n]] (d/db conn))))))
```

## Browser

Browsers cannot use file storage directly. Use memory or a tiered store.

### Memory backend

Fast but not persistent across page reloads:

```clojure
{:store {:backend :memory :id #uuid "550e8400-e29b-41d4-a716-446655440000"}}
```

### IndexedDB reads

The browser tests store persistent sorted index nodes in Konserve's
IndexedDB backend and reopen them with a fresh reader and cache. They
keep the database basis and schema in memory. Datahike still rejects a
direct `:indexeddb` connection because other operations require synchronous
access. The read option does not enable asynchronous transactions.

### TieredStore

For optimal performance, use TieredStore which combines a fast memory frontend
with a persistent IndexedDB backend:

```clojure
{:store {:backend :tiered
         :id #uuid "550e8400-e29b-41d4-a716-446655440000"
         :frontend-config {:backend :memory
                          :id #uuid "550e8400-e29b-41d4-a716-446655440000"}
         :backend-config {:backend :indexeddb
                         :id #uuid "550e8400-e29b-41d4-a716-446655440000"}}}
```

Writes go to both stores (write-through). On connection, TieredStore
populates memory from IndexedDB before the sync handshake. CLJS requires
this step even with suspendable reads and rejects `:populate-on-connect? false`.
The read option lets a query or pull fetch a missing page after connection.

## Distributed Setup with KabelWriter

For browser applications that need a persistent backend, use the KabelWriter to
connect to a JVM server. The server owns the database (using file storage) and
streams updates to browser clients via WebSockets. See [Streaming writer
(Kabel)](distributed.md#streaming-writer-kabel) for setup instructions.

This architecture means:
- Transactions are sent to the server via RPC
- The server writes to its file store
- Updates are replicated to the client's TieredStore via konserve-sync
- Queries run locally against the synchronized in-memory store

For UIs where the round-trip latency is user-visible, see the
[Optimistic Overlay](optimistic-overlay.md) — `datahike.optimistic`
layers pending transactions on top of `@conn` via `d/with` so
listeners see the change immediately, then reconcile when the writer
confirms. Experimental.

## JavaScript API

For JavaScript/TypeScript applications, Datahike provides a Promise-based API.
See [JavaScript API](javascript-api.md) for documentation.

**Installation:**
```bash
npm install datahike@next
```

**Example:**
```javascript
const d = require('datahike');

const config = {
  store: {
    backend: ':memory',
    id: d.randomUuid()
  },
  'schema-flexibility': ':read'  // Allow schemaless data (use kebab-case)
};

await d.createDatabase(config);
const conn = await d.connect(config);
await d.transact(conn, [{ name: 'Alice' }]);
const db = await d.db(conn);  // db() is async for async backends
const results = await d.q('[:find ?n :where [?e :name ?n]]', db);
console.log(results);
// => [['Alice']]
```

## Limitations

- History queries still require synchronously accessible index pages.
- **Large datasets**: Browser memory constraints apply; consider server-side
  queries for large result sets
- **Concurrent tabs**: Each tab has its own connection; use KabelWriter for
  cross-tab consistency
