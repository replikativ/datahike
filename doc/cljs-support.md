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

Omit the option for the usual direct result. Positional query inputs,
including maps that contain `:sync?`, remain data. A direct read that needs
an unavailable page can raise `:storage/sync-read-unavailable`. The JVM
continues to use synchronous query and pull. The embedded JavaScript API
keeps its Promise interface.

```javascript
const rows = await d.q({query: '[:find ?e ?n :where [?e :name ?n]]',
                        args: [db], 'sync?': false});
```

The experimental path supports current database snapshots with persistent
sorted indexes, datom patterns with keyword or variable attributes, joins,
comparisons, aggregates, and pull expressions. A single default source can
also take scalar, tuple, collection or relation inputs. Multiple database
sources can be joined when all inputs are sources. Pull supports nested
and reverse references, including filtered current snapshots.
Standalone `pull-many` keeps input order and duplicates and omits missing maps.

The same relation executor can bind `get-else` and `get-some` and test
`missing?` with literal forward keyword attributes. Use positive entity
IDs or unique lookup refs for the two functions. Each lookup reads at most
one matching datom per attribute and respects the indicated source.

```clojure
(d/q {:query '[:find ?e ?label
               :where [?e :name ?name]
                      [(missing? $ ?e :archived-at)]
                      [(get-else $ ?e :display-name ?name) ?label]]
      :args [db]
      :sync? false})
```

Unsupported plans reject with `:query/unsupported-async` in the exception
data. These include rules, disjunction, negation, other function clauses,
temporal queries, queries on filtered views and plans requiring ordered
binding stages or the fallback engine. For example, a function result
used as an entity in a subsequent scan can require ordered stages. Some input
combinations require per-row lookup and are also unsupported.
The experimental path bypasses the query and plan caches.
Query deadlines cover suspended reads. Cancellation is cooperative and
does not abort an outstanding storage request. Async reads can still do
substantial CPU work and materialize entire intermediate relations.
This option does not change transaction or lazy entity access.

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

Browsers cannot use file storage directly. Datahike provides two browser-compatible backends:

### Memory backend

Fast but not persistent across page reloads:

```clojure
{:store {:backend :memory :id #uuid "550e8400-e29b-41d4-a716-446655440000"}}
```

### IndexedDB backend

Persistent browser storage via
[konserve-indexeddb](https://github.com/replikativ/konserve):

```clojure
{:store {:backend :indexeddb :id #uuid "550e8400-e29b-41d4-a716-446655440000"}}
```

IndexedDB requires asynchronous I/O. See [Async Storage Model](#async-storage-model) for the read interfaces.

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

Writes go to both stores (write-through). Reads come from memory. On
reconnection, TieredStore syncs cached data from IndexedDB into memory before
the sync handshake, so only keys newer than cached timestamps are transferred.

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
