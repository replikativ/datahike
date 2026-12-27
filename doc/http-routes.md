# Embedding the HTTP API

`datahike.http.routes` is the HTTP API of the Datahike server as a Ring
handler you mount inside your own application, instead of running
`datahike.http.server` as a separate process. Same routes, same clients,
same authentication — under a prefix of your choosing, sharing the databases
your application already has open.

This is what you want when your service *is* the writer: it holds the
database, other processes read the storage directly ([distributed
mode](distributed.md)) and send their transactions to your service. The
standalone server stays the right choice when nothing else lives in that
process — see [Running the server](#running-the-standalone-server).

The namespace lives in the `http-server` source path; add the `:http-server`
alias (or the path) to your deps, plus a Ring adapter (Jetty below).

## Quick start

```clojure
(ns my.app
  (:require [datahike.api :as d]
            [datahike.connections :refer [*connections*]]
            [datahike.http.routes :as routes]
            [ring.adapter.jetty :refer [run-jetty]]))

(def connections (atom {}))

(def datahike
  (routes/handler {:token (System/getenv "DATAHIKE_TOKEN")}
                  {:prefix "/datahike" :connections connections}))

(defn app [request]
  (if (clojure.string/starts-with? (:uri request) "/datahike")
    (datahike request)
    my-own-handler))

(run-jetty app {:port 8080 :join? false})
```

Any Datahike client now talks to `http://host:8080/datahike`:

```clojure
;; a reader that sends its writes to your service
{:store  {:backend :file :path "/shared/store" :id #uuid "…"}
 :writer {:backend :datahike-server :url "http://host:8080/datahike" :token "…"}}

;; or the full remote API (no local storage at all)
(require '[datahike.http.client :as client])
(client/connect {:store {:backend :memory :id #uuid "…"}
                 :remote-peer {:backend :datahike-server
                               :url "http://host:8080/datahike" :token "…" :format :cbor}})
```

## What `handler` gives you

`(routes/handler config opts)` returns a Ring handler. `config` is the server
config map — authentication (`:token`, `:validator`, `:dev-mode`,
`:auth :upstream`), `:authorize`, `:max-body-bytes`; `opts`:

| option | default | meaning |
|---|---|---|
| `:prefix` | none (mount at `/`) | Path every route is nested under. `"/datahike"`, `"datahike/"` and `"/datahike/"` all mean `/datahike`. |
| `:connections` | a fresh atom | The connection registry the routes use. Pass your own to share databases with the host (below). |
| `:extra-routes` | none | Your own reitit routes on the same router, under the same prefix and behind the gate; the server adds `/swagger.json` and the permission routes this way. Mark a route `:public? true` to exempt it from authentication (not from the body cap). |
| `:default-handler` | reitit's 404 | What answers a request the router does not match (the standalone server puts Swagger UI at `/swagger` here). |

Every request runs under the safe query function resolver (see
[Query functions](#query-functions)); the host's own queries are not
affected.

The handler adds no middleware beyond what the API itself needs — CORS,
static files, TLS and the rest of your application are yours. It carries
its connections atom as metadata: `(routes/release-all! handler)` releases
every connection in that atom — the routes' and, if you shared yours, the
host's own — so call it when the process shuts down.

### The request contract

Every request the router matches for its method goes through the gate, in
this order — a request it does not match, or matches for another method (an
OPTIONS preflight, a wrong method), is handed on untouched, to your CORS
middleware, reitit's 405 or the `:default-handler`:

1. **The body is read in full and capped** at `:max-body-bytes` (default
   64 MiB), by `Content-Length` and by actually reading it, public route or
   not, before any decoder sees a byte: `413` past the cap. No decoder ever
   gets an unbounded stream, and a body a decoder would read only the first
   form of is still measured whole.
2. **Authentication, before decoding.** Unless the route is `:public? true`
   (`/swagger.json`), the caller must be accepted by one of the validators
   `config` describes (next section), or gets `401` with nothing parsed. The
   principal is put on the request as `:datahike/principal`.
3. **The registry.** `datahike.connections/*connections*` is bound to your
   atom for the *whole* request, decoding included. Every route — `connect`,
   `q`, `release`, the writer routes, a database handle inside a body —
   resolves connections in that atom, never in the process-wide default.
4. **Authorization, after decoding**, per route, with the databases the call
   reaches (below).

A handler with no `:token`, no `:validator`, no `:dev-mode` and no
`:auth :upstream` admits nobody; that is the secure default, not a bug.

## Listening for changes

Thin clients can keep a change stream open after connecting:

```text
GET /listen?store=<store UUID>&branch=<keyword>&since=<commit UUID>
Accept: text/event-stream
Authorization: token …
```

`branch` defaults to `db` and `since` is optional. The route passes through
the same authentication gate as every API route, then asks `:authorize` for
`:read` on `{:store-id … :branch …}`. The database must already be present in
the handler's shared connection registry; in the standalone server this also
includes databases created or reopened by its Kabel listener, without a prior
HTTP `connect`. The stream does not retain a connection lease, so an open
listener never prevents deletion.

The response is `text/event-stream` with `Cache-Control: no-cache`. Each event
has one JSON object on its `data:` line, encoded with Datahike's JSON mapper:

- `resync` is the first event when `since` is absent or differs from the
  current head. It carries `store-id`, `branch`, `commit-id`, `max-tx`, and
  `max-eid`.
- `report` describes a subsequent commit and adds `tempids` and `tx-data`.
  Reports of at most 500 datoms include the datoms; larger reports omit them
  and carry `truncated: true`.
- `coalesced` means the consumer fell behind and must fetch current state. It
  has the same shape and meaning as `resync`.
- `deleted` is terminal. The server closes the stream after sending it.

Each subscriber has a 16-event sliding buffer. A slow connection can therefore
lose intermediate reports; its next event is `coalesced` at the current head,
never a misleading partial suffix. When idle, the server writes an SSE comment
heartbeat every 20 seconds. There are no acknowledgements and no replay.

The response body is blocking. The standalone server uses Jetty virtual-thread
dispatch on JDK 21 and newer, so open streams do not consume its bounded worker
threads. `:max-threads` and `:min-threads` size Jetty's platform pool; they do
not bound concurrent streams dispatched on virtual threads. On older JDKs
streams share that platform pool. Embedded hosts must make the same choice
themselves: use a virtual-thread-enabled Jetty thread pool on JDK 21+, or budget
their adapter's worker pool for every concurrent stream.

Browser `EventSource` cannot attach the `Authorization` header. Use `fetch`
and consume its stream instead:

```javascript
const response = await fetch(
  `${base}/listen?store=${storeId}&since=${commitId}`,
  {headers: {Authorization: `Bearer ${token}`}}
);
if (!response.ok) throw new Error(`listen failed: ${response.status}`);

const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
let pending = "";
for (;;) {
  const {value, done} = await reader.read();
  if (done) break;
  pending += value;
  const frames = pending.split("\n\n");
  pending = frames.pop();
  for (const frame of frames) {
    if (frame.startsWith(":")) continue;
    const event = frame.match(/^event: (.+)$/m)?.[1];
    const data = JSON.parse(frame.match(/^data: (.+)$/m)?.[1]);
    handleChange(event, data);
  }
}
```

Use the authorization scheme your validator expects; the built-in shared token
uses `token <value>` rather than `Bearer <value>`.

## Authentication: who is calling

The config describes a chain of validators, each
`(fn [ring-request] → principal | nil)`, tried in order; the first principal
wins. A principal is a map with `:sub`, the subject's id — the same shape
`kabel.auth.jwt/build-bearer-validator` returns, so one validator can serve
the HTTP API and a kabel WebSocket peer.

| config | who gets in |
|---|---|
| `:token "…"` | Whoever sends `authorization: token <token>`, as the principal `:token-subject` (`"root"` by default). The shared secret; keep it in an environment variable or a secrets manager. |
| `:validator f` | Whoever `f` accepts. JWT, JWKS-backed OIDC (WorkOS, Clerk, Auth0), mTLS-derived identity — `kabel.auth.jwt` has the JWT ones ready. A principal claiming the token's subject is refused: subjects share one namespace and that one is reserved. |
| `:auth :upstream` | Everyone, as the `:datahike/principal` your own middleware put on the request (or `{:sub "upstream"}`). For a host that authenticates before the request reaches Datahike. Only ever behind such middleware. |
| `:dev-mode true` | Everyone, as `{:sub "dev"}`. Local development only; never deploy with it. |

```clojure
(require '[kabel.auth.jwt :as jwt])   ; kabel's :auth alias

(routes/handler {:token     (System/getenv "DATAHIKE_TOKEN")        ; break-glass
                 :validator (jwt/build-bearer-validator             ; everyone else
                             {:issuers {"https://issuer" {:alg :RS256 :jwks-url "…"}}
                              :key-resolver (jwks/make-key-resolver)})}
                {:prefix "/datahike" :connections connections})
```

## Authorization: what they may do

`:authorize` is one function, `(fn [{:keys [op principal db payload]}] → boolean)`,
asked per call for every database the call reaches — a config, a connection,
a database value or any history/as-of/since/filtered view of one, positional
or in the map form — and once with `:db nil` for a call that reaches none.
Every database must be allowed, or the call is `403` with
`{:type :datahike.http/forbidden :op … :databases […]}` in its ex-data,
which the clients raise as an exception.

| `op` | routes |
|---|---|
| `:read` | every GET (`q`, `pull`, `datoms`, `history`, `as-of`, `metrics`, …) and the POSTs that only open, inspect or close: `connect`, `release`, `db`, `database-exists?`, `branches`, `branch-as-db`, `commit-as-db` |
| `:transact` | `transact`, `load-entities`, `merge-db`, `branch!`, and the writer's `transact!` |
| `:create` | `create-database`, the writer's too |
| `:delete` | `delete-database`, `delete-branch!`, the writer's `delete-database` |
| `:admin` | `gc-storage` |

`db` is `{:store-id uuid :branch keyword}`; `payload` is the call's argument
vector. With a `:system-db` (below) your `:authorize` is composed over the
built-in graph and receives `:default`, a thunk of the graph's decision, so
it can rule on what the graph does not model and fall back for the rest. The arguments are searched in full, transaction data included: a
transaction function can be handed a connection or database value for
another database, and that database is then part of the call. Without `:authorize`, every authenticated caller may do everything —
today's behaviour.

### Catalog and permissions in the system database

The server ships a policy so you need not write one: relationship-based
authorization in the [SpiceDB](https://authzed.com/spicedb) model via
[eacl](https://github.com/theronic/eacl), *situated* — the permission graph
and database catalog live in a Datahike database of their own, `:system-db`,
and every permission check is a local read. Give the server one and both are
on:

```clojure
;; config.edn
{:port     4444
 :token    "…"                                   ; the break-glass identity
 :validator …                                    ; everyone else, by JWT
 :system-db {:store {:backend :file :path "/var/lib/datahike/system"}}}
```

A durable store without an `:id` gets one derived from its path, the same
on every start; a memory store gets a fresh one per server, so two servers
in one process never share a system database by accident. Servers that do
share one share its catalog and admins. New system databases retain history.

Successful database creates and deletes update the catalog with the store id,
optional `:name`, a credential-redacted config, timestamps, and the acting
principal. `GET /databases` returns active entries filtered through the same
`:read` permission as database calls; callers cannot discover databases they
cannot read.

`connect` takes a config without a `:store` as the catalog's database of its
`:name`, so that a client need not know the store or repeat the options the
database was created with: `(client/connect {:name "accounts" :remote-peer {…}})`.
Options that are given have to agree with the stored ones, as always.

### Optional PostgreSQL listener (beta)

The batteries-included server bundles
[pg-datahike](https://github.com/replikativ/pg-datahike). Add a
`:pg-listener` map to serve every active catalog entry under its `:name` (or
store UUID when unnamed):

```clojure
{:system-db {:store {:backend :file :path "/var/lib/datahike/system"}}
 :pg-listener
 {:host "0.0.0.0"
  :port 5432
  :users {"app" "secret-from-deployment"}
  :tls {:keystore "/run/secrets/datahike-pg.p12"
        :keystore-password "keystore-secret-from-deployment"}
  :database-overrides
  {"accounts" {:store {:password "secret-from-deployment"}}}}}
```

Set `:pg-listener {:enabled? false}` to keep a deployment-supplied listener
configuration present without opening the port.

Catalog configs never retain passwords or cloud credentials. Generate or
mount the deployment config securely. If a redacted value is still unresolved
after applying the matching name or store-id override, the listener refuses to
start and reports only the missing config paths.

HTTP creates are added to the PostgreSQL registry immediately. Before an HTTP
delete touches storage, the listener unregisters the database and releases its
connection; a failed delete restores it. pg-datahike's independent
`CREATE/DROP DATABASE` hooks are rejected so there is no second catalog.
Catalog names exposed through PostgreSQL must be unique; the server rejects a
conflicting HTTP create before it changes physical storage.

The default listener remains unauthenticated and restricted to loopback. A
wildcard or non-loopback bind is accepted only when both password
authentication and TLS are configured; TLS is then mandatory. `:users` is a
small deployment-owned `{username password}` map. Embedded servers can use an
`:authenticator` callback and a preconfigured `:ssl-context` instead. The TLS
shorthand loads a PKCS#12 keystore. On loopback, set `:require-tls? true` when
plaintext connections should also be rejected.

PostgreSQL password authentication is a node-level access gate. PostgreSQL
users are not yet mapped to Datahike EACL principals, so every authenticated
user can access every database exposed by this listener. HTTP tokens and EACL
permissions do not authenticate the PostgreSQL protocol. Use the HTTP API for
provisioning and permission administration, and give PostgreSQL credentials
only to principals trusted for the whole node.

Clients use standard PostgreSQL TLS settings. For example:

```bash
PGPASSWORD="$DATAHIKE_PG_PASSWORD" psql \
  "host=datahike.example port=5432 dbname=accounts user=app sslmode=verify-full sslrootcert=/path/to/ca.crt"
```

The graph (`datahike.http.permissions/schema`):

```
definition user {}
definition server {
  relation admin: user
  permission administer = admin
  permission create = admin
}
definition database {
  relation owner: user
  relation writer: user
  relation reader: user
  permission admin = owner
  permission grant = owner
  permission delete = owner
  permission transact = writer + owner
  permission read = reader + writer + owner
}
```

Users are principals by their `:sub`; the one server has admins who may do
everything; a database — by store id, its branches share it — has owners,
writers and readers, and `grant` is the permission to edit that database's
relationships, so permission administration is one more permission in the
graph rather than a special case. The token principal (`:token-subject`,
`"root"`) is seeded as a server admin on every start, so the shared secret
stays the break-glass identity and everyone else is granted:

```clojure
;; as root: alice may write to the database, bob may read it
(client/request-cbor :post "permissions/relationships!" root-peer
  [{:operation :touch :relationship {:subject  {:type :user :id "alice"}
                                     :relation :writer
                                     :resource {:type :database :id "<store uuid>"}}}
   {:operation :touch :relationship {:subject  {:type :user :id "bob"}
                                     :relation :reader
                                     :resource {:type :database :id "<store uuid>"}}}])
```

Routes, all behind the gate, bodies as maps, objects as
`{:type :user|:database|:server :id "…"}`:

- `POST /permissions/check` `{:subject :permission :resource}` → `{:allowed}`.
  Anyone may ask about themselves (omit `:subject`); about others only who may
  grant on the resource.
- `POST /permissions/relationships` `{:resource}` → the relationships on it,
  for who may grant on it.
- `POST /permissions/relationships!` `[{:operation :touch|:create|:delete :relationship {…}} …]`,
  each allowed by grant on its resource (server admins anywhere).

Only server admins create databases — the creator then grants an owner —
and only owners delete. A database's permissions apply to what the server
mediates: the full remote API, and the writer routes for a process that
reads storage directly and sends its writes here. Such a process has read
access by holding the storage credentials; the server governs its writes.

Embedding hosts get the same by calling `permissions/configure` on their
config and adding `(permissions/routes config)` to `:extra-routes`; the
`datahike.http.permissions` namespace needs eacl on the classpath, which the
`:http-server` alias brings and `datahike.http.routes` does not need.

### Sharing connections with the host

Connections are keyed by store identity and branch, so the host's connection
and one the API opens for the same config are *the same object* when they are
looked up in the same atom. Bind the atom when the host connects:

```clojure
(def conn (binding [*connections* connections]
            (d/connect cfg)))

;; a client's `connect` with the same config now returns this connection,
;; and what it transacts is visible on `@conn` immediately.
```

If the host does not bind, the host's connection lives in the default
registry and the API opens its own — two connections to one store, which is
allowed (they share the storage and coordinate through it) but wastes memory
and, for the writer routes, means your service transacts through a connection
it does not hold.

Two rules that follow from sharing:

- **Leases.** The writer routes hold one base lease per database, taken on
  first use, so the connection and its writer survive between requests; each
  request pins the connection for its duration and lets go. `connect` and
  `release` through the API count leases exactly as the API does for a local
  caller — one lease per call; a client's `release-all?` is ignored, since it
  would close a connection the host and other callers share — and decoding a
  database handle takes none. Call
  `(routes/release-all! handler)` (or with the atom) when your service shuts
  down.
- **Deletion is process-wide.** `delete-database` through the API releases
  and invalidates *every* connection to that database in the atom, the host's
  included — as it would if the host called it itself. If your service must
  keep a database, do not grant `delete` on it.

### What the writer routes accept

A `:datahike-server` writer sends `create-database`, `delete-database` and
`transact!` to your service. Other writer-side operations
(`load-entities`, `merge-db!`, `gc-storage!`, `publish-built-db!`) are not
available over this writer; a client calling them gets an error naming the
operation and the writer stays usable. Run those where the writer runs — in
your service — or give that client a `:self` writer.

## Security

- Tokens travel in the `authorization` header only: the clients strip their
  credentials from the configs they send, the server strips `:writer` and
  `:remote-peer` from any config it receives, and neither logs request
  bodies.
- Error bodies (500) carry the exception's message and `ex-data` with
  credential-valued keys (`:token`, `:secret`, `:access-key`, `:secret-key`,
  `:password`) redacted.
- TLS is your reverse proxy's job (nginx, Caddy, a cloud load balancer). Do
  not send tokens over plain HTTP outside a private network.
- `:dev-mode true` disables authentication entirely; `:auth :upstream`
  trusts whatever reached the handler. Never deploy either exposed.
- Client queries call only allow-listed functions (next section).

Checklist: a token or validator set · `:dev-mode` false · secrets in
env/secret store · TLS at the edge · `release-all!` on shutdown · `delete`
granted only to owners who may · `:query-functions` left at `:safe` ·
`:create-database` set unless clients may choose any store.

### Reads by URL, or by POST

A read (every function the specification marks referentially transparent)
is a GET. Its arguments travel either in the body, as the JVM client sends
them, or in the URL as `?args=<base64url of the encoded argument vector>&f=cbor`
(`f` is `cbor`, `transit`, `edn` or `json`), which is what a browser client
sends since a browser cannot GET with a body. The URL response carries the
cache headers `:cache {:get {:max-age …}}` asks for, and the URL form is what
an HTTP cache keys on. When every Datahike handle in a referentially
transparent call is an immutable database value (including historical, since,
and as-of views), and at least one is present, the URL response instead carries
`max-age=31536000, immutable`; a connection handle never does. This is what
makes a browser's own HTTP cache a correct persistent cache for snapshot reads.
Every read route answers POST as well, for arguments too large for a URL; that
path is never cached. Writes are POST only.

### What may be created

`create-database` takes the client's configuration, `:store` included. Without
a policy a client with `:create` may point the server at any backend it has
loaded: a JDBC URL of its choosing, an S3 bucket, a file path anywhere the
process may write. `:create-database` in the server config restricts that:

```clojure
{:create-database {:backends #{:memory :file}}}            ; only these backends
{:create-database {:store {:backend :file                  ; the server chooses:
                           :path "/var/lib/datahike/databases"}}} ; root/<id>
```

With `:store` the client's store is replaced: the server keeps the id the
client chose, or picks one, and places the database below its own root. The
same policy applies to Kabel creates. Its policy store wins over the Kabel
listener's own `:store`; without a policy, the listener store remains the
location. With `:backends` the resulting listener store or HTTP client's store
must be in the set. A refused create is `403` over HTTP and carries
`{:type :datahike.http/store-refused}` over both transports. Both keys may be
given; without the option the server logs at start that HTTP creation is
unrestricted.

### Query functions

A query names functions: `[(clojure.string/upper-case ?n) ?u]`, a predicate
`[(even? ?a)]`, an aggregate, an attribute or entity predicate in schema.
Embedded in a Clojure process Datahike resolves such a symbol permissively,
like a Datomic peer: any loaded var, any Java method by reflection. A server
cannot, because then any client with read access could run
`[(load-string "...") ?x]` in its process.

The server and `routes/handler` therefore bind
`datahike.query.resolve/*symbol-resolver*` to the safe resolver around every
request, as does the Kabel listener around every client dispatch. The
binding reaches the whole request: queries run on the request thread, and
the local writer carries the caller's bindings onto the writer thread, so
attribute and entity predicates in a transaction see the same resolver. The
process's own queries, in a host application embedding the handler, keep
the permissive default. Under the safe resolver a query resolves:

- the query built-ins (`get-else`, `missing?`, `tuple`, `q`, …);
- a curated pure subset of `clojure.core`, bare or qualified: arithmetic,
  comparison, predicates, `str`, `subs`, `re-find`, `keyword`, `name`,
  collection functions such as `count`, `get`, `assoc`, `into`, `sort-by`;
  nothing that evaluates, reads, writes, resolves vars, spawns threads or
  reflects;
- all of `clojure.string`, qualified;
- the read-only Datahike functions: `datahike.api/q` for a subquery,
  `pull`, `pull-many`, `entity`, `datoms`, `seek-datoms`, `index-range`.
  These are the only functions that accept a database as argument: the
  curated ones refuse a database, connection or reference, so `(get $
  :config)` cannot read the server's store configuration;
- what the server process registered:

```clojure
(require '[datahike.query.resolve :as qr])

(qr/register-fn! 'app/valid-sku? (fn [s] (re-matches #"[A-Z]{3}-\d{4}" s)))
(qr/register-ns! 'app.query-fns)          ; every public fn, as app.query-fns/name
(qr/register-ns! 'app.query-fns 'app)     ; …and as app/name
```

Registered functions are usable in `:where` clauses, as aggregates and in
`:db.attr/preds` and `:db.entity/preds`, from every client. Anything else
fails with `Unknown function` (`:error :query/where`). `:query-functions
:permissive` in the server config restores runtime resolution and is logged
as a warning at start; it is for a server whose every client is trusted.

### Query deadlines

A server that accepts client queries needs a finite execution budget: an
authorized client can otherwise submit a Cartesian product or recursive rule
that occupies an execution thread indefinitely. Every HTTP request and Kabel
dispatch therefore binds `:query-timeout-ms`, 30000 milliseconds by default.
Set it to `false` or `nil` to disable the server cap. A query may include its
own `:timeout` in milliseconds to ask for a shorter deadline, but cannot raise
the server's ambient limit. A timeout returns HTTP 503 with
`{:type :datahike/query-timeout, :timeout-ms ...}`; 503 denotes a temporary
service resource limit rather than a timeout at an upstream gateway.

The standalone server enforces the first two items at bind time: without a
nonblank token or a validator, every resolved bind address must be loopback.
Missing and wildcard hosts count as public. `:auth :upstream` is valid only for
an embedded handler behind authentication middleware and does not authorize a
standalone public bind.

## Running the standalone server

The server is the same routes with a lightweight operator page at `/` (also
`/admin`), Swagger UI at `/swagger`, `/swagger.json`, CORS and Jetty around
them:

```bash
clojure -M:http-server --config config.edn
```

```clojure
;; config.edn
{:port     4444
 :join?    false
 :token    "securerandompassword"
 :dev-mode false
 :query-timeout-ms 30000 ; default; false or nil disables the cap
 :query-functions :safe     ; the default; :permissive only for trusted clients
 :create-database {:store {:backend :file :path "/var/lib/datahike/databases"}}
 :level    :info
 :log-format :text}
```


Cancellation is cooperative: the engine checks the deadline at its clause and
join boundaries, so a query stops between steps rather than being interrupted
mid-step. In practice a query that scans and joins is stopped promptly; the
deadline is a bound on how long a request occupies a thread, not a hard
real-time guarantee.

### Follow a PostgreSQL 18 primary (beta)

The standalone server JAR can run a read-only logical replica of a PostgreSQL
publication. Run `mirror` as its own process, with a dedicated file store and
SQL port. The mirror mode owns that store and serves it over PostgreSQL wire
protocol. The HTTP server's `:pg-listener` serves the native Datahike catalog.

```clojure
{:publication "analytics"
 :store-path "/var/lib/datahike/mirrors/analytics"
 :server {:host "127.0.0.1" :port 15432 :default "analytics"}}
```

Supply the publisher's JDBC URL in `PG_MIRROR_SOURCE_URL`. Check the
publication first, then start the follower:

```bash
java -jar datahike-http-server.jar mirror --check mirror.edn
java -jar datahike-http-server.jar mirror mirror.edn
psql -h 127.0.0.1 -p 15432 -U datahike -d analytics
```

The SQL port opens after snapshot and catch-up. After a publisher connection
failure, an open listener serves the last durable state while the worker
reconnects. Restart using the same store path and its adjacent
`.mirror-lock` file to resume from the recorded slot and WAL checkpoint.
The mirror publishes progress and errors on standard output. A missing,
invalidated, or advanced slot pauses apply by default. To choose how to
recover from slot loss or to follow a promoted standby, use the publisher
setup and recovery procedures in the
[pg-datahike logical replication guide](https://github.com/replikativ/pg-datahike/blob/main/doc/postgres-mirroring.md).

#### Run named mirrors from the server configuration

Put deployment settings for each worker in the optional `:pg-mirrors` map
in `server.edn`. A worker reads the selected entry and the secret files it
references. Keep credentials out of the shared file.

```clojure
{:pg-mirrors
 {"analytics" {:publication "analytics"
               :source-url-file "/run/secrets/analytics-jdbc-url"
               :store-path "/var/lib/datahike/mirror"
               :schema-refresh? true
               :server {:host "0.0.0.0" :port 15432}
               :server-config-file "/run/secrets/analytics-sql.edn"}}}
```

The source URL file contains a single PostgreSQL JDBC URL. The optional
SQL listener secret file contains a map with `:users` and `:tls` in the
same format as `:pg-listener`. A non-loopback bind requires both.
The worker name is the SQL database name unless `:server :default` is
configured. The normal HTTP launch reads the same deployment file and
leaves worker startup to the process supervisor.

```bash
java -jar datahike-http-server.jar mirror --check --name analytics --config server.edn
java -jar datahike-http-server.jar mirror --name analytics --config server.edn
```

With pg-datahike 0.1.427, add `:max-in-flight-commits 8` to a named mirror
entry to try experimental queued replay for ordinary row changes. The
default is one. An exclusive writer can make several source commits durable
in one storage write while preserving a separate history point for each.
Give the worker exclusive access to its store. See the
[queued replay guide](https://github.com/replikativ/pg-datahike/blob/v0.1.427/doc/postgres-mirroring.md#group-commit-for-ordinary-row-changes)
for limits and serial replay boundaries.

With Docker Compose, use the same server image for each service. Mount
`server.edn` read-only, give each worker a different named volume at
`/var/lib/datahike`, and mount its source and listener secrets only into its
container. The container runs as UID 10001. File mounts must be readable
by that user. The worker command is
`["mirror", "--name", "analytics", "--config", "/etc/datahike/server.edn"]`.
Disable the image's HTTP health check for the worker and monitor its SQL
readiness and replication status separately. Use the publisher's network
address as seen from the worker container.

```yaml
services:
  server:
    image: ${DATAHIKE_SERVER_IMAGE}
    command: ["--config", "/etc/datahike/server.edn"]
    environment:
      DATAHIKE_TOKEN_FILE: /run/secrets/http-token
    ports: ["127.0.0.1:4444:4444"]
    volumes:
      - native:/var/lib/datahike
      - ./server.edn:/etc/datahike/server.edn:ro
      - ./secrets/http-token:/run/secrets/http-token:ro
  analytics:
    image: ${DATAHIKE_SERVER_IMAGE}
    command: ["mirror", "--name", "analytics", "--config", "/etc/datahike/server.edn"]
    healthcheck:
      disable: true
    stop_grace_period: 40s
    ports: ["127.0.0.1:15432:15432"]
    volumes:
      - analytics:/var/lib/datahike
      - ./server.edn:/etc/datahike/server.edn:ro
      - ./secrets/analytics-jdbc-url:/run/secrets/analytics-jdbc-url:ro
      - ./secrets/analytics-sql.edn:/run/secrets/analytics-sql.edn:ro
      - ./secrets/analytics.p12:/run/secrets/analytics.p12:ro
volumes:
  native:
  analytics:
```

Set `:tls :keystore` in the listener secret file to
`/run/secrets/analytics.p12`. The mirror logs include `:serving?`, `:state`,
and `:last-publisher-poll-ms`. During an outage an already-open listener
keeps serving its last durable state, so also monitor replication progress.

### Operator landing page

Open the server root (or `/admin`) for a read-only overview of readiness, build
identity, useful operational endpoints, and the active databases visible to
your principal. Swagger UI remains available at `/swagger` for development and
API exploration.

The Datahike logo links to [datahike.io](https://datahike.io), and the page's
documentation link opens the repository's canonical
[`doc/README.md`](https://github.com/replikativ/datahike/blob/main/doc/README.md)
index.

The HTML, CSS, and JavaScript shell is public just like Swagger UI, but it
contains no server data. Entering a token makes the page call the existing
authenticated `/version` and `/databases` endpoints with the normal
`Authorization: token …` header. The token is kept only in the browser tab's
session storage; it is never placed in a URL, cookie, HTML response, or
persistent local storage.

The database list is permission-filtered by `/databases`, so the page cannot
discover catalog entries its principal may not read. In `:dev-mode` or behind
`:auth :upstream`, leave the token field blank. The page is intentionally
read-only: Swagger remains the API explorer and permission or database changes
go through the normal API.

### Prometheus metrics

The standalone server exposes Prometheus text at
`GET /prometheus`. The dedicated path is intentional: `GET /metrics` already
belongs to Datahike's public API and returns database/index statistics from
`d/metrics`.

The endpoint requires the server's normal authentication by default:

```bash
curl -H 'Authorization: token securerandompassword' \
  http://localhost:4444/prometheus
```

It includes durable transaction and conflict metrics, HTTP latency and
rejections, live connection leases, Konserve operations, and JVM/process
samples. A scraper on an otherwise protected private network can be admitted
without a token with `:metrics {:public? true}`. Set `:metrics false` to omit
the endpoint and keep the standalone server from installing the process-wide
Konserve metrics sink.

Multiple servers in one JVM share one reference-counted Konserve sink; stopping
one does not interrupt the others, and the last stop removes it. Calling
`datahike.http.server/app` directly does not claim ownership of that global
sink—the embedding host owns its process lifecycle—but its endpoint still
exports Datahike, connection, and JVM metrics. An embedding host that wants
Konserve metrics can register `replikativ.metrics.konserve/sink` with
`konserve.metrics/add-sink!` under its own id and remove it during shutdown.

### Graceful shutdown

The standalone launcher installs a JVM shutdown hook. On SIGTERM it stops
Jetty from accepting new requests, gives active handlers up to 30 seconds to
finish, and only then releases Datahike connections, the permissions database,
and the process metrics lease. Configure the grace period with
`:shutdown-timeout-ms`, `DATAHIKE_SHUTDOWN_TIMEOUT_MS`, or
`--shutdown-timeout-ms`; zero requests an immediate stop. Set an orchestrator's
termination grace period above the server timeout.

Calling `stop-server` provides the same ordered drain for programmatic server
instances and is idempotent with respect to Datahike-owned resources. An
embedding host using `datahike.http.routes/handler` still owns its HTTP and JVM
shutdown lifecycle and should call `release-all!` after its adapter drains.

### Health checks

The server exposes two unauthenticated, plain-text health endpoints for
orchestrators and load balancers:

- `GET /health/live` returns 200 while the HTTP process can answer requests.
- `GET /health/ready` returns 200 only when every database store currently held
  by the server, plus its configured `:system-db`, accepts a non-mutating Konserve
  read. It returns 503 otherwise.

Both responses intentionally contain only `live`, `ready`, or `not ready`. The
server log identifies a failed store and the exception class/type without
copying exception messages or data that might contain credentials. Data
databases are supplied dynamically by API clients today, so readiness covers
the live connections the server knows about. A later listener/reconnection
stage will open catalog entries at startup so readiness can cover those before
the first API call too.

`GET /version` returns build and runtime metadata: the Datahike version and Git
SHA, Konserve version, registered Konserve backends, and the server
configuration with credential-valued fields replaced by `REDACTED`. Unlike the
health endpoints, it requires the server's normal authentication because even
redacted configuration exposes deployment topology. Send an `Accept` header
such as `application/json` or `application/edn` to choose the response format.

The standalone server artifact registers the built-in file, memory, and tiered
stores plus the official S3, GCS, Azure Blob, JDBC, DynamoDB, and Redis backends.
It includes the PostgreSQL JDBC driver. RocksDB and LMDB remain separate because
they impose native and platform-specific runtime requirements. Embedding
applications can load any additional Konserve backend, and `/version` reports
it automatically.

`datahike.http.server/start-server` and `stop-server` do the same from a
REPL; `stop-server` releases every database the server opened, the auth
database included. `app` takes the config and a connections atom, for hosts
that want the server's exact handler (Swagger, CORS, permissions) inside
their own Jetty.

## Migrating from the standalone server

Nothing changes for clients: `:url` now points at your prefix. On the server
side, replace `start-server` with `handler` mounted in your app, pass your
atom, and bind it where the host connects. The server's `app` now takes
`(app config connections)`; `start-server config` is unchanged.

## Troubleshooting

- **401 on everything** — no `:token`, `:validator`, `:dev-mode` or
  `:auth :upstream` in the config. The client sends
  `authorization: token <token>`.
- **403** — the call reaches a database the principal has no permission on;
  the ex-data names the op and the databases. Grant, or check the principal
  your validator returns.
- **404 under the prefix** — the prefix is normalized, but the *host* must
  route the prefixed paths to the handler; check the host's dispatch.
- **413** — raise `:max-body-bytes`, or transact in smaller batches.
- **A permission does not take effect** — objects are keyed by exact `:sub`
  and store id; check `POST /permissions/relationships` as root.
- **The host does not see what a client wrote** — the host connected outside
  `(binding [*connections* connections] …)`; two connections, two views.
- **A client gets "not available over the :datahike-server writer"** — it
  called a writer-side operation the HTTP writer does not carry; run it in the
  service.

Credit: the embedding mode, its documentation shape and the security
checklist grew out of Alex Oloo's proposal in
[#755](https://github.com/replikativ/datahike/pull/755).

<a id="store-credentials-in-create-and-delete-requests"></a>

### Store credentials

Each process that opens a store supplies its own access. The store UUID is
enough to look up storage. A remote-only client also supplies its Datahike
login and any required nondefault database settings. A distributed reader
needs local read access. The transactor opens the same store with write access.
The two processes can use different accounts. For encrypted data they must
agree on the encryption settings and key.

#### Register storage on the server

Pass `:resolve-store` to `datahike.http.server/start-server` or
`datahike.http.routes/handler` in the host application. The resolver
is a Clojure function that receives one UUID and returns a complete Konserve
store map or nil for an unknown database. A standalone `server.edn` file
cannot define this function. For example, a server with an existing
encrypted file store could add these options to its authenticated configuration.

```clojure
(def accounts-id #uuid "e70ab918-a236-4597-805f-5fdd9b11bd63")

(def storage-options
  {:resolve-store
   (fn [id]
     (when (= id accounts-id)
       {:backend :file
        :path "/data/accounts"
        :config {:encoding {:encryptor {:type :aes-gcm
                                        :key (konserve.secret/ref {:env "ACCOUNTS_KEY"})}}}}))})
```

The server supplies `:id` if omitted. A different ID, a failed lookup or
an unknown UUID refuses the operation. Authorization still decides who may
access each UUID. A configured resolver owns **all** stores on that server.
The server ignores client storage settings and checks the resolved backend
against the `:create-database` policy’s `:backends` set. Choose either a
resolver or a `:create-database :store` template.

For a hosted service with customer-owned S3 buckets, register the bucket,
prefix and server access in the service's provisioning flow. Use the UUID
to retrieve that registration. The service can use its own role or a
deployment-managed secret. Datahike has no credential upload endpoint.
Keep registrations stable across restarts and release existing connections
before changing access or moving storage. When a reference supplies the
location itself, such as a JDBC URL or an Azure connection string, the
server resolves it once per store lookup and keeps the wrapped value on the
connection. This allows a new lookup function to return the same location.
Separate password and encryption key references remain deferred until use.

#### Connect from a client

```clojure
;; peer holds the Datahike URL and authentication options.
;; This database was created with schema-on-read.
(datahike.http.client/connect {:remote-peer peer
                               :store {:id accounts-id}
                               :schema-flexibility :read})
```

Match the database’s logical settings, including `:schema-flexibility` and
`:keep-history?`, when connecting. Defaults suffice for a database created
with defaults. The resolver only supplies `:store`.

A distributed reader uses its ordinary local store config and `:writer peer`.
Datahike wraps strings under known Konserve credential keys. Use
`konserve.secret/secret` for literal credentials and `konserve.secret/ref`
for deployment-local lookups. For a protected store, including one with an
encryption key, the client replaces the entire store with
`{:id accounts-id :backend :datahike/managed}` in lifecycle and HTTP writer
requests. An ID-only client config uses the same wire form. The marker keeps
the UUID visible to authorization and requires a resolver. It carries no
credential type. Ordinary credential-free configs with a backend retain
their existing behavior on servers without a resolver.

Upgrade both peers before using managed stores. Servers reject client store
credentials, secret references and encryption keys. Managed HTTP create
replies and catalog entries keep the store UUID and marker. The server
applies `:initial-tx` during creation and omits it from the reply. A distributed
writer keeps the reader's local store in its create result. The PostgreSQL
listener uses the resolver for every catalog entry, including entries from
earlier deployments. While a resolver is configured, PostgreSQL ignores
storage overrides and still applies non-storage database settings.

Kabel uses the same resolver for standalone create and delete. List existing
managed UUIDs under `:kabel :store-ids` as a vector or set to reopen them for
dispatch and sync on startup. The creation allowlist applies only to new
databases. Without a resolver, the listener continues to discover file stores
under its own root. Set `:resolve-store` at the server top level. Embedded
Kabel hosts pass the same option directly to `register-global-handlers!`.
