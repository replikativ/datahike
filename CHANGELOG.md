# Changelog

Datahike releases continuously: every merge to `main` produces a new version `0.{minor}.{commit-count}` and a Clojars release. The complete change feed is the [git log](https://github.com/replikativ/datahike/commits/main); this file highlights **user-facing** changes — new features, stability transitions, breaking changes, deprecations, and notable fixes. Internal refactors, CI tweaks, dep bumps, and test-only changes are intentionally omitted.

When something is added, it's typically marked *Experimental*. When the API contract solidifies, a separate **Status changes** entry records the promotion (with the version it happened in).

## 0.8

- **No two new entities of a transaction get the same id** — when a tempid turned out to
  be an existing entity only after other entities had got their ids, the transaction
  started over, and a map without `:db/id` could then get the id of another new entity. The
  two became one and values were lost. (0.8.NNNN, [#1365])
- **`import-db` keeps a valid-time window closed later** — a `:db.valid/to` added to an
  earlier transaction was restored on the transaction that added it, so the window stayed
  open. The index build (`:build-indexes? true`) was not affected. (0.8.NNNN, [#1365])

- **A `get-else` waits for a filter on its entity** — in a branch of an `or` or a rule such
  as `(and [(not= ?parent :none)] [(get-else $ ?parent :name "") ?name])` the lookup ran
  first and stopped the query with "Bad format for entity-id in pattern".
  (0.8.NNNN, [#1365])

- **A database with `:fuse-index-roots?` can be sent to another process** — over Kabel it
  arrived without the index roots that are kept in the commit record, and reading it
  failed with "Node not found in storage". They are sent along now, which makes such
  messages larger. (0.8.NNNN, [#1356])
- **History of one entity reads only that entity** — a query over `d/history`, `d/as-of`
  or `d/since` with its entity passed through `:in`, such as
  `[:find ?v ?t :in $ ?e :where [?e :name ?v ?t]]`, read the whole attribute for every
  call. With 3,000 entities, each changed ten times, one call takes 0.5 milliseconds
  instead of 6. (0.8.NNNN, [#1353])

- **`import-db` with `:build-indexes? true` keeps retracted arrays retracted** — a value of
  `:db.type/bytes`, `:db.type/float-array` or `:db.type/double-array` that had been
  retracted or replaced was current again in the new database. The default import was
  not affected. (0.8.NNNN, [#1353])

- **`d/as-of` leaves out retracted arrays** — a retracted value of a cardinality-many
  attribute of type `:db.type/bytes`, `:db.type/float-array` or `:db.type/double-array`
  stayed visible in every later `d/as-of` once the store had been closed and opened
  again. (0.8.NNNN, [#1353])

- **Garbage collection works after writes to a memory database** — the collector now
  follows resident index trees and any stored children they still need. Previously
  `gc-storage` stopped with `:flush-before-marking` after a transaction and could
  never reclaim deleted branches. (0.8.NNNN, [#1351])

- **Garbage collection keeps branches that are created while it runs** — a branch that was
  copied after the collector had listed the branches could lose its data, if its source
  was then deleted and the name used again, also when all history was kept. Without
  commit records it was enough that the source moved on. The collector now reads all
  branches and GC roots at one moment, from the backend of a tiered store, and marks
  that. It deletes nothing if they change too fast to be read, or if a read is not
  answered. Commits do not count, unless there are several branches or roots and no
  commit records. Shared history is marked once: a collection with 20 branches of
  100 commits takes 0.5 seconds instead of 1.4. Do not use `force-branch!` during a
  collection with a database value that no branch or root retains. (0.8.NNNN, [#1348])

- **Garbage collection keeps a branch whose name is used again** — if a branch was
  deleted and its name used again while the collector deleted, the new branch could be
  deleted instead of the old one. On stores that can delete conditionally the collector
  now keeps a key that was written again after it was listed. These are the memory,
  file, IndexedDB and tiered stores, S3 at Amazon, Google Cloud Storage, Azure, DynamoDB,
  Redis, JDBC, RocksDB and LMDB. There each deleted key costs a read and a delete, where
  up to 1000 went in one batch: on a remote store a collection that deletes much takes
  longer. For other services that speak S3, set `:conditional-delete? true` in the store
  configuration if they honour `If-Match` on a delete. If you add a backend yourself,
  update it together with Datahike: RocksDB to 0.2.31, LMDB to 0.1.28. (0.8.NNNN, [#1350], [#1352])

- **boring 0.1.46** — remote connections and dumps in CBOR return a `java.time.Instant`
  as an `Instant` instead of a `Date` cut to milliseconds, and keep both parts of a
  keyword or symbol with a slash in its namespace. An older boring returns these two as
  tagged data: update the reading side first if you send them. (0.8.NNNN, [#1350])

- **Fast-forward from an expected commit** — *Experimental.* The writer checks
  the branch head before `datahike.api/compare-and-fast-forward!`
  publishes a descendant. A stale caller leaves the branch untouched even when
  an ordinary fast-forward would succeed. (0.8.NNNN, [#1345])

- **Commits no longer slow down with the size of the schema** — every commit hashed the
  whole schema to find out that it had not changed. The hash is now kept until the schema
  changes. A small transaction in a database with 600 attributes takes 1.6 milliseconds
  instead of 10 in memory, and 9 instead of 16 in a file store. (0.8.NNNN, [#1344])

- **Equal numbers of another form join** — the planner did not join `2.5M` with `2.50M`,
  `0.0` with `-0.0` or `1.0` with a float, although they are equal and a query with a
  constant or the relational engine found them. (0.8.NNNN, [#1342])
- **Asking whether there is another one no longer makes all pairs** — what #1341 did for
  a negation with a plain comparison now holds for every form of the question: with
  functions in between (`[(- ?u ?t) ?d] [(> ?d 0)]`), nested `not` and `or`, calls of
  rules, chains of comparisons, and without a negation, as in "has another one with the
  same key" (`[?o :group ?g] [(not= ?o ?e)]` where nobody reads `?o`). The search stops
  at the first solution, and values that no later clause reads are dropped before rows
  multiply. With 4,000 rows in one group these queries took between 2 and 25 seconds
  or ran out of time, and take less than 0.2 seconds now. (0.8.NNNN, [#1342])
- **Negations that compare with the row no longer make all pairs** — in "no other one
  with the same key" or "the latest per group", such as
  `(not-join [?e ?g] [?o :group ?g] [(not= ?o ?e)])`, every row was joined with all the
  others of its group first. Now the search stops at the first match, and the body is
  evaluated once for each group. With 6,000 rows, half of them in one group, that takes
  50 milliseconds instead of 15 seconds. (0.8.NNNN, [#1341])
- **Databases as Git repositories** — *Experimental.* With `:git` in its config and
  Geschichte on the classpath, the HTTP server takes `git push` and `git clone`.
  Commits, files and the definitions in the code are then queried with Datalog, also
  across repositories. A push to a new name makes the database if `:create-database`
  says where. See [Git repositories on the HTTP server](doc/git-server.md).
  (0.8.NNNN, [#1337])
- **Connect to a server's database by its name** — `(client/connect {:name "accounts"
  :remote-peer {…}})` needs neither the store nor the options the database was
  created with, if the server has a `:system-db`. (0.8.NNNN, [#1337])
- **A rule whose head repeats a variable no longer slows down its callers** — a query
  that joined what `[(reach ?a ?a) …]` answers with a pattern ran on the relational
  engine, without the new recursion. For the call graph of a Clojure project that meant
  more than six minutes instead of two seconds. Queries over many rules also plan
  faster: what a rule does with its arguments is worked out once. (0.8.NNNN, [#1339])
- **Large recursive rule programs need less time and memory** — a rule whose clauses are
  only connected by the recursive call was split into parts that held all pairs of what
  these clauses match; an unread flag like `[?f :active true]` was taken for few rows and
  read first; and for a call with rows for most of the data, the run that asks for these
  rows got as much time as the one for everything. The call graph of a Clojure project
  with 97,000 lines takes 3.3 seconds instead of 27, with a twelfth of the rows in
  memory. (0.8.NNNN, [#1339])
- **Clauses that only share one value are no longer joined with each other first** — in
  `(back ?b ?a) [?a :kind ?k] [?b :kind ?k]` with an input or a single row for `?k`, all
  pairs of `?a` and `?b` were made before the rule selected among them. With 4,000 of each
  that took half a minute instead of 40 milliseconds. (0.8.NNNN, [#1339])
- **Dates after the year 9999 can be exported** — `export-db` and `export-graph-dump` failed
  with `:boring/unrepresentable-date` when a value was a date before the year 0 or
  after 9999, such as `(Date. Long/MAX_VALUE)` for "forever". A dump writes such a date
  as CBOR extended time (tag 1001) now; older versions cannot import that dump. All
  other dumps keep their bytes. Building an index in the background over such dates
  failed the same way. (0.8.NNNN, [#1334])
- **Large programs of rules plan their joins faster and better** — joining the results
  of rules in the same recursion guessed how many rows share a key if there was no
  index for it yet, and could be off by orders of magnitude. The rows are counted now.
  Ordering long rule bodies also takes less work. The call graph of one Python
  package took 24 s and now takes 3 s. (0.8.NNNN, [#1332])
- **The vectors of a Proximum index live in Datahike's own store** — `:store-config`
  is now optional. Without it there is one store to configure, back up and delete,
  and `d/gc-storage` also collects the generations of the index that no retained
  commit names. In a store of its own they stay forever. Existing indexes keep their
  `:store-config` and their store; older versions of Datahike cannot open a database
  with the new kind. See
  [Vector Similarity with Proximum](doc/secondary-indices.md#vector-similarity-with-proximum).
  Needs Proximum 0.1.51. (0.8.NNNN, [#1331])
- **Purge erases vectors from a Proximum index** — a purged vector was no longer
  found, but stayed in the current index. Now a transaction with a purge rewrites the
  chunks that hold deleted or replaced vectors, which can take a while on a large
  index; other transactions are unchanged. Earlier commits keep the vector until
  `d/gc-storage` removes them. See
  [Purge propagation](doc/secondary-indices.md#purge-propagation).
  (0.8.NNNN, [#1331])
- **A purge while a secondary index is being built reaches it as a purge** — it was
  recorded as an ordinary retraction. If an old value of an entity was purged during
  the build, the finished index could lack its current one. (0.8.NNNN, [#1331])
- **Programs of many rules that call each other** — a query for a rule that is not
  recursive itself but calls the same recursion several times evaluated that
  recursion once per call. Now the rule is evaluated together with it. On 65 rules
  for the call graph of a Python package this ran out of memory and now takes 0.7 s.
  A call with known arguments asked such rules in many ways, up to some 30 times
  the work of computing them completely. It asks in fewer ways now, and if a call
  still takes long, a complete evaluation runs in turns with it and the first one
  that is done answers. (0.8.NNNN, [#1330])
- **A parameter can come twice in a rule head** — `[(reach ?a ?a) [?a :kind :node]]`
  is no longer left to the slower relational engine. (0.8.NNNN, [#1330])
- **Small relations among many ids** — joining a few facts without a common
  variable cost as much as there were ids in the query, for each row. (0.8.NNNN, [#1330])
- **A constant in the call of a recursion inside of a rule** — in
  `[(both ?x ?y) (reach ?x ?y) (reach ?y ?x)]`, `(both 1 ?y)` derived all pairs of
  things reachable from 1. Now it follows only the way from 1 and the way to 1. (0.8.NNNN, [#1330])
- **Functions in recursive rules** — a function could be called with a value that
  another clause of the rules excludes, and if it threw, the query failed. (0.8.NNNN, [#1330])
- **Comparisons in recursive rules use the index** — `[?e :ts ?t] [(< ?t 20)]` reads
  that range of an attribute with an index and a number or string type. (0.8.NNNN, [#1330])

- **Aggregates in rule heads** — `[(callers ?f (count ?g)) [?g :calls ?f]]` gives
  one row for each `?f`. `min` and `max` also work inside of a recursion, so
  `(dist ?a ?b (min ?km))` finds shortest distances, also in graphs with circles.
  The error `:query/unstratified-aggregate` tells where a rule uses such a value in a way
  that needs its final value. See
  [Aggregates in rule heads](./doc/query-engine.md#aggregates-in-rule-heads). (0.8.NNNN, [#1329])

- **A recursion asks the rules it uses only for what it has found** — in
  `[(affected ?f ?n) (uses ?f ?via) (offers ?user ?via) (affected ?user ?n)]`, rules
  like `uses` and `offers` with several branches were computed for everything if
  `?n` was known. "What does a change of this function affect" on the code of
  Datahike derived 109,000 rows for some 100 answers and took 95 ms, and now
  mostly takes 15 to 30 ms. The joins of such rules are ordered by the work of all
  their steps, not of the next one alone. (0.8.NNNN, [#1328])

- **`d/warm-datoms` warms the whole range when components are left out** — with
  `[:item/id]` on `:avet` it fetched the path to the first datom of the
  attribute instead of all of them, and with `:unbounded? true` it could throw.
  It also left the last leaf cold when a range ended exactly with one. Now the
  matching `d/datoms` or `d/seek-datoms` finds every node in the cache, as long
  as the budget allows. (0.8.NNNN, [#1327])
- **Recursive rules read and derive only what a call asks for** — a new engine
  evaluates them in the planner, on the JVM and in ClojureScript. Before, a rule was
  computed for all its arguments and filtered at the end, except for a few simple
  shapes. A recursion through two patterns, like "which files depend on this one",
  now takes milliseconds instead of seconds on 30,000 facts, also if the start comes
  from another clause or a collection. Large recursions are much faster as well.
  See [Recursive rules](./doc/query-engine.md). (0.8.NNNN, [#1325])
- **Recursion through `or` and `not`** — a rule that calls itself inside `or`, `and`
  or `not` failed with a stack overflow. Negation in a circle now gives the
  well-founded answer, and the error `:query/unstratified-negation` if the facts leave
  the answer open. (0.8.NNNN, [#1325])

- **A variable inside an `or-join` no longer mixes with an outer one of the
  same name** — a variable that an `or-join` does not declare is local to it.
  The planner took an outer variable of the same name for bound as soon as the
  `or-join` had run. A predicate on it could then run too early and let
  everything pass, so the query returned silently wrong rows in the default
  configuration, for some variable names. The relational engine was already
  correct. (0.8.NNNN, [#1321])

- **`d/datoms`, `d/seek-datoms`, `d/rseek-datoms` and `d/index-range` keep index
  order on `d/as-of` and `d/since`** — they returned the right datoms in arbitrary
  order. The current database and `d/history` were not affected. (0.8.NNNN, [#1319])

- **An entity in a Stratum index need not have every indexed attribute** — after the
  first batch, a transaction failed with `append! requires values for all columns` if
  one of its new entities lacked an attribute of the index. Fixed in Stratum 0.3.91.
  (0.8.NNNN, [#1318])
- **Aggregates with a Stratum index are right, or do not use it** — an aggregate
  that a Stratum index could answer ignored conditions the index does not hold. For
  example, `[:find (min ?x) :where [?e :salary ?x] [?e :name _]]` also counted
  entities without a `:name` if only `:salary` was indexed. Also wrong were patterns
  on several entities, a value of an attribute outside the index, an attribute that
  some entities lack, keywords in `:find`, and integers, which could come back as
  doubles. The index now answers only what it can answer, and the ordinary path
  takes the rest, which can be slower. Every attribute of the query must be in the
  index, have a declared value type, and have a value in every indexed entity. (0.8.NNNN, [#1317])

- **A Stratum index holds no value where an entity has none** — a missing number in
  the first batch of an index was stored as 0. Queries through `d/q` no longer
  depend on it; a query spec run directly on an older index still sees the 0 until
  the index is rebuilt. (0.8.NNNN, [#1317])

- **Joins between entities return all rows, and only those that match** — the
  query planner answered several kinds of queries wrongly, without an error. The
  relational engine (`*disable-planner*`) was already correct:
  - Two entities joined only by a transaction or `added` variable gave no rows
    when that variable stood in a further pattern of the first entity, as in
    `[:find ?c :where [?p :path "a"] [?p :content _ ?tx] [?r :pub ?c ?tx]]`. It
    depended on the clause order and on `:find`.
  - Two or more entities joined to the same variable of another one gave the rows
    that matched any of them instead of all, as in
    `[:find ?a :where [?a :age _] [?b :likes ?a] [?c :follows ?a]]`.
  - On `d/history`, an entity with several patterns lost rows when it was read by
    a range of an indexed value, as in `[?e :age ?a] [?e :name ?n] [(>= ?a 18)]`,
    or by the values of another entity.
  - Two patterns that share an attribute variable could give no rows when a
    predicate compares the two, as in `[?a ?attr ?x] [?b ?attr ?y] [(not= ?x ?y)]`.
    It depended on the names of the variables.

  (0.8.NNNN, [#1315])

- **A lookup by transaction answers with what the view holds** — on `d/as-of` and
  `d/since`, a lookup with a given transaction, as in
  `[:find ?e :in $ ?tx :where [?e :s _ ?tx]]`, could return a value that a later
  transaction inside the view had replaced. This affected the relational engine,
  the planner where it uses the same lookup, and `d/datoms` and `d/rseek-datoms`
  with a transaction component. On `d/history`, a lookup of one entity, attribute,
  value and transaction left out a retraction. (0.8.NNNN, [#1316])

- **Predicates and joins on an indexed value** — the query planner answered these
  wrongly or raised; the relational engine (`*disable-planner*`) was right:
  - A predicate on an input that is also the value of an indexed attribute, as in
    `[:find ?a :in $ ?x :where [?a :i ?x] [(>= ?x 1)]]`, returned entities with
    other values than `?x`, or raised a `NullPointerException`.
  - On `d/history`, `d/as-of` and `d/since`, a join on an entity that is read by a
    range of an indexed value was ignored, as in
    `[?a :i ?x] [(> ?x 0)] [?c :r ?a]`.
  - A range without any value in it, as in `[(> ?x 5)] [(< ?x 1)]`, raised an
    `AssertionError`. It matches nothing.
  - A string or boolean joined to an entity raised a `ClassCastException`.
    It matches nothing.

  (0.8.NNNN, [#1316])

- **An aggregate counts an entity once for a blank value** —
  `[:find (count ?a) :where [?a :i ?x] [?a :m _]]` counted `?a` once for every
  value of a cardinality-many `:m`, and `sum` added it as often. An attribute
  variable had the same effect. (0.8.NNNN, [#1316])

- **Full-text search finds the parts of identifiers** — a Scriptum index declared
  with `:analyzer :identifiers` in its `:db.secondary/config` finds `timeout_sec`
  and `setTimeout` for `timeout`. Other indexes are unchanged. The Scriptum adapter
  now also works in a GraalVM native image, with Scriptum 0.1.34 or later. See
  [Scriptum Config](doc/secondary-indices.md#scriptum-config).
  (0.8.NNNN, [#1314])

- **An open database with `:fuse-index-roots?` keeps its index roots** — such a
  root is only in the commit record, not in the store under its own address, but
  an open database held it by a soft reference after a commit. When the garbage
  collector took it and the node cache no longer had it, reads and transactions
  failed with "Node not found in storage" until the database was opened again.
  Nothing was lost in the store. Large transactions with a small
  `:store-cache-size` made this likely, and native images more so.
  (0.8.NNNN, [#1313])

- **Repeated valid-time values are kept in history** — writing an unchanged
  value again, for a cardinality-one attribute of a secondary index with
  `:valid-time true`, moved the current value to the new transaction but did not
  record it in history. After a `:db.history.purge/before` between the two
  writes, the value was still current but missing from `d/history`, and an
  export with `:history? true` left it out. Now history holds both writes, and
  `:tx-data` reports the new one without a retraction. `d/as-of` returns the
  value with its latest write, so `d/valid-at` on top of it uses that write's
  window; see [Valid time](doc/valid_time.md#querying-at-a-valid-time) for
  querying all of them. Several writes of such an attribute in one transaction
  are recorded as their net effect, as for other attributes. Existing databases
  are not repaired, but writing the value once more records it.
  (0.8.NNNN, [#1310])

- **Purge erases text from the files of a Scriptum index** — a purged value was no
  longer found by a search, but its text stayed in a Lucene segment that the
  current index still used, so `d/gc-storage` could not remove it. Now a
  transaction with a purge rewrites the segments that hold deleted documents,
  which can take a while on a large index; other transactions are unchanged. Text
  left by earlier purges goes with the next one. Needs Scriptum 0.1.33. A vector in
  a Proximum index still stays in its files after a purge; the documentation now
  says so. See [Purge propagation](doc/secondary-indices.md#purge-propagation).
  (0.8.NNNN, [#1312])

- **Purge erases values from every row of a Stratum index** — a purge ended the
  current row of a `:valid-time` index as a retraction does, so the purged value
  stayed in that row and in the rows of past windows, and queries over past
  windows still returned it. The purge of a value that was no longer current did
  not reach the index at all. Now the value is gone from all rows of the entity
  and from the dictionary of a string column. Values purged by an earlier version
  stay in existing indexes. Other index types can implement the optional protocol
  `ISecondaryPurge`; see
  [Purge propagation](doc/secondary-indices.md#purge-propagation).
  (0.8.NNNN, [#1311])

- **A `not` waits for a variable that a later clause binds, in the relational
  engine too** — in `(edge ?k ?a) (not (edge ?a ?q)) (link ?a ?q)` the `?q` in
  the `not` is the one from `link`. With `*disable-planner*`, or for a query
  that the planner leaves to the relational engine, the `not` ran first and
  treated `?q` as its own, which returned silently wrong rows. The planner was
  already correct. A variable that occurs only inside the `not` stays local to
  it. (0.8.NNNN, [#1322])

- **Rules in the relational engine: no lost rows, and recursion with a filter
  ends** — with `*disable-planner*`, or for a query that the planner leaves to
  the relational engine:
  - A rule that calls the same rule twice, as in
    `[(p ?a ?b) (link ?a ?b) (link ?b ?a)]`, silently lost rows.
  - A recursive rule with a `not`, a predicate, a repeated variable or an
    `or-join` beside the recursive call could run forever on cyclic data. Such
    rules are now evaluated like recursive rules without them. That is faster on
    long chains and slower on small, shallow graphs.
  - A constant in a rule call, as in `(p ?x 0)`, also replaced a local variable
    of the same name inside an `or-join` or `not-join` of the rule.
  - A `not` inside an `or-join` waits for a variable that a clause outside
    binds. An `or-join` waits likewise for a variable that only some of its
    branches bind, also inside another `or-join`, instead of failing with
    `Can't sum relations`.

  The planner was already correct. (0.8.NNNN, [#1324])

- **A rule may call itself inside an `or-join`, `or` or `and`** — such a
  recursion was not recognized. On cyclic data, as in
  `[(reach ?a ?b) (or-join [?a ?b] (link ?a ?b) (and (link ?a ?z) (reach ?z ?b)))]`
  over links that lead back to their start, the query ran forever or overflowed
  the stack, in the default configuration as well. Left recursion failed on any
  data. Each alternative is now treated as a branch of the rule.
  (0.8.NNNN, [#1326])

- **A variable that occurs only inside a `not` stays local to it** — when a
  `not` repeated a variable in one clause, as in
  `(edge ?a ?b) (not (edge ?a ?k) (edge ?k ?k))`, the query failed with
  `Cannot resolve any more clauses`: the `not` then also demanded a value for
  its local `?k` from outside. With a second `not` inside it, the planner could
  return silently wrong rows instead. Both engines now answer such a query.
  A `not` that shares no variable with the rest of the query is still refused.
  (0.8.NNNN, [#1309])

- **Stratum 0.3.90** — use at least this version for a `:valid-time` index.
  Before, each update of an entity also repeated its rows that were already
  superseded, so that the index grew quickly and a query on it could return an
  entity several times. The cost of a write also grew with the square of the
  number of rows when the index covers a string attribute; now it grows linearly.
  Indexes that already hold repeated rows are not repaired. (0.8.NNNN, [#1311])

- **An `or-join` or rule that reads a variable before it binds it waits for
  it** — `[(inc ?c) ?c]` in a branch binds `?c`, but only from a `?c` that comes
  from outside. The planner took such an `or-join` for one that needs nothing
  and could run it before the clause that binds `?c`. A valid query then failed
  with `Cannot resolve any more clauses`, often only for some names of its
  variables. The relational engine was already correct. (0.8.NNNN, [#1323])

- **A rule or `or-join` with a filter keeps its condition wherever it runs** —
  the planner put the steps of a rule body or an `or` branch in order as if the
  clauses written before it had already run, and could then run it before them.
  A filter such as `[(not= ?k ?b)]` was applied before `?k` had a value, so a
  query like `(edge ?a ?b) (back ?b ?a)`, where `back` calls a rule with a
  filter, returned silently wrong rows in the default configuration. Other
  queries failed with `Cannot resolve any more clauses`. Which one happened
  could depend on the names of the variables. The steps are now ordered again
  when the rule or `or` runs earlier than its plan assumed; the relational
  engine was already correct. (0.8.NNNN, [#1307])

- **Compiles next to `replikativ/logging` 0.1.5** — since 0.8.2041, loading
  Datahike in an application that brings that version failed with `Method code
  too large!`. The writer's loops now stay well below the JVM's limit, and
  Datahike itself depends on 0.1.5. (0.8.NNNN, [#1304])

- **`merge-db` with an unknown parent, and parents of merge commits** — merging
  a branch that does not exist shut down the connection's writer, so that every
  later transaction failed until a reconnect. Now only that merge fails, with
  `:type :parent-does-not-exist-in-store`. With `:writer-ownership :exclusive`,
  the commits after a merge also recorded the current head of the merged branch
  as a parent, although nothing newer had been merged; now only the merge commit
  does. Merges that were queued together and written as one commit keep all their
  parents, not only those of the last one. (0.8.NNNN, [#1303])

- **Two keywords as the values of an attribute** — a map such as
  `{:tags [:user/id :user/name]}` was refused, or without a value type stored as
  a single value, when `:tags` has many values and `:user/id` is an identity
  attribute: the pair was taken for a lookup ref. Now only ref attributes read a
  pair that way.

- **Fast-forward** — *Experimental.* `fast-forward!` makes an existing commit
  the head of a branch, like `git merge --ff-only`, if the current head is one
  of its ancestors. The commit keeps its id and no new commit is written, where
  `merge-db` and `force-branch!` always write one. It goes through the writer,
  so open connections and listeners see it. See
  [Fast-forward](doc/versioning.md#fast-forward). Not available on a store that is
  served to Kabel replicas. (0.8.NNNN, [#1298])

- **`release` finishes what the connection accepted** — `release` returned while
  a local writer could still be working on transactions, and did not keep a
  reconnect from starting a second writer on the same branch. With
  `:writer-ownership :exclusive`, the released writer could then overwrite
  transactions that the new connection had confirmed. With `:shared`, callers
  could wait forever for a transaction submitted before the release. Now
  everything submitted before a release is committed and answered. `release`
  still returns at once; a `connect` to the same branch in the same process, and
  `delete-database`, wait until the released writer has finished. After 60
  seconds `connect` fails with `:type :datahike/connection-closing`. The store
  and secondary indexes of a released connection are closed when its writer has
  finished, no longer before `release` returns. In ClojureScript only a `connect`
  with `{:sync? false}` waits. To wait for the release itself, use
  `(release conn {:sync? true})`, or `{:sync? false}` for a channel; the options
  also take `:release-all?`. (0.8.NNNN, [#1299])

- Async `commit-as-db`, `branch-as-db` and branch history now await cold schema metadata, enabling immutable snapshot reads on async-only stores such as IndexedDB. (0.8.NNNN, [#1291])

- **`:db.type/bigint` indexes order by value on ClojureScript** — a
  JavaScript BigInt, which `:db.type/bigint` holds on ClojureScript and fress
  reads a JVM BigInteger as, had no order of its own in `compare-value` and
  was ranked by a hash that changes on every call, so its AVET order and
  lookups were not stable. BigInts are now ordered by value, numbers among
  them, and datoms holding one hash by value. (0.8.NNNN, [#1290])

- **Commit-graph dump** — *Experimental.* `export-graph-dump` writes every
  retained commit of a store — all branches, merges and pinned commits — as
  its difference to one exported parent, read from the commits' own trees,
  for Datahike 0.9 to import; there is no graph import in 0.8, and
  `import-db` refuses such a dump by name. Each commit's running digest is
  checked against a digest of its own nodes, and `verify-graph-dump` checks
  a dump against its source store. JVM and persistent-sorted-set indexes only.
  `:db.type/store-ref` objects are not carried: such stores are refused unless
  exported with `:store-refs :external`.
  See [The commit-graph dump](doc/migration.md#the-commit-graph-dump-for-datahike-09).
  (0.8.NNNN, [#1286])

- **Query statistics** — `query-stats` now returns only the public fields
  `:query`, `:ret`, `:stats`, `:consts`, `:rules` and, when present,
  `:count-fns?` and `:fn-counts`. Code that inspects additional execution
  context keys should stop relying on them. (0.8.NNNN, [#1285])

- **TypeScript pull options** — `PullOptions.eid` now accepts a single
  `EntityId`. For multiple entities, change the options type to
  `PullManyOptions` and pass `pullMany(db, { selector, eids: ids })`.
  The positional form `pullMany(db, selector, ids)` is unchanged.
  (0.8.NNNN, [#1285])

- **Named query sources** — Source-qualified logical clauses now enforce
  repeated variables in both list and vector form. For example,
  `[$old not [?e :friend ?e]]` excludes only self-links. (0.8.NNNN, [#1285])

- **Temporal queries** — Date-based `as-of` and `since` queries now respect
  backdated transactions, including joins and `get-else`. When matching
  transactions do not form a contiguous prefix or the timestamp log has
  gaps, some joins can take longer. Queries combining
  a filtered source with another database honor the filter on both hosts.
  (0.8.NNNN, [#1285])

- **Suspendable ClojureScript reads** — *Experimental.* Embedded callers can
  pass `:sync? false` on the request map for `q`, `pull` and `pull-many` to
  await cold index pages. This includes ordered bindings, disjunction,
  negation, recursive rules with caller inputs and named sources, nested
  queries and pulls, and reads through filtered, history, as-of, since
  and valid-time views.
  Applying `as-of` outside `valid-at` is rejected even after composing
  filters or clearing markers.
  See [supported reads and current limits](doc/cljs-support.md#suspendable-reads-experimental).
  (0.8.NNNN, [#1285])

- **Recursive rule calls** — Multi-source rule queries now handle lookup
  inputs without passing unresolved vectors to entity scans. Intermediate
  results respect constant arguments. A recursive call constrained to an
  unreachable endpoint could previously return unrelated paths.
  (0.8.NNNN, [#1285])

- **Indexed predicate correctness** — Preserve `false` as an index bound
  and check conflicting equality and range predicates on the same value.
  When the projection drops the attribute, count distinct rows before
  applying the query limit.
  (0.8.NNNN, [#1285])

- **Embedded CLJS transactions (experimental, compatibility change)** —
  The local writer now waits for cold index pages during evaluation and
  publication. The channel and Promise APIs are unchanged. Failed initial
  transactions and missing storage acknowledgements now reach callers.
  If reading the branch head fails, `connect` closes its store handle so
  it won’t block IndexedDB deletion.
  Final release drains accepted writes. An asynchronous reconnect waits for
  the drain, while a synchronous reconnect during it raises `:writer-draining`.
  Local functions and full-report predicates can use `d/def-tx-fn` or
  `d/async-tx-fn` to await reads. Ordinary synchronous callbacks still need
  resident data or synchronous storage. See [local transactions](doc/cljs-support.md#local-transactions-experimental)
  and [CLJS limitations](doc/cljs-support.md#limitations). (0.8.NNNN, [#1289])

- **Transaction correctness** — A shared writer now rejects or retries all
  dependent commit groups after a head conflict. A history cutoff preserves
  live children moved between parents. Transactions validate explicit
  current-transaction time windows and tuple replacements, derive the first
  composite in its declaring transaction and resolve false-valued identities.
  Partial purges remove derived tuple history, rebuild surviving identities
  and adjust the database hash for removed historical assertions. A purge
  fails if the resulting composite violates uniqueness. When replaying datoms,
  keep each transaction report together and in source order. Installed
  transaction functions receive their arguments without tempid rewriting.
  (0.8.NNNN, [#1289])

- **Resumable streaming import** — *Experimental.* `import-db`,
  `import-source` and `import-from-datomic!` take `:resume? true`: each batch
  commits a small cursor in the same commit as its datoms, compare-and-set
  against the previous position, and a later call with the same source and
  options continues after the last batch that landed. A resumable import keeps
  the source's transaction ids and needs a mapping that names every id (not
  `:allocate`); a function, `ILookup` or `:xform` needs a `:resume-key`.
  Refused up front for `:on-error :collect`, `:build-indexes?` and a dump the
  import would have to sort first (`{:sort? false}`), and refused on resume
  when the target was written to since the interruption. Calling a finished
  import again re-verifies it. `:scratch-dir` moves the index build's spool and
  sort runs, and the sort of an unsorted history dump, off the system temp
  directory. See [Resuming an interrupted import](doc/migration.md#resuming-an-interrupted-import).
  (0.8.NNNN, [#1128])

- **The streaming import refuses an entity mapped at or above `tx0`** —
  `:offset` over Datomic-sized ids dropped every entity datom silently; it is
  now `:import/eid-above-tx0`, as on the index-build path, and
  `import-from-datomic!` refuses `:offset` by name
  (`:datomic/eids-offset-unsupported`). A partial `:eids` mapping that assigns
  an id the importer had already allocated to another entity is refused
  (`:import/eid-collision`) instead of merging the two. (0.8.NNNN, [#1128])

- **Store credentials** — Each process opens storage with its own credentials.
  HTTP and Kabel clients send a store UUID for protected stores. Register
  the server's storage configuration with `:resolve-store` before using them.
  The server applies `:initial-tx` once and omits it from create replies.
  See [Store credentials](doc/http-routes.md#store-credentials). (0.8, [#1272])

- **Negation in nested rules avoids unrelated joins** — `not` and `not-join`
  now join only the relations that bind their variables. Crossing unrelated
  relations multiplied rows in later rule calls and could exhaust the heap
  with either query engine. Fixes [#1273]. (0.8, [#1274])

- **Commits no longer record the connecting process's store credentials** —
  every head and commit record stored the full config of the process that
  wrote it, including its `:store` map (paths, hosts, users, a JDBC
  `:password`, access keys) and its `:writer` (a remote writer's token). Anyone
  who could read the store, or a replica synced from it, could read them. A
  record, and a GC root copied from one, now keeps `:backend`, `:id` and the
  compressor of `:store`, and drops `:writer`, `:remote-peer`,
  `:search-cache-size` and `:store-cache-size`; the creation settings
  connect checks and adopts are kept, and commit ids are unchanged. Connect on
  earlier 0.8 releases already ignores the dropped keys, and records written
  before this change open as before. Those records are immutable and keep
  what they hold until garbage collection removes them, and replicas and
  tiered caches copy them as they are, so rotate any
  credentials that were passed inline in a store config. Database values sent
  over Kabel are cleaned the same way since [#1270].
  (0.8, [#1268])

- **Kabel no longer sends the sender's store access details in database
  values** — a database value or transaction report encoded for Kabel carried
  the sending process's full config, so a server broadcasting transactions to
  its clients, browsers included, sent them its own store config (paths,
  credentials) and writer settings (tokens). The server's reply to a Kabel
  create-database request also returned its store config. Both now carry the
  same reduced config as a stored record. Peers look their store up by `[:config :store :id]`, which is
  kept, and synced connection heads already take the client's own config.
  Branch heads written before [#1268] still hold the old config and are synced
  as they are until the branch commits again. Creating a database over Kabel
  still sends the client's store config to the server, on purpose. Rotate
  credentials and writer tokens that a server's config held inline.
  (0.8, [#1270])

- The relational query engine terminates on finite left-recursive reachability
  queries, including cyclic graphs and rules with required inputs. Positive
  recursive rules over datom patterns share answers between recursive calls.
- Changing an attribute from cardinality-many to cardinality-one preserves
  the original transaction of each surviving assertion in history, including
  when the value is overwritten in the same transaction as the schema change.
  Previously lost assertions cannot be reconstructed. ([#1135])

- Both query engines reject user rules named `not`, `not-join`, `or`,
  `or-join`, or `and`. Rename the rule and its calls to a name such as
  `app/not`.

- Renaming an attribute in an `:attribute-refs?` database retires its old
  name for map and vector transactions. Its entity ID, values and indexes
  follow the new name. A new attribute can take the retired name in the same
  transaction. Existing snapshots retain the names they recorded.
  [#972](https://github.com/replikativ/datahike/issues/972)

- Attribute-reference databases now include their initial system datoms in
  `:hash`. Opening an older database recovers the missing contribution from
  its stored system schema. The next commit persists the corrected hash.
  [#943](https://github.com/replikativ/datahike/issues/943)

- A keyword from a query input, stored value, or scalar function can name an
  entity in a later pattern. Projection keeps the original binding. For
  example, `[?e :color-key ?k] [?k :db/ident ?ident]` can return
  `[:color/red :color/red]`. [#1241](https://github.com/replikativ/datahike/pull/1241)

- **A much smaller JVM classpath** — the default classpath a library user
  resolves drops from 66 jars (36.8 MB) to 57 (11.2 MB). The ClojureScript
  compiler and Closure (~25 MB) no longer arrive: konserve 0.9.416, hasch,
  superv.async, geheimnis, incognito and kabel 0.3.146 keep it out of their
  runtime dependencies. ClojureScript-only libraries (`cljs-cache`,
  `transit-cljs`, and konserve's `cljs-node-io` and fress) stay runtime
  dependencies, so ClojureScript consumers declare nothing new; on the JVM
  they are a few KB that nothing loads. transit's msgpack codec and JUnit
  (now test-only; the jar no longer ships the Java API's test classes) are
  gone: JVM code that writes or reads transit's `:msgpack` format adds
  `org.msgpack/msgpack-core`. The standalone server's classpath loses the
  compiler too. (0.8, [#1095], [#1240])
- **A one-value input no longer widens an attribute variable, and a fraction
  is no entity id** — two wrong answers from rebinding a cached plan with a
  one-row input. `[?e ?a ?v]` with `?a` bound by a one-element collection,
  tuple or relation returned every attribute of `?e`: the plan had chosen a
  scan over all attributes, and writing the value into the clause afterwards
  did not narrow it. And a number in entity position was seeked as a long, so
  `1.0` or `1.50M` found entity 1. Both now leave the query to the relation
  path, which answers as the relational engine and Datomic do. (0.8, [#1239])
- **The search cache works with core.cache 1.2** — core.cache 1.2's
  `lookup-or-miss` caches a delay and hands it to the cache's `miss`, and
  datahike's LRU search cache counted that delay: every cached search failed
  with "count not supported on this type: Delay" once core.cache 1.2 was on
  the classpath (as it can be, transitively). It now counts what the delay
  delivers. (0.8, [#1237])
- **Dependency security round** — the HTTP server (`datahike-http-server`
  and the `:http-server` alias) moves to ring 1.15.6, which brings Jetty
  12.1.14 (CVE-2026-10050 and three moderate advisories), and logback 1.5.38;
  jsonista 1.0.2 moves Jackson to 2.22.3 for every consumer. (0.8, [#1237])
- **Removed: `datahike.query/*fold-scalar-ins*` and
  `datahike.query.execute/*prepared-execution*`** — the escape hatch kept while
  value-free scalar inputs settled ([#1167]). A scalar `:in` value now always
  stays a binding and is executed prepared; only a value that shapes the plan
  (a function, a variable in attribute position) is still written into the
  clauses. With the hatch on, a value that cannot be an entity matched as a
  wildcard (`[?x :name ?n]` with `"alice"` returned every value of every
  attribute) and `=`-equal values such as `1020` and `1020N` shared a cached
  plan. Code that binds either var must drop the binding. (0.8, [#1238])
- **An ident passed through `:in` names its entity, as in Datomic** —
  `[:find ?e :in $ ?i :where [?e :ref-attr ?i]]` with `:an/ident` returned
  nothing, on both engines, while the literal `[?e :ref-attr :an/ident]`
  matched. A keyword input now resolves to the entity it names where a pattern
  expects an entity (entity and tx positions, a ref attribute's value), for
  scalar, collection and relation bindings and through rules, and the variable
  keeps the keyword in results. Elsewhere (a keyword attribute's value, a
  predicate) it stays a keyword. Under `:attribute-refs?` the relational
  engine now also resolves a lookup ref passed for a ref attribute's value.
  (0.8, [#75], [#1236])
- **A `not` comparing its own variable with an outer one now excludes rows** —
  in `[?e :x/lim ?l] (not [?e :x/val ?v] [(= ?v ?l)])`, the planner treated the
  negation's local `?v` as already bound, ran the predicate before the pattern
  that binds it, and so excluded nothing. This returned silently wrong results
  in the default configuration whenever the outer variable came from a
  pattern, a function or `:in`. The body is now planned with only the
  variables bound outside it; the relational engine was already correct.
  (0.8, [#938], [#1234])
- **Connect no longer refuses a store over an unknown or longer version** — a
  dependency loaded from a git or `:local/root` checkout has no version, and
  `nil` compared as older than any release, so such a setup could not open a
  store written by released konserve or persistent-sorted-set. Versions were
  also compared as strings, which would have refused a store written by
  konserve 0.9.999 once konserve 0.9.1000 is loaded. An unknown version now
  never reads as older, and versions compare by their numbers. (0.8, [#902])
- **An attribute that still has data can no longer be removed under
  `:attribute-refs?`** — `[:db/retractEntity [:db/ident :name]]` (or retracting
  its `:db/ident`) succeeded on an attribute with datoms, leaving them under an
  id no schema describes: queries by the attribute found nothing and
  `pull '[*]` threw "Attribute ref not found". The same happened when the
  transaction handed the ident to another entity. An attribute entity that
  loses its ident must now have no current or history datoms; retract the
  data first (on a database without history), or migrate it to a new
  attribute. Renaming stays allowed. (0.8, [#532], [#1235])
- **Online GC is refused where it loses data, and deprecated** — online GC
  frees the nodes a commit replaced, but a database that keeps commit records
  (`:commit-graph?`, on by default) or fuses index roots
  (`:fuse-index-roots?`) still names them: older commits then read another
  tree's datoms or fail, and with fused roots a later `gc-storage!` could
  delete the live database. `create-database` and connect now refuse
  `:online-gc {:enabled? true}` on such a database with `:online-gc-unsafe`,
  and `online-gc!` skips it when called directly. Both settings are fixed at
  creation, so existing databases switch online GC off — `:online-gc` is now
  chosen per connect rather than compared with the stored config — and use
  offline GC: `datahike.gc/start-background-gc!` with `:history-window-ms`
  keeps the store bounded. Online GC stays available on databases created with
  `:commit-graph? false` and without fused roots, warns that it is deprecated,
  and is removed in 0.9. (0.8, [#1233])
- **Purging history works on ClojureScript** — `:db.history.purge/before` called
  the JVM's `Date.before`, so on Node and in the browser it failed with a
  TypeError. It now uses the cross-platform date comparison, and the purge
  tests run on Node too. (0.8, [#870])
- **New databases compress with zstd.** A database created on a store that can
  compress (file, JDBC, S3 and the other backends built on konserve's default
  store, and tiered stores over them) records `{:type :zstd}` in its store
  config and writes zstd from then on; connects adopt it, so configs need no
  change. In the measurements behind this, a 1M-datom store took 55 MB instead
  of 204 MB. Existing databases, memory and LMDB stores stay uncompressed, and
  a compressor named in the store config (`:none` included) wins. zstd now
  comes from the pure-Java zstd-java, on Jolt from the system libzstd and, in
  ClojureScript, from the npm package `@replikativ/zstd`, so the npm package
  now depends on it and needs Node
  20.19 or 22.12 or newer. Older Datahike versions refuse a database created
  by a newer one. See [storage backends](doc/storage-backends.md#compression).
  (0.8, [#1224])
- **`import-from-datomic!` builds indexes directly** — *Experimental.*
  `{:build-indexes? true}` now works for a Datomic source end to end: the
  ident-keyed `:schema` is derived from Datomic, and the entity ids default to
  the new `dtm/partition-mapping`. It packs every source id exactly (the k-th id
  of a partition gets the k-th id of its region), so the id space equals the
  number of distinct source ids however the partitions interleave, and holds
  about 1–2 bytes per id instead of a per-entity map. The import reads the
  source at one basis-t (`{:basis-t t}` for an earlier one), and a mapping
  passed in is checked against it, against the source's id bounds and against
  the target's ids before anything is scanned or written. A caller mapping that
  leaves a negative id unnamed is refused on that path (`:import/eid-below-e0`)
  instead of being written as is. Not resumable yet. (0.8, [#1129])
- **Datomic transaction ids follow their transaction** — a ref to a
  transaction, a tuple's ref slot naming one, and a fact written later about a
  past transaction used to land on a phantom entity on import, and the
  streaming path still verified; the bulk path aborted. They now name the
  transaction on every path. The generic index-build `:allocate` mapping also
  put such facts on a new entity. (0.8, [#1129])
- **A composite tuple's components keep their names.** A composite names its
  components by ident in `:db/tupleAttrs`, which cannot change, and derives
  its value through those names. Renaming a component, retracting its ident,
  or handing its name to another attribute left the composite silently unset,
  stale or derived from the wrong attribute; a dump then restored a ref
  component's references as source ids. Each is now refused while the
  composite exists, as is a composite naming the old name a rename left
  behind. Datomic keeps such a composite derived through a rename; Datahike's
  rule for old names is undecided, so it refuses until it is. A database that
  renamed a component before this change keeps its broken composite.
  (0.8, [#1223])
- **Overwriting a `:db/noHistory` value no longer searches history.** Since
  [#1216] every overwrite or retraction of a `:db/noHistory` attribute in a
  database that keeps history searched the history index for the old value's
  records; on a fresh connection that read history-index nodes from storage
  and made such writes up to 2.6x slower. The cleanup now happens once, when
  the flag is switched on: the attribute's current values leave the history
  index, and earlier periods of those values stay. A database
  switched on before this change is cleaned by switching the flag off and on
  again. An import does the same at the flag, so a dump from a database
  switched on and then overwritten before [#1216] now fails verification by
  the stale assertions it carries; `{:verify? false}` imports it with them
  removed. (0.8, [#1219])
- **A history export leaves out a retraction of a value its history never
  asserted.** Narrowing an attribute from cardinality many to one leaves its
  earlier values' assertions out of history, and so did switching
  `:db/noHistory` off before [#1217]; a later overwrite then records only the
  retraction. `:db.history.purge/before` can leave one too. The export wrote it, the import had nothing to retract, and
  failed verification. The export now leaves it out, so a database holding
  such retractions round-trips; the restored history lacks only those
  retractions. (0.8, [#1220])
- **A dump restores a transaction that changes the schema and writes data under
  it.** An export now writes a transaction's records in the order their net
  effect needs: data retractions, then schema, then data assertions. Before,
  records were ordered by entity id. Data on an entity older than its attribute
  was then replayed before the schema change it depended on. The import failed,
  or restored a wrong value and reported a verification failure, when one
  transaction installed an attribute and used it, or widened a cardinality and
  added a value. A unique value moved to an older entity in one transaction was
  refused. A value retracted in the transaction that turned its attribute's
  `:db/index` off also lost that retraction from the historical index. The
  import sorts unsorted history dumps into the same order, including ones
  written by earlier versions. Sorted dumps written by earlier versions keep
  their order. Under `:attribute-refs? true`, a retraction of an attribute renamed
  in the same transaction no longer imports from such a dump; export it again.
  A dump does not record the order a transaction's operations were written in,
  so a transaction that writes a value and turns `:db/index` or `:db/noHistory`
  on or off at once restores as if the setting changed first. (0.8, [#1212])
- **The index build keeps a ref to a transaction on that transaction.** With
  `:build-indexes? true`, a ref naming a transaction (such as `:db/current-tx`
  stored in a ref attribute or a ref element of a tuple) was sent through an
  `:eids` function or lookup mapping and moved onto an entity id. Under
  `:allocate`, a ref to a transaction later in the dump got an entity id of its
  own. Both now name the transaction. Still open: on the streaming import and
  under a caller's mapping, a ref to a transaction that only appears later in
  the dump gets an entity id. (0.8, [#1213])
- **An import with a lookup-only `:eids` mapping works on an attribute-refs
  target.** With `:attribute-refs? true`, the import puts the target's system
  entities in front of the caller's mapping. A mapping that implements only
  `ILookup` (not a map, not a function) was merged into them and failed with a
  `ClassCastException`. It is now consulted after them, as a function is.
  (0.8, [#1215])
- **A current-only dump restores a renamed attribute.** Under
  `:attribute-refs?`, a history dump names each datom's attribute as of its
  own transaction. A current-only dump (`{:history? false}`) holds only the
  attribute's current `:db/ident`, written in the rename's transaction, so
  the import met a name before it was installed and failed; and when a later
  attribute had taken the old name, it restored the value under that
  attribute and verified. A current-only dump now names every attribute by
  its current ident, installed in the transaction of its `:db/valueType`: the
  restore is the current database with a renamed attribute's `:db/ident`
  datom dated to its installation. A current-only dump written by an earlier
  version is resolved by the final names too, so it no longer restores a
  value under the wrong attribute; a sorted one still fails, and needs
  re-exporting. (0.8, [#1221])
- **A value written under `:db/noHistory` is in history once the flag is off.**
  The history view reads a cardinality-one attribute's values from the history
  index, where each write puts its assertion, and a `:db/noHistory` write puts
  none. When the flag was switched off, a value written while it was on was
  missing from `d/history` and from a history export, which then restored
  without it, until an overwrite, which recorded only its retraction. Switching
  the flag off now copies the attribute's current values into history, with
  their own transactions, inside that transaction: on a large attribute it is a
  large one. A database switched off before this fix is repaired by switching
  the flag on and off again. (0.8, [#1217])
- **`:db/noHistory` keeps no past value it once kept.** A cardinality-one value
  written while its attribute still kept history has its assertion in the
  history index. When the attribute was then switched to `:db/noHistory true`
  and the value was overwritten or retracted, no retraction was written and
  the assertion stayed. `d/history` showed the old value as asserted and never
  retracted, and history exports and the index-build import took it for
  current. The assertion now leaves the history index with the value, as
  `:db/noHistory` promises ("past values are not retained"). An `as-of` from
  before the change no longer shows it. An import replays what its dump
  carries, unchanged. (0.8, [#1216])
- **An unsorted current-only dump restores its transactions in order.** An
  export with `{:history? false :sort? false}` wrote the current schema first,
  so an attribute changed in a later transaction reached the import before the
  earlier transactions, and the import handed out transaction ids in the order
  it met them. The data was right; `as-of` and `since` on the restore were not.
  The unsorted export now writes each transaction's own `:db/txInstant` first,
  in transaction-id order. Dumps written by earlier versions still restore
  their transactions in dump order. (0.8, [#1214])
- **The bundled pg-datahike is 0.1.464.** It brings the transactional work since
  0.1.428: faster READ COMMITTED command views and prepared point reads,
  command snapshots with locking reads rechecked on peer commits, failed
  transactions releasing their locks, and stale repeatable-read writes
  rejected. Upserts lock their physical targets and avoid repeated key-range
  scans. Migration and ORM compatibility improved as well: identity and
  sequence options, domain defaults, partial and expression indexes, and
  foreign-key semantics. (0.8, [#1210])
- **An import's verification counts a same-transaction pair, and a failed index build publishes nothing ([#1209]).**
  A history source holding a value asserted and retracted in one transaction
  (a record source, or a dump written before #1188 netted such pairs) was
  imported in full and then failed `:import/verify-failed`, because the target
  was counted netted and the source was not. Both sides now count every
  record. A history dump whose manifest lacks `:keep-history?` (or says false) is refused
  with `:import/config-mismatch` before anything is written, instead of
  committing into a target without history and failing afterwards. The index
  build (`:build-indexes? true`) verifies the built database before publishing
  it, so a failed verification leaves the target empty (under `:on-error
  :collect`, which reports instead of throwing, it is still published). The
  build also writes its nodes through a buffer of its own, so a transaction
  committing on the same connection meanwhile keeps its nodes. A failed streaming
  import can still leave the batches it committed: delete the target and import
  again. Not covered: a dump written before #1188 cannot say how a pair ended
  and is restored as if it ended present; re-export it. (0.8, [#1209])
- **A connection does not rebuild a head another process moved on every
  deref.** Under the default shared writer ownership, each deref re-reads the
  branch head; once another process had committed, every deref rebuilt the
  database from that head again (and so started with an empty query cache)
  until this connection committed itself. The rebuilt database is now
  remembered and returned while the head stays where it is. (0.8, [#1208])
- **A lookup ref written as a list resolves on the base query engine too.**
  `(d/q '[:find ?a :in $ ?e :where [?e :age ?a]] db (list :name "Ivan"))`
  returned nothing (logging "Invalid entid") when the planner was off, while
  the planner, `entity`, `pull` and transactions accepted the list, as Datomic
  does. Because the query cache treats equal list and vector inputs as the
  same input, the empty answer was then also returned for the vector form.
  (0.8, [#1207])
- **The query result cache no longer serves one database value's answer for
  another.** It was keyed on the additive datom hash and counters, which omit
  the tx and collide, so two `db-with` snapshots, two heads of a branch, a
  restored database and its source, or a transaction function's view before
  and after a write could share results. Each value a transaction produces or
  a read from storage materializes now carries a runtime mark the cache is
  keyed on; a transaction's value in progress is not cached, nor is a query
  with an input other than plain values and persistent collections of them
  (a second database, a Datom, a Java or JS collection). A cached result is
  carried to the next transaction only when the attributes it reads are known
  and none was written. `:db/ident` always counts as read; the unique
  attributes count when the query may resolve a lookup ref (a two-element
  collection in its clauses or inputs, or a value it joins into an entity,
  value or transaction position). A pull, a purge, rules, a variable
  attribute, a database bound to a name other than `$`, or a function given a
  source (`missing?`, `get-else`, an aggregate) or binding an output drops it
  on every write. Query functions are taken to be pure.
  Under `:attribute-refs?` a write through a renamed attribute's new name
  drops results read through its old one (0.8, [#1206]).
- **`:db.history.purge/before` keeps a current datom whose value was retracted
  and asserted again.** Purging the old assertion matched the current
  index on `[e a v]` alone, so it also deleted the current reassertion. When
  that datom was a `:db.entity/attrs` requirement, `:db/ensure` stopped
  enforcing it; when it was a component link, the old link purged the live
  child entity. The cutoff purge no longer removes current datoms itself, and
  does not cascade through a component link that is current again. (0.8, [#1204])
- **`import-db` sorts an unsorted history dump before replaying it ([#1193]).**
  A history exported with `{:sort? false}` holds the schema records first and
  each attribute's values in value order. Replayed as written, a later value
  could be applied before an earlier one: a cardinality-one value set back to
  an earlier or smaller value came out missing, and an attribute widened to
  cardinality-many lost values, sometimes with `:verified? true`. Such a dump
  is now put into transaction order first, in memory when it fits one
  `:sort-buffer` window and through scratch files otherwise, in the order a
  sorted export writes. Needs #1194: index changes now reach the replay at
  their own transaction rather than up front. The manifest records whether the exporter sorted as
  `:sorted?`. A dump without the mark whose transactions are already in order
  is replayed as written. An `:xform` on a sorted streaming import sees transaction
  order. Not covered, as with a sorted dump: data in the transaction that
  installs its attribute, on an entity older than the attribute (a ref
  attribute installed and used there keeps the source id, or under
  `:attribute-refs?` the import stops); and dumps written before
  same-transaction pairs were netted at export (#1188). (0.8, [#1193])
- **A streaming restore keeps the current value index right across `:db/index` and `:db/unique` changes ([#1194]).**
  The import replay skipped the AVET step of an index change: an attribute
  indexed after its data came back with an empty AVET (range reads and lookup
  refs missed its values), and one that stopped being indexed kept stale
  entries, both with `:verified? true`. The replay now brings current AVET in
  line after each such change, and checks that values written before an
  attribute became unique are unique. A retraction the replay applies is kept
  in history even under `:db/noHistory`, since the dump decides what history
  holds. Historical AVET is not rebuilt. (0.8, [#1194])
- **An import's waits on the writer can be bounded, and an `Error` from the
  writer fails it ([#1131]).** `:writer-timeout-ms` turns a writer that never
  answers into `:writer/timeout` (under `:import/apply-failed`), for each batch
  and for the index build's publish. Before, the import waited forever. The
  write in flight may still land, so the import keeps its GC protection until
  it resolves; releasing the connection does not stop that write, so stop the
  writer that owns the database (restart this process, or the server's writer
  under kabel) before retrying. The bound does not apply to legacy single-file
  dumps. A writer that answers with nothing is a failure too, not an empty
  success. Separately, an `Error`
  the writer *did* deliver passed through the async import as a batch report
  and ended in a successful-looking report (#971); it now fails the import as
  `:import/apply-failed` on both paths.
- **An `Error` delivered to a datahike promise is raised by `<?` ([#1131]).**
  Taken from the channel side (`<?`/`<?-` on `transact!`, `load-entities` …),
  a JVM `Error` came back as a value, because superv.async rethrows only
  `Exception`s. It now arrives as an `ex-info` (`:error :async/error`) with the
  `Error` as its cause. `deref` still throws the `Error` itself.
- **A tiered store can skip the connect-time copy (JVM).**
  `:populate-on-connect? false` skips the full backend-to-frontend copy at
  connect; misses read through under `:read-policy :frontend-first`. It needs
  `:write-through` and `:frontend-first` on every tier, and does not bound the
  frontend's size. With konserve 0.9.409, a tiered store's write-through
  `multi-assoc`, `multi-dissoc` and `dissoc` are no longer undone by an older
  cache fill, which could write a superseded branch head back into the
  frontend. (0.8, [#1201])
- **konserve 0.9.408 and the storage backends.** A tiered store no longer
  caches part of a value as the whole: a cold nested read (GC reads a branch
  head's commit id that way) cached only that path, so the next read of the
  branch could load a stripped database. Also: GC sweeps read keys a page at a
  time and delete in native batches on the S3, JDBC, DynamoDB, Redis, GCS and
  Azure Blob backends (the file and tiered stores still list every key; online GC still
  deletes with `multi-dissoc`); `konserve-gcs` connects under current konserve
  again (the standalone server could not create a `:gcs` database) and retries
  transient Google errors; `konserve-sync` replicates a nested `assoc-in` as the
  operation, where subscribers stored the leaf as the key's value. (0.8, [#1203])
- **Indexing an attribute created earlier in the same transaction includes
  its earlier values.** Transaction functions, lookup refs and subsequent
  indexed reads can see values written before the index declaration.
  Adding uniqueness also checks those values for duplicates at commit.
  The fix applies to new transactions. (0.8)
- **Creating and altering ordinary attributes costs less on large schemas.**
  The transactor updates reverse-schema memberships for the changed attribute
  at each operation. Later operations in the same transaction see the update.
  Composite tuples and secondary-index declarations retain the full rebuild.
  (0.8, [#1196])
- **`:attribute-refs?` databases accept entity specs, map-form renames and long schema values** —
  `:db.entity/attrs` / `:db.entity/preds` had no system entity, so a spec could
  not be transacted (attribute `nil`) and `:db/ensure` checked nothing; they are
  now system attributes 55/56 of *new* databases, and an older database says so
  and points at export/import. A long such as `:db/maxLength 50` that equals a
  system entity id was read as that system entity ("Bad entity value
  :dh.ref/temporal"); a value is a system ref only for `:db/valueType`,
  `:db/cardinality` and `:db/unique`. The map form `{:db/id aid :db/ident :new}`
  is accepted as a rename, like the vector form; a rename may not change the
  attribute's schema in the same transaction (adding `:db/unique` along with it
  skipped validation and the index backfill), so rename first and change it in
  a second transaction. A query result cached before an ident was renamed or
  reused is no longer served to databases derived from that one afterwards. A
  record source that declares no `:system-idents` and holds data on one of the
  target's system entities (its own numbering differs) is refused (`:import/system-entity-collision`)
  instead of having that data attached to the system entity. (0.8, [#1126])
- **`:db/ensure` checks the entity, and retracting one spec value keeps the rest** —
  `:db.entity/attrs` was checked against the transaction's own datoms, so an
  existing entity updating one attribute failed for attributes it already had,
  and a retraction counted as present; it is now checked against the entity
  as the whole transaction leaves it, as in Datomic. An attribute that a spec
  requires cannot be renamed until the spec is changed.
  Retracting or purging one value of
  `:db.entity/attrs` / `:db.entity/preds` dropped the whole list from the
  schema, so a later `:db/ensure` passed with a required attribute missing.
  Both modes. (0.8, [#1126])
- **Imports of older attribute-refs databases keep their entities ([#1122]).**
  A dump from an attribute-refs database created before the system schema
  last grew numbers its user entities where the current system schema now
  runs. Importing it mapped those entities onto system entities and aborted
  with "System schema entity cannot be changed". The import now translates
  system entities from the dump's own numbering, and `:eids :preserve` refuses
  such a dump instead of colliding. A legacy single-file dump cannot record
  its numbering: one whose entities overlap the system schema now fails with
  an error that says to export the source again, and one that does not
  overlap imports as before.
- **A computed `:eids` mapping no longer keeps one entry per imported entity
  ([#1127]).** Under `:offset`, `:preserve`, a caller's `ILookup` or a caller's
  function, `import-db`/`import-source` remembered every id the mapping had
  already answered for — one entry per source entity, and a second one per
  transaction — rebuilding the O(entities) table these mappings exist to
  avoid. Only ids the importer allocates itself (those a partial mapping
  leaves unnamed) are remembered now. The import still keeps one entry per
  transaction. Regression from #970.
- **The JDBC backend connects again ([#1133]).** konserve-jdbc 0.2.101,
  as pinned, did not implement the `-store-exists?` probe konserve 0.9.385+
  makes on every connect, so creating or connecting a `:backend :jdbc` database
  failed with `AbstractMethodError: JDBCTable._store_exists_QMARK_`. Bumped to
  konserve-jdbc 0.2.102 (replikativ/konserve-jdbc#43).
- **`import-source` refuses a history source into a target without history up front ([#1134]).**
  `:source-meta {:history? true}` into a `:keep-history? false` database
  committed the replayed data and only then threw "history is only allowed on temporal
  indexed databases", and the report was lost. It is now
  refused before anything is written (`:import/config-mismatch` on
  `:keep-history?`), as `import-db` already refuses such a dump.
- **An exclusive writer gives every queued transaction its own transaction id** — with `:writer-ownership :exclusive`, a transaction that was applied while the one before it was still being committed reused that transaction's id: the writer took the transaction counter from the published connection, which only moves when a commit lands. Twenty `transact!` calls submitted without waiting came back with as few as one distinct id, so their datoms shared a transaction and `as-of`, `since` and history could not tell the versions apart. The writer now keeps its own counter and adopts the connection's only when that is higher, which is what the legacy CBOR import relies on. The default `:shared` ownership was not affected. (0.8.1946, [#1189])
- **`transact!` calls from one caller reach the local writer in call order** — each call used to hand its transaction to the writer from a separate go block, so consecutive calls could be applied in another order than they were made. A local writer now receives the transaction before `transact!` returns its promise; a caller can submit a transaction that depends on an earlier one without waiting for it. Durability and listener delivery are asynchronous as before, and a remote writer gives no such ordering. (0.8.1946, [#1189])

- **PostgreSQL mirror mode** *(Experimental)*. Run the standalone server JAR
  with `mirror mirror.edn` to follow a PostgreSQL 18 publication and serve a
  read-only replica with Datahike history. A separate worker can also select
  a named mirror from `:pg-mirrors` in the shared server configuration.
  The bundled pg-datahike 0.1.427 adds opt-in queued replay for ordinary
  row changes through `:max-in-flight-commits`. With pg-datahike 0.1.428 a
  mirrored transaction is recorded at its PostgreSQL commit time, so
  `SET datahike.as_of` selects by the publisher's clock; the initial snapshot
  is committed in batches and no longer limited to 128 MiB; and a slow
  initial catch-up reconnects where it used to pause for good. See the
  [mirror mode guide](doc/http-routes.md#follow-a-postgresql-18-primary-beta).

- **A transaction records its net effect — behaviour change.** Operations in
  one transaction still run in order, and each sees the result of the one
  before. What the transaction leaves behind is now the difference between
  the database before and after it: at most one entry per `[e a v]` in
  history and in `:tx-data`. Before, every step was recorded, so a value
  asserted and retracted in one transaction — or a cardinality-one attribute
  set twice — left the same value both asserted and retracted under one
  transaction id, and history could not say which came last. `as-of` at such
  a transaction could answer with a value missing, and a history export
  could not be restored faithfully. What changes for callers:
  - `:tx-data` in a transaction report is the net change. Intermediate
    values (the `25` in `24 → 25 → 21`) are in neither `:tx-data` nor
    history, and a transaction whose operations cancel out reports nothing
    for them.
  - A value retracted and asserted again in one transaction keeps the
    transaction that first asserted it.
  - Retracting a fact the database does not hold is no longer reported.

- **A history export writes the net effect of every transaction** — a database written before [#1185] can hold one `[e a v]` both asserted and retracted under one transaction id, and the history does not say which came last. An import read every such pair as "ended present": a cardinality-one attribute set twice in one transaction came back with the passing value as a second current value (or as the only one), and the import still reported `:verified? true`. `export-db` with `:history? true` now resolves each pair from the source database, by what the value's next record needed or, when nothing follows, whether the database currently holds the value, and writes one assertion, one retraction or nothing. The imported database then has the history a net-effect transactor would have written, so `as-of` and `since` are right on it too. A pair followed directly by another pair is taken to have left the value unchanged. Dumps written by earlier versions still carry the pairs and import as before: export again from the source database with this version. (0.8.1945, [#1188])

  Not netted, and stored as before: imports (`import-db`, `load-entities`),
  a transaction containing a write dated to another transaction
  (`[:db/add e a v tx]`), a purge, an attribute rename or a change to a
  secondary index, attributes covered by a valid-time secondary index, and
  attributes whose schema the same transaction changes. Pairs
  already in a database stay as they are. (0.8.1944, [#1185])

- **`:db.fn/call-with-tempids`** *(Experimental)* — a local transaction
  function that also receives the tempids allocated so far in the
  transaction: `[:db.fn/call-with-tempids f arg ...]` calls
  `(f tx-db tempids arg ...)` and applies the transaction data it returns.
  The map holds only the bindings made by operations before it, and the
  function can run more than once when a tempid is resolved by upsert, so
  it has to read the map on each call. Like `:db.fn/call` it takes a
  function value and therefore runs only where the transaction is
  executed. (0.8.1943, [#1180])

- **Overwriting a `false` value lost its retraction in history.** For a
  cardinality-one attribute, replacing `false` with another value wrote
  the new assertion to the temporal indexes but not the retraction of
  `false`, because the old value was tested for truthiness. History then
  showed `false` as asserted and never retracted, and a history query for
  retractions missed it. Current-state queries and `as-of` were not
  affected. (0.8.1943, [#1180])

- **A pattern whose entity or value is bound kept rows that an inclusive predicate should have removed.**
  With the query planner on (the default, JVM), `[?e :score ?s] [(<= ?s 10)]`
  with `?e` bound to a few entities — through `:in`, or by an earlier clause —
  returned those entities' scores even above 10 once the attribute was large
  enough (about 2,500 datoms per bound key) for the planner to seek per key
  instead of scanning. The same held for `>=` and `=`, for a bound value, and
  over history. `<` and `>` were checked and unaffected alone. A ground value
  was dropped the same way: `[?e :grade 3]` with `?e` bound returned entities
  of any grade. Both are now checked on every seek-driven scan.
  (0.8.NNNN, [#1182])
- **Concurrent `connect` calls for one database share one connection** — two or more connects for the same store and branch that started before any of them finished each built a connection and each published it, replacing the one before and resetting the count to 1. The replaced connections were lost with their writers running, and the first `release` removed the database from the registry while other callers still held it (datahike-server then answered HTTP 400 for their handles). The connect that publishes first now wins: every other one counts a lease on that connection, passes the same config and fencing checks as a later connect would, closes what it built (writer, store handle, secondary indices) and returns the registered connection. A connect refused because its config does not match the existing connection no longer keeps a lease on it. `release` gives back its lease and removes the last one in a single registry step: a connect can no longer take a lease on a connection that a concurrent last release is about to remove. Each connect still builds before it learns that it lost. A `:kabel` replica publishes as before. The server and test classpaths move to konserve-gcs 0.1.20, which shares storage clients and no longer closes one on release, so closing the store handle of a discarded connection cannot take a caller-supplied client from the connection that won; applications that bring their own konserve-gcs should use 0.1.20 or later. A connection with a remote writer no longer tries to rebuild a secondary index that is still building, and no longer logs that the rebuild failed: the process that runs the writer does it. ([#1175], [#1183])

- **Every stored index branch keeps its element count; older databases say so once and `datahike.index.recount/recount!` repairs them ([#1108]).**
  Until now a branch that split, or borrowed from a neighbour, while its
  children were on disk was stored without its count (persistent-sorted-set
  before 0.5.148). Nothing was lost, but the query planner sizes a pattern by
  counting an index range, and a range covering such a branch read the
  branch's children to count it, again in every fresh process. Writes now
  keep every count, and a database is marked in its metadata when it is
  created. A database without the mark logs
  `:datahike/index-counts-incomplete` on connect — once per database and
  branch in a process — naming the call that fixes it:
  `(datahike.index.recount/recount! conn)`. That rewrites the uncounted
  branches and commits without a transaction (no datom changes, `:max-tx`
  stays), then sets the mark; run it once per branch, on a
  connection with a local writer, after every process that writes to the
  database has been upgraded. It is safe while the database is in use:
  transactions wait while it runs. The recount also raises the persistent-sorted-set
  version recorded with the database, so a runtime with an older one — whose
  writes would store branches without counts again — refuses to open it.
  `datahike.index.recount/census` reports how many branches lack a count
  without writing anything. JVM and persistent-set indices only.
  (0.8.NNNN, [#1181])

- **`connect` no longer counts index roots, and neither does the query planner ([#1108]).**
  Since 0.8.1927 a connection with a local writer computed the element count
  of every index whose root had none. Counting reads every child of every
  branch that has no count either, one request per node on a remote store,
  and it ran on every connect until a transaction stored the result. A
  connect now reads nothing for this, and where the planner only wants a size
  to plan with it uses the count if the index has one and a fixed scale
  otherwise, so the first query does not pay the walk either. Such a
  database plans from heuristics until `datahike.index.recount/recount!` has
  run; `(count db)` still returns the true number.
  (0.8.NNNN, [#1181])

- **`with-db` in the babashka pod failed under babashka 1.13.230 ([#1179]).**
  `(d/with-db [db (d/db conn)] …)` raised `Unable to resolve symbol:
  release-db` unless the caller had referred the pod's functions. The macro
  now names `datahike.pod/release-db` and itself in full, so it works from
  any namespace on old and new babashka.
  (0.8.NNNN, [#1179])

- **Transaction and `added` slots on patterns that share an entity ([#1172]).**
  Several patterns on one entity are answered by one scan and a seek per
  further pattern, and the seek dropped what a pattern said beyond attribute
  and value. A literal transaction on such a pattern was ignored
  (`[?e :k "a"] [?e :t _ 536870914]`, also under `not`); an `added` variable
  shared by two patterns was not unified on a history database; two patterns
  with a variable attribute on one entity (`[?e ?a 1] [?e ?b 4]`), or one under
  `not`, raised a NullPointerException; and the index-ordered and
  secondary-index aggregates read neither slot. A `not` with a local variable
  on a history database raised too when the entity came from a collection
  input. Separately, on an `as-of` or `since` database `[?e :a v _ true]`
  returned a value the view no longer holds when the planner was not used.
  (0.8.NNNN, [#1172])

- **A fixed `added` slot on a history database ignored the rest of its pattern ([#1171]).**
  In 0.8.1931 only, `[?e :x/i 1] [?e :x/s 4 _ false]` on `(d/history db)`
  returned every entity that had ever held `:x/s`, whatever the value and
  whether it was asserted or retracted. It again returns the entities whose
  `:x/s 4` was retracted. Current databases were not affected.
  (0.8.NNNN, [#1171])

- **`_` after an indexed lookup matched nothing ([#1168], [#1170]).** Since
  0.8.1930, `[?s :stmt/item ?si] [?s :stmt/status _]` with `?si` from `:in`
  (or written into the query) returned no rows when `:stmt/item` is indexed and
  `:stmt/status` is cardinality one: the point-lookup fast path compared the
  stored value with the symbol `_`. The same held for `_x` and for a pattern
  without a value slot, `[?s :stmt/status]`. All three now only require the
  attribute to be present, as they do everywhere else in the engine.
- **Wrong answers around an indexed lookup ([#1170]).** Found reviewing the
  fix above; each is the planner answering differently from the data. An
  entity passed through `:in` was ignored by the point lookup:
  `:in $ ?e ?i … [?e :i ?i] [?e :s ?v]` returned whichever entities had that
  `?i` (since 0.8.1930). A symbol passed as an input *value* was read as a
  blank or a variable. A pattern fixing the `added` slot
  (`[?e :a ?v _ false]`) matched as if the slot were absent when it was merged
  with another pattern on the same entity, and in the reference engine's point
  lookup. `[:find ?e :where [?e :tags _]]` on a cardinality-many attribute
  returned an entity once per value, which under `:limit` displaced other
  entities.
- **A scalar `:in` value stays a binding; one plan serves every value ([#1167]).**
  A scalar input such as `?name` in `:in $ ?name` was written into the `:where`
  clauses before planning, so the plan cache was keyed by the value and every
  new value planned again. It now stays a variable bound per call. Measured on
  300,000 entities with a different value on every call, three runs: a lookup
  by three scalars 0.44–0.65 ms → 0.18–0.19 ms, the same lookup beside a
  collection input 0.72–0.98 ms → 0.26–0.43 ms. A range predicate against an
  input and a repeated value are unchanged. Inputs that shape the plan
  are still written in: a function, and a variable in attribute position.
  `datahike.query/*fold-scalar-ins*` bound to `true` restored the old path for
  comparison until it was removed in [#1238]. Supersedes [#1161]; addresses
  [#1107].
- **Breaking: a scalar input used inside `or-join` / `not-join` must be declared
  ([#1167]).** `(or-join [?e] [?e :name ?x] …)` with `?x` from `:in` used to
  see the input, because its value had been written into the clause. By the
  rule those forms state — only the declared variables unify with the rest of
  the query — `?x` is a fresh variable there, which is how Datomic evaluates
  it. Such a query is now refused with a message naming the fix:
  `(or-join [?e ?x] …)`. Plain `or` / `not`, rule bodies, collection inputs and
  pattern-bound variables are unaffected. Related: [#938].
- **Queries that answered wrongly with value-free inputs ([#1167]).** Found
  while making it the default; until now it was an opt-in mode, the one the
  PostgreSQL wire server runs in. A predicate against an input combined with a
  `not-join` returned nothing. An input in attribute position matched every
  attribute. A predicate between components that named an input raised
  "Post-filter references unknown var". On the base engine, an `or-join`
  whose branches use different declared variables raised "Can't sum relations
  with different attrs" and now answers as the planner and Datomic do. A
  scalar lookup ref in entity position that resolves to nothing raises on
  every path, as it did when folded.

- **clj-kondo resolves the `datahike.api` functions ([#1160]).** The exported
  clj-kondo config now has a hook for the macro that defines the API, so
  `d/q` and the other API functions no longer show as unresolved vars in
  clj-kondo and clojure-lsp. Calls are checked against the arities of the
  implementation.
- **A collection binding is built in one pass ([#1156]).** A collection binding
  such as `[?x ...]` or `[[?a ?b] ...]` built one relation for each value, and
  folded them together. A function clause did the same for each input tuple.
  A collection of scalars, or of flat tuples of scalars, now becomes one
  relation, and a function clause keeps one accumulator for the whole call.
  Results and errors do not change. A query that binds 10000 tuples runs about
  3 to 4 times faster, on the JVM and on node. Fixes [#1155].
- **Relation tuples are read without reflection ([#1154]).** A tuple is an
  `Object[]`, and `get` on an array goes through `java.lang.reflect.Array` on
  the JVM. In a profile of a 10,000-row fn-clause query that was about 23 % of
  the samples. `join-tuples`, `getter-fn`, `sum-rel` and `-call-fn` now use
  `aget` on arrays, on both engines: the planner and the base engine now share
  one copy of each, in `datahike.query.relation`. `rel-prod-by-attrs` removes
  relations by identity, not by hashing them. A fn-clause query over 10,000
  rows is about 12 % faster. Fixes [#1153].
- **`merge` and `into` on a database work on Clojure 1.13 ([#1159]).**
  A `DB` claimed to be an editable collection, but `transient` returned a
  `DB` rather than a transient map. Clojure 1.13's `merge` transients any
  editable collection, so `(merge db {...})` raised a `ClassCastException`.
  `into` on a database failed on every Clojure version. malli goes to 0.20.3,
  whose Swagger generation no longer `merge`s a map entry, so the HTTP
  server's `/swagger.json` also answers on 1.13. Fixes [#1157].
- **A variable passed twice to a rule call makes the two arguments equal
  ([#1151]).** `(selfie ?e ?e)` with the rule `[(selfie ?a ?b) [?a :friend ?b]]`
  should match only the entities that are their own friend. It matched every
  entity that had a friend. The planner got this wrong in every query shape
  tested, and the base engine got it wrong whenever `?e` was unbound at the
  call. The fix covers recursive rules, nested calls, constant arguments, and
  calls inside `not`, `not-join` and `or`. The planner also no longer raises
  "Cannot resolve any more clauses" in two shapes: a negation whose body follows a rule call with a function clause
  over that call's output, and a function clause over the output of a
  recursive rule when nothing is bound before the call, where the error used
  to depend on the variable names. Fixes [#1150].
- **JSON clients keep the lists in a query, and a call spelled as a vector
  fails with a clear error ([#1149]).** JSON has no list type, so the JVM
  client sent the call `(count ?v)` as the vector `[count ?v]`. The planner
  read a one-argument call as an inline lookup ref ("Invalid entid") and an
  `or` of predicates as data patterns, which answered wrongly without an
  error. Datahike's tagged JSON now writes lists as `["!list", [...]]`. Lazy
  seqs, which most results are, stay plain arrays. A call, rule call or
  `not`/`or`/`and` clause written as a vector now raises an `ex-info` of
  `:type :datahike.query/vector-call` that names the clause, wherever it
  stands and whichever spelling ran first in the process; send such a query
  as EDN or in a format that keeps lists. Upgrade the server before JSON
  clients: an older server reads the tag as the vector `["!list" [...]]` and
  raises, for example "Lookup ref attribute should be marked as :db/unique:
  ["!list" [count ?v]]". CBOR keeps lists since the boring 0.1.31 bump
  ([#1152]). Fixes [#1145].
- **A proximum `knn` filtered after retractions finds every survivor
  ([#1152]).** Proximum built the filter for a top-k search with room for only
  as many vectors as were LIVE, but vector ids are never reused, so after
  deletes a surviving entity's id could fall outside it and never match: with
  100 vectors and the 60 oldest retracted, a `knn` restricted to the newest
  three returned nothing. Fixed in proximum 0.1.39.
- **Seqs survive CBOR as seqs ([#1152]).** With boring 0.1.31, a list, lazy
  seq or cons is written as the tag-27 `clojure/seq` marker on the HTTP CBOR
  wire, on the kabel wire and in export dumps, and reads back as a seq rather
  than a vector. A query's call forms such as `(count ?v)` now reach the server
  as lists, `d/datoms` over `:format :cbor` returns a seq as transit and edn
  already did, and a list or lazy seq stored under `:schema-flexibility :read`
  is a seq again after export and import. Dumps of databases that hold no seq
  values are byte-identical to before. **Upgrade every CBOR peer together, the
  server and any peer that reads dumps first.** A reader on an older boring
  does not know the marker: the HTTP CBOR client and server reject it with an
  error, while a kabel peer or an import decodes it SILENTLY as a
  `#clojure/seq [...]` tagged literal, which is not `=` to the seq. Transit,
  edn and json are unaffected.
- **A proximum `knn` after clauses that match nothing returns no rows
  ([#1148]).** When the clauses before `knn` bound no entity, the empty entity
  filter reached Proximum as `nil`. A top-k search threw "search-filtered
  requires a predicate fn, Set, or ArrayBitSet", for both the `[?e ...]` and
  `[[?e ?d]]` binding forms and in a database with no entities. A candidate
  scan read `nil` as no filter and returned unfiltered candidates. Both now
  return an empty result without calling Proximum. Fixes [#1144].
- **The JVM HTTP client no longer sends a body with a GET ([#1141]).**
  A read went out as a GET with its arguments in the body. Google's front end
  (Cloud Run, load balancers) answers that with a 400 or closes the stream, and
  a proxy or cache may drop the body, so no read could reach a server behind
  one. Arguments that fit `url-args-limit` (2048 bytes) now go in the URL's
  `args` parameter, as the ClojureScript client already sends them, and larger
  ones go by POST. The server accepts both and is unchanged. A server older
  than 0.8.1873 does not read `args`, so upgrade the server before the client.
- **The HTTP client accepts `:headers-fn` in `:remote-peer` and `:writer` ([#1139]).**
  A function of no arguments that returns extra request headers, run on every
  request. It lets a client reach a server behind a gateway that wants its own
  credential, for example an identity token for Cloud Run IAM sent in
  `X-Serverless-Authorization`, while `authorization` still carries the
  server's `:token`. The function is never sent to the server.
- **A remote query on the head commit reuses the connection's database
  ([#1147]).** The server rebuilt a database argument from the store on every
  request, restoring every secondary index, even when it named the commit the
  connection already holds; with five `:proximum` indexes a trivial query took
  seconds. The head commit now resolves to the connection's database; any
  other commit is read from the store as before. Fixes [#1146].
- **A scalar string result reaches the HTTP client intact ([#1143]).** A
  `:find ?x .` query whose result is a string went out as raw text rather than
  in the negotiated format, because ring treats a `String` as an already
  encoded body. The client could not parse it: transit and json failed with a
  `JsonParseException`, cbor with a truncated-input error, and edn read the
  bare text. Fixes [#1142].
- **Offline GC keeps what a buffered index needs ([#1123]).** With
  `:diff-buf-size`, `gc-storage!` marked the index nodes the connection held
  in memory, not the ones the stored head names. A buffered slot is rebuilt
  on a cold read from the node it was stored against, which the in-memory
  walk never visits, so GC could delete it and a reopened database failed
  with "Node not found". The mark now follows the stored nodes. Fixes [#1112].
- **Schema-on-read stores retract vector values of any length ([#1105]).**
  An attribute without a declared `:db/valueType` can hold a vector of any
  length. `:db/retract`, `:db.fn/retractAttribute` and
  `:db.fn/retractEntity` failed with "Bad format for value in pattern"
  unless the vector had exactly two elements, because the pattern check
  read every other vector as a malformed lookup ref.
- **Import moves a tuple's ref elements with their entities** — a ref inside a tuple (`:db/tupleTypes [:db.type/ref …]`, or a composite `:db/tupleAttrs` with a ref component) was imported verbatim, so a restore that renumbered entities (`:eids :allocate` into a populated target, `:offset`, a mapping) left the tuple naming whatever entity held the source's number, and a lookup by the composite found nothing. Both import paths (streaming and `:build-indexes?`) now allocate and remap them like any ref value. (0.8, [#1125])
- **`verify-against` passes on `:attribute-refs?` restores** — tier 3 compared the raw system-entity ids a dump stores for `:db/valueType`, `:db/cardinality` and `:db/unique` with what `pull` returns, so every schema entity was a `:field-mismatch` and no attribute-refs import could verify. Those values are now compared by ident, through the dump's own `:system-idents`. Tiers 2 and 3 also leave a tuple's ref elements out of the value comparison (the ids a restore may move) and count them structurally instead, as for plain refs. Tier 3 now nets assertions against retractions when it picks unique values to sample, so a replaced value is no longer reported as `:missing-in-live` (byte-array values are still compared by identity there and can be), and `:sampled` is the number of entities actually compared — it used to count picks it then skipped, and could pass having compared nothing. (0.8, [#1125])
- **Existing Kabel replicas can resubscribe (experimental).** After an
  authenticated transport reconnect, `datahike.kabel.connector/resubscribe!`
  catches up the existing connection without discarding its store, listeners
  or optimistic overlay. Readiness requires a fresh branch head and complete
  index synchronization; stale or released callbacks cannot revive the replica.
  Retirement releases leased reconstruction registrations after subscription
  drain, preserving live sibling registrations; `await-release!` joins native
  cleanup after `release`. Failed native
  initialization exposes explicit cleanup confirmation/recovery rather than
  suppressing drain failures.
  See [reconnect lifecycle and limits](doc/kabel-reconnect.md). (0.8.1907, [#1118])
- **Scalar constants constrain function outputs.** A clause such as
  `[(subs ?id 6 7) "4"]` now keeps rows whose function result equals the
  constant. This also works inside rules, disjunctions and negation.
- **Query functions include eager `if` and safe math.** `if` selects between
  already evaluated values; the JVM safe resolver includes deterministic
  qualified `clojure.math` functions. Nested expressions remain rejected and
  function exceptions still fail the query. Ordering index errors now say
  explicitly that indices are 0-based.
- **Blank rule arguments work with the query planner (#1024).** Each `_` is
  an independent existential variable, including in nested and recursive rule
  calls. The planner previously emitted an unresolvable `(identity _)` clause.

- **`:timeout` stops a running query.** A deadline was checked only once
  the query had already finished, so a large join ran to completion and
  *then* reported a timeout — a 3000x3000 cross join with `:timeout 2000`
  took 45 seconds and returned nine million rows. It is now checked
  inside the product loops, in `pull`, in aggregation, in return-map
  conversion and during the sort, so a query stops at roughly its
  deadline and releases its memory. `:timeout` also works beside
  `:query` and `:args`, the same way `:limit` and `:offset` do — that
  spelling previously set no deadline at all and said nothing — and when
  given in both places the tighter one wins.

- **A caller's `:cancel` cell works on its own.** Setting it did nothing
  unless a `:timeout` happened to be set too. Cancelling now stops a
  running join rather than being noticed after it finishes.

- **A timed-out query no longer poisons the result cache.** `:timeout`
  is not part of the cache key, and the result was cached before the
  deadline was noticed — so the next caller was served, instantly, the
  full result of a query that had been reported as timed out.

- **`sum` over floats is order-independent.** Summing doubles naively
  loses terms that are small beside the running total, and *which* terms
  are lost depended on the order the query planner produced — so the
  last digits of an answer varied with the plan. `sum` now uses
  compensated summation for floats; integers, ratios and BigDecimals are
  unchanged, being exact already. `avg`, `variance` and `median` follow.

- **Retracted attributes no longer accumulate in the schema.** Retracting an
  attribute entity left an empty `eid -> {}` entry in the schema map, one per
  retraction and never removed, so workloads that create and drop attributes
  grew the schema without bound and slowed every schema scan (pg-datahike's
  DROP/CREATE TABLE cycles degraded ~2x over 200 cycles).

- **Purge with attribute references.** In databases using `:attribute-refs? true`,
  value and attribute purges accept keyword attribute names as well as numeric
  IDs. Entity purge also removes current and historical incoming references;
  these operations previously could leave matching data behind.

- **Background attribute indexing (experimental, JVM).** Build AVET indexes and
  add uniqueness constraints while reads and writes continue under the old
  schema. Activation publishes the schema and completed roots atomically.
  Disk-backed sorting and change capture use configurable limits. Requires a
  local shared, explicitly fenced writer with non-crypto persistent-set indexes.
  Every garbage collector sharing the store must support AVET build markers;
  disable legacy collectors before enabling background builds.
  See [background attribute indexing](doc/avet-backfill.md) for the API, limits,
  and recovery behavior.

- **Purging retained attribute-index history.** Purges remove matching AVET
  history even when indexing has since been disabled on the attribute. Enabling
  the index again no longer exposes those purged historical entries.
- **Disk-backed secondary backfill journals.** JVM local-exclusive writers
  capture concurrent changes in bounded-frame scratch files instead of retaining
  decoded changes across database snapshots. Configure `:backfill-journal` on
  the writer to set a scratch directory, frame limit and per-index disk quota.
  Exceeding a limit rejects the transaction without publishing it. Installation
  still replays the full journal; this does not bound adapter memory or enable
  background AVET construction.
  
- **Named transaction predicates and transaction-scoped index backfill.**
  Independent consumers can register store predicates without replacing each
  other; `ensure-tx-pred!` atomically installs an empty named slot or rejects a
  conflicting owner. Transaction maps accept
  `:tx-options {:allow-index-backfill? true}` without changing persistent
  configuration. Adding uniqueness to an already indexed attribute also
  checks existing values for duplicates. Validation scans current AVET in value
  order instead of retaining a set of all distinct values. Backfill remains
  synchronous within the transaction; the index build as a whole is not a
  bounded-heap or background migration.

- **JVM thin-client change stream.** *Experimental.* `datahike.http.client`
  now provides `listen` and `unlisten` for Clojure remote connections, with
  the same SSE reports, automatic reconnect and resume, terminal deletion and
  authentication-error behavior as the ClojureScript thin client.
- **Persistent and in-memory caching for immutable snapshot reads.** The HTTP
  server marks referentially transparent URL reads against database values as
  `immutable`, and the TypeScript thin client deduplicates and retains up to
  128 such results per client instance with configurable LRU eviction.
- **Bounded query execution.** Queries accept `:timeout` in milliseconds and
  fail with `:datahike/query-timeout` when the engine reaches the deadline,
  including planner, relational, rule and nested-query execution. The dynamic
  `datahike.query/*query-timeout-ms*` supplies an ambient cap which a query may
  shorten but not extend. HTTP and Kabel requests use the server's
  `:query-timeout-ms` (30000 by default; `false` or `nil` disables it), and HTTP
  reports a clean 503 response rather than an internal-error stack trace.
- **Kabel creates obey `:create-database`.** The listener now applies the same
  backend allow-list or server-pinned store root as HTTP creation. The policy
  wins over the listener's own store configuration, preserves the client id,
  and returns `:datahike.http/store-refused` when it rejects a create.

- **The npm thin client is now TypeScript.** The `datahike/remote` entry uses
  a hand-written `fetch` transport and tagged-JSON codec instead of carrying
  the ClojureScript runtime and boring. Its generated API still follows the
  specification, including the existing opaque handles and change-stream
  semantics, while the ESM bundle drops from about 69 KiB to about 4 KiB
  gzipped. ClojureScript consumers continue to use `datahike.http.client`
  from the Clojure artifact unchanged.
- **Thin-client change stream.** *Experimental.* Authenticated thin clients
  can follow `GET /listen` as a server-sent-event stream. It sends an initial
  resync when needed, compact transaction reports for subsequent commits,
  coalesces slow consumers at the current head, and closes with a deletion
  event. The standalone server shares one connection registry and report bus
  between HTTP and Kabel: writes in either transport reach SSE, HTTP writes
  reach the Kabel transaction-report topic, and every report is published
  there exactly once. Database and branch deletion terminate affected streams.
  Jetty uses virtual threads for blocking streams on JDK 21+, with
  `:max-threads` available for older runtimes.
- **Thin client for npm: `datahike/remote`.** *Experimental.* The Datahike
  API against a server with no engine in the bundle, about 76 KiB gzipped:
  `datahike.http.client` is now `cljc`, speaking CBOR over `fetch` on
  ClojureScript with a promise-channel per call, and `datahike.js.remote`
  is its JavaScript boundary, generated from the specification like the
  main entry. Connections, databases and entities are opaque handles. See
  `doc/thin-client.md`. Its ClojureScript and JavaScript APIs now provide
  `listen` and `unlisten`, with automatic reconnect and resume from the last
  commit.
- **Reads by URL, and every read route answers POST.** A GET may carry its
  arguments base64url-encoded in the `args` query parameter (format in `f`),
  which is how a browser client gets a cacheable read; the read routes also
  accept POST for arguments too large for a URL. The generic handler read the
  request method from a key Ring never sets, so the configured `Cache-Control`
  header was never sent; it is now. A scalar result on a body-less GET is
  encoded in the negotiated response format.
- `datahike.remote` and `datahike.remote.cbor` compile on ClojureScript;
  the Datom CBOR handler lives in `datahike.cbor.elements`.
- **Smaller browser bundle: malli stays on the JVM.** `datahike.api`
  registered malli schemas for every API function at load so that a JVM user
  running malli's instrumenter gets Datahike's API checked; on ClojureScript
  that only pulled malli, cljs.spec and the specification data into every
  bundle. The registration is JVM-only now. Browser bundle 461 -> 420 KiB
  gzipped; JVM behaviour unchanged.
- **kabel 0.3.134; the listener's gates decide on a thread.** Kabel asks the
  `:authorize` gate from inside a go block, and Datahike's gate runs a
  synchronous permission query, which held one of the dispatch pool's few
  threads per decision. Kabel 0.3.134 lets a gate answer with a channel, so
  `authorize-remote` and `authorize-sync` now decide on `async/thread`.
- **kabel 0.3.133.** Two concurrent releases of a store subscription (a
  connection's shutdown and its owner's) could send two unsubscribe
  requests; the second drain then removed a subscription made meanwhile and
  its handshake failed, which surfaced as the fork-branch Kabel test timing
  out in CI. Fixed in kabel; nothing changes in Datahike's own code.
- **`:create-database` policy for the server.** `create-database` took the
  client's `:store` as given, so a client with `:create` could point the
  server at any backend it has loaded, a JDBC URL, an S3 bucket or a file
  path anywhere the process may write. The optional server option
  `{:create-database {:backends #{…}}}` allows only those backends, and
  `{:create-database {:store {:backend :file :path root}}}` makes the server
  choose the store below its own root with the client's id, as the Kabel
  listener does. Without the option behaviour is unchanged and the server
  logs at start that creation is unrestricted.
- **Query functions are allow-listed on the server.** A `:where` function or
  predicate, an aggregate, a `:db.attr/preds` or `:db.entity/preds` symbol
  resolved through `clojure.core/resolve` and reflection, so any client of the
  HTTP API or the Kabel listener could run `load-string` in the server
  process. The standalone server, `routes/handler` and the Kabel listener
  now bind `datahike.query.resolve/*symbol-resolver*` to the safe resolver
  around every client request: a curated pure subset of `clojure.core`, all
  of `clojure.string`, the read-only Datahike functions (`datahike.api/q`
  for a subquery, `pull`, `datoms`, …) and whatever the process registered
  with `datahike.query.resolve/register-fn!` or `register-ns!`. The local
  writer carries the caller's dynamic bindings onto the writer thread, so
  attribute and entity predicates are covered too. `:query-functions
  :permissive` restores the old behaviour for a server that trusts every
  client. **Breaking for server deployments** whose client queries call
  other functions or Java methods: register them. Embedded use is
  unchanged, except that a qualified symbol now loads its namespace on
  demand (`requiring-resolve`) and functions can be registered by symbol on
  ClojureScript too.
- **Server alias carries the Kabel sources.** `clojure -M:http-server`
  failed to start since the listener landed because `src-kabel` was only on
  the test and jar paths.
- **Kabel listener and browser client.** The standalone server takes an
  optional `:kabel` listener (JWT-authenticated WebSocket next to the HTTP
  routes) and the npm package an opt-in `datahike/kabel` entry for a tiered
  memory + IndexedDB replica with the `:kabel` writer. Remote calls and store
  subscriptions are authorized by the server's `:authorize` policy, the same
  eacl relationships as the HTTP routes. The client reads its token from a
  function at every connection and refreshes it before expiry
  (`refreshKabelToken`), reconnects with backoff (`maintainKabelPeer`), and
  can call and serve remote functions (`invokeRemote`, `registerRemoteFn`).
  The remote-invocation runtime is `kabel.remote` (kabel 0.3.129);
  distributed-scope is no longer a dependency, which removes the ClojureScript
  compiler from the server JAR. The connector fails fast when a store
  subscription is refused instead of waiting forever, and a write waits for
  its own sync for at most two minutes. The listener reopens the databases an
  earlier run created, so they survive a restart, and gates the string
  spelling of its remote functions and the transaction-report topics as what
  they are.

- **The standalone server drains work on shutdown.** SIGTERM stops new accepts,
  waits up to 30 seconds for in-flight HTTP operations, then releases database
  connections, permissions state, and metrics ownership exactly once. The
  grace period is configurable with `:shutdown-timeout-ms`,
  `DATAHIKE_SHUTDOWN_TIMEOUT_MS`, or `--shutdown-timeout-ms`.
- **The standalone server refuses accidental public exposure.** An
  unauthenticated server may bind only to a host whose resolved addresses are
  all loopback. Wildcard, missing, and non-loopback hosts require a nonblank
  `:token` or a custom `:validator`; `:dev-mode true` and `:auth :upstream` do
  not count because they do not authenticate requests in the standalone
  process.
- **The standalone HTTP server owns production logging.** Its artifact now
  configures Datahike and third-party SLF4J logs at one runtime level and sends
  them to stdout. `:log-format :json`, `DATAHIKE_LOG_FORMAT=json`, or
  `--log-format json` emits one structured JSON object per line; text remains
  the default. Operators can explicitly take over appenders and destinations
  with `-Dlogback.configurationFile=...`; the server never creates log files by
  default.
- **Runtime defaults no longer collect the entire process environment.**
  Datahike replaced Environ with a small reader for the database defaults it
  actually supports. Environment variables and JVM properties keep their
  existing names and precedence, while unrelated settings (including secrets
  and the colliding `JAVA_HOME` / `java.home` pair) are ignored rather than
  merged or printed in an overwrite warning.
- **`metrics` is cheap on a large database.** Per-attribute counts (and the
  AVET and history counts derived from them) come from the indices' subtree
  counts — one O(log n) `count-slice` per attribute — instead of a walk over
  every datom. `:per-entity-counts`, which is inherently a full walk with one
  map entry per entity, is no longer returned by default; ask for it with
  `(metrics db {:per-entity-counts? true})`. **Status change:** the key is
  optional in `SMetrics` now.
- **The HTTP API is embeddable.** *Experimental.* `datahike.http.routes/handler`
  returns the server's routes as a Ring handler for mounting inside a host
  application, under a prefix, sharing the host's connection registry
  (`:connections`), with the token checked and the body capped *before*
  anything is decoded. `datahike.http.server` is now a thin shell around it.
  See [doc/http-routes.md](doc/http-routes.md).
  **Breaking for embedders of the server namespace:** `datahike.http.server/app`
  now takes `(app config connections)`; `start-server`/`stop-server`/`-main`
  are unchanged, and `stop-server` now releases the databases the server
  opened. The `:datahike-server` writer no longer sends its token in request
  bodies, fails writer operations the server does not implement by name
  instead of with a 404, and returns database handles that can make remote
  calls.
  **The HTTP client now defaults to CBOR** (`:format :cbor` in the remote
  peer); pass `:format :transit`, `:edn` or `:json` to keep the old wire
  format.
- **The HTTP API authenticates through validators and authorizes per call.**
  *Experimental.* Besides `:token`, the server config takes `:validator`
  (`(fn [request] → principal | nil)`, kabel's shape — JWT/JWKS via
  `kabel.auth.jwt`) and `:auth :upstream`; every request carries its
  principal, and `:authorize` (`(fn [{:keys [op principal db payload]}])`) is
  asked for each database a call reaches. With `:system-db` the server keeps
  an eacl permission graph (users, server admins, database
  owners/writers/readers) and a redacted database catalog in a Datahike
  database of its own. It manages permissions through `/permissions/*` and
  lists authorized catalog entries at `GET /databases`. Token auth no longer
  uses buddy; the header is
  `authorization: token <token>` as before.
- **The standalone server can expose its system catalog through pg-datahike.**
  *Experimental.* Add `:pg-listener` to start a PostgreSQL wire listener whose
  database names and live connections follow the same create/delete lifecycle
  as the HTTP API. The initial beta is loopback-only while pg-datahike wire
  authentication lands and PostgreSQL identities have defined EACL semantics.
  Credential-redacted catalog entries can be restored with deployment-side
  `:database-overrides`.
- **The standalone server has a lightweight operator landing page.**
  `/` and `/admin` show readiness, build identity, useful endpoints, and the
  catalog entries visible to the supplied token; Swagger UI moves to
  `/swagger`. The public static shell stores the token only in tab-scoped
  session storage; all data still comes through the normally authenticated
  `/version` and `/databases` APIs.

- **Index warming is unified across the stack, and real on ClojureScript.**
  The breadth-first walk moved to persistent-sorted-set (>= 0.5.142), where
  every consumer shares it; `datahike.index.persistent-set.warm` is now the
  adapter (option dialect, clamp warning, and the adaptation of PSS's async
  shapes to datahike's channel convention — including the ClojureScript arm,
  which previously reported `:unsupported :cljs` and now runs).
- **`warm-db` warms secondary indices too, opt-in.** A new optional protocol
  `datahike.index.secondary/ISecondaryWarmable` (separate from
  the durable generation lifecycle, so existing implementers are untouched) is
  implemented by the stratum, proximum and scriptum adapters, each delegating
  to its library's own warm. `warm-db`'s `:secondary` option — `:none`
  (default) | `:defaults` | `{index-ident opts}` — runs them and attaches
  `:secondary {index-ident envelope}` to the report. Budgets are per index
  family in that family's own units (stratum: tree nodes; scriptum: Lucene
  segment files; proximum: tree nodes over what its eager restore already
  loaded); the shared part is the report envelope, at least
  `{:fetched :ms :budget-exhausted?}`. Off by default because a secondary's
  full warm can dwarf the primary one — turn it on where you have measured it.
- persistent-sorted-set `0.5.141` → `0.5.142`; stratum `0.3.81` → `0.3.82`,
  proximum `0.1.35` → `0.1.36`, scriptum `0.1.29` → `0.1.30` in the test
  alias (the releases carrying each library's warm).

### Breaking changes

- **Stored Proximum, Scriptum, and Stratum generations are validated before restore or GC marking.** A ready secondary must have the adapter's exact type, supported format version, storage owner, and UUID generation address; missing or mismatched fields now fail the connection instead of becoming an empty index. Native Proximum `:commit-id`/`:branch` roots and Scriptum format 1 roots are intentionally incompatible with the new immutable-generation protocol. Rebuild those from primary values under a new index ident, or use the matching older stack to export values first. An older unversioned Stratum map that already names an exact UUID `:dataset-commit-id` is safe: it is normalized in memory to format 1 with Datahike storage ownership, and the next successful commit writes the current envelope. Degraded `:drop` restoration is read-only until the adapter is restored or the secondary schema is explicitly removed; for `:db.secondary/only`, the older stack must export the canonical values because the primary stores only hashes. See [Secondary indices](doc/secondary-indices.md#stored-generation-compatibility). ([#1012])

- **The local writer now defaults to `:writer-ownership :shared`** — correctness no longer depends on knowing that a second process, container or Lambda execution environment has started writing the same branch. The default re-reads the branch head once per batch and conditionally publishes it wherever the store supports fencing; set `:writer-ownership :exclusive` only when one process owns the writer and the saved head GET matters. For sequential callers this adds one branch-head read per transaction, and `@conn` reads through to storage rather than trusting the in-memory head. Existing databases need no migration: ownership is a connect-time choice, not stored metadata. The experimental self-writer `:streaming?` option remains a deprecated alias (`false` → `:shared`, `true` → `:exclusive`); streaming itself continues to describe whether a writer delivers completed writes into its connection.
- **The `:self` writer config is now a closed key set** — `{:backend :self …}` accepts only `:backend`, `:writer-ownership`, `:transaction-queue-size`, `:commit-queue-size`, `:commit-wait-time`, `:write-fn-map`, `:max-batch`, `:head-conflict-retries`, `:head-conflict-backoff-ms` and `:require-fencing`; anything else raises `:unknown-self-writer-config-keys` at `connect` instead of being silently ignored, and ownership must be `:shared` or `:exclusive`. This is deliberate rather than tidy: a typo must not silently ignore a caller's ownership choice, especially when `:exclusive` opts into a single-process assumption whose failure is silent data loss. If you carry an extra key in `:writer` today, remove it. ([#959])
- **`d/transact` now throws a JVM `Error` instead of returning it** — a fatal failure in the writer (an `AssertionError`, an `OutOfMemoryError`) used to reach the caller wrapped in an `ExecutionException`, so `(catch Exception e …)` caught it but `(ex-data e)` was empty for *every* error the writer raised. Unwrapping the wrapper fixes the `ex-data`, and it means an `Error` now arrives as itself: catchable as `Throwable` or `Error`, no longer as `Exception`. That matters because the alternative was worse — for a short window on this branch an `Error` was neither thrown nor wrapped but *returned in the tx-report position*, so a commit that never became durable was reported to the caller as a success. If you catch writer failures, catch `Throwable` (or `Exception` for the ordinary ones and `Error` separately). ([#963])
- **`:head-conflict` is a new outcome of `d/transact`** — when two processes write the same branch concurrently on a store that supports fencing, the losing transaction is retried and, if the retries are exhausted, raises `{:type :datahike/head-conflict}`. Nothing was applied and nothing was partially applied; re-read and transact again. Previously such a transaction silently overwrote the other process's commit, so code that never saw an error may now see one — that error is the data loss becoming visible, not a new failure. Set `:head-conflict-retries` on the writer to tune it. ([#963])
- **A secondary index that exists in storage and cannot be restored now fails the connect** — previously the failure was logged at WARN and the index dropped, which left a db indistinguishable from one whose index had never been built: the next transaction created an empty instance and the commit overwrote the stored pointer with it, losing the index for good and undetectably. Binding `datahike.writing/*on-secondary-restore-failure*` to `:drop` permits degraded reads only; writes are refused until the adapter is restored or the secondary schema is explicitly removed. ([#959], [#1012])
- **`gc-storage` applies a 15-minute sweep floor unless the connection holds an exclusive local writer** — the collector's knowledge of in-flight commits is per-process (`datahike.gc-guard`), so under `:writer-ownership :shared` (the default) or a remote writer backend a commit in flight in another process has already written its objects, nothing names them yet, and an unfloored sweep deletes them; that process's head then lands on nothing. The floor (`:min-age-ms`) was already the only cross-process protection, but it defaulted to zero. It now defaults to fifteen minutes whenever this process is not known to be the sole writer, and to zero under `:writer {:backend :self :writer-ownership :exclusive}`. Visible effect: under the default configuration, garbage younger than fifteen minutes survives until the next cycle — reclamation is delayed. The default is a bound on one awaited request, not a guarantee: a writer that does not await its transacts, a process suspended mid-commit, or a clock difference between processes larger than the floor (the `:last-write` stamps the sweep compares against are each writer's own) still exposes that commit — size an explicit `:min-age-ms` above your longest window plus your largest skew. Pass `{:min-age-ms 0}` to restore the unfloored sweep when you know this process is alone. ([#985])
- **Registering a secondary index over existing data now requires `:writer {:backend :self :writer-ownership :exclusive}`** — the asynchronous backfill keeps the writer available during the snapshot scan by journaling concurrent changes in memory and replaying them in one serialized install step. That journal cannot be shared across processes, so under the default `:shared` ownership (and under remote writers) the schema transaction that creates the index is refused with `:secondary-index-backfill-unsupported-writer` instead of committing an index that could lose writes. An index over attributes that hold no datoms yet still becomes `:ready` immediately under any writer. Alongside: a `:building` generation is never flushed, branched, or used as an audit/GC root; its scanned snapshot is protected by a durable root, and while its adapter generation remains unpublished `d/gc-storage` completes its mark but defers sweeping in every process until the ready commit lands. A reconnect after a crash mid-backfill re-anchors the scan at the current head so nothing committed by the crashed process is missed; `branch!` from a historical commit forks that commit's stored index, not the connection's newer live one. ([#980], [#1012])

### Status changes

- **Export/import (`datahike.migrate`) reworked, and marked Experimental** — type-exact across every builtin value type, full history, deterministic output, tiered integrity that fails closed, bounded memory, and the same implementation on the JVM and ClojureScript/Node. `export-db` / `import-db` and the dump format are the settled part; the record seam (`import-source` / `export-to-sink`) is the newest surface and the likeliest to move, since each adapter written against it is a fresh test of whether its shape is right, and so far there is one. **Experimental rather than Beta on purpose**: Beta is a promise about a contract, and the work that built this one also found a short export certifying itself as intact, a failed chunk read becoming an empty one, an `:xform` applied twice, and an `import-db` returning two different types depending on the format it was handed. All are fixed and guarded, and none was visible until someone looked — so it wants field use before the promise. Please try it on real data and report what breaks. `datahike.migrate.datomic` is likewise **Experimental** and deliberately held at arm's length (its own source path, no dependency datahike carries, reachable only if you supply the Datomic peer jar); it may move out into a library of its own, which nothing in datahike depending on it is meant to keep cheap.

- **Query planner promoted to the default engine** — the compiled query planner ([#795]) now runs by default; the relational (base) engine remains a permanent fallback for the query shapes the planner declines (multi-source disjoint joins, nested temporal wrappers, stats). The selector dynamic var was renamed `datahike.query/*force-legacy*` → **`*disable-planner*`** (same polarity), and the opt-*in* env `DATAHIKE_QUERY_PLANNER=true` became an opt-*out* `DATAHIKE_QUERY_PLANNER=false`. CI now runs the full suite under both engines on every build. **Beta — newly the default**, so if a query returns wrong or surprising results please [open an issue](https://github.com/replikativ/datahike/issues); you can fall back any time with `DATAHIKE_QUERY_PLANNER=false` (or `(binding [datahike.query/*disable-planner* true] …)`). ([#844])

### Features

- **Optimistic overlays redesigned and promoted to Beta** — `datahike.optimistic`
  now exposes explicit `open`/`close!` resources with O(1) snapshot reads, one
  serialized transition timeline, exact overlay membership changes, honest
  invalidation for base replacements, tagged one-shot outcomes, and separate
  writer-backed versus externally acknowledged prediction lifecycles. The old
  connection-global `register!` / `unregister!` / `transact-local!` surface and
  TxReport-shaped listener claim are removed. This is intentionally breaking:
  validation is asynchronous, listeners receive snapshot transitions, and
  accepted predictions are retained if synchronization stalls. JavaScript and
  TypeScript bindings are included. Kabel writer waiters are now correlated by
  request UUID rather than `:max-tx`, so multiple calls in one writer batch
  cannot overwrite one another. See [Optimistic overlays](doc/optimistic-overlay.md).
- **Long-running operations protect themselves from GC by default** — `export-db` pins the snapshot it reads for the export's duration; `import-db` roots its restored blobs from first write to last commit; a bulk index build (`:build-indexes? true`) maintains a durable checkpoint that gains each completed index family, so a collector in *any* process spares hours of finished work. All of it rides on durable GC roots ([#987]); root records may now name only some index families and may carry literal store keys under `:datahike.gc/keys` (spared by the sweep and reported by `reachable-store-refs`). Nothing to configure and no API involved — the `datahike.gc-roots` functions remain *Experimental* only as an API surface, for pinning **your own** long-lived snapshots (a reporting job over an old `(d/db conn)`). Declaring a root is best-effort (a store that cannot take one warns and falls back to the guard and the floor); a lease lost mid-operation fails it with `:gc/root-lost` instead of publishing what may be gone. The build checkpoint is JVM-only for now. See the new *GC safety contract* section in `doc/gc.md`. ([#990])
- **Durable GC roots (`datahike.gc-roots`)** *(Experimental)* — a process can persist a root in the store: a commit-shaped record the collector's mark walks in addition to the branch heads, so a `gc-storage` in *any* process keeps what it names. Three kinds: `:pin` (one commit, for a long reader of an old snapshot), `:checkpoint` (a synthetic record naming a build's partial trees, for a long builder), `:ref` (a commit and its ancestry under the usual `remove-before` gating). Roots carry a lease — `pin!`/`root!`, `renew!`, `release!`, `start-renewal!` — and a collector reaps an entry once it is past expiry by its own TTL; a holder whose entry is gone gets `:gc/root-lost` (also from the publish-time check `assert-live!`) and must not publish on top of it. `reachable-store-refs` includes blobs named only by a rooted commit; online GC pauses while any root exists, since a rooted record older than the head makes freed-address hints unsound. With no roots declared the registry is never written and the mark is unchanged. This is the mechanism the secondary-index backfill and bulk import will move onto; it does not yet replace their in-process guards. ([#987])
- **`:build-indexes?` takes a computed `:eids` mapping** *(Experimental)* — the bulk index-build path defaults to `:eids :preserve` precisely so it needs no id map, but a Datomic source cannot use that default (its eids exceed `emax` by four orders of magnitude), leaving `:allocate` and its one-entry-per-entity map — ~7.2 GB at 1.1e8 entities before the estimator's 1.6x margin, which is what puts a large migration out of reach of the machine running it. A caller who can COMPUTE the mapping needs none of it, and `ids/apply-mapping` already read ids with `(get eids e e)`, so an `ILookup` was always its contract; what was missing was everything around it — the option schema rejected one at the entry point, the refusal excluded every caller mapping, and `:max-eid`/`:id-map-size` read `:next-eid`/`count` off a map a computed mapping does not have. `:offset` remains the one refused policy here, because it positions a dump above a target's existing ids and this path only ever builds into an empty database. **One mapping vocabulary now, not two**: the streaming path CALLED a function while the bulk path `get`-ed it, and `(get some-fn k nf)` is `nf` — so a function that worked on one silently mapped NOTHING on the other, leaving every id unchanged with no error and a clean report; `ids/lookup-id` is the single owner both paths read through, and a map, a function or an `ILookup` works on either. Two defects surfaced while proving it, both fixed: a **partial** mapping memoised its allocations nowhere, so every datom of an unnamed entity got a separate fresh eid (measured on the previous release — a two-attribute schema at eids `(1 4)` with one attribute's three datoms scattered across them, so it never became a ref and its ref value stayed as the untranslated source id: a dangling reference, silently); and a mapping landing an entity at or above `tx0` imported *successfully* while publishing a `:max-eid` a later transact would allocate straight through, now refused as `:import/eid-above-tx0`. A caller mapping must be **total** — for an id it does not name the streaming path allocates while the bulk path passes it through, since the bulk path has no allocator — and non-injectivity stays the caller's contract, because detecting it needs the O(entities) map the feature exists to avoid. ([#970])
- **Head fencing for shared writers** — the `:self` writer now writes the branch head *conditionally* on stores that can compare-and-set, so two processes transacting the same branch at the same time no longer silently overwrite each other: the loser is rejected and its transaction re-applied against the head that moved. Branch creation, deletion and forced publication also fence the shared `:branches` GC whitelist, and database creation conditionally claims the initial `:db` head, so lifecycle operations cannot erase one another's pointers. Shared ownership already made *alternating* processes safe (#959); this covers overlap. Konserve reports how far a store's guarantee reaches as a domain — `:process` (memory), `:machine` (filestore, OS advisory lock), `:global` (S3, `If-Match`) — and fencing is used automatically where available and skipped where it is not. Because skipping is silent, a deployment that depends on fencing should demand it: `:require-fencing :global` refuses the connect on a store that cannot fence that far, rather than running unfenced. Retries are configurable with `:head-conflict-retries` (default 3), `:head-conflict-backoff-ms` (25) and `:max-batch` (64); only `transact!` and `load-entities` are retried, since re-running a branch merge against a moved head would change what the merge means. See [Concurrent processes](doc/config.md#concurrent-processes-head-fencing). ([#963], [#878])

- **Prepared execution (`datahike.query.execute/*prepared-execution*`, opt-in)** *(Experimental)* — value-free plan reuse for parameterized workloads: with the flag bound true (typically alongside `*fold-scalar-ins*` false), scalar/tuple `:in` bindings are kept out of the plan-cache key and absorbed as per-call constants at execution; single-entity-group point shapes (unique-attribute AVET seek + cardinality-one merges) compile once per plan into a point program that subsequent executions run directly — one cached plan and one compiled program serve every argument value. Default `false`: every path behaves exactly as before (verified by an inertness review and a flag-off differential test). Point paths honor `:cancel`; queries with lookup-ref bindings stay on the relation path. Ships with `datahike.test.prepared-execution-test` — a 14-shape × 4-engine differential (legacy / planner / prepared / prepared+result-cache must agree). ([#936])
- **Index-backfill migration (`:allow-index-backfill?`, opt-in)** *(Experimental)* — enabling `:db/index` (or adding `:db/unique`) on an attribute that already has datoms was rejected, because AVET was never populated for pre-existing datoms. With `:allow-index-backfill? true` in the database config, the end-of-transaction migration sweeps the attribute's datoms into AVET (and the temporal index on history databases); `:db/unique` addition first verifies existing values are distinct (index-equality semantics, so equal-content arrays are duplicates) and rejects on violation, after which uniqueness is enforced against pre-existing values and lookup refs resolve through the backfilled index. Without the flag the historical rejection is unchanged; unused attributes are accepted as before. Disabling `:db/index` remains invalid. ([#934])
- **The distributed wire is CBOR, not fressian** — `datahike.kabel.cbor-handlers` replaces `datahike.kabel.fressian-handlers`, which is **removed**; there is no dual path to configure. Datom, DB and TxReport, plus the persistent-sorted-set nodes and roots, now travel as [RFC 8949](https://www.rfc-editor.org/rfc/rfc8949) CBOR over [boring](https://github.com/replikativ/boring) on kabel frame 14. Two things follow that fressian could not give: the same codec runs in the **browser** from one implementation (fressian's ClojureScript port is a separate library with its own behaviour — it narrows doubles to float32, among other differences), and the frames are an IETF standard that a non-Clojure peer can read with its own CBOR library. **Breaking for anyone who wired the middleware by hand**: swap `datahike-fressian-middleware` for `datahike-cbor-middleware`; see [Distributed](doc/distributed.md). A live deployment that must roll peers one at a time can stage the change through `kabel.middleware.dual`, which reads both formats while still writing the old one. ([#930])

- **Verifiable export/import (`datahike.migrate`)** — `export-db`/`import-db` produce and consume a *type-exact* dump that round-trips full history, every builtin value type (fixing [#633]), schema ordering ([#262]), the tx log ([#377]) and attribute-refs databases ([#508]) without re-inserting system datoms ([#531]). The dump is a **directory**: an EDN `manifest.edn` — human-readable because you read it before you know the codec, and written LAST as the commit marker — plus numbered chunks that are [RFC 8742](https://www.rfc-editor.org/rfc/rfc8742) CBOR sequences under boring's `:archival` profile, so two exports of the same database are byte-identical. **gzip by default** (~6.5x smaller and ~33% faster than uncompressed on a real dump, with no dependency on either runtime); `{:compression :none}` opts out. A target may be a filesystem path **or a konserve store** (S3 / S3-compatible / JDBC / in-memory / IndexedDB), so a diskless container backs up straight to its configured store, and a browser — which has no directories — has a medium at all. Memory is bounded throughout: `:chunk-size` datoms per chunk, `:sort-buffer` datoms per in-memory sort run, and an external merge sort that spills sorted runs rather than holding the database; `{:sort? false}` needs **no scratch space at all** for hard read-only targets, at the cost of not ordering a same-transaction card-one replacement. Integrity is tiered — per-chunk SHA-256 and an order-independent semantic digest validated on open, counts, and an id-independent fingerprint comparing the dump against a live database (`verify`). `:db.type/store-ref` blobs are carried with the dump and verified by content hash. Integrity **fails closed**: a dump whose manifest declares no `:sha256` is refused rather than certified intact, and `:checksums :skip` is the only way past it — explicit, and warned about. `:xform` is a **transducer** over `[e a v t op]` records — `(comp (remove schema-datom?) (map rewrite-value))` — covering attribute renames, value rewrites, unit conversion, redaction and filtering as one streaming operation; one instance spans the whole import, so `(take n)` takes n from the *stream* rather than n per chunk, and net-removed records are subtracted from the expected count so a deliberate drop is not reported as corruption. `{:check-refs? true}` reports ref values naming an entity that holds no datoms. Import refuses a target it cannot accept *before* writing anything (format version, config compatibility, non-empty target) and is **not resumable**: recreate and restart. **Runs on ClojureScript/Node as well as the JVM**, from one implementation under `async+sync` — including the external merge sort. Old single-file CBOR dumps are still read on import (JVM-only). See [Migration](doc/migration.md). *Experimental* — see Status changes above for why not Beta. ([#930])
- **Build a fresh database from a dump (`import-db … {:build-indexes? true}`)** *(Experimental)* — restore by building the index trees directly from sorted input instead of replaying the dump datom by datom. This is the *fresh-database* case, not bulk ingestion in general: it refuses a non-empty target and refuses `:merge?`, because trees built from sorted input cannot apply the upsert semantics `load-entities` applies when datoms meet existing data. The dump is normalised to one file, sorted three times, and all six trees are constructed from sorted streams — the temporal comparator is a refinement of the current one, so one sorted file feeds both trees of a family — then published in **one commit**. The result is a database equal field-for-field to the one the default path produces: all six indexes, `:hash`, `:schema`, `:rschema`, `:max-eid` and the ident maps, verified against the streaming import over a generator built from the shapes that make history non-obvious (card-one overwrite, retract-then-reassert, `:db/noHistory` overwrite, fully retracted entity). One difference, by design: `:op-count` differs, which is inert for persistent-set. (`:max-tx` used to differ too — the streaming path landed one higher — but that was a bug in the streaming path, now fixed, and the two agree.) **`:eids` defaults to `:preserve` here**, unlike the streaming path — an empty target has nothing for a source id to collide with, so the dump's ids are kept, which removes the O(entities) id map (the term `estimate-import-memory` calls the dominant one), removes one of the two reads of the dump, and makes a `:history? true` restore *id-identical* to its source. Opt-in and narrow — **refused, with the reason, rather than silently downgraded** for a merge, a non-empty target, a non-persistent-set index, `:attribute-refs? true`, a dump declaring a secondary index, an `:eids` policy other than `:preserve`/`:allocate`, a manifest with no schema. Runs on **ClojureScript/Node** as well as the JVM: the two refusals that used to name a runtime (`:sync? false` and ClojureScript) described an implementation rather than anything the builder cannot reproduce, and are gone — the dump read and the tree build are awaited, while the three sorts in between read a local scratch spool with synchronous primitives on both runtimes. **No speedup figure is quoted**: the earlier one was withdrawn as unsound and has not been re-measured end to end.
- **Import from and export to anything (`import-source` / `export-to-sink`)** *(Experimental)* — the dump format was previously the only way in or out, so "datahike migrates from anywhere" was half true at best: a caller could neither hand datahike records it produced itself nor receive datahike's records without a dump on a disk or in a store between them. Both directions are now public, over one record shape — `[e a v t op]`, the same tuples the dump holds. A **source** is `{:chunks [descriptor …] :read (fn [descriptor opts] …)}`: descriptors are opaque to datahike, `:read` may park and therefore may do real IO (an HTTP fetch, a Datomic log read, a file read), and everything `import-db` accepts — `:batch-size` `:xform` `:eids` `:merge?` `:build-indexes?` `:on-error` — applies unchanged. What a dump alone provides is passed as `:source-meta` `{:history? :expected-count :max-tx}`, all three optional: a source that cannot count itself simply gets no count check rather than being refused or silently certified. `records->chunk-src` wraps an in-memory sequence for the simple case. A **sink** is `{:open :write :close}`, each awaited, and receives exactly the records `export-db` would have written, in the same order, through the same `:xform` — one function builds the stream for both paths, so they cannot drift about its order, its transducer, or which builder `:sort?` selects. Chunks handed to a sink are **transaction-aligned**: `:chunk-size` is a minimum that grows to the next change of `t`, because a sink that transacts what it is handed would otherwise commit a fragment of a transaction on its own. (`export-db`'s own chunking does not do this and does not need to — a dump chunk is a byte range whose reader reassembles the stream.) The two compose with nothing in between: out through a sink and back in through a source reproduces the database, history and refs included. Both run on **ClojureScript/Node** as well as the JVM, which is where the async contract actually bites — `default-sync?` is false there, so a `:read` returning a plain collection rather than a channel is the *default* failure, not an exotic one. Three combinations are refused rather than silently downgraded: `export-to-sink` with `{:sort? false}` (that mode walks `:eavt`, so `t` interleaves and a transaction lands in many chunks — measured, `:chunk-size 40`: sorted split nothing across 9 chunks, unsorted put two transactions in all nine), and `{:build-indexes? true}` with `{:on-error :collect}` (the index-build path neither validates records nor collects faults, so a malformed record was written into the index and reported as zero errors — measured, `[:OK 11 []]` where the streaming path gave `[:OK 10 [{:error :import/malformed-record …}]]`).
- **A restore no longer depends on `:batch-size`** — importing a dump produced datoms whose `tx` component varied with the batch size, because `transact-entities-directly` bumped `max-tx` once per `load-entities` **call** on top of the correct bump per source transaction, skipping a transaction id at every batch boundary. Measured on a six-transaction fixture: 240 of 253 datoms differed between `:batch-size 5` and a single batch. Entity ids, attributes, values and `:hash` were never affected (Datom hashing covers only `[e a v]`), but `as-of`, `since`, `tx-range` and `diff` all read `tx`, so two restores of one dump could not be compared. The per-call bump is gone: **a restore is now `max-tx`-identical to its source**, `:max-tx-drift` is 0 for a faithful restore rather than +1, and the streaming and index-build paths agree. `max-tx` also no longer points at a transaction id that no datom uses. **Behaviour change**: re-importing an existing dump yields different (more faithful) `tx` values than before, so anything that recorded transaction ids from an earlier restore will see them shift once. Relatedly, the import batcher gained a ceiling — `4 ×` `:batch-size`, overridable with `:max-pending` — because it previously flushed *only* at a transaction boundary, so a dump whose datoms all share one transaction (any database built by a single large `transact`, or by `load-entities`) never flushed and buffered entirely in memory, defeating the `:chunk-size`/`:batch-size` bound on exactly the databases large enough to need it.
- **What changed between two database values (`datahike.experimental.diff`)** *(Experimental)* — `diff` returns `{:added [...] :removed [...]}` for two db values, and `tx-range` returns `[{:t <tx> :data [datom ...]} ...]` for the transactions between them. The cost is proportional to the CHANGE, not to the database: datahike's indexes are persistent trees, so two versions share every node they have in common and a subtree present in both cannot contain a difference — measured at 6 / 6 / 10 index nodes read for a one-datom delta over databases of 2k / 20k / 100k datoms (16 / 157 / 785 nodes), against a cold store. That makes catching a replica or a migration target up practical without holding a `d/listen!` open on the production machine and buffering the backlog there. `tx-range`'s reconstruction is verified equal to the `:tx-data` the transactor itself reported, over a window containing a card-one overwrite, a card-many retraction, a `retractEntity`, and an assert-then-retract inside a single transaction. It requires `:keep-history? true` — without history a retraction leaves no record of the transaction that made it — and it refuses a view from `as-of`/`since`/`history`/`filter`, which wrap an origin db and hold no indexes of their own, rather than reporting no changes. Persistent-set indexes only. **The older version's nodes must still be in the store**: `d/gc-storage` reclaims exactly the nodes the newer database no longer references, which are the ones a diff must read, and a diff across a GC boundary raises `:diff/garbage-collected` rather than a missing-node error. Deliberately outside `datahike.api` while the return shape settles. Runs on **ClojureScript/Node** as well as the JVM.
- **A shared `:self` writer for alternating processes (`:writer {:backend :self :writer-ownership :shared}`)** — the shared writer re-reads the branch head before every batch and applies it to whatever is actually stored, secondary indices included (the head is identified by its commit-id, so an *unmoved* head costs one konserve read and rebuilds nothing). This is now the default; `:writer-ownership :exclusive` preserves the old single-process fast path. `@conn` follows the same rule. **Commit batching survives**: transactions already queued when one commits are chained onto it and share its head read, so a burst of concurrent callers costs a handful of reads rather than one each (measured: 500 concurrent transacts → 9 head reads) — the chain is bounded and never *waits* for more work, so it costs no latency. Relatedly, a secondary index that exists in storage and fails to restore now **aborts the connect** instead of being dropped: continuing produced a db indistinguishable from one whose index had never been built. The explicit `:drop` escape permits degraded reads but not writes until the adapter is restored or the secondary schema is removed. Ownership is a property of the connecting process, not of the stored database, so an existing database can switch modes without migration. *Experimental.* ([#959], [#1012])
- **cljs async foundation — the storage seam speaks async, per-read** — groundwork for browser clients querying remote backends (IndexedDB, S3). The index storage layer (`CachedStorage.restore`) now honors `{:sync? false}`: a datahike-LRU hit resolves on the calling stack (partial-cps trampolining — all-warm async computations complete *synchronously*, the property the upcoming async engine's sync mode rests on); an LRU miss tries the synchronous store read first — sync-capability is a property of **each read**, not of the store: a tiered store serves its warm memory frontend synchronously and only a frontend miss needs the async backend, so the browser deployment's synced working set stays on the trampoline — and only reads the store genuinely cannot serve synchronously fall back to the channel-adapted async path, where real IO dominates the hop. The synchronous API surfaces such a read as an actionable error (`:storage/sync-read-unavailable`) instead of konserve's internal assertion. DataScript-style synchronous use over memory / synced tiered stores is unchanged. *Experimental.* ([#886])
- **Content identity for unstructured input (`:identity :content`)** — `datahike.experimental.unstructured` can now share structurally identical nested objects instead of duplicating them. By default every nested map is its own entity; `(transact-unstructured conn data {:identity :content})` gives each nested map a recursive `hasch` content id under a `:db.unique/identity` attribute, so identical value objects collapse to one shared entity — recursively (a shared grand-child is one entity though its parents differ) and immutably (change the content and the id changes, so you can never alias-and-mutate a value object). This is content-addressing one level up from index nodes and blobs: sharing appears in the datom graph as it does in the store. Content identity gives *value* semantics and merges coincidentally-identical maps, so for *record* semantics you still declare a natural `:db.unique/identity` key, which datahike's ordinary upsert dedups under either mode. Default behaviour is unchanged. See [Unstructured input](doc/unstructured.md). *Experimental.* ([#882])
- **Blobs and out-of-line values (`:db.type/store-ref`)** — a datom value can now **name an object** — a PDF, an image, model weights — and the garbage collector will **mark** it. The rule is *the database is the root set*: an object lives iff a datom names it; retract the datom and it becomes collectable; keep history and it stays live, because an `as-of` read can still reach the datom naming it. **Where the bytes live is your choice, and the same type covers both**: put them in the database's own konserve store (`k/bassoc` under a `hasch` content hash) and `d/gc-storage` reclaims them for you, portably, on every backend — or `PUT` them straight to a raw S3 prefix from the browser with a presigned URL and a content-type, so they never transit your JVM, and use the new **`datahike.gc/reachable-store-refs`** to get the live set and sweep your own prefix. Datahike owns the hard half (what is still referenced, across branches and through retained history, honouring `remove-before`); you own the listing and deleting. Schema shapes that would defeat the mark are **rejected** rather than documented: a store-ref inside a `:db/tupleType` (the tuple's own valueType is `:db.type/tuple`, so the nested keys are invisible to the mark) and `:db/noHistory` + store-ref (retracted values are not retained, so history could name a collected object) — checked on the *resulting* schema at the datom level, so adding `:db/noHistory` to a live store-ref in a **later** transaction (a partial entity map or a raw `[:db/add …]`) is rejected too, not only the all-in-one declaration. **Not for structured data** — if you would ever filter or join on something *inside* the value, it is a document: transact it as datoms or index it. **In-store blobs also replicate causally**: the konserve-sync walker moved into datahike (`datahike.kabel.walker`) and now follows store-ref values via the new **`datahike.gc/record-store-refs`**, so a blob is shipped to a subscriber *with* the datoms that name it — ahead of the branch head — rather than leaving a live reference to an object that never arrived (the same blind spot the GC mark had). See [Blobs and out-of-line values](doc/store-refs.md). *Experimental.* ([#881])
- **diff-buf write-buffering (per-store, opt-in)** — persistent-sorted-set's diff-buf buffers a commit's content-only child diffs inside the rewritten ancestor instead of rewriting the whole root→leaf spine, cutting small-commit object writes from ~`depth+1` PUTs per index to ~1 — the biggest win on request-priced object stores. Enable at database creation with `:index-config {:diff-buf-size 256}` (default `0` = off; the on-disk format is unchanged when off). The setting is create-time-fixed and adopted from the store at connect, so reconnects don't need to re-specify it (an explicitly conflicting value raises). Composes with `:crypto-hash?`: a branch's content address folds its buffered diffs, so the merkle audit (`datahike.audit/verify-chain :deep?`) detects slot tampering like any other content; note the hash is representation-dependent — identical logical content hashes differently under different `:diff-buf-size` settings. On-disk format requires persistent-sorted-set ≥ 0.4.126 (older readers refuse slot-bearing stores via the existing version guard); **correctness requires ≥ 0.5.140**, which is what this pins. 0.4.136 made a commit's settle atomically published against a pipelining writer's structural-sharing copies (NodeState) and 0.4.137 made diff-buf projection land on a copy, but 0.5.140 is the floor: it carries a correctness pass over diff-buf and the B-tree, including a stale separator that could leave a datom present but unreachable by a fully-specified lookup (see persistent-sorted-set's `doc/advisory-stale-separator.md` — it affects 0.3.114 through 0.4.139, and repair is export + re-import). See [Reducing write amplification](doc/write-amplification.md). *Experimental.* ([#867])
- **Index-root fusion (opt-in)** — `:fuse-index-roots? true` inlines each index's root node into the db-record so `commit!` skips writing those roots as separate objects: one fewer PUT per index per commit and one fewer GET per index on cold open; a single-leaf index (tiny tenant) collapses to ~1 object write per commit. Composes with diff-buf. Restore is presence-based (fused and legacy records both reconnect; the stored flag is adopted at connect), GC and the merkle audit walk seeded inlined roots, and under `:crypto-hash?` the roots stay separate objects (content-address dedup could alias a root as another tree's child) so fusion there saves the cold-open GETs only. See [Reducing write amplification](doc/write-amplification.md). *Experimental.* ([#867])
- **Commit graph opt-out (`:commit-graph? false`)** — every commit normally persists an immutable record under its commit-id, forming the provenance chain consumed by `datahike.audit/verify-chain`, ancestry walks, `branch!`-from-commit-id, and `dh://…?commit=` references. Stores that need none of these (typical `:keep-history? false` tenants) can now opt out at creation: commits then write only the branch head — the dominant per-commit garbage object disappears (measured ~87% of garbage objects under sustained load) and, combined with `:fuse-index-roots?` and diff-buf, a buffered commit becomes a **single object write**, which also makes S3-conditional-write fencing possible. The commit-id is still computed and stamped in `:meta` (identity, sync dedup, and the writer's head-cid threading are unaffected), one-step lineage is still recorded, and time travel (`as-of`/`history`) is unaffected — history lives in the temporal indices, not the commit graph. The flag is store-fixed and adopted at connect like `:fuse-index-roots?`; combining it with `:crypto-hash? true` is rejected at creation, and `branch!` from a commit-id fails with a self-explaining error (branching from a branch works unchanged). See [Reducing write amplification](doc/write-amplification.md). *Experimental.* ([#869])
- **Background concurrent GC (`datahike.gc/start-background-gc!`)** — periodic full-reachability mark-and-sweep that runs *concurrently* with an active writer: marking is read-only, and the sweep stops at the store's **safe point** rather than at `now`, so the objects of a commit that is mid-flush — written, but not yet named by any head — are spared. This requires the writers and the collector to be **in the same process** (see [#879]). Unlike the freed-address online GC it supports **multiple branches**, needs no mutation-time tracking (it reclaims garbage that freed-tracking cannot see, e.g. under a pipelining writer), and prunes commit-graph history when `:history-window-ms` is set (retention is governed entirely by that / `gc-storage!`'s `remove-before`). The two collectors compose: prefer online GC's freed-tracking + freelist recycling for single-branch bulk imports (O(garbage), keeps object counts flat), and this collector as the completeness pass. Cross-platform (JVM + cljs). *Experimental.* ([#868], [#879])
- **Cross-database references (`datahike.reference`)** — value-level references that point *across* stores in a distributed deployment, serialized as `dh://` URIs. A reference is the triple **(db-id, selector, temporal)**: store `:id` + a `[unique-attr value]` lookup ref or bare entity id + an optional version. The URI temporal is a standard URL query string — `dh://<db-id>/<attr>/<value>?tx=…&date=…&valid=…&commit=<uuid>&branch=…` — where `?commit=<uuid>` pins an exact content-addressed commit (resolved via `commit-as-db`), the most precise record reference. `render`/`parse` round-trip and encode a selector value of **any** datahike value type — readable tags for the identity-friendly scalars (untagged UUID, `str:`/`long:`/`kw:`/`bool:`/`inst:`), `flt:`/`b64:` for float/bytes, and an `edn:` fallback that losslessly preserves `bigint`, `bigdec` (with scale), `double`, `symbol`, and `tuple`. `resolve-reference` is strict-by-default (selector must be `:db/unique`) with explicit opt-in for non-unique selectors, and takes an injected `connect-fn` so deployments own peer/grant/branch selection. Outgoing links can be reified as datalog-queryable `:dh.ref/*` entities. *Experimental.* ([#852])
- **Attribute-value constraints** — opt-in per-attribute value validation. `:db/maxLength` bounds a value's length — chars for a `:db.type/string`, bytes for a `:db.type/bytes` — declarative and cljs-safe; `:db.attr/preds` names value predicates by symbol (like `:db.entity/preds`), each resolved via a process-local registry (`datahike.attr-preds/register-attr-pred!` — the cross-platform path) or, on clj, a `requiring-resolve`-able var (Datomic-style). Predicates are `(fn [value] -> truthy)`; a non-`true` return aborts the transaction with `:transact/attr-pred`. Enforced on assertion only (never on retract) under **both** `:read` and `:write` schema-flexibility, gated on an O(1) rschema lookup so unconstrained attributes pay nothing, and addable to already-defined attributes. Under `:attribute-refs? true` the constraint attrs get stable system entity IDs (like `:db.secondary/*`); a pre-existing attribute-refs store needs an ident-ref-map migration before it can use them. *Experimental.* ([#861])
- **Opt-in value-size caps** — value-size caps bound oversized values that would otherwise silently bloat the index and hit backend limits (e.g. a 32 KB string re-writes ~30 MB per neighbouring commit; DynamoDB items cap at 400 KB). They are **opt-in**: pass `:value-caps :default` at `create-database` for the Datomic-parity caps (`:db.type/string` → 4096 chars, `:db.type/bytes` → 4096 bytes, string slots inside a `:db.type/tuple` → 256 chars), or set `:max-string-length` / `:max-bytes-length` / `:max-tuple-string-length` individually (`0` disables one; an explicit key wins over the preset). A per-attribute `:db/maxLength` always wins and applies under both `:read` and `:write`; the config-level caps apply only under `:write` and to user attributes (`:db/doc` and other system string attrs, and `:db.secondary/only` values, are exempt), and raise `:transact/max-length`. **A database created without any of these is left unbounded** (unchanged from before the feature), and `create-database` logs a one-time warning nudging you to make the choice explicit. Store large payloads off-database as a pointer or in a secondary index. *Experimental.* ([#861])
- **Store-level transaction predicates** (`datahike.tx-preds`) — the `tx`-level member of the predicate family, complementing `:db.attr/preds` (per value, on assertion) and `:db.entity/preds` (per entity, opt-in via `:db/ensure`). A tx-pred is `(fn [tx-report] -> …)` registered per store-id (`datahike.tx-preds/register-tx-pred!`, out of band — never placed in the serialized config) and run on the fully-resolved report (`{:db-before :db-after :tx-data}`, real eids + retract flags) of **every** committed write; a thrown `Exception` (not an `Error`) rejects the transaction — the error reaches the caller, the chain does not advance, nothing persists. Unlike `:db/ensure` it is **mandatory** (fires regardless of the transaction's shape — the trust-boundary property a governed store needs) and, because it sees the resolved retract flags, it can also guard **destructive** operations. Ungoverned stores pay a single map lookup. *Experimental / internal.* ([#861])
- **`:db.secondary/only` — out-of-line values** — flag a string attribute `:db.secondary/only true` to store its value *only* in the covering secondary index (Scriptum/Lucene); the primary EAVT/AEVT/AVET hold a `hasch` content hash in its place, keeping the primary indices small for large/unbounded payloads (transcripts, web pages, agent context) while the value stays fully searchable. Retraction/uniqueness/dedup work on the hash. The whole `:db.secondary/*` schema family was graduated into the system schema (stable entity IDs, mirroring `:db.valid/*`) so secondary indices align across attribute-refs databases. **Search-only** — the value is not reproducible from the primary; declare it only where the canonical value lives elsewhere. *Experimental.* ([#840])
- **Optimistic overlay** — new `datahike.optimistic` primitive lets UIs render a transaction's effect immediately and re-fire listeners when the writer confirms (or fails). Most useful with a remote writer (e.g. KabelWriter over WebSockets). *Experimental.* (0.8.1690, [#822])
- **Versioning API promoted** — `datahike.experimental.versioning` (introduced in late 2022) is renamed to `datahike.versioning` as part of the planner / secondary-index / versioning PR; subsequently exposed in libdatahike + pydatahike. (0.8.1664, [#795], [#831])
- **Versioning bindings in libdatahike + pydatahike** — `branches`, `branch!`, `delete-branch!`, `merge-db`, `commit-id`, `parent-commit-ids` are now exposed in the native C and Python bindings, plus new `branch:NAME` / `commit:UUID` input formats for loading a DB at a specific branch or commit. (0.8.1689, [#831])
- **Tamper-evident audit chain** — under `:crypto-hash? true`, `create-commit-id` now hashes post-flush merkle leaves of the DB so the commit-id becomes a true merkle root; new `datahike.audit/verify-chain` walks parents and reports `:status :commits :mismatches :missing`, with an optional `:deep?` PSS walk that reads each node directly from konserve and detects bytes-level tampering. *Experimental.* (0.8.1682, [#823])
- **Query planner, secondary indices, and versioning API** — plan-based execution with fused EAVT/AEVT scan+merge, predicate pushdown, ORDER BY / offset / limit, recursive rules with semi-naive fixpoint, magic-set, and an attribute-dep-aware query result cache. Introduces `ISecondaryIndex` / `IColumnarAggregate` protocols with Proximum (vector), Scriptum (full-text), and Stratum (columnar) bridges, plus a `d/explain` plan view. Originally opt-in via `DATAHIKE_QUERY_PLANNER=true`; **now the default engine** (see Status changes). (0.8.1664, [#795])
- **Pull-pattern attrs tracked in query cache** — the query result cache now invalidates entries whose dependencies overlap with attributes referenced only inside `(pull ...)` expressions in `:find` (wildcard / variable pulls conservatively produce `:all` deps). (0.8.1671, [#810])
- **CLI `--tx-file` wired through** — `dthk transact --tx-file <path>` now reads file contents and injects them as the tx-data argument; the async `transact!` variant is no longer surfaced on the CLI. (0.8.1666, [#803])

- **Datomic Pro → datahike migration (`datahike.migrate.datomic`)** *(Experimental)* — a source and a sink for the migrate record seam, so a Datomic database exports to a datahike dump and a datahike database imports into Datomic, both streaming through the same `[e a v t op]` records as every other adapter. Held at arm's length on purpose: it lives on its own source path (`src-datomic`), datahike takes **no dependency** on the Datomic peer jar, and the namespace is reachable only if you supply one — so it may move out into a library of its own without anything in datahike having to change. Full history transfers as history, and transaction times and ordering are preserved — but entity and transaction **ids are remapped in both directions**, so a round trip is value- and history-identical rather than id-identical. That is a hard limit, not a shortcut: a Datomic user eid is around 1.76e13 against datahike's `emax` of 2 147 483 647, four orders of magnitude above the ceiling, and datahike does not range-check an incoming eid — it silently reallocates. So `{:eids :preserve}` is REFUSED against a Datomic source rather than quietly downgraded. Scope is stated in the namespace docstring rather than implied: Datomic **Pro** via the peer API only (Cloud and Local speak the client API, which has no `d/log` and so no readable history), and `:db.type/uri` values are carried as strings because datahike has no such type. See [Migration](doc/migration.md). ([#930])

- **`:db.secondary/only` names which value a datom means, or refuses** — the primary indexes hold only a content hash for such an attribute, so the secondary index IS the storage, and `export-db` reads values back out of it through `ISecondaryScannable`. That read was keyed on `[attr eid]`, which does not identify a value, and two shapes failed **silently, producing a backup that restores to different data**: a `:db.cardinality/many` attribute exported one value repeated once per datom (measured: tags `"alpha"` and `"beta"` on one entity gave a dump holding `"alpha"` twice and no `"beta"`), and a `{:history? true}` export of an overwritten value wrote *today's* value onto the historical assertion (`"version-one"` appeared nowhere, and the retraction beside it named a hash the dump never asserts). Export now **checks**: the content hash each datom names is the primary's own value, so whatever the index returns is verified against it, and a value that cannot be confirmed is refused (`:export/secondary-only-unresolvable`, with `:reason` separating "this index answers per entity" from "this index no longer holds that value") rather than guessed. An index that stores values per datom can serve both shapes by implementing the new **`ISecondaryHashAddressable`** (`-sec-value-by-hash`); none of the shipped ones does yet — Stratum is columnar with one cell per `[eid column]` and Proximum is keyed by external id, so for those a second value overwrites the first at *write* time, which is also why a `:db.secondary/only` attribute may now be `:db.cardinality/many` only where a covering index declares that protocol (`:transact/secondary-only-multival-unstorable` at the first such write, instead of silently keeping one value). Current-state export of a cardinality-one attribute — the common case — is unchanged apart from one hash per such datom. ([#930])

- **A retraction removes one datom from a secondary index, not the whole entity** — Scriptum deleted by `_entity_id` alone and Proximum by external id, so retracting ONE datom dropped every value the entity had in that index. Measured: an entity with `:doc/body` and `:doc/title`, both covered by one Scriptum index; retracting `:doc/body` left `:doc/title` unreadable from the index while the primary still held it. For an ordinary attribute that is index drift, repairable by a rebuild — for a `:db.secondary/only` attribute the index is the only copy, so it was **permanent loss of a value the database still reported as present** (and, before export learned to verify content hashes, a backup that silently wrote the hash in its place). Scriptum now deletes by a composite `"<eid>|<attr>"` term — composite because `delete-docs` takes a single Lucene Term, so a conjunction is not expressible without changing its API. One case stays imprecise and is documented at the call site: an ordinary `:db.cardinality/many` attribute still loses that attribute's other values for the entity, because keying on the value would mean hashing it into a term on every add. Proximum needed no change here (it holds one vector per entity, so delete-by-id is exact) but **now refuses an index declaring more than one attribute**: it is keyed by entity id, so two attributes collided under one key — throwing `"External id already exists"` from inside the async index update where an entity had both, and silently answering for the wrong attribute where entities were disjoint, since `-sec-value` can only fetch by id. Declare one Proximum index per vector attribute. ([#930])

- **The Stratum secondary index applies a transaction's CELLS** — the adapter hand-rolled SCD2 (materialize rows, snapshot the previous open row, rebuild column maps), and its transient could only append a whole row or drop a whole row: `pending-adds` held just the columns THIS transaction wrote and was then treated as a complete row. Four measured consequences. A cardinality-one update left a DUPLICATE row whose sibling columns were `nil` — and `-sec-value` (`:limit 1` over an unordered scan) returned the stale one, so a value read back as 50000 after being set to 60000; the index's own `-columnar-aggregate` threw `ArrayIndexOutOfBoundsException` where it worked on a clean dataset. Retracting one attribute dropped the entity's whole row, taking its other attributes with it — permanent loss for a `:db.secondary/only` attribute, whose value the primary does not hold. In valid-time mode every row was stamped `_valid_from 0` AND `_valid_to 0`, a zero-width window valid at no instant, because the tx entity carrying `:db/txInstant` is not in EAVT yet while its own datoms are being applied. And `-sec-value` filtered neither temporal axis, so it read rows an SCD2-on-both-axes update had already superseded. The ~320 lines of hand-rolled SCD2 are gone: both modes now go through Stratum's `upsert!`/`retract!` keyed on `:eid` (one pass for the whole batch, [stratum#36]), `pending-retracts` names `[entity attribute]` rather than the entity, and reads filter both axes. Requires Stratum 0.3.79 ([stratum#37] fixed reading and writing a dict-encoded string column, which no caller had exercised). ([#930])

### Notable fixes (distributed)

- **`import-db` holds the GC guard from the first restored blob to the last commit** — a dump's carried `:db.type/store-ref` blobs are written under their content ids *before* any datom names them, and the datom that finally does may sit in the import's last batch. For the whole import each blob was therefore an object reachable from nothing, and a concurrent `gc-storage` in the same process could delete it while the import went on to report `:verified? true` (verification is count-based). The bulk index build guarded its trees and every commit guarded itself; nothing guarded the blobs. Both media are covered. The guard is per-process, like every guard: an import driven from a process other than the collector's (a remote writer) is covered by the sweep floor, not by this. ([#983])
- **A secondary-index backfill pins its snapshot with a durable GC root** — the scan's base commit is declared as a `:pin` root (see *Durable GC roots*), renewed in the background and released by the ready commit, so a `gc-storage` from any process collects around it. `d/gc-storage` no longer raises `:gc/read-lease-active` for the duration of a backfill (the process-local read lease from [#980] is gone); a build whose lease is lost is discarded at install with `:gc/root-lost` rather than published over swept nodes. ([#989])
- **An unknown writer operation names itself instead of blaming the connection.** `write-fn-map` is a plain map, so an operation it does not hold resolved to `nil` and `(apply nil …)` threw a `NullPointerException` — which the error handler then rewrote as *"connection may have been invalidated, e.g. through db deletion, and needs to be released everywhere"*. A caller whose only fault was naming an operation the writer does not have was sent to inspect their storage. That is the version-skew case (a newer client against an older remote writer, which this wire has no version exchange to catch earlier), and it applied to every operation ever added, not just the new `load-entities-migrating`. The lookup now fails with a typed `:writer/unknown-op` naming the missing operation and listing those the writer does support, and the writer survives it — an unknown op is a caller error, not a fatal one. The NPE hint is kept for errors thrown *inside* an operation, but as a hint with the original exception attached as its cause, rather than a rewrite over a guess.

- **A tx-report broadcast no longer carries an import's id map.** `:migration` is the source-id → target-id mapping an import threads from batch to batch on the tx-report — it has to travel, because the writer owns the database and the caller cannot reach into its loop. The *return* to the calling peer needs it; a *subscriber* does not, and nothing reads it off a broadcast. It was being fanned out anyway: measured at 119 KB of wire for 20 000 entities, and it accumulates across batches, so a million-entity restore would push tens of MB at every subscriber for data none of them looks at. Stripped at the publish site only. Importing through a remote writer is now covered by an integration test (`import-db` through a `KabelWriter`, several batches, asserting a ref resolves — which is only true if the mapping survived the round trip); `doc/migration.md` now says plainly that a large import belongs on the writer's machine, and why.

### Breaking

- **`datahike.migrate/import-db` returns one shape for both dump formats.** It returned the report map for a manifest-and-chunks dump and a `datahike.db.TxReport` for a legacy single-file one — two types from one function, while the docstring promised the map unconditionally. A legacy import now returns the same map. Legacy dumps carry no count to verify against, and their records are not one-for-one with the datoms a correct import leaves (the import stamps its own `:db/txInstant`), so `:verified?` is `nil` and `:verification` is `{:status :unavailable :reason :legacy-format}` — not checked, rather than a check manufactured from the import's own behaviour. Use `verify` to inspect such a dump. The docstring now lists every key returned; seven were previously undocumented.

### Deprecations

- **`datahike.migrate/update-max-tx` moved to `datahike.migrate.legacy` and is deprecated** — the reader for the single-file dump format released datahike wrote now lives in its own namespace, and this helper went with it. `max-tx` is maintained by `load-entities`; the helper only exists for dumps written before that was true, and calling it directly was never documented. **`datahike.migrate/*import-batch-size*` is unaffected and keeps its published home** ([#845]): `import-db` still detects a legacy single-file dump and honours the binding, so existing code needs no change. The new manifest-and-chunks format takes `:batch-size` as an option instead.

### Notable fixes

- **A failing connection watch no longer breaks the writer** — a watch added
  to a connection with `add-watch` runs while the writer publishes a commit
  that is already durable. When it threw, the committed transaction was
  reported to its caller as failed and the writer shut down; an `Error` left
  the callers of queued transactions waiting forever; and an exception typed
  like a head conflict made a shared writer apply the transaction a second
  time. The failure is now logged (`:datahike/connection-watch-error`) and the
  commit stands. (0.8.NNNN, [#1295])
- **`:max-batch` above 1024 is refused for a shared writer** — a shared
  writer configured with a larger batch stopped answering under load, because
  the commit loop's acknowledgements exceeded what core.async can hold. The
  value is now rejected with `:invalid-writer-config-value` when the writer is
  created. An exclusive writer is not affected. (0.8.NNNN, [#1295])
- **A `false` identity resolves its entity** — an upsert through a
  `:db.unique/identity` attribute whose value is `false` did not find the
  entity holding it and failed with a uniqueness conflict instead.
  (0.8.NNNN, [#1293])
- **Explicit current-transaction valid-time windows are checked** —
  `[:db/add :db/current-tx :db.valid/from …]` and `:db.valid/to` could leave
  the transaction with `from >= to`, including by overriding a valid
  `:tx-meta` window. Such a transaction is now rejected with
  `:transact/invalid-valid-times-cross-tx`. (0.8.NNNN, [#1293])
- **Asserted tuple values are validated however they are transacted** — a
  heterogeneous tuple whose slots were all of the wrong type was accepted,
  `:db/cas` and `:db.fn/cas` validated the expected value instead of the new
  one (so a `nil` expected value was refused), and a typed tuple asserted as a
  datom was not validated at all. Replaying recorded datoms that hold such an
  invalid tuple is now rejected with `:transact/syntax`; retracting one still
  works. (0.8.NNNN, [#1293])
- **The first composite tuple applies to data in its own transaction** —
  data written after the composite was declared, in the same transaction,
  got no composite value and could not be found through it. This applied
  whether the composite was declared by map, vector, compare-and-swap or raw
  schema datom. (0.8.NNNN, [#1293])
- **`:db.history.purge/before` keeps a reparented component** — a component
  that had been retracted from one parent and asserted under another was
  purged entirely, including its current datoms, because the old link fell
  before the cutoff. A historical link no longer cascades. (0.8.NNNN, [#1293])
- **`:db.history.purge/before` removes both halves of a same-transaction pair**
  — a value added and retracted in one transaction that was stored as written
  (one that also changed an attribute's ident or a secondary index) kept one
  of its two history entries after the cutoff. (0.8.NNNN, [#1293])
- **Transaction function arguments are passed as given** — arguments to
  `:db.fn/call`, `:db.fn/call-with-tempids` and installed functions were read as an entity, attribute
  and value, so a string argument was rejected as a tempid and
  `:db/current-tx` was replaced by the transaction id. (0.8.NNNN, [#1293])
- **A selective pattern keeps the scan against a collection input** — when a relation bound a variable of an entity group at run time, the engine re-chose the group's driving pattern by comparing the number of bound *keys* with the planned scan's estimated *rows*. A two-element collection on a low-cardinality attribute therefore displaced a constant that selected 15 rows and the query walked a third of the database: 40 ms instead of 0.7 ms on 300k entities, about 100 times slower than the relational engine. Candidates are now scored in rows, counted on the index. The cost was in executing the plan, not in making it. ([#1107], [#1165])
- **A prepared query with a collection input seeks its scalar parameters** — with `*prepared-execution*` on (as the PostgreSQL wire server runs), a query with scalar parameters and a collection input, such as `name = $1 AND kind IN (...)`, fell back to the relation executor with the scalar values substituted into the patterns. The executor finds and prices a bound pattern through its variable, so the substituted pattern was priced at the whole attribute and a far less selective pattern took the scan: 63 ms instead of 0.2 ms on 300k entities. The fallback now keeps the pattern variables and binds only range bounds. ([#1166])
- **Index subtree counts survive a write after a reconnect** — the first transaction after reopening a store left each index root with an unknown element count, and it was stored that way, so the query planner estimated from heuristics for that store from then on. Fixed in persistent-sorted-set 0.5.146, where a write on a tree whose nodes are still on disk now keeps the root's count. Stores already written this way are repaired when a connection with a local writer opens them: the counts are computed once and stored by its next transaction; a store that has its counts pays nothing for the check. Thanks to Mark Addleman for the report, the reproduction and the regression test. ([#1108], [#1164])
- **`/health/ready` fails once a connection's writer has shut down** — a fatal commit error (for example a storage 503) closes a local writer for good, and every later transaction then fails with `:writer-shut-down`; the readiness probe only read the store, which still answered, so an orchestrator never restarted the instance. The probe now also reports 503 when a connection's `LocalWriter` has a closed transaction queue. Remote and custom writers are not checked, and `/health/live` is unchanged. ([#1158])
- **A negation whose body has no solution excludes nothing again** — `not-join` decided satisfiability *after* projecting its body to the join variables, and the relation that makes a body unsolvable is usually one the join variables do not reach: a scan over an unrelated entity. Projected away, the body looked satisfiable and the clause excluded **every** row — `(not-join [?e] [?e :name] [?o :city "nowhere"])` answered `#{}` where nothing should have been excluded. The base engine has guarded this since `(not-join [?g] [?g :name "a"] [999 :city ?c])`; the planner grew its own NOT-JOIN executor and did not. It bites wherever the body is a cross product by construction — lowering a SQL outer join whose `ON` condition is not an equality asks "is there ANY row of the right table satisfying it", so the left rows that should have been null-extended disappeared instead — and wherever a join variable is bound by a function rather than a pattern. ([#1092])
- **A commit can no longer name a schema that was never written** — every commit record points at its schema through `:schema-meta-key`, an out-of-line content-addressed blob, and whether to write that blob was decided by a process-local cache that was marked *before* the write and keyed by the store's `:id` rather than by the store. Three consequences, all of them silent while the writing process lived (the in-memory read cache answers) and all of them fatal on the next cold start, where `stored->db` produced a database with `:schema nil` / `:rschema nil` and the first query threw `NullPointerException: … because "this.rschema" is null` from deep inside `_attrs_by`: **(1)** a commit that threw after `db->stored` — the writer shuts down, but the claim outlived the connection, so a supervisor's reconnect committed a head naming a key nothing had stored, and every commit after it named the same missing key; **(2)** two stores at different paths sharing an `:id` shared one cache, so the second database was born with a dangling key — no error, no GC, no concurrency involved; **(3)** projecting a db onto the wire (`datahike.cbor`) marked the key as written and discarded it. Durability is now **proven rather than assumed**: the claim is recorded only after a write has been *awaited* or a read has actually reached the store, and it lives on the store object, so it cannot be borrowed by a different store and dies with the one it describes. Steady-state write volume is unchanged under `:writer-ownership :exclusive` — the only deleter is then your own collection, whose mark unions every branch head's `:schema-meta-key`, and which withdraws the claim anyway. Under `:shared` ownership (the default) or a remote writer the claim expires on the same clock as the GC sweep floor, so a commit re-asserts the blob periodically; because the key is content-addressed, that single write retroactively repairs *every* commit that named it. Finally, a record that names a `:schema-meta-key` the store cannot produce now raises `:schema-meta-missing` with the key, branch and commit id instead of opening a schema-less database — nothing inside datahike deletes a live schema-meta blob, but a collector outside it sweeping by its own allow-list would not know to follow that field. The garbage collector gets the same treatment rather than a silent degradation: the mark derives which attributes hold `:db.type/store-ref` from the record's schema, so a missing blob made it report that a snapshot names NO blobs — the sweep then deleted objects the database still referenced, `reachable-store-refs` handed the same short set to an application that deletes its own S3 prefix against it, and a sync walker shipped a head's datoms without the blobs they name. The same nil also hid a head's `:building` secondary index from the deferral check. All three now raise `:schema-meta-missing` instead. The guard is conditioned on the key being NAMED, not on the schema being nil, because a nil schema is ordinary: a bulk-import checkpoint record carries no schema by construction (its blobs travel in `:datahike.gc/keys`), and refusing on that would break every index build. Records predating the out-of-lining carry `:schema` inline and are unaffected. The `:schema-write-cache-size` / `DATAHIKE_SCHEMA_WRITE_CACHE_SIZE` setting is gone; it configured the removed cache and is now ignored. ([#1090])
- **A secondary index that has not been backfilled is no longer queried** — a schema-declared secondary index is created with status `:building` and backfilled by the writer, so a database built with `d/db-with` (no connection, hence no writer) stays `:building` indefinitely and holds only the datoms of transactions made *after* the index was declared. The aggregate path never checked the status, so it answered from that partial index: `(min ?x)` returned `nil` on the declaring transaction and, after a further transaction, the minimum of just the later datoms — a silent wrong answer rather than a stale one. An index whose status is `:building` or `:disabled` is now skipped, matching the check the transaction path already makes; the query falls back to a path that reads the primary indices and is correct. A hand-assembled index (no status) is complete by construction and a `:ready` one has been backfilled, so both keep using the fast path. ([#914])
- **An import naming an attribute the target has not installed says so, instead of a NullPointerException** — with `:attribute-refs? true` a datom's attribute is the attribute's ENTITY ID, and `-ref-for` answers `nil` for an ident that was never installed. That `nil` became the datom's attribute and survived the write, failing much later and much further away inside the index comparator as a bare `NullPointerException: Cannot read field "value" because "anotherLong" is null` — naming neither the attribute nor the record that carried it. It now raises `:transact/unknown-attribute` naming the attribute, enforcing a rule `import-source` already states (a source emits an attribute's schema datoms before the data using it) in the same place and the same way as the configuration-mismatch refusal beside it. Databases without `:attribute-refs?` are unaffected and unchanged: there the attribute IS the keyword, so there is no entity to resolve and an undeclared attribute is simply stored. Reachable from a real Datomic source rather than hypothetical — `migrate.datomic` resolves idents against the CURRENT database, so every historical datom of a renamed attribute already carries the final ident while the `:db/ident` records still replay the rename, and the data therefore arrives before the name it is labelled with exists. That labelling question is [#967], and this fix does not answer it: a Datomic import into an `:attribute-refs?` target still cannot complete, it now fails legibly. ([#968])

- **A Datomic import no longer dies on an attribute rename, and renaming one is now a decision rather than an accident** — `datahike.migrate.datomic/tx->records` sorted a transaction's records by `(txInstant-first, e, a)` with **`op` absent**, while `migrate.sort/sort-key` — the order that sort's own comment claims to implement — carries `op` and documents retraction-before-assertion as "the whole guarantee". For an ident RENAME the retraction and the assertion of `:db/ident` share `(e, a)` exactly, so `sort-by`'s stability handed their order to whatever `d/tx-range` returned, and Datomic returns them **assertion-first**. That reached `update-schema` with a second `:db/ident` for an entity that still held its first, where the `:db/ident` branch merged into `(schema e)` — which by then holds a POINTER to the ident's entry rather than the entry — and `conj` on a keyword threw `ClassCastException`. Reported from a 393-million-datom production import that ran six healthy hours at a steady 10,600 datoms/s and died at 55%, on a single user attribute renamed years earlier; the two bootstrap renames every Datomic database carries pass through harmlessly, which is why it surfaces deep into a run rather than at the start. Three things now agree where only one did: the sort key carries `op`, the record contract reads `(t, txInstant-first, e, a, op)` in all six places it is written down — it had omitted `op` in every one, so a source written against the documented contract inherited the bug — and the `:db/ident` branch follows the pointer exactly as its sibling branch and `remove-schema` already did, making the function total on its own input instead of dependent on an ordering no caller controls. Separately, and independent of any import: renaming an attribute through `d/transact` used to throw that same `ClassCastException` for `[:db/add attr :db/ident :new]`, be refused as `"Update not supported"` as an entity map, and be refused as `"requires the attribute to be unused"` as an explicit retract-then-add — three spellings, three different answers, none of them a rename. What a rename MEANS depends on how a datom stores its attribute, so that is now what decides it: without `:attribute-refs?` the attribute **keyword is the storage key in every datom**, so renaming the ident renames nothing — the old datoms keep answering to the old keyword while the new name starts empty, and the attribute is silently SPLIT across both — and it is refused while the old name still has data, with a message that says so (an unused attribute still renames freely). With `:attribute-refs? true` datoms name the attribute by **entity id**, the existing data answers to the new name the moment the ident changes, and every spelling is allowed. ([#966])

- **Array values are values at the query engine's equality and hashing seams** — a byte, float or double array is a VALUE in datahike (`datahike.array/a=` says so, and the index comparator agrees), but the JVM and JavaScript both give arrays IDENTITY semantics, so every place the engine compared or hashed one silently answered by reference. Measured on `main`, with both engines agreeing wrongly in most cases: `[?e :blob ?v] [?e :blob2 ?v]` over equal-content arrays returned `#{}` on the relational engine (and the two engines DIVERGED — the planner answered correctly); the same join across entity groups returned `#{}` on both; a collection `:in` of an array matched nothing; a `get-else` obligation and a `not-join` both ignored the values entirely. Six seams now share one rule: `val-eq?` (fused merges and point programs) tested JVM byte arrays only, so equal-content **float** and **double** arrays were rejected and ClojureScript compared every array by identity; the obligation against an `:in` constant and the one on a function output used `=`; join keys hashed by identity, and there were **two** key functions — the relational engine hashed through `datahike.query`'s and the planner through `datahike.query.relation`'s, so fixing one left the DEFAULT engine answering `#{}` while the base engine was correct; the planner's hash-probe joins keyed raw values into a `HashSet`/`HashMap` (and on ClojureScript a `js/Set`/`js/Map`, which compares objects by identity whatever their `=`, so the key there must be a primitive — and must not be built with `pr-str`, which honours `*print-length*`); and `not-join`'s exclusion set keyed raw values too, so a negated relation excluded nothing. `wrap-comparable` did not hold the contract its own docstring states (`(a= x y)` iff the wrappings are `=`): byte arrays became a String built with `(char signed-byte)`, which **threw** for every byte from `0x80` up, and float/double arrays plain vectors, whose equality disagrees with `a=` in both directions on NaN and on signed zero. On the JVM a key now snapshots the array and defers to `Arrays/equals` (bit-based for float/double, so it agrees with `Arrays/compare`); the snapshot is not optional, since a key that cached its hash while reading a live array answers `=` to a key whose hash differs and loses entries in every hash collection. This also fixes the uniqueness check in `transact`, which keys array values the same way. **ClojureScript element ORDER is deliberately left as `goog.array/compare3` had it**: `cmp-datoms-avet` breaks a value tie on the entity id, so the old comparator *is* a total order, a stored tree can legitimately hold `[NaN]` before `[1.0]`, and giving elements the JVM's order would silently invalidate trees that have existed since 0.8.1745 with no migration. What that order gets wrong is fixed where it costs nothing on disk — in **equality**: `compare3` finds neither `<` nor `>` between a NaN and a number and so called them EQUAL, making every numeric array equal to every NaN-containing array of the same shape. `a=` now decides array equality element-wise there (a NaN equals only a NaN; `-0.0` is not `0.0`), matching the JVM's value semantics, so the platforms agree on what is equal even though their stored orders differ. Mismatched array KINDS are ranked (byte < double < float, as the JVM's class-name fallback orders them), fixing a real cross-platform disagreement — `(compare-value (byte-array [1]) (float-array [1.0]))` is `-4` on the JVM and was `0` on ClojureScript — with **one narrow migration hazard**: under `:schema-flexibility :read` a single attribute accepts all three kinds at once, and a ClojureScript-built index in exactly that configuration is reordered by the ranking and should be rebuilt. One platform difference is deliberately **not** reconciled: a byte array is unsigned on ClojureScript and signed on the JVM, so `0xff` sorts at opposite ends and the first value a card-many bytes `get-else` returns can differ by platform; changing it would reorder existing stored indexes. The rule reaches the datom layer too: a datom's `=` and `hash` compared its value with Clojure's `=`, so two datoms the INDEX calls one value (`compare-value` returns 0) were two in a set, two under `distinct`, and hashed apart. That leaked out of memory, because a database's `:hash` is a SUM of datom hashes — an array-holding database had a `:hash` **no recomputation could reproduce** (measured: two loads of one stored database recompute to different numbers), and the `:build-indexes?` import path recomputes exactly that way, so a rebuilt array database could not be `:hash`-equal to its source. Datom equality and hashing now use the same value semantics as the index; `wrap-comparable` is identity for every non-array value, so **no array-free database changes its `:hash` by one bit**. `:db.fn/cas` was the same defect on a write path: it compared the expected value with `=`, so a compare-and-swap succeeded only when the caller passed back the very object it had read out of the database — a value reconstructed from the wire, a file or another process failed with nothing wrong. It compares by value now, on both cardinalities. The explicit spelling of an equality now agrees with the implicit one: `[(= ?v ?w)]`, `[(not= ?v ?w)]` and `[(compare ?v ?w)]` went through Clojure's `=`/`compare`, so `[?e :ba ?v] [?e :bau ?v]` selected the entities whose arrays hold the same bytes while `[(= ?v ?w)]` over the same pair answered `#{}` — and `not=` ADMITTED exactly the rows it should have excluded. **Not covered**, at seams this change does not reach: a `:db.type/tuple` value whose components include an array is hashed by identity, so a join over equal-content tuples answers `#{}` while the stored-value comparator gives them content semantics; the result set, `distinct`, grouping and `count-distinct` hash arrays by identity, so two equal-content arrays through a relation input produce two rows, two groups and a `count-distinct` of 2; and an array reaching a RULE head as a folded `:in` constant loses the constraint on the planner — `(has ?e ?v)` over `[[(has ?e ?v) [?e :ba ?v]]]` returns every entity where the relational engine returns the matching two. The first two are identical on both engines and so invisible to differential testing; **the third is a live planner-vs-base divergence**, pre-existing and not introduced here. ([#965])

- **A merge cursor is no longer used over a scan that is not monotonic in entity id** — found alongside the array work and unrelated to it. The fused merge paths walk a forward cursor, which assumes the scan visits entities in increasing `e`; a value-position SIP probe turns the consumer scan into a series of AVET seeks ordered by VALUE, so entities arrive in value order and the cursor cannot seek back. Measured on a two-clause query with no arrays and no `get-else`, over an attribute whose values decrease as `e` increases: the planner returned one row where the relational engine returns two. The gate now sits on the SCAN rather than on the merge, so all three fused paths are covered, and `:sorted-merge` — cursor-driven throughout, with no lookup fallback — routes to `:per-cursor-merge` instead of building a cursor it cannot use. Pre-existing, and silent. ([#965])

- **Binding a variable that is already bound now unifies rather than overwrites** — an occurrence of a bound variable is an equality obligation. Datahike already read it that way for a variable repeated *inside* one clause ([#912], [#913]) and for ordinary data patterns — `[?e :name ?v] [?e :nick ?v]` selects the entities whose nick equals their name — but every clause form that BINDS a value had invented its own rule. `get-else` **overwrote** the binding on the relational engine and **ignored** it on the planner, so `[?e :name ?v] [(get-else $ ?e :nick "zzz") ?v]` answered rows whose two values plainly differ; each slot of a tuple binding overwrote on both engines; and a variable repeated in a rule HEAD (`[(same ?a ?a) …]`) produced `nil`, because both engines substitute head parameters through a map keyed on the parameter list and a repeated key collapses last-wins — which also **silently dropped a ground argument** in that position, so `(same 20 ?y)` answered over every value, and made the relational solver **hang** on a recursive rule. One law, asserted at each of the seven binding sites in one test file that runs on the JVM and on ClojureScript. A related class rides along, found the same way: a value of **`false`** was read as *absent* wherever presence was tested by truthiness — a folded constant of `false` was dropped from the relational engine's obligations, so `[(get-else $ ?e :flag false) ?v]` with `?v` bound to `false` returned the entities whose flag is `true`; a `false` scalar `:in` reached a function or predicate as `nil`, so `[(= ?v ?f)]` matched nothing; and the columnar aggregate dropped a ground `[?e :flag false]` filter, aggregating over exactly the rows it excludes. For an optional merge the correction has three outcomes rather than two: present and satisfying the obligation emits the value, present and failing it **drops the row**, and only genuine absence plants the default — which must then satisfy the obligation itself. Folding the first two into one "not found" is what made the planner assert values the database never held. The same fold was live in the temporal kernel on every view, where the presence probe was additionally asked over a slice already bounded by the obligated value — so it could only ever answer about that one value — and the whole ClojureScript half of that kernel still planted defaults unconditionally while every JVM run was green. The obligation is also judged about the value `get-else` actually returns: it is **single-valued** — the entity's first datom for the attribute, whatever the attribute's cardinality or the temporal view — and seeking at the obligated value instead asked "does SOME datom equal it", which admitted a second card-many value (`:tag [:x :y]` matched an obligation of `:y`) or, on `history`, a later version, and carried the invented row into aggregates. Unification is array-aware, so an obligation between two equal-content byte arrays holds rather than silently dropping the row. One further ClojureScript-only gap surfaced with the temporal tests and is fixed here: the cljs temporal kernel had no `:historical` branch at all, so on Node a `history` query whose merge is card-one — which every `get-else` is — answered from the current index and returned the current value. **Not covered**: a variable repeated inside a single binding form (`[(vector 1 2) [?x ?x]]`) still overwrites on both engines. ([#927])

- **An export no longer holds the whole database in memory on ClojureScript** — `async+sync` compiles one source form to a plain `let` under `{:sync? true}` and to a core.async `go` block otherwise, and `default-sync?` is **false on ClojureScript**, so Node runs the async compilation exclusively. In that compilation a named lazy sequence is retained for the lifetime of the block: core.async only decomposes subforms that *contain* a park, but once a park anywhere in the enclosing form forces decomposition, every `let`/`loop` binding in that region becomes a local inside the state machine's `try` — where Clojure's locals-clearing does not apply — and one read from a second block goes into the state array, which is never nulled. The record stream is the entire database, so an export bounded to `:chunk-size` datoms by design held all of them anyway. Measured on 400k records with used heap sampled inside the block (15 MB baseline): 63 MB retained, against 15 MB with the stream built at the point of use. Note what does *not* help, since both are easy to reintroduce: **moving the park later or earlier changes nothing** (the binding is in the same decomposed region either way), and **the arm that leaks need not be the arm that parks** — a sequence consumed in the non-parking arm of an `if` whose other arm parks is retained identically, which is why the filesystem export path needed the same fix as the store one. Three sites: both arms of `export-db`, `export-to-sink`, and the per-family sort in the index build, which held one family's spool at a time rather than none. The JVM's synchronous default was never affected.
- **Online GC is refused on a diff-buf database rather than corrupting it** — online GC reclaims blobs from persistent-sorted-set's `markFreed` stream, which pss documents as a *hint* and not a reachability claim. Under `:diff-buf-size` that hint is sound only for a **linear** history: a parent's slot names an anchor *plus* a diff, so two versions can name the same anchor and neither owns it, and storing one of them may flush that child — correct for the version being stored, wrong for the other. Measured in pss against a backend that acts on the callback: 25 read failures across 768 trials at budget ≤ 4, while linear histories were clean in 432/432 cells and budget 0 in 864/864. The combination is now refused **at connect**, which is the first point where both values are known (`:diff-buf-size` is create-time-fixed and adopted from the store, `:online-gc` arrives at connect) and which catches the dangerous case: a database created long ago with a budget, later reconnected with online GC switched on. Refused rather than silently disabled, so an operator learns their GC is not running; `:allow-unsafe-config` overrides, after which `online-gc!` skips with a warning instead of acting on the stream. **Offline GC (`d/gc-storage`) is unaffected** and is the supported way to reclaim here — it derives reachability itself rather than trusting the hint.
- **A short export no longer certifies itself as intact** — every integrity signal a dump carried (`:datom-count`, the semantic digest, the per-chunk SHA-256) was derived from the *write path*, so a dump that lost records agreed with itself perfectly and checking it against itself proved nothing. Measured: a 205-datom database exported short to 120 produced a manifest saying 120, a matching digest, `import-db {:verify? true}` → `:verified? true`, and `migrate/verify` → `:ok? true` — an operator restoring that backup was told everything was fine. `:stats` now also carries **`:source-datom-count`**, an independent witness counted from the database rather than from the stream, plus **`:transformed?`**, which says when a shortfall is *explained*: filtering a tenant out with `:xform` is a legitimately smaller dump, the same shortfall with no xform is loss. An unexplained shortfall is **refused** on import (`:import/incomplete-dump`, with the missing count), on both a filesystem dump and a konserve-store one; `{:allow-partial? true}` imports it anyway, and `{:count-source? false}` at export skips the extra count and records the source count as unknown.
- **`:checksums :skip` works on a konserve-store dump, not only a filesystem one** — the escape hatch for importing a dump whose chunk hashes do not verify was honoured by the manifest guard but not by the chunk reader, which checked unconditionally. Measured, the same damaged dump both ways: filesystem + `:checksums :skip` imported 20 datoms, store + `:checksums :skip` refused with `:import/checksum-failed`. It is the wrong way round — the hatch exists to salvage what is left of a damaged backup, and the store medium is the one an operator cannot open by hand to repair, as well as the only medium a browser has. The default is unchanged and still fails closed on both a missing and a mismatched hash on both media; only the explicit, warned-about opt-out passes. This is the third rule in this release written for one medium and not carried to the other (after the `:sha256` fail-closed rule and the incomplete-dump refusal), so the test added with it asserts PARITY over the damage × option matrix rather than each medium separately.
- **A ClojureScript throw that is not a `js/Error` no longer terminates the process mid-import** — `go-try-` expands to `(catch js/Error e e)` on ClojureScript, so `(throw #js {…})` or `(throw "oops")` escapes it; core.async then catches `js/Object`, closes the go block's channel, and **rethrows** onto the microtask queue, where nothing is listening. Measured on Node: the whole process exited mid-import with the bare object printed and no stack. Datahike now normalises such a throw into an `ex-info` (`:async/foreign-throw`, original value under `:thrown`) at the record-source `:read` seam — which is where a caller-supplied function runs, and therefore where a foreign throw is most likely. A foreign value thrown inside a callee's own go block still escapes into core.async before any caller can see it; that would require widening `go-try-`'s ClojureScript catch, which belongs to superv.async.
- **The public API's malli schemas are now enforceable, and seven of them were wrong** — `datahike.api.specification` has carried `[:=> …]` function schemas for every operation for a long time, but `emit-api` used them only to derive `:arglists` and `:doc`. They were never registered, so `malli.instrument/instrument!` had nothing to instrument, and the declared contract could drift from the real one with nothing to notice. It had: `datoms`, `seek-datoms` and `rseek-datoms` declared two `:function` branches that both accept two arguments, so malli took the arg-map one and the **documented** call `(d/datoms db :eavt)` was reported `:malli.core/invalid-input`; `as-of`, `since` and `gc-storage` referenced `types/time-point?` — a bare symbol where the registry key is `:datahike/time-point?` — and did not compile at all; and `with` declared two 2-arity branches (`:malli.core/duplicate-arities`) and did not compile either. Six of the seven are fixed. The seventh, `with`, is NOT: its two 2-arity branches ARE the Java binding's two overloads — `codegen/java` maps `STransactions` to `List` and `SWithArgs` to `Object`, and the `List` one marshals through `Util.normalizeCollections` — so merging them to satisfy malli deletes `with(Object, List)` from the generated source and the normalisation with it. The binding wins; `with` is excluded from instrumentation by name, in `datahike.api/uninstrumentable`, which a test pins as a set of exactly one. Since this specification also generates the Java API, the TypeScript definitions, the HTTP routes and the CLI, those were wrong in the generated bindings too, not only in the unenforced schema. All 47 registered schemas compile and pass under instrumentation, and the generated bindings are byte-identical to before the fix (verified by regenerating against a stashed copy — `java/src-generated/` is gitignored, so a `git diff` proves nothing) — the arity counts in a `:function` schema ARE the generated Java overloads, so the datoms family keeps two branches (one exactly-2-arity accepting either the index keyword or the arg-map, one three-or-more for components) rather than collapsing into a single variadic one, which would have emitted a single overload and stopped `Datahike.datoms(db, kwd(":eavt"))` from compiling.

  **Registration is not instrumentation.** `datahike.api/register-api-schemas!` runs at load and only records the schemas — no var is wrapped, nothing is validated, and there is no runtime cost, so a user who never opts in sees exactly the behaviour they always did (pinned by a test). What registration buys is that a user who already runs `(malli.instrument/instrument!)` in their own dev setup gets datahike's API checked too, for free, because `instrument!` instruments every registered schema. Datahike's own suite opts in the same way, in `datahike.test.malli-instrumentation-test`.
- **An import no longer blames the data for the store** — `:on-error :collect` exists to survive a bad *record* and name it, but it was applied to every failure, under a label (`:import/corrupt-datom`) that was a *fallback* rather than a judgement. Two things made that unavoidable. The error key never survived the writer boundary — a failure is wrapped twice, by `ExecutionException` (ex-data nil) and then by `superv.async/throw-if-exception-` reading *that* — so `(ex-data ex)` was empty even for a `:transact/unique` conflict that said exactly what was wrong, and the fallback was always what got recorded. And nothing asked whether a record could be responsible: measured, an `IOException` out of `writing/commit!` killed the writer, after which the narrowing retry attempted every remaining datom individually against a dead one and filed all **74** as `:import/corrupt-datom` — the first of them a `:db/txInstant` the *exporter* wrote — while `import-db` returned normally with 10 of 84 datoms restored. `datahike.tools/ex-error` now looks through the wrappers, so a collected error carries datahike's own key (`:transact/unique`, `:entity-id/missing`, …) and the datom it blames; and a failure outside the record-fault namespaces aborts with **`:import/apply-failed`**, the original exception as its cause, instead of being retried record by record and filed against data that did nothing wrong.
- **`:verified?` says which of its outcomes happened** — it is `true`/`false`/`nil`, and `nil` covered three unrelated situations (verification switched off, nothing to compare against, `:collect` swallowing the result), all of which read as "fine" in a report otherwise full of successes. Worse, the two import paths *disagreed* on one of them: given a source declaring no record count, the streaming path threw `:import/verify-failed` — "datom count mismatch", comparing the live count against `(- 0 dropped)`, a statement about nothing — while the index-build path returned **`:verified? true`**. Both measured. Verification is now decided in one place for both paths, and the report carries **`:verification`** `{:status :ok | :failed | :skipped | :unavailable, :expected, :actual, :missing, :reason}`. A source with no declared count is refused on both paths as `:import/verify-unavailable` (accurate, and still fail-closed) rather than certified by one and misdescribed by the other; a failed verification states its size, and under `:collect` `:missing` reconciles with the number of collected errors. `:verified?` keeps its old shape — deliberately not widened to a keyword, since a truthy `:not-checked` would make every `(if (:verified? rep) …)` read an unchecked import as a verified one.
- **`verify` and `estimate-import-memory` describe their own limits accurately** — both are synchronous and JVM-only, but both refused ClojureScript by calling `assert-sync-supported!` with a hardcoded `{:sync? true}`, so the message told the caller to "omit `:sync?` (the default here is false) and take from the returned channel". There is no `:sync?` to omit — it is a literal — and no channel; the advice described `export-db`/`import-db`, which really are `async+sync`. They now refuse by name (`:migrate/jvm-only`), and an explicit `{:sync? false}` is refused on the JVM too (`:migrate/sync-only`) instead of being silently ignored, so portable code fails the same way on both runtimes rather than working on one.
- **A failed chunk read is no longer an empty chunk** — `go-try-` turns an escaping Exception into a channel *value*, so `<?-` rethrows it; it does not cover a channel that **closes**, which is what a bare `go` that throws, a JVM `Error`, a ClojureScript throw of a non-`js/Error`, or a `>!` refusing nil all produce. `<?-` then yields `nil` — not an error, a value — and `(reduce rf acc nil)` is `acc`, so the chunk silently became empty. Measured on 20 datoms in 5 chunks with one read failing: `{:verify? false}` reported `{:datom-count 16, :verified? nil}` with 16 datoms in the restored database, and `{:on-error :collect}` reported `{:datom-count 16, :verified? false}` with no errors; the default did throw, but as a count *mismatch*, blaming an intact dump for the reader's failure. Every consumption site now names the failure (`:error :async/no-result`): both chunk reads on the import path, `verify`'s fold, and the batch report — where a nil carried no `:ex`, so the batch reported success, `progress` fired with its full count, and `:migration` became nil, restarting the id map and leaving dangling refs. The writer's forwarding of a background operation's result was the same bug with a worse ending: `(>! callback (<! res))` refused the nil, threw inside a bare `go`, and the caller's promise never resolved — **`d/gc-storage` hung** rather than failing.
- **`as-of` and `history` now agree with the current indices for same-transaction churn** — a value asserted and retracted within ONE transaction was reported by `as-of` as still asserted, contradicting the current indices, which correctly showed it absent. Both history entries carry the same `tx`, and the temporal fold sorted by `tx` alone; a stable sort preserves input order on ties, and that order comes from the temporal index where `added` sorts false before true, so the assertion always won. Assertions now fold before retractions within a transaction, making the retraction win on a tie — a temporal assertion and retraction sharing a `tx` can only mean the datom was created and removed inside that transaction. The opposite order is preserved: in retract-then-assert the re-assertion is the live datom, is not in the temporal index at all, and survives via a current-index probe confined to values the fold dropped because of a same-`tx` retraction (an ordinary retraction resolves without any lookup, and a history-heavy `as-of` scan showed no measurable change). The cardinality-one branch applies the rule per VALUE, so a transaction retracting one value and asserting another keeps the new one. **This changes query answers** for databases containing same-transaction assert+retract; other shapes are unaffected.
- **History no longer loses a retraction made in the same transaction as its assertion** — the temporal indices are ordered by `[e a v tx added]`, because an assertion and its retraction are distinct history entries that agree on the first four components when they share a transaction. `-temporal-insert` was passing the *current* comparator, `[e a v tx]`, under which those two datoms compare equal, so the second insert was a silent no-op and the retraction marker was dropped — `d/history` showed the fact as asserted and never retracted, contradicting the current indices, and because the temporal index is persisted the loss was durable. Only same-transaction assert+retract was affected (across transactions the entries differ in `tx`), ordering was never wrong (the current comparator is a strict prefix of the temporal one, so the two agree on every pair that is not a tie), and present-tense queries were correct throughout. An export reads the history view, so dumps taken from an affected database inherited the loss. Note this makes the stored history complete but does not by itself change how `as-of` folds it — see the following entry.
- **A transaction report now reflects what the transaction wrote** — two related defects, both from redundancy being resolved inside the index update rather than at the operation, as Datomic and DataScript both do.
  - *A re-assertion is now a no-op.* Transacting `[:db/add e a v]` for a value the entity already holds still wrote and reported it. Cardinality-one re-dated the fact to the new transaction — leaving the current index and history disagreeing about when it was asserted — while cardinality-many reported a datom that is in no index at all. Both are now complete no-ops: nothing is written, nothing is reported, and the datom keeps its original `tx`, matching Datomic and DataScript. This also fixes a schema-corruption wedge: `update-schema` `conj`s into the many-valued schema attributes, so re-transacting an identical entity spec grew `:db.entity/attrs` from `[:name]` to `[:name :name]` and the third such transaction was refused outright ([#457], reported since 0.2.1; the guard was dropped in the mid-2020 upsert refactor `e9d55972`).
  - *A cardinality-one supersession now reports its retraction.* Overwriting a cardinality-one value writes a retraction of the old value into history at that transaction, but reported only the assertion — so datahike's own history contradicted its own `:tx-data`, and a consumer could not undo the old value without separately knowing the attribute's cardinality. Datomic and DataScript both report the pair. **This adds one datom per cardinality-one overwrite to `:tx-data`**; consumers that count entries will see the difference.

  Redundancy is compared through the index's own datom comparator, so it is correct for `:db.type/bytes` and tuple values, where Clojure `=` compares byte arrays by identity. Attributes covered by a secondary index in valid-time (SCD2) mode are excluded from the no-op: the adapter builds each new version row from the assertions it receives in that transaction, so a restatement there is load-bearing rather than redundant. Retracting an absent value is unchanged. ([#457], [#894])
- **A superseded value no longer stays counted in `:hash` when nothing retains it** — `:hash` is an additive sum over datom hashes (`[e a v]` only, so it rolls monotonically forward as datoms are inserted and does not depend on the order they arrive in). With history kept, an overwritten or retracted value moves into the temporal index and stays counted, which is what makes an export/import round trip reproduce the value. Under `:keep-history? false` there is no temporal index, but `with-datom-upsert` still added the new value's term without subtracting the old one — so the sum named a value absent from every index and from any dump, and a database disagreed with a re-import of itself (`src 3737939373` vs `tgt 5253422115`; with history the two already agreed). The superseded term is now dropped exactly when nothing retains it, plus the equal-value case under both settings, where `-upsert` replaces a datom with the same `[e a v]` and `temporal-upsert` stores nothing at all. **History-keeping databases are unaffected** — their stored hashes do not change.
- **Form-analysis memoization + result-cache put threshold** — per-call work that is a pure function of the query FORM (normalization, connected-component analysis, clause-binding validation, `:in`-shape seeds, BigDecimal key checks) is memoized in a small LRU — a parameterized workload repeats one form with varying arguments and was re-running all of it every call (~25% of point-query dispatch). Keys are scale-sensitive for BigDecimal-bearing forms and never include argument values (map-form `:args` carry the database — keying on them would pin snapshots). `*result-cache-min-weight*` (default 0 = unchanged) lets callers skip caching tiny results where the insert costs more than recomputation. Also: queries whose `:in` bindings contain lookup refs now always take the relation path, the only one that restores the original lookup-ref value in projections. ([#935])
- **`*fold-scalar-ins*` — opt out of const-folding scalar `:in` bindings** — scalar `:in` values are normally folded into the query clauses as constants, which specializes the plan to the VALUE: a parameterized workload repeating one query shape with varying arguments misses the plan cache and replans per call. Binding `datahike.query/*fold-scalar-ins*` to `false` keeps scalars as input relations so one plan serves every argument. Default `true` — existing behavior unchanged. ([#932])
- **Query result cache: O(1) bucket weight** — the weighted-LRU accounted a bucket's weight by reducing over its whole entry map on every insert, so hot buckets made every cache put O(bucket size). The running total now lives in bucket metadata and updates incrementally; eviction order and weights are unchanged. ([#931])
- **Commits stay O(write-set) under a large query cache** — propagating a commit into the query result cache walked every cached bucket; a long-lived reader connection could make small writes pay for the whole cache. Buckets beyond a propagation threshold are dropped instead of walked, keeping commit cost bounded by the transaction's write set. ([#931])
- **Removing a schema entry checks 'attribute in use' on the RESULTING state** — a transaction that retracts the last datoms of an attribute and drops its schema entry in the same tx was rejected, because the in-use check ran against the pre-transaction database. The check now evaluates the state the transaction produces; dropping a schema entry while data still remains is rejected as before. ([#931])
- **Aggregates over a secondary index no longer ignore negation, filters and defaults** — the columnar secondary-index path pushes an aggregate straight into the index, and to do so it flattens the plan and reads each piece as a POSITIVE equality constraint on a column. Everything that negates, defaults, filters or re-sources a piece was therefore invisible to it. A folded negation carries an anti-marker and was read as an *equality*, so `(min ?s) (max ?s)` with `(not [?e :dept "eng"])` aggregated over exactly the rows the negation **excludes**; a range predicate folded into an indexed scan is neither a standalone predicate nor an attached one, so `[(> ?s 60000)]` was **dropped**; `:not-join` / `:or-join` / rule clauses were passed through as if they were column constraints; and a `get-else` lost its default. All silent, and all only reachable with a `:db.secondary/type` index declared — which is also why nothing caught them: **no database in the test suite declared one, so the path was exercised zero times**. The path now DECLINES any plan carrying meaning it does not implement and the query falls back to the ordinary aggregate paths, which handle all of it; plain and grouped aggregates keep using the index. The declining is a capability check, not a shape blacklist, so a future op attribute is refused by default rather than silently mis-executed. ([#926])
- **A multi-group query with a predicate on the joined side returns its columns in `:find` order again** — the fused path lets a consumer group emit WIDE tuples (all of its own variables) whenever that group carries an attached predicate or feeds a probe-map, and projects them back onto `:find` afterwards. The projection was gated on the plan carrying post-ops, but a predicate attached to the CONSUMER does not make one: the hoisting step harvests attached predicates from *producer* groups only. So nothing projected, and the raw wide tuple was returned — in the consumer's `(vec :output-vars)` **set-iteration order**. `[:find ?e ?en]` came back as `[?en ?e]`, and a `get-else` in that group widened it further, so a two-variable `:find` answered with **three-tuples**. Silent, and it needs no optional or aggregate machinery: two entity groups and one predicate on the joined side is the whole recipe. Because set-iteration order is a function of the variable symbols' hashes, the fault was **alpha-renaming sensitive** — `#{?e ?en}` iterates reversed while `#{?f ?fn}` does not — which is why a differential corpus with fixed variable names could never have found it, at any number of cases. The projection now runs whenever the emitted layout is not already the `:find` layout, and indexes tuples by the layout they actually have. ([#925])
- **`get-else` off a joined entity variable binds its default again instead of dropping the row** — `get-else` is total: an entity lacking the attribute contributes a row carrying the supplied default. That holds when the entity variable also carries an ordinary pattern (`[?e :name ?n] [(get-else $ ?e :nick "none") ?v]`), because the optional scan then fuses into that entity's group as an optional *merge*, which defaults on a lookup miss. But when the variable's **only** pattern is the `get-else` — it was bound by a sibling clause, `[?stmt :stmt/src ?si] [(get-else $ ?si :src/at ::absent) ?at]`, or by a *prior* `get-else` — the optional scan formed a group of its own, and the fused path joined that group to its producer by probing the consumer's scan field: an **inner** join, which silently dropped exactly the rows the default is for. No exception; the planner returned a strict subset of the relational engine's answer. A related shape was wrong on **both** engines: when *every* pattern on a variable is optional (two `get-else`s on the same entity), the group had no scan that may drive it, so whichever optional scan was chosen as the driver walked its own attribute's index — an entity lacking that attribute was never visited and its row vanished with *both* defaults. Standalone optional scans now stay off the fused path and run as the left-outer `bind-by-fn(get-else)` the relational engine already used for the `:in`-bound shape ([#884]), and an all-optional group is no longer assembled into an entity group at all. The rule that an optional scan may never *drive* a group's scan is now enforced on the one path that skipped it — a group admitting no valid scan/merge partitioning at all (two variable-attribute patterns) fell back to plain cost order — and asserted where fusability is decided. Queries whose `get-else` fuses as an optional merge, the common `[?e :name ?n] [(get-else $ ?e :nick "x") ?v]` shape, keep the fused path; the shapes that moved to the relational engine cost about 2.3x on a 20k-row measurement. ([#920], [#923])
- **A recursive rule whose self-call *transforms* a caller-supplied argument now computes its whole relation** — a head variable that no rule body binds takes its value from the call site (the pass-through mechanism), so the fixpoint's accumulator holds exactly the one value the caller passed. When a self-call passes a *different* value there — `(reachable ?head ?prev ?b2)` where `?b2` is `(dec ?budget)` — the lookup asked the accumulator for a value it was never filled with, so the recursion advanced **at most one level whatever the data**, and returned a silent subset. A budget/fuel-bounded traversal therefore returned only its starting point. Such a variable is now treated as **demand**: the call site supplies the first value, each lookup contributes the next, and the base cases are re-seeded per demanded value — the magic-set reading of a rule that is not range-restricted, and the only sound bottom-up evaluation of one, since its relation is infinite in that argument. Recursive-rule benchmarks got **faster** (demand is a pruning technique), and the fix applies on ClojureScript too. Where nothing bounds the constructed values — no comparison constrains the variable — no bottom-up evaluation can terminate, so the rule is handed to the relational engine, whose top-down search the data bounds; it answers such rules correctly. Both engines' rule evaluation is now also interruptible via `:cancel`, which neither was. ([#919])
- **ClojureScript: a recursive rule whose body has more than one clause returned a row of nils** — tuples reach the recursive-rule projection in two shapes: a one-clause branch body emits array tuples, while a body with *several* clauses takes the fused scan+merge path and builds vectors. The JVM projection dispatched on the shape; the ClojureScript one always used `aget`, which on a persistent vector is `undefined` rather than an error — so every head variable projected to `nil` and `(reaches ?a ?b)` answered `[[nil nil]]` instead of its relation. Silent, and on the engine that is the **default** in ClojureScript. The trigger is the clause count, not the encoding: a reified edge (`[?e :edge/from ?x] [?e :edge/to ?y]`) and two unrelated clauses fail identically, while the one-clause form was always correct — which is why it went unnoticed. Three sites shared the asymmetry, including the projection that fills the fixpoint's accumulator. ([#917])
- **`min`/`max` over a string attribute in a columnar secondary index return the value, not an internal code** — the Stratum columnar aggregate bridge dictionary-encodes string columns, and dictionary codes are assigned in first-seen order, so `(min ?dept)` over a `:stratum`-backed attribute answered with the code of the first value encountered — the wrong value *and* the wrong type (a double). Stratum now derives the lexicographic order at query time for exactly the columns a query aggregates, so the answer is the real extreme regardless of how the column was ingested (bulk, appended, or index-backed), and no column is refused for its encoding. `count`/`count-distinct` were always exact (the dictionary is a bijection) and are unchanged, as are all numeric aggregates. Requires stratum 0.3.77, which this pins. ([#916])
- **A recursive rule no longer inherits its caller's relations** — a rule's fixpoint computes the rule's whole relation independently of the call site (the caller joins on the output variables afterwards), but the evaluator kept any caller relation all of whose variables were head variables. On the recursive path a branch is renamed to the rule's **own declared** head variables — not to the call arguments, which may be constants — so those names are *internal*, and any caller variable spelled like one was captured as if it were the same variable. The call site need not even mention it: `[?x :sym "a"] (r ?p ?q)` against `[(r ?x ?y) …]` collides on the declaration's `?x`. Such a relation was hash-joined into the **base** branch, restricting the **accumulator** rather than merely the search, and that produced three different wrong answers from one mechanism: a right-recursive body looking up its second hop found the accumulator empty and the fixpoint stopped after one hop, returning a strict **subset** with no error (`a→b→c→d` gave `#{b}` instead of `#{b c d}`); a caller relation over **two** head-variable names joined the rule's whole relation against unrelated values so the rule returned **nothing**; and because a call's result relation is itself spelled with head-variable names, a **second call site** inherited the first call's answers — `(r ?x ?y) (s ?x ?b)` degenerated `s` into `r ⋈ s`. Renaming the caller's variables made the same queries correct, which is why this hid: existing rule tests happen to spell the caller differently or pass a ground argument. Branch bodies now start from an empty relation set, and — the plan-time half of the same capture — are no longer *planned* believing the outer scope's variables are bound either: a body whose function op referenced a head variable spelled like an outer one had that op cost-ordered ahead of the pattern that binds it, which the inherited relations used to mask. A branch is now planned believing only the head variables the call site actually supplies, so head variables a body cannot bind are still passed through as before ([#897]), and demand-restricting the accumulator remains available through magic-set propagation, which derives its demand from the rule rather than the caller. ([#911], [#915])
- **A repeated variable is now unified inside nested scopes and rule bodies** — `[?a :e ?a]` is a self-join wherever the clause sits, but normalisation reached only top-level `:where` patterns and plain `not` bodies. `not-join` / `or` / `or-join` bodies were excluded because the planner pushed an outer variable into the index bounds as a literal, so an injected equality made the negation stop excluding anything — a pre-existing fault, since fixed, which unblocks them. A rewritten `or` / `or-join` **branch** is kept as one form, because every element after the declared variable vector is a separate alternative and setting the equality beside the pattern would turn one conjunctive branch into two disjuncts; a plain `or` is promoted to `or-join` over the branch's original free variables, since every branch of an `or` must bind the same ones. **Rule bodies** matter most: rules arrive as the argument bound to `%` and never appear in `:where`, so normalising the query alone could not reach them — and it is the one scope where *both* engines answered wrongly, meaning no differential test could have flagged it. Rule *heads* are left alone; a repeated variable there constrains the caller's arguments. ([#913])
- **An entity group naming one attribute twice returns its rows again** — the sorted merge advances one cursor per *attribute*, in attribute order, so two clauses on the same attribute collapsed onto a single cursor and the group yielded nothing: `[?a :p ?x] [?a :p ?y] [?a :qq ?x]` over a `:db.cardinality/one` attribute answered `#{}`. Only card-one attributes reach that walk, which is why the shape looks fine with card-many. Such a group now takes the declaration-order per-cursor path, where every clause has its own cursor; groups without a repeated attribute keep the sorted walk. ([#913])
- **History queries: a clause sharing a variable with the scan is re-checked for every version** — the history fast path walks one forward cursor over the temporal index for the whole scan, so when an entity contributes several scan datoms — over `d/history` it always does, one per version — it materialized the second clause's matches into a replay buffer once and replayed them for the entity's remaining versions. The buffer is a function of the entity only, which is sound while the second clause is independent, but a clause sharing a variable with the scan clause has to be matched against the scan **datom**, and that changes from version to version. So the *first* version's matches were frozen and replayed for the rest: `[?e :a ?x ?t] [?e :b ?y ?t]` (shared transaction variable) lost every row belonging to a later transaction, and `[?e :a ?x ?t] [?e :b ?x ?u]` (shared value variable) *invented* rows pairing a value with the first version's transactions. Only history/as-of queries were affected — the current-db paths never replay — and the reference engine was correct throughout. The buffer now holds the entity's raw version list and re-applies the equality per scan datom whenever an obligation reads the scan datom; the common independent-clause join (`[?e :name ?n] [?e :age ?a]` over history) keeps the pre-filtered single-pass buffer unchanged. ([#913])
- **A predicate comparing two variables is no longer pushed into the index as a bound** — the pushdown analysis treated an already-bound variable as if it were a constant and wrote the *symbol itself* into the index bounds. An AVET slice from `?y` to `?y` matches nothing, so `[:find ?x :in $ [?y ...] :where [?x :e ?v] [(= ?y ?v)]]` returned **empty**; inside a negation the same mechanism made `(not-join [?a] [?a :e ?b] [(= ?a ?b)])` **stop excluding anything** and `(or-join [?a] (and [?a :e ?b] [(= ?a ?b)]))` match nothing; and with a range operator it **threw** `class clojure.lang.Symbol cannot be cast to class java.lang.Number`. Such a predicate is now declined for pushdown and evaluated normally. No optimization is lost: a variable bound to a single value is folded into the clause as a constant before planning, so `[(> ?s ?min)]` with a scalar `:in` binding still reaches the index — a variable that survives to the pushdown analysis holds a different value per row, which is precisely what an index bound cannot express. ([#912])
- **A variable repeated inside one clause is a self-join again** — `[?a :e ?a]` asks for entities that link to *themselves*, but every occurrence of a variable was treated as a slot to bind rather than, after the first, a constraint. Both engines answered wrongly and **differently**: the planner projected the entity position, the reference engine the value position (its variable map is built with `into`, so a repeated name collapses last-wins), which is why differential testing could never flag it — neither engine could serve as the other's oracle. Queries are now normalised before planning so a repeated occurrence becomes a fresh variable plus an explicit equality, at the single seam shared by `q`, `query-stats` and `explain`; a query with no repeated variable is returned unchanged (identical object), so plan and result caches are untouched. Applies to every position — entity/attribute/value/tx, four- and five-element patterns — and correctly leaves repeated arguments in function and predicate clauses alone, since `[(+ ?a ?a) ?y]` is not a self-join. Rule bodies and `not-join` / `or` / `or-join` bodies were excluded at first and are covered by the follow-up below. ([#912])
- **A variable shared by two merge clauses of one entity group is enforced** — the fused scan tested a merge's value against the *scan clause* only, so with `[?a :e ?b] [?a :f ?b] [?a :f ?c]` the two merges never compared their `?b` and the query returned rows where the two attributes hold different values. This was wrong on **every** planner path — direct, relation, columnar and pull — because they share the group scan, so it could not have been fixed by declining the fused path. The two booleans become an integer naming the binding slot each occurrence must equal, assigned in one left-to-right walk, so the first occurrence binds and every later one constrains, whether its partner is the scan or another merge; the common no-sharing case short-circuits on an integer compare and the hot loop stays allocation-free. The same change fixes a **column misalignment** on the relation path — a repeated value variable consumed a tuple slot but no output index, so every later column read one slot early and returned a *different attribute's value* — and a matching gap for transaction variables. ([#912])
- **Planner: a cyclic join between entity groups no longer drops the equalities it cannot enforce** — the fused direct path joins each consumer group to ONE producer group on ONE probe variable, so a query whose groups are connected by more than that had the surplus equalities silently discarded. `[:find ?a ?b :where [?a :e ?b] [?b :e ?a]]` (two groups sharing *two* variables) returned extra tuples, and `[:find ?a ?b ?c :where [?a :e ?b] [?b :e ?c] [?c :e ?a]]` (a group sharing variables with *two* earlier groups) additionally emitted a **nil column**, because the emitter found no source for the unjoined variable and filled in `[:const nil]`. The base engine always answered correctly. Worse, which of the two you hit depended on the **names of the variables**: the probe variable was `(first probe-vars)` off a hash-set, so `[?a :e ?x] [?a :f ?y] [?b :f ?x] [?b :e ?y]` took the fused path and answered wrongly while the same query spelled with `?u`/`?w` fell to the Relation engine and answered correctly — the 4-cycle was right for exactly half of 300 variable namings. Such plans are now declined up front and run on the Relation engine, which enforces every equality. The check is exact rather than a "looks cyclic" heuristic, so a producer feeding several consumers on distinct variables (the multi-consumer star) stays fused: a brute-force sweep of all 2- and 3-pattern queries over four variables and two ref attributes found that every plan it declines is one the fused path answered wrongly, so no correct query loses the fast path. ([#912])
- **Planner: a recursive rule that threads a caller-supplied parameter no longer throws** — a rule whose head takes a parameter its body never binds, e.g. `[(reachable ?anchor ?eps ?n) …base case, no ?eps…]` plus `[(reachable ?anchor ?eps ?o) … [(contains? ?eps ?ep)] (reachable ?anchor ?eps ?s)]` called with the edge set from `:in`, threw a `NullPointerException` from the fixpoint's dedup step (`rel-dedup-into!`) under the planner while the base engine answered correctly. `?eps` is not range-restricted, so its only possible value is the one the call site passed: the base engine gets that for free by renaming head vars to the **call args**, whereas the planner renames to the rule's own head vars (so a constant call-arg can be filtered after the fixpoint instead of restricting the accumulator) — leaving the parameter bound by nobody, the branch relation missing that column, and the dedup step dereferencing a `nil` index. The planner now marks, per branch, the head vars that branch's body cannot bind, and binds them at the call site from a constant argument, a `:in`-pinned value, or the outer relation's column — so the value reaches the body's own predicates too, not just the result tuple. When the caller has no binding either, the rule goes to the relational engine rather than inventing one. Recursive rules without such a parameter are untouched. Regressed when the planner became the default in 0.8.1705 ([#844]); reported with a minimal repro in [#897]. ([#899])
- **Planner: a `not-join` whose join vars come from `:in` no longer throws** — `(not-join [?s ?P] …)` with `?P` supplied as a scalar `:in` argument threw a `NullPointerException` out of the fused direct path. Scalar `:in` bindings are constants, not columns of the wide result tuple, so the anti-join post-filter found no slot for `?P` and cast a `nil` index; the base engine (and `DATAHIKE_QUERY_PLANNER=false`) always returned the right answer. The post-filter now takes such a join var's probe value from the constant map, and a join var that the fused path could not read at all — one bound by a function, which runs *after* the anti-join — makes the plan fall back to the Relation engine instead. A join var the negation never binds is also no longer keyed on (it constrains nothing, and keying on it silently matched no rows). Both sides of the anti-join are now checked up front: the sub-plan runs with no outer bindings, so it must *bind* every join var itself — one it merely reads, as `(not-join [?e ?a] [?e :color ?c] [(< ?a 25)])` reads `?a`, came back unbound, left the negation relation empty and silently excluded **nothing**. Those plans go to the Relation engine, which threads the outer context in. ([#905])
- **Planner: a negation that shares no variable with the rest of the query is a gate, not a Cartesian component** — `[?e :name ?n] (not-join [?age] [?e2 :age ?age])` with `?age` from `:in` raised `Query for unknown vars: [?e2]` under the planner; the base engine answers correctly (empty when the negation's body has a solution, a no-op when it has none). The Cartesian-split pass rooted the negation as its own component and then had to give that component's sub-query a `:find` var — but a negation *binds* nothing, so it could only offer a var local to its own body. Negations whose vars nothing in the query produces now attach to the primary component as global gates, a not-join's connectivity is its declared join vars only (its other vars are local to the negation, and a same-named var outside is a different var), and a component's `:vars` is restricted to what it can actually project. Relatedly, the planner's "insufficient bindings" check now counts scalar `:in` vars as bound, matching the base engine's `ctx-bound-vars` — it folds their values into the clauses but that fold never reaches a `not-join`'s declared var vector. The same scoping rule applies to **`or-join`**, which raised the identical error for a branch-local variable (`(or-join [?z] [?z :age ?local] [?z :color ?local])`) — only declared join vars correlate a sub-expression with the query around it. ([#903])
- **A negation whose variables are all `:in` constants constrains again** — supply every var a negation mentions through `:in` and the fold makes its body fully ground, turning the clause into a *boolean* over every row. Three places lost that, in three different ways: the base engine reduced `hash-join` over zero relations (an `ArityException`) when such a negation came first in the clause order and nothing had been bound into a relation yet; the temporal fused scan emits one tuple per emitted var, so a column-less group produced nothing whether or not its datoms existed and `(not [?e :tag :red])` **failed to exclude under `as-of` / `history`** while excluding correctly on the current db; and `not-join` limited the negation to its join vars, which discards a relation with no such column, so `(not-join [?e] [?e :nick _])` with `?e` from `:in` **silently stopped constraining anything**. ([#905])
- **A find variable bound by `:in` no longer crashes a Cartesian-split query, and lookup refs are reported back consistently** — `[:find ?e :in $ ?e :where [?e :name ?n] [?e :tag ?t]]` threw a `NullPointerException`: `?e` is a constant, which is also why the two patterns no longer share a free var and fall into disjoint components, and the split path projected results by looking each find var up in the merged tuple — where a constant appears in no component at all. It now takes the value from the constant. Relatedly, an `:in` binding written as a **lookup ref** is reported as written on every path, not just some: the fused path applied no reverse mapping (returning a bare entity id), and a *scalar* lookup ref had no reverse mapping built for it at all, because only relation bindings were scanned for one. ([#903])
- **`get-else` / `get-some` accept a lookup ref as their entity** — every other entity position in a query does. These passed theirs straight to the index search, which cast it to a number: a `ClassCastException` on **both** engines for a literal `[(get-else $ [:uid "u1"] :attr d) ?v]`, and on the base engine for an entity arriving as a scalar `:in` lookup-ref binding. ([#903])
- **Planner: `(not [?e :attr ?v])` is only an anti-scan while `?v` is local to the negation** — a single-pattern `not` folds into its entity group as an anti-merge, which keeps the entity and drops everything else: the clause becomes "?e has no `:attr` datom". That is what it means only while `?v` belongs to the negation. Bind `?v` outside — `:in [?v ...]`, another clause, a `ground`, a rule argument — and the clause means "?e has no `:attr` valued `?v`", a per-binding test the fused merge cannot express. The merge also wrote no column for `?v` though the group advertised one, so the all-nil column annihilated the join against the outer binding and **every such query returned `#{}`** (an NPE under `d/history` / `d/as-of`). The fold now requires the negated pattern's non-entity vars to be local; everything else takes the general negation path. ([#904])
- **A recursive rule whose recursion walks a different edge than its base case no longer loses answers** — two fast paths for recursive rules assumed the rule is a linear transitive closure, where the base case and the recursive step traverse the *same* relation. `[(sc ?a ?b) [?a :city ?b]]` + `[(sc ?a ?b) [?a :follows ?t] (sc ?t ?b)]` breaks that: the base case yields city *names* while the recursion walks `:follows` between entities. Magic-set demand is harvested from the derived head tuples at the head's other position, so it was seeded with strings, matched nothing, and the fixpoint terminated with answers still underived — `(sc 1 ?b)` returned **nothing** where the base engine returned every reachable city. The delta-driven expansion shortcut made the same assumption in the other direction, reverse-scanning the *base* attribute for a recursive step that navigates another one: `[(p ?a ?b) [?a :follows ?b]]` + `[(p ?a ?b) [?a :knows ?x] (p ?x ?b)]` silently replaced the `:knows` step with a `:follows` lookup, dropping every answer that needed the recursion — and that one bit with **no ground argument at all**. Both now require the recursive step, restated in the base case's vocabulary, to be one of the base branches — compared structurally, so a reified edge (`[?r :edge/from ?a] [?r :edge/to ?b]`) still qualifies. The two gates take different strengths of it: magic-set demand only needs the step's edges to be *among* the base case's (so a filtered traversal keeps its fast path), while the delta-driven shortcut, which *replaces* the step, needs equality. A rule that cannot be proven takes the plain semi-naive fixpoint, which assumes nothing about the rule's shape. ([#908])
- **Aggregates: `variance` and `stddev` are the population statistic on every path, and the central-tendency aggregates are real-valued** — the columnar (stratum) fast path claimed these aggregates by *name*, but computed the sample estimator (÷n−1) where the reference implementation computes the population one (÷n): the same query answered `82.667` or `62` depending on whether a covering secondary index happened to exist, and a one-element group came back `##NaN` instead of `0.0`. A query's answer set *is* the population — it is not a sample drawn from a larger one — so ÷n is the definition, it matches Datomic, and it keeps the aggregate total. `avg` and `median` now return doubles even when the division is exact, and median does so for an odd count too, so the result type does not depend on how many rows happened to match; `sum`/`min`/`max` still preserve the column's own type. **Note a deliberate divergence from Datomic**, which truncates an even-count median to the inputs' type (`2` for `[1 2 3 4]`): a median is real-valued in general, truncating it would be inconsistent with `avg` (which Datomic itself returns as a double), and a columnar delegate computing in doubles could not answer it. A shared contract table is now asserted against the planner, the reference engine, and the columnar delegate — including a check that the delegate actually runs, since a fast path that quietly declines makes such a comparison pass by running the reference twice. Other columnar-vs-reference divergences remain open (duplicate projections, non-numeric `min`/`max`, untyped attributes, `min`/`max` with a count argument). ([#908])
- **Lookup refs in `:in` bindings resolve per value and per variable, not per query** — resolution was gated on the *shape* of the first tuple of each binding, which broke three ways. A lookup ref anywhere but row 0 of a collection binding was left as a raw vector, joined against entity ids, matched nothing, and that row **silently vanished** (`:in [?e ...]` with `[103 [:uid "u100"]]`). Any second `:in` source disabled resolution for the whole query — including variables that only ever touch `$` — with the same silent outcome. And a value that merely *looks* like a lookup ref (`[:limit 5]`, `[:db/ident :name]` — two-element keyword-led vectors are ordinary data) was passed to entity resolution, which **raised** for a non-unique attribute and killed the query. The schema now decides, per value: only an attribute marked `:db/unique` resolves, every tuple is examined rather than the first, and a second source suppresses resolution only for the variables a foreign source actually reads — where "reads" counts a source appearing anywhere in a clause, since `get-else`, `missing?` and a nested `q` all take theirs as an *argument* rather than in head position. When the query has rules, whose bodies never appear in `:where`, resolution is skipped entirely rather than guessed at. ([#908])
- **Planner: a recursive rule called with its ground argument on the OUTPUT side returned nothing** — `(reach ?a 104)` — "who reaches 104" rather than "what does 104 reach". The magic-set (demand) seeding fed the ground value into the EAVT **entity** slot, which is the right direction only when the ground argument is the rule's input: it looked up the target's *outgoing* edges and, finding none, seeded an empty relation, so the fixpoint died at iteration 0. The point-lookup seed is now restricted to a ground input argument; the other direction uses the general demand-restricted base evaluation, whose docstring already named this hazard. ([#905])
- **Planner: a source-prefixed pattern no longer picks its index from the wrong database's schema** — `[$2 ?e :name "x"]` is planned against the primary db (which is also what the plan cache keys on), so index selection read `:name`'s indexed-ness from `$`. Unique there and not indexed on `$2`, the scan was planned for `:avet`, read an index that source does not populate for that attribute, and returned **nothing**. Scans carrying a `:source` now assume the weakest schema — no AVET, no uniqueness, cardinality-many — which is valid against any source; multi-source scans are off the fused path regardless. ([#904])
- **Planner: `get-else` on a ground entity returns its default again** — `[(get-else $ 101 :nick "none") ?v]`, literal or via an `:in`-bound entity, produced **no row at all** on a miss instead of the default. The planner recognizes `get-else` as a fused optional scan, but with no entity var that scan is standalone rather than an entity-group merge, and only the merge path implements the left-outer semantics. A ground entity now falls through to the generic function path, which defaults exactly like the base engine — the same fallback a variable or nil default already takes. ([#904])
- **Planner: a relation with no columns carries a truth value, and both readers of it were guessing — in opposite directions** — when the constant fold consumes a sub-expression's last free variable, what remains is a *boolean*: a relation with no columns, true if it has a tuple and false if it does not. Two places threw that distinction away. `(or-join [?E] [?E :tag :green])` with `?E` supplied through `:in` folds to the fully-ground `[101 :tag :green]`; `rel/limit-rel` maps both outcomes to `nil`, the branch was dropped as "not applicable", and an **unsatisfied** branch silently made the whole disjunction **true** — extra rows in the answer, and an `ArityException` from `(reduce hash-join [])` when the branch was a rule call. Symmetrically, a query whose every variable comes from `:in` (`[:find ?e . :in $ ?e :where [?e :name _]]`) leaves a group with no free var: the fused scan emits one tuple per emitted var, so with none it emitted nothing whether or not the datom existed, and a satisfied existence test read as **false** — `nil` instead of the entity, for every find spec except a bare `:find ?e`. Disjunction branches now distinguish satisfied from unsatisfied when they have no column (and an all-false disjunction annihilates the context instead of passing every row), and ground-only plans go to the Relation engine, which represents the satisfied case as one empty tuple. ([#905])
- **Planner: clause-binding validation moved ahead of the constant fold, where it can still see what the user wrote** — two engine divergences with one cause. `(not [?e2 :age ?age])` with `?age` supplied through `:in` raised *"Insufficient bindings"* under the planner while the base engine answered it: the planner folds a scalar `:in` value into the clause bodies, and a plain `not` — unlike `not-join` — has no declared var vector to keep the var alive, so by planning time the negation read as having nothing bound. The check cannot be repaired after the fold, because plans are cached on the post-fold clauses: `(not [?e :age ?x])` with `?x`=10 and `(not [?e :age 10])` with an unused `?x` in `:in` produce the same cache key and yet one is legal and the other must raise. The check now runs once, before the fold, on the clauses as written, applying the contract the base engine's fixpoint resolver converges to — a predicate needs every arg var bindable, a negation needs one. The same pass closes the opposite failure: `[?e :name ?n] [(> ?x 1)]`, a predicate over a variable nothing can bind, **silently returned `#{}`** (the executors hand the predicate a `nil`, the resulting exception is swallowed as "false", and every row is filtered away) where the base engine raises. Silently dropping an unresolvable clause is what produced #814 and #815; both engines now raise. `lower`'s remaining check is narrowed to what it can still judge post-fold — negation *ordering* — which also un-rejects `(or …)` or a rule call followed by `(not …)`. ([#903])
- **ClojureScript: `:db.type/bigdec` accepts a real decimal instead of rejecting everything** — the cljs spec was `(complement any?)`, a placeholder that rejected *every* value, so a browser datahike could not store a `:db.type/bigdec` attribute at all. cljs decimal values are fress `Bigdec` (unscaled `js/BigInt` + scale) — the canonical value the Fressian **BIGDEC (0xC7)** reader/writer round-trips (default, dependency-free in fress ≥ 0.4.317) — so the spec now recognises it via `fress.impl.bigdec/bigdec?`. fress arrives transitively via konserve (≥ 0.9.363), the same way datahike already consumes `fress.api`; no direct fress dependency is added. A node-test round-trips a stored `Bigdec` unchanged. The JVM (`decimal?`) is untouched. ([#895])
- **Planner: `get-else` with a VARIABLE default resolves the binding, not the symbol** — `[(get-else $ ?e :attr ?d) ?v]` where `?d` is a bound variable (e.g. defaulting a value to another attribute pulled in an earlier clause) returned the raw symbol `'?d` under the planner instead of `?d`'s bound value. The planner recognizes `get-else` as a fused optional scan and plants its default into result tuples **verbatim** — correct only for a compile-time constant; a variable default leaked as the literal symbol, while the base engine (resolving the argument through `-call-fn`) returned the bound value, so the two engines diverged and downstream code doing arithmetic/date math on the result crashed on the symbol. A variable default now falls through to the generic `LBind` function path — the same fallback a `nil` default already takes — which resolves it per-row exactly like the base engine; a constant default keeps the fused optional-scan optimization. Base engine was always correct; a `.cljc` regression pins engine parity. Surfaced on ClojureScript by kontor's bitemporal balance reads (valid-from defaulting to the transaction's `:db/txInstant`). ([#888])
- **Planner: a predicate on a join-eliminated variable no longer reads a foreign slot** — `[?p :code ?c] [(.startsWith ^String ?c "X")] [?b :parent ?p]` with `:find ?b` threw `Long.startsWith` under the planner; with a numeric predicate (`[(< 50 ?n)]`) the same shape returned **wrong results silently**. The fused direct path hoisted the first scan's attached predicate into post-processing — which indexes result tuples by the union of all group variables — but sent that scan down the collect-only producer path, which contributes no columns: the predicate then read the *consumer's* tuple layout, resolving `?c` to a join entity id. A producer whose columns post-ops need now materializes its tuples (probe-map path), so the predicate filters the actual values — before the join, where it also shrinks the probe set. Base engine was always correct; regression pins cover the throwing, silent-numeric, and control shapes. Surfaced by kontor's per-country tax-provider tests. ([#887])
- **GC clock correctness — write stamps and collection cutoffs share one monotonic source** — the sweep's safety argument ("every object a guarded write sequence produces carries a `last-write` ≥ the sequence's safe-point") compared timestamps from **two independent wall-clock reads** (datahike's gc-guard and konserve's write stamping) and silently assumed machine clocks are monotonic. They are not: an NTP step-back, VM suspend/resume or manual clock set inside the guard window could stamp a *live* mid-flush object before its cutoff, and the sweep would delete it — dangling pointers on the next cold read. konserve's `:last-write` is now a **monotone clock** (`max(wall-clock, previous-stamp)` — never retreats, reads as true wall time with zero drift under any write rate; deliberately non-strict, since a `+1`-per-stamp clock would outrun physical time above 1000 writes/second and stall collection after restarts), and every collector-side clock read — the gc-guard safe-point, `gc-storage!`'s cutoff, background-GC's retention boundary, online-GC's freed-address stamps and grace cutoff — reads the *same source*, making happens-before literal in the stamps instead of an assumption. Same-millisecond ties remain possible and are fail-safe — the sweep spares equality, retaining garbage one extra cycle at worst, never deleting a live object. Requires konserve ≥ 0.9.362 (replikativ/konserve#156). Single-process writers+collector, as before ([#879]). ([#885])
- **Planner no longer leaks a nested subquery literal's variables into the outer scope — and unresolvable clauses now raise on both engines** — a query chaining `[(datahike.api/q [:find ?p …] $a) ?v] [(count ?v) ?n] [(= 0 ?n) ?m]` returned `nil` under the planner where the base engine returns the value: the planner's recursive argument walk surfaced the literal's lexically-scoped `?p` as an outer-scope *input* no producer could ever bind, so ordering emitted the chain in arbitrary order and execution silently dropped the unrunnable clauses. The dual leak was worse — the ordering accumulator marked the literal's `?p` as *bound*, so a later consumer of a **real** outer `?p` could be ordered before `?p`'s actual producer and silently dropped, yielding wrong nil-padded rows. Both directions are fixed at every site (ordering, replan, direct-path eligibility, predicate gating): input vars come from a walk that treats data literals as opaque, and produced vars come from the binding form. Underneath sat a lost invariant: #814 guarded the executor against a function clause running with unbound inputs by *silently dropping it*; #815 removed the guard as "structurally unreachable" — a premise the ordering fallbacks never satisfied — after which the nil *wiped the whole context*. The invariant is now executable instead of prose: every function delegate raises the base engine's **"Cannot resolve any more clauses"**, unknown plan ops raise instead of silently skipping the constraint, and `query-engine-parity-test` pins engine agreement. Surfaced by kontor's datalog integrity invariants. ([#883])
- **Nested expression forms in function/predicate arguments are rejected** — `[(and (= ?x 999) (some? ?x)) ?out]` never meant what it reads as: arguments are resolved *flat* (only top-level `?var` symbols are substituted), so the inner comparisons were passed as literal lists and `?out` was bound to a truthy list regardless of `?x` — on **both** engines, silently. Such clauses now raise at clause-processing time with a pointer to the fix (bind each sub-expression in its own clause). `(quote x)` is the one seq form allowed, and it now actually works: the argument resolvers unwrap it to its constant, so `[(contains? '(:a :b) ?x)]` compares against the collection instead of the literal `(quote …)` list. **Breaking** for queries that relied on the truthy-literal accident — those were computing garbage. ([#883])
- **Schema changes are validated on the RESULTING state — the raw-datom bypass is closed** — schema-transition rules (`find-invalid-schema-updates`, completeness) only ran on the entity-map transaction path, so `[:db/add <attr> <schema-prop> <v>]` vectors bypassed them entirely: retroactive `:db/unique` over duplicates was accepted (upsert then *created a third entity* with the "unique" value; lookup-refs resolved arbitrarily), `:db/valueType` changes over existing data poisoned the index with mixed types whose comparison failures are silently swallowed, and cardinality `many→one` narrowing — accepted on **both** paths — left entities where `q` returned two values, `pull` one, and `d/entity` crashed. Validation now runs once at the end of the transaction loop on every *changed schema entry's resulting state* (the same deferred-chokepoint discipline as the store-ref `key-bearing-misuse` guard and the cross-tx valid-time check), uniformly over both paths, retracts and any datom order, with data-backed rules: `:db/valueType`/tuple-definition changes, entry removal, `:db/index` enablement and `:db/unique` addition require the attribute to be **unused** (retroactive uniqueness/indexing is unenforceable — pre-existing datoms are absent from AVET, which the constraint check consults); `many→one` requires no entity to hold multiple values; composite `:db/tupleAttrs` must not reference attributes defined as cardinality-many or as tuples (undeclared references keep their nil-slot semantics). **Breaking** for transactions that relied on the bypass — they were corrupting state. ([#883])
- **`:search-cache-size` works again — and defaults to off** — the per-snapshot datom search cache had been gated on `:cache-size`, a config key that stopped existing when #503 (Nov 2022) renamed the knob to `:search-cache-size` without updating the reader: the cache was silently dead for three years while the knob stayed spec'd, documented and env-configurable. The gate and threshold now read the real key, and the cache key is scoped to store + branch + snapshot (the bare additive `:hash` could collide across databases). Default is explicitly `0`: benchmarks show the cache *hurts* the default memory/PSS setup (~40% slower repeated entity access — LRU bookkeeping costs more than a PSS lookup) and helps lazy-loading stores like `:file` (~15%); opt in per database where it pays. A test now pins the config-key ↔ reader wiring. ([#883])
- **Planner: card-many attributes survive sharing a group with `get-else`, and projected-away card-many values no longer duplicate result tuples** — two pre-existing direct-path bugs found by the new generative differential test (see below). (1) A scan group containing an optional (`get-else`) merge was routed to the per-cursor merge pipeline, which does a single `lookupGE` per merge — card-ONE semantics — so a card-many attribute in the same group silently yielded only its first value (`[?e :name ?n] [?e :tag ?t] [(get-else $ ?e :nick "none") ?v]` lost `[100 :red]`). Mixed groups now route to the card-many merge, which learned to emit optional defaults on card-one misses. (2) With a card-many attribute as the *driving* scan and its value var projected away (`:find [?e]`), the dedup-strategy selector missed the duplicate projections and took the no-dedup fast path — the returned "set" contained the same tuple twice. The selector now recognizes card-many driving scans with projected-away value vars. ([#883])
- **Planner: sorted-merge no longer truncates a card-many DRIVING scan; columnar aggregates deduplicate and never return row indices** — three more pre-existing wrong-results bugs found by widening the generative grammar (stacked modifiers, clause-order permutation, aggregates, temporal wrappers) and sweeping 30k seeds. (1) When clause order promoted a card-many attribute to the driving scan (`[(some? ?n)] [?e :tag ?t] [?e :name ?n]`), the sorted-merge pipeline advanced per entity and emitted only the FIRST value; the pipeline selector now requires a card-one driver (card-many drivers use the per-cursor merge, which runs per scan datom). (2) The columnar aggregate bridge aggregated the fused scan's wide, UNDEDUPLICATED rows — `[:find (count ?e) …]` over two clauses returned the row count (10) instead of the entity count (4), and grouped counts/sums were inflated the same way; it now projects to the find-tuple space and deduplicates first, exactly like the relation engine. (3) Value aggregates (`min`/`max`/…) over non-numeric columns returned the engine's argmin-style ROW INDICES as values (`[:find ?e (min ?n)]` yielded `0,1,2…` instead of names); non-numeric value aggregates now fall through to the relation path. After the fixes a 30,000-seed differential sweep over the widened grammar finds zero divergences. ([#883])
- **Generative differential testing** — new `query-differential-test` generates seeded random query shapes (patterns, predicates, fn chains, get-else, not/or, card-many, refs) and asserts the planner agrees with the base engine on every one; a fixed seed keeps CI deterministic and cheap (~100 cases, ~1.5s), `DATAHIKE_DIFF_CASES=5000` fuzzes deeper locally with automatic shrinking. It found both bugs above within its first 250 generated cases. ([#883])
- **Planner: `get-else` over a named source keeps left-outer semantics** — `[$data ?e :name ?n] [(get-else $data ?e :nick "none") ?v]` silently dropped the entities the default is *for*: `LOptionalScan` discarded get-else's source argument, so the optional scan could not fuse with its sibling `$data` scan and ran standalone on the plain scan path — an inner join. It only ever worked on the default `$` source, where fusing turns it into an optional *merge*. The source is now carried through (named-source optional scans fuse again), and a genuinely standalone optional scan — e.g. its entity var bound by an `:in` collection, previously broken on the default source too — routes through the left-outer `bind-by-fn` path naming the op's actual source. ([#883], [#884])
- **`d/explain` reports the path a query actually takes** — it resolved only the `'$` source (NPE for named-source queries like `:in $data`), rebuilt a fresh plan (which could diverge from the cached plan execution uses), and printed `engine: planned` unconditionally — even for queries that execute on the legacy engine, split into cartesian components, or take the direct/columnar fast paths. It now resolves the database exactly like execution, shows the same cached plan, and reports the dispatch path (`legacy` / `cartesian-split` / `direct` / `columnar-aggregate` / `relation`). ([#883])
- **A concurrent collection no longer deletes the objects of a commit that is mid-flush** — `gc-storage!` captured `now`, marked from the branch heads, and swept every unreachable object written before `now`. But a commit writes every value the new head references and only *then* flips the head (the barrier invariant). Inside that window its objects are on disk, named by nothing, and **already older than `now`** — so a collection that started mid-flush classified them as garbage and deleted them, after which the head landed pointing at deleted objects. The next cold read threw `Node not found in storage`; a swept `schema-meta` was worse still, because `stored->db` falls back to the inline schema and loses the stored one *silently*. The previous release documented the opposite ("anything a concurrent commit writes is spared"): the argument holds for a commit that *starts* during a collection, and is false for one that was already in flight. Both entry points were affected — `start-background-gc!` and `d/gc-storage!`, the latter because the writer dispatches it as a background op rather than serializing it. The sweep now stops at the store's **safe point** (`datahike.gc-guard`): the instant before which every written object is either reachable or garbage — `now` when nothing is in flight, and the start of the oldest in-flight write sequence otherwise. `commit!`, `branch!`, `force-branch!` and `create-database` all hold the guard, so it covers the paths that never touch the writer as well. **The collector must run in the same process as the writers**; datahike cannot detect a second process for you, and a collector in one will sweep the first's live commits. ([#879])
- **`force-branch!` wrote its branch head before the values it names** — it published the branch into `:branches` *first*, then wrote the nodes and the head. Since GC builds its whitelist from `:branches`, a mark in that window found a branch whose head object did not exist and contributed nothing for it. Its atomic-multi-key path also passed a **map** to `multi-assoc`, discarding the ordering that lets a konserve-sync subscriber relay a commit in the order it was committed (the same defect fixed for `commit!` in [#875]). Now: values first, head next, `:branches` last — and an ordered batch. `commit!` had a smaller sibling of this bug: on the non-atomic path it *issued* the commit record and the branch-head write concurrently, so the mutable head could land before the immutable record it names, truncating `branch-history` on a crash. It now awaits the record first. ([#879])
- **`delete-database` now actually deletes — and has finished when it returns** — `-delete-database*` ended with `(ks/delete-store (:store config))` inside a `go-try-` **without awaiting it**. konserve's `delete-store` defaults to `{:sync? false}` and the async backends hand back a channel, so the `go-try-` yielded *that channel* as its value: `delete-database` resolved — returning a raw `core.async` channel to the caller — while the store was still being deleted. `(d/delete-database cfg)` followed immediately by `(d/database-exists? cfg)` still reported the database as present, and delete-then-recreate raced its own deletion. **On S3 nothing was deleted at all**, because konserve-s3's own `-delete-store` had the same missing await (konserve-s3#12) — so deleting a database (offboarding a tenant, GDPR erasure) silently did not happen: the objects stayed in the bucket and `database-exists?` kept returning `true`. `delete-database` now awaits the deletion. Requires konserve ≥ 0.9.357, which makes every backend's `-delete-store` honour `:sync?` — `:memory`/`:file` used to return a plain value where the contract promises a channel, and `:tiered` dropped its backend's channel entirely, so a tiered delete over S3 removed nothing (konserve#152). ([#877])
- **Commits are written as an ordered batch — the branch head goes last** — on a store with atomic multi-key writes (`:memory`, IndexedDB) `commit!` built its batch as a **map**: `(into {} pending-kvs)` with the branch head `assoc`'d in alongside the index nodes. A map has no order, so the causal relation the commit depends on — *every node the new head references is written before the head* — was thrown away at that line, and had to be reconstructed downstream by konserve-sync sorting on the *shape of the key* ("keywords are roots, send them last"), a heuristic that is silently wrong for any store whose keys don't fit the guess. The non-atomic path (S3, file, LMDB) never had this problem: it writes the nodes, awaits them, then the head. The batch is now an **ordered sequence with the mutable head last** on both paths, using konserve's ordered `multi-assoc` (sequence order = apply order). That makes the invariant explicit and portable: any prefix of the batch leaves the store consistent — the nodes are written but unreachable (collectable orphans), and the head flips only once everything it references exists — so a torn batch can never produce a head pointing at values that were never written, *without* requiring atomic multi-key writes, which object stores and filesystems cannot provide. A sync subscriber now also applies a commit in the order it was committed, rather than an order guessed back from key shapes. Requires konserve ≥ 0.9.356. *Experimental.* ([#875])
- **Streaming peer no longer exposes a db its indices don't back** — `connect-kabel` published a queryable db the moment the `:db` root arrived (cold path) or was found in the local cache (tiered shortcut); neither checked that the index NODES the root points at were actually present. The cold path was safe only by accident — konserve-sync ships nodes before the head — while the cached shortcut had **no node check at all**, so a peer reconnecting onto a partial cache (a root whose subtree an interrupted sync never finished writing) published a db whose first query walked into an absent node, tripping konserve's sync `-blob-exists?` on an async-only backend (browser, tiered memory+IndexedDB). Exposure now waits for konserve-sync's `:on-complete` — the handshake fully drained — for **both** paths, and the blind cached shortcut is gone; the cached root is merely a pre-fill, never a publish shortcut. The signal is exact: kabel acks a handshake batch only after applying every item in it, and the server sends `handshake-complete` only after that ack, so `:on-complete` arrives strictly after the last node *and* the head have landed. This needed a kabel fix to work at all — `subscribe!` accepted an `:on-handshake-complete` callback and silently dropped it, so the signal could never fire (kabel 0.3.100); a failed subscription now also raises instead of waiting forever on a handshake that will never come. Requires kabel ≥ 0.3.100. *Experimental.* ([#874])
- **Streaming reader's local cache now warms (tiered `:frontend-only`)** — a KabelWriter reader whose store is a tiered `{local, shared}` cache with `:write-policy :frontend-only` (e.g. `{lmdb, s3}` — a local LMDB node cache over the writer's shared S3, which the reader must never write) never populated its local frontend on live commits: konserve-sync's node push was subscribed on the *tiered* store, whose `:frontend-first` `exists?` check falls through to the shared backend — which already holds every content-addressed node — so every pushed node read as "already present" and was skipped, leaving the frontend permanently cold (served only by lazy read-through). The reader now subscribes konserve-sync to the frontend store directly, so streamed commit nodes land in — and existence is checked against — the local cache. Other tiered modes (write-through `{memory, indexeddb}`, where the backend *is* the local durable tier) are unchanged. Requires konserve ≥ 0.9.355 (the `:frontend-only` tiered write policy). *Experimental.* ([#873])
- **`gc-storage!` no longer NPEs on partially-swept lineage** — the mark phase destructured each commit record without a nil check, so a parent already removed by an earlier GC pass with a narrower window (or absent under `:commit-graph? false`) crashed the walk. Missing records now terminate that lineage cleanly. ([#869])
- **Fatal errors no longer hang transacts** — a fatal `Error` (assertion failure, OOM, …) inside the async write pipeline used to hang every in-flight and subsequent `transact` silently: the commit go-block only caught `Exception`, so an escaping `Error` killed the dispatch thread and left the writer parked forever on a silent channel; a dead transaction loop also left its queues open, accepting transacts whose callbacks could never fire. Now `commit!` converts fatal errors at the go boundary, a dying transaction loop closes its queues, and dispatching to a shut-down writer fails immediately with `:writer-shut-down`. Failure semantics are loud-and-safe: callers get the error, the writer shuts down, the store stays at the last good commit (the HEAD flip never happened). ([#867])
- **Commit crash on deep trees after reconnect (`NullPointerException` in `Branch.child`)** — reconnecting to a store and then mutating could leave an index's cached count unknown (persistent-sorted-set defers the subtree-count recomputation); the canonical root write handler then recomputed it on the storage-detached stored copy during the next commit, NPE-ing while materializing lazy children. Hit with deeper trees (small branching factor, or any large index whose SOFT-referenced children were collected under heap pressure) — the commit failed mid-write. Fixed upstream in persistent-sorted-set 0.4.132 (the root write handler serializes the cached count as-is — possibly "unknown" — and readers resolve it lazily with their own storage attached; this also covers ClojureScript, where storage is async). Guarded here by a seeded end-to-end regression test. Found by a diff-buf equivalence probe; pre-existing, independent of diff-buf. ([#867])
- **Query planner: variable-attribute cross-source Cartesian product** — a multi-source query with a variable-attribute pattern `[$b ?e ?a ?v]` (the attribute is a logic var — e.g. a join attribute retrieved from the data itself) whose value was produced by a function and reached through two or more linked entity-groups on the driving source was mis-ordered: the value-producing op ran *after* the variable-attribute scan, so the scan ran unconstrained and the cross-source join collapsed onto the non-selective attribute variable, yielding a Cartesian product. Such scans are now recognized as correlated joins and ordered after their attribute/value producers, so the join is selective. The legacy (relational) engine crashed outright on the same shape (`No matching clause: N` in `resolve-pattern-lookup-ref-at-index` — a relation-tuple position index exceeded the datom's five slots on a wide multi-source relation); such positions now resolve to the value unchanged. As a bonus, a variable-attribute scan whose attribute and value are both bound upstream now AVET point-seeks per `(attr, value)` pair instead of full-scanning — the dynamic-attribute join over a large target database drops from O(all datoms) to O(pairs · log n) (≈8000× on a 100k-datom benchmark). ([#865])
- **Query planner: as-of card-one merge skipped older visible values** — a date/tx `as-of` query whose timepoint fell between an attribute's initial and updated `:db/txInstant` could drop the older-but-still-visible card-one value (e.g. an entity's original `:age`): the fused merge found the current value, rejected it as too new, and stopped instead of looking back through temporal history. The merge now falls back to the assembled temporal slice. Surfaced by the native babashka-pod test suite; reproducible on JVM and JS. ([#863])
- **Query planner: `get-else` over `d/history` enumerated every version** — `[(get-else $ ?e :attr default) ?v]` is single-valued (the legacy engine returns one value or the default per entity), but on a `HistoricalDB` the planner forced the merge card-many and emitted one row per historical version (and, for card-many attributes, one row per value). `get-else` merges are now single-valued regardless of temporal type or attribute cardinality. ([#863])
- **Tiered store durability — silent data loss fixed** — writes through a tiered store with a memory frontend (the recommended config for browser/IndexedDB) could fail to persist index nodes to the durable backend. The memory frontend returns stored index roots by reference, so they carried the create-database connection's storage handle; a later connection then flushed new nodes into an orphaned buffer that commit never drained, leaving the backend with a root pointing at node blobs that were never written. In-process reads (served from the live frontend) masked it; the corruption surfaced as `Node not found in storage` on any cold read of the backend — process restart, a second peer, or dropping the frontend. Storage is now treated strictly as connection-scoped context: index roots are detached before entering the store and (re)bound to the reading connection on materialization (`datahike.index/with-storage`), so a flush always targets the connection's own storage regardless of how the value came back. Plain `:file`/`:memory` stores were unaffected. ([#854])
- **`commit-as-db` accepts a connection again** — `datahike.versioning/extract-store` detected connections via `instance? Connection`, which silently misfired when `deftype` recompilation (circular loads, REPL reloads) drifted the `Connection` class identity: a live connection fell through to the raw-store branch and `commit-as-db` threw a konserve `get-lock` NullPointerException instead of loading the commit. It now detects a connection via `IDeref`, matching the documented "connection, db value, or raw store" contract. ([#852])
- **Imports are now batched** — `datahike.migrate/import-db` now imports flat-files in configurable batches (`datahike.migrate/*import-batch-size*`, default `10000`) instead of one transaction. ([#845])
- **Query result cache bounded by size, not just snapshot count** — the attribute-dep-aware query result cache ([#795]) was an LRU capped only by DB-snapshot count (`*query-cache-size*`, default 64); each cached snapshot bucket can hold arbitrarily large result sets, so a handful of large queries could pin gigabytes of decoded tuples on the heap even though the snapshot-count cap never triggered. Adds a cumulative weight budget `*query-cache-weight-limit*` (default 1,000,000 result tuples; env `DATAHIKE_QUERY_CACHE_WEIGHT_LIMIT`; `set-query-cache-weight-limit!`; `0` disables) backed by a new size-aware `datahike.lru/weighted-lru` that evicts least-recently-used snapshots until the total is within budget, always retaining the most-recent snapshot. *Experimental.* (0.8, [#859])
- **Purge propagates to secondary indices** — `:db/purge` / `:db.purge/entity` / `:db.purge/attribute` / `:db.history.purge/before` now route a retraction event (`-transact` with `:added? false`) to every secondary index covering an affected attribute, the same way normal `:db/retract` does. Previously `with-temporal-datom` bypassed `update-secondary-indices` entirely, so purged datoms silently lingered in Scriptum (full-text), Proximum (vector), and Stratum (columnar) indices — a GDPR compliance gap. ([#832])
- **Query planner: stability fixes** — central `op-required-vars`; per-branch produced-vars in OR(-JOIN) bind contract; `not=` / `==` predicates pushed into AVET scan no longer silently dropped; NOT / predicate / or-join binding regressions; ctx-nil guard + nested form-args walker; CLJS-array tuple handling in `execute-pattern-scan` and `-collect`; rule bodies routed through the IR pipeline; function-only base cases in recursive rules; `:pushdown-preds` applied in temporal standalone pattern-scan. ([#813], [#814], [#815], [#816], [#818], [#819], [#821], [#825], [#826], [#827], [#806], [#807])
- **Query planner: temporal merge fast path** — a fully-unbound multi-attribute query over a history or as-of database (e.g. `[?e :name ?n] [?e :age ?a]` on `(d/history db)`) now drives the entity-group merge with a single forward cursor over the temporal index instead of one root-anchored seek per entity. On a 20k-entity history the `name + age` history join drops from ~65 ms to ~16 ms, with results bit-for-bit identical to the relational engine; Datahike now leads Datomic on all nine as-of/history shapes in the cross-database benchmark (see [query-engine.md](doc/query-engine.md#performance)). ([#844])
- **`d/explain` on temporal databases** — `explain` no longer throws when given a `HistoricalDB` / `AsOfDB` / `SinceDB` (the temporal wrappers carry no own indices); it now plans against the origin database's indices. ([#844])
- **Proximum secondary `-sec-flush` regression** — uses `IndexLifecycle/sync!` and surfaces the post-sync `:merkle-root` so the audit chain folds proximum nodes correctly; fixes NPE on every commit and stale commit-ids in the key-map. (0.8.1683, [#824])
- **`AsOfDB` / `SinceDB` reader swap** — `since-from-reader` was constructing `AsOfDB` and vice versa, causing silent incorrect behavior when deserializing `#datahike/AsOfDB` / `#datahike/SinceDB` tags via EDN or Transit (e.g. in the HTTP client). (0.8.1668, [#805])
- **Query cache: variable-in-attribute-position** — patterns like `[?e ?a ?v]` previously tagged cached entries with an incomplete dependency set, making them immune to invalidation; they now produce `:all` deps. (0.8.1667, [#804])
- **Missing-ident handling in `-ident-for`** — improved logic when an ident is missing; removes the prior warn-on-missing path. ([#800])
- **pydatahike: JSON Long coercion in transact** — JSON integers passed through transact are now coerced to Long correctly. ([#830])
- **pydatahike: tolerate cbor2 tag_hook signature variants** — works across cbor2 versions that vary the tag_hook callback signature. ([#829])

## 0.7

### Features

- **ClojureScript port + KabelWriter** — Datahike now runs in ClojureScript on Node.js and in the browser; introduces `KabelWriter` for distributed Datahike over WebSockets via kabel with Fressian serialization, plus a `TieredStore` (memory + IndexedDB) for browser persistence. Ships generated TypeScript definitions and an npm package. *Experimental.* (0.7.1615, [#748])
- **Malli migration of the API specification** — `datahike.api.types` defines malli function schemas for all 32 API operations, replacing `clojure.spec`. Adds `:categories`, `:stability`, `:accepts-stdin?`, and `:examples` metadata used by codegen for CLI, native, Python, TypeScript, and the HTTP server (now via `reitit.coercion.malli`). (0.7.1625, [#759])
- **Unified structured logging** — switches the whole library to `replikativ.logging` / trove for structured logs across CLJ, CLJS, native, and the Babashka pod. (0.7.1662, [#791])
- **ESM browser wrapper** — adds an `index.mjs` to the npm package generated via codegen; `package.json` `exports` resolves browser+import to ESM (browser+require still CJS), fixing Vite / Rollup bundler compatibility. (0.7.1661, [#792])
- **Online garbage collection** — opt-in `:online-gc` config runs incremental address deletion during commits with a configurable `:grace-period-ms` and `:max-batch` (sync or background). *Experimental.* (0.7.1643, [#775])
- **Autogenerated Babashka pod API** — the pod is now generated from the API specification via `datahike.codegen.pod`; supports variadic args (`datoms`) and per-op custom resolution. (0.7.1634, [#765])
- **Model-based generative test suite** — test.check-based modular suite with protocol-based invariant checking (sortedness + content) across EAVT / AVET / AEVT and historical consistency via as-of. ([#788])
- **Better IndexedDB error message** — `load-config` rejects `:indexeddb` directly with a clear message pointing at `TieredStore` (memory frontend + IndexedDB backend). ([#763])

### Notable fixes

- **AVET upsert: replace comparator inconsistency** — the AVET native ordering `(a,v,e)` is not a prefix of the replace comparator `(a,e)`, so `.replace` could find the wrong element or no element at all when values changed; switched to `disj`+`conj` for AVET. (0.7.1649, [#781])
- **Datomic compatibility: keyword in `:db/id` position** — transactions now accept a keyword in the `:db/id` slot. (0.7.1651, [#787])
- **Tuple value validation in search patterns** — retracts and merges on entities with 3+-element tuple attributes were rejected because `validate-pattern` only allowed 2-element vectors (assumed lookup-refs); tuple-typed attributes are now allowed any length. (0.7.1642, [#774])
- **Tuple schema transaction failing when `:db/ident` came last** — `attrTuples` used the threading macro on a numeric tempid; replaced with `get-in`. (0.7.1640, [#773])
- **`ClassCastException` when deleting branches** — `:branches` deserialized as a list from some stores (e.g. Postgres) crashed `disj`; the versioning ops now coerce to set defensively. (0.7.1645, [#778])
- **`database-exists?` now throws on invalid store config** — instead of silently returning `false`. ([#770])
- **TypeScript / JS API polish** — `pull` / `pullMany` arities, `keep-history?` key, namespace-truncation fix in JS API map-key conversion, npm browser build and externs for `:advanced` compilation, JS callback args converted to JS objects. ([#789] and follow-ups)
- **UUID handling in JS API** — UUID strings are no longer silently coerced; callers must use `d.uuid('...')` or `d.randomUuid()` explicitly. UUID values read back are returned as plain strings. *Breaking.*

## 0.6

### Features

- **Composite-tuple upsert** — `upsert-eid` now supports composite tuples and lookup refs/tempids in upsert position. (0.6.1611, [#740])
- **Transact unstructured data** — new `datahike.experimental.unstructured` namespace and `doc/unstructured.md` for transacting nested maps without a pre-declared schema. *Experimental.* (0.6.1596, [#730])
- **Multi-assoc support in versioning** — `merge-db` / branch ops gain multi-assoc support over konserve. ([#734])
- **GC promoted to public API** — `gc` is now part of the public `datahike.api`, including via the Java / libdatahike binding (with a `before_tx` argument). Schema and cache also broken out for cleaner reuse. (0.6.1592, [#716])
- **CLI: query inputs as EDN** — `datahike.cli` parses query input args as EDN; CLI logs to STDERR. (0.6.1590, [#714], [#702])
- **Composable history / as-of / since** — `history`, `as-of`, and `since` can now be nested in each other. (0.6.1569, [#683])
- **`as-of` / `since` time-point semantics** — `as-of` now always includes the time point; `since` now always excludes it. *Breaking.* (0.6.1589, [#713])
- **Promise impl on `CompletableFuture`** — internal promise implementation now uses `CompletableFuture`; `transact` and `transact!` unified. ([#700])
- **Disable consistency check via config** — new config setting to skip the connection consistency check; config-mismatch error message points at it. ([#693])
- **Cache size config entries ignored on reconnect** — no longer trigger a config-mismatch. ([#689])
- **Compare values of different types in queries** — fixes ordering of mixed-type values. (0.6.1567, [#685])
- **Pull patterns can be sets** — via updated `datalog-parser`. (0.6.1568, [#687])
- **Store `:db/id` as a keyword value** — supported in transactions. (0.6.1560, [#679])
- **`:db/ident` special-case removed** — `:db/ident` is no longer special-cased in lookup and transaction. (0.6.1588, [#711])
- **`datoms` works with system attribute components** — system attrs (eavt/aevt/avet) accept component args correctly. (0.6.1581, [#704])
- **Ident keywords in tuple add/retract syntax with `:attribute-refs?`** — tuple form now accepts the ident keyword for refs-mode dbs. (0.6.1578, [#698])
- **Query 20× faster via constant substitution** — replaces variables in patterns by known values, picking strategies that fold constants into the scan. (0.6.1556, [#636])
- **Writer latency improvements** — parallel writer operations, batching transactor, exposed buffer sizes with back-pressure warnings, synchronous flushing of pending writes. (0.6.1555, [#618])
- **Global address space and HTTP client/server** — connections are watchable, readable, and track `store-id`; deterministic commit-ids; readers for history dbs; HTTP client/server addressing across stores. (0.6.1550, [#639])
- **GraalVM native image builds** — `datahike` builds as a native binary; CLI tooling lives under `dthk`. (0.6.1546, [#640])
- **Babashka pod** — `datahike` is now usable from Babashka scripts via the bb pod. (0.6.1544, [#630])
- **Schema migration** — `datahike.norm` provides a schema-migration framework. *Experimental.* (0.6.1540, [#598])

### Notable fixes

- **History is distinct** — merges sorted sequences of distinct datoms; `history` no longer surfaces duplicates. ([#706])
- **Attribute-refs bug when transacting tuple value** — fix issue #695. ([#696])
- **`bind-by-fn` requires all attrs to have values** — fix issue #676. ([#677])
- **Correctly pull attributes** — fix issue #680. ([#681])
- **Reflection warnings** in `-ident-for`, `int-obj-to-long`, `alength`, `with-precision`, `abs`. ([#670], [#669], [#671])
- **`pset` comparator optimization**. ([#673])

## 0.5 and earlier

The pre-0.6 era (and a small gap between the last CHANGELOG-touching release and the 0.6 cutover at commit `215fd5e6`, March 2023) covers several notable items that weren't recorded in the historical changelog below:

- **GraalVM native-image build support** — first landing of `native-image` compatibility (matured into the 0.6 native binary builds). ([#337])
- **Versioning and GC for persistent-sorted-set backends** — initial `datahike.experimental.versioning` API plus a garbage collector that walks tracked DB snapshots. *Experimental.* ([#232])
- **Query middleware** — pluggable middleware around `q`. ([#566])
- **Query stats** — `:stats` output from `q` covering per-clause work. ([#601])
- **Specs for `datahike.api`** — Clojure specs for all public API operations (later replaced by malli in 0.7). ([#596])
- **All db-creation operations synchronous**. ([#591])

The historical changelog below is preserved verbatim from the pre-0.5 era when changes were curated by hand. It covers 0.4.0 down to 0.1.0, with a "next minor/major release" buffer of items between 0.4.0 and the start of the continuous-release model.

## next minor/major release

- Improve docs
- Add prep-step to deps
- Refactor test-namespaces
  - move tests to use datahike.api
  - move namespaces to `-test` format
  - use random db-ids during testing
  - move config from string to hash-map
  - move with-fn to api-ns
  - call empty-db from db-ns
- Switch to GitHub Flow and using main branch
- Switch to tools.build for building and deploying
- Persist max-eid
- Allow attribute access to historical db records
- Allow keyword keys for queries
- Fix tx-meta on transact through api-ns
- Improve code samples using transact with arg-map @podgorniy
- Insert into persistent sorted set does not replace existing datom with identical EAV
- Single datom retraction fixed for persistent set index
- Refactor index namespaces
- Make persistent set durable

## 0.4.0

- Add attribute references (#211)
- Fix avet upsert (#308)
- Extend benchmarks
- Add byte array support
- Add search cache
- Fix lookup search (#335)
- Fix comparators (#328)
- Add search cache (#294)
- Allow schema attribute updates (thanks to @MrEbbinghaus)
- Fix hitchhiker-tree handling (#358)
- Improve pagination performance (#294)
- Improve upsert performance 
- Fix history duplicates (#363)
- Fix cardinality many duplicates (#364)
- Fix attribute translations
- Add config for index creation
- Remove uniqueness constraint for :db/txInstant
- Fix scalar binding for function output
- Fix equivalent datom input (#932)
- Fix load-entities bugs (#398, #400)
- Fix LRU cache (#404)
- Clean up code examples (#409)
- Add q as built-in (#412)
- Add meta data (#407)
- Add int? as built-in (#435)

## 0.3.6

- Add a generic remote transactor interface (#281)
- Improve and add more benchmarks (#307)
- Improve query engine performance by optimising hash joins (#306)
- Use the latest version of the hitchhiker tree which fixes an issue with comparators (#258)

## 0.3.5

- Fix a dependency issue with release v0.3.4.

## 0.3.4

- Fix issue with upsert operations not always executed in the right order
- Fix an issue with transactions on import
- Add more tests
- Improve benchmarks

## 0.3.3

- Support for tuples (#104)
- Switch to Clojure CLI tools (#253)
- Adapt API namespace for Datomic compatibility (#196)
- Implement query with string (#196)
- Implement transact with lazy sequence (#196, #78, #151)
- Change upsert implementation to improve transaction performance (#62)
- Improve [cljdoc](https://cljdoc.org/d/io.replikativ/datahike/) (#88)
- Format source code according to [Clojure Style Guide](https://github.com/bbatsov/clojure-style-guide) (#198)
- Improve benchmark tooling
- Improve documentation on the pull-api namespace

The improved api namespace is now the entry point to using Datahike and should be the only namespace that needs to be imported in your projects. However it is still possible to use other namespaces but there will be changes that might break existing behaviour. Please take a look at the [improved cljdoc documentation](https://cljdoc.org/d/io.replikativ/datahike/) for the api namespace.

With the change in the upsert implementation (#62), we expect up to 3x speedup in terms of transaction time. However, it also brings a breaking change to the content of transaction reports. In previous Datahike versions, following an upsert operation (which updates an existing entry), you would see in the :tx-data section of the transaction report both the old retracted datom and its newly added version. E.g.:

```clojure
#datahike.db.TxReport{
...
:tx-data [#datahike/Datom[1 :name "Ivan" 536870914 false]
          #datahike/Datom[1 :name "Petr" 536870914 true]]
...}
```

With this release, you would only see the newly added entry and no information about retraction or addition is shown (it is assumed to be an addition).

```clojure
#datahike.db.TxReport{
...
:tx-data [#datahike/Datom [1 :name "Petr" 536870914]]
...}
```

Thanks to all the contributors and the community for helping on this release. Special thanks go to [clojurists together](https://www.clojuriststogether.org/) for funding large parts of this work.

## 0.3.2

- added entity specs (#197)
- fixed hash computation (#190)
- improved printer (#202)
- fixed history upsert (#219)
- added database name to environ
- added circle ci orbs for ci/cd across all libraries (#167)
- fixed reverse schema update (#199)
- added automatic releases
- added benchmark utility
- extended time variance test
- updated dependencies
- adjusted documentation

## 0.3.1

- support returning maps (#149, #186)
- support on-write schema for empty-db (#178)
- add hashmap for transact! (#173)
- cleanup old benchmarks (#181)
- cleanup leftover code (#172)
- fix index selection (#143)
- fix in-memory database existence check (#180)
- improve API docs
- update dependencies
- use java 1.8 for release build

## 0.3.0

- overhaul configuration while still supporting the old one
- support of environment variables for configuration 
- added better default configuration
- adjust time points in history functions to match Datomic's API
- add load-entities capabilities
- add cas support for nil 
- add support for non-date tx attributes 
- add Java API
- add Java interop in queries
- add basic pagination
- add noHistory support
- multiple bugfixes including downstream dependencies

## 0.2.1

- add numbers type
- re-introduce import/export functionality
- decouple backends from core
- integrate improved hitchhiker tree
- remove full eavt-index from db printing
- fix missing history entities

## 0.2.0

- integrate latest code from `datascript`
- move query parser to separate project: io.lambdaforge/datalog-parser
- add protocols for core indices: persistent set, hitchhiker tree now supported
- add protocols for backend stores: memory, file-based, LevelDB, PostgreSQL now
  supported (thanks to Alejandro Gómez)
- add schema-on-write capabilities
- add time variance capabilities
- add example project
- improve api documentation

## 0.1.3

- fixed null pointer exceptions in the compare relation of the hitchhiker-tree

## 0.1.2

- disk layout change, migration needed
- write root nodes of indices efficiently; reduces garbage by ~40 times and halves transaction times
- support export/import functionality

## 0.1.1

- preliminary support for datascript style schemas through create-database-with-schema
- support storage of BigDecimal and BigInteger values

## 0.1.0

- small, but stable JVM API
- caching for fast query performance in konserve
- reactive reflection warnings?
- schema support
- remove eavt-durable
- remove redundant slicing code
- generalize interface to indices
- integration factui/reactive?

[#1289]: https://github.com/replikativ/datahike/pull/1289
[#1272]: https://github.com/replikativ/datahike/pull/1272
[#1270]: https://github.com/replikativ/datahike/pull/1270
[#1268]: https://github.com/replikativ/datahike/pull/1268
[#1237]: https://github.com/replikativ/datahike/pull/1237
[#1095]: https://github.com/replikativ/datahike/issues/1095
[#1240]: https://github.com/replikativ/datahike/pull/1240
[#1234]: https://github.com/replikativ/datahike/pull/1234
[#902]: https://github.com/replikativ/datahike/pull/902
[#1235]: https://github.com/replikativ/datahike/pull/1235
[#1236]: https://github.com/replikativ/datahike/pull/1236
[#1239]: https://github.com/replikativ/datahike/pull/1239
[#1238]: https://github.com/replikativ/datahike/pull/1238
[#1233]: https://github.com/replikativ/datahike/pull/1233
[#75]: https://github.com/replikativ/datahike/issues/75
[#532]: https://github.com/replikativ/datahike/issues/532
[#870]: https://github.com/replikativ/datahike/pull/870
[#1224]: https://github.com/replikativ/datahike/pull/1224
[#1129]: https://github.com/replikativ/datahike/pull/1129
[#1210]: https://github.com/replikativ/datahike/pull/1210
[#1212]: https://github.com/replikativ/datahike/pull/1212
[#1213]: https://github.com/replikativ/datahike/pull/1213
[#1214]: https://github.com/replikativ/datahike/pull/1214
[#1215]: https://github.com/replikativ/datahike/pull/1215
[#1216]: https://github.com/replikativ/datahike/pull/1216
[#1217]: https://github.com/replikativ/datahike/pull/1217
[#1219]: https://github.com/replikativ/datahike/pull/1219
[#1220]: https://github.com/replikativ/datahike/pull/1220
[#1221]: https://github.com/replikativ/datahike/pull/1221
[#1223]: https://github.com/replikativ/datahike/pull/1223
[#1208]: https://github.com/replikativ/datahike/pull/1208
[#1207]: https://github.com/replikativ/datahike/pull/1207
[#1131]: https://github.com/replikativ/datahike/pull/1131
[#1206]: https://github.com/replikativ/datahike/pull/1206
[#1204]: https://github.com/replikativ/datahike/pull/1204
[#232]: https://github.com/replikativ/datahike/pull/232
[#337]: https://github.com/replikativ/datahike/pull/337
[#566]: https://github.com/replikativ/datahike/pull/566
[#591]: https://github.com/replikativ/datahike/pull/591
[#596]: https://github.com/replikativ/datahike/pull/596
[#598]: https://github.com/replikativ/datahike/pull/598
[#601]: https://github.com/replikativ/datahike/pull/601
[#618]: https://github.com/replikativ/datahike/pull/618
[#630]: https://github.com/replikativ/datahike/pull/630
[#636]: https://github.com/replikativ/datahike/pull/636
[#639]: https://github.com/replikativ/datahike/pull/639
[#640]: https://github.com/replikativ/datahike/pull/640
[#669]: https://github.com/replikativ/datahike/pull/669
[#670]: https://github.com/replikativ/datahike/pull/670
[#671]: https://github.com/replikativ/datahike/pull/671
[#673]: https://github.com/replikativ/datahike/pull/673
[#677]: https://github.com/replikativ/datahike/pull/677
[#679]: https://github.com/replikativ/datahike/pull/679
[#681]: https://github.com/replikativ/datahike/pull/681
[#683]: https://github.com/replikativ/datahike/pull/683
[#685]: https://github.com/replikativ/datahike/pull/685
[#687]: https://github.com/replikativ/datahike/pull/687
[#689]: https://github.com/replikativ/datahike/pull/689
[#693]: https://github.com/replikativ/datahike/pull/693
[#696]: https://github.com/replikativ/datahike/pull/696
[#698]: https://github.com/replikativ/datahike/pull/698
[#700]: https://github.com/replikativ/datahike/pull/700
[#702]: https://github.com/replikativ/datahike/pull/702
[#704]: https://github.com/replikativ/datahike/pull/704
[#706]: https://github.com/replikativ/datahike/pull/706
[#711]: https://github.com/replikativ/datahike/pull/711
[#713]: https://github.com/replikativ/datahike/pull/713
[#714]: https://github.com/replikativ/datahike/pull/714
[#716]: https://github.com/replikativ/datahike/pull/716
[#730]: https://github.com/replikativ/datahike/pull/730
[#734]: https://github.com/replikativ/datahike/pull/734
[#740]: https://github.com/replikativ/datahike/pull/740
[#748]: https://github.com/replikativ/datahike/pull/748
[#759]: https://github.com/replikativ/datahike/pull/759
[#763]: https://github.com/replikativ/datahike/pull/763
[#765]: https://github.com/replikativ/datahike/pull/765
[#770]: https://github.com/replikativ/datahike/pull/770
[#773]: https://github.com/replikativ/datahike/pull/773
[#774]: https://github.com/replikativ/datahike/pull/774
[#775]: https://github.com/replikativ/datahike/pull/775
[#778]: https://github.com/replikativ/datahike/pull/778
[#781]: https://github.com/replikativ/datahike/pull/781
[#787]: https://github.com/replikativ/datahike/pull/787
[#788]: https://github.com/replikativ/datahike/pull/788
[#789]: https://github.com/replikativ/datahike/pull/789
[#791]: https://github.com/replikativ/datahike/pull/791
[#792]: https://github.com/replikativ/datahike/pull/792
[#795]: https://github.com/replikativ/datahike/pull/795
[#800]: https://github.com/replikativ/datahike/pull/800
[#803]: https://github.com/replikativ/datahike/pull/803
[#804]: https://github.com/replikativ/datahike/pull/804
[#805]: https://github.com/replikativ/datahike/pull/805
[#806]: https://github.com/replikativ/datahike/pull/806
[#807]: https://github.com/replikativ/datahike/pull/807
[#810]: https://github.com/replikativ/datahike/pull/810
[#813]: https://github.com/replikativ/datahike/pull/813
[#814]: https://github.com/replikativ/datahike/pull/814
[#815]: https://github.com/replikativ/datahike/pull/815
[#816]: https://github.com/replikativ/datahike/pull/816
[#818]: https://github.com/replikativ/datahike/pull/818
[#819]: https://github.com/replikativ/datahike/pull/819
[#821]: https://github.com/replikativ/datahike/pull/821
[#822]: https://github.com/replikativ/datahike/pull/822
[#823]: https://github.com/replikativ/datahike/pull/823
[#824]: https://github.com/replikativ/datahike/pull/824
[#825]: https://github.com/replikativ/datahike/pull/825
[#826]: https://github.com/replikativ/datahike/pull/826
[#827]: https://github.com/replikativ/datahike/pull/827
[#829]: https://github.com/replikativ/datahike/pull/829
[#830]: https://github.com/replikativ/datahike/pull/830
[#831]: https://github.com/replikativ/datahike/pull/831
[#832]: https://github.com/replikativ/datahike/pull/832
[#840]: https://github.com/replikativ/datahike/pull/840
[#844]: https://github.com/replikativ/datahike/pull/844
[#845]: https://github.com/replikativ/datahike/pull/845
[#852]: https://github.com/replikativ/datahike/pull/852
[#861]: https://github.com/replikativ/datahike/pull/861
[#859]: https://github.com/replikativ/datahike/pull/859
[#865]: https://github.com/replikativ/datahike/pull/865
[#867]: https://github.com/replikativ/datahike/pull/867
[#868]: https://github.com/replikativ/datahike/pull/868
[#869]: https://github.com/replikativ/datahike/pull/869
[#873]: https://github.com/replikativ/datahike/pull/873
[#874]: https://github.com/replikativ/datahike/pull/874
[#875]: https://github.com/replikativ/datahike/pull/875
[#879]: https://github.com/replikativ/datahike/pull/879
[#899]: https://github.com/replikativ/datahike/pull/899
[#897]: https://github.com/replikativ/datahike/issues/897
[#895]: https://github.com/replikativ/datahike/pull/895
[#903]: https://github.com/replikativ/datahike/pull/903
[#904]: https://github.com/replikativ/datahike/pull/904
[#905]: https://github.com/replikativ/datahike/pull/905
[#908]: https://github.com/replikativ/datahike/pull/908
[#912]: https://github.com/replikativ/datahike/pull/912
[#913]: https://github.com/replikativ/datahike/pull/913
[#914]: https://github.com/replikativ/datahike/pull/914
[#911]: https://github.com/replikativ/datahike/issues/911
[#915]: https://github.com/replikativ/datahike/pull/915
[#916]: https://github.com/replikativ/datahike/pull/916
[#917]: https://github.com/replikativ/datahike/pull/917
[#919]: https://github.com/replikativ/datahike/pull/919
[#920]: https://github.com/replikativ/datahike/issues/920
[#923]: https://github.com/replikativ/datahike/pull/923
[#926]: https://github.com/replikativ/datahike/pull/926
[#927]: https://github.com/replikativ/datahike/pull/927
[#930]: https://github.com/replikativ/datahike/pull/930
[#965]: https://github.com/replikativ/datahike/pull/965
[#966]: https://github.com/replikativ/datahike/pull/966
[#967]: https://github.com/replikativ/datahike/issues/967
[#968]: https://github.com/replikativ/datahike/pull/968
[stratum#36]: https://github.com/replikativ/stratum/pull/36
[stratum#37]: https://github.com/replikativ/stratum/pull/37
[#925]: https://github.com/replikativ/datahike/pull/925
[#888]: https://github.com/replikativ/datahike/pull/888
[#887]: https://github.com/replikativ/datahike/pull/887
[#885]: https://github.com/replikativ/datahike/pull/885
[#883]: https://github.com/replikativ/datahike/pull/883
[#882]: https://github.com/replikativ/datahike/pull/882
[#886]: https://github.com/replikativ/datahike/pull/886
[#881]: https://github.com/replikativ/datahike/pull/881
[#877]: https://github.com/replikativ/datahike/pull/877
[#878]: https://github.com/replikativ/datahike/issues/878
[#959]: https://github.com/replikativ/datahike/pull/959
[#963]: https://github.com/replikativ/datahike/pull/963
[#983]: https://github.com/replikativ/datahike/pull/983
[#985]: https://github.com/replikativ/datahike/pull/985
[#987]: https://github.com/replikativ/datahike/pull/987
[#989]: https://github.com/replikativ/datahike/pull/989
[#990]: https://github.com/replikativ/datahike/pull/990
[#980]: https://github.com/replikativ/datahike/pull/980
[#1092]: https://github.com/replikativ/datahike/pull/1092
[#1090]: https://github.com/replikativ/datahike/pull/1090
[#1209]: https://github.com/replikativ/datahike/pull/1209
[#1193]: https://github.com/replikativ/datahike/pull/1193
[#1194]: https://github.com/replikativ/datahike/pull/1194
[#1201]: https://github.com/replikativ/datahike/pull/1201
[#1122]: https://github.com/replikativ/datahike/pull/1122
[#1154]: https://github.com/replikativ/datahike/pull/1154
[#1153]: https://github.com/replikativ/datahike/issues/1153
[#1141]: https://github.com/replikativ/datahike/pull/1141
[#1139]: https://github.com/replikativ/datahike/pull/1139
[#1143]: https://github.com/replikativ/datahike/pull/1143
[#1142]: https://github.com/replikativ/datahike/issues/1142
[#1147]: https://github.com/replikativ/datahike/pull/1147
[#1146]: https://github.com/replikativ/datahike/issues/1146
[#1123]: https://github.com/replikativ/datahike/pull/1123
[#1112]: https://github.com/replikativ/datahike/issues/1112
[#1105]: https://github.com/replikativ/datahike/issues/1105
[#1128]: https://github.com/replikativ/datahike/pull/1128
[#1135]: https://github.com/replikativ/datahike/pull/1135
[#1196]: https://github.com/replikativ/datahike/pull/1196
[#1126]: https://github.com/replikativ/datahike/pull/1126
[#1125]: https://github.com/replikativ/datahike/pull/1125
[#1127]: https://github.com/replikativ/datahike/pull/1127
[#1133]: https://github.com/replikativ/datahike/pull/1133
[#1134]: https://github.com/replikativ/datahike/pull/1134
[#1151]: https://github.com/replikativ/datahike/pull/1151
[#1150]: https://github.com/replikativ/datahike/issues/1150
[#1149]: https://github.com/replikativ/datahike/pull/1149
[#1145]: https://github.com/replikativ/datahike/issues/1145
[#1148]: https://github.com/replikativ/datahike/pull/1148
[#1160]: https://github.com/replikativ/datahike/pull/1160
[#1161]: https://github.com/replikativ/datahike/pull/1161
[#1167]: https://github.com/replikativ/datahike/pull/1167
[#1168]: https://github.com/replikativ/datahike/issues/1168
[#1170]: https://github.com/replikativ/datahike/pull/1170
[#1171]: https://github.com/replikativ/datahike/pull/1171
[#1172]: https://github.com/replikativ/datahike/pull/1172
[#1175]: https://github.com/replikativ/datahike/issues/1175
[#1179]: https://github.com/replikativ/datahike/pull/1179
[#1182]: https://github.com/replikativ/datahike/pull/1182
[#1181]: https://github.com/replikativ/datahike/pull/1181
[#1183]: https://github.com/replikativ/datahike/pull/1183
[#1180]: https://github.com/replikativ/datahike/pull/1180
[#1185]: https://github.com/replikativ/datahike/pull/1185
[#1188]: https://github.com/replikativ/datahike/pull/1188
[#1189]: https://github.com/replikativ/datahike/pull/1189
[#1107]: https://github.com/replikativ/datahike/issues/1107
[#938]: https://github.com/replikativ/datahike/issues/938
[#1156]: https://github.com/replikativ/datahike/pull/1156
[#1155]: https://github.com/replikativ/datahike/issues/1155
[#1144]: https://github.com/replikativ/datahike/issues/1144
[#1152]: https://github.com/replikativ/datahike/pull/1152
[#1158]: https://github.com/replikativ/datahike/pull/1158
[#1159]: https://github.com/replikativ/datahike/pull/1159
[#1157]: https://github.com/replikativ/datahike/issues/1157
[#1107]: https://github.com/replikativ/datahike/issues/1107
[#1165]: https://github.com/replikativ/datahike/pull/1165
[#1108]: https://github.com/replikativ/datahike/issues/1108
[#1164]: https://github.com/replikativ/datahike/pull/1164
[#1166]: https://github.com/replikativ/datahike/pull/1166
[#1203]: https://github.com/replikativ/datahike/pull/1203
[#1273]: https://github.com/replikativ/datahike/issues/1273
[#1274]: https://github.com/replikativ/datahike/pull/1274
[#1286]: https://github.com/replikativ/datahike/pull/1286
[#1303]: https://github.com/replikativ/datahike/pull/1303
[#1304]: https://github.com/replikativ/datahike/pull/1304
[#1307]: https://github.com/replikativ/datahike/pull/1307
[#1310]: https://github.com/replikativ/datahike/pull/1310
[#1309]: https://github.com/replikativ/datahike/pull/1309
[#1322]: https://github.com/replikativ/datahike/pull/1322
[#1311]: https://github.com/replikativ/datahike/pull/1311
[#1312]: https://github.com/replikativ/datahike/pull/1312
[#1313]: https://github.com/replikativ/datahike/pull/1313
[#1314]: https://github.com/replikativ/datahike/pull/1314
[#1315]: https://github.com/replikativ/datahike/pull/1315
[#1319]: https://github.com/replikativ/datahike/pull/1319
[#1316]: https://github.com/replikativ/datahike/pull/1316
[#1318]: https://github.com/replikativ/datahike/pull/1318
[#1317]: https://github.com/replikativ/datahike/pull/1317
[#1321]: https://github.com/replikativ/datahike/pull/1321
[#1323]: https://github.com/replikativ/datahike/pull/1323
[#1324]: https://github.com/replikativ/datahike/pull/1324
[#1325]: https://github.com/replikativ/datahike/pull/1325
[#1326]: https://github.com/replikativ/datahike/pull/1326
[#1327]: https://github.com/replikativ/datahike/pull/1327
[#1328]: https://github.com/replikativ/datahike/pull/1328
[#1329]: https://github.com/replikativ/datahike/pull/1329
[#1332]: https://github.com/replikativ/datahike/pull/1332
[#1337]: https://github.com/replikativ/datahike/pull/1337
[#1331]: https://github.com/replikativ/datahike/pull/1331
[#1334]: https://github.com/replikativ/datahike/pull/1334
[#1339]: https://github.com/replikativ/datahike/pull/1339
[#1342]: https://github.com/replikativ/datahike/pull/1342
[#1344]: https://github.com/replikativ/datahike/pull/1344
[#1365]: https://github.com/replikativ/datahike/pull/1365
[#1352]: https://github.com/replikativ/datahike/pull/1352
[#1350]: https://github.com/replikativ/datahike/pull/1350
[#1348]: https://github.com/replikativ/datahike/pull/1348
[#1341]: https://github.com/replikativ/datahike/pull/1341
[#1330]: https://github.com/replikativ/datahike/pull/1330
[#1299]: https://github.com/replikativ/datahike/pull/1299
[#1298]: https://github.com/replikativ/datahike/pull/1298
[#1291]: https://github.com/replikativ/datahike/pull/1291
[#1290]: https://github.com/replikativ/datahike/pull/1290
[#1293]: https://github.com/replikativ/datahike/pull/1293
[#1295]: https://github.com/replikativ/datahike/pull/1295
