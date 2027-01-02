# Upgrading to Datahike 0.9

Datahike 0.9 stores databases in a new format and does not open a 0.8 store. See
[Migration](./migration.md) for moving the data. This page is about the program:
what behaves differently, and how to find the places that need a change.

## Attributes are numbers in datoms

Every datom holds the id of its attribute, as in Datomic. In 0.8 that was the
option `:attribute-refs? true`; it is now the only way. Setting the option to
`false` has no effect and logs a warning.

Nothing changes where you name an attribute: in transactions, query patterns,
`d/pull`, `d/entity`, `d/datoms` and lookup refs. What changes is what you get
when you read a datom:

| You read | 0.8 | 0.9 |
|---|---|---|
| `(:a datom)`, from `d/datoms`, `:tx-data`, or in a `d/filter` predicate | `:person/name` | `2048` |
| `?a` in `[?e ?a ?v]` | `:person/name` | `2048` |
| `:db/valueType`, `:db/cardinality` and `:db/unique` in a query | `:db.type/string` | `23` |
| the same in `d/pull` | `:db.type/string` | `{:db/id 23 :db/ident :db.type/string}` |
| the same in `d/entity` and `d/schema` | `:db.type/string` | `:db.type/string` |
| the keys of a map from `d/pull` and `d/entity` | names | names |

**A comparison with a name does not fail, it matches nothing.** Search for these
places:

```shell
grep -rnE '\(:a |\(\.-a |:keys \[[^]]*\ba\b|juxt [^)]*:a\b' src test
```

Translate the name once, outside the loop, or the id with `d/ident`:

```clojure
;; before
(filter #(= :person/name (:a %)) (:tx-data report))

;; after
(let [name-id (d/entid (:db-after report) :person/name)]
  (filter #(= name-id (:a %)) (:tx-data report)))

(map #(d/ident db (:a %)) (d/datoms db :eavt eid))
```

If you want the datoms of one attribute, ask for them:
`(d/datoms db :aevt :person/name)`.

In a query, join the name:

```clojure
[?e ?a ?v] [?a :db/ident ?name] [(= ?name :person/name)]
[?e :db/valueType ?t] [?t :db/ident ?type]
```

A query that compares `?a` with a keyword in the clauses that bind it, like
`[(= ?a :person/name)]`, is refused with `:query/attribute-compared-with-name`. If
`?a` comes out of a rule, the comparison just matches nothing.

Names of types still work where a query or an index lookup compares a value:
`[?e :db/valueType :db.type/string]`.

## A new database is not empty

It holds Datahike's own entities: the system attributes, their types and the
partitions.

- `(count db)` is not 0, and `(d/datoms db :eavt)` starts with them. Ids of your
  data are `17592186044416` and above.
- `[?e :db/ident ?i]` also finds the system attributes. Your own have ids from
  2048: add `[(<= 2048 ?e)]`, or use `(d/schema db)`.
- `[?tx :db/txInstant ?t]` also finds the transaction of the system entities, at
  the start of 1970.

## `:db/txInstant` is not in `:avet`

Every transaction wrote its time into one more index. Datahike no longer does:
`(d/datoms db :avet :db/txInstant)` is empty and `d/index-range` refuses the
attribute. Queries, `d/as-of` and `d/since` work as before. To walk the
transactions in order, use `(d/datoms db :aevt :db/txInstant)`: ids and times
rise together.

## Transactions: their times and ids

- **Times do not go back.** An explicit `:db/txInstant` before that of the last
  transaction is refused with `:transact/tx-instant`. 0.8 stored it, and `d/as-of`
  then showed the later transaction without the earlier one. Where you write past
  events, install the schema with a past time too. The time of a transaction cannot
  be changed, retracted or purged, and no other entity has one.
- **Transaction data names no transaction.** `[:db/add e a v tx]` and
  `[:db/retract e a v tx]` are refused with `:transact/syntax`, datoms with
  `:transact/datom`. To copy changes from another database, write
  `[:db/add e a v]` and `[:db/retract e a v]` with the names of the attributes and
  entity ids of the target. To keep the transactions, use an import.
- Other attributes of an earlier transaction can still be written, but not those of
  one that has not taken place.
- An entity id is a whole number. `1.5` is refused with `:entity-id/syntax`, where 0.8
  cut it off and changed entity 1.

## Configuration

- **`d/connect` needs only `:store`**, and `:branch` if it is not the default one. What
  was fixed when the database was created comes from the store. Giving it again is
  fine, giving it differently is refused, and no option overrides that. Settings of
  a process, like `:writer` and the cache sizes, can differ from connect to connect.
- **A configuration is a map.** URIs like `"datahike:file:///tmp/db"` are refused with
  `:config/not-a-map`, and a map with the store's settings at the top level
  (`{:backend :file :path …}`) with `:config/no-store`.
- **These settings are gone.** They, and any other key that Datahike does not know,
  are ignored with a warning. Keys with a namespace are yours.

| 0.8 | 0.9 |
|---|---|
| `:allow-unsafe-config` | Not needed: see above |
| `:allow-index-backfill?` | Give it with the transaction that indexes an attribute in use: `{:tx-data […] :tx-options {:allow-index-backfill? true}}`. Imports need no permission |
| `:online-gc` | `d/gc-storage`, or `datahike.gc/start-background-gc!` for a regular collection. See [Garbage collection](./gc.md) |
| `:writer {:streaming? …}` | `:writer-ownership`, `:exclusive` for true and `:shared` for false. The old key is refused |

- **In ClojureScript a new database keeps its history** unless you say
  `:keep-history? false`, as on the JVM and as the documentation said. 0.8 did not.

- **`d/load-entities` is gone.** Use [`datahike.migrate`](./migration.md), which keeps the
  transactions and their times, or `d/transact` for data without a history.
  `datahike.index.recount` and `datahike.online-gc` are gone too.

## The records in the store

If you read the store of a connection yourself, with `konserve.core`:

- Every record of Datahike has a key that says what it is. Index nodes, and the objects
  that `:db.type/store-ref` attributes name, keep a plain UUID.

| 0.8 | 0.9 |
|---|---|
| `:db`, `:feature`, … | `[:branch :main]`, `[:branch :feature]`, … |
| `:branches` | `[:branches]` |
| the id of a commit | `[:commit id]` |
| `:schema-meta-key` of a commit | `[:schema key]` |

- What is the same for all commits is in the header, under `[:header]`: the create-time
  settings, the backend, and the id and creation time of the database. Read a commit as a
  database with `d/commit-as-db` or `d/branch-as-db`, which put it together.
- `:datahike/version` and the versions next to it in the `:meta` of a database are those
  of the code that wrote this commit. In 0.8 they were those of the code that created
  the database.
- `:datahike/parents` in the `:meta` of a database is a vector. The first parent is the
  earlier head of the branch, the others were merged into it. After `d/force-branch!` they
  are the ones that you gave. `d/parent-commit-ids` still returns a set.
- A branch can have any keyword as its name, except `:db`.

## `:schema-mode`, and declared types in open databases

`:schema-flexibility` is now called `:schema-mode`: `:write` is `:closed`, `:read` is
`:open`. Datahike accepts both and returns both in the configuration of a connection,
so nothing has to change at once. The environment variable is
`DATAHIKE_SCHEMA_MODE`.

**An open database now enforces the types that you declare.** In 0.8 with `:read`,
`:db/valueType` was not checked: a string went into a `:db.type/long` attribute. This
is now `:transact/schema`, as in a closed database, and numbers are stored in the
declared type. So

- importing a 0.8 database with such values stops with `:import/corrupt-datom`.
  Convert them on the way with `:xform`, or leave out the declaration;
- declaring a type for an attribute that is in use checks its current values. They
  must already be stored as the type stores them: `1` is no `:db.type/double`. The
  same holds for a dump in which a value is older than the declaration. Values that
  were replaced before the declaration stay in the history as they were.

The first use of an undeclared attribute gives it an id, which adds one `:db/ident`
datom to the `:tx-data` of the transaction.

Names in the `db` namespaces are Datahike's. An unknown one, like `:db/type`, is
refused, where 0.8 stored it. A name must be a keyword; strings are refused.

## Renamed attributes keep their earlier names

After `[:db/add :name :db/ident :full-name]` both names work, as in Datomic, until
another entity takes `:name`. In 0.8 the earlier name was gone: queries with it found
nothing, and an open database made it a new attribute. See
[Renaming](./schema.md#renaming). An attribute in a composite tuple or an entity spec
can be renamed now; its definition follows.

## The order of datoms

An entity's datoms are sorted by the ids of their attributes, usually the order
in which they were declared. In 0.8 they were sorted by name.

## When two values are the same

Indexes, joins, predicates, lookup refs, unique attributes and `d/transact` now
answer alike, with and without the query planner.

- **Numbers are compared as numbers.** `1`, `1N`, `1.0` and `1.00M` are one value.
  `[?e :price 5]` finds `5.0`, `[(= ?x 5)]` holds for it, and a unique attribute
  without a declared type takes only one of them. In 0.8 it depended on the plan.
  The comparison is exact: the double `0.1` is not the decimal `0.1M`.
- **`NaN` is equal to itself** and greater than all other numbers. `0.0` and `-0.0`
  are one value.
- **Arrays** are equal if their elements are, as before.
- **An instant and a timestamp of the same time** are one value.

An attribute with one value has the form that was written last: after `1.0` over
`1` it is `1.0`, and the history has both. One with many values keeps the form it
has; to change it, retract the value and add it in the next transaction. A query
result can show either form where a join matches two that differ. Results that hold
both have a row for each, as the sets of Clojure do, and so do groups and
`count-distinct`.

`==` takes numbers only and is exact too. Clojure's own `=` is unchanged, so
compare values from Datahike in your program as you did before.

## The order of values

It is the same on the JVM and in JavaScript. `d/index-range`, `d/datoms` on
`:avet`, `:order-by`, `min` and `max` use it. What moved:

| Values | 0.8 | 0.9 |
|---|---|---|
| tuples | shorter ones first | by their elements; `[1]` before `[1 2]` before `[2]` |
| uuids | as signed numbers | as they are written |
| bytes | signed, `0xFF` before `0x00` | unsigned |
| arrays | shorter ones first | by their elements |
| strings with characters above U+FFFF | UTF-16 units | code points, like UTF-8 and PostgreSQL's `C` collation |
| several types in one attribute | by class name | booleans, numbers, times, dates, strings, keywords, symbols, uuids, bytes, arrays, tuples, sets, maps |

`<` and the like do not hold for two values of different types, such as a string
and a number, as before. Now they never raise an error either.

Text has to be valid Unicode: a string with half of a surrogate pair, which has no
UTF-8 form, is refused with `:transact/malformed-text`.

## Entity ids

Ids are allocated in the ranges of Datomic's partitions. An entity has an id from
`17592186044416`, an attribute from `2048`, a transaction from `13194139533312`.
An explicit `:db/id` for data has to lie in the range for data: small ids like
`{:db/id 1 :name "Ada"}` are refused with `:entity-id/reserved`. Use a tempid, a
negative number or a string, and read the id from `:tempids`.

Two databases with the same schema can number their attributes differently, if
they were declared in another order. So can two branches, for attributes they
declared after the fork. Compare by name, and never transact the datoms of one
into the other: pass `[:db/add e :person/name v]`. (Replaying into a fresh restore
that has no writes of its own is fine, see the cutover in
[migration.md](migration.md).)
