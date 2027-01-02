# Upgrading to Datahike 0.9

Datahike 0.9 stores databases in a new format and does not open a 0.8 store. See
[Migration](./migration.md) for moving the data. This page is about the program:
what behaves differently, and how to find the places that need a change.

## Attributes are numbers in datoms

Every datom holds the id of its attribute, as in Datomic. In 0.8 that was the
option `:attribute-refs? true`; it is now the only way, for both values of
`:schema-flexibility`. Setting the option to `false` has no effect and logs a
warning.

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

## Attributes you do not declare

With `:schema-flexibility :read`, the first use of an attribute gives it an id.
That adds one `:db/ident` datom to the `:tx-data` of the transaction. Later
declaring a type for the attribute checks the values it already has.

Names in the `db` namespaces are Datahike's. An unknown one, like `:db/type`, is
refused, where 0.8 stored it. A name must be a keyword; strings are refused.

## The order of datoms

An entity's datoms are sorted by the ids of their attributes, usually the order
in which they were declared. In 0.8 they were sorted by name.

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
