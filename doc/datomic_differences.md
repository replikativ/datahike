# Differences to Datomic Client API

Although Datahike supports a part of [Datomic's
API](https://docs.datomic.com/client-api/datomic.client.api.html), some
behavior is different using the different functions. Datahike supports part of the `datomic.client.api`:

[![cljdoc](https://badgen.net/badge/cljdoc/datahike/blue)](https://cljdoc.org/d/org.replikativ/datahike)

Without differences in the signature you may use the following like in Datomic:

- as-of
- datoms
- [db](#db)
- history
- pull
- q
- since
- [transact](#transact)

Please be aware that `q` returns sets instead of vectors. Only when using aggregates or `:with`, `q` returns a
vector. That is the behavior of Datascript.

The following functions from the `datahike.api` namespace are different from Datomic's client API:

- [connect](#connect)
- [create-database](#create-database)
- [database-exists?](#database-exists)
- [db-with](https://cljdoc.org/d/org.replikativ/datahike/0.3.6/api/datahike.api#db-with)
- [delete-database](#delete-database)
- [entity](https://cljdoc.org/d/org.replikativ/datahike/0.3.6/api/datahike.api#entity)
- [entity-db](https://cljdoc.org/d/org.replikativ/datahike/0.3.6/api/datahike.api#entity-db)
- [filter](https://cljdoc.org/d/org.replikativ/datahike/0.3.6/api/datahike.api#filter)
- [is-filtered](https://cljdoc.org/d/org.replikativ/datahike/0.3.6/api/datahike.api#is-filtered)
- [load-entities](https://cljdoc.org/d/org.replikativ/datahike/0.3.6/api/datahike.api#load-entities)
- [pull-many](https://cljdoc.org/d/org.replikativ/datahike/0.3.6/api/datahike.api#pull-many)
- [release](https://cljdoc.org/d/org.replikativ/datahike/0.3.6/api/datahike.api#release)
- [seek-datoms](https://cljdoc.org/d/org.replikativ/datahike/0.3.6/api/datahike.api#seek-datoms)
- [tempid](https://cljdoc.org/d/org.replikativ/datahike/0.3.6/api/datahike.api#tempid)
- [with](#with)

Additionally, datahike supports most functions from [datascript](https://github.com/tonsky/datascript)
in the `datahike.api` namespace.

These functions of Datomic are not yet implemented but considered candidates for future development:
- tx-range
- index-pull
- with-db

These functions are part of Datomics' distributed implementation and are currently not part of the
Datahike API:
- client
- administer-system
- db-stats
- list-databases
- sync

Async support is on our roadmap as well as running distributed Datahike.

## connect

Connects to an existing database given the configuration hash-map where Datomic
takes a client as argument. The specification for the configuration can be found
[here](./config.md).

[![cljdoc](https://badgen.net/badge/cljdoc/datahike/blue)](https://cljdoc.org/d/org.replikativ/datahike)

## create-database

Creates a new database with the given configuration hash-map where Datomic takes a client and an
arg-map as arguments. Additional optional parameters are `schema-mode`, `keep-history?`
and `initial-tx`. Have a look at the [configuration documentation](./config.md) for details.

[![cljdoc](https://badgen.net/badge/cljdoc/datahike/blue)](https://cljdoc.org/d/org.replikativ/datahike)

## delete-database

Deletes a database with the configuration hash-map as argument.

## database-exists?

Checks if a database exists with the configuration hash-map as argument.

## db

Since the database can be just de-referenced from the connection this function is
just a small wrapper for Datomic compliance.

```clojure
(db conn)
```
equivalent to:
```
@conn
```

## transact

Returns a hash map different from Datomics' as a report. The `:tx-meta` is not part
of Datomics' transaction report but apart from that the same keys are present. The
values are different records though.

[![cljdoc](https://badgen.net/badge/cljdoc/datahike/blue)](https://cljdoc.org/d/org.replikativ/datahike)

A local transaction function can access allocated tempids with
`[:db.fn/call-with-tempids f arg ...]`. Datahike calls
`(f tx-db tempids arg ...)` and applies the returned transaction data.
The immutable `tempids` map holds the bindings available when the
function runs. Read it again on each invocation because a retry can
assign different entity IDs.

## with

Applies transactions to an immutable database value and returns a new database
snapshot. It does not change the mutable database inside the connection unlike
[transact](#transact). It works quite the same as Datomics' `with` but does
not need a `with-db` function to work.

## Functions in queries

A Datomic peer calls any function or Java method on its classpath from a
query; Datomic Cloud requires custom functions to be deployed as ions and
listed under `:allow`. Datahike embedded behaves like the peer. The Datahike
server resolves only a curated pure subset of `clojure.core`, `clojure.string`
and functions registered with `datahike.query.resolve/register-fn!` or
`register-ns!`, the counterpart of the ion allow-list; see
[http-routes.md](http-routes.md#query-functions).

## Earlier names

An earlier name of a renamed entity works until another takes it, as in Datomic.
There are two differences. Datahike has the earlier names in `:db/formerIdents`.
And retracting a `:db/ident` frees the name, where in Datomic it goes on standing for
the entity: an attribute can be removed in Datahike.

## Ident bindings in queries

Datahike and Datomic both allow a bound keyword to name an entity in a later
pattern. Datahike returns no match when the ident is missing, or when a numeric
entity id is subsequently compared with a stored keyword. Datomic reports an
error in the recorded cases.

When a scan first binds an attribute variable, as `[?e ?a "alice"]` does, it
holds the id of the attribute, as in Datomic. An explicit input retains its own
representation. Comparing such a variable with a keyword, like
`[(= ?a :name)]`, finds nothing in Datomic. Datahike refuses the query and names
the clause to add: `[?a :db/ident ?name]`.
See [Ident bindings](query-engine.md#ident-bindings).

## Equal numbers

Datahike compares numbers as numbers wherever it compares values: `1`, `1N`, `1.0`
and `1.00M` are one value, in a pattern, a join, `=`, a lookup ref and a unique
attribute. In Datomic `[?e :price 5]` does not find a `5.0`, and only `==`, `<` and
the like compare the two as numbers. The reason is that a
database is read from JavaScript too, which has one class for `5` and `5.0`.

`<` and the like do not hold for values of different types, like a number and a
string. Datomic orders the types.

`NaN` is a value like others, equal to itself and after all numbers. Datomic loses
other values of an attribute that has a `NaN`. See
[Upgrading](./upgrading-0.9.md#when-two-values-are-the-same).

## The time of a transaction

`:db/txInstant` is not indexed by value, as it is in Datomic. `:aevt` lists the
transactions in order, and `d/as-of` and `d/since` take a time.
