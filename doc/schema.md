# Schema

A schema declares attributes: their names, types and cardinality. What is declared
is checked with every transaction. `:schema-mode` says what happens to an attribute
that is not declared. Choose it when you create the database; it cannot be changed
later.

| `:schema-mode` | An undeclared attribute | Use it for |
|---|---|---|
| `:closed` (default) | is an error | production systems, data whose shape is known |
| `:open` | is installed by its first use, without a type | prototypes, evolving or heterogeneous data |

In Datahike 0.8 the option was called `:schema-flexibility`, with `:write` for
`:closed` and `:read` for `:open`. Those names are still accepted.

## Open databases

```clojure
(require '[datahike.api :as d])

(def cfg {:store {:backend :memory :id #uuid "550e8400-e29b-41d4-a716-446655440010"} :schema-mode :open})

(d/create-database cfg)

(def conn (d/connect cfg))

;; now you can add any arbitrary data
(d/transact conn {:tx-data [{:any "Data"}]})
```

An undeclared attribute holds one value per entity, of any type, and each value
keeps its own type. Declare the attributes that need more: references, several
values, uniqueness.

**An attribute can be declared after it was used.** Its current values have to be
of the declared type, otherwise the transaction is refused. Converting the values
and declaring the type can be one transaction. Values that were replaced or
retracted earlier stay in the history as they were. The exceptions are the types
`:db.type/ref`, `:db.type/tuple` and `:db.type/store-ref`, for which the history
has to fit as well.

## Closed databases

Define your schema before adding data. It is stored in the database, so you transact it like any other data.

```clojure
(require '[datahike.api :as d])

;; :closed is the default, so we may also skip the setting
(def cfg {:store {:backend :memory :id #uuid "550e8400-e29b-41d4-a716-446655440011"} :schema-mode :closed})

(d/create-database cfg)

(def conn (d/connect cfg))

;; define a simple schema
(def schema [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])

;; transact it
(d/transact conn {:tx-data schema})

;; now we can transact data based on the provided schema
(d/transact conn {:tx-data [{:name "Alice"}]})
```

The schema definition is for the most part compliant with Datomic's
[approach](https://docs.datomic.com/on-prem/schema.html). Required are three
attributes:

- `:db/ident`: the name of the attribute, defined as a keyword with optional
  namespace, e.g. `:user/name`
- `:db/valueType`: the type of the value associated with an attribute, e.g. `db.type/string`, see
  [below](#supported-value-types) for supported types
- `:db/cardinality`: the cardinality of the value, whether the value is a single
  value or a set of values, can be either `:db.cardinality/one` or `db.cardinality/many`

Additionally, the following optional attributes are supported:

- `db/doc`: the documentation for the attribute as a string
- `db/unique`: a uniqueness constraint on the attribute for a given value, can
  be either `db.unique/value` (only one entity with this attribute can have the same value) or `db.unique/identity`(only one entity can have
  the value for this attribute with upsert enabled)
- `db/index`: indicates whether an index for the attribute's value should be
  created as a boolean
- `db/isComponent`: indicates that an attribute of type `:db.type/ref` references a subcomponent of the entity that has the attribute (for cascading retractions)
- if `:db/valueType` is `:db.type/tuple`, one of:
  - `db/tupleAttrs`: a collection of attributes that make up the tuple (for [composite tuples](https://docs.datomic.com/on-prem/schema/schema.html#composite-tuples))
  - `db/tupleTypes`: a collection of 2-8 types that make up the tuple (for [heterogeneous fixed length tuples](https://docs.datomic.com/on-prem/schema/schema.html#heterogeneous-tuples))
  - `db/tupleType`: the type of the tuple elements (for [homogeneous variable length tuples](https://docs.datomic.com/on-prem/schema/schema.html#homogeneous-tuples))

### Supported value types

The following types are currently support in datahike:

| Value Type        | Corresponding Type   |
| ----------------- | -------------------- |
| `db.type/bigdec`  | java.math.BigDecimal |
| `db.type/bigint`  | clojure.lang.BigInt  |
| `db.type/boolean` | Boolean              |
| `db.type/double`  | Double               |
| `db.type/float`   | Float                |
| `db.type/instant` | java.util.Date, in milliseconds |
| `db.type/timestamp` | java.time.Instant, in nanoseconds |
| `db.type/date` | java.time.LocalDate, a calendar day without a time zone |
| `db.type/keyword` | clojure.lang.Keyword |
| `db.type/long`    | java.lang.Long       |
| `db.type/ref`     | java.lang.Long       |
| `db.type/string`  | String               |
| `db.type/symbol`  | clojure.lang.Symbol  |
| `db.type/uuid`    | java.util.UUID       |
| `db.type/tuple`   | clojure.lang.Vector  |

**An attribute stores one representation of its type.** A value of another class
is converted if that keeps the value, and refused otherwise. `7` is stored as
`7.0` in a double attribute and as `7N` in a bigint one. A double such as `0.1`,
which a float cannot hold exactly, is refused by a float attribute: convert it
with `(float 0.1)`, or declare the attribute `:db.type/double`.

**Moments and days.** `:db.type/instant` is Datomic's type. A
`:db.type/timestamp` also keeps micro- and nanoseconds. Each accepts the
other's class, and an instant attribute refuses a fraction of a millisecond.
Write constants in queries as the class the attribute stores. A `:db.type/date`
is a day such as a birthday; turn a moment into one yourself, since the day
depends on the time zone. Datomic has neither new type.

ClojureScript reads timestamps and dates as the types of `datahike.time`.
`time/parse-timestamp` and `time/parse-date` make them, their `str` is ISO 8601,
and `Temporal.Instant` and `Temporal.PlainDate` can be transacted directly.

The schema is validated using [clojure.spec](https://clojure.org/guides/spec). For additional validation beyond schema, see [Entity Specs](entity_spec.md).

### Tuple Examples

Tuples store multiple values together as a single attribute. Datahike supports three tuple types:

#### Composite Tuples
Composite tuples combine existing attributes into a compound key:

```clojure
;; Define the component attributes
(def schema [{:db/ident :user/first-name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
             {:db/ident :user/last-name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
             ;; Composite tuple combining first and last name
             {:db/ident :user/full-name
              :db/valueType :db.type/tuple
              :db/tupleAttrs [:user/first-name :user/last-name]
              :db/cardinality :db.cardinality/one
              :db/unique :db.unique/identity}])

(d/transact conn {:tx-data schema})
(d/transact conn {:tx-data [{:user/first-name "Alice" :user/last-name "Smith"}]})

;; Query by the composite tuple
(d/q '[:find ?e :where [?e :user/full-name ["Alice" "Smith"]]] @conn)
```

#### Heterogeneous Fixed-Length Tuples
Fixed-length tuples with different types for each position:

```clojure
;; Geographic coordinate: [latitude longitude elevation]
(def schema [{:db/ident :location/coordinates
              :db/valueType :db.type/tuple
              :db/tupleTypes [:db.type/double :db.type/double :db.type/long]
              :db/cardinality :db.cardinality/one}])

(d/transact conn {:tx-data schema})
(d/transact conn {:tx-data [{:location/coordinates [37.7749 -122.4194 52]}]})
```

#### Homogeneous Variable-Length Tuples
Variable-length tuples where all elements have the same type:

```clojure
;; RGB color values
(def schema [{:db/ident :color/rgb
              :db/valueType :db.type/tuple
              :db/tupleType :db.type/long
              :db/cardinality :db.cardinality/one}])

(d/transact conn {:tx-data schema})
(d/transact conn {:tx-data [{:color/rgb [255 128 0]}]})
```

### Renaming

Assert another `:db/ident`. Datoms refer to an attribute by its number, so the data
stays where it is:

```clojure
(d/transact conn [[:db/add :user/name :db/ident :user/full-name]])
```

**The earlier name keeps working**, in transactions, queries, `d/pull`, `d/entity`
and index lookups, so programs can change one after the other. It stands for the
attribute until another entity takes it as its `:db/ident`.

- Datahike answers with the present name: in `d/ident`, `d/schema`, `(d/pull db '[*] e)`
  and the keys of an entity. Only a pull pattern that asks for the earlier name gets it
  as the key.
- Composite tuples and entity specs that name the attribute follow.
- Views of the past, such as `d/as-of`, go by the names of today.
- `:db/formerIdents` of the entity has its earlier names. To free one,
  `[:db/retract :user/full-name :db/formerIdents :user/name]`.
- Retracting the `:db/ident` of an entity without giving it another one frees all its
  names.
- An attribute that a secondary index covers cannot be renamed.

The same holds for other entities with a `:db/ident`, such as the values of an
enumeration.

### Schema Migration

Updating existing schema is discouraged as it may cause data inconsistencies. Only updates to `:db/ident`, `:db/cardinality`, `:db/unique` and `:db/index` are supported.

**Recommended migration strategies:**

1. **Add new attributes** - Create a new attribute and migrate data, deprecating the old one
2. **Export and reimport** - Export data, create new database with updated schema, transform and import data
3. **Use norms** - For systematic schema changes across environments, use [Norms (Database Migrations)](norms.md)

## Common Schema Patterns

### User Profile

```clojure
(def user-schema
  [{:db/ident :user/id
    :db/valueType :db.type/uuid
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity
    :db/doc "Unique user identifier"}

   {:db/ident :user/email
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity
    :db/doc "User email address"}

   {:db/ident :user/name
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}

   {:db/ident :user/roles
    :db/valueType :db.type/keyword
    :db/cardinality :db.cardinality/many
    :db/doc "User roles (admin, editor, viewer)"}

   {:db/ident :user/created-at
    :db/valueType :db.type/instant
    :db/cardinality :db.cardinality/one
    :db/index true}])
```

### Blog Post with References

```clojure
(def blog-schema
  [{:db/ident :post/id
    :db/valueType :db.type/uuid
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}

   {:db/ident :post/title
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}

   {:db/ident :post/content
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}

   {:db/ident :post/author
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/one
    :db/doc "Reference to user entity"}

   {:db/ident :post/tags
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/many}

   {:db/ident :post/published-at
    :db/valueType :db.type/instant
    :db/cardinality :db.cardinality/one
    :db/index true}])
```

### Hierarchical Data (Organization Chart)

```clojure
(def org-schema
  [{:db/ident :employee/id
    :db/valueType :db.type/uuid
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}

   {:db/ident :employee/name
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}

   {:db/ident :employee/manager
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/one
    :db/doc "Reference to manager (also an employee)"}

   {:db/ident :employee/department
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/one
    :db/doc "Reference to department entity"}

   {:db/ident :department/name
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}])
```

### Component Entities (Cascading Deletion)

```clojure
(def order-schema
  [{:db/ident :order/id
    :db/valueType :db.type/uuid
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}

   {:db/ident :order/items
    :db/valueType :db.type/ref
    :db/cardinality :db.cardinality/many
    :db/isComponent true
    :db/doc "Line items are components - deleted when order is deleted"}

   {:db/ident :item/product-id
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}

   {:db/ident :item/quantity
    :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one}

   {:db/ident :item/price
    :db/valueType :db.type/bigdec
    :db/cardinality :db.cardinality/one}])
```
