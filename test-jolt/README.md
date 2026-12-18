# Datahike on Jolt

Datahike runs on [Jolt 0.8.32](https://github.com/jolt-lang/jolt/releases/tag/v0.8.32), a Clojure on Chez Scheme, on Linux x86-64. This support is experimental: try it and tell us what breaks.

## What works

- `datahike.api` loads, and databases can be created, connected, transacted, queried (`q`, `pull`, `entity`, `datoms`, `seek-datoms`, `rseek-datoms`, `index-range`), filtered, and read as of, since and over history.
- Memory and file stores, with either serializer: Fressian, Konserve's default, and Boring (`{:config {:encoding {:serializer :BoringSerializer}}}`). A file store written by JVM Datahike opens on Jolt and the other way round, and either runtime can transact into it.
- `export-db` and `import-db`. A dump written on either runtime imports on the other, and doubles, floats, bigdecs with their scale, bigints, instants and refs keep their type and value.
- The Kabel writer: a Jolt process can connect to a JVM Datahike server with `:writer {:backend :kabel}`, transact through it, and sync a local replica.

Jolt uses persistent-sorted-set's portable nodes for its indices, so the JVM-only fast paths (the mutable forward cursor and the probe-driven query paths) are not used there. Not available on Jolt: the hitchhiker-tree index, the HTTP writer and server, the Java API, JSON through jsonista, and backends other than memory and file.

## Known gaps

[`jolt_runner.clj`](jolt_runner.clj) runs Datahike's own test namespaces that pass on Jolt. These do not yet:

- `core-test`: `clojure.data/diff` of two databases returns `(nil nil nil)`.
- `query-test`: returning maps (`:keys`/`:strs`/`:syms`), the memoized query parser and `:offset`.
- `query-interop-test` and its attribute-refs variant: calling Java methods in a query works; a missing method fails with a different error than on the JVM.
- `query-scan-resource-test`, `query-lookup-resource-test`: two resource-bound assertions that count the JVM's cursor seeks or chunked consumption.
- `audit-verify-test`: deep verification of a persistent-sorted-set index.
- `background-gc-test`, `backfill-effects-portable-test`, `store-test` (needs `count-slice` from persistent-sorted-set).
- `stress-test`: 10 000 concurrent `transact!` calls. Each pending call holds a thread on Jolt; on a loaded machine the process stalls with thousands of threads.

A bigint in the long range is a `Long` on Jolt, so a `:db.type/bigint` value such as `5N` reads back as `5`. Numbers are not boxed either: two equal longs are `identical?`, so `query-rules-test` skips its check that a rule keeps equal but non-identical values apart.

## Dependencies

Use [the consumer profile](deps.edn) as a starting point. Next to Datahike it names Jolt's providers for time, crypto and Fressian, and core.cache, which the JVM gets through core.async but Jolt does not. The `:kabel` alias adds Kabel 0.3.144, konserve-sync and Jolt's http-client for the Kabel writer.

```clojure
(require '[datahike.api :as d])
(def cfg {:store {:backend :file :path "/tmp/example" :id (random-uuid)
                  :config {:encoding {:serializer :BoringSerializer}}}})
(d/create-database cfg)
(def conn (d/connect cfg))
(d/transact conn [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])
(d/transact conn [{:name "Ada"}])
(d/q '[:find ?n :where [_ :name ?n]] @conn)
```

## Verification

`test-jolt/check.sh` runs on CI. It downloads Jolt 0.8.32, unless `JOLT` names an executable, and then:

- runs the Datahike test namespaces listed in `jolt_runner.clj` on Jolt (`jolt -M:test` from this directory runs them alone),
- creates a file store on each runtime under each serializer, updates it on the other and verifies it on the first,
- exports a dump on each runtime and imports it on the other,
- starts a JVM Kabel server, transacts from a Jolt client through it, and syncs the commit into a fresh Jolt replica.
