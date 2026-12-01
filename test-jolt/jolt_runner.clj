;; Datahike's test namespaces that run on Jolt. A namespace not listed here
;; either tests something Jolt does not have (the hitchhiker-tree index, JSON
;; through jsonista, the HTTP server) or has a known gap; see README.md.
(ns jolt-runner
  (:require [clojure.test :as t]))

(def namespaces
  '[datahike.test.api-test
    datahike.test.array-test
    datahike.test.as-of-resolution-test
    datahike.test.attribute-refs.datoms-test
    datahike.test.attribute-refs.db-test
    datahike.test.attribute-refs.differences-test
    datahike.test.attribute-refs.entity-test
    datahike.test.attribute-refs.pull-api-test
    datahike.test.attribute-refs.query-find-specs-test
    datahike.test.attribute_refs.query-fns-test
    datahike.test.attribute-refs.query-not-test
    datahike.test.attribute-refs.query-or-test
    datahike.test.attribute-refs.query-pull-test
    datahike.test.attribute_refs.query-rules-test
    datahike.test.attribute-refs.query-test
    datahike.test.attribute-refs.temporal-search
    datahike.test.attribute-refs.transact-test
    datahike.test.attribute-refs.tuples-test
    datahike.test.attr-preds-test
    datahike.test.blob-identity-test
    datahike.test.cache-test
    datahike.test.cljs-pattern-scan-test
    datahike.test.components-test
    datahike.test.datom-test
    datahike.test.db-equality-symmetry-test
    datahike.test.db-hash-test
    datahike.test.db-test
    datahike.test.delete-database-test
    datahike.test.dependency-tracking-test
    datahike.test.entity-spec-test
    datahike.test.entity-test
    datahike.test.env-test
    datahike.test.experimental.anomaly-test
    datahike.test.experimental-diff-portable-test
    datahike.test.experimental.graph-test
    datahike.test.experimental.graph-util-test
    datahike.test.explode-test
    datahike.test.filter-test
    datahike.test.gc-test
    datahike.test.ident-test
    datahike.test.index-test
    datahike.test.insert
    datahike.test.listener-ack-test
    datahike.test.listen-test
    datahike.test.lookup-refs-test
    datahike.test.lru-test
    datahike.test.lru-weighted-property-test
    datahike.test.lru-weighted-test
    datahike.test.metrics-test
    datahike.test.migrate-digest-test
    datahike.test.migrate-fs-test
    datahike.test.migrate-manifest-test
    datahike.test.migrate-sort-test
    datahike.test.migrate-store-test
    datahike.test.net-effect-test
    datahike.test.online-gc-test
    datahike.test.optimistic-test
    datahike.test.prepared-execution-test
    datahike.test.pull-api-test
    datahike.test.purge-reference-test
    datahike.test.purge-test
    datahike.test.query-aggregates-test
    datahike.test.query-binding-seam-test
    datahike.test.query-cache-test
    datahike.test.query-cartesian-test
    datahike.test.query-collection-binding-test
    datahike.test.query-cyclic-join-test
    datahike.test.query-find-specs-test
    datahike.test.query-fns-test
    datahike.test.query-join-resource-test
    datahike.test.query-language-test
    datahike.test.query-merge-slot-test
    datahike.test.query-nonground-value-test
    datahike.test.query-not-test
    datahike.test.query-or-test
    datahike.test.query-probe-value-test
    datahike.test.query-pull-test
    datahike.test.query-resource-additional-test
    datahike.test.query-resource-test
    datahike.test.query-rules-test
    datahike.test.query-scoped-input-test
    datahike.test.query-stats-test
    datahike.test.redundant-assertion-test
    datahike.test.reference-test
    datahike.test.schema-ident-rename-test
    datahike.test.schema-test
    datahike.test.secondary-vt-test
    datahike.test.sort-test
    datahike.test.specification-test
    datahike.test.store-ref-test
    datahike.test.store-registry-test
    datahike.test.stress-test
    datahike.test.temporal-insert-test
    datahike.test.time-variance-test
    datahike.test.transact-test
    datahike.test.tuples-test
    datahike.test.tx-preds-test
    datahike.test.unstructured-test
    datahike.test.upsert-test
    datahike.test.validation-test
    datahike.test.valid-time-test
    datahike.test.value-comparison-test
    datahike.test.versioning-test])

(defn -main [& _]
  (apply require namespaces)
  (let [summary (apply t/run-tests namespaces)]
    (shutdown-agents)
    (when-not (and (pos? (:test summary)) (t/successful? summary))
      (System/exit 1))
    (System/exit 0)))
