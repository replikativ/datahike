(ns datahike.test.nodejs-test
  (:require [cljs.test :refer [deftest is async testing] :as t]
            [cljs.reader]
            [datahike.api :as d]
            [datahike.config :as config]
            [datahike.credentials :as credentials]
            [konserve.secret :as secret]
            [clojure.string :as str]
            [datahike.index.audit :as ia]
            [datahike.audit :as audit]
            [datahike.gc :as gc]
            [datahike.online-gc :as online-gc]
            [datahike.versioning :as v]
            [datahike.writing :as dw]
            [datahike.tx-preds :as txp]
            [datahike.writer :as writer]
            [datahike.test.async :refer-macros [deftest-async]]
            [taoensso.trove :as trove]
            [konserve.core :as k]
            [fress.impl.bigdec :as fbd] ;; cljs BigDecimal — :db.type/bigdec value type
            [konserve.node-filestore :as nfs] ;; Register :file backend for Node.js
            [clojure.core.async :refer [go <!] :include-macros true]
            [cljs.nodejs :as nodejs]
            ;; Sibling test namespaces — included so `bb node-cljs-test`
            ;; covers them too.
            [datahike.test.index-test]
            [datahike.test.cbor-values-test]
            [datahike.test.value-types-test]
            [datahike.test.cljs-tiered-storage-test]
            [datahike.test.cljs-pattern-scan-test]
            [datahike.test.optimistic-test]
            [datahike.test.purge-test]
            [datahike.test.reference-test]
            [datahike.test.purge-reference-test]
            [datahike.test.dependency-tracking-test]
            [datahike.test.valid-time-test]
            [datahike.test.backfill-effects-portable-test]
            ;; Portable query suites — exercise the query-engine paths that were
            ;; JVM-only (NOT-JOIN, OR, aggregates, recursive rules) on cljs too.
            [datahike.test.time-variance-test]
            [datahike.test.query-not-test]
            [datahike.test.query-or-test]
            [datahike.test.query-aggregates-test]
            [datahike.test.query-rules-test]
            [datahike.test.query-fixpoint-test]
            [datahike.test.query-language-test]
            ;; The binding-seam law. It is .cljc, but a .cljc test only runs on
            ;; cljs if it is listed HERE — and that gap is exactly why a CLJS
            ;; merge kernel kept the pre-law behaviour while every JVM run was
            ;; green. Same shape as #917: the twin nobody executed.
            [datahike.test.array-test]
            [datahike.test.query-binding-seam-test]
            [datahike.test.query-collection-binding-test]
            [datahike.test.query-resource-test]
            [datahike.test.query-join-resource-test]
            [datahike.test.query-resource-integration-test]
            [datahike.test.query-resource-additional-test]
            [datahike.test.query-probe-value-test]
            [datahike.test.query-prepared-rebind-test]
            [datahike.test.query-merge-eq-test]
            [datahike.test.result-cache-eligibility-test]
            [datahike.test.query-keyword-positions-test]
            [datahike.test.query-scan-resource-test]
            [datahike.test.query-lookup-resource-test]
            ;; Background GC (start-background-gc! / gc-storage!) — portable smoke.
            [datahike.test.background-gc-test]
            [datahike.test.metrics-test]
            ;; :db.type/store-ref — blob GC contract, content-addressing, external
            ;; blobs (mark-without-sweep). Exercises with-unreferenced-writes on cljs.
            [datahike.test.store-ref-test]
            [datahike.test.store-registry-test]
            [datahike.kabel.cleanup-async-test]
            [datahike.test.async-storage-test]
            [datahike.test.async-index-test]
            [datahike.test.async-query-test]
            [datahike.test.async-transaction-test]
            [datahike.test.model-test]
            [datahike.test.tx-fn-test]
            [datahike.test.tx-callback-test]
            [datahike.test.writer-release-test]
            [datahike.test.split-batch-test]
            [datahike.test.transaction-invariants-test]
            [datahike.test.commit-ack-test]
            [datahike.test.query-stats-test]
            [datahike.test.read-parity-test]
            ;; konserve-sync reachability walker — follows store-ref values so a
            ;; referenced blob replicates (a browser subscriber walks the same way).
            [datahike.kabel.walker-test]
            ;; Portable graph algorithms.
            [datahike.test.experimental.graph-util-test]
            [datahike.test.experimental.graph-test]
            [datahike.test.experimental.anomaly-test]
            ;; datahike.experimental.diff — the async arm of diff/tx-range, which
            ;; only cljs executes.
            [datahike.test.experimental-diff-portable-test]
            ;; import-source on Node in the mode Node actually uses (no :sync?).
            ;; `default-sync?` is FALSE here, so the async path is the DEFAULT —
            ;; and it is the one that broke while being written.
            ;; NOTE: requiring is NOT enough — `-main` below enumerates the
            ;; namespaces it runs, so a namespace added here and not there
            ;; compiles, reports nothing, and leaves the suite total unchanged.
            [datahike.test.migrate-import-source-node-test]
            ;; Weighted LRU query-cache — the cljs WeightedLRU deftype has its
            ;; own implementation, so cover it (unit + test.check property) here.
            [datahike.test.lru-weighted-test]
            [datahike.test.lru-weighted-property-test]
            ;; Attribute-value constraints — registry resolution (pure, here)
            ;; and an async enforcement test below.
            [datahike.test.attr-preds-test]
            [datahike.test.tx-preds-test]
            [datahike.test.listener-ack-test]
            ;; Dump digests. A dump written on the JVM is verified here, so the
            ;; SHA-256 and the xor64+sum64 semantic digest must come out
            ;; bit-identical — and 64-bit arithmetic is exactly what cljs does
            ;; not have. Pinned against literal constants on both platforms.
            [datahike.test.migrate-digest-test]
            ;; The konserve-store dump medium, async — the only mode that exists
            ;; here, and the branch the JVM suite never exercises.
            [datahike.test.migrate-store-test]
            ;; The filesystem seam. A dump directory is a FORMAT — plain files,
            ;; byte-identical whoever wrote them — so Node has to produce the
            ;; same bytes the JVM does, through entirely different code.
            [datahike.test.migrate-fs-test]
            ;; The portable half of `migrate` — capabilities, the memory
            ;; estimate, norm-val's typed arrays. Nothing on cljs REQUIRED
            ;; `migrate.manifest`, so none of its cljs branches were even
            ;; compiled until this.
            [datahike.test.migrate-manifest-test]
            ;; Blob content ids must be IDENTICAL across platforms — the id is
            ;; the datom value, the konserve key AND the dump filename.
            [datahike.test.blob-identity-test]
            ;; the external merge sort, which runs here now that it no longer
            ;; speaks java.io.File and java.util.PriorityQueue.
            [datahike.test.migrate-sort-test]
            [datahike.test.sort-test]
            [datahike.test.value-comparison-test]
            [datahike.test.value-identity-test]
            [datahike.test.former-ident-test]
            [datahike.test.schema-mode-test]
            [datahike.test.transaction-rules-test]
            [datahike.test.value-test]
            ;; the streaming bulk index build, which runs here now that
            ;; persistent-sorted-set has a cljs `from-sorted-seq`.
            [datahike.test.bulk-build-node-test]
            ;; export/import ON NODE — the point of the whole conversion.
            [datahike.test.migrate-node-test]
            [datahike.test.migrate-fault-node-test]
            ;; Portable .cljc suites include storeless db-with tests as well
            ;; as connection tests that await the default CLJS writer.
            ;; Not registered, and why:
            ;;  - all or nearly all tests use the synchronous connection API
            ;;    (needs a deftest-async port): api, as-of-resolution,
            ;;    audit-verify, cache, db-equality-symmetry,
            ;;    db-hash, delete-database, entity-spec, insert, listen,
            ;;    net-effect, online-gc, prepared-execution, query-cache,
            ;;    query-cartesian, query-cyclic-join, query-ident-input,
            ;;    query-merge-slot, query-nonground-value, query-scoped-input,
            ;;    redundant-assertion, schema-ident-rename, schema,
            ;;    store, stress, temporal-insert, upsert-impl, versioning
            ;;  - JVM-only: gc (blocking <??, java.util.Date), json (jsonista)
            ;;  - cljs bug: unstructured (datahike.experimental.unstructured
            ;;    uses clojure.core/bytes?, which cljs lacks; does not compile)
            [datahike.test.attribute-ids-test]
            [datahike.test.components-test]
            [datahike.test.composite-tuples-test]
            [datahike.test.config-test]
            [datahike.test.core-test]
            [datahike.test.datom-test]
            [datahike.test.db-test]
            [datahike.test.entity-test]
            [datahike.test.env-test]
            [datahike.test.explode-test]
            [datahike.test.filter-test]
            [datahike.test.ident-test]
            [datahike.test.lookup-refs-test]
            [datahike.test.lru-test]
            [datahike.test.pull-api-test]
            [datahike.test.query-find-specs-test]
            [datahike.test.query-fns-test]
            [datahike.test.query-interop-test]
            [datahike.test.query-pull-test]
            [datahike.test.query-test]
            [datahike.test.secondary-vt-test]
            [datahike.test.specification-test]
            [datahike.test.transact-test]
            [datahike.test.tuples-test]
            [datahike.test.entity-ids-test]
            [datahike.test.upsert-test]
            [datahike.test.validation-test]))

;; Hook cljs.test's end-of-run callback so the Node process exits with
;; status 0 only when all tests pass. The previous setup always exited
;; 0 (via a fixed `(.exit js/process 0)` inside the last deftest's
;; finally-clause), which silently masked failing tests in CI.
(defmethod t/report [::t/default :end-run-tests] [m]
  (.exit js/process (if (and (pos? (:test m)) (t/successful? m)) 0 1)))

(def ^js fs (nodejs/require "fs"))
(def ^js path (nodejs/require "path"))
(def ^js os (nodejs/require "os"))

(defn tmp-dir []
  (let [dir (path.join (os.tmpdir) (str "datahike-node-test-" (rand-int 100000)))]
    dir))

(defn tmp-path
  "`nm` under the platform's temp directory.

   The paths built with this are deliberately FIXED, unlike everything reached
   through `tmp-dir` above: each one is either an artifact a JVM script drops
   for a probe test to pick up, or a store left behind on purpose so the
   buffering can be inspected afterwards. A fresh unique directory would defeat
   both. Only the ROOT stops being assumed to be a POSIX `/tmp`."
  [nm]
  (path.join (os.tmpdir) nm))

(deftest initial-transaction-errors-reach-the-creator
  (async done
         (go
           (let [cfg {:store {:backend :memory :id (random-uuid)}
                      :schema-flexibility :write}]
             (try
               (let [result (<! (d/create-database
                                 (assoc cfg :initial-tx [[:db/add 17592186050017 :undeclared 1]])))]
                 (is (instance? js/Error result))
                 (is (= :transact/schema (:error (ex-data result))))
                 (is (= :undeclared (:attribute (ex-data result)))))
               ;; Creation succeeded. Reopen and install the missing schema.
               (let [conn (<! (d/connect cfg {:sync? false}))]
                 (try
                   (is (empty? (d/datoms @conn :eavt 17592186050017)))
                   (is (map? (<! (d/transact! conn [{:db/ident :undeclared
                                                     :db/valueType :db.type/long
                                                     :db/cardinality :db.cardinality/one}]))))
                   (finally (d/release conn))))
               (catch :default e (is false (str e)))
               (finally
                 (<! (d/delete-database cfg))
                 (done)))))))

(deftest transaction-backfill-option-is-local-in-cljs
  (async done
         (go
           (let [cfg {:store {:backend :memory :id (random-uuid)}
                      :schema-flexibility :write :allow-index-backfill? false}]
             (<! (d/create-database cfg))
             (let [conn (d/connect cfg)]
               (try
                 (<! (d/transact! conn
                                  (mapv (fn [ident]
                                          {:db/ident ident :db/valueType :db.type/string
                                           :db/cardinality :db.cardinality/one})
                                        [:option/left :option/right])))
                 (<! (d/transact! conn [{:option/left "left" :option/right "right"}]))
                 (let [report (<! (d/transact!
                                   conn {:tx-data [{:db/ident :option/left :db/index true}]
                                         :tx-options {:allow-index-backfill? true}}))]
                   (is (some? (:db-after report)))
                   (is (= 1 (count (d/datoms (d/db conn) :avet :option/left "left"))))
                   (is (false? (get-in (d/db conn) [:config :allow-index-backfill?]))))
                 (is (instance? js/Error
                                (<! (d/transact! conn [{:db/ident :option/right :db/index true}]))))
                 (catch :default e (is false (str e)))
                 (finally
                   (d/release conn)
                   (<! (d/delete-database cfg))
                   (done))))))))

(deftest ordered-unique-upgrade-in-cljs
  (async done
         (go
           (let [cfg {:store {:backend :memory :id (random-uuid)}
                      :schema-flexibility :write}]
             (<! (d/create-database cfg))
             (let [conn (d/connect cfg)]
               (try
                 (doseq [indexed? [false true]]
                   (let [attr (if indexed? :ordered/indexed :ordered/unindexed)
                         upgrade {:tx-data [[:db/add attr :db/unique :db.unique/value]]
                                  :tx-options {:allow-index-backfill? true}}]
                     (<! (d/transact! conn [{:db/ident attr :db/valueType :db.type/string
                                             :db/cardinality :db.cardinality/one
                                             :db/index indexed?}]))
                     (<! (d/transact! conn [[:db/add 17592186050100 attr "z"]
                                            [:db/add 17592186050101 attr "a"]
                                            [:db/add 17592186050102 attr "z"]]))
                     (let [before (d/db conn)]
                       (is (instance? js/Error (<! (d/transact! conn upgrade))))
                       (is (= (:max-tx before) (:max-tx (d/db conn)))))
                     (let [report (<! (d/transact! conn
                                                   (update upgrade :tx-data
                                                           #(into [[:db/add 17592186050102 attr "b"]] %))))]
                       (is (some? (:db-after report)))
                       (is (= ["a" "b" "z"]
                              (mapv :v (d/datoms (d/db conn) :avet attr)))))))
                 (catch :default e (is false (str e)))
                 (finally
                   (d/release conn)
                   (<! (d/delete-database cfg))
                   (done))))))))

(deftest bigint-index-orders-by-value
  ;; A :db.type/bigint index on ClojureScript ordered two BigInts by a hash
  ;; that changes on every call, so its AVET order and lookups depended on
  ;; when they were asked. Values beyond 2^53 are what a JVM BigInteger reads
  ;; back as through fress.
  (async done
         (go
           (let [cfg {:store {:backend :memory :id (random-uuid)}
                      :schema-flexibility :write :keep-history? false}
                 values (mapv js/BigInt ["12345678901234567890" "-3" "0" "9007199254740993"
                                         "-98765432109876543210" "42" "7" "100000000000000000000"])]
             (<! (d/create-database cfg))
             (let [conn (d/connect cfg)]
               (try
                 (<! (d/transact! conn [{:db/ident :n :db/valueType :db.type/bigint
                                         :db/cardinality :db.cardinality/one :db/index true}]))
                 (<! (d/transact! conn (mapv (fn [v] {:n v}) values)))
                 (let [db (d/db conn)
                       avet (map :v (d/datoms db :avet :n))]
                   (is (= (map str (sort (fn [x y] (cond (< x y) -1 (> x y) 1 :else 0)) values))
                          (map str avet))
                       "AVET holds the BigInts in value order")
                   (doseq [v values]
                     (is (= 1 (count (d/datoms db :avet :n (js/BigInt (str v)))))
                         (str "an equal BigInt finds " v))))
                 (catch :default e (is false (str "bigint index error: " (.-message e))))
                 (finally
                   (d/release conn)
                   (<! (d/delete-database cfg))
                   (done))))))))

(deftest bigdec-roundtrip-test
  ;; :db.type/bigdec must accept a fress `Bigdec` (unscaled js/BigInt + scale) in
  ;; cljs and round-trip it through a store. The spec was `(complement any?)` — it
  ;; rejected EVERY value, so a browser datahike could not store a decimal at all. Requires fress
  ;; ≥ 0.4.317 (BIGDEC handlers), arriving transitively via konserve.
  (async done
         (go
           (let [cfg    {:store {:backend :file :path (tmp-dir) :id (random-uuid)}
                         :schema-flexibility :write}
                 amount (fbd/bigdec (js/BigInt "12345") 2)] ;; 123.45
             (try
               (<! (d/create-database cfg))
               (let [conn (d/connect cfg)]
                 (<! (d/transact! conn [{:db/ident :price
                                         :db/valueType :db.type/bigdec
                                         :db/cardinality :db.cardinality/one}]))
                 (is (:db-after (<! (d/transact! conn [{:price amount}])))
                     "a :db.type/bigdec value is accepted + transacted in cljs")
                 (d/release conn))
               (let [conn (<! (d/connect cfg {:sync? false}))
                     eid  (d/q '[:find ?e . :where [?e :price _]] @conn)]
                 (testing "after reopening"
                   (is (some? eid) "the bigdec-bearing entity committed")
                   (is (fbd/bigdec? (:price (d/pull @conn [:price] eid)))
                       "the stored value reads back as a fress Bigdec")
                   (is (= amount (:price (d/pull @conn [:price] eid)))
                       "the :db.type/bigdec value round-trips unchanged")))
               (catch js/Error e
                 (is false (str "bigdec roundtrip error: " (.-message e)))))
             (<! (d/delete-database cfg))
             (done)))))

(deftest arrays-roundtrip-test
  ;; Without compression, what is read is a `Buffer`, whose `.slice` is a view.
  (async done
         (go
           (doseq [compressor [:none :zstd]]
             (let [cfg    {:store {:backend :file :path (tmp-dir) :id (random-uuid)
                                   :config {:encoding {:compressor {:type compressor}}}}
                           :schema-flexibility :write}
                   arrays {:v/bytes   (js/Uint8Array. #js [0 1 255])
                           :v/floats  (js/Float32Array. #js [1 -2.5])
                           :v/doubles (js/Float64Array. #js [0.1 -1e300])}]
               (try
                 (<! (d/create-database cfg))
                 (let [conn (<! (d/connect cfg {:sync? false}))]
                   (<! (d/transact! conn (vec (for [[a t] {:v/bytes :db.type/bytes :v/floats :db.type/float-array
                                                           :v/doubles :db.type/double-array}]
                                                {:db/ident a :db/valueType t :db/cardinality :db.cardinality/one}))))
                   (is (:db-after (<! (d/transact! conn [arrays]))))
                   (d/release conn))
                 (let [conn (<! (d/connect cfg {:sync? false}))]
                   (doseq [[a v] arrays
                           :let [stored (:v (first (d/datoms @conn :aevt a)))]]
                     (is (identical? (.-constructor v) (.-constructor stored)) (str compressor a))
                     (is (= (vec v) (vec stored)) (str compressor a)))
                   (d/release conn))
                 (catch :default e (is false (str compressor " " (.-message e)))))
               (<! (d/delete-database cfg))))
           (done))))

(deftest-async doubles-are-stored-as-doubles
  ;; JavaScript cannot tell 7.0 from 7. A JVM that opens the store can.
  (let [dir (tmp-dir)
        cfg {:store {:backend :file :path dir :id (random-uuid)
                     :config {:encoding {:compressor {:type :none}}}}
             :keep-history? true}
        stored? (fn [x]
                  (let [bytes (js/Buffer.alloc 9)]
                    (aset bytes 0 0xfb)
                    (.writeDoubleBE bytes x 1)
                    (boolean (some #(.includes (fs.readFileSync (path.join dir %)) bytes)
                                   (filter #(str/ends-with? % ".ksv") (fs.readdirSync dir #js {:recursive true}))))))
        one {:db/cardinality :db.cardinality/one}]
    (<! (d/create-database cfg))
    (try
      (let [conn (d/connect cfg)]
        (doseq [tx [[(assoc one :db/ident :x :db/valueType :db.type/double)
                     (assoc one :db/ident :n :db/valueType :db.type/long)
                     (assoc one :db/ident :t :db/valueType :db.type/tuple :db/tupleTypes [:db.type/double :db.type/long])
                     {:db/id 17592186044500 :x 7 :n 8 :t [9 10]}]
                    ;; its type comes with the same transaction
                    [(assoc one :db/ident :y :db/valueType :db.type/double) {:y 11}]]]
          (is (:db-after (<! (d/transact! conn tx)))))
        (is (= [true false true false true] (map stored? [7 8 9 10 11])))
        (is (= {:x 7 :n 8 :t [9 10]} (d/pull @conn [:x :n :t] 17592186044500)))
        (d/release conn true))
      (finally (<! (d/delete-database cfg))))))

(deftest byte-arrays-are-stored-as-uint8-test
  (async done
         (go
           (doseq [mode [:write :read]]
             (let [cfg    {:store {:backend :file :path (tmp-dir) :id (random-uuid)} :schema-flexibility mode}
                   signed (fn [] (js/Int8Array. #js [-1 0 1]))
                   stored (fn [conn] (mapv :v (d/datoms @conn :aevt :v/bytes)))
                   same?  (fn [vs] (and (= 1 (count vs))
                                        (identical? js/Uint8Array (.-constructor (first vs)))
                                        (= [255 0 1] (vec (first vs)))))]
               (try
                 (<! (d/create-database cfg))
                 (let [conn (<! (d/connect cfg {:sync? false}))]
                   (<! (d/transact! conn [{:db/ident :v/bytes :db/valueType :db.type/bytes
                                           :db/cardinality :db.cardinality/many}]))
                   (<! (d/transact! conn [[:db/add 17592186051000 :v/bytes (signed)]
                                          [:db/add 17592186051000 :v/bytes (js/Uint8ClampedArray. #js [255 0 1])]]))
                   (is (same? (stored conn)) (str mode))
                   (when (= :write mode)
                     (is (instance? js/Error (<! (d/transact! conn [[:db/add 17592186051000 :v/bytes (js/Float32Array. #js [1])]])))
                         "elements wider than a byte"))
                   (d/release conn))
                 (let [conn (<! (d/connect cfg {:sync? false}))]
                   (is (same? (stored conn)) (str mode " reopened"))
                   (<! (d/transact! conn [[:db/retract 17592186051000 :v/bytes (signed)]]))
                   (is (empty? (stored conn)) (str mode " retracted"))
                   (d/release conn))
                 (catch :default e (is false (str mode " " (.-message e)))))
               (<! (d/delete-database cfg))))
           (done))))

(deftest roundtrip-test
  (let [dir (tmp-dir)
        store-id (random-uuid)
        cfg {:store {:backend :file :path dir :id store-id}
             :keep-history? true
             :schema-flexibility :write}]
    (async done
           (go
             (try
          ;; Create database
               (let [created (<! (d/create-database cfg))]
                 (is created "Database created"))

          ;; Connect
               (let [conn (d/connect cfg)]
                 (is conn "Connection established")

            ;; Add schema
                 (let [schema-tx [{:db/ident :name
                                   :db/valueType :db.type/string
                                   :db/cardinality :db.cardinality/one}
                                  {:db/ident :age
                                   :db/valueType :db.type/long
                                   :db/cardinality :db.cardinality/one}]]
                   (let [report (<! (d/transact! conn schema-tx))]
                     (is (:db-after report) "Schema added")))

            ;; Transact data
                 (let [tx-report (<! (d/transact! conn [{:name "Alice" :age 30}
                                                        {:name "Bob" :age 25}]))]
                   (is (:db-after tx-report) "Data transacted")
                   (is (pos? (count (:tx-data tx-report))) "Datoms were added"))

            ;; A new file database compresses with zstd: recorded with the
            ;; database, and byte 2 in the header of what it wrote
                 (is (= {:type :zstd} (get-in @conn [:config :store :config :encoding :compressor]))
                     "zstd recorded for the new database")
                 (let [fs (js/require "fs")
                       blobs (filter #(.endsWith % ".ksv") (js->clj (.readdirSync fs dir)))]
                   (is (seq blobs) "blobs written")
                   (is (= #{2} (set (map #(aget (.readFileSync fs (str dir "/" %)) 2) blobs)))
                       "every blob is zstd"))

            ;; Verify data via datoms API
                 (let [all-datoms (vec (d/datoms @conn :eavt))
                       name-datoms (filter #(= (d/entid @conn :name) (:a %)) all-datoms)
                       age-datoms (filter #(= (d/entid @conn :age) (:a %)) all-datoms)]
                   (is (= 2 (count name-datoms)) "Found 2 name datoms")
                   (is (= 2 (count age-datoms)) "Found 2 age datoms"))

            ;; Pull API
                 (let [entities (d/q '[:find ?e :where [?e :name _]] @conn)
                       e1 (ffirst entities)]
                   (when e1
                     (let [pulled (d/pull @conn [:name :age] e1)]
                       (is (:name pulled) "Pull retrieved name")
                       (is (:age pulled) "Pull retrieved age"))))

            ;; Query API
                 (let [q1 (d/q '[:find ?e :where [?e :name _]] @conn)]
                   (is (= 2 (count q1)) "Single pattern: found 2 entities")
                   (is (every? #(number? (first %)) q1) "Single pattern: entity IDs are numbers"))

                 (let [q2 (d/q '[:find ?v :where [_ :name ?v]] @conn)
                       names (set (map first q2))]
                   (is (= 2 (count q2)) "Value query: found 2 names")
                   (is (contains? names "Alice") "Value query: found Alice")
                   (is (contains? names "Bob") "Value query: found Bob"))

                 (let [q3 (d/q '[:find ?e ?name ?age
                                 :where
                                 [?e :name ?name]
                                 [?e :age ?age]] @conn)
                       results (into {} (map (fn [[e name age]] [name {:e e :age age}]) q3))]
                   (is (= 2 (count q3)) "Join query: found 2 entity/name/age tuples")
                   (is (number? (get-in results ["Alice" :e])) "Join query: Alice has valid entity ID")
                   (is (= 30 (get-in results ["Alice" :age])) "Join query: Alice is 30")
                   (is (number? (get-in results ["Bob" :e])) "Join query: Bob has valid entity ID")
                   (is (= 25 (get-in results ["Bob" :age])) "Join query: Bob is 25"))

            ;; Entity API
                 (let [entities (d/q '[:find ?e :where [?e :name _]] @conn)
                       e1 (ffirst entities)]
                   (when e1
                     (let [entity (d/entity @conn e1)]
                       (is (:name entity) "Entity has name")
                       (is (:age entity) "Entity has age"))))

            ;; Update for history
                 (let [entities (d/q '[:find ?e :where [?e :name _]] @conn)
                       e1 (ffirst entities)]
                   (when e1
                     (<! (d/transact! conn [[:db/add e1 :age 31]]))))

            ;; Test as-of DB
                 (let [entities (d/q '[:find ?e :where [?e :name _]] @conn)
                       e1 (ffirst entities)
                       before-update-tx (:max-tx @conn)]
                   (when e1
                     (<! (d/transact! conn [[:db/add e1 :age 99]])))
                   (let [current-age-after (when e1 (:age (d/entity @conn e1)))]
                     (is (= 99 current-age-after) "Current DB shows updated age"))
                   (let [as-of-db (d/as-of @conn before-update-tx)
                         as-of-age (when e1 (:age (d/entity as-of-db e1)))]
                     (is (= 31 as-of-age) "as-of DB shows old age value")))

            ;; History DB
                 (let [hist-db (d/history @conn)
                       hist-datoms (vec (d/datoms hist-db :aevt :age))]
                   (is (>= (count hist-datoms) 4) "History contains multiple age values"))

                 (d/release conn))

          ;; Reconnect to verify persistence
               (let [conn2 (d/connect cfg)]
                 (is conn2 "Reconnected successfully")

                 (let [all-datoms (vec (d/datoms @conn2 :eavt))
                       name-datoms (filter #(= (d/entid @conn2 :name) (:a %)) all-datoms)]
                   (is (= 2 (count name-datoms)) "Data persisted after reconnect"))

            ;; Test different index access
                 (let [aevt-datoms (take 5 (d/datoms @conn2 :aevt))
                       avet-datoms (take 5 (d/datoms @conn2 :avet))]
                   (is (seq aevt-datoms) "Got datoms from AEVT index")
                   (is (seq avet-datoms) "Got datoms from AVET index"))

                 (d/release conn2))

          ;; Delete database
               (let [deleted (<! (d/delete-database cfg))]
                 (is (nil? deleted) "Database deleted"))

               (is (not (fs.existsSync dir)) "Directory removed")

               (catch js/Error e
                 (is false (str "Error: " (.-message e))))
               (finally
                 (done)))))))

(deftest branching-and-merge-test
  (let [dir (tmp-dir)
        cfg {:store {:backend :file :path dir :id (random-uuid)}
             :keep-history? false
             :schema-flexibility :write}]
    (async done
           (go
             (try
               ;; Create and connect
               (<! (d/create-database cfg))
               (let [conn (d/connect cfg)]

                 ;; Schema + data
                 (<! (d/transact! conn [{:db/ident :name
                                         :db/valueType :db.type/string
                                         :db/cardinality :db.cardinality/one}]))
                 (<! (d/transact! conn [{:name "Alice"}
                                        {:name "Bob"}]))

                 ;; Verify branches (should be just :main)
                 (let [bs (<! (d/branches conn))]
                   (is (contains? bs :main) "Default branch :main exists")
                   (is (= 1 (count bs)) "Only one branch initially"))

                 ;; Verify commit-id and parent-commit-ids
                 (let [cid (d/commit-id @conn)
                       pids (d/parent-commit-ids @conn)]
                   (is (uuid? cid) "commit-id is a UUID")
                   (is (set? pids) "parent-commit-ids is a set"))

                 ;; Branch
                 (<! (d/branch! conn :main :feature))
                 (let [bs (<! (d/branches conn))]
                   (is (= #{:main :feature} bs) "Feature branch created"))

                 ;; Connect to feature branch
                 (let [feat-conn (d/connect (assoc cfg :branch :feature))]

                   ;; Add data on feature
                   (<! (d/transact! feat-conn [{:name "Charlie"}]))
                   (let [feat-names (d/q '[:find ?n :where [_ :name ?n]] @feat-conn)
                         feat-name-set (set (map first feat-names))]
                     (is (contains? feat-name-set "Charlie") "Feature has Charlie")
                     (is (contains? feat-name-set "Alice") "Feature inherited Alice"))

                   ;; Main should not have Charlie
                   (let [main-names (d/q '[:find ?n :where [_ :name ?n]] @conn)
                         main-name-set (set (map first main-names))]
                     (is (not (contains? main-name-set "Charlie")) "Main does not have Charlie yet"))

                   ;; A parent that does not exist fails that merge only
                   (is (= :parent-does-not-exist-in-store
                          (:type (ex-data (<! (d/merge-db! conn #{:nope} [{:name "Nobody"}])))))
                       "Unknown merge parent is refused")

                   ;; Merge feature into main
                   (let [main-head (d/commit-id @conn)
                         merge-report (<! (d/merge-db! conn #{:feature} [{:name "Charlie"}]))]
                     (is (:db-after merge-report) "Merge produced db-after")
                     (is (= #{(d/commit-id @feat-conn)}
                            (disj (d/parent-commit-ids @conn) main-head))
                         "Merge commit has both heads as parents"))

                   ;; Main should now have Charlie
                   (let [main-names (d/q '[:find ?n :where [_ :name ?n]] @conn)
                         main-name-set (set (map first main-names))]
                     (is (contains? main-name-set "Charlie") "Main has Charlie after merge")
                     (is (contains? main-name-set "Alice") "Main still has Alice"))

                   ;; Feature can take over the merge commit
                   (let [report (<! (d/fast-forward! feat-conn :main))]
                     (is (= [] (:tx-data report)) "Fast-forward transacts nothing")
                     (is (= (d/commit-id @conn) (d/commit-id @feat-conn)) "Same commit on both branches"))
                   (let [head (d/commit-id @conn)
                         result (<! (d/compare-and-fast-forward! feat-conn head head))]
                     (is (= head (d/commit-id (:db-after result))))
                     (is (= :fast-forward/stale-head
                            (:type (ex-data (<! (d/compare-and-fast-forward! feat-conn (random-uuid) head)))))))
                   (<! (d/transact! conn [{:name "Dora"}]))
                   (<! (d/transact! feat-conn [{:name "Erik"}]))
                   (is (= :fast-forward/diverged
                          (:type (ex-data (<! (d/fast-forward! feat-conn :main)))))
                       "Diverged branches are refused")

                   ;; branch-as-db
                   (let [feat-db (<! (d/branch-as-db conn :feature))]
                     (is (some? feat-db) "branch-as-db returns a db"))

                   ;; commit-as-db
                   (let [cid (d/commit-id @conn)
                         cdb (<! (d/commit-as-db conn cid))]
                     (is (some? cdb) "commit-as-db returns a db"))

                   ;; Delete branch
                   (<! (d/delete-branch! conn :feature))
                   (let [bs (<! (d/branches conn))]
                     (is (= #{:main} bs) "Feature branch deleted"))

                   (d/release feat-conn))
                 (d/release conn))

               ;; Cleanup
               (<! (d/delete-database cfg))

               (catch js/Error e
                 (is false (str "Error: " (.-message e))))
               (finally
                 (done)))))))

(deftest release-finishes-accepted-transactions-test
  (async done
         (go
           (let [cfg {:store {:backend :file :path (tmp-dir) :id (random-uuid)}
                      :schema-flexibility :read}
                 names #(set (map first (d/q '[:find ?n :where [_ :name ?n]] %)))]
             (try
               (<! (d/create-database cfg))
               (let [conn (<! (d/connect cfg {:sync? false}))
                     txs (mapv #(d/transact! conn [{:name %}]) ["a" "b" "c"])]
                 (d/release conn)
                 ;; not awaited: the connect has to wait for them itself
                 (let [again (<! (d/connect cfg {:sync? false}))]
                   (is (= #{"a" "b" "c"} (names @again)))
                   (loop [txs txs]
                     (when-let [tx (first txs)]
                       (is (map? (<! tx)))
                       (recur (next txs))))
                   (let [tx (d/transact! again [{:name "d"}])]
                     (is (true? (<! (d/release again {:sync? false}))))
                     (is (map? (<! tx))))
                   (is (thrown? js/Error (d/release again {:sync? true})))))
               (<! (d/delete-database cfg))
               (catch js/Error e
                 (is false (str "Error: " (.-message e))))
               (finally (done)))))))

(deftest opaque-secondary-generation-roots-survive-cljs-test
  (testing "CLJS preserves JVM-owned immutable secondary addresses without loading their adapters"
    (async done
           (go
             (let [dir (tmp-dir)
                   cfg {:store {:backend :file :path dir :id (random-uuid)}
                        :keep-history? false
                        :schema-flexibility :write}
                   key-map {:type :scriptum
                            :format-version 2
                            :storage-owner :datahike
                            :snapshot-address (random-uuid)}
                   roots {:idx/opaque key-map}]
               (try
                 (<! (d/create-database cfg))
                 (let [conn (d/connect cfg)
                       db-with-opaque-root
                       (-> @conn
                           (assoc-in [:schema :idx/opaque]
                                     {:db.secondary/type :scriptum
                                      :db.secondary/attrs [:doc/body]
                                      :db.secondary/status :ready})
                           (assoc :secondary-index-keys roots))
                       write-error (try
                                     (dw/db->stored db-with-opaque-root true {})
                                     nil
                                     (catch js/Error failure failure))
                       store (:store @conn)
                       source-head (<! (k/get store :main nil {:sync? false}))]
                   (is (= :secondary/unavailable-durable-generations
                          (:type (ex-data write-error)))
                       "a runtime without the adapter cannot publish stale ready state")

                   ;; Model a JVM-written head. Branch creation reads the stored
                   ;; record and must copy its immutable addresses even though
                   ;; this CLJS process cannot instantiate Scriptum.
                   (<! (k/assoc store :main
                                (assoc source-head :secondary-index-keys roots)
                                {:sync? false}))
                   (<! (d/branch! conn :main :opaque-copy))
                   (is (= roots
                          (:secondary-index-keys
                           (<! (k/get store :opaque-copy nil {:sync? false}))))
                       "branching copies opaque generation addresses exactly")
                   (d/release conn))
                 (catch js/Error e
                   (is false (str "opaque secondary root error: " (.-message e))))
                 (finally
                   (<! (d/delete-database cfg))
                   (done))))))))

;; Reference adapter for the same rules used by synchronous db-with.
(defn- resident-mode? []
  (some #{"--resident-transactor"} (array-seq (.-argv js/process))))

(deftest-async default-writer-uses-selected-evaluator
  ;; Both evaluators return channels. Use different callback bodies to
  ;; prove which one actually ran, without overriding the writer.
  (let [cfg {:store {:backend :memory :id (random-uuid)} :schema-flexibility :read}
        marker (d/async-tx-fn
                (fn [_] [[:db/add 17592186050101 :path :resident]])
                (fn [_] (fn [resolve _]
                          (js/setTimeout #(resolve [[:db/add 17592186050101 :path :async]]) 0))))]
    (<! (d/create-database cfg))
    (let [conn (d/connect cfg)]
      (try
        (let [report (<! (d/transact! conn [[:db.fn/call marker]]))]
          (is (some? (:db-after report)) (when-not (:db-after report) (str report)))
          (is (= (if (resident-mode?) :resident :async)
                 (:path (d/entity @conn 17592186050101)))))
        (finally
          (d/release conn)
          (<! (d/delete-database cfg)))))))

(defn- resident-transact [old args]
  (txp/check-report (dw/transact! old args)))

(deftest-async online-gc-skips-headered-store
  ;; Only the resident evaluator records reclamation hints on the store.
  ;; Online GC is disabled on stores with a store header, which every new
  ;; database has: an explicit run collects nothing and leaves the hints to
  ;; offline GC.
  (let [cfg {:store {:backend :file :path (tmp-dir) :id (random-uuid)}
             :writer {:backend :self :write-fn-map {'transact! resident-transact}}
             :online-gc {:enabled? false}
             :commit-graph? false
             :crypto-hash? false :keep-history? false :schema-flexibility :write}]
    (try
      (is (map? (<! (d/create-database cfg))))
      (let [conn (d/connect cfg)]
        (try
          (is (some? (:db-after (<! (d/transact! conn [{:db/ident :name
                                                        :db/valueType :db.type/string
                                                        :db/cardinality :db.cardinality/one}])))))
          (is (some? (:db-after (<! (d/transact! conn [{:name "Alice"}])))))
          (is (some? (:db-after (<! (d/transact! conn [{:name "Bob"}])))))
          (let [store (:store @conn)
                freed (get-in store [:storage :freed-addresses])
                before @freed
                result (<! (online-gc/online-gc! store {:enabled? true :grace-period-ms 0 :sync? false}))]
            (is (seq before))
            (is (= 0 result))
            (is (= before @freed))
            (is (= #{"Alice" "Bob"} (set (d/q '[:find [?n ...] :where [_ :name ?n]] @conn)))))
          (finally (d/release conn true))))
      (finally (<! (d/delete-database cfg))))))

(deftest-async commits-between-checkpoints-hold-their-change
  ;; More commits than fit between two checkpoints (`datahike.commit-delta`), with both
  ;; evaluators: the one flushes the connection's indexes, the other copies of them.
  (doseq [transact [resident-transact writer/suspendable-transact], crypto? [false true]]
    (let [cfg {:store {:backend :file :path (tmp-dir) :id (random-uuid)}
               :writer {:backend :self :write-fn-map {'transact! transact}}
               :crypto-hash? crypto? :keep-history? true :schema-flexibility :write
               :index-config {:branching-factor 8 :diff-buf-size 16}}
          content (fn [db] (mapv #(mapv (juxt :e :a :v :tx :added) (get db %))
                                 [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet]))]
      (<! (d/create-database cfg))
      (try
        (loop [conn (d/connect cfg), i 0, changes 0]
          (let [report (<! (d/transact! conn (if (zero? i)
                                               (into [{:db/ident :n :db/valueType :db.type/long
                                                       :db/cardinality :db.cardinality/one :db/index true}]
                                                     (map (fn [e] {:db/id (+ 17592186051000 e) :n e})) (range 60))
                                               [{:db/id (+ 17592186051000 (mod (* 7 i) 60)) :n (+ 100 i)}])))
                record (<! (k/get (:store @conn) :main nil {:sync? false}))]
            (is (some? (:db-after report)) (str report))
            ;; a forced branch stores the roots of a checkpoint again, as they are
            (when (and (pos? i) (nil? (:delta record)))
              (let [cid (get-in record [:meta :datahike/commit-id])
                    forced (<! (v/force-branch! @conn :copy #{cid} {:sync? false}))]
                (is (nil? forced) (str forced)))
              (is (= (content @conn) (content (<! (v/branch-as-db (:store @conn) :copy {:sync? false})))))
              (when crypto?
                (is (= :ok (get-in (<! (audit/verify-chain @conn nil {:deep? true :limit 1 :sync? false}))
                                   [:deep :status])))))
            ;; The next commit is the 13th after a checkpoint, and builds on the one before it.
            (if (< i 139)
              (recur (if (zero? (mod i 20)) (do (d/release conn true) (d/connect cfg)) conn)
                     (inc i) (cond-> changes (:delta record) inc))
              (let [was (content @conn)]
                (is (< 130 changes 140) "most commits, but not all")
                (is (= 12 (:commits (:delta record))))
                (is (some? (:db-after (<! (d/transact! conn [{:db/id 17592186051000 :n 1000}])))))
                (<! (gc/gc-storage! @conn (js/Date.) {:min-age-ms 0}))
                (d/release conn true)
                (let [conn (d/connect cfg)
                      parent (first (get-in @conn [:meta :datahike/parents]))
                      before (<! (v/commit-as-db (:store @conn) parent {:sync? false}))]
                  (is (= 1000 (:n (d/entity @conn 17592186051000))))
                  (is (= was (content before)))
                  (when crypto?
                    (is (= :ok (get-in (<! (audit/verify-chain @conn nil {:deep? true :limit 1 :sync? false}))
                                       [:deep :status]))))
                  (d/release conn true))))))
        (finally (<! (d/delete-database cfg)))))))

;; diff-buf phase-1 gate: read a JVM-written diff-buf store from cljs and verify the
;; buffered-leaf projection (Branch.child) reconstructs identical datoms cross-host.
;; The store + reference datoms are produced by /tmp/dh_exchange_build.clj on the JVM;
;; this test is a no-op (passes) when that artifact is absent (e.g. normal CI).
(def ^:private exchange-expected-file (tmp-path "dh-exchange-expected.edn"))

(deftest jvm-opbuf-exchange-test
  (async done
         (go
           (try
             (if-not (fs.existsSync exchange-expected-file)
               (is true "JVM diff-buf exchange artifact absent — skipped")
               (let [{:keys [store-id dir n-count n-sum datom-count datoms]}
                     (cljs.reader/read-string (.readFileSync fs exchange-expected-file "utf8"))
                     cfg {:store {:backend :file :path dir :id store-id}
                          :schema-flexibility :write :keep-history? false}
                     conn (d/connect cfg)
                     db   @conn
                     got-datoms (->> (d/datoms db :eavt)
                                     (map (fn [d] [(:e d) (name (d/ident db (:a d))) (str (:v d))]))
                                     (sort)
                                     (vec))
                     got-n-count (d/q '[:find (count ?e) . :where [?e :n _]] db)
                     got-n-sum   (reduce + (map :v (d/datoms db :aevt :n)))]
                 (is (= datom-count (count got-datoms))
                     (str "cljs read same datom count (jvm=" datom-count " cljs=" (count got-datoms) ")"))
                 (is (= n-count got-n-count)
                     (str ":n entity count matches (jvm=" n-count " cljs=" got-n-count ")"))
                 (is (= n-sum got-n-sum)
                     (str ":n value sum matches (projection-sound) (jvm=" n-sum " cljs=" got-n-sum ")"))
                 (is (= datoms got-datoms)
                     "cljs eavt datoms identical to JVM (full buffered-leaf projection)")
                 (d/release conn)))
             (catch js/Error e
               (is false (str "jvm-opbuf-exchange-test error: " (.-message e))))
             (finally
               (done))))))

;; diff-buf phase-2 gate: cljs WRITE path. Same-host (create+transact+query all in cljs,
;; avoiding the pre-existing cross-host connect bug). Incremental commits make leaves
;; content-only dirty → buffered leaf slots in the root → on cold reopen they project back.
;; Writes to a FIXED dir (not deleted) so buffering can be confirmed externally (grep slots).
(def ^:private cljs-opbuf-dir (tmp-path "dh-cljs-opbuf"))

(deftest cljs-opbuf-write-roundtrip-test
  (let [sid #uuid "00000000-0000-0000-0000-00000000c1c5"
        cfg {:store {:backend :file :path cljs-opbuf-dir :id sid}
             :schema-flexibility :write :keep-history? false
             :index :datahike.index/persistent-set
             :index-config {:diff-buf-size 256}}]
    (async done
           (go
             (try
               (when (<! (d/database-exists? cfg)) (<! (d/delete-database cfg)))
               (<! (d/create-database cfg))
               (let [conn (d/connect cfg)]
                 (<! (d/transact! conn [{:db/ident :n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}]))
                 (loop [bs (partition-all 100 (range 3000))]
                   (when (seq bs)
                     (<! (d/transact! conn (mapv (fn [i] {:n i}) (first bs))))
                     (recur (rest bs))))
                 (let [db @conn
                       n-count (d/q '[:find (count ?e) . :where [?e :n _]] db)
                       n-sum   (reduce + (map :v (d/datoms db :aevt :n)))]
                   (is (= 3000 n-count) (str "warm n-count=" n-count))
                   (is (= 4498500 n-sum) (str "warm n-sum=" n-sum)))
                 (d/release conn))
          ;; cold reopen → forces projection-on-read of buffered slots
               (let [conn2 (d/connect cfg)
                     db2   @conn2
                     n-count2 (d/q '[:find (count ?e) . :where [?e :n _]] db2)
                     n-sum2   (reduce + (map :v (d/datoms db2 :aevt :n)))
                     all-vs   (vec (sort (map :v (d/datoms db2 :aevt :n))))]
                 (is (= 3000 n-count2) (str "cold n-count=" n-count2))
                 (is (= 4498500 n-sum2) (str "cold n-sum=" n-sum2))
                 (is (= (vec (range 3000)) all-vs) "cold :n values exact 0..2999 (buffered-leaf projection sound)")
                 (d/release conn2))
               (catch js/Error e
                 (is false (str "cljs-opbuf-write-roundtrip error: " (.-message e))))
               (finally
                 (done)))))))

;; diff-buf phase-2 gate: cljs $remove path (retractions → leaf underflow → merge/borrow,
;; exercising the rotate/merge/merge-split slot-carry). Insert 2000, retract the even ones,
;; cold-reopen and verify the surviving odd set exactly.
(def ^:private cljs-opbuf-rm-dir (tmp-path "dh-cljs-opbuf-rm"))

(deftest cljs-opbuf-remove-roundtrip-test
  (let [sid #uuid "00000000-0000-0000-0000-0000000c1c5b"
        cfg {:store {:backend :file :path cljs-opbuf-rm-dir :id sid}
             :schema-flexibility :write :keep-history? false
             :index :datahike.index/persistent-set
             :index-config {:diff-buf-size 256}}]
    (async done
           (go
             (try
               (when (<! (d/database-exists? cfg)) (<! (d/delete-database cfg)))
               (<! (d/create-database cfg))
               (let [conn (d/connect cfg)]
                 (<! (d/transact! conn [{:db/ident :n :db/valueType :db.type/long
                                         :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}]))
                 (loop [bs (partition-all 100 (range 2000))]
                   (when (seq bs)
                     (<! (d/transact! conn (mapv (fn [i] {:n i}) (first bs))))
                     (recur (rest bs))))
            ;; retract even-:n entities (unique :n ⇒ lookup-ref retraction) in small commits
                 (loop [bs (partition-all 100 (filter even? (range 2000)))]
                   (when (seq bs)
                     (<! (d/transact! conn (mapv (fn [i] [:db/retractEntity [:n i]]) (first bs))))
                     (recur (rest bs))))
                 (let [db @conn
                       vs (vec (sort (map :v (d/datoms db :aevt :n))))]
                   (is (= 1000 (count vs)) (str "warm survivors=" (count vs)))
                   (is (= (vec (range 1 2000 2)) vs) "warm: exactly the odd :n survive"))
                 (d/release conn))
          ;; cold reopen → projection-on-read of buffered slots after structural removes
               (let [conn2 (d/connect cfg)
                     db2   @conn2
                     vs    (vec (sort (map :v (d/datoms db2 :aevt :n))))
                     sum   (reduce + vs)]
                 (is (= 1000 (count vs)) (str "cold survivors=" (count vs)))
                 (is (= 1000000 sum) (str "cold sum of odds=" sum))
                 (is (= (vec (range 1 2000 2)) vs) "cold: exactly the odd :n survive (remove+merge slot-carry sound)")
                 (d/release conn2))
               (catch js/Error e
                 (is false (str "cljs-opbuf-remove-roundtrip error: " (.-message e))))
               (finally
                 (done)))))))

;; diff-buf phase-2 gate: cljs $replace path. A cardinality-one re-assertion (upsert with an
;; old value) routes through psset/replace → Branch.$replace for eavt/aevt. Insert 1000 ids
;; with :n 0, then update each :n to its id in small commits, cold-reopen and verify :n == id.
(def ^:private cljs-opbuf-rep-dir (tmp-path "dh-cljs-opbuf-rep"))

(deftest cljs-opbuf-replace-roundtrip-test
  (let [sid #uuid "00000000-0000-0000-0000-0000000c1c5c"
        cfg {:store {:backend :file :path cljs-opbuf-rep-dir :id sid}
             :schema-flexibility :write :keep-history? false
             :index :datahike.index/persistent-set
             :index-config {:diff-buf-size 256}}]
    (async done
           (go
             (try
               (when (<! (d/database-exists? cfg)) (<! (d/delete-database cfg)))
               (<! (d/create-database cfg))
               (let [conn (d/connect cfg)]
                 (<! (d/transact! conn [{:db/ident :id :db/valueType :db.type/long
                                         :db/unique :db.unique/identity :db/cardinality :db.cardinality/one}
                                        {:db/ident :n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}]))
                 (loop [bs (partition-all 100 (range 1000))]
                   (when (seq bs)
                     (<! (d/transact! conn (mapv (fn [i] {:id i :n 0}) (first bs))))
                     (recur (rest bs))))
            ;; cardinality-one update of :n in small commits → upsert → $replace (eavt/aevt)
                 (loop [bs (partition-all 100 (range 1000))]
                   (when (seq bs)
                     (<! (d/transact! conn (mapv (fn [i] [:db/add [:id i] :n i]) (first bs))))
                     (recur (rest bs))))
                 (let [db @conn
                       pairs (d/q '[:find ?id ?n :where [?e :id ?id] [?e :n ?n]] db)]
                   (is (= 1000 (count pairs)) (str "warm pairs=" (count pairs)))
                   (is (every? (fn [[id n]] (= id n)) pairs) "warm: every :n updated to its :id"))
                 (d/release conn))
          ;; cold reopen → projection-on-read after $replace buffering
               (let [conn2 (d/connect cfg)
                     db2   @conn2
                     pairs (d/q '[:find ?id ?n :where [?e :id ?id] [?e :n ?n]] db2)
                     nsum  (reduce + (map second pairs))]
                 (is (= 1000 (count pairs)) (str "cold pairs=" (count pairs)))
                 (is (every? (fn [[id n]] (= id n)) pairs) "cold: every :n == its :id ($replace projection sound)")
                 (is (= 499500 nsum) (str "cold sum :n=" nsum)))
               (catch js/Error e
                 (is false (str "cljs-opbuf-replace-roundtrip error: " (.-message e))))
               (finally
                 (done)))))))

;; diff-buf phase-2 soundness gate: randomized insert/retract churn under a SMALL diff-buf
;; budget (more frequent buffer/write decisions, merges, borrows, splits) with periodic cold
;; reopens, compared against a reference set. Seeded LCG ⇒ deterministic/reproducible.
(def ^:private cljs-opbuf-gen-dir (tmp-path "dh-cljs-opbuf-gen"))

(deftest cljs-opbuf-generative-test
  (let [sid  #uuid "00000000-0000-0000-0000-0000000c1c5d"
        cfg  {:store {:backend :file :path cljs-opbuf-gen-dir :id sid}
              :schema-flexibility :write :keep-history? false
              :index :datahike.index/persistent-set
              :index-config {:diff-buf-size 64}}
        seed (atom 777)
        rnd  (fn [n] (mod (swap! seed (fn [x] (mod (+ (* x 1103515245) 12345) 2147483648))) n))
        idset (fn [c] (set (d/q '[:find [?id ...] :where [_ :id ?id]] @c)))]
    (async done
           (go
             (try
               (when (<! (d/database-exists? cfg)) (<! (d/delete-database cfg)))
               (<! (d/create-database cfg))
               (let [present (atom #{})
                     conn0 (d/connect cfg)]
                 (<! (d/transact! conn0 [{:db/ident :id :db/valueType :db.type/long
                                          :db/unique :db.unique/identity :db/cardinality :db.cardinality/one}]))
            ;; bulk-seed >bf entities so the index has BRANCH nodes (diff-buf only engages on
            ;; branches; a sub-512 tree is a single leaf and never buffers).
                 (loop [bs (partition-all 200 (range 2000))]
                   (when (seq bs)
                     (<! (d/transact! conn0 (mapv (fn [i] {:id i}) (first bs))))
                     (recur (rest bs))))
                 (reset! present (set (range 2000)))
                 (loop [conn conn0, round 0]
                   (if (>= round 40)
                     (do (d/release conn)
                         (let [c (d/connect cfg)]
                           (is (= @present (idset c)) (str "final ref=" (count @present) " got=" (count (idset c))))
                           (d/release c)))
                     (let [insert? (even? (rnd 2))
                           cand    (vec (distinct (repeatedly 40 #(rnd 4000))))
                           ops     (if insert? (vec (remove @present cand)) (vec (filter @present cand)))]
                       (when (seq ops)
                         (if insert?
                           (do (<! (d/transact! conn (mapv (fn [i] {:id i}) ops)))
                               (swap! present into ops))
                           (do (<! (d/transact! conn (mapv (fn [i] [:db/retractEntity [:id i]]) ops)))
                               (swap! present (fn [s] (reduce disj s ops))))))
                       (if (zero? (mod (inc round) 8))
                         (do (d/release conn)
                             (let [c (d/connect cfg)]
                               (is (= @present (idset c)) (str "round " round " ref=" (count @present) " got=" (count (idset c))))
                               (recur c (inc round))))
                         (recur conn (inc round)))))))
               (catch js/Error e
                 (is false (str "cljs-opbuf-generative error: " (.-message e))))
               (finally
                 (done)))))))

;; diff-buf phase-3 gate: cljs MERKLE AUDIT (crypto-hash). Validates
;; `salted-address`, the walk and -recompute-merkle-root on cljs, exercised via the real
;; datahike.audit/verify-chain :deep? API (which re-derives every node's content hash from
;; storage and confirms it matches its address). Covers baseline crypto AND crypto+diff-buf
;; (branch hash folds the slots), warm and after a cold reopen (projection-on-read). Also
;; spot-checks the index-level protocol directly.
(defn- audit-indices [db]
  (mapv (fn [k] [k (:status (ia/-recompute-merkle-root (get db k)))])
        [:eavt :aevt :avet]))

(defn- deep-verify-ok? [db]
  (let [rep (audit/verify-chain db nil {:deep? true})]
    [(:status rep) (get-in rep [:deep :status]) (get-in rep [:deep :diffs])]))

(deftest cljs-merkle-audit-test
  (async done
         (go
           (try
             (doseq [[label opbuf] [["crypto baseline" 0] ["crypto + diff-buf" 256]]]
               (let [dir (tmp-dir)
                     cfg {:store {:backend :file :path dir :id (random-uuid)}
                          :schema-flexibility :write :keep-history? false
                          :crypto-hash? true
                          :index :datahike.index/persistent-set
                          :index-config (when (pos? opbuf) {:diff-buf-size opbuf})}]
                 (<! (d/create-database cfg))
                 (let [conn (d/connect cfg)]
                   (<! (d/transact! conn [{:db/ident :n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}]))
                   (loop [bs (partition-all 100 (range 2000))]
                     (when (seq bs)
                       (<! (d/transact! conn (mapv (fn [i] {:n i}) (first bs))))
                       (recur (rest bs))))
                   (let [res (audit-indices @conn)
                         [st deep diffs] (deep-verify-ok? @conn)]
                     (is (every? (fn [[_ s]] (= :ok s)) res) (str label " warm index audit: " (pr-str res)))
                     (is (and (= :ok st) (= :ok deep)) (str label " warm verify-chain deep: " st "/" deep " diffs=" (pr-str diffs))))
                   (d/release conn))
            ;; cold reopen → audit must still re-derive matching hashes (diff-buf projection)
                 (let [conn2 (d/connect cfg)
                       res   (audit-indices @conn2)
                       [st deep diffs] (deep-verify-ok? @conn2)]
                   (is (every? (fn [[_ s]] (= :ok s)) res) (str label " cold index audit: " (pr-str res)))
                   (is (and (= :ok st) (= :ok deep)) (str label " cold verify-chain deep: " st "/" deep " diffs=" (pr-str diffs)))
                   (d/release conn2))
                 (<! (d/delete-database cfg))))
             (catch js/Error e
               (is false (str "cljs-merkle-audit error: " (.-message e))))
             (finally
               (done))))))

;; Isolation probe: read a JVM-konserve-written map (default fressian serializer) cross-host
;; to test fress deserialization of namespaced keywords etc. (datahike-independent).
;; Written by /tmp/kons_probe_write.clj. Skips if absent.
(deftest xhost-fress-probe-test
  (async done
         (go
           (try
             (if-not (fs.existsSync (tmp-path "kons-probe"))
               (is true "kons-probe artifact absent — skipped")
               (let [store (<! (nfs/connect-fs-store (tmp-path "kons-probe") :opts {:sync? false}))
                     v     (<! (k/get store :probe nil {:sync? false}))]
                 (is (= :datahike.index/persistent-set (:ns-kw v)) (str ":ns-kw = " (pr-str (:ns-kw v))))
                 (is (= :db.type/long (:ns-kw2 v)) (str ":ns-kw2 = " (pr-str (:ns-kw2 v))))
                 (is (= :write (:simple-kw v)) (str ":simple-kw = " (pr-str (:simple-kw v))))
                 (is (= :x/y (get-in v [:nested :inner])) (str ":nested :inner = " (pr-str (get-in v [:nested :inner]))))
                 (is (= [:a/b :c] (:vec v)) (str ":vec = " (pr-str (:vec v))))))
             (catch js/Error e
               (is false (str "xhost-fress-probe error: " (.-message e))))
             (finally
               (done))))))

(deftest cljs-config-wraps-legacy-credentials
  (let [value "node-fixture-credential"
        cfg (config/load-config {:store {:backend :memory :id (random-uuid) :password value}})
        uri (config/uri->config (str "datahike:pg://user:" value "@localhost/db"))]
    (is (= {:store {:id (get-in cfg [:store :id]) :backend :datahike/managed}}
           (credentials/remote-config (select-keys cfg [:store]))))
    (is (= value (secret/reveal (get-in cfg [:store :password]))))
    (is (= value (secret/reveal (:password uri))))
    (is (= "localhost" (:host uri)))
    (is (secret/secret? (:uri uri)))
    (is (not (str/includes? (pr-str [cfg uri]) value)))))

(defn -main []
  ;; A parked take alone cannot keep Node alive. Only :end-run-tests
  ;; may exit successfully, even if a writer fails to deliver a reply.
  (set! (.-exitCode js/process) 1)
  ;; One evaluator per Node process. Override only the test runner's default,
  ;; keeping per-writer operation overrides and the production API intact.
  (when (resident-mode?)
    (println "Testing the resident local transactor")
    (set! writer/default-write-fn-map
          (assoc writer/default-write-fn-map 'transact! resident-transact)))
  ;; Most test namespaces use the Clojure API directly, so the npm wrapper's
  ;; normal logging initializer is not loaded. Trove otherwise defaults to
  ;; TRACE on ClojureScript and a single property test emits megabytes. The
  ;; test reporter already surfaces thrown failures, so product logs add noise.
  (trove/set-log-fn! nil)
  (t/run-tests 'datahike.test.migrate-digest-test
               'datahike.test.migrate-store-test
               'datahike.test.migrate-fs-test
               'datahike.test.migrate-manifest-test
               'datahike.test.blob-identity-test
               'datahike.test.migrate-sort-test
               'datahike.test.sort-test
               'datahike.test.value-comparison-test
               'datahike.test.value-identity-test
               'datahike.test.former-ident-test
               'datahike.test.schema-mode-test
               'datahike.test.transaction-rules-test
               'datahike.test.value-test
               'datahike.test.bulk-build-node-test
               'datahike.test.migrate-node-test
               'datahike.test.migrate-fault-node-test
               'datahike.test.migrate-import-source-node-test
               'datahike.test.nodejs-test
               'datahike.test.index-test
               'datahike.test.cbor-values-test
               'datahike.test.value-types-test
               'datahike.test.cljs-tiered-storage-test
               'datahike.test.cljs-pattern-scan-test
               'datahike.test.optimistic-test
               'datahike.test.purge-test
               'datahike.test.reference-test
               'datahike.test.purge-reference-test
               'datahike.test.dependency-tracking-test
               'datahike.test.valid-time-test
               'datahike.test.backfill-effects-portable-test
               'datahike.test.time-variance-test
               'datahike.test.query-not-test
               'datahike.test.query-or-test
               'datahike.test.query-aggregates-test
               'datahike.test.query-rules-test
               'datahike.test.query-fixpoint-test
               'datahike.test.query-language-test
               'datahike.test.array-test
               'datahike.test.query-binding-seam-test
               'datahike.test.query-collection-binding-test
               'datahike.test.query-resource-test
               'datahike.test.query-join-resource-test
               'datahike.test.query-resource-integration-test
               'datahike.test.query-resource-additional-test
               'datahike.test.query-probe-value-test
               'datahike.test.query-prepared-rebind-test
               'datahike.test.query-merge-eq-test
               'datahike.test.result-cache-eligibility-test
               'datahike.test.query-keyword-positions-test
               'datahike.test.query-scan-resource-test
               'datahike.test.query-lookup-resource-test
               'datahike.test.background-gc-test
               'datahike.test.metrics-test
               'datahike.test.store-ref-test
               'datahike.test.store-registry-test
               'datahike.kabel.cleanup-async-test
               'datahike.test.async-storage-test
               'datahike.test.async-index-test
               'datahike.test.async-query-test
               'datahike.test.async-transaction-test
               'datahike.test.model-test
               'datahike.test.tx-fn-test
               'datahike.test.tx-callback-test
               'datahike.test.writer-release-test
               'datahike.test.split-batch-test
               'datahike.test.transaction-invariants-test
               'datahike.test.commit-ack-test
               'datahike.test.query-stats-test
               'datahike.test.read-parity-test
               'datahike.kabel.walker-test
               'datahike.test.experimental-diff-portable-test
               'datahike.test.experimental.graph-util-test
               'datahike.test.experimental.graph-test
               'datahike.test.experimental.anomaly-test
               'datahike.test.lru-weighted-test
               'datahike.test.lru-weighted-property-test
               'datahike.test.attr-preds-test
               'datahike.test.tx-preds-test
               'datahike.test.listener-ack-test
               'datahike.test.attribute-ids-test
               'datahike.test.components-test
               'datahike.test.composite-tuples-test
               'datahike.test.config-test
               'datahike.test.core-test
               'datahike.test.datom-test
               'datahike.test.db-test
               'datahike.test.entity-test
               'datahike.test.env-test
               'datahike.test.explode-test
               'datahike.test.filter-test
               'datahike.test.ident-test
               'datahike.test.lookup-refs-test
               'datahike.test.lru-test
               'datahike.test.pull-api-test
               'datahike.test.query-find-specs-test
               'datahike.test.query-fns-test
               'datahike.test.query-interop-test
               'datahike.test.query-pull-test
               'datahike.test.query-test
               'datahike.test.secondary-vt-test
               'datahike.test.specification-test
               'datahike.test.transact-test
               'datahike.test.tuples-test
               'datahike.test.entity-ids-test
               'datahike.test.upsert-test
               'datahike.test.validation-test))
