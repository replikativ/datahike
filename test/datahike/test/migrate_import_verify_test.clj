(ns datahike.test.migrate-import-verify-test
  "What an import's verification compares, and what a failed or refused import
   leaves behind.

     * A history source may hold a value asserted and retracted in one
       transaction — a record source can, and so does a dump written before the
       export netted such pairs. Replay writes both. The target's count was
       netted and the source's was not, so a complete import failed
       verification after committing.
     * A history dump whose manifest lacks `:keep-history?` committed into a
       target without history before failing, even with `:verify? false`.
     * The index-build path published the built database and verified it
       afterwards, so a failed verification left the import committed."
  (:require [clojure.edn :as edn]
            [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.datom :as dd]
            [datahike.migrate :as m]
            [datahike.gc-guard :as guard]
            [datahike.gc-roots :as roots]
            [datahike.migrate.manifest :as mman]
            [datahike.store :as dh-store]
            [konserve.core :as k]
            [datahike.test.utils :as utils]
            [datahike.writing :as dwriting]
            [clojure.core.async :as a]))

(def ^:private t1 536870913)
(def ^:private t2 536870914)

(def ^:private schema
  {:tag {:db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}})

(defn- pair-records
  "A cardinality-many value asserted, then retracted and asserted again in one
   later transaction."
  []
  [[t1 :db/txInstant #inst "2021-01-01" t1 true]
   [100 :db/ident :tag t1 true]
   [100 :db/valueType :db.type/keyword t1 true]
   [100 :db/cardinality :db.cardinality/many t1 true]
   [200 :tag :x t1 true]
   [t2 :db/txInstant #inst "2021-02-01" t2 true]
   [200 :tag :x t2 false]
   [200 :tag :x t2 true]])

(defn- cfg [attr-refs? keep-history?]
  {:store {:backend :memory :id (random-uuid)}
   :keep-history? keep-history? :schema-flexibility :write
   :attribute-refs? attr-refs?})

(defn- target
  "A fresh, empty target. The index build needs one without the schema
   `setup-db` would transact."
  [attr-refs? keep-history? build?]
  (let [c (cfg attr-refs? keep-history?)]
    (if build?
      (do (d/create-database c) (d/connect c))
      (utils/setup-db c))))

(defn- teardown [conn]
  (let [c (:config @conn)] (d/release conn) (d/delete-database c)))

(defn- tags [db]
  (set (d/q '[:find [?v ...] :where [_ :tag ?v]] db)))

(def ^:private paths
  "Streaming in both attribute modes; the index build refuses an
   attribute-refs target."
  [[false {}] [true {}] [false {:build-indexes? true :schema schema}]])

(deftest a-same-transaction-pair-in-a-record-source-verifies
  (doseq [[attr-refs? opts] paths]
    (testing (pr-str :attribute-refs? attr-refs? opts)
      (let [conn (target attr-refs? true (:build-indexes? opts))
            recs (pair-records)
            report (m/import-source conn (m/records->chunk-src recs 3)
                                    (merge {:source-meta {:history? true
                                                          :expected-count (count recs)}}
                                           opts))]
        (is (true? (:verified? report)))
        (is (= {:status :ok :expected (count recs) :actual (count recs)}
               (:verification report)))
        (is (= #{:x} (tags @conn)))
        (teardown conn)))))

(defn- old-dump!
  "Export `conn` with history as an exporter before the netting did, which wrote
   what the database held; `stored` is a transducer that adds to it."
  [conn path stored]
  (with-redefs [mman/without-lone-retractions stored]
    (m/export-db @conn path {:history? true})))

(defn- dump-path [] (str (System/getProperty "java.io.tmpdir") "/dh-import-verify-" (random-uuid)))

(deftest a-dump-written-before-export-netting-verifies
  (doseq [[attr-refs? opts] paths]
    (testing (pr-str :attribute-refs? attr-refs? opts)
      (let [src (utils/setup-db (cfg attr-refs? true))
            _ (d/transact src [{:db/ident :tag :db/valueType :db.type/keyword
                                :db/cardinality :db.cardinality/many}])
            ;; loaded record by record, which stores the pair the way a
            ;; transaction before net-effect recording wrote it
            _ @(d/load-entities src [[t1 :db/txInstant #inst "2021-01-01" t1 true]
                                     [1001 :tag :x t1 true]
                                     [t2 :db/txInstant #inst "2021-02-01" t2 true]
                                     [1001 :tag :x t2 false]
                                     [1001 :tag :x t2 true]])
            path (dump-path)
            _ (old-dump! src path identity)
            conn (target attr-refs? true (:build-indexes? opts))
            report (m/import-db conn path (dissoc opts :schema))]
        (is (true? (:verified? report)))
        (is (= :ok (:status (:verification report))))
        (is (= #{:x} (tags @conn)))
        (teardown conn)
        (teardown src)))))

(deftest an-old-dump-whose-pair-ended-absent-fails-on-the-streaming-path
  (testing "a known limit, pinned: the dump cannot say how a pair ended. The sorted
            replay applies the retraction first, finds nothing to retract and drops
            it, then restores the value — a record lost, which the count sees"
    (doseq [attr-refs? [false true]]
      (testing (pr-str :attribute-refs? attr-refs?)
        (let [src (utils/setup-db (cfg attr-refs? true))
              _ (d/transact src [{:db/ident :tag :db/valueType :db.type/keyword
                                  :db/cardinality :db.cardinality/many}])
              _ @(d/load-entities src [[t1 :db/txInstant #inst "2021-01-01" t1 true]
                                       [1001 :tag :y t1 true]
                                       [t2 :db/txInstant #inst "2021-02-01" t2 true]])
              path (dump-path)
              tx (:max-tx @src)
              ;; a value that its own transaction ended, which old versions stored
              _ (old-dump! src path (mapcat (fn [dm]
                                              (if (= :y (:v dm))
                                                [(dd/datom (:e dm) (:a dm) :x tx false)
                                                 (dd/datom (:e dm) (:a dm) :x tx true)
                                                 dm]
                                                [dm]))))
              conn (target attr-refs? true false)
              err (try (m/import-db conn path) nil
                       (catch clojure.lang.ExceptionInfo e e))]
          (is (= :import/verify-failed (:error (ex-data err))))
          (is (= 1 (:missing (:verification (ex-data err)))))
          (teardown conn)
          (teardown src))))))

(deftest a-lost-record-still-fails-verification
  (doseq [[attr-refs? opts] paths]
    (testing (pr-str :attribute-refs? attr-refs? opts)
      (let [conn (target attr-refs? true (:build-indexes? opts))
            recs (pair-records)
            err (try (m/import-source conn (m/records->chunk-src recs 3)
                                      (merge {:source-meta {:history? true
                                                            ;; one record more than arrives
                                                            :expected-count (inc (count recs))}}
                                             opts))
                     nil
                     (catch clojure.lang.ExceptionInfo e e))]
        (is (= :import/verify-failed (:error (ex-data err))))
        (is (= 1 (:missing (:verification (ex-data err)))))
        (teardown conn)))))

(deftest a-failed-index-build-verification-publishes-nothing
  (testing "nothing is committed, the stored head is unchanged when read back,
            and the GC guard is released"
    (let [c {:store {:backend :file :id (random-uuid)
                     :path (str (System/getProperty "java.io.tmpdir") "/dh-import-verify-" (random-uuid))}
             :keep-history? true :schema-flexibility :write :attribute-refs? false}
          _ (d/create-database c)
          conn (d/connect c)
          store-id (dh-store/canonical-store-id (:store @conn) (:store c))
          max-tx-before (:max-tx @conn)
          recs (pair-records)
          err (try (m/import-source conn (m/records->chunk-src recs 3)
                                    {:build-indexes? true :schema schema
                                     :source-meta {:history? true
                                                   :expected-count (inc (count recs))}})
                   nil
                   (catch clojure.lang.ExceptionInfo e e))]
      (is (= :import/verify-failed (:error (ex-data err))))
      (is (= max-tx-before (:max-tx @conn)) "no commit")
      (is (empty? (filter #(> (:tx %) max-tx-before) (d/datoms (d/history @conn) :eavt)))
          "no datom of the import is visible")
      (is (nil? (:tag (:schema @conn))) "nor its schema")
      (is (not (guard/in-flight? store-id)) "the GC guard is released")
      (d/release conn)
      (let [conn (d/connect c)]
        (is (= max-tx-before (:max-tx @conn)) "the stored head is the empty one")
        (is (empty? (filter #(> (:tx %) max-tx-before) (d/datoms (d/history @conn) :eavt))))
        (teardown conn)))))

(deftest an-index-build-checkpoints-with-empty-trees
  (testing "a tree that holds nothing has no stored root; naming it failed the
            write of the GC root that protects the finished trees"
    (let [c {:store {:backend :file :id (random-uuid)
                     :path (str (System/getProperty "java.io.tmpdir") "/dh-import-verify-" (random-uuid))}
             :keep-history? true :schema-flexibility :write}
          _ (d/create-database c)
          conn (d/connect c)
          recs [[t1 :db/txInstant #inst "2021-01-01" t1 true]
                [100 :db/ident :tag t1 true]
                [100 :db/valueType :db.type/keyword t1 true]
                [100 :db/cardinality :db.cardinality/many t1 true]
                [101 :tag :a t1 true]]
          write! roots/set-record!
          results (atom [])]
      (with-redefs [roots/set-record! (fn [& args]
                                        (try (let [r (apply write! args)] (swap! results conj :ok) r)
                                             (catch Throwable e (swap! results conj (ex-message e)) (throw e))))]
        (m/import-source conn (m/records->chunk-src recs)
                         {:build-indexes? true :schema schema
                          :source-meta {:history? true :expected-count (count recs)}}))
      (is (seq @results))
      (is (every? #{:ok} @results))
      (teardown conn))))

(deftest an-index-build-leaves-the-connection-s-pending-nodes-alone
  (testing "a transaction committing on the same connection while the build runs
            has its nodes in the connection's pending buffer until its commit
            writes them. The build flushes its own buffer only: it used to drain
            the shared one, writing (or, failing, losing) the other commit's
            nodes. Modelled by a pending entry that appears mid-build; the build
            then fails verification, so no commit of its own drains the buffer."
    (let [conn (target false true true)
          pending (-> @conn :store :storage :pending-writes)
          entry [(random-uuid) {:sentinel true}]
          err (try (m/import-source conn (m/records->chunk-src (pair-records) 3)
                                    {:build-indexes? true :schema schema
                                     :progress-fn (fn [{:keys [phase]}]
                                                    (when (= :build-indexes phase)
                                                      (swap! pending conj entry)))
                                     :source-meta {:history? true
                                                   :expected-count 100}})
                   nil
                   (catch clojure.lang.ExceptionInfo e e))]
      (is (= :import/verify-failed (:error (ex-data err))))
      (is (= [entry] @pending) "still pending, for the commit it belongs to")
      (is (nil? (k/get (:store @conn) (first entry) nil {:sync? true}))
          "and not written by the build")
      (reset! pending [])
      (teardown conn))))

(deftest an-index-build-is-read-back-before-publishing-with-a-small-cache
  (testing "the count before the publish reads nodes the cache has evicted and the
            commit has not written yet; they are written first"
    (let [c (assoc (cfg false true) :store-cache-size 1)
          _ (d/create-database c)
          conn (d/connect c)
          n 5000
          recs (into [[t1 :db/txInstant #inst "2021-01-01" t1 true]
                      [100 :db/ident :tag t1 true]
                      [100 :db/valueType :db.type/keyword t1 true]
                      [100 :db/cardinality :db.cardinality/many t1 true]
                      [t2 :db/txInstant #inst "2021-02-01" t2 true]]
                     (for [i (range n)] [(+ 1000 i) :tag (keyword (str "k" i)) t2 true]))
          report (m/import-source conn (m/records->chunk-src recs 1000)
                                  {:build-indexes? true :schema schema
                                   :source-meta {:expected-count (count recs)}})]
      (is (true? (:verified? report)))
      (is (= n (count (d/q '[:find ?e :where [?e :tag]] @conn))))
      (teardown conn))))

(defn- edit-source-config!
  "Apply `edit` to a dump's `:source-config`, leaving the manifest's top-level
   `:history? true`."
  [path edit]
  (let [f (str path "/manifest.edn")
        manifest (edn/read-string {:readers *data-readers* :default tagged-literal} (slurp f))]
    (is (true? (:history? manifest)))
    (is (contains? (:source-config manifest) :keep-history?))
    (spit f (pr-str (update manifest :source-config edit)))))

(deftest a-history-dump-without-keep-history-is-refused-before-writing
  (doseq [[attr-refs? opts] paths
          [nm edit] [["missing" #(dissoc % :keep-history?)]
                     ["false" #(assoc % :keep-history? false)]]]
    (testing (pr-str nm :attribute-refs? attr-refs? opts)
      (let [src (utils/setup-db (cfg attr-refs? true))
            _ (d/transact src [{:db/ident :tag :db/valueType :db.type/keyword
                                :db/cardinality :db.cardinality/many}])
            _ (d/transact src [[:db/add 1001 :tag :x]])
            _ (d/transact src [[:db/retract 1001 :tag :x]])
            path (dump-path)
            _ (m/export-db @src path {:history? true})
            _ (edit-source-config! path edit)
            conn (target attr-refs? false (:build-indexes? opts))
            max-tx-before (:max-tx @conn)
            datoms-before (count (d/datoms @conn :eavt))
            err (try (m/import-db conn path (merge (dissoc opts :schema) {:verify? false}))
                     nil
                     (catch clojure.lang.ExceptionInfo e e))]
        (is (= :import/config-mismatch (:error (ex-data err))))
        (is (= :keep-history? (:key (ex-data err))))
        (is (= max-tx-before (:max-tx @conn)) "no transaction was written")
        (is (= datoms-before (count (d/datoms @conn :eavt))) "no datom was written")
        (teardown conn)
        (teardown src)))))

(deftest an-async-node-write-waits-for-every-write-and-reports-an-error
  (testing "every started write is awaited before the failure is reported, so a
            caller does not release its GC guard while writes are still landing;
            and a JVM Error comes back as a failure, not as an empty channel that
            reads as success"
    (let [gate (a/promise-chan)]
      (with-redefs [k/assoc (fn [_store key _v _opts _sync-opts]
                              (if (= key :fails)
                                (a/go (AssertionError. "write failed"))
                                (a/go (a/<! gate) true)))]
        (let [result (dwriting/write-pending-kvs! nil [[:fails 1] [:late 2]] false)
              timeout (a/timeout 300)
              [_ port] (a/alts!! [result timeout])]
          (is (= timeout port) "no answer while a started write is still running")
          (a/put! gate true)
          (let [r (a/<!! result)]
            (is (instance? Throwable r))
            (is (instance? AssertionError (ex-cause r)))))))))
