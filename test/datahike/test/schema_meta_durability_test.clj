(ns datahike.test.schema-meta-durability-test
  "Every commit record names its schema by `:schema-meta-key`. If that record is not in
   the store, the database opens without a schema at all, and while the writing process
   lives nothing shows it: the cache in memory answers, until the next start.

   So a commit names a record that it wrote itself, or the one its parent names, which no
   collection can have removed. These are the ways by which a head once named a record that
   nothing had stored, and what happens when somebody else removes one."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.writing :as dw]
            [datahike.schema-cache :as sc]
            [datahike.gc :as gc]
            [konserve.core :as k]
            [superv.async :refer [<?? S]]
            [clojure.core.cache.wrapped :as cw]))

(def ^:private tmp (System/getProperty "java.io.tmpdir"))

(defn- cfg [name id]
  {:store {:backend :file :path (str tmp "/" name) :id id}
   :keep-history? true
   :schema-flexibility :write})

(defn- head [conn]
  (k/get (:store @conn) [:branch :main] nil {:sync? true}))

(defn- schema-meta-on-disk?
  "Is the blob the CURRENT head names actually in the store?"
  [conn]
  (let [smk (:schema-meta-key (head conn))]
    [smk (k/exists? (:store @conn) [:schema smk] {:sync? true})]))

(defn- cold!
  "Simulate a JVM restart without leaving the process: drop the only two pieces
   of state that could mask a missing blob. The read cache is a global, and the
   durability proof lives on the store, which a reconnect rebuilds anyway."
  []
  (alter-var-root #'sc/schema-meta-cache
                  (constantly (cw/lru-cache-factory {} :threshold 1024))))

(defn- fresh! [config]
  (when (d/database-exists? config) (d/delete-database config))
  (d/create-database config))

(def ^:private attr-x
  {:db/ident :x :db/valueType :db.type/long :db/cardinality :db.cardinality/one})

(def ^:private attr-y
  {:db/ident :y :db/valueType :db.type/long :db/cardinality :db.cardinality/one})

(deftest failed-commit-does-not-strand-later-commits
  (testing "A commit that fails after it chose a key for its schema must leave
            nothing that a later commit believes."
    (let [config (cfg "dh-smd-failed-commit" #uuid "5c4e3a00-0000-0000-0000-000000000101")]
      (fresh! config)
      (let [conn (d/connect config)]
        (d/transact conn [attr-x])
        (d/transact conn [{:x 1}])
        ;; a NEW schema, so this commit introduces a new schema-meta key
        (is (thrown? Throwable
                     (with-redefs [dw/create-commit-id (fn [& _] (throw (AssertionError. "boom")))]
                       (d/transact conn [attr-y])))
            "precondition: the commit fails after db->stored has run")
        (try (d/release conn) (catch Throwable _)))

      ;; the application reconnects in the SAME JVM and retries
      (let [conn (d/connect config)]
        (d/transact conn [attr-y])
        (d/transact conn [{:x 2 :y 3}])
        (let [[smk on-disk?] (schema-meta-on-disk? conn)]
          (is (true? on-disk?)
              (str "the head names " smk " — it must be in the store")))
        (d/release conn))

      (cold!)
      (let [conn (d/connect config)]
        (is (contains? (:schema @conn) :y)
            "a cold reopen must still know the schema the retry committed")
        (is (some? (:rschema @conn)))
        (is (= 1 (d/q '[:find (count ?e) . :where [?e :x 2]] @conn)))
        (d/release conn))
      (d/delete-database config))))

(deftest two-stores-sharing-an-id-are-independent
  (testing "Two file stores at different paths may have the same :id. What is known
            of the schemas of one says nothing about the other."
    (let [id #uuid "5c4e3a00-0000-0000-0000-000000000102"
          a (cfg "dh-smd-share-a" id)
          b (cfg "dh-smd-share-b" id)]
      (doseq [config [a b]]
        (fresh! config)
        ;; sequential: the connection registry is keyed by [store-id branch] too,
        ;; so holding both at once returns the FIRST connection for both configs.
        ;; That is a separate defect; this test is about the schema-meta blob.
        (let [conn (d/connect config)]
          (d/transact conn [attr-x])
          (d/transact conn [{:x 1}])
          (let [[smk on-disk?] (schema-meta-on-disk? conn)]
            (is (true? on-disk?)
                (str (get-in config [:store :path]) " names " smk)))
          (d/release conn)))

      (cold!)
      (let [conn (d/connect b)]
        (is (contains? (:schema @conn) :x)
            "the second store must be readable on its own terms")
        (d/release conn))
      (doseq [config [a b]] (d/delete-database config)))))

(deftest a-projection-that-is-not-written-claims-nothing
  (testing "A db that goes over a wire is projected without being committed. Its schema
            goes with it, unless a head of the store has it, and no later commit names
            a record because of it."
    (let [config (cfg "dh-smd-wire" #uuid "5c4e3a00-0000-0000-0000-000000000103")]
      (fresh! config)
      (let [conn (d/connect config)
            _ (d/transact conn [attr-x])
            [record stored] (dw/db->stored @conn false)
            [changed-record changed] (dw/db->stored (d/db-with @conn [attr-y]) false)]
        (is (nil? record))
        (is (= (:schema-meta-key (head conn)) (:schema-meta-key stored)))
        (is (nil? changed-record))
        (is (nil? (:schema-meta-key changed)))
        (is (contains? (:schema changed) :y) "the schema itself, as there is no record to name")
        (d/transact conn [attr-y])
        (is (true? (second (schema-meta-on-disk? conn))))
        (d/release conn))
      (d/delete-database config))))

(defn- schema-records
  "The keys of the schema records in the store of `conn`."
  [conn]
  (into #{} (comp (map :key) (filter #(and (vector? %) (= :schema (first %))))) (k/keys (:store @conn) {:sync? true})))

(deftest a-schema-is-written-when-it-changes
  (doseq [ownership [:shared :exclusive], hashed? [false true]]
    (testing (str ownership " crypto-hash " hashed?)
      (let [config (assoc (cfg "dh-smd-steady" #uuid "5c4e3a00-0000-0000-0000-000000000104")
                          :crypto-hash? hashed?
                          :writer {:backend :self :writer-ownership ownership})]
        (fresh! config)
        (let [conn (d/connect config)]
          (d/transact conn [attr-x])
          (let [smk (:schema-meta-key (head conn)), records (schema-records conn)]
            (is (contains? records [:schema smk]))
            (dotimes [i 5] (d/transact conn [{:x (long i)}]))
            (is (= smk (:schema-meta-key (head conn))) "data alone writes no schema")
            (is (= records (schema-records conn)))
            (d/release conn)
            (let [conn (d/connect config)]
              (d/transact conn [{:x 7}])
              (is (= smk (:schema-meta-key (head conn))) "nor does a new connection")
              (<?? S (gc/gc-storage! @conn (java.util.Date.)))
              (d/transact conn [{:x 8}])
              (is (= smk (:schema-meta-key (head conn))) "nor a collection")
              (is (true? (second (schema-meta-on-disk? conn))))
              (d/transact conn [attr-y])
              (is (not= smk (:schema-meta-key (head conn))) "a new attribute does")
              (is (true? (second (schema-meta-on-disk? conn))))
              (d/release conn))))
        (d/delete-database config)))))

(deftest a-schema-that-comes-back-is-written-again
  (testing "The record of the same schema that an earlier commit names may be gone: only
            what the parent names is safe from a collection."
    (let [config (cfg "dh-smd-again" #uuid "5c4e3a00-0000-0000-0000-000000000109")]
      (fresh! config)
      (let [conn (d/connect config)
            key! #(:schema-meta-key (head conn))]
        (d/transact conn [attr-x])
        (let [with-one (key!)]
          (d/transact conn [[:db/add :x :db/doc "a number"]])
          (let [with-doc (key!)]
            (d/transact conn [[:db/retract :x :db/doc "a number"]])
            (is (= 3 (count (hash-set with-one with-doc (key!)))))
            (is (true? (second (schema-meta-on-disk? conn))))))
        (d/release conn)
        (cold!)
        (let [conn (d/connect config)]
          (is (contains? (:schema @conn) :x))
          (d/release conn)))
      (d/delete-database config))))

(deftest missing-schema-meta-fails-loudly
  (testing "Nothing in datahike deletes a live schema-meta blob — the GC mark
            unions every branch head's key. But a collector outside datahike
            sweeping by its own allow-list would not know to follow it, and the
            old behaviour was to open a schema-less database and throw
            'this.rschema is null' from somewhere unrelated. Name the key
            instead, so the store can be diagnosed and repaired."
    (let [config (cfg "dh-smd-missing" #uuid "5c4e3a00-0000-0000-0000-000000000105")]
      (fresh! config)
      (let [conn (d/connect config)]
        (d/transact conn [attr-x])
        (d/transact conn [{:x 1}])
        ;; delete the blob behind datahike's back, as a foreign sweep would
        (let [smk (:schema-meta-key (head conn))]
          (k/dissoc (:store @conn) [:schema smk] {:sync? true})
          (d/release conn)
          (cold!)
          (let [e (try (d/connect config) nil
                       (catch clojure.lang.ExceptionInfo e e))]
            (is (some? e) "connect must fail rather than return a schema-less db")
            (is (= :schema-meta-missing (:type (ex-data e))))
            (is (= smk (:schema-meta-key (ex-data e)))
                "the error names the key an operator has to restore"))))
      (d/delete-database config))))

(deftest gc-refuses-to-mark-without-a-schema-it-was-told-to-have
  (testing "The GC mark derives which attributes hold `:db.type/store-ref` from
            the record's schema. With the schema-meta blob gone it derived NONE
            and swept blobs the database still names — and `reachable-store-refs`
            handed the same short set to the application, which deletes its own
            S3 prefix against it. The same nil also made a head's
            `:building` secondary invisible, so a collection stopped deferring to
            it. Both are the mark reporting less than the truth, which is the one
            thing a sweep may not tolerate."
    (let [config (cfg "dh-smd-gc" #uuid "5c4e3a00-0000-0000-0000-000000000107")]
      (fresh! config)
      (let [conn (d/connect config)]
        (d/transact conn [attr-x])
        (d/transact conn [{:x 1}])
        (let [smk (:schema-meta-key (head conn))]
          (k/dissoc (:store @conn) [:schema smk] {:sync? true})
          (is (= :schema-meta-missing
                 (try (<?? S (gc/gc-storage! @conn)) nil
                      (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))
              "a collection must refuse rather than sweep on an incomplete mark")
          (is (= :schema-meta-missing
                 (try (<?? S (gc/reachable-store-refs @conn)) nil
                      (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))
              "and the live-blob set an application deletes against must not come back short")
          (is (= :schema-meta-missing
                 (try (<?? S (gc/record-store-refs (:store @conn) (head conn))) nil
                      (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))
              "nor may a sync walker ship a head's datoms without the blobs they name"))
        (try (d/release conn) (catch Throwable _)))
      (d/delete-database config))))

(deftest a-record-with-no-schema-meta-key-is-not-an-error
  (testing "The guard is conditioned on the KEY being named, not on the schema
            being nil — because a nil schema is ordinary. A bulk-import
            CHECKPOINT record (`datahike.migrate`) is `{:meta … :config …}` plus
            index keys: no schema-meta-key and no schema by construction, its
            blobs travelling in `:datahike.gc/keys` instead. Refusing on a nil
            schema alone would break every index build."
    (let [config (cfg "dh-smd-checkpoint" #uuid "5c4e3a00-0000-0000-0000-000000000108")]
      (fresh! config)
      (let [conn (d/connect config)]
        (d/transact conn [attr-x])
        (d/transact conn [{:x 1}])
        (let [stored (head conn)
              checkpoint (-> stored
                             (dissoc :schema-meta-key)
                             (assoc :meta {:datahike/commit-id (random-uuid)}))]
          (is (= #{} (<?? S (gc/record-store-refs (:store @conn) checkpoint)))
              "no key named, so nothing to be missing — report no refs, do not raise"))
        (d/release conn))
      (d/delete-database config))))

(deftest an-inline-schema-opens
  (testing "A record may have its schema inline and name none: a db that was sent over a wire
            has this form. The failure above does not concern it."
    (let [config (cfg "dh-smd-legacy" #uuid "5c4e3a00-0000-0000-0000-000000000106")]
      (fresh! config)
      (let [conn (d/connect config)]
        (d/transact conn [attr-x])
        (d/transact conn [{:x 1}])
        (let [store (:store @conn)
              stored (head conn)
              schema-meta (k/get store [:schema (:schema-meta-key stored)] nil {:sync? true})
              inline (merge (dissoc stored :schema-meta-key) schema-meta)]
          (d/release conn)
          (cold!)
          (let [db (dw/stored->db inline store)]
            (is (contains? (:schema db) :x))
            (is (some? (:rschema db))))))
      (d/delete-database config))))
