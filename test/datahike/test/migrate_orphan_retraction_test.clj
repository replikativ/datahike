(ns datahike.test.migrate-orphan-retraction-test
  "A history dump can carry a retraction whose assertion its source's history
   lacks: narrowing an attribute from cardinality many to one leaves the earlier
   values' assertions out of history (F6), and so did `:db/noHistory` switched
   off before #1217. The replay dropped such a retraction, since nothing
   current matched it, and the import failed verification."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.constants :as c]
            [datahike.migrate :as m])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- fresh []
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :keep-history? true :schema-flexibility :write}]
    (d/create-database cfg)
    (d/connect cfg)))

(defn- teardown [conn]
  (let [cfg (:config @conn)] (d/release conn) (d/delete-database cfg)))

(defn- tags
  "[k tag added?] of every `:tags` datom in `db`."
  [db]
  (set (d/q '[:find ?k ?v ?op :where [?e :tags ?v _ ?op] [?e :k ?k]] db)))

(defn- narrowed!
  "a's `:x` is retracted after the narrowing; its assertion was written under
   cardinality many and is not in history."
  [conn]
  (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                    {:db/ident :tags :db/valueType :db.type/keyword
                     :db/cardinality :db.cardinality/many}])
  (d/transact conn [{:k "a" :tags [:x :y]}])
  (d/transact conn [[:db/retract [:k "a"] :tags :y]])
  (d/transact conn [{:db/id [:db/ident :tags] :db/cardinality :db.cardinality/one}])
  (d/transact conn [{:k "a" :tags :q}]))

(deftest a-history-dump-restores-a-retraction-without-its-assertion
  (let [src (fresh)
        dst (fresh)
        dir (str (Files/createTempDirectory "dh-orphan" (make-array FileAttribute 0)) "/dump")]
    (try
      (narrowed! src)
      (is (contains? (tags (d/history @src)) ["a" :x false]))
      (is (not (contains? (tags (d/history @src)) ["a" :x true])) "the source's own gap (F6)")
      (m/export-db @src dir {:history? true})
      (is (true? (:verified? (m/import-db dst dir))))
      (is (= (tags @src) (tags @dst)))
      (is (= (tags (d/history @src)) (tags (d/history @dst))))
      (finally
        (teardown src) (teardown dst)
        (run! io/delete-file (reverse (file-seq (.getParentFile (io/file dir)))))))))

(deftest only-the-replay-stores-it
  (testing "an ordinary retraction of a value the database does not hold changes nothing"
    (let [conn (fresh)]
      (try
        (narrowed! conn)
        (let [before (tags (d/history @conn))]
          (d/transact conn [[:db/retract [:k "a"] :tags :never]])
          (is (= before (tags (d/history @conn)))))
        (finally (teardown conn))))))

(deftest a-database-without-history-stores-nothing
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :keep-history? false :schema-flexibility :write}
        _ (d/create-database cfg)
        conn (d/connect cfg)
        t1 (inc c/tx0) t2 (+ 2 c/tx0)]
    (try
      (m/import-source conn (m/records->chunk-src
                             [[t1 :db/txInstant #inst "2021-01-01" t1 true]
                              [100 :db/ident :tags t1 true]
                              [100 :db/valueType :db.type/keyword t1 true]
                              [100 :db/cardinality :db.cardinality/one t1 true]
                              [t2 :db/txInstant #inst "2021-01-02" t2 true]
                              [200 :tags :x t2 false]]
                             100)
                       {:source-meta {:history? true} :verify? false})
      (is (empty? (d/datoms (d/history @conn) :aevt :tags)))
      (finally (teardown conn)))))
