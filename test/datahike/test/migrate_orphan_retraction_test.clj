(ns datahike.test.migrate-orphan-retraction-test
  "A history can hold a retraction without the assertion before it:
   `:db.history.purge/before` removes an assertion older than its cutoff and
   keeps a later retraction. Export omits the orphan so the declared count
   matches what replay can restore."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.migrate :as m])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- fresh []
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :keep-history? true :schema-flexibility :write}]
    (d/create-database cfg)
    (d/connect cfg)))

(defn- dump-dir []
  (str (Files/createTempDirectory "dh-orphan" (make-array FileAttribute 0)) "/dump"))

(defn- delete-dump [dir]
  (run! io/delete-file (reverse (file-seq (.getParentFile (io/file dir))))))

(defn- teardown [conn]
  (let [cfg (:config @conn)] (d/release conn) (d/delete-database cfg)))

(defn- tags
  "[k tag added?] of every `:tags` datom in `db`."
  [db]
  (set (d/q '[:find ?k ?v ?op :where [?e :tags ?v _ ?op] [?e :k ?k]] db)))

(defn- purged-between!
  "`:x` is asserted before the cutoff of a history purge and overwritten after it."
  [conn]
  (let [at (fn [ms tx-data] {:tx-data tx-data :tx-meta {:db/txInstant (java.util.Date. (long ms))}})]
    (d/transact conn (at 1000 [{:db/ident :k :db/valueType :db.type/string
                                :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                               {:db/ident :tags :db/valueType :db.type/keyword
                                :db/cardinality :db.cardinality/one}]))
    (d/transact conn (at 2000 [{:k "a" :tags :x}]))
    (d/transact conn (at 4000 [{:k "a" :tags :q}]))
    (d/transact conn (at 5000 [[:db.history.purge/before (java.util.Date. 3000)]]))))

(deftest a-history-export-leaves-out-a-retraction-without-its-assertion
  (let [src (fresh)
        dst (fresh)
        dir (dump-dir)]
    (try
      (purged-between! src)
      (is (contains? (tags (d/history @src)) ["a" :x false]))
      (is (not (contains? (tags (d/history @src)) ["a" :x true])) "the source's own gap")
      (m/export-db @src dir {:history? true})
      (is (true? (:verified? (m/import-db dst dir))))
      (is (= (tags @src) (tags @dst)))
      (is (= (disj (tags (d/history @src)) ["a" :x false])
             (tags (d/history @dst)))
          "the history less the retraction of a value it never held")
      (finally
        (teardown src) (teardown dst)
        (delete-dump dir)))))

(deftest a-retraction-read-back-from-a-store-stays-with-its-assertion
  (testing "a tuple holding bytes, read back from a file store, is not `=` to
            itself: the export groups a value's records as the index orders
            them, so the overwritten value's retraction is kept"
    (let [dir (str (Files/createTempDirectory "dh-orphan-store" (make-array FileAttribute 0)))
          cfg {:store {:backend :file :path (str dir "/db") :id (random-uuid)}
               :keep-history? true :schema-flexibility :write}
          dump (dump-dir)
          dst (fresh)
          b (fn [& xs] (byte-array (map byte xs)))
          vals (fn [db] (set (map (fn [[t op]] [(vec (first t)) (second t) op])
                                  (d/q '[:find ?t ?op :where [_ :bt ?t _ ?op]] db))))]
      (d/create-database cfg)
      (try
        (let [src (d/connect cfg)]
          (d/transact src [{:db/ident :bt :db/valueType :db.type/tuple
                            :db/tupleTypes [:db.type/bytes :db.type/long]
                            :db/cardinality :db.cardinality/one}])
          (d/transact src [{:db/id 17592186045416 :bt [(b 1) 1]}])
          (d/transact src [{:db/id 17592186045416 :bt [(b 2) 2]}])
          (d/release src))
        (let [src (d/connect cfg)]
          (try
            (m/export-db @src dump {:history? true})
            (is (true? (:verified? (m/import-db dst dump {:eids :preserve}))))
            (is (= (vals (d/history @src)) (vals (d/history @dst))))
            (finally (d/release src))))
        (finally
          (teardown dst)
          (d/delete-database cfg)
          (delete-dump dump))))))
