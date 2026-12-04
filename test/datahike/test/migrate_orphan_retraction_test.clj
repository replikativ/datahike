(ns datahike.test.migrate-orphan-retraction-test
  "Older databases can hold a retraction without the assertion before it.
   Narrowing cardinality before #1135 or disabling `:db/noHistory` before
   #1217 could leave a surviving value's assertion out of history. Export
   omits the orphan retraction so the declared count matches what replay
   can restore."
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

(defn- legacy-schema-change! [conn change]
  ;; Old writers updated the schema without copying open assertions into
  ;; temporal indexes. Reproduce that gap only while applying this change.
  (with-redefs [datahike.db.transaction/follow-history-setting (fn [db-after _ _] db-after)]
    (d/transact conn [change])))

(defn- narrowed-before-1135!
  "a's `:x` is overwritten after the narrowing; its assertion was written under
   cardinality many and is not in history."
  [conn]
  (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                    {:db/ident :tags :db/valueType :db.type/keyword
                     :db/cardinality :db.cardinality/many}])
  (d/transact conn [{:k "a" :tags [:x :y]}])
  (d/transact conn [[:db/retract [:k "a"] :tags :y]])
  (legacy-schema-change! conn {:db/id [:db/ident :tags] :db/cardinality :db.cardinality/one})
  (d/transact conn [{:k "a" :tags :q}]))

(defn- switched-off-before-1217!
  "`:x` is written under `:db/noHistory`, the flag goes off the way it did
   before #1217 (no copy into history), and `:x` is overwritten."
  [conn]
  (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                    {:db/ident :tags :db/valueType :db.type/keyword
                     :db/cardinality :db.cardinality/one :db/noHistory true}])
  (d/transact conn [{:k "a" :tags :x}])
  (legacy-schema-change! conn {:db/id [:db/ident :tags] :db/noHistory false})
  (d/transact conn [{:k "a" :tags :q}]))

(deftest a-history-export-leaves-out-a-retraction-without-its-assertion
  (doseq [[label source!] [["narrowed to cardinality one before #1135" narrowed-before-1135!]
                           ["noHistory switched off before #1217" switched-off-before-1217!]]]
    (testing label
      (let [src (fresh)
            dst (fresh)
            dir (dump-dir)]
        (try
          (source! src)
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
            (delete-dump dir)))))))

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
          (d/transact src [{:db/id 1000 :bt [(b 1) 1]}])
          (d/transact src [{:db/id 1000 :bt [(b 2) 2]}])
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
