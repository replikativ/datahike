(ns datahike.test.migrate-current-rename-test
  "A current-only dump of an `:attribute-refs?` database with a renamed
   attribute. The dump holds the attribute's current `:db/ident` only, while
   its datoms named the attribute as of their own transaction: the import met
   a name it never installed, and when a later attribute had taken the old
   name, it restored the value under that attribute and verified. The dump now
   names a renamed attribute by its final name from its first transaction."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.migrate :as m])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- fresh []
  (let [cfg {:store {:backend :memory :id (random-uuid)} :keep-history? true
             :attribute-refs? true :schema-flexibility :write}]
    (d/create-database cfg)
    (d/connect cfg)))

(defn- teardown [conn]
  (let [cfg (:config @conn)] (d/release conn) (d/delete-database cfg)))

(defn- dump-dir []
  (str (Files/createTempDirectory "dh-current-rename" (make-array FileAttribute 0)) "/dump"))

(defn- delete-dump [dir]
  (run! io/delete-file (reverse (file-seq (.getParentFile (io/file dir))))))

(defn- named-values
  "[ident v] of every datom on a user attribute in `db`."
  [db]
  (set (d/q '[:find ?i ?v
              :where [?e ?a ?v] [?a :db/ident ?i]
              [(namespace ?i) ?ns] [(= ?ns "p")]]
            db)))

(defn- round-trip [src opts]
  (let [dst (fresh)
        dir (dump-dir)]
    (try
      (m/export-db @src dir (merge {:history? false} (select-keys opts [:sort?])))
      (let [report (m/import-db dst dir (dissoc opts :sort?))]
        [(:verified? report) (named-values @dst)])
      (finally
        (teardown dst)
        (delete-dump dir)))))

(def ^:private exports
  [{} {:sort? false} {:build-indexes? true}])

(deftest a-renamed-attribute-restores-under-its-final-name
  (doseq [rebind? [false true]
          opts exports]
    (testing (str (when rebind? "the old name taken by a new attribute, ") (pr-str opts))
      (let [src (fresh)]
        (try
          (d/transact src [{:db/ident :p/name :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}])
          (d/transact src [{:db/id 5000 :p/name "Ann"}])
          (d/transact src [{:db/id [:db/ident :p/name] :db/ident :p/renamed}])
          (when rebind?
            (d/transact src [{:db/ident :p/name :db/valueType :db.type/long
                              :db/cardinality :db.cardinality/one}])
            (d/transact src [{:db/id 5001 :p/name 7}]))
          (is (= [true (named-values @src)] (round-trip src opts)))
          (finally (teardown src)))))))

(deftest two-attributes-that-swapped-names
  (doseq [opts exports]
    (testing (pr-str opts)
      (let [src (fresh)]
        (try
          (d/transact src [{:db/ident :p/a :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}
                           {:db/ident :p/b :db/valueType :db.type/long
                            :db/cardinality :db.cardinality/one}])
          (d/transact src [{:db/id 5000 :p/a "Ann" :p/b 1}])
          (d/transact src [{:db/id [:db/ident :p/a] :db/ident :p/tmp}])
          (d/transact src [{:db/id [:db/ident :p/b] :db/ident :p/a}])
          (d/transact src [{:db/id [:db/ident :p/tmp] :db/ident :p/b}])
          (is (= #{[:p/b "Ann"] [:p/a 1]} (named-values @src)))
          (is (= [true (named-values @src)] (round-trip src opts)))
          (finally (teardown src)))))))
