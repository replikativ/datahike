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
            [datahike.migrate :as m]
            [datahike.migrate.manifest :as mman])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- fresh
  ([] (fresh true))
  ([keep-history?]
   (let [cfg {:store {:backend :memory :id (random-uuid)} :keep-history? keep-history?
              :attribute-refs? true :schema-flexibility :write}]
     (d/create-database cfg)
     (d/connect cfg))))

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
  (let [dst (fresh (:keep-history? (:config @src)))
        dir (dump-dir)]
    (try
      (m/export-db @src dir (merge {:history? false} (select-keys opts [:sort?])))
      (let [report (m/import-db dst dir (dissoc opts :sort?))]
        [(:verified? report) (named-values @dst)])
      (finally
        (teardown dst)
        (delete-dump dir)))))

(def ^:private exports
  ;; `:build-indexes? true` does not take `:attribute-refs?` databases
  [{} {:sort? false}])

(defn- renamed!
  "`:p/name` written, renamed to `:p/renamed`, and, with `rebind?`, the old
   name taken by a new attribute of another type."
  [src rebind?]
  (d/transact src [{:db/ident :p/name :db/valueType :db.type/string
                    :db/cardinality :db.cardinality/one}])
  (d/transact src [{:db/id 5000 :p/name "Ann"}])
  (d/transact src [{:db/id [:db/ident :p/name] :db/ident :p/renamed}])
  (when rebind?
    (d/transact src [{:db/ident :p/name :db/valueType :db.type/long
                      :db/cardinality :db.cardinality/one}])
    (d/transact src [{:db/id 5001 :p/name 7}])))

(deftest a-renamed-attribute-restores-under-its-final-name
  (doseq [keep-history? [true false]
          rebind? [false true]
          opts exports]
    (testing (str (when-not keep-history? "without history, ")
                  (when rebind? "the old name taken by a new attribute, ") (pr-str opts))
      (let [src (fresh keep-history?)]
        (try
          (renamed! src rebind?)
          (is (= [true (named-values @src)] (round-trip src opts)))
          (finally (teardown src)))))))

(deftest a-current-only-dump-written-before-this-fix
  (testing "it carries the timeline and names the old name before the rename;
            the import resolves by the final names, the only ones it
            installs: the unsorted dump restores right, the sorted one fails
            loudly, neither restores the value under the attribute that took
            the old name"
    (let [src (fresh)]
      (try
        (renamed! src true)
        (with-redefs [mman/dump-timeline (fn [db _] (mman/ident-timeline db))
                      datahike.migrate.manifest/name-from-the-start (fn [_] identity)]
          (is (= [true (named-values @src)] (round-trip src {:sort? false})))
          (is (thrown? Exception (round-trip src {}))))
        (finally (teardown src))))))
