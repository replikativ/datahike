(ns datahike.test.migrate-orphan-retraction-test
  "A history can hold a retraction without the assertion before it: narrowing
   an attribute from cardinality many to one leaves its earlier values'
   assertions out of history, and so did switching `:db/noHistory` off before
   #1217. The export wrote such a retraction, the replay found nothing to
   retract and dropped it, and the import failed verification. The export now
   leaves it out."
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

(defn- narrowed!
  "a's `:x` is overwritten after the narrowing; its assertion was written under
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

(defn- switched-off-before-1217!
  "`:x` is written under `:db/noHistory`, the flag goes off the way it did
   before #1217 (no copy into history), and `:x` is overwritten."
  [conn]
  (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                    {:db/ident :tags :db/valueType :db.type/keyword
                     :db/cardinality :db.cardinality/one :db/noHistory true}])
  (d/transact conn [{:k "a" :tags :x}])
  (with-redefs [datahike.db.transaction/follow-history-setting (fn [db-after _ _] db-after)]
    (d/transact conn [{:db/id [:db/ident :tags] :db/noHistory false}]))
  (d/transact conn [{:k "a" :tags :q}]))

(deftest a-history-export-leaves-out-a-retraction-without-its-assertion
  (doseq [[label source!] [["narrowed to cardinality one" narrowed!]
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
