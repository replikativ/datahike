(ns datahike.test.scriptum-purge-test
  "A purge has to take the value out of the files a Scriptum index consists of.
   Lucene only marks a deleted document, and garbage collection keeps every file
   the current index names."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [datahike.api :as d]
            [datahike.index.secondary.scriptum]
            [datahike.test.scratch :as scratch]
            [superv.async :refer [<?? S]])
  (:import [java.nio.charset StandardCharsets]
           [java.nio.file Files]
           [java.util Date]))

(use-fixtures :each scratch/fixture)

(def ^:private marker "k7wq9xj4vbn2")

(defn- files-with-marker [path]
  (count (filter (fn [^java.io.File f]
                   (and (.isFile f)
                        (.contains (String. (Files/readAllBytes (.toPath f)) StandardCharsets/ISO_8859_1)
                                   ^String marker)))
                 (file-seq (io/file path)))))

(defn- bodies [conn]
  (set (d/q '[:find [?b ...] :where [_ :doc/body ?b]] @conn)))

(defn- with-documents
  "A database with 50 documents, of which number 7 holds the marker."
  [f]
  (let [store-path (str (scratch/path) "/scriptum-purge-" (random-uuid))
        cfg {:store {:backend :file :id (random-uuid) :path store-path}
             ;; the only writer, so that a collection does not spare recent files
             :writer {:backend :self :writer-ownership :exclusive}
             :keep-history? true
             :schema-flexibility :write}]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try
        (d/transact conn [{:db/ident :doc/id :db/valueType :db.type/long
                           :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                          {:db/ident :doc/body :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :idx/body
                           :db.secondary/type :scriptum
                           :db.secondary/attrs [:doc/body]
                           :db.secondary/config {:path (str (scratch/path) "/scriptum-purge-cache-" (random-uuid))}
                           :db.secondary/status :ready}])
        (d/transact conn (mapv (fn [n] {:doc/id n
                                        :doc/body (if (= n 7) (str marker " likes tea") (str "person " n))})
                               (range 50)))
        (is (pos? (files-with-marker store-path)) "the index holds the text in the clear")
        (f conn store-path)
        (finally (d/release conn))))))

(defn- collect! [conn]
  (Thread/sleep 20)
  (<?? S (d/gc-storage conn (Date.))))

(deftest a-purged-value-leaves-the-files
  (testing "a current value"
    (with-documents
      (fn [conn store-path]
        (d/transact conn [[:db.purge/attribute [:doc/id 7] :doc/body]])
        (collect! conn)
        (is (zero? (files-with-marker store-path)))
        (is (= 49 (count (bodies conn)))))))
  (testing "a value replaced earlier, which the index holds only as a deleted document"
    (with-documents
      (fn [conn store-path]
        (d/transact conn [{:doc/id 7 :doc/body "another body"}])
        (collect! conn)
        (is (pos? (files-with-marker store-path)) "replacing it is not enough")
        (d/transact conn [[:db/purge [:doc/id 7] :doc/body (str marker " likes tea")]])
        (collect! conn)
        (is (zero? (files-with-marker store-path)))
        (is (contains? (bodies conn) "another body"))
        (is (= 50 (count (bodies conn)))))))
  (testing "a value written and purged in one transaction"
    (with-documents
      (fn [conn store-path]
        (d/transact conn [[:db.purge/entity [:doc/id 7]]])
        (d/transact conn [{:db/id -1 :doc/id 100 :doc/body (str marker " again")}])
        (d/transact conn [[:db/add [:doc/id 100] :doc/body (str marker " and again")]
                          [:db.purge/attribute [:doc/id 100] :doc/body]])
        (collect! conn)
        (is (zero? (files-with-marker store-path)))))))

(deftest a-history-cutoff-takes-replaced-values-out-of-the-files
  (with-documents
    (fn [conn store-path]
      (d/transact conn [{:doc/id 7 :doc/body "another body"}])
      (Thread/sleep 20)
      (d/transact conn [[:db.history.purge/before (Date.)]])
      (collect! conn)
      (is (zero? (files-with-marker store-path)))
      (is (contains? (bodies conn) "another body")))))
