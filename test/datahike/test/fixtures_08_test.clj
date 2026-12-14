(ns datahike.test.fixtures-08-test
  "Restore every 0.8 fixture with the current importer and compare it against
   the `expected.edn` beside it.

   The fixtures under `test/datahike/test/fixtures/0.8/` are dumps written by
   the 0.8 exporter, one per feature (see `datahike.test.fixtures-08-gen`).
   They are the gate for the 0.9 storage format: its importer must restore each
   of them, and this test is the check it has to pass. `expected.edn` names
   entities by ident, unique value or transaction instant, never by id, so the
   comparison holds across a renumbering import."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.migrate :as m]
            [datahike.test.fixtures-08-gen :as gen]
            [konserve.core :as k]))

(defn- read-expected [dir]
  (edn/read-string (slurp (io/file dir "expected.edn"))))

(defn- spec-of [fixture-dir]
  (or (first (filter #(= fixture-dir (:dir %)) gen/fixtures))
      (throw (ex-info "no generator spec for fixture" {:dir fixture-dir}))))

(defn- target-cfg [expected]
  (merge {:store {:backend :memory :id (random-uuid)}
          :index :datahike.index/persistent-set}
         (:config expected)))

(defn- temp-dir []
  (str (java.nio.file.Files/createTempDirectory "dh-fixtures-08-"
                                                (make-array java.nio.file.attribute.FileAttribute 0))))

(defn- import-opts
  "A secondary index's `:path` names a directory on the machine that wrote the
   dump; a restore puts the index somewhere of its own."
  [spec]
  (if (:secondary? spec)
    (let [p (temp-dir)]
      {:xform (map (fn [[e a v :as r]]
                     (if (and (= :db.secondary/config a) (map? v) (:path v))
                       (assoc r 2 (assoc v :path p))
                       r)))})
    {}))

(defn- blob-string [store id]
  (some-> (k/bget store id
                  (fn [{:keys [input-stream]}]
                    (when input-stream (slurp input-stream :encoding "UTF-8")))
                  {:sync? true})))

(defn- restore-and-check! [dir spec]
  (let [expected (read-expected dir)
        cfg      (target-cfg expected)]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try
        (let [report (m/import-db conn (str dir) (import-opts spec))]
          (is (true? (:verified? report)) (str dir " verified"))
          (when (:secondary? spec)
            (gen/await-ready conn (:secondary-indices expected)))
          (let [actual (gen/summarize-fixture @conn spec)]
            (doseq [k (keys (dissoc expected :blobs :branch))]
              (is (= (get expected k) (get actual k))
                  (str dir " " k))))
          (when-let [blobs (:blobs expected)]
            (doseq [[id payload] blobs]
              (is (= payload (blob-string (:store @conn) id))
                  (str dir " blob " id " restored with its bytes")))))
        (finally
          (d/release conn)
          (d/delete-database cfg))))))

(defn- fixture-dir [name] (io/file gen/root name))

(deftest history-fixture
  (restore-and-check! (fixture-dir "history") (spec-of "history")))

(deftest attribute-refs-fixture
  (restore-and-check! (fixture-dir "attribute-refs") (spec-of "attribute-refs")))

(deftest value-types-fixture
  (restore-and-check! (fixture-dir "value-types") (spec-of "value-types")))

(deftest store-refs-fixture
  (restore-and-check! (fixture-dir "store-refs") (spec-of "store-refs")))

(deftest secondary-fixture
  (restore-and-check! (fixture-dir "secondary") (spec-of "secondary")))

(deftest read-mode-fixture
  (restore-and-check! (fixture-dir "read-mode") (spec-of "read-mode")))

(deftest branches-fixture
  (testing "each branch's dump restores on its own. The commit graph (the fork,
            the merge's parents) is NOT in a 0.8 dump; see the generator."
    (doseq [b ["db" "feature"]]
      (restore-and-check! (io/file (fixture-dir "branches") b) (spec-of "branches")))))

(deftest pg-shapes-fixture
  (restore-and-check! (fixture-dir "pg-shapes") (spec-of "pg-shapes")))
