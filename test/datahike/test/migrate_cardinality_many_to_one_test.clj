(ns datahike.test.migrate-cardinality-many-to-one-test
  "A many→one cardinality change round-trips through export/import (sorted and
   streaming exports). It used to fail verification (19 expected, 18 present) because the
   SOURCE history held a retraction of a card-many-era value without its
   assertion — see `datahike.test.cardinality-history-test`."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.constants :as c]
            [datahike.migrate :as m]
            [datahike.test.utils :as utils]))

(defn- cfg [attribute-refs?]
  {:store {:backend :memory :id (java.util.UUID/randomUUID)}
   :keep-history? true :schema-flexibility :write :attribute-refs? attribute-refs?})

(defn- teardown [conn]
  (let [cfg (:config @conn)] (d/release conn) (d/delete-database cfg)))

(defn- history [db]
  (frequencies (map (comp vec seq)
                    (filter #(> (:tx %) c/tx0) (d/datoms (d/history db) :eavt)))))

(deftest many-to-one-round-trips
  (doseq [attribute-refs? [false true] sort? [true false]]
    (testing (str ":attribute-refs? " attribute-refs? ", sorted " sort?)
      (let [src (utils/setup-db (cfg attribute-refs?))
            tgt (utils/setup-db (cfg attribute-refs?))
            dir (io/file (System/getProperty "java.io.tmpdir") (str "dh-m2o-" (random-uuid)))]
        (try
          (d/transact src [{:db/ident :name :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                           {:db/ident :tag :db/valueType :db.type/keyword
                            :db/cardinality :db.cardinality/many}])
          (d/transact src [{:name "a" :tag [:x :y]}])
          (d/transact src [[:db/retract [:name "a"] :tag :y]])
          (d/transact src [{:db/id :tag :db/cardinality :db.cardinality/one}])
          (d/transact src [{:name "a" :tag :z}])
          (m/export-db @src (str dir) {:history? true :sort? sort?})
          (is (:verified? (m/import-db tgt (str dir) {:eids :preserve})))
          (is (= (:hash @src) (:hash @tgt)))
          (is (= (history @src) (history @tgt)))
          (finally
            (teardown src)
            (teardown tgt)
            (when (.exists dir) (run! io/delete-file (reverse (file-seq dir))))))))))
