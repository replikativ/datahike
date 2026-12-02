(ns datahike.test.online-gc-refusal-test
  "Online GC frees the nodes a commit replaced, which is sound only when the
  head is the one thing naming them. Connect refuses it where commit records or
  fused roots keep naming them; on test/online-gc-repros those combinations
  made older commits read another tree's datoms or fail, and let gc-storage!
  delete the live database."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.migrate.fs :as fs]))

(defn- cfg [label overrides]
  (merge {:store {:backend :file
                  :path (fs/temp-store-path! (str "online-gc-refusal-" label))
                  :id (random-uuid)}
          :schema-flexibility :write
          :keep-history? true
          :index-config {:branching-factor 8}
          :online-gc {:enabled? true :grace-period-ms 0}}
         overrides))

(def ^:private schema
  [{:db/ident :e/id :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :e/n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])

(defn- refusal [cfg]
  (d/create-database cfg)
  (try
    (let [conn (d/connect cfg)]
      (d/release conn)
      nil)
    (catch clojure.lang.ExceptionInfo e (ex-data e))
    (finally (d/delete-database cfg))))

(deftest refused-where-something-else-names-the-freed-nodes
  (testing "commit records, on by default"
    (let [r (refusal (cfg "commit-graph" {}))]
      (is (= :online-gc-unsafe (:type r)))
      (is (= [:commit-graph?] (:retainers r)))))
  (testing "with :crypto-hash? true, which requires the commit graph"
    (is (= [:commit-graph?] (:retainers (refusal (cfg "crypto" {:crypto-hash? true}))))))
  (testing "fused index roots"
    (is (= [:fuse-index-roots?]
           (:retainers (refusal (cfg "fuse" {:commit-graph? false :fuse-index-roots? true}))))))
  (testing "both"
    (is (= [:commit-graph? :fuse-index-roots?]
           (:retainers (refusal (cfg "both" {:fuse-index-roots? true})))))))

(deftest a-database-without-online-gc-is-unaffected
  (is (nil? (refusal (cfg "off" {:online-gc {:enabled? false}})))))

(deftest allow-unsafe-config-overrides
  (is (nil? (refusal (cfg "unsafe" {:allow-unsafe-config true})))))

(deftest safe-without-commit-records-or-fused-roots
  (testing "online GC runs, keeps every current datom, and the database reopens"
    (let [cfg (cfg "safe" {:commit-graph? false})]
      (d/create-database cfg)
      (try
        (let [conn (d/connect cfg)]
          (d/transact conn schema)
          (d/transact conn (mapv (fn [i] {:e/id i :e/n i}) (range 200)))
          (doseq [round (range 20)]
            (d/transact conn (mapv (fn [j] {:e/id (mod (+ (* round 37) (* j 13)) 200)
                                            :e/n (+ 10000 (* round 100) j)})
                                   (range 10))))
          (let [expected (set (d/q '[:find ?i ?n :where [?e :e/id ?i] [?e :e/n ?n]] @conn))]
            (d/release conn)
            (let [conn (d/connect cfg)]
              (is (= 200 (count expected)))
              (is (= expected (set (d/q '[:find ?i ?n :where [?e :e/id ?i] [?e :e/n ?n]] @conn))))
              (d/release conn))))
        (finally (d/delete-database cfg))))))
