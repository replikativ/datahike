(ns datahike.test.online-gc-refusal-test
  "Online GC frees the nodes a commit replaced, which is sound only when the
  head is the one thing naming them. Create and connect refuse it where commit
  records or fused roots keep naming them, and online-gc! skips such a database;
  on test/online-gc-repros those combinations made older commits read another
  tree's datoms or fail, and let gc-storage! delete the live database."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.migrate.fs :as fs]
            [datahike.online-gc :as online-gc]
            [datahike.versioning :as v]))

(defn- cfg [label overrides]
  (merge {:store {:backend :file
                  :path (fs/temp-store-path! (str "online-gc-refusal-" label))
                  :id (random-uuid)}
          :schema-flexibility :write
          :keep-history? true
          :index-config {:branching-factor 8}}
         overrides))

(def ^:private ogc {:online-gc {:enabled? true :grace-period-ms 0}})

(def ^:private schema
  [{:db/ident :e/id :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :e/n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])

(defn- seed! [conn]
  (d/transact conn schema)
  (d/transact conn (mapv (fn [i] {:e/id i :e/n i}) (range 200))))

(defn- update! [conn round]
  (d/transact conn (mapv (fn [j] {:e/id (mod (+ (* round 37) (* j 13)) 200)
                                  :e/n (+ 10000 (* round 100) j)})
                         (range 10))))

(defn- error-data [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (ex-data e))))

(defn- connect-error
  "ex-data of connecting with `connect-cfg` to a database created with `create-cfg`."
  [create-cfg connect-cfg]
  (d/create-database create-cfg)
  (try
    (error-data #(d/release (d/connect connect-cfg)))
    (finally (d/delete-database create-cfg))))

(deftest create-refuses-it-where-something-else-names-the-freed-nodes
  (testing "commit records, on by default"
    (let [r (error-data #(d/create-database (cfg "create" ogc)))]
      (is (= :online-gc-unsafe (:type r)))
      (is (= [:commit-graph?] (:retainers r)))))
  (testing "fused index roots"
    (is (= [:fuse-index-roots?]
           (:retainers (error-data #(d/create-database
                                     (cfg "create-fuse" (merge ogc {:commit-graph? false
                                                                    :fuse-index-roots? true})))))))))

(deftest connect-refuses-it-too
  (doseq [[label create retainers]
          [["commit-graph" {} [:commit-graph?]]
           ["crypto" {:crypto-hash? true} [:commit-graph?]]
           ["fuse" {:commit-graph? false :fuse-index-roots? true} [:fuse-index-roots?]]
           ["both" {:fuse-index-roots? true} [:commit-graph? :fuse-index-roots?]]]]
    (testing label
      (let [c (cfg label create)
            r (connect-error c (merge c ogc))]
        (is (= :online-gc-unsafe (:type r)))
        (is (= retainers (:retainers r)))))))

(deftest an-existing-online-gc-database-can-switch-it-off
  (testing "a database created with online GC on, before create refused it, is
            refused with it on and opens with it off"
    (let [plain (cfg "legacy" ogc)
          c plain]
      (with-redefs [online-gc/assert-safe-config! identity]
        (d/create-database c))
      (try
        (is (= :online-gc-unsafe (:type (error-data #(d/release (d/connect plain))))))
        (is (nil? (error-data #(d/release (d/connect (assoc plain :online-gc {:enabled? false}))))))
        (is (nil? (error-data #(d/release (d/connect (dissoc plain :online-gc))))))
        (finally (d/delete-database c))))))

(deftest a-database-without-online-gc-is-unaffected
  (let [c (cfg "off" {})]
    (is (nil? (connect-error c (assoc c :online-gc {:enabled? false}))))))

(deftest online-gc-can-be-turned-on-at-connect-where-it-is-safe
  (let [c (cfg "turn-on" {:commit-graph? false})]
    (is (nil? (connect-error c (merge c ogc))))))

(deftest allow-unsafe-config-accepts-the-config
  (let [c (cfg "unsafe" {})]
    (is (nil? (connect-error c (merge c ogc {:allow-unsafe-config true}))))))

(deftest a-direct-online-gc-call-skips-an-unsafe-database
  (testing "called on a database with commit records, online-gc! frees nothing,
            so an older commit still reads exactly its datoms"
    (let [c (cfg "direct" {:crypto-hash? false :keep-history? false})]
      (d/create-database c)
      (try
        (let [conn (d/connect c)]
          (try
            (seed! conn)
            (let [seed-cid (v/commit-id @conn)
                  seed-datoms (mapv (juxt :e :a :v :tx) (d/datoms @conn :eavt))]
              (doseq [round (range 10)]
                (update! conn round)
                (is (zero? (online-gc/online-gc! (:store @conn)
                                                 {:enabled? true :sync? true :grace-period-ms 0}))))
              (is (= seed-datoms (mapv (juxt :e :a :v :tx)
                                       (d/datoms (v/commit-as-db conn seed-cid) :eavt)))))
            (finally (d/release conn))))
        (finally (d/delete-database c))))))

(deftest safe-without-commit-records-or-fused-roots
  (testing "online GC runs, keeps every current datom, and the database reopens"
    (let [c (cfg "safe" (merge ogc {:commit-graph? false}))]
      (d/create-database c)
      (try
        (let [conn (d/connect c)]
          (seed! conn)
          (doseq [round (range 20)] (update! conn round))
          (let [expected (set (d/q '[:find ?i ?n :where [?e :e/id ?i] [?e :e/n ?n]] @conn))]
            (d/release conn)
            (let [conn (d/connect c)]
              (is (= 200 (count expected)))
              (is (= expected (set (d/q '[:find ?i ?n :where [?e :e/id ?i] [?e :e/n ?n]] @conn))))
              (d/release conn))))
        (finally (d/delete-database c))))))
