(ns datahike.test.online-gc-refusal-test
  "Online GC frees the nodes a commit replaced, which is sound only when the
  head is the one thing naming them. 0.8 refused it where commit records or
  fused roots keep naming them. On stores with a store header -- every database
  this version creates (0.9 format, step 1) -- it is refused outright, at create
  and at connect, whatever the other settings, and `:allow-unsafe-config` does
  not override that; online-gc! skips such a database. Online GC is removed
  before 0.9.0."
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

(def ^:private settings
  [["commit-graph" {}]
   ["crypto" {:crypto-hash? true}]
   ["fuse" {:commit-graph? false :fuse-index-roots? true}]
   ["both" {:fuse-index-roots? true}]
   ["safe in 0.8" {:commit-graph? false}]
   ["unsafe-config" {:commit-graph? false :allow-unsafe-config true}]])

(deftest create-refuses-it
  (doseq [[label create] settings]
    (testing label
      (let [c (cfg (str "create-" label) (merge create ogc))]
        (is (= :datahike.store/online-gc-disabled
               (:error (error-data #(d/create-database c)))))))))

(deftest connect-refuses-it-too
  (doseq [[label create] settings]
    (testing label
      (let [c (cfg label create)]
        (is (= :datahike.store/online-gc-disabled
               (:error (connect-error c (merge c ogc)))))))))

(deftest a-database-without-online-gc-is-unaffected
  (let [c (cfg "off" {})]
    (is (nil? (connect-error c (assoc c :online-gc {:enabled? false}))))))

(deftest a-direct-online-gc-call-skips-the-database
  (testing "online-gc! frees nothing, so an older commit still reads exactly
            its datoms"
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
