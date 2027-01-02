(ns datahike.test.store-cbor-test
  "Everything Datahike stores is CBOR: the serializer byte of every blob says so,
   and a reader without Datahike's handlers finds the datoms as rows."
  (:require [boring.data :as data]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [datahike.api :as d]
            [datahike.commit-delta :as delta]
            [datahike.index.interface :as di]
            [datahike.store :as ds]
            [datahike.test.scratch :as scratch]
            [konserve.core :as k]
            [konserve.store :as ks]
            [superv.async :refer [<?? S]])
  (:import [java.io File FileInputStream]
           [java.util Date]
           [org.replikativ.persistent_sorted_set Branch]))

(use-fixtures :each scratch/fixture)

(defn- config [& {:as extra}]
  (merge {:store {:backend :file :id (random-uuid)
                  :path (str (scratch/path) "/cbor-" (random-uuid))}
          :writer {:backend :self :writer-ownership :exclusive}
          :schema-flexibility :write
          :keep-history? true}
         extra))

(defn- serializer-bytes [cfg]
  (into #{}
        (for [^File f (file-seq (io/file (get-in cfg [:store :path])))
              :when (and (.isFile f) (.endsWith (.getName f) ".ksv"))]
          (with-open [in (FileInputStream. f)]
            (aget (.readNBytes in 4) 1)))))

(defmacro ^:private with-conn [[conn cfg] & body]
  `(let [~conn (d/connect ~cfg)]
     (try ~@body (finally (d/release ~conn)))))

(def ^:private values
  {:db.type/string  ["" "ascii" "Grüße 😀"]
   :db.type/long    [0 -1 Long/MAX_VALUE Long/MIN_VALUE]
   :db.type/double  [1.0 -0.5 1e300 Double/POSITIVE_INFINITY]
   :db.type/float   [(float 1.0) (float 0.1)]
   :db.type/bigint  [1N (bigint 1e30)]
   :db.type/bigdec  [1.0M 1.10M -12345678901234567890.123M]
   :db.type/boolean [true false]
   :db.type/instant [(Date. 0) (Date. -1) (Date. 1766700000123)
                     (Date. Long/MAX_VALUE) (Date. Long/MIN_VALUE)]
   :db.type/uuid    [(random-uuid)]
   :db.type/keyword [:a :b/c]
   :db.type/symbol  ['a 'b/c]})

(deftest arrays-and-tuples-keep-type-and-content
  (let [cfg (config)
        arrays {:v/bytes [byte-array [[] [0 1 -1 127 -128]]]
                :v/floats [float-array [[1.0 -0.1 Float/NaN]]]
                :v/doubles [double-array [[0.1 -0.0 Double/MIN_VALUE]]]}
        tuple [1 "a" :k (Date. 5) 1.5]]
    (d/create-database cfg)
    (with-conn [conn cfg]
      (d/transact conn (into [{:db/ident :v/tuple :db/valueType :db.type/tuple :db/cardinality :db.cardinality/one
                               :db/tupleTypes [:db.type/long :db.type/string :db.type/keyword :db.type/instant :db.type/double]}]
                             (for [[a t] {:v/bytes :db.type/bytes :v/floats :db.type/float-array
                                          :v/doubles :db.type/double-array}]
                               {:db/ident a :db/valueType t :db/cardinality :db.cardinality/many})))
      (d/transact conn (into [[:db/add "e" :v/tuple tuple]]
                             (for [[a [make contents]] arrays, c contents] [:db/add "e" a (make c)]))))
    (with-conn [conn cfg]
      (is (= [tuple] (map :v (d/datoms @conn :aevt :v/tuple))))
      (doseq [[a [make contents]] arrays
              :let [stored (map :v (d/datoms @conn :aevt a))]]
        (is (= #{(class (make 0))} (set (map class stored))))
        ;; printed, NaN and -0.0 are told apart
        (is (= (set (map (comp pr-str vec make) contents)) (set (map (comp pr-str vec) stored))))))
    (d/delete-database cfg)))

(deftest a-node-of-an-unknown-name-is-not-read-as-an-empty-one
  (let [cfg (config :index-config {:branching-factor 8})]
    (d/create-database cfg)
    (with-conn [conn cfg]
      (d/transact conn [{:db/ident :n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])
      (d/transact conn (mapv (fn [n] {:n n}) (range 100)))
      (let [store (:store @conn)]
        (doseq [{:keys [key]} (k/keys store {:sync? true})
                :when (and (uuid? key) (instance? Branch (k/get store key nil {:sync? true})))]
          (k/assoc store key (data/tagged-value 27 ["datahike.index/BrancX" {:level 1}]) {:sync? true}))))
    (is (= :datahike.cbor/invalid-node
           (try (with-conn [conn cfg] (run! :v (d/datoms @conn :aevt :n)))
                (catch Throwable e (:type (ex-data e))))))
    (d/delete-database cfg)))

(deftest values-keep-type-and-content
  (let [cfg (config)
        attr #(keyword "v" (name %))]
    (d/create-database cfg)
    (with-conn [conn cfg]
      (d/transact conn (vec (for [t (keys values)]
                              {:db/ident (attr t) :db/valueType t
                               :db/cardinality :db.cardinality/many :db/index true})))
      (d/transact conn (vec (for [[t vs] values, v vs] [:db/add "e" (attr t) v]))))
    (with-conn [conn cfg]
      (doseq [[t vs] values]
        (testing t
          (let [stored (map :v (d/datoms @conn :aevt (attr t)))]
            (is (= (set (map (juxt class str) vs)) (set (map (juxt class str) stored))))
            (doseq [v vs]
              (is (= [v] (map :v (d/datoms @conn :avet (attr t) v))) (pr-str v)))))))
    (is (= #{3} (serializer-bytes cfg)))
    (d/delete-database cfg)))

(deftest metadata-of-values-is-not-stored
  (let [cfg (assoc (config) :schema-flexibility :read)
        value (with-meta [1 {:a (with-meta #{2} {:note "x"})}] {:validate inc})]
    (d/create-database cfg)
    (with-conn [conn cfg]
      (d/transact conn [{:value value}]))
    (with-conn [conn cfg]
      (let [stored (:v (first (d/datoms @conn :aevt :value)))]
        (is (= value stored))
        (is (nil? (meta stored)))
        (is (nil? (meta (:a (second stored)))))))
    (d/delete-database cfg)))

(defn- extended-time
  "An instant as a reader of plain CBOR gets it."
  [^Date d]
  (data/tagged-value 1001 {1 (quot (.getTime d) 1000) -3 (rem (.getTime d) 1000)}))

(deftest a-reader-without-our-handlers-finds-datoms
  (let [cfg (config)]
    (d/create-database cfg)
    (with-conn [conn cfg]
      (d/transact conn [{:db/ident :n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])
      (d/transact conn (mapv (fn [n] {:n n}) (range 2000)))
      ;; a checkpoint that leaves no change in a root, so that all datoms are in leaves
      (with-redefs [delta/max-commits 1, delta/checkpoint-buffers (constantly {:root-buffer 0 :branch-buffer 0})]
        (d/transact conn [[:db/retract (:e (first (d/datoms @conn :eavt))) :n]
                          [:db/retractEntity (:e (nth (d/datoms @conn :aevt :n) 7))]]))
      (let [datoms #(set (map (juxt :e :a :v :tx :added) %))
            expected (into (datoms (d/datoms @conn :eavt)) (datoms (d/datoms (d/history @conn) :eavt)))
            store (ks/connect-store (:store cfg) {:sync? true})]
        (try
          (let [leaves (->> (k/keys store {:sync? true})
                            (map :key)
                            (filter uuid?)
                            (map #(k/get store % nil {:sync? true}))
                            (filter #(and (data/unknown-record? %)
                                          (= "datahike.index/Leaf" (data/frame-name %)))))
                sums (fn [column] (rest (reductions + 0 column)))
                found (into #{}
                            (mapcat (fn [{[es as vs ts] :datoms}]
                                      (map (fn [e a v t] [e a v (quot t 2) (even? t)]) (sums es) (sums as) vs (sums ts))))
                            leaves)]
            (is (seq leaves))
            (is (every? found
                        (map (fn [d] (update d 2 #(if (inst? %) (extended-time %) %))) expected))))
          (finally (ks/release-store (:store cfg) store {:sync? true})))))
    (d/delete-database cfg)))

(deftest nodes-with-other-settings-survive
  (doseq [[what cfg] {"small nodes, buffered writes" (config :index-config {:branching-factor 8 :diff-buf-size 16})
                      "without commit records" (config :commit-graph? false)
                      "salted addresses" (config :crypto-hash? true)
                      "attribute ids" (config :attribute-refs? true)}]
    (testing what
      (d/create-database cfg)
      (with-conn [conn cfg]
        (d/transact conn [{:db/ident :n :db/valueType :db.type/long :db/index true
                           :db/cardinality :db.cardinality/one}])
        (doseq [part (partition-all 50 (range 1000))]
          (d/transact conn (mapv (fn [n] {:n n}) part)))
        (<?? S (d/gc-storage conn (Date.))))
      (with-conn [conn cfg]
        (is (= (set (range 1000)) (set (map first (d/q '[:find ?n :where [_ :n ?n]] @conn)))))
        (is (= [[999]] (vec (d/q '[:find ?n :where [_ :n ?n] [(> ?n 998)]] @conn)))))
      (is (= #{3} (serializer-bytes cfg)))
      (d/delete-database cfg))))

(deftest another-serializer-is-refused
  (let [cfg (assoc-in (config) [:store :config :encoding :serializer] :FressianSerializer)]
    (is (= :datahike.store/unsupported-serializer
           (try (d/create-database cfg) (catch clojure.lang.ExceptionInfo e (:type (ex-data e))))))
    (testing "a backend that ignores the config is named, not met as nil on a write"
      (let [store-config (:store (config))
            store (ks/create-store store-config {:sync? true})]
        (try
          (is (= :datahike.store/unsupported-serializer
                 (try (di/add-konserve-handlers {:index :datahike.index/persistent-set :store store-config} store)
                      (catch clojure.lang.ExceptionInfo e (:type (ex-data e))))))
          (finally (ks/release-store store-config store {:sync? true})))))
    (is (= :BoringSerializer
           (get-in (ds/cbor-config {:backend :tiered
                                    :frontend-config {:backend :memory}
                                    :backend-config {:backend :file}})
                   [:backend-config :config :encoding :serializer])))))
