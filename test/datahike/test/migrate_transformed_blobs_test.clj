(ns datahike.test.migrate-transformed-blobs-test
  "A transformed dump is a disclosure boundary: what the transform drops may not
   leave with the blobs either."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.core.async :refer [<!!]]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.blob :as blob]
            [datahike.gc-guard :refer [with-unreferenced-writes]]
            [datahike.migrate :as m]
            [konserve.binary :as kb]
            [konserve.core :as k]
            [konserve.memory :refer [new-mem-store]]))

(def ^:private schema
  [{:db/ident :doc/tenant :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :doc/file :db/valueType :db.type/store-ref :db/cardinality :db.cardinality/one}])

(defn- config []
  (let [id (random-uuid)]
    {:store {:backend :file :path (str (io/file (System/getProperty "java.io.tmpdir") (str "dh-tenants-" id))) :id id}
     :schema-flexibility :write :keep-history? true}))

(defn- content ^bytes [s] (.getBytes ^String s "UTF-8"))
(def ^:private ours (blob/blob-id (content "ours")))
(def ^:private replaced (blob/blob-id (content "ours, replaced")))
(def ^:private theirs (blob/blob-id (content "theirs")))
(def ^:private elsewhere (blob/blob-id (content "theirs, in a bucket")))

(defn- with-tenants [f]
  (let [cfg (config)]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try
        (d/transact conn schema)
        (with-unreferenced-writes (:id (:store cfg))
          (doseq [s ["ours" "ours, replaced" "theirs"]]
            (k/bassoc (:store @conn) (blob/blob-id (content s)) (content s) {:sync? true}))
          (d/transact conn [{:db/id 100 :doc/tenant "us" :doc/file replaced}
                            {:db/id 200 :doc/tenant "them" :doc/file theirs}
                            {:db/id 201 :doc/tenant "them" :doc/file elsewhere}])
          (d/transact conn [[:db/add 100 :doc/file ours]]))
        (f conn)
        (finally (d/release conn) (d/delete-database cfg))))))

(def ^:private only-us (remove (fn [[e]] (#{200 201} e))))

(defn- with-directory [f]
  (let [dir (io/file (System/getProperty "java.io.tmpdir") (str "dh-transformed-" (random-uuid)))]
    (try (f (str dir))
         (finally (when (.exists dir) (run! io/delete-file (reverse (file-seq dir))))))))

(defn- blob-files [dir]
  (into #{} (map #(parse-uuid (.getName ^java.io.File %))) (.listFiles (io/file dir "store-refs"))))

(defn- check-manifest [manifest carried]
  (is (= {:self-contained? true :carried-count (count carried) :carried (vec (sort carried)) :external []}
         (into {} (:store-refs manifest))))
  (is (not (str/includes? (pr-str manifest) (str theirs))) "not even the id"))

(deftest a-dump-holds-only-the-blobs-its-records-name
  (with-tenants
    (fn [conn]
      (doseq [sort? [true false], history? [true false]
              :let [carried (if history? #{ours replaced} #{ours})]]
        (testing {:sort? sort? :history? history?}
          (with-directory
            (fn [dir]
              (check-manifest (m/export-transformed @conn dir only-us {:sort? sort? :history? history?}) carried)
              (is (= carried (blob-files dir)))
              (is (:ok? (m/verify dir)))
              (let [cfg (config)]
                (d/create-database cfg)
                (let [target (d/connect cfg)]
                  (try
                    (m/import-db target dir)
                    (is (= #{["us" ours]}
                           (d/q '[:find ?t ?f :where [?e :doc/tenant ?t] [?e :doc/file ?f]] @target)))
                    (is (= "ours" (String. ^bytes (k/bget (:store @target) ours (kb/to-bytes {:sync? true}) {:sync? true}) "UTF-8")))
                    (is (nil? (k/bget (:store @target) theirs (kb/to-bytes {:sync? true}) {:sync? true})))
                    (finally (d/release target) (d/delete-database cfg))))))))))))

(deftest the-same-in-a-store-and-asynchronously
  (with-tenants
    (fn [conn]
      (doseq [sync? [true false]
              :let [await* #(if sync? % (<!! %))]]
        (testing {:sync? sync?}
          (let [store (<!! (new-mem-store (atom {}) {:sync? false}))
                manifest (await* (m/export-transformed @conn {:store store :prefix "dump"} only-us {:sync? sync? :history? false}))
                keys (pr-str (map :key (k/keys store {:sync? true})))]
            (check-manifest manifest #{ours})
            (is (str/includes? keys (str ours)))
            (is (not (str/includes? keys (str theirs))))
            (is (:ok? (m/verify {:store store :prefix "dump"}))))
          (with-directory
            (fn [dir]
              (check-manifest (await* (m/export-transformed @conn dir only-us {:sync? sync? :history? false})) #{ours})
              (is (= #{ours} (blob-files dir))))))))))

(deftest a-redacted-reference-and-no-reference-at-all
  (with-tenants
    (fn [conn]
      (with-directory
        (fn [dir]
          (let [manifest (m/export-transformed @conn dir (remove (fn [[_ a]] (= a :doc/file))))]
            (is (nil? (:store-refs manifest)))
            (is (empty? (blob-files dir)))))))))

(deftest a-stateful-transform-sees-one-stream
  (with-tenants
    (fn [conn]
      (with-directory
        (fn [dir]
          (let [seen (atom 0)
                manifest (m/export-transformed @conn dir (map (fn [r] (swap! seen inc) r)))]
            (is (= @seen (get-in manifest [:semantic-digest :count])) (pr-str (keys manifest)))
            (is (= [elsewhere] (get-in manifest [:store-refs :external]))
                "a blob that is not in the store is still declared")))))))
