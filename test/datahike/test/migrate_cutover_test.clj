(ns datahike.test.migrate-cutover-test
  "The cutover with a short write stop of `doc/migration.md`: restore a
   snapshot, then replay what the source wrote since."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.migrate :as m])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- config [flexibility]
  {:store {:backend :memory :id (random-uuid)} :schema-flexibility flexibility :keep-history? true})

(defn- without-tx-entities [db]
  (into #{} (comp (remove #(= (:e %) (:tx %))) (map (juxt :e :a :v :added)))
        (d/datoms (d/history db) :eavt)))

(defn- replay! [target report]
  (when-let [ops (seq (->> (:tx-data report)
                           (remove (fn [d] (= (:e d) (:tx d))))
                           (mapv (fn [d] [(if (:added d) :db/add :db/retract) (:e d) (:a d) (:v d)]))))]
    (d/transact target ops)))

(deftest what-the-source-wrote-since-the-snapshot-is-replayed
  (doseq [flexibility [:read :write]
          build? [true false]]
    (testing (str flexibility (when build? ", bulk restore"))
      (let [[from to] (repeatedly #(config flexibility))
            dir (str (Files/createTempDirectory "dh-cutover" (make-array FileAttribute 0)) "/dump")]
        (run! d/create-database [from to])
        (let [source (d/connect from) target (d/connect to)]
          (try
            (d/transact source [{:db/ident :name :db/valueType :db.type/string
                                 :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                                {:db/ident :friend :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}])
            (d/transact source [{:name "Ada"} {:name "Grace"}])
            (m/export-db @source dir {:history? true})
            (let [backlog (mapv #(d/transact source %)
                                (cond-> [[{:name "Ada" :friend {:name "Alan"}}]
                                         [[:db/retractEntity [:name "Grace"]]]
                                         ;; an attribute the snapshot does not have
                                         [{:db/ident :age :db/valueType :db.type/long
                                           :db/cardinality :db.cardinality/one :db/index true}]
                                         [{:name "Ada" :age 36} {:name "Alan" :age 41}]
                                         [{:name "Ada" :age 37}]
                                         [{:db/id [:db/ident :age] :db/doc "in years"}]]
                                  (= :read flexibility) (conj [{:name "Ada" :undeclared 1}])))]
              (m/import-db target dir {:build-indexes? build?})
              (run! #(replay! target %) backlog)
              (is (= (without-tx-entities @source) (without-tx-entities @target)))
              (is (= (d/schema @source) (d/schema @target)))
              (is (= #{["Ada" 37] ["Alan" 41]}
                     (d/q '[:find ?n ?a :where [?e :name ?n] [?e :age ?a]] @target)))
              (is (= [37 41] (mapv :v (d/datoms @target :avet :age)))))
            (finally (run! d/release [source target])
                     (run! d/delete-database [from to]))))))))
