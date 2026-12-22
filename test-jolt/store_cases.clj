(ns store-cases
  "File stores across runtimes. `create` writes a store, `update` opens a store
  the other runtime wrote, checks it and transacts, and `verify` reopens it and
  checks both runtimes' transactions, the history and the indices."
  (:require [datahike.api :as d]))

(def schema
  [{:db/ident :person/name :db/valueType :db.type/string :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :person/age :db/valueType :db.type/long :db/cardinality :db.cardinality/one :db/index true}
   {:db/ident :person/friend :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}])

(def people (for [i (range 200)] {:person/name (str "p" i) :person/age i}))

(defn- config [dir serializer]
  {:store {:backend :file :path dir :id #uuid "30000000-0000-0000-0000-000000000001"
           :config {:encoding {:serializer (keyword serializer)}}}
   :schema-flexibility :write
   :keep-history? true})

(defn- ages [db] (d/q '[:find ?n ?a :where [?e :person/name ?n] [?e :person/age ?a]] db))

(defn -main [mode dir serializer]
  (let [cfg (config dir serializer)]
    (case mode
      "create"
      (do (d/create-database cfg)
          (let [conn (d/connect cfg)]
            (d/transact conn schema)
            (d/transact conn (vec people))
            (d/transact conn [{:db/id [:person/name "p1"] :person/friend [[:person/name "p2"]]}])
            (d/release conn)
            (println "Created a" serializer "store")))

      "update"
      (let [conn (d/connect cfg)
            db @conn]
        (assert (= 200 (count (ages db))))
        (assert (= 42 (:person/age (d/pull db [:person/age] [:person/name "p42"]))))
        (assert (= [{:person/name "p2"}] (:person/friend (d/pull db [{:person/friend [:person/name]}] [:person/name "p1"]))))
        (assert (= (range 10 20) (map :v (d/index-range db {:attrid :person/age :start 10 :end 19}))))
        (assert (= 199 (:v (first (d/rseek-datoms db :avet :person/age)))))
        (d/transact conn [{:db/id [:person/name "p0"] :person/age 1000} {:person/name "late" :person/age 7}])
        (d/release conn)
        (println "Updated the" serializer "store written by the other runtime"))

      "verify"
      (let [conn (d/connect cfg)
            db @conn]
        (assert (= 201 (count (ages db))))
        (assert (= 1000 (:person/age (d/pull db [:person/age] [:person/name "p0"]))))
        (assert (= 7 (:person/age (d/pull db [:person/age] [:person/name "late"]))))
        (assert (= #{0 1000} (set (map first (d/q '[:find ?a :where [?e :person/name "p0"] [?e :person/age ?a]] (d/history db))))))
        (assert (= 1000 (:v (first (d/rseek-datoms db :avet :person/age)))))
        (d/release conn)
        (println "Verified the" serializer "store after the other runtime's update")))))
