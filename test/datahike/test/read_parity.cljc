(ns datahike.test.read-parity
  "One set of semantic examples for both hosts and both CLJS read modes.
   Timing, failure injection and page counts live in async-query-test."
  (:require #?(:clj [clojure.test :refer [is testing]]
               :cljs [cljs.test :refer-macros [is testing]])
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.db :as db]
            #?(:cljs [datahike.test.cold-index :as cold])))

(defn graph []
  (d/db-with
   (db/empty-db {:code {:db/unique :db.unique/identity}
                 :friend {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
                 :part {:db/valueType :db.type/ref :db/isComponent true}
                 :tags {:db/cardinality :db.cardinality/many}}
                {:keep-history? true}
                {:datahike/branching-factor 8})
   [{:db/id 1 :name "Ada" :code "A" :tags ["a" "b" "c"] :friend [2 3] :part 4}
    {:db/id 2 :name "Beth" :code "B" :friend [1]}
    {:db/id 3 :name "Charles" :code "C"}
    {:db/id 4 :name "Dana" :part 5}
    {:db/id 5 :name "Ellie"}]))

(def reach-rules
  '[[(reach ?a ?b) [?a :friend ?b]]
    [(reach ?a ?b) [?a :friend ?c] (reach ?c ?b)]])

(defn- read-request [db request args options]
  (cond
    (:eids request) (d/pull-many db (merge request options))
    (:selector request) (d/pull db (merge request options))
    :else (d/q (assoc (merge (if (:query request) request {:query request}) options)
                      :args (into [db] args)))))

(defn check-reads
  "Pass an owned, fresh DB and rows of [query-or-pull expected & inputs].
   One flush per suite. Every cold run opens an independent reader."
  [db cases]
  (a/go
    (let [snapshot #?(:cljs (cold/snapshot-db! db) :clj nil)]
      (doseq [[request expected & args] cases]
        (testing (pr-str [request args])
          (is (= expected (read-request db request args {})) "direct")
          #?(:cljs
             (let [run #(cold/run (read-request % request args {:sync? false}))
                   reader (cold/restore-db snapshot)]
               (is (= {:value expected :inline? true} (<! (run db))) "resident")
               (is (= {:value expected :inline? false} (<! (run (:db reader)))) "cold")
               (is (seq @(:reads reader)) "exercised the store")))))
      true)))
