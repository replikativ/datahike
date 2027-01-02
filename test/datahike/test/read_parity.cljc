(ns datahike.test.read-parity
  "One set of semantic examples for both hosts and both CLJS read modes.
   Timing, failure injection and page counts live in async-query-test."
  (:require #?(:clj [clojure.test :refer [is testing]]
               :cljs [cljs.test :refer-macros [is testing]])
            [clojure.core.async :as a :refer [<!]]
            [datahike.api :as d]
            [datahike.datom :as dd]
            [datahike.db :as db]
            [datahike.db.utils :as dbu]
            [datahike.index :as di]
            [datahike.query :as q]
            #?(:cljs [datahike.test.cold-index :as cold])))

(defn graph []
  (d/db-with
   (db/empty-db {:code {:db/unique :db.unique/identity}
                 :friend {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
                 :part {:db/valueType :db.type/ref :db/isComponent true}
                 :tags {:db/cardinality :db.cardinality/many}}
                {:keep-history? true}
                {:datahike/branching-factor 8})
   [{:db/id 17592186050001 :name "Ada" :code "A" :tags ["a" "b" "c"] :friend [17592186050002 17592186050003] :part 17592186050004}
    {:db/id 17592186050002 :name "Beth" :code "B" :friend [17592186050001]}
    {:db/id 17592186050003 :name "Charles" :code "C"}
    {:db/id 17592186050004 :name "Dana" :part 17592186050005}
    {:db/id 17592186050005 :name "Ellie"}]))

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
   A vector of view functions supplies multiple sources from the same DB.
   One flush per suite. Every cold run opens an independent reader."
  ([db cases] (check-reads db identity cases))
  ([db view cases]
   (a/go
     (let [snapshot #?(:cljs (cold/snapshot-db! db) :clj nil)
           views (if (vector? view) view [view])
           read! (fn [source request args options]
                   (let [[primary & others] (mapv #(% source) views)]
                     (read-request primary request (concat others args) options)))]
       (doseq [[request expected & args] cases
               reference? (if (:selector request) [false] [false true])
               :let [expected (if reference? (get (meta request) ::reference expected) expected)]]
         (testing (pr-str [request args (if reference? :reference :default)])
           (is (= expected (binding [q/*disable-planner* reference? q/*query-result-cache?* false]
                             (read! db request args {}))) "direct")
           #?(:cljs
              (let [run #(binding [q/*disable-planner* reference?]
                           (cold/run (read! % request args {:sync? false})))
                    reader (cold/restore-db snapshot)]
                (is (= {:value expected :inline? true} (<! (run db))) "resident")
                (is (= {:value expected :inline? false} (<! (run (:db reader)))) "cold")
                (is (seq @(:reads reader)) "exercised the store")))))
       true))))

(def first-instant #inst "2024-01-01T00:00:00Z")
(def second-instant #inst "2024-01-02T00:00:00Z")

(defn tx-at [db instant data]
  (:db-after (d/with db {:tx-data data :tx-meta {:db/txInstant instant}})))

(defn imported-at
  "`data` as a transaction of `instant`, which can be before the last one: `transact`
   refuses that, but a dump of Datahike 0.8 can have such times."
  [db instant data]
  (let [after (:db-after (d/with db data))
        tx    (:max-tx after)
        attr  (dbu/attr-ref-or-ident after :db/txInstant)
        given (first (d/datoms after :eavt tx attr))
        in    (fn [index order]
                (-> index
                    (di/-remove given order 0)
                    (di/-insert (dd/datom tx attr instant tx) order 0)))]
    (-> after (update :eavt in :eavt) (update :aevt in :aevt))))

(defn timeline []
  (let [start (db/empty-db {:name {:db/index true}
                            :code {:db/unique :db.unique/identity}
                            :tags {:db/cardinality :db.cardinality/many}}
                           {:keep-history? true} {:datahike/branching-factor 8})
        before (tx-at start first-instant [{:db/id 17592186050001 :name "Ada" :code "A" :tags ["a" "b"]}
                                           {:db/id 17592186050002 :name "Beth" :code "B"}])
        after (tx-at before second-instant [[:db/add 17592186050001 :name "Alice"]
                                            [:db/retract 17592186050001 :tags "a"]
                                            [:db/add 17592186050001 :tags "c"]])]
    [after (:max-tx before) (:max-tx after)]))

(defn validity []
  ;; Distinguish valid time from system time. The third transaction
  ;; retracts Ada only in the period beginning on January 2.
  (let [add (fn [db tx from to data]
              (:db-after (d/with db {:tx-data data
                                     :tx-meta (cond-> {:db/txInstant tx}
                                                from (assoc :db.valid/from from)
                                                to (assoc :db.valid/to to))})))
        start (db/empty-db {:name {:db/index true}
                            :code {:db/unique :db.unique/identity}}
                           {:keep-history? true} {:datahike/branching-factor 8})
        db (add start #inst "2025-01-01" nil nil [{:db/id 17592186050003 :name "Cara"}])
        before (add db #inst "2025-01-02" first-instant nil
                    [{:db/id 17592186050001 :name "Ada" :code "A"}])
        after (add before #inst "2025-01-03" second-instant #inst "2024-01-03"
                   [[:db/add 17592186050001 :name "Alice"] {:db/id 17592186050002 :name "Beth"}])]
    [after (:max-tx before) (:max-tx after)]))
