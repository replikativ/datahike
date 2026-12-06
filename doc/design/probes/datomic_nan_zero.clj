;; Datomic 1.0.7705 probe, 2026-12-06: signed zero and NaN in indexes.
;; Run: clojure -M:datomic doc/design/probes/datomic_nan_zero.clj
(require '[datomic.api :as d])

(def uri "datomic:mem://zero-probe")
(d/delete-database uri)
(d/create-database uri)
(def conn (d/connect uri))

@(d/transact conn [{:db/ident :x/many :db/valueType :db.type/double
                    :db/cardinality :db.cardinality/many :db/index true}
                   {:db/ident :x/one :db/valueType :db.type/double
                    :db/cardinality :db.cardinality/one :db/index true}
                   {:db/ident :x/uniq :db/valueType :db.type/double
                    :db/cardinality :db.cardinality/one :db/unique :db.unique/value}
                   {:db/ident :x/fmany :db/valueType :db.type/float
                    :db/cardinality :db.cardinality/many :db/index true}])

(defn show [label f]
  (println label "=>" (try (pr-str (f)) (catch Throwable t (str "THROWS " (.getMessage t))))))

;; card-many: 0.0 and -0.0 on one entity
(def r1 @(d/transact conn [{:db/id "e" :x/many [0.0 -0.0]}]))
(def e1 (get-in r1 [:tempids "e"]))
(show "many [0.0 -0.0] stored values" #(mapv :v (d/datoms (d/db conn) :eavt e1 :x/many)))
(show "many: then assert -0.0 again, tx datoms"
      #(count (:tx-data @(d/transact conn [[:db/add e1 :x/many -0.0]]))))

;; card-one: -0.0 then 0.0
(def r2 @(d/transact conn [{:db/id "o" :x/one -0.0}]))
(def e2 (get-in r2 [:tempids "o"]))
(show "one: assert 0.0 over -0.0, tx-data"
      #(mapv (juxt :v :added) (rest (:tx-data @(d/transact conn [[:db/add e2 :x/one 0.0]])))))
(show "one: value now" #(:x/one (d/entity (d/db conn) e2)))

;; unique: -0.0 on one entity, 0.0 on another
@(d/transact conn [{:x/uniq -0.0}])
(show "uniq: 0.0 on a second entity" #(count (:tx-data @(d/transact conn [{:x/uniq 0.0}]))))

;; AVET order
@(d/transact conn [{:x/many [##NaN ##Inf ##-Inf 1.0 -1.0 5e-324]}])
(show "avet order :x/many" #(mapv :v (d/datoms (d/db conn) :avet :x/many)))
(show "avet seek 0.0" #(mapv :v (d/datoms (d/db conn) :avet :x/many 0.0)))
(show "avet seek -0.0" #(mapv :v (d/datoms (d/db conn) :avet :x/many -0.0)))
(show "avet seek NaN" #(mapv :v (d/datoms (d/db conn) :avet :x/many ##NaN)))
(show "q = 0.0" #(d/q '[:find [?v ...] :where [_ :x/many ?v] [(= ?v 0.0)]] (d/db conn)))
(show "q pattern -0.0" #(d/q '[:find [?e ...] :in $ ?v :where [?e :x/many ?v]] (d/db conn) -0.0))
(show "q pattern NaN" #(d/q '[:find [?e ...] :in $ ?v :where [?e :x/many ?v]] (d/db conn) ##NaN))

;; float type
@(d/transact conn [{:x/fmany [(float 0.0) (float -0.0) (float ##NaN) (float 1.0)]}])
(show "avet order :x/fmany" #(mapv :v (d/datoms (d/db conn) :avet :x/fmany)))


;; NaN in a cardinality-many assertion
(def uri "datomic:mem://nan-probe-2")
(d/create-database uri)
(def conn (d/connect uri))
@(d/transact conn [{:db/ident :x/many :db/valueType :db.type/double
                    :db/cardinality :db.cardinality/many :db/index true}
                   {:db/ident :y/many :db/valueType :db.type/double
                    :db/cardinality :db.cardinality/many :db/index true}])
;; without NaN
(def ra @(d/transact conn [{:db/id "a" :y/many [##Inf ##-Inf 1.0 -1.0 5e-324 -0.0]}]))
(show "no-NaN: tx-data values" #(sort (map :v (rest (:tx-data ra)))))
(show "no-NaN: avet" #(mapv :v (d/datoms (d/db conn) :avet :y/many)))
;; with NaN
(def rb @(d/transact conn [{:db/id "b" :x/many [##NaN ##Inf ##-Inf 1.0 -1.0 5e-324]}]))
(def eb (get-in rb [:tempids "b"]))
(show "NaN: tx-data values" #(mapv :v (rest (:tx-data rb))))
(show "NaN: eavt of entity" #(mapv :v (d/datoms (d/db conn) :eavt eb)))
(show "NaN: avet" #(mapv :v (d/datoms (d/db conn) :avet :x/many)))
(show "NaN: pull" #(d/pull (d/db conn) '[:x/many] eb))
(show "NaN: q all" #(d/q '[:find [?v ...] :in $ ?e :where [?e :x/many ?v]] (d/db conn) eb))
(shutdown-agents) (d/shutdown true)
