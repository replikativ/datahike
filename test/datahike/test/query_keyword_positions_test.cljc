(ns datahike.test.query-keyword-positions-test
  "A keyword in an entity, ref or attribute position names the entity whose
   :db/ident it is, whatever produced it -- a :db/ident value, a stored keyword
   value, a function, an input -- as in Datomic.

   The oracle, on both engines, is Datomic's recorded answers
   (test/resources/keyword-positions-datomic.clj). Where Datomic throws
   -- a keyword that names no entity ('Cannot resolve key'), an entity id met
   in a keyword-valued position -- datahike matches nothing. Cases Datomic
   refuses for their shape (insufficient binding) are skipped."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [is deftest testing]]
      :clj [clojure.test :as t :refer [is deftest testing]])
   #?(:clj [clojure.edn :as edn])
   #?(:clj [clojure.java.io :as io])
   [clojure.walk :as walk]
   [datahike.api :as d]
   [datahike.constants :as const]
   [datahike.db :as db]
   [datahike.query :as q]))

(def schema
  [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :kw :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
   {:db/ident :color :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}])

(def enums [{:db/ident :color/red} {:db/ident :color/blue}])

(def data
  {:main [{:name "alice" :kw :color/red :color :color/red}
          {:name "bob" :kw :color/blue :color :color/blue}]
   :dangling [{:name "alice" :kw :color/red :color :color/red}
              {:name "bob" :kw :not-an-ident :color :color/blue}]})

(defn- mk [k]
  (-> (db/empty-db nil {:store {:backend :memory :id #?(:clj (java.util.UUID/randomUUID) :cljs (random-uuid))}
                        :keep-history? true
                        :schema-flexibility :write})
      (d/db-with schema)
      (d/db-with enums)
      (d/db-with (data k))))

(def dbs (delay {:main (mk :main) :dangling (mk :dangling)}))

(defn- run [db planner? query args]
  (binding [q/*disable-planner* (not planner?)
            q/*query-result-cache?* false]
    (try (set (map (fn [row] (if (sequential? row) (vec row) [row]))
                   (apply d/q query db args)))
         (catch #?(:clj Throwable :cljs :default) e
           [:raised (or (:error (ex-data e)) (ex-message e))]))))

(defn- canon
  "An entity id becomes its ident, or [:e name]."
  [db r]
  (walk/postwalk
   (fn [x]
     (if (and (integer? x) (<= 1 x const/usermax))
       (let [e (d/pull db [:db/ident :name] x)]
         (or (:db/ident e) (when (:name e) [:e (:name e)]) x))
       x))
   r))

(defn- answers [k query args]
  (into {} (for [planner? [true false]]
             [(if planner? :planner :reference)
              (let [db (get @dbs k)]
                (canon db (run db planner? query args)))])))

#?(:clj
   (def fixture
     (delay (edn/read-string (slurp (io/file "test/resources/keyword-positions-datomic-fixture.edn"))))))

#?(:clj
   (deftest keyword-positions-agree-with-datomic
     (is (< 150 (count @fixture)) "the recorded fixture is present")
     (doseq [{:keys [id db query args datomic]} @fixture
             ;; Datomic refuses the query's shape (a fully unbound pattern
             ;; run first): not a keyword question
             :when (not (and (vector? datomic) (= :throws (first datomic))
                             (re-find #"Insufficient binding" (str (nth datomic 2 "")))))]
       (let [res (answers db query args)
             ;; Datomic throws where a keyword names no entity or an entity id
             ;; meets a keyword-valued position; datahike matches nothing
             expected (if (and (vector? datomic) (= :throws (first datomic))) #{} datomic)]
         (testing (pr-str id query args)
           (is (= expected (res :planner)) "planner vs Datomic")
           (is (= expected (res :reference)) "reference vs Datomic"))))))

(deftest representation-and-misses
  (let [kw (get @dbs :main)
        name-eid (:db/id (d/pull kw [:db/id] :name))
        red (:db/id (d/pull kw [:db/id] :color/red))]
    (doseq [planner? [true false]]
      (testing (str "planner " planner?)
        (is (= #{[name-eid]} (run kw planner? '[:find ?a :where [?e :name "alice"] [?e ?a "alice"]] [])))
        (is (= #{[name-eid]} (run kw planner? '[:find ?a :where [?a :db/ident :name] [?e :name "alice"] [?e ?a "alice"]] [])))
        ;; an entity id bound to an attribute position names that attribute
        (is (= #{["alice"] ["bob"]} (run kw planner? '[:find ?n :in $ ?a :where [_ ?a ?n]] [name-eid])))
        (is (= #{["alice"] ["bob"]} (run kw planner? '[:find ?n :in $ [?a ...] :where [_ ?a ?n]] [[name-eid]])))
        ;; A numeric input keeps its value when selecting an attribute.
        (is (= #{[name-eid "alice"] [name-eid "bob"]} (run kw planner? '[:find ?a ?n :in $ [?a ...] :where [_ ?a ?n]] [[name-eid]])))
        ;; a function output after the rule call that consumes it
        (is (= #{[:color/red :color/red]}
               (run kw planner? '[:find ?k ?i :in $ % :where (r ?k ?i) [(ground :color/red) ?k]]
                    ['[[(r ?k ?i) [?k :db/ident ?i]]]])))
        ;; an id that names no attribute matches nothing
        (is (= #{} (run kw planner? '[:find ?n :in $ ?a :where [_ ?a ?n]] [red])))
        ;; a keyword that names no entity matches nothing
        (is (= #{} (run kw planner? '[:find ?i :in $ ?x :where [?x :db/ident ?i]] [:not-an-ident])))
        (is (= #{} (run kw planner? '[:find ?i :in $ [?x ...] :where [?x :db/ident ?i]] [[:not-an-ident]])))
        (is (= #{} (run (get @dbs :dangling) planner?
                        '[:find ?i :where [?e :name "bob"] [?e :kw ?k] [?k :db/ident ?i]] [])))))))

(deftest a-keyword-resolves-against-its-own-source
  (let [main (get @dbs :main) dangling (get @dbs :dangling)
        q '[:find ?i :in $ $2 :where [$2 ?e :name "alice"] [$2 ?e :kw ?k] [$2 ?k :db/ident ?i]]]
    (doseq [planner? [true false]]
      (is (= #{[:color/red]} (run main planner? q [dangling])))
      (is (= #{[:color/red]} (run dangling planner? q [main]))))))

(deftest lookup-failure-is-distinct-from-stored-keywords
  (let [source (d/db-with (get @dbs :main)
                          [{:db/id 17592186050104 :db/ident :datahike.query/error :kw :datahike.query/error}])]
    (doseq [planner? [true false]]
      (is (= #{[17592186050104]} (run source planner? '[:find ?e :where [?e :kw :datahike.query/error]] [])))
      (is (= #{[17592186050104]} (run source planner? '[:find ?e :where [?e :db/ident :datahike.query/error]] [])))
      (is (= #{} (run source planner? '[:find ?v :in $ [?e ...] :where [?e :kw ?v]]
                      [[[:db/ident :missing]]]))))))
