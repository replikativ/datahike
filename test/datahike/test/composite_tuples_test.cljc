(ns datahike.test.composite-tuples-test
  "Composite `:db/tupleAttrs` and tuple validation, with the attribute named by
   its keyword and by its id. A datom's `a` is the id, while `rschema` and
   `schema` are keyed by ident: code that looks up without resolving finds
   nothing, and says nothing."
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer        [is deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.db.utils :as dbu]))

#?(:cljs (def Throwable js/Error))

(def composite-schema
  [{:db/ident :t/a :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
   {:db/ident :t/b :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
   {:db/ident :t/ab :db/valueType :db.type/tuple
    :db/tupleAttrs [:t/a :t/b]
    :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}])

(def hetero-schema
  [{:db/ident :t/ht :db/valueType :db.type/tuple
    :db/tupleTypes [:db.type/keyword :db.type/keyword]
    :db/cardinality :db.cardinality/one}])

(def triple-composite-schema
  [{:db/ident :triple/a :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
   {:db/ident :triple/b :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
   {:db/ident :triple/c :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
   {:db/ident :triple/abc :db/valueType :db.type/tuple
    :db/tupleAttrs [:triple/a :triple/b :triple/c]
    :db/cardinality :db.cardinality/one}])

(defn- db-with [schema & txs]
  (reduce d/db-with (db/empty-db nil {:schema-flexibility :write :keep-history? false}) (cons schema txs)))

(defn- x-entity [db]
  (d/q '[:find ?e . :where [?e :t/a :x]] db))

(defn- composite-of [db e]
  (:v (first (d/datoms db {:index :eavt :components [e :t/ab]}))))

(deftest schema-of-a-composite
  (let [db (db-with triple-composite-schema)
        e (d/entid db :triple/abc)]
    (is (dbu/tuple? db :db/tupleAttrs))
    (is (dbu/tuple? db (d/entid db :db/tupleAttrs)))
    (is (= [[:triple/a :triple/b :triple/c]]
           (map :v (d/datoms db {:index :eavt
                                 :components [e :db/tupleAttrs [:triple/a :triple/b :triple/c]]}))))
    (is (nil? (d/entid (d/db-with db [[:db/retractEntity e]]) :triple/abc)))))

(deftest composite-tuples-are-derived
  (let [db (db-with composite-schema [{:t/a :x :t/b :y}])]
    (is (= [:x :y] (composite-of db (x-entity db))))
    (is (= 1 (count (d/datoms db {:index :avet :components [:t/ab]})))
        "indexed, which is what a lookup ref needs")
    (is (= (x-entity db) (d/entid db [:t/ab [:x :y]])))))

(deftest uniqueness-on-a-composite-is-enforced
  (let [db (db-with composite-schema [{:t/a :x :t/b :y}] [{:t/a :x :t/b :y}])]
    (is (= 1 (count (d/q '[:find ?e :where [?e :t/a :x]] db))))))

(deftest retracting-a-component-updates-the-composite
  (let [db (db-with composite-schema [{:t/a :x :t/b :y}])
        e (x-entity db)]
    (is (= [:x nil] (composite-of (d/db-with db [[:db/retract e :t/b :y]]) e)))))

(deftest a-composite-cannot-be-written-by-hand
  (let [db (db-with composite-schema [{:t/a :x :t/b :y}])]
    (doseq [attr [:t/ab (d/entid db :t/ab)]]
      (is (thrown-with-msg? Throwable #"Can.t modify tuple attrs directly"
                            (d/db-with db [[:db/add (x-entity db) attr [:p :q]]]))
          (str attr)))))

(deftest heterogeneous-tuple-arity-is-validated
  (let [db (db-with hetero-schema)]
    (is (thrown-with-msg? Throwable #"Cannot store heterogeneous tuple"
                          (d/db-with db [{:t/ht [:only-one]}])))
    (is (thrown-with-msg? Throwable #"Cannot store heterogeneous tuple"
                          (d/db-with db [[:db/add -1 (d/entid db :t/ht) [:a :b :c :d]]])))))
