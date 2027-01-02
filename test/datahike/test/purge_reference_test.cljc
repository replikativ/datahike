(ns datahike.test.purge-reference-test
  (:require #?(:cljs [cljs.test :refer-macros [deftest is]]
               :clj [clojure.test :refer [deftest is]])
            [datahike.api :as d]
            [datahike.db :as db]))

(defn- reference-purge-db []
  (d/db-with (db/empty-db nil {:keep-history? true :schema-flexibility :write})
             [{:db/ident :age :db/valueType :db.type/long
               :db/cardinality :db.cardinality/one}
              {:db/ident :friend :db/valueType :db.type/ref
               :db/cardinality :db.cardinality/one}]))

(defn- attribute-values [database field ident]
  (let [a (d/entid database ident)]
    (into #{} (comp (filter #(= a (:a %))) (map :v)) (get database field))))

(deftest purge-normalizes-attribute-idents
  (let [snapshot (-> (reference-purge-db)
                     (d/db-with [{:db/id 17592186060000 :age 1}])
                     (d/db-with [[:db/add 17592186060000 :age 2]])
                     (d/db-with [[:db/add 17592186060000 :age 3]]))]
    (doseq [attr [:age (d/entid snapshot :age)]]
      (let [value-purged (d/db-with snapshot [[:db/purge 17592186060000 attr 1]])
            attribute-purged (d/db-with snapshot [[:db.purge/attribute 17592186060000 attr]])]
        (is (= #{3} (attribute-values value-purged :eavt :age)))
        (is (= #{2} (attribute-values value-purged :temporal-eavt :age)))
        (is (empty? (attribute-values attribute-purged :eavt :age)))
        (is (empty? (attribute-values attribute-purged :temporal-eavt :age)))))))

(deftest purge-entity-removes-current-and-historical-incoming-references
  (let [snapshot (-> (reference-purge-db)
                     (d/db-with [{:db/id 17592186060000 :age 1}
                                 {:db/id 17592186060002 :age 2}
                                 {:db/id 17592186060001 :friend 17592186060000}
                                 {:db/id 17592186060003 :friend 17592186060000}])
                     (d/db-with [[:db/add 17592186060001 :friend 17592186060002]])
                     (d/db-with [[:db/add 17592186060001 :friend 17592186060001]]))
        purged (d/db-with snapshot [[:db.purge/entity 17592186060000]])]
    (is (= #{17592186060000 17592186060001} (attribute-values snapshot :eavt :friend)))
    (is (= #{17592186060001} (attribute-values purged :eavt :friend)))
    (is (= #{17592186060002} (attribute-values purged :temporal-eavt :friend)))
    (is (empty? (filter #(= 17592186060000 (:e %)) (:eavt purged))))))

(deftest purge-reference-values-accepts-keyword-and-numeric-attributes
  (let [snapshot (-> (reference-purge-db)
                     (d/db-with [{:db/id 17592186060000 :age 1}
                                 {:db/id 17592186060002 :age 2}
                                 {:db/id 17592186060001 :friend 17592186060000}])
                     (d/db-with [[:db/add 17592186060001 :friend 17592186060002]])
                     (d/db-with [[:db/add 17592186060001 :friend 17592186060001]]))]
    (doseq [attr [:friend (d/entid snapshot :friend)]]
      (let [purged (d/db-with snapshot [[:db/purge 17592186060001 attr 17592186060000]])]
        (is (= #{17592186060001} (attribute-values purged :eavt :friend)))
        (is (= #{17592186060002} (attribute-values purged :temporal-eavt :friend)))))))
