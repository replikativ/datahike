(ns datahike.test.ident-test
  (:require
   [clojure.test :as t :refer [is deftest]]
   [datahike.api :as d]
   [datahike.db :as db]))

(def db
  (-> (db/empty-db {:ref {:db/valueType :db.type/ref}})
      (d/db-with [[:db/add 17592186050001 :db/ident :ent1]
                  [:db/add 17592186050002 :db/ident :ent2]
                  [:db/add 17592186050002 :ref 17592186050001]])))

(deftest test-q
  (is (= 17592186050001 (d/q '[:find ?v .
                               :where [:ent2 :ref ?v]] db)))
  (is (= 17592186050002 (d/q '[:find ?f .
                               :where [?f :ref :ent1]] db))))

(deftest test-transact!
  (let [db' (d/db-with db [[:db/add :ent1 :ref :ent2]])]
    (is (= 17592186050002 (-> (d/entity db' :ent1) :ref :db/id)))))

(deftest test-entity
  (is (= {:db/ident :ent1}
         (into {} (d/entity db :ent1)))))

(deftest test-pull
  (is (= {:db/id 17592186050001, :db/ident :ent1}
         (d/pull db '[*] :ent1))))

#_(user/test-var #'test-transact!)
#_(t/test-ns 'datahike.test.ident)
