(ns datahike.test.filter-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is are deftest testing]]
      :clj  [clojure.test :as t :refer        [is are deftest testing]])
   [datahike.api :as d]
   [datahike.constants :as c]
   [datahike.db :as db]))

(deftest test-filter-db
  (let [empty-db (db/empty-db {:aka {:db/cardinality :db.cardinality/many} :password {} :name {} :email {}})
        [aka password] (map #(d/entid empty-db %) [:aka :password])
        db (-> empty-db
               (d/db-with [{:db/id 17592186050001
                            :name  "Petr"
                            :email "petya@spb.ru"
                            :aka   ["I" "Great"]
                            :password "<SECRET>"}
                           {:db/id 17592186050002
                            :name  "Ivan"
                            :aka   ["Terrible" "IV"]
                            :password "<PROTECTED>"}
                           {:db/id 17592186050003
                            :name  "Nikolai"
                            :aka   ["II"]
                            :password "<UNKNOWN>"}]))
        remove-pass (fn [_ datom] (not= password (:a datom)))
        remove-ivan (fn [_ datom] (not= 17592186050002 (:e datom)))
        long-akas   (fn [udb datom] (or (not= aka (:a datom))
                                        ;; has just 1 aka
                                        (<= (count (:aka (d/entity udb (:e datom)))) 1)
                                        ;; or aka longer than 4 chars
                                        (>= (count (:v datom)) 4)))]

    (are [_db _res] (= (d/q '[:find ?v :where [_ :password ?v]] _db) _res)
      db                        #{["<SECRET>"] ["<PROTECTED>"] ["<UNKNOWN>"]}
      (d/filter db remove-pass) #{}
      (d/filter db remove-ivan) #{["<SECRET>"] ["<UNKNOWN>"]}
      (-> db (d/filter remove-ivan) (d/filter remove-pass)) #{})

    (are [_db _res] (= (d/q '[:find ?v :where [_ :aka ?v]] _db) _res)
      db                        #{["I"] ["Great"] ["Terrible"] ["IV"] ["II"]}
      (d/filter db remove-pass) #{["I"] ["Great"] ["Terrible"] ["IV"] ["II"]}
      (d/filter db remove-ivan) #{["I"] ["Great"] ["II"]}
      (d/filter db long-akas)   #{["Great"] ["Terrible"] ["II"]}
      (-> db (d/filter remove-ivan) (d/filter long-akas)) #{["Great"] ["II"]}
      (-> db (d/filter long-akas) (d/filter remove-ivan)) #{["Great"] ["II"]})

    (testing "Entities"
      (is (= (:password (d/entity db 17592186050001)) "<SECRET>"))
      (is (= (:password (d/entity (d/filter db remove-pass) 17592186050001) ::not-found) ::not-found))
      (is (= (:aka (d/entity db 17592186050002)) #{"Terrible" "IV"}))
      (is (= (:aka (d/entity (d/filter db long-akas) 17592186050002)) #{"Terrible"})))

    (testing "Index access"
      (is (= (map :v (d/datoms db :aevt :password))
             ["<SECRET>" "<PROTECTED>" "<UNKNOWN>"]))
      (is (= (map :v (d/datoms (d/filter db remove-pass) :aevt :password))
             [])))

    (testing "equiv"
      (is (= (d/db-with db [[:db.fn/retractEntity 17592186050002]])
             (d/filter db remove-ivan)))
      (is (= empty-db
             (d/filter empty-db (constantly true))
             (d/filter db (fn [_ datom] (< (:e datom) c/user0)))))))

  (testing "double filtering"
    (let [db       (d/db-with (db/empty-db {})
                              [{:db/id 17592186050001, :name "Petr", :age 32}
                               {:db/id 17592186050002, :name "Oleg"}
                               {:db/id 17592186050003, :name "Ivan", :age 12}])
          has-age? (fn [db datom] (some? (:age (d/entity db (:e datom)))))
          adult?   (fn [db datom] (>= (:age (d/entity db (:e datom))) 18))
          names    (fn [db] (map :v (d/datoms db :aevt :name)))]
      (is (= ["Petr" "Oleg" "Ivan"] (names db)))
      (is (= ["Petr" "Ivan"]        (names (-> db (d/filter has-age?)))))
      (is (= ["Petr"]               (names (-> db (d/filter has-age?) (d/filter adult?))))))))
