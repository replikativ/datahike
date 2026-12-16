(ns datahike.test.tx-fn-test
  (:require #?(:clj [clojure.test :refer [deftest is]]
               :cljs [cljs.test :refer-macros [deftest is]])
            [datahike.api :as d #?@(:cljs [:include-macros true])]
            [datahike.db :as db]
            [is.simm.partial-cps.async :as pa #?@(:cljs [:include-macros true])]))

(d/def-tx-fn increment-by [db e n]
  (let [m (pa/await (d/pull db {:selector [:score] :eid e :sync? sync?}))]
    [[:db/add e :score (+ (:score m) n)]]))

(deftest directly-callable
  (let [before (d/db-with (db/empty-db) [[:db/add 100 :score 5]])
        after (d/db-with before [[:db.fn/call increment-by 100 4]])]
    (is (= 9 (:score (d/pull after [:score] 100))))
    (is (= 5 (:score (d/pull before [:score] 100))))))

(deftest arguments-are-not-datom-components
  (let [record (fn [_ & args] [[:db/add 101 :args (vec args)]])
        db (d/db-with (db/empty-db {:db/ident {:db/unique :db.unique/identity}
                                    :friend {:db/valueType :db.type/ref}})
                      [{:db/id 100 :db/ident :app/record :db/fn record}])]
    (doseq [call [[:app/record "text" :friend :db/current-tx 42]
                  [:db.fn/call record :friend :db/current-tx 42]]]
      (is (= (if (= :app/record (first call)) (next call) (nnext call))
             (:args (d/pull (d/db-with db [call]) [:args] 101)))))))
