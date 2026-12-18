(ns datahike.test.tx-fn-test
  (:require #?(:clj [clojure.test :refer [deftest is]]
               :cljs [cljs.test :refer-macros [deftest is]])
            [datahike.api :as d]
            [datahike.db :as db]))

(deftest arguments-are-not-datom-components
  (let [record (fn [_ & args] [[:db/add 101 :args (vec args)]])
        db (d/db-with (db/empty-db {:db/ident {:db/unique :db.unique/identity}
                                    :friend {:db/valueType :db.type/ref}})
                      [{:db/id 100 :db/ident :app/record :db/fn record}])]
    ;; Function arguments are application data, not an entity, attribute
    ;; and value: a string is no tempid and :db/current-tx no transaction.
    (doseq [call [[:app/record "text" :friend :db/current-tx 42]
                  [:db.fn/call record :friend :db/current-tx 42]]]
      (is (= (if (= :app/record (first call)) (next call) (nnext call))
             (:args (d/pull (d/db-with db [call]) [:args] 101)))))))
