(ns datahike.test.components-test
  (:require
   [#?(:cljs cljs.reader :clj clojure.edn) :as edn]
   #?(:cljs [cljs.test    :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer        [is deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.test.core-test :as tdc]
   [datahike.impl.entity :as de]))

(t/use-fixtures :once tdc/no-namespace-maps)

#?(:cljs
   (def Throwable js/Error))

(deftest test-components
  (is (thrown-with-msg? Throwable
                        #"Bad attribute specification for :profile: \{:db/isComponent true\} should also have \{:db/valueType :db.type/ref\}"
                        (db/empty-db {:profile {:db/isComponent true}})))
  (is (thrown-with-msg? Throwable
                        #"Bad attribute specification for \{:profile \{:db/isComponent \"aaa\"\}\}, expected one of #\{true false\}"
                        (db/empty-db {:profile {:db/isComponent "aaa" :db/valueType :db.type/ref}})))

  (let [db (d/db-with
            (db/empty-db {:profile {:db/valueType   :db.type/ref
                                    :db/isComponent true}})
            [{:db/id 17592186050001 :name "Ivan" :profile 17592186050003}
             {:db/id 17592186050003 :email "@3"}
             {:db/id 17592186050004 :email "@4"}])
        visible #(edn/read-string (pr-str %))
        touched #(visible (de/touch %))]

    (testing "touch"
      (is (= (touched (d/entity db 17592186050001))
             {:db/id 17592186050001
              :name "Ivan"
              :profile {:db/id 17592186050003
                        :email "@3"}}))
      (is (= (touched (d/entity (d/db-with db [[:db/add 17592186050003 :profile 17592186050004]]) 17592186050001))
             {:db/id 17592186050001
              :name "Ivan"
              :profile {:db/id 17592186050003
                        :email "@3"
                        :profile {:db/id 17592186050004
                                  :email "@4"}}})))
    (testing "retractEntity"
      (let [db (d/db-with db [[:db.fn/retractEntity 17592186050001]])]
        (is (= (d/q '[:find ?a ?v :where [17592186050001 ?a ?v]] db)
               #{}))
        (is (= (d/q '[:find ?a ?v :where [17592186050003 ?a ?v]] db)
               #{}))))

    (testing "retractAttribute"
      (let [db (d/db-with db [[:db.fn/retractAttribute 17592186050001 :profile]])]
        (is (= (d/q '[:find ?a ?v :where [17592186050003 ?a ?v]] db)
               #{}))))

    (testing "reverse navigation"
      (is (= (visible (:_profile (d/entity db 17592186050003)))
             {:db/id 17592186050001})))))

(deftest test-components-multival
  (let [db (d/db-with
            (db/empty-db {:profile {:db/valueType   :db.type/ref
                                    :db/cardinality :db.cardinality/many
                                    :db/isComponent true}})
            [{:db/id 17592186050001 :name "Ivan" :profile [17592186050003 17592186050004]}
             {:db/id 17592186050003 :email "@3"}
             {:db/id 17592186050004 :email "@4"}])
        visible #(edn/read-string (pr-str %))
        touched #(visible (de/touch %))]

    (testing "touch"
      (is (= (touched (d/entity db 17592186050001))
             {:db/id 17592186050001
              :name "Ivan"
              :profile #{{:db/id 17592186050003 :email "@3"}
                         {:db/id 17592186050004 :email "@4"}}})))

    (testing "retractEntity"
      (let [db (d/db-with db [[:db.fn/retractEntity 17592186050001]])]
        (is (= (d/q '[:find ?a ?v :in $ [?e ...] :where [?e ?a ?v]] db [17592186050001 17592186050003 17592186050004])
               #{}))))

    (testing "retractAttribute"
      (let [db (d/db-with db [[:db.fn/retractAttribute 17592186050001 :profile]])]
        (is (= (d/q '[:find ?a ?v :in $ [?e ...] :where [?e ?a ?v]] db [17592186050003 17592186050004])
               #{}))))

    (testing "reverse navigation"
      (is (= (visible (:_profile (d/entity db 17592186050003)))
             {:db/id 17592186050001})))))
