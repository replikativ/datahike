(ns datahike.test.entity-test
  (:require
   [#?(:cljs cljs.reader :clj clojure.edn) :as edn]
   #?(:cljs [cljs.test    :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer        [is deftest testing]])
   [clojure.walk]
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.impl.entity :as de]
   [datahike.test.core-test :as tdc]))

#?(:cljs (def Throwable js/Error))

(t/use-fixtures :once tdc/no-namespace-maps)

(deftest test-entity
  (let [db (-> (db/empty-db {:aka {:db/cardinality :db.cardinality/many}})
               (d/db-with [{:db/id 17592186050001, :name "Ivan", :age 19, :aka ["X" "Y"]}
                           {:db/id 17592186050002, :name "Ivan", :sex "male", :aka ["Z"]}
                           [:db/add 17592186050003 :huh? false]]))
        e  (d/entity db 17592186050001)]
    (is (= (:db/id e) 17592186050001))
    (is (identical? (d/entity-db e) db))
    (is (= (:name e) "Ivan"))
    (is (= (e :name) "Ivan")) ; IFn form
    (is (= (:age  e) 19))
    (is (= (:aka  e) #{"X" "Y"}))
    (is (= true (contains? e :age)))
    (is (= false (contains? e :not-found)))
    (is (= (into {} e)
           {:name "Ivan", :age 19, :aka #{"X" "Y"}}))
    (is (= (into {} (d/entity db 17592186050001))
           {:name "Ivan", :age 19, :aka #{"X" "Y"}}))
    (is (= (into {} (d/entity db 17592186050002))
           {:name "Ivan", :sex "male", :aka #{"Z"}}))
    (let [e3 (d/entity db 17592186050003)]
      (is (= (into {} e3) {:huh? false})) ; Force caching.
      (is (false? (:huh? e3))))

    (is (= (pr-str (d/entity db 17592186050001)) "{:db/id 17592186050001}"))
    (is (= (pr-str (let [e (d/entity db 17592186050001)] (:unknown e) e)) "{:db/id 17592186050001}"))
    ;; read back in to account for unordered-ness
    (is (= (edn/read-string (pr-str (let [e (d/entity db 17592186050001)] (:name e) e)))
           (edn/read-string "{:name \"Ivan\", :db/id 17592186050001}")))))

(deftest test-entity-refs
  (let [db (-> (db/empty-db {:father   {:db/valueType   :db.type/ref}
                             :children {:db/valueType   :db.type/ref
                                        :db/cardinality :db.cardinality/many}})
               (d/db-with
                [{:db/id 17592186050001, :children [17592186050010]}
                 {:db/id 17592186050010, :father 17592186050001, :children [17592186050100 17592186050101]}
                 {:db/id 17592186050100, :father 17592186050010}
                 {:db/id 17592186050101, :father 17592186050010}]))
        e  #(d/entity db %)]

    (is (= (:children (e 17592186050001))   #{(e 17592186050010)}))
    (is (= (:children (e 17592186050010))  #{(e 17592186050100) (e 17592186050101)}))

    (testing "empty attribute"
      (is (= (:children (e 17592186050100)) nil)))

    (testing "nested navigation"
      (is (= (-> (e 17592186050001) :children first :children) #{(e 17592186050100) (e 17592186050101)}))
      (is (= (-> (e 17592186050010) :children first :father) (e 17592186050010)))
      (is (= (-> (e 17592186050010) :father :children) #{(e 17592186050010)}))

      (testing "after touch"
        (let [e1  (e 17592186050001)
              e10 (e 17592186050010)]
          (de/touch e1)
          (de/touch e10)
          (is (= (-> e1 :children first :children) #{(e 17592186050100) (e 17592186050101)}))
          (is (= (-> e10 :children first :father) (e 17592186050010)))
          (is (= (-> e10 :father :children) #{(e 17592186050010)})))))

    (testing "backward navigation"
      (is (= (:_children (e 17592186050001))  nil))
      (is (= (:_father   (e 17592186050001))  #{(e 17592186050010)}))
      (is (= (:_children (e 17592186050010)) #{(e 17592186050001)}))
      (is (= (:_father   (e 17592186050010)) #{(e 17592186050100) (e 17592186050101)}))
      (is (= (-> (e 17592186050100) :_children first :_children) #{(e 17592186050001)})))))

(deftest test-entity-misses
  (let [db (-> (db/empty-db {:name {:db/unique :db.unique/identity}})
               (d/db-with [{:db/id 17592186050001, :name "Ivan"}
                           {:db/id 17592186050002, :name "Oleg"}]))]
    (is (nil? (d/entity db nil)))
    (is (nil? (d/entity db "abc")))
    (is (nil? (d/entity db :keyword)))
    (is (nil? (d/entity db [:name "Petr"])))
    (is (= 17592186050777 (:db/id (d/entity db 17592186050777))))
    (is (thrown-with-msg? Throwable #"Lookup ref attribute should be marked as :db/unique: \[:not-an-attr 777\]"
                          (d/entity db [:not-an-attr 777])))))

;; Excluded on cljs (cljs bug): clojure.walk over an Entity yields {:db/id 1}
;; instead of the entity's attribute map.
#?(:clj
   (deftest test-entity-walk
     (let [ivan {:name "Ivan", :age 19, :aka #{"X" "Y"}}
           db (-> (db/empty-db {:aka {:db/cardinality :db.cardinality/many}})
                  (d/db-with [(assoc ivan :db/id 17592186050001)]))
           e  (d/entity db 17592186050001)]
       (is (= (clojure.walk/walk identity identity e) ivan))
       (is (= (clojure.walk/postwalk identity e) ivan))
       (is (= (clojure.walk/prewalk identity e) ivan)))))
