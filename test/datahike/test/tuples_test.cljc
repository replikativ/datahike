(ns datahike.test.tuples-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is are deftest testing]]
      :clj  [clojure.test :as t :refer        [is are deftest testing]])
   [datahike.api :as d]
   #?(:cljs [clojure.core.async])
   [datahike.test.writer-fixture :as tx #?@(:cljs [:include-macros true])]
   [datahike.db :as db]
   [datahike.test.utils :refer [eav]]
   [datahike.db.utils :as dbu])
  #?(:clj
     (:import [clojure.lang ExceptionInfo])))

(deftest test-schema-declaration
  (testing "composite tuple"
    (is (db/empty-db {:reg/semester+course+student {:db/valueType   :db.type/tuple
                                                    :db/tupleAttrs  [:reg/course :reg/semester :reg/student]}})))

  (testing "heterogeneous tuples"
    (is (db/empty-db  {:player/location {:db/valueType :db.type/tuple
                                         :db/tupleTypes [:db.type/long :db.type/long]}})))

  (testing "homogeneous tuples"
    (is (db/empty-db  {:db/tupleAttrs {:db/valueType :db.type/tuple
                                       :db/tupleType :db.type/keyword}}))))

(tx/deftest implicit-tuple-schema-attributes
  (let [conn (tx/connect {:schema-flexibility :write})]
    (try
      (let [db (d/db conn)]
        (testing "Datomic tuple metaschema attributes are tuple-valued"
          (is (dbu/tuple? db :db/tupleAttrs))
          (is (dbu/tuple? db :db/tupleTypes)))
        (testing "Datahike secondary index attributes are tuple-valued too"
          (is (dbu/tuple? db :db.secondary/attrs)))
        (testing "a one-attribute secondary declaration remains valid"
          (let [{:keys [db-after tempids]}
                (tx/transact conn [[:db/add -1 :db.secondary/attrs [:person/name]]])
                eid (get tempids -1)]
            (is (= [[:person/name]]
                   (mapv :v (d/datoms db-after {:index :eavt
                                                :components [eid :db.secondary/attrs]})))))))
      (finally
        (d/release conn)))))

(tx/deftest retract-tuple-schema-entities
  (let [conn (tx/connect {:schema-flexibility :write})
        attrs [:schema/a :schema/b :schema/c]
        components (mapv (fn [ident]
                           {:db/ident ident
                            :db/valueType :db.type/keyword
                            :db/cardinality :db.cardinality/one})
                         attrs)]
    (try
      (tx/transact conn
                   (into components
                         [{:db/ident :schema/composite
                           :db/valueType :db.type/tuple
                           :db/tupleAttrs attrs
                           :db/cardinality :db.cardinality/one}
                          {:db/ident :schema/heterogeneous
                           :db/valueType :db.type/tuple
                           :db/tupleTypes [:db.type/keyword :db.type/long :db.type/string]
                           :db/cardinality :db.cardinality/one}]))
      (doseq [[ident schema-attr value]
              [[:schema/composite :db/tupleAttrs attrs]
               [:schema/heterogeneous :db/tupleTypes
                [:db.type/keyword :db.type/long :db.type/string]]]]
        (let [db (d/db conn)
              eid (:db/id (d/entity db ident))]
          (testing (str "exact index search for " schema-attr)
            (is (= [value]
                   (mapv :v (d/datoms db {:index :eavt
                                          :components [eid schema-attr value]})))))
          (testing (str "retractEntity for " ident)
            (is (tx/transact conn [[:db/retractEntity eid]]))
            (is (nil? (d/q '[:find ?e . :in $ ?ident
                             :where [?e :db/ident ?ident]]
                           (d/db conn) ident))))))
      (finally
        (d/release conn)))))

(tx/deftest tuple-schema-metadata-follows-datomic-shape
  (let [conn (tx/connect {:schema-flexibility :write})
        component {:db/ident :shape/a
                   :db/valueType :db.type/keyword
                   :db/cardinality :db.cardinality/one}
        schema (fn [ident attr value]
                 {:db/ident ident :db/valueType :db.type/tuple
                  attr value :db/cardinality :db.cardinality/one})]
    (try
      (tx/transact conn [component])
      (testing "malformed vector metadata can still be retracted for cleanup"
        (let [eid (:db/id (d/entity (d/db conn) :shape/a))]
          (doseq [value [[]
                         [:shape/a]
                         [:shape/a "not-an-ident"]
                         [:shape/a :shape/b :shape/c :shape/d :shape/e
                          :shape/f :shape/g :shape/h :shape/i]]]
            (is (tx/transact conn [[:db/retract eid :db/tupleAttrs value]])))))
      (testing "scalar tuple metadata raises a transaction syntax error"
        (let [error (try
                      (tx/transact conn [(schema :shape/scalar :db/tupleAttrs :shape/a)])
                      nil
                      (catch #?(:clj ExceptionInfo :cljs js/Error) e e))]
          (is (= :transact/syntax (:error (ex-data error))))
          (is (re-find #"Tuple values must be vectors" (ex-message error)))))
      (doseq [bad [(schema :shape/attrs-short :db/tupleAttrs [:shape/a])
                   (schema :shape/attrs-long :db/tupleAttrs
                           [:shape/a :shape/b :shape/c :shape/d :shape/e
                            :shape/f :shape/g :shape/h :shape/i])
                   (schema :shape/attrs-wrong :db/tupleAttrs [:shape/a "not-an-ident"])
                   (schema :shape/types-short :db/tupleTypes [:db.type/keyword])
                   (schema :shape/types-wrong :db/tupleTypes
                           [:db.type/keyword "not-a-type"])]]
        (is (thrown? ExceptionInfo (tx/transact conn [bad]))))
      (finally
        (d/release conn)))))

(tx/deftest test-transaction
  (testing "homogeneous tuple"
    (let [conn (tx/connect {:schema-flexibility :write})]
      (tx/transact conn [{:db/ident       :prices
                          :db/valueType   :db.type/tuple
                          :db/tupleType   :db.type/number
                          :db/cardinality :db.cardinality/one}])
      (testing "of less than 9 values"
        (is (tx/transact conn [{:prices [1 2 3 4 5 6 7 8]}]))
        (testing "are of different types"
          (is (thrown-with-msg? ExceptionInfo #".*Cannot store homogeneous tuple with values of different type.*"
                                (tx/transact conn [{:prices [1 2 3 4 5 6 "fdsfdsf"]}]))))
        (testing "are of wrong type"
          (is (thrown-with-msg? ExceptionInfo #".*Cannot store homogeneous tuple. Values are of wrong type.*"
                                (tx/transact conn [{:prices ["a" "b" "fdsfdsf"]}])))))
      (testing "of more than 8 values"
        (is (thrown-with-msg? ExceptionInfo #".*Cannot store more than 8 values .*"
                              (tx/transact conn [{:prices [1 2 3 4 5 6 7 8 9]}]))))
      (d/release conn)))

  (testing "heterogeneous tuple"
    (let [conn (tx/connect {:schema-flexibility :write})]
      (tx/transact conn [{:db/ident       :coord
                          :db/valueType   :db.type/tuple
                          :db/tupleTypes  [:db.type/long :db.type/keyword]
                          :db/cardinality :db.cardinality/one}])
      (is (tx/transact conn [{:coord [100 :coord/west]}]))
      (testing "with wrong number of values"
        (is (thrown-with-msg? ExceptionInfo #".*Cannot store heterogeneous tuple: expecting 2 values, got 3.*"
                              (tx/transact conn [{:coord [100 :coord/west 9]}]))))
      (testing "with type mismatch"
        (is (thrown-with-msg? ExceptionInfo #".*Cannot store heterogeneous tuple: there is a mismatch between values.* and their types.*"
                              (tx/transact conn [{:coord [100 9]}]))))
      (d/release conn)))

  (testing "composite tuple"
    (let [conn (tx/connect {:schema-flexibility :write})
          reg-schema [{:db/ident       :reg/course
                       :db/valueType   :db.type/string
                       :db/cardinality :db.cardinality/one}
                      {:db/ident       :reg/semester
                       :db/valueType   :db.type/string
                       :db/cardinality :db.cardinality/one}
                      {:db/ident       :reg/student
                       :db/valueType   :db.type/string
                       :db/cardinality :db.cardinality/one}]]
      (tx/transact conn reg-schema)
      (is (tx/transact conn [{:db/ident       :reg/semester+course+student
                              :db/valueType   :db.type/tuple
                              :db/tupleAttrs  [:reg/course :reg/semester :reg/student]
                              :db/cardinality :db.cardinality/one}]))
      (is (tx/transact conn [{:reg/course   "BIO-101"
                              :reg/semester "2018-fall"
                              :reg/student  "johndoe@university.edu"}]))
      (d/release conn)))

  (testing "composite tuple with :db/ident last (issue #754)"
    (let [conn (tx/connect {:schema-flexibility :write})
          reg-schema [{:db/ident       :reg/course
                       :db/valueType   :db.type/string
                       :db/cardinality :db.cardinality/one}
                      {:db/ident       :reg/semester
                       :db/valueType   :db.type/string
                       :db/cardinality :db.cardinality/one}
                      {:db/ident       :reg/student
                       :db/valueType   :db.type/string
                       :db/cardinality :db.cardinality/one}]]
      (tx/transact conn reg-schema)
      ;; Same schema as above but with :db/ident LAST to test attribute ordering
      (is (tx/transact conn [{:db/valueType   :db.type/tuple
                              :db/tupleAttrs  [:reg/course :reg/semester :reg/student]
                              :db/cardinality :db.cardinality/one
                              :db/ident       :reg/semester+course+student-2}]))
      (is (tx/transact conn [{:reg/course   "MATH-201"
                              :reg/semester "2019-spring"
                              :reg/student  "janedoe@university.edu"}]))
      (d/release conn))))

(tx/deftest test-transact-and-query-non-composite
  (testing "heterogeneous"
    (let [conn (tx/connect {:schema-flexibility :write})]
      (tx/transact conn [{:db/ident       :coord
                          :db/valueType   :db.type/tuple
                          :db/tupleTypes  [:db.type/long :db.type/keyword]
                          :db/cardinality :db.cardinality/one}])
      (tx/transact conn [[:db/add 17592186050100 :coord [100 :coord/west]]])
      (is (= #{[[100 :coord/west]]}
             (d/q '[:find ?v
                    :where [_ :coord ?v]]
                  @conn)))
      (d/release conn)))
  (testing "homogeneous"
    (let [conn (tx/connect {:schema-flexibility :write})]
      (tx/transact conn [{:db/ident       :coord
                          :db/valueType   :db.type/tuple
                          :db/tupleType   :db.type/long
                          :db/cardinality :db.cardinality/one}])
      (tx/transact conn [[:db/add 17592186050100 :coord [100 200 300]]])
      (is (= #{[[100 200 300]]}
             (d/q '[:find ?v
                    :where [_ :coord ?v]]
                  @conn)))
      (d/release conn))))

(tx/deftest test-retract-vector-value-of-untyped-attribute
  ;; Beside the #774 tuple tests: both exercise the vector clause of
  ;; datahike.db.search/validate-pattern.
  (testing "schema-on-read: retract a vector value of any length"
    (doseq [v [[] [1] [1 2] [1 2 3] ["a" "b" "c" "d"]]]
      (let [cfg {:store {:backend :memory :id (random-uuid)}
                 :schema-flexibility :read
                 :keep-history? true}
            conn (tx/connect cfg)]
        (tx/transact conn [[:db/add 17592186050100 :untyped/v v]])
        (is (= #{[v]} (d/q '[:find ?v :where [17592186050100 :untyped/v ?v]] @conn)))
        (testing (str ":db/retract " (pr-str v))
          (is (tx/transact conn [[:db/retract 17592186050100 :untyped/v v]]))
          (is (= #{} (d/q '[:find ?v :where [17592186050100 :untyped/v ?v]] @conn))))
        (tx/transact conn [[:db/add 17592186050100 :untyped/v v]])
        (testing (str ":db.fn/retractAttribute " (pr-str v))
          (is (tx/transact conn [[:db.fn/retractAttribute 17592186050100 :untyped/v]]))
          (is (= #{} (d/q '[:find ?v :where [17592186050100 :untyped/v ?v]] @conn))))
        (tx/transact conn [[:db/add 17592186050100 :untyped/v v]])
        (testing (str ":db.fn/retractEntity " (pr-str v))
          (is (tx/transact conn [[:db.fn/retractEntity 17592186050100]]))
          (is (= #{} (d/q '[:find ?v :where [17592186050100 :untyped/v ?v]] @conn))))
        (d/release conn)
        #?(:clj (d/delete-database cfg) :cljs (clojure.core.async/<! (d/delete-database cfg)))))))

(tx/deftest test-retract-entity-with-tuples
  (testing "retractEntity with homogeneous tuple (3+ elements)"
    (let [conn (tx/connect {:schema-flexibility :write})]
      (tx/transact conn [{:db/ident       :taglist
                          :db/valueType   :db.type/tuple
                          :db/tupleType   :db.type/string
                          :db/cardinality :db.cardinality/one}
                         {:db/ident       :expense/id
                          :db/valueType   :db.type/string
                          :db/unique      :db.unique/identity
                          :db/cardinality :db.cardinality/one}])
      ;; Add entity with 3-element tuple
      (tx/transact conn [{:expense/id "exp-123"
                          :taglist ["" "tag139878778372080000" "tag139879675144920000"]}])
      ;; Verify it was added
      (is (= #{[["" "tag139878778372080000" "tag139879675144920000"]]}
             (d/q '[:find ?v
                    :where [_ :taglist ?v]]
                  @conn)))
      ;; Retract the entity - this previously failed with validation error
      (is (tx/transact conn [[:db.fn/retractEntity [:expense/id "exp-123"]]]))
      ;; Verify it was retracted
      (is (= #{}
             (d/q '[:find ?v
                    :where [_ :taglist ?v]]
                  @conn)))
      (d/release conn)))

  (testing "retractEntity with heterogeneous tuple (3 elements)"
    (let [conn (tx/connect {:schema-flexibility :write})]
      (tx/transact conn [{:db/ident       :driver/live-location
                          :db/valueType   :db.type/tuple
                          :db/tupleTypes  [:db.type/instant :db.type/double :db.type/double]
                          :db/cardinality :db.cardinality/one}
                         {:db/ident       :driver/uuid
                          :db/valueType   :db.type/uuid
                          :db/unique      :db.unique/identity
                          :db/cardinality :db.cardinality/one}])
      ;; Add entity with heterogeneous tuple
      (let [uuid #uuid "1530d376-2df8-4318-a51d-8db173c03876"
            timestamp #inst "2025-12-15T05:39:53.898-00:00"]
        (tx/transact conn [{:driver/uuid uuid
                            :driver/live-location [timestamp 15.6683 73.7185]}])
        ;; Verify it was added
        (is (= #{[[timestamp 15.6683 73.7185]]}
               (d/q '[:find ?v
                      :where [_ :driver/live-location ?v]]
                    @conn)))
        ;; Retract the entity
        (is (tx/transact conn [[:db.fn/retractEntity [:driver/uuid uuid]]]))
        ;; Verify it was retracted
        (is (= #{}
               (d/q '[:find ?v
                      :where [_ :driver/live-location ?v]]
                    @conn))))
      (d/release conn)))

  (testing "retract specific tuple value"
    (let [conn (tx/connect {:schema-flexibility :write})]
      (tx/transact conn [{:db/ident       :coords
                          :db/valueType   :db.type/tuple
                          :db/tupleTypes  [:db.type/float :db.type/float :db.type/float]
                          :db/cardinality :db.cardinality/one}])
      ;; Add entity
      (tx/transact conn [[:db/add 17592186050100 :coords [1.0 2.0 3.0]]])
      ;; Retract specific tuple value - this previously failed
      (is (tx/transact conn [[:db/retract 17592186050100 :coords [1.0 2.0 3.0]]]))
      ;; Verify it was retracted
      (is (= #{}
             (d/q '[:find ?v
                    :where [17592186050100 :coords ?v]]
                  @conn)))
      (d/release conn))))

(tx/deftest test-transact-and-query-composite
  (let [conn (tx/connect {:schema-flexibility :write})]
    (tx/transact conn [{:db/ident       :a
                        :db/valueType   :db.type/long
                        :db/cardinality :db.cardinality/one}
                       {:db/ident       :a+b+c
                        :db/valueType   :db.type/tuple
                        :db/tupleAttrs  [:a :b :c]
                        :db/cardinality :db.cardinality/one}])
    (is (tx/transact conn [[:db/add 17592186050100 :a 123]]))
    (is (= #{[123]}
           (d/q '[:find ?v
                  :where [17592186050100 :a ?v]]
                @conn)))
    (is (= #{[17592186050100 [123 nil nil]]}
           (d/q '[:find ?e ?v
                  :where [?e :a+b+c ?v]]
                @conn)))
    (is (= #{[[123 nil nil]]}
           (d/q '[:find ?v
                  :where [17592186050100 :a+b+c ?v]]
                @conn)))
    (d/release conn)))

(defn some-datoms
  [db es]
  (into #{} (map #(eav db %)) (mapcat #(d/datoms db {:index :eavt :components [%]}) es)))

(tx/deftest test-more-composite-transaction
  (let [conn (tx/connect {:schema-flexibility :write})
        e    17592186050100]
    (tx/transact conn [{:db/ident :a
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :b
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :c
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :d
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :a+b
                        :db/valueType :db.type/tuple
                        :db/tupleAttrs [:a :b]
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :a+c+d
                        :db/valueType :db.type/tuple
                        :db/tupleAttrs [:a :c :d]
                        :db/cardinality :db.cardinality/one}])
    (are [tx datoms] (= datoms (some-datoms (:db-after (tx/transact conn tx)) [e]))
      [[:db/add e :a "a"]]
      #{[e :a     "a"]
        [e :a+b   ["a" nil]]
        [e :a+c+d ["a" nil nil]]}

      [[:db/add e :b "b"]]
      #{[e :a     "a"]
        [e :b     "b"]
        [e :a+b   ["a" "b"]]
        [e :a+c+d ["a" nil nil]]}

      [[:db/add e :a "A"]]
      #{[e :a     "A"]
        [e :b     "b"]
        [e :a+b   ["A" "b"]]
        [e :a+c+d ["A" nil nil]]}

      [[:db/add e :c "c"]
       [:db/add e :d "d"]]
      #{[e :a     "A"]
        [e :b     "b"]
        [e :a+b   ["A" "b"]]
        [e :c     "c"]
        [e :d     "d"]
        [e :a+c+d ["A" "c" "d"]]}

      [[:db/add e :a "a"]]
      #{[e :a     "a"]
        [e :b     "b"]
        [e :a+b   ["a" "b"]]
        [e :c     "c"]
        [e :d     "d"]
        [e :a+c+d ["a" "c" "d"]]}

      [[:db/add e :a "A"]
       [:db/add e :b "B"]
       [:db/add e :c "C"]
       [:db/add e :d "D"]]
      #{[e :a     "A"]
        [e :b     "B"]
        [e :a+b   ["A" "B"]]
        [e :c     "C"]
        [e :d     "D"]
        [e :a+c+d ["A" "C" "D"]]}

      [[:db/retract e :a "A"]]
      #{[e :b     "B"]
        [e :a+b   [nil "B"]]
        [e :c     "C"]
        [e :d     "D"]
        [e :a+c+d [nil "C" "D"]]}

      [[:db/retract e :b "B"]]
      #{[e :c     "C"]
        [e :d     "D"]
        [e :a+c+d [nil "C" "D"]]})

    (is (thrown-with-msg? ExceptionInfo #"Can’t modify tuple attrs directly:.*"
                          (tx/transact conn [{:db/id 17592186050100 :a+b ["A" "B"]}])))
    (d/release conn)))

(tx/deftest test-queries
  (let [conn (tx/connect {:schema-flexibility :write})]
    (tx/transact conn [{:db/ident :a
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :b
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :a+b
                        :db/valueType :db.type/tuple
                        :db/tupleAttrs [:a :b]
                        :db/cardinality :db.cardinality/one
                        :db/unique :db.unique/value}])

    (tx/transact conn [{:db/id 17592186050001 :a "A" :b "B"}
                       {:db/id 17592186050002 :a "A" :b "b"}
                       {:db/id 17592186050003 :a "a" :b "B"}
                       {:db/id 17592186050004 :a "a" :b "b"}])

    (is (= #{[17592186050003]}
           (d/q '[:find ?e
                  :where [?e :a+b ["a" "B"]]] @conn)))

    (is (= #{[["a" "B"]]}
           (d/q '[:find ?a+b
                  :where [[:a+b ["a" "B"]] :a+b ?a+b]] @conn)))

    (is (= #{[["A" "B"]] [["A" "b"]] [["a" "B"]] [["a" "b"]]}
           (d/q '[:find ?a+b
                  :where [?e :a ?a]
                  [?e :b ?b]
                  [(tuple ?a ?b) ?a+b]] @conn)))

    (is (= #{["A" "B"] ["A" "b"] ["a" "B"] ["a" "b"]}
           (d/q '[:find ?a ?b
                  :where [?e :a+b ?a+b]
                  [(untuple ?a+b) [?a ?b]]] @conn)))
    (d/release conn)))

(tx/deftest test-lookup-refs
  (let [conn (tx/connect {:schema-flexibility :write})]
    (tx/transact conn [{:db/ident :a
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :b
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :c
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one
                        :db/unique :db.unique/identity}
                       {:db/ident :d
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one
                        :db/unique :db.unique/identity}
                       {:db/ident :a+b
                        :db/valueType :db.type/tuple
                        :db/tupleAttrs [:a :b]
                        :db/cardinality :db.cardinality/one
                        :db/unique :db.unique/identity}])

    (tx/transact conn
                 [{:db/id 17592186050100 :a "A" :b "B"}
                  {:db/id 17592186050200 :a "a" :b "b"}])

    (tx/transact conn [[:db/add [:a+b ["A" "B"]] :c "C"]
                       {:db/id [:a+b ["a" "b"]] :c "c"}])

    (is (= #{[17592186050100 :a "A"]
             [17592186050100 :b "B"]
             [17592186050100 :a+b ["A" "B"]]
             [17592186050100 :c "C"]
             [17592186050200 :a "a"]
             [17592186050200 :b "b"]
             [17592186050200 :a+b ["a" "b"]]
             [17592186050200 :c "c"]}
           (some-datoms (d/db conn) [17592186050100 17592186050200])))

    (is (thrown-with-msg? ExceptionInfo #"Cannot add .* because of unique constraint: .*"
                          (tx/transact conn [[:db/add [:a+b ["A" "B"]] :c "c"]])))

    (is (thrown-with-msg? ExceptionInfo #".*Conflicting upsert: \[\:c \"c\"] .*"
                          (tx/transact conn [{:db/id [:a+b ["A" "B"]] :c "c"}])))

    ;; change tuple + upsert
    (tx/transact conn
                 [{:db/id [:a+b ["A" "B"]]
                   :b "b"
                   :d "D"}])

    (is (= #{[17592186050100 :a "A"]
             [17592186050100 :b "b"]
             [17592186050100 :a+b ["A" "b"]]
             [17592186050100 :c "C"]
             [17592186050100 :d "D"]
             [17592186050200 :a "a"]
             [17592186050200 :b "b"]
             [17592186050200 :a+b ["a" "b"]]
             [17592186050200 :c "c"]}
           (some-datoms (d/db conn) [17592186050100 17592186050200])))

    (is (= {:db/id 17592186050200
            :a     "a"
            :b     "b"
            :a+b   ["a" "b"]
            :c     "c"}
           (d/pull (d/db conn) '[*] [:a+b ["a" "b"]])))

    (d/release conn)))

(tx/deftest test-upsert-insert
  (let [conn (tx/connect {:schema-flexibility :write})]
    (tx/transact conn [{:db/ident :a
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :b
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :c
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :a+b
                        :db/valueType :db.type/tuple
                        :db/tupleAttrs [:a :b]
                        :db/cardinality :db.cardinality/one
                        :db/unique :db.unique/identity}])

    ;; insert side of upsert:
    (tx/transact conn
                 [{:a "x" :b "y"}])

    (tx/transact conn
                 [{:a "x" :b "y"}])

    (tx/transact conn
                 [{:a "x" :b "y" :c "xyz"}])

    (is (=
         #{[:a "x"]
           [:b "y"]
           [:a+b ["x" "y"]]
           [:c "xyz"]}
         (set
          (d/q '[:find ?name ?v
                 :with ?t
                 :where
                 [?e ?a ?v ?t]
                 [?a :db/ident ?name]
                 [?e :a+b ["x" "y"]]]
               (d/history (d/db conn))))))

    (d/release conn)))

(tx/deftest test-unique
  (let [conn (tx/connect {:schema-flexibility :write})]
    (tx/transact conn [{:db/ident :a
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :b
                        :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :a+b
                        :db/valueType :db.type/tuple
                        :db/tupleAttrs [:a :b]
                        :db/cardinality :db.cardinality/one
                        :db/unique :db.unique/identity}])

    (tx/transact conn [[:db/add 17592186050100 :a "a"]])
    (tx/transact conn [[:db/add 17592186050200 :a "A"]])
    (is (thrown-with-msg? ExceptionInfo #"Cannot add .* because of unique constraint: .*"
                          (tx/transact conn [[:db/add 17592186050100 :a "A"]])))

    (tx/transact conn [[:db/add 17592186050100 :b "b"]
                       [:db/add 17592186050200 :b "b"]
                       {:db/id 17592186050300 :a "a" :b "B"}])

    (is (= #{[17592186050100 :a "a"]
             [17592186050100 :b "b"]
             [17592186050100 :a+b ["a" "b"]]
             [17592186050200 :a "A"]
             [17592186050200 :b "b"]
             [17592186050200 :a+b ["A" "b"]]
             [17592186050300 :a "a"]
             [17592186050300 :b "B"]
             [17592186050300 :a+b ["a" "B"]]}
           (some-datoms (d/db conn) [17592186050100 17592186050200 17592186050300])))

    (is (thrown-with-msg? ExceptionInfo #"Cannot add .* because of unique constraint: .*"
                          (tx/transact conn [[:db/add 17592186050100 :a "A"]])))
    (is (thrown-with-msg? ExceptionInfo #"Cannot add .* because of unique constraint: .*"
                          (tx/transact conn [[:db/add 17592186050100 :b "B"]])))
    (is (thrown-with-msg? ExceptionInfo #"Cannot add .* because of unique constraint: .*"
                          (tx/transact conn [[:db/add 17592186050100 :a "A"]
                                             [:db/add 17592186050100 :b "B"]])))

    (testing "multiple tuple updates"
      ;; changing both tuple components in a single operation
      (tx/transact conn [{:db/id 17592186050100 :a "A" :b "B"}])
      (is (= {:db/id 17592186050100 :a "A" :b "B" :a+b ["A" "B"]}
             (d/pull (d/db conn) '[*] 17592186050100)))

      ;; adding entity with two tuple components in a single operation
      (tx/transact conn [{:db/id 17592186050004 :a "a" :b "c"}])
      (is (= {:db/id 17592186050004 :a "a" :b "c" :a+b ["a" "c"]}
             (d/pull (d/db conn) '[*] 17592186050004))))
    (d/release conn)))

(deftest test-validation
  (let [db (db/empty-db {:a+b {:db/valueType :db.type/tuple
                               :db/tupleAttrs [:a :b]}})
        db1 (d/db-with db [[:db/add 17592186050100 :a "a"]])
        err-msg #"Can’t modify tuple attrs directly:.*"]
    (is (thrown-with-msg? ExceptionInfo err-msg
                          (d/db-with db [[:db/add 17592186050100 :a+b [nil nil]]])))
    (is (thrown-with-msg? ExceptionInfo err-msg
                          (d/db-with db1 [[:db/add 17592186050100 :a+b ["a" nil]]])))
    (is (thrown-with-msg? ExceptionInfo err-msg
                          (d/db-with db [[:db/add 17592186050100 :a "a"]
                                         [:db/add 17592186050100 :a+b ["a" nil]]])))
    (is (thrown-with-msg? ExceptionInfo err-msg
                          (d/db-with db1 [[:db/retract 17592186050100 :a+b ["a" nil]]])))))

(deftest test-indexes
  (let [db (-> (db/empty-db {:a+b+c {:db/tupleAttrs [:a :b :c]
                                     :db/valueType :db.type/tuple
                                     :db/index true}})
               (d/db-with
                [{:db/id 17592186050001 :a "a" :b "b" :c "c"}
                 {:db/id 17592186050002 :a "A" :b "b" :c "c"}
                 {:db/id 17592186050003 :a "a" :b "B" :c "c"}
                 {:db/id 17592186050004 :a "A" :b "B" :c "c"}
                 {:db/id 17592186050005 :a "a" :b "b" :c "C"}
                 {:db/id 17592186050006 :a "A" :b "b" :c "C"}
                 {:db/id 17592186050007 :a "a" :b "B" :c "C"}
                 {:db/id 17592186050008 :a "A" :b "B" :c "C"}]))]
    (is (= [17592186050006]
           (mapv :e (d/datoms db :avet :a+b+c ["A" "b" "C"]))))
    (is (= []
           (mapv :e (d/datoms db :avet :a+b+c ["A" "b" nil]))))
    (is (= [17592186050008 17592186050004 17592186050006 17592186050002]
           (mapv :e (d/index-range db {:attrid :a+b+c :start ["A" "B" "C"] :end ["A" "b" "c"]}))))
    (is (= [17592186050008 17592186050004]
           (mapv :e (d/index-range db {:attrid :a+b+c :start ["A" "B" nil] :end ["A" "b" nil]}))))))

(deftest first-composite-and-data-in-one-transaction
  (let [src (db/empty-db nil {:schema-flexibility :write})
        ops [{:db/ident :x :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
             {:db/ident :y :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
             {:db/ident :xy :db/valueType :db.type/tuple :db/tupleAttrs [:x :y]
              :db/unique :db.unique/identity :db/cardinality :db.cardinality/one}
             {:db/id 17592186060001 :x 1 :y 2}]
        after (d/db-with src ops)]
    (is (= [[1 2]] (mapv :v (d/datoms after :eavt 17592186060001 :xy))))
    (is (= [17592186060001] (mapv :e (d/datoms after :avet :xy [1 2]))))
    (let [changed (d/db-with src (conj ops [:db/add [:xy [1 2]] :y 3]))]
      (is (= [[1 3]] (mapv :v (d/datoms changed :eavt 17592186060001 :xy)))))))

(deftest recorded-composite-datoms-replay
  (let [empty (d/db-with (db/empty-db nil {:schema-flexibility :write :keep-history? true})
                         [{:db/ident :x :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                          {:db/ident :y :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                          {:db/ident :xy :db/valueType :db.type/tuple :db/tupleAttrs [:x :y]
                           :db/unique :db.unique/identity :db/cardinality :db.cardinality/one}])
        user (fn [db] (filterv #(<= 17592186060001 (:e %) 17592186060002) (d/datoms db :eavt)))
        eav (fn [db] (mapv (juxt :e :a :v) (user db)))
        src (d/db-with empty [{:db/id 17592186060001 :x 1 :y 2} {:db/id 17592186060002 :x 3}])
        copy (d/db-with empty (user src))
        change (d/with src [[:db/add 17592186060001 :y 5] [:db/retract 17592186060002 :x 3]])
        replayed (d/db-with copy (filterv #(<= 17592186060001 (:e %) 17592186060002) (:tx-data change)))]
    (is (= (eav src) (eav copy)))
    (is (= (eav (:db-after change)) (eav replayed)))
    (is (= [17592186060001] (mapv :e (d/datoms replayed :avet :xy [1 5]))))
    (is (thrown-with-msg? ExceptionInfo #"Can’t modify tuple attrs directly"
                          (d/db-with copy [[:db/add 17592186060001 :xy [9 9]]])))))
