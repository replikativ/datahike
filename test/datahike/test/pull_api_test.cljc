(ns datahike.test.pull-api-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer        [is deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.datom :as dd]
   [datahike.pull-api :as p]
   [datahike.constants :refer [tx0]]
   [datahike.test.core-test]
   [datalog.parser.pull :as dpp]))

(def test-schema
  {:aka    {:db/cardinality :db.cardinality/many}
   :child  {:db/cardinality :db.cardinality/many
            :db/valueType :db.type/ref}
   :friend {:db/cardinality :db.cardinality/many
            :db/valueType :db.type/ref}
   :enemy  {:db/cardinality :db.cardinality/many
            :db/valueType :db.type/ref}
   :father {:db/valueType :db.type/ref}
   :part   {:db/valueType :db.type/ref
            :db/isComponent true
            :db/cardinality :db.cardinality/many}
   :spec   {:db/valueType :db.type/ref
            :db/isComponent true
            :db/cardinality :db.cardinality/one}})

(def test-datoms
  (->>
   [[17592186050001 :name  "Petr"]
    [17592186050001 :aka   "Devil"]
    [17592186050001 :aka   "Tupen"]
    [17592186050002 :name  "David"]
    [17592186050003 :name  "Thomas"]
    [17592186050004 :name  "Lucy"]
    [17592186050005 :name  "Elizabeth"]
    [17592186050006 :name  "Matthew"]
    [17592186050007 :name  "Eunan"]
    [17592186050008 :name  "Kerri"]
    [9 :name  "Rebecca"]
    [17592186050001 :child 17592186050002]
    [17592186050001 :child 17592186050003]
    [17592186050002 :father 17592186050001]
    [17592186050003 :father 17592186050001]
    [17592186050006 :father 17592186050003]
    [17592186050010 :name  "Part A"]
    [17592186050011 :name  "Part A.A"]
    [17592186050010 :part 17592186050011]
    [17592186050012 :name  "Part A.A.A"]
    [17592186050011 :part 17592186050012]
    [17592186050013 :name  "Part A.A.A.A"]
    [17592186050012 :part 17592186050013]
    [17592186050014 :name  "Part A.A.A.B"]
    [17592186050012 :part 17592186050014]
    [17592186050015 :name  "Part A.B"]
    [17592186050010 :part 17592186050015]
    [17592186050016 :name  "Part A.B.A"]
    [17592186050015 :part 17592186050016]
    [17592186050017 :name  "Part A.B.A.A"]
    [17592186050016 :part 17592186050017]
    [17592186050018 :name  "Part A.B.A.B"]
    [17592186050016 :part 17592186050018]]
   (map (fn [[e a v]] (dd/datom e a v tx0)))))

(def test-db (db/init-db test-datoms test-schema))

(deftest test-pull-attr-spec
  (is (= {:name "Petr" :aka ["Devil" "Tupen"]}
         (d/pull test-db '[:name :aka] 17592186050001)))

  (is (= {:name "Matthew" :father {:db/id 17592186050003} :db/id 17592186050006}
         (d/pull test-db '[:name :father :db/id] 17592186050006)))

  (is (= [{:name "Petr"} {:name "Elizabeth"}
          {:name "Eunan"} {:name "Rebecca"}]
         (d/pull-many test-db '[:name] [17592186050001 17592186050005 17592186050007 9]))))

(deftest test-pull-reverse-attr-spec
  (is (= {:name "David" :_child [{:db/id 17592186050001}]}
         (d/pull test-db '[:name :_child] 17592186050002)))

  (is (= {:name "David" :_child [{:name "Petr"}]}
         (d/pull test-db '[:name {:_child [:name]}] 17592186050002)))

  (testing "Reverse non-component references yield collections"
    (is (= {:name "Thomas" :_father [{:db/id 17592186050006}]}
           (d/pull test-db '[:name :_father] 17592186050003)))

    (is (= {:name "Petr" :_father [{:db/id 17592186050002} {:db/id 17592186050003}]}
           (d/pull test-db '[:name :_father] 17592186050001)))

    (is (= {:name "Thomas" :_father [{:name "Matthew"}]}
           (d/pull test-db '[:name {:_father [:name]}] 17592186050003)))

    (is (= {:name "Petr" :_father [{:name "David"} {:name "Thomas"}]}
           (d/pull test-db '[:name {:_father [:name]}] 17592186050001)))))

(deftest test-pull-component-attr
  (let [parts {:name "Part A",
               :part
               [{:db/id 17592186050011
                 :name "Part A.A",
                 :part
                 [{:db/id 17592186050012
                   :name "Part A.A.A",
                   :part
                   [{:db/id 17592186050013 :name "Part A.A.A.A"}
                    {:db/id 17592186050014 :name "Part A.A.A.B"}]}]}
                {:db/id 17592186050015
                 :name "Part A.B",
                 :part
                 [{:db/id 17592186050016
                   :name "Part A.B.A",
                   :part
                   [{:db/id 17592186050017 :name "Part A.B.A.A"}
                    {:db/id 17592186050018 :name "Part A.B.A.B"}]}]}]}
        rpart (update-in parts [:part 0 :part 0 :part]
                         (partial into [{:db/id 17592186050010}]))
        recdb (db/init-db
               (concat test-datoms [(dd/datom 17592186050012 :part 17592186050010)])
               test-schema)

        mutdb (db/init-db
               (concat test-datoms [(dd/datom 17592186050012 :part 17592186050010)
                                    (dd/datom 17592186050012 :spec 17592186050010)
                                    (dd/datom 17592186050010 :spec 17592186050013)
                                    (dd/datom 17592186050013 :spec 17592186050012)])
               test-schema)]

    (testing "Component entities are expanded recursively"
      (is (= parts (d/pull test-db '[:name :part] 17592186050010))))

    (testing "Reverse component references yield a single result"
      (is (= {:name "Part A.A" :_part {:db/id 17592186050010}}
             (d/pull test-db [:name :_part] 17592186050011)))

      (is (= {:name "Part A.A" :_part {:name "Part A"}}
             (d/pull test-db [:name {:_part [:name]}] 17592186050011))))

    (testing "Like explicit recursion, expansion will not allow loops"
      (is (= rpart (d/pull recdb '[:name :part] 17592186050010))))))

(deftest test-pull-wildcard-pattern
  (is (= {:db/id 17592186050001 :name "Petr" :aka ["Devil" "Tupen"]
          :child [{:db/id 17592186050002} {:db/id 17592186050003}]}
         (d/pull test-db '[*] 17592186050001)))

  (is (= {:db/id 17592186050002 :name "David" :_child [{:db/id 17592186050001}] :father {:db/id 17592186050001}}
         (d/pull test-db '[* :_child] 17592186050002))))

(deftest test-pull-limit
  (let [db (db/init-db
            (concat
             test-datoms
             [(dd/datom 17592186050004 :friend 17592186050005)
              (dd/datom 17592186050004 :friend 17592186050006)
              (dd/datom 17592186050004 :friend 17592186050007)
              (dd/datom 17592186050004 :friend 17592186050008)]
             (for [idx (range 2000)]
               (dd/datom 17592186050008 :aka (str "aka-" idx))))
            test-schema)]

    (testing "Without an explicit limit, the default is 1000"
      (is (= 1000 (->> (d/pull db '[:aka] 17592186050008) :aka count))))

    (testing "Explicit limit can reduce the default"
      (is (= 500 (->> (d/pull db '[(limit :aka 500)] 17592186050008) :aka count)))
      (is (= 500 (->> (d/pull db '[[:aka :limit 500]] 17592186050008) :aka count))))

    (testing "Explicit limit can increase the default"
      (is (= 1500 (->> (d/pull db '[(limit :aka 1500)] 17592186050008) :aka count))))

    (testing "A nil limit produces unlimited results"
      (is (= 2000 (->> (d/pull db '[(limit :aka nil)] 17592186050008) :aka count))))

    (testing "Limits can be used as map specification keys"
      (is (= {:name "Lucy"
              :friend [{:name "Elizabeth"} {:name "Matthew"}]}
             (d/pull db '[:name {(limit :friend 2) [:name]}] 17592186050004))))))

(deftest test-pull-default
  (testing "Empty results return nil"
    (is (nil? (d/pull test-db '[:foo] 17592186050001))))

  (testing "A default can be used to replace nil results"
    (is (= {:foo "bar"}
           (d/pull test-db '[(default :foo "bar")] 17592186050001)))
    (is (= {:foo "bar"}
           (d/pull test-db '[[:foo :default "bar"]] 17592186050001)))))

(deftest test-pull-as
  (is (= {"Name" "Petr", :alias ["Devil" "Tupen"]}
         (d/pull test-db '[[:name :as "Name"] [:aka :as :alias]] 17592186050001))))

(deftest test-pull-attr-with-opts
  (is (= {"Name" "Nothing"}
         (d/pull test-db '[[:x :as "Name" :default "Nothing"]] 17592186050001))))

(deftest test-pull-map
  (testing "Single attrs yield a map"
    (is (= {:name "Matthew" :father {:name "Thomas"}}
           (d/pull test-db '[:name {:father [:name]}] 17592186050006))))

  (testing "Multi attrs yield a collection of maps"
    (is (= {:name "Petr" :child [{:name "David"}
                                 {:name "Thomas"}]}
           (d/pull test-db '[:name {:child [:name]}] 17592186050001))))

  (testing "Missing attrs are dropped"
    (is (= {:name "Petr"}
           (d/pull test-db '[:name {:father [:name]}] 17592186050001))))

  (testing "Non matching results are removed from collections"
    (is (= {:name "Petr" :child []}
           (d/pull test-db '[:name {:child [:foo]}] 17592186050001))))

  (testing "Map specs can override component expansion"
    (let [parts {:name "Part A" :part [{:name "Part A.A"} {:name "Part A.B"}]}]
      (is (= parts
             (d/pull test-db '[:name {:part [:name]}] 17592186050010)))

      (is (= parts
             (d/pull test-db '[:name {:part 1}] 17592186050010))))))

(deftest test-pull-recursion
  (let [db      (-> test-db
                    (d/db-with [[:db/add 17592186050004 :friend 17592186050005]
                                [:db/add 17592186050005 :friend 17592186050006]
                                [:db/add 17592186050006 :friend 17592186050007]
                                [:db/add 17592186050007 :friend 17592186050008]
                                [:db/add 17592186050004 :enemy 17592186050006]
                                [:db/add 17592186050005 :enemy 17592186050007]
                                [:db/add 17592186050006 :enemy 17592186050008]
                                [:db/add 17592186050007 :enemy 17592186050004]]))
        friends {:db/id 17592186050004
                 :name "Lucy"
                 :friend
                 [{:db/id 17592186050005
                   :name "Elizabeth"
                   :friend
                   [{:db/id 17592186050006
                     :name "Matthew"
                     :friend
                     [{:db/id 17592186050007
                       :name "Eunan"
                       :friend
                       [{:db/id 17592186050008
                         :name "Kerri"}]}]}]}]}
        enemies {:db/id 17592186050004 :name "Lucy"
                 :friend
                 [{:db/id 17592186050005 :name "Elizabeth"
                   :friend
                   [{:db/id 17592186050006 :name "Matthew"
                     :enemy [{:db/id 17592186050008 :name "Kerri"}]}]
                   :enemy
                   [{:db/id 17592186050007 :name "Eunan"
                     :friend
                     [{:db/id 17592186050008 :name "Kerri"}]
                     :enemy
                     [{:db/id 17592186050004 :name "Lucy"
                       :friend [{:db/id 17592186050005}]}]}]}]
                 :enemy
                 [{:db/id 17592186050006 :name "Matthew"
                   :friend
                   [{:db/id 17592186050007 :name "Eunan"
                     :friend
                     [{:db/id 17592186050008 :name "Kerri"}]
                     :enemy [{:db/id 17592186050004 :name "Lucy"
                              :friend [{:db/id 17592186050005 :name "Elizabeth"}]}]}]
                   :enemy
                   [{:db/id 17592186050008 :name "Kerri"}]}]}]

    (testing "Infinite recursion"
      (is (= friends (d/pull db '[:db/id :name {:friend ...}] 17592186050004))))

    (testing "Multiple recursion specs in one pattern"
      (is (= enemies (d/pull db '[:db/id :name {:friend 2 :enemy 2}] 17592186050004))))

    (let [db (d/db-with db [[:db/add 17592186050008 :friend 17592186050004]])]
      (testing "Cycles are handled by returning only the :db/id of entities which have been seen before"
        (is (= (update-in friends (take 8 (cycle [:friend 0]))
                          assoc :friend [{:db/id 17592186050004 :name "Lucy" :friend [{:db/id 17592186050005}]}])
               (d/pull db '[:db/id :name {:friend ...}] 17592186050004)))))))

(deftest test-dual-recursion
  (let [empty (db/empty-db {:part {:db/valueType :db.type/ref}
                            :spec {:db/valueType :db.type/ref}})
        db (d/db-with empty [[:db/add 17592186050001 :part 17592186050002]
                             [:db/add 17592186050002 :part 17592186050003]
                             [:db/add 17592186050003 :part 17592186050001]
                             [:db/add 17592186050001 :spec 17592186050002]
                             [:db/add 17592186050002 :spec 17592186050001]])]
    (is (= (d/pull db '[:db/id {:part ...} {:spec ...}] 17592186050001)
           {:db/id 17592186050001,
            :spec {:db/id 17592186050002
                   :spec {:db/id 17592186050001,
                          :spec {:db/id 17592186050002}, :part {:db/id 17592186050002}}
                   :part {:db/id 17592186050003,
                          :part {:db/id 17592186050001,
                                 :spec {:db/id 17592186050002},
                                 :part {:db/id 17592186050002}}}}
            :part {:db/id 17592186050002
                   :spec {:db/id 17592186050001, :spec {:db/id 17592186050002}, :part {:db/id 17592186050002}}
                   :part {:db/id 17592186050003,
                          :part {:db/id 17592186050001,
                                 :spec {:db/id 17592186050002},
                                 :part {:db/id 17592186050002}}}}}))))

(deftest test-deep-recursion
  (let [start 100
        depth 1500
        txd   (mapcat
               (fn [idx]
                 [(dd/datom idx :name (str "Person-" idx))
                  (dd/datom (dec idx) :friend idx)])
               (range (inc start) depth))
        db    (db/init-db (concat
                           test-datoms
                           [(dd/datom start :name (str "Person-" start))]
                           txd)
                          test-schema)
        pulled (d/pull db '[:name {:friend ...}] start)
        path   (->> [:friend 0]
                    (repeat (dec (- depth start)))
                    (into [] cat))]
    (is (= (str "Person-" (dec depth))
           (:name (get-in pulled path))))))

;; Helper functions

(def empty-frame
  "Needs at least eids, specs, pattern to be assigned"
  {:multi? false
   :state :pattern
   :specs '()
   :recursion {:depth {}, :seen #{}}
   :wildcard? false})

(deftest test-pull-spec
  (let [spec (dpp/->PullSpec false {:name {:attr :name}})]
    (is (= (p/pull-spec test-db spec [17592186050001] false)
           {:name "Petr"}))
    (is (= (p/pull-spec test-db spec [17592186050001] true)
           [{:name "Petr"}]))))

(deftest test-pull-pattern
  (let [frame (merge empty-frame
                     {:eids [17592186050001]
                      :specs '([:name {:attr :name}])
                      :pattern (dpp/->PullSpec false {})
                      :results (transient [])
                      :kvps (transient {})})]
    (is (= (p/pull-pattern test-db [frame])
           {:name "Petr"}))))

(dpp/->PullSpec false {:name {:attr :name}})

(deftest test-pull-pattern-frame
  (let [frame (merge empty-frame
                     {:eids [17592186050001]
                      :specs '([:name {:attr :name}])
                      :pattern (dpp/->PullSpec false {})
                      :kvps (transient {})})
        ppf (p/pull-pattern-frame test-db [frame])]
    (is (= (count ppf) 1))
    (is (= (persistent! (:kvps (first ppf)))
           {:name "Petr"}))))

(deftest test-pull-attr
  (let [frame (merge empty-frame
                     {:eids [17592186050001]
                      :pattern (dpp/->PullSpec false {})
                      :kvps (transient {})})
        res (p/pull-attr test-db [:name {:attr :name}] 17592186050001 [frame])]
    (is (= (persistent! (:kvps (first res)))
           {:name "Petr"}))))

(deftest test-pull-attr-datoms
  (let [datom (dd/datom 17592186050001 :name "Petr" 536870912 true)
        opts {:attr :name}
        frame (merge empty-frame
                     {:eids [17592186050001]
                      :pattern (dpp/->PullSpec false {})
                      :kvps (transient {})})
        res (p/pull-attr-datoms test-db :name {:attr :name} 17592186050001 true [datom] opts [frame])]
    (is (= (persistent! (:kvps (first res)))
           {:name "Petr"}))))

(deftest test-pull-wildcard
  (let [frame (merge empty-frame
                     {:eids [17592186050001]
                      :eid 17592186050001
                      :wildcard? false
                      :pattern (dpp/->PullSpec false {})
                      :results (transient [])
                      :kvps (transient {})})
        res (p/pull-wildcard test-db frame nil)]
    (is (= (persistent! (:kvps (first res)))
           {:db/id 17592186050001, :aka ["Devil" "Tupen"]}))))

(deftest test-pull-wildcard-expand
  (let [pattern (dpp/->PullSpec false {})
        frame {:multi? false,
               :eids [17592186050001]
               :state :pattern
               :recursion {:depth {}, :seen #{}},
               :specs '(),
               :wildcard? false,
               :results (transient [])
               :kvps (transient {})
               :pattern pattern}
        res (p/pull-wildcard-expand test-db frame nil 17592186050001 pattern)]
    (is (= (persistent! (:kvps (first res)))
           {:db/id 17592186050001, :aka ["Devil" "Tupen"]}))))

(deftest test-pull-expand-frame
  (let [parent {:state :pattern
                :specs '()
                :results (transient [])
                :kvps (transient {})
                :eids [17592186050001]
                :pattern (dpp/->PullSpec false {})}
        frame {:state :expand
               :kvps (transient {})
               :eid 1
               :pattern (dpp/->PullSpec false {})
               :datoms (list [:aka [(dd/datom 1 :aka "Devil" 536870912 true)
                                    (dd/datom 17592186050001 :aka "Tupen" 536870912 true)]]
                             [:child [(dd/datom 1 :child 2 536870912 true)
                                      (dd/datom 17592186050001 :child 17592186050003 536870912 true)]]
                             [:name [(dd/datom 1 :name "Petr" 536870912 true)]])
               :recursion {:depth {}, :seen #{}}}

        frames (seq [frame parent])
        res (p/pull-expand-frame test-db frames)]
    (is (= (persistent! (:kvps (first res)))
           {:aka ["Devil" "Tupen"]}))
    (is (= (:datoms (first res))
           (list [:child [(dd/datom 1 :child 2 536870912 true)
                          (dd/datom 17592186050001 :child 17592186050003 536870912 true)]]
                 [:name [(dd/datom 1 :name "Petr" 536870912 true)]])))))

(deftest test-pull-recursion-frame
  (let [db (d/db-with test-db [[:db/add 17592186050004 :friend 17592186050005]
                               [:db/add 17592186050005 :friend 17592186050006]])
        parent {:state :pattern
                :multi? false
                :eids [17592186050005]
                :recursion {:depth {:friend 1} :seen #{17592186050005}}
                :specs '()
                :wildcard? false
                :kvps (transient {:db/id 17592186050005, :name "Elizabeth"})
                :pattern (dpp/->PullSpec false {}),
                :attr :datahike.pull-api/recursion
                :results (transient [])}
        frame {:state :recursion
               :pattern (dpp/->PullSpec false {:db/id {:attr :db/id}
                                               :name {:attr :name}
                                               :friend {:attr :friend, :recursion nil}})
               :attr :friend
               :multi? true
               :eids [17592186050006]
               :recursion {:depth {:friend 1}, :seen #{17592186050005}}
               :results (transient [])}
        frames (seq [frame parent])
        res (p/pull-recursion-frame db frames)]
    (is (= (:recursion (first res))
           {:depth {:friend 2} :seen #{17592186050005 17592186050006}}))
    (is (= (:multi? (first res)) false))
    (is (= (:specs (first res))
           '([:db/id {:attr :db/id}]
             [:name {:attr :name}]
             [:friend {:attr :friend :recursion nil}])))))
