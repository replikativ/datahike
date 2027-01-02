(ns datahike.test.index-test
  (:require
   #?(:cljs [cljs.test    :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer        [is deftest testing]])
   [clojure.core.async :as a :refer [<! go]]
   [datahike.api :as d]
   [datahike.constants :refer [e0 tx0 emax txmax user0]]
   [datahike.test.async #?(:clj :refer :cljs :refer-macros) [deftest-async]]
   [datahike.datom :as dd]
   [datahike.db :as db]
   [datahike.test.utils :as utils]
   [datahike.index :as di]
   [datahike.index.persistent-set :as pset]
   [org.replikativ.persistent-sorted-set :as psset]))

(defn- eavs
  "`[e a v]` of the datoms about user entities, with the attributes' names."
  [db datoms]
  (into [] (comp (filter #(< user0 (:e %))) (map #(utils/eav db %))) datoms))

(deftest initial-hash-includes-the-datoms-installed-by-the-constructor
  (doseq [history? [false true]]
    (let [cfg {:keep-history? history? :schema-flexibility :write}
          empty (db/empty-db nil cfg)
          attr (d/entid empty :db/ident)
          user-datom (dd/datom 17592186051000 attr :example/first (inc (:max-tx empty)))
          initialized (db/init-db [user-datom] nil cfg)
          after (d/db-with empty [[:db/add 17592186051000 :db/ident :example/first]])]
      (doseq [database [empty initialized after]]
        (is (= (transduce (map hash) + 0 (d/datoms database :eavt)) (:hash database))
            (str "history " history?))))))

(deftest installing-a-predeclared-name-preserves-its-schema
  (let [decl {:db/valueType :db.type/string :db/cardinality :db.cardinality/one :db/index true}
        before (db/empty-db {:test/name decl} {:schema-flexibility :write})
        database (d/db-with before [{:db/ident :test/name}
                                    [:db/add 17592186051000 :test/name "first"]])]
    (is (= (assoc decl :db/ident :test/name) (get-in database [:schema :test/name])))
    (is (= [17592186051000] (mapv :e (d/datoms database :avet :test/name "first"))))))

(deftest a-reused-ident-has-its-own-physical-index
  (let [cfg {:schema-flexibility :write}
        before (d/db-with (db/empty-db nil cfg)
                          [{:db/id 17592186050600 :db/ident :test/name :db/unique :db.unique/identity
                            :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                           {:db/id 17592186051000 :test/name "first"}])
        rename [:db/add 17592186050600 :db/ident :test/renamed]
        renamed (d/db-with before [rename])
        legacy (utils/with-legacy-ident-alias renamed :test/name :test/renamed)
        reuse [{:db/id 17592186050601 :db/ident :test/name :db/valueType :db.type/long
                :db/index true :db/cardinality :db.cardinality/one}
               {:db/id 17592186051001 :test/name 42}]]
    (is (not (contains? (:schema renamed) :test/name)))
    (is (not (contains? (:ident-ref-map renamed) :test/name)))
    (doseq [database [(d/db-with before (into [rename] reuse)) (d/db-with legacy reuse)]]
      (is (= 17592186051000 (:db/id (d/entity database [:test/renamed "first"]))))
      (is (= [17592186051001] (mapv :e (d/datoms database :avet :test/name 42))))
      (is (= 17592186050601 (get-in database [:ident-ref-map :test/name])))
      (is (nil? (get-in database [:schema :test/name :db/unique]))))
    (testing "the original owner may also take a legacy alias back"
      (doseq [move [[:db/add 17592186050600 :db/ident :test/name] {:db/id 17592186050600 :db/ident :test/name}]]
        (let [database (d/db-with legacy [move])]
          (is (= 17592186051000 (:db/id (d/entity database [:test/name "first"]))))
          (is (not (contains? (:ident-ref-map database) :test/renamed))))))))

(deftest test-datoms
  (let [db (-> (db/empty-db {:age {:db/index true}})
               (d/db-with [[:db/add 17592186050001 :name "Petr"]
                           [:db/add 17592186050001 :age 44]
                           [:db/add 17592186050002 :name "Ivan"]
                           [:db/add 17592186050002 :age 25]
                           [:db/add 17592186050003 :name "Sergey"]
                           [:db/add 17592186050003 :age 11]]))]
    (testing "Main indexes, sort order"
      (is (= [[17592186050001 :age 44]
              [17592186050002 :age 25]
              [17592186050003 :age 11]
              [17592186050001 :name "Petr"]
              [17592186050002 :name "Ivan"]
              [17592186050003 :name "Sergey"]]
             (eavs db (d/datoms db :aevt))))

      (is (= [[17592186050001 :age 44]
              [17592186050001 :name "Petr"]
              [17592186050002 :age 25]
              [17592186050002 :name "Ivan"]
              [17592186050003 :age 11]
              [17592186050003 :name "Sergey"]]
             (eavs db (d/datoms db :eavt))))

      (is (= [[17592186050003 :age 11]
              [17592186050002 :age 25]
              [17592186050001 :age 44]]
             (eavs db (d/datoms db :avet))))) ;; name non-indexed, excluded from avet

    (testing "Components filtration"
      (is (= [[17592186050001 :age 44]
              [17592186050001 :name "Petr"]]
             (eavs db (d/datoms db :eavt 17592186050001))))

      (is (= [[17592186050001 :age 44]]
             (eavs db (d/datoms db :eavt 17592186050001 :age))))

      (is (= [[17592186050003 :age 11]
              [17592186050002 :age 25]
              [17592186050001 :age 44]]
             (eavs db (d/datoms db :avet :age)))))))

(deftest test-seek-datoms
  (let [db (-> (db/empty-db {:age  {:db/index true}
                             :name {:db/index true}})
               (d/db-with [[:db/add 17592186050001 :name "Petr"]
                           [:db/add 17592186050001 :age 44]
                           [:db/add 17592186050002 :name "Ivan"]
                           [:db/add 17592186050002 :age 25]
                           [:db/add 17592186050003 :name "Sergey"]
                           [:db/add 17592186050003 :age 11]]))]

    (testing "Non-termination"
      (is (= (eavs db (d/seek-datoms db :avet :age 10))
             [[17592186050003 :age 11]
              [17592186050002 :age 25]
              [17592186050001 :age 44]
              [17592186050002 :name "Ivan"]
              [17592186050001 :name "Petr"]
              [17592186050003 :name "Sergey"]])))

    (testing "Closest value lookup"
      (is (= (eavs db (d/seek-datoms db :avet :name "P"))
             [[17592186050001 :name "Petr"]
              [17592186050003 :name "Sergey"]])))

    (testing "Exact value lookup"
      (is (= (eavs db (d/seek-datoms db :avet :name "Petr"))
             [[17592186050001 :name "Petr"]
              [17592186050003 :name "Sergey"]])))))

;; Connection-based + deftest-async so it runs cross-platform (CLJS
;; connects async) and exercises the store-backed index. Assertions are
;; [a v] pairs — eid-independent.
(defn- rseek-cfg []
  {:store {:backend :memory
           :id #?(:clj (java.util.UUID/randomUUID)
                  :cljs (random-uuid))}
   :keep-history? false
   :schema-flexibility :write
   :initial-tx [{:db/ident :name
                 :db/valueType :db.type/string
                 :db/cardinality :db.cardinality/one
                 :db/index true}
                {:db/ident :age
                 :db/valueType :db.type/long
                 :db/cardinality :db.cardinality/one
                 :db/index true}]})

(deftest-async test-rseek-datoms
  (let [cfg (rseek-cfg)
        conn #?(:clj (do (d/create-database cfg) (d/connect cfg))
                :cljs (do (<! (d/create-database cfg))
                          (<! (d/connect cfg {:sync? false}))))
        _ #?(:clj (d/transact conn [{:name "Petr" :age 44}
                                    {:name "Ivan" :age 25}
                                    {:name "Sergey" :age 11}])
             :cljs (<! (d/transact! conn [{:name "Petr" :age 44}
                                          {:name "Ivan" :age 25}
                                          {:name "Sergey" :age 11}])))
        db @conn
        avs (fn [datoms] (map (comp vec rest) (eavs db datoms)))]

    (testing "descends from the seek point to the index beginning"
      (is (= (avs (d/rseek-datoms db :avet :name "Petr"))
             [[:name "Petr"]
              [:name "Ivan"]])))

    (testing "closest value lookup (no exact match)"
      (is (= (avs (d/rseek-datoms db :avet :age 26))
             [[:age 25]
              [:age 11]
              [:name "Sergey"]
              [:name "Petr"]
              [:name "Ivan"]])))

    (testing "exact value lookup is inclusive"
      (is (= (avs (d/rseek-datoms db :avet :age 25))
             [[:age 25]
              [:age 11]
              [:name "Sergey"]
              [:name "Petr"]
              [:name "Ivan"]])))

    (testing "windowed take touches only the tail"
      (is (= (avs (take 2 (d/rseek-datoms db :avet :age)))
             [[:age 44]
              [:age 25]])))

    (d/release conn)
    #?(:clj (d/delete-database cfg)
       :cljs (<! (d/delete-database cfg)))))

(defn- temporal-rseek-cfg []
  {:store {:backend :memory
           :id #?(:clj (java.util.UUID/randomUUID) :cljs (random-uuid))}
   :keep-history? true
   :schema-flexibility :write
   :initial-tx [{:db/ident :name :db/valueType :db.type/string
                 :db/cardinality :db.cardinality/one}
                {:db/ident :age :db/valueType :db.type/long
                 :db/cardinality :db.cardinality/one}]})

(deftest-async test-temporal-rseek-datoms
  ;; History dbs merge the current + temporal indexes. The reverse seek
  ;; must be the exact reverse of the forward seek over the same full
  ;; range — this pins the lazy two-index reverse merge against the
  ;; forward path — and `take` must stay lazy.
  (let [cfg (temporal-rseek-cfg)
        conn #?(:clj (do (d/create-database cfg) (d/connect cfg))
                :cljs (do (<! (d/create-database cfg))
                          (<! (d/connect cfg {:sync? false}))))
        tx! (fn [data] #?(:clj (go (d/transact conn data))
                          :cljs (go (<! (d/transact! conn data)))))]
    (<! (tx! [{:db/id 17592186050001 :name "Petr" :age 44} {:db/id 17592186050002 :name "Ivan" :age 25}]))
    (<! (tx! [{:db/id 17592186050001 :age 45}]))     ; 44 → history
    (<! (tx! [{:db/id 17592186050002 :age 26}]))     ; 25 → history
    (<! (tx! [{:db/id 17592186050001 :age 46}]))     ; 45 → history
    (let [hist (d/history @conn)
          entries #(into [] (map (juxt :e :a :v :added)) %)]
      (doseq [idx [:eavt :aevt :avet]]
        (testing (str "rseek = reverse of seek over the full history index — " idx)
          (is (= (entries (d/rseek-datoms hist idx))
                 (reverse (entries (d/seek-datoms hist idx)))))))
      (testing "history includes retracted datoms (:added false)"
        (is (some (comp false? last) (entries (d/rseek-datoms hist :eavt)))))
      (testing "lazy take returns a prefix"
        (is (= (entries (take 4 (d/rseek-datoms hist :eavt)))
               (take 4 (entries (d/rseek-datoms hist :eavt)))))))
    (d/release conn)
    #?(:clj (d/delete-database cfg)
       :cljs (<! (d/delete-database cfg)))))

(deftest test-index-range
  (let [db    (d/db-with
               (db/empty-db {:age  {:db/index true}
                             :name {:db/index true}})
               [{:db/id 17592186050001 :name "Ivan"   :age 15}
                {:db/id 17592186050002 :name "Oleg"   :age 20}
                {:db/id 17592186050003 :name "Sergey" :age 7}
                {:db/id 17592186050004 :name "Pavel"  :age 45}
                {:db/id 17592186050005 :name "Petr"   :age 20}])]
    (is (= (eavs db (d/index-range db {:attrid :name :start "Pe" :end "S"}))
           [[17592186050005 :name "Petr"]]))
    (is (= (eavs db (d/index-range db {:attrid :name :start "O" :end "Sergey"}))
           [[17592186050002 :name "Oleg"]
            [17592186050004 :name "Pavel"]
            [17592186050005 :name "Petr"]
            [17592186050003 :name "Sergey"]]))

    (is (= (eavs db (d/index-range db {:attrid :name :start nil :end "P"}))
           [[17592186050001 :name "Ivan"]
            [17592186050002 :name "Oleg"]]))
    (is (= (eavs db (d/index-range db {:attrid :name :start "R" :end nil}))
           [[17592186050003 :name "Sergey"]]))
    (is (= (eavs db (d/index-range db {:attrid :name :start nil :end nil}))
           [[17592186050001 :name "Ivan"]
            [17592186050002 :name "Oleg"]
            [17592186050004 :name "Pavel"]
            [17592186050005 :name "Petr"]
            [17592186050003 :name "Sergey"]]))

    (is (= (eavs db (d/index-range db {:attrid :age :start 15 :end 20}))
           [[17592186050001 :age 15]
            [17592186050002 :age 20]
            [17592186050005 :age 20]]))
    (is (= (eavs db (d/index-range db {:attrid :age :start 7 :end 45}))
           [[17592186050003 :age 7]
            [17592186050001 :age 15]
            [17592186050002 :age 20]
            [17592186050005 :age 20]
            [17592186050004 :age 45]]))
    (is (= (eavs db (d/index-range db {:attrid :age :start 0 :end 100}))
           [[17592186050003 :age 7]
            [17592186050001 :age 15]
            [17592186050002 :age 20]
            [17592186050005 :age 20]
            [17592186050004 :age 45]]))))

(deftest test-slice []
  (testing "Test index -slice"
    (let [db (d/db-with
              (db/empty-db {:age  {:db/index true}
                            :name {:db/index true}})
              [{:db/id 17592186050001 :name "Ivan"   :age 15}
               {:db/id 17592186050002 :name "Oleg"   :age 20}
               {:db/id 17592186050003 :name "Sergey" :age 7}
               {:db/id 17592186050004 :name "Pavel"  :age 45}
               {:db/id 17592186050005 :name "Petr"   :age 20}])
          eavt (:eavt db)
          aevt (:aevt db)
          avet (:avet db)
          age  (d/entid db :age)
          name (d/entid db :name)]

      (is (= (di/-slice eavt (dd/datom e0 nil nil tx0) (dd/datom emax nil nil txmax) :eavt)
             (d/datoms db :eavt)))
      (is (= (eavs db (di/-slice eavt (dd/datom e0 nil nil tx0) (dd/datom 17592186050002 nil nil txmax) :eavt))
             [[17592186050001 :age 15]
              [17592186050001 :name "Ivan"]
              [17592186050002 :age 20]
              [17592186050002 :name "Oleg"]]))
      (is (= (eavs db (di/-slice eavt (dd/datom e0 nil nil tx0) (dd/datom 17592186050003 age 7 txmax) :eavt))
             [[17592186050001 :age 15]
              [17592186050001 :name "Ivan"]
              [17592186050002 :age 20]
              [17592186050002 :name "Oleg"]
              [17592186050003 :age 7]]))
      (is (= (eavs db (di/-slice eavt (dd/datom e0 age nil tx0) (dd/datom 17592186050003 name "Timofey" txmax) :eavt))
             [[17592186050001 :age 15]
              [17592186050001 :name "Ivan"]
              [17592186050002 :age 20]
              [17592186050002 :name "Oleg"]
              [17592186050003 :age 7]
              [17592186050003 :name "Sergey"]]))
      (is (= (eavs db (di/-slice eavt (dd/datom e0 age nil tx0) (dd/datom 17592186050003 name "Timofey" tx0) :eavt))
             [[17592186050001 :age 15]
              [17592186050001 :name "Ivan"]
              [17592186050002 :age 20]
              [17592186050002 :name "Oleg"]
              [17592186050003 :age 7]
              [17592186050003 :name "Sergey"]]))
      (is (= (eavs db (di/-slice eavt (dd/datom e0 age nil tx0) (dd/datom 17592186050005 age nil txmax) :eavt))
             [[17592186050001 :age 15]
              [17592186050001 :name "Ivan"]
              [17592186050002 :age 20]
              [17592186050002 :name "Oleg"]
              [17592186050003 :age 7]
              [17592186050003 :name "Sergey"]
              [17592186050004 :age 45]
              [17592186050004 :name "Pavel"]
              [17592186050005 :age 20]]))

      (is (= (eavs db (di/-slice aevt (dd/datom e0 nil nil tx0) (dd/datom 17592186050003 name "Pavel" txmax) :aevt))
             [[17592186050001 :age 15]
              [17592186050002 :age 20]
              [17592186050003 :age 7]
              [17592186050004 :age 45]
              [17592186050005 :age 20]
              [17592186050001 :name "Ivan"]
              [17592186050002 :name "Oleg"]]))
      (is (= (eavs db (di/-slice aevt (dd/datom e0 nil nil tx0) (dd/datom 17592186050005 age 18 txmax) :aevt))
             [[17592186050001 :age 15]
              [17592186050002 :age 20]
              [17592186050003 :age 7]
              [17592186050004 :age 45]]))
      (is (= (eavs db (di/-slice aevt (dd/datom e0 nil nil tx0) (dd/datom 17592186050003 name nil txmax) :aevt))
             [[17592186050001 :age 15]
              [17592186050002 :age 20]
              [17592186050003 :age 7]
              [17592186050004 :age 45]
              [17592186050005 :age 20]
              [17592186050001 :name "Ivan"]
              [17592186050002 :name "Oleg"]
              [17592186050003 :name "Sergey"]]))

      (is (= (eavs db (di/-slice avet (dd/datom e0 nil nil tx0) (dd/datom 17592186050003 age 50 txmax) :avet))
             [[17592186050003 :age 7]
              [17592186050001 :age 15]
              [17592186050002 :age 20]
              [17592186050005 :age 20]
              [17592186050004 :age 45]])))))

(deftest test-upsert-replace-comparators
  (testing "Replace comparators return 0 for old/new datom pairs"
    (let [old-datom (dd/datom 17592186050001 :name "Ivan" 100 true)
          new-datom (dd/datom 17592186050001 :name "Petr" 101 true)]

      (testing "EAVT replace comparator"
        (let [cmp (dd/index-type->cmp-replace :eavt)]
          (is (= 0 (cmp old-datom new-datom))
              "EAVT replace should compare only (e,a), ignoring v and tx")))

      (testing "AEVT replace comparator"
        (let [cmp (dd/index-type->cmp-replace :aevt)]
          (is (= 0 (cmp old-datom new-datom))
              "AEVT replace should compare only (a,e), ignoring v and tx")))

      (testing "AVET replace comparator"
        (let [cmp (dd/index-type->cmp-replace :avet)]
          (is (= 0 (cmp old-datom new-datom))
              "AVET replace should compare only (a,e), ignoring v and tx - not (a,v)!")))))

  (testing "Upsert operations work correctly when values change"
    (let [old-datom (dd/datom 17592186050001 :age 25 100 true)
          new-datom (dd/datom 17592186050001 :age 26 101 true)]

      (testing "EAVT index upsert"
        (let [index (psset/sorted-set* {:cmp (dd/index-type->cmp-quick :eavt)})
              index-with-old (pset/insert index old-datom :eavt)
              updated (pset/upsert index-with-old new-datom :eavt old-datom)
              datoms (seq updated)]
          (is (= 1 (count datoms))
              "Should have exactly 1 datom after upsert")
          (is (= new-datom (first datoms))
              "Should contain the new datom, not the old one")))

      (testing "AEVT index upsert"
        (let [index (psset/sorted-set* {:cmp (dd/index-type->cmp-quick :aevt)})
              index-with-old (pset/insert index old-datom :aevt)
              updated (pset/upsert index-with-old new-datom :aevt old-datom)
              datoms (seq updated)]
          (is (= 1 (count datoms))
              "Should have exactly 1 datom after upsert")
          (is (= new-datom (first datoms))
              "Should contain the new datom, not the old one")))

      (testing "AVET index upsert"
        (let [index (psset/sorted-set* {:cmp (dd/index-type->cmp-quick :avet)})
              index-with-old (pset/insert index old-datom :avet)
              updated (pset/upsert index-with-old new-datom :avet old-datom)
              datoms (seq updated)]
          (is (= 1 (count datoms))
              "Should have exactly 1 datom after upsert")
          (is (= new-datom (first datoms))
              "Should contain the new datom, not the old one")))))

  (testing "Upsert with different entity IDs does not use replace"
    (let [datom1 (dd/datom 17592186050001 :age 25 100 true)
          datom2 (dd/datom 17592186050002 :age 26 101 true)]

      (testing "AVET index - different entities, same attribute"
        (let [index (psset/sorted-set* {:cmp (dd/index-type->cmp-quick :avet)})
              index-with-d1 (pset/insert index datom1 :avet)
              updated (pset/upsert index-with-d1 datom2 :avet nil)  ; nil old-datom means insert
              datoms (seq updated)]
          (is (= 2 (count datoms))
              "Should have 2 datoms when upserting different entities")
          (is (some #(= datom1 %) datoms)
              "Should still contain the first datom")
          (is (some #(= datom2 %) datoms)
              "Should also contain the second datom"))))))

(deftest test-avet-upsert-replace-ordering-inconsistency
  (testing "AVET upsert must handle case where (a,v,e) and (a,e) orderings differ"
    (let [index (psset/sorted-set* {:cmp (dd/index-type->cmp-quick :avet)})
          datom-e2-v50 (dd/datom 17592186050002 42 50 100 true)
          datom-e3-v75 (dd/datom 17592186050003 42 75 100 true)
          datom-e1-v100 (dd/datom 17592186050001 42 100 100 true)
          index-with-three (-> index
                               (pset/insert datom-e2-v50 :avet)
                               (pset/insert datom-e3-v75 :avet)
                               (pset/insert datom-e1-v100 :avet))]
      (is (= 3 (count (seq index-with-three)))
          "Should have 3 datoms")
      (is (some #(= datom-e1-v100 %) (seq index-with-three))
          "Datom [e=1, a=42, v=100] should exist")
      (is (some #(= datom-e2-v50 %) (seq index-with-three))
          "Datom [e=2, a=42, v=50] should exist")
      (is (some #(= datom-e3-v75 %) (seq index-with-three))
          "Datom [e=3, a=42, v=75] should exist")
      (let [new-datom-e1-v25 (dd/datom 17592186050001 42 25 101 true)
            updated (pset/upsert index-with-three new-datom-e1-v25 :avet datom-e1-v100)]
        (is (= 3 (count (seq updated)))
            "Should still have 3 datoms after upsert")
        (is (some #(= datom-e2-v50 %) (seq updated))
            "Datom [e=2, a=42, v=50] should STILL exist after replacing [e=1, a=42, v=100]")
        (is (some #(= datom-e3-v75 %) (seq updated))
            "Datom [e=3, a=42, v=75] should STILL exist after replacing [e=1, a=42, v=100]")
        (is (some #(= new-datom-e1-v25 %) (seq updated))
            "Datom [e=1, a=42, v=25] should exist after replacement")
        (is (not (some #(= datom-e1-v100 %) (seq updated)))
            "Old datom [e=1, a=42, v=100] should NOT exist after replacement")))))
