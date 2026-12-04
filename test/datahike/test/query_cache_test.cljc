(ns datahike.test.query-cache-test
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer [is deftest testing]])
   [datahike.api :as d]
   [datahike.query :as dq]
   [datahike.test.utils :as utils]
   #?(:clj [datahike.migrate :as m])
   #?(:clj [datahike.datom :as dd])
   #?(:clj [datahike.versioning :as v]))
  #?(:clj (:import [java.nio.file Files]
                   [java.nio.file.attribute FileAttribute])))

(defn- with-temp-db
  "Create a temp in-memory db with schema, run f with the connection, then clean up."
  ([schema-txs f] (with-temp-db {} schema-txs f))
  ([extra-config schema-txs f]
   (let [cfg (merge {:store {:backend :memory :id (random-uuid)}
                     :schema-flexibility :write
                     :attribute-refs? false}
                    extra-config)
         _ (d/create-database cfg)
         conn (d/connect cfg)]
     (try
       (d/transact conn schema-txs)
       (f conn)
       (finally
         (d/release conn)
         (d/delete-database cfg))))))

(def ^:private label-schema
  [{:db/ident :c/id
    :db/valueType :db.type/string
    :db/unique :db.unique/identity
    :db/cardinality :db.cardinality/one}
   {:db/ident :c/labels
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/many}
   {:db/ident :c/note
    :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}])

(deftest test-pull-only-attr-retract-invalidates-cache
  (testing "Core bug: retract on attr only in pull pattern must invalidate cache"
    (with-temp-db label-schema
      (fn [conn]
        (d/transact conn [{:c/id "t1" :c/labels ["a" "b"]}])
        ;; Populate cache
        (d/q '[:find [(pull ?c [:c/id :c/labels]) ...]
               :where [?c :c/id]]
             @conn)
        ;; Retract one label
        (let [tx (d/transact conn [[:db/retract [:c/id "t1"] :c/labels "a"]])]
          (is (= ["b"]
                 (:c/labels (first (d/q '[:find [(pull ?c [:c/id :c/labels]) ...]
                                          :where [?c :c/id]]
                                        (:db-after tx)))))))))))

(deftest test-pull-only-attr-assert-invalidates-cache
  (testing "Adding a value to an attr only in pull pattern must show in results"
    (with-temp-db label-schema
      (fn [conn]
        (d/transact conn [{:c/id "t1" :c/labels ["a"]}])
        ;; Populate cache
        (d/q '[:find [(pull ?c [:c/id :c/labels]) ...]
               :where [?c :c/id]]
             @conn)
        ;; Add a label
        (let [tx (d/transact conn [{:c/id "t1" :c/labels ["b"]}])]
          (is (= #{"a" "b"}
                 (set (:c/labels (first (d/q '[:find [(pull ?c [:c/id :c/labels]) ...]
                                               :where [?c :c/id]]
                                             (:db-after tx))))))))))))

(deftest test-pull-only-attr-update-cardinality-one
  (testing "Updating a cardinality-one attr only in pull must show new value"
    (with-temp-db label-schema
      (fn [conn]
        (d/transact conn [{:c/id "t1" :c/note "old"}])
        ;; Populate cache
        (d/q '[:find [(pull ?c [:c/id :c/note]) ...]
               :where [?c :c/id]]
             @conn)
        ;; Update note
        (let [tx (d/transact conn [{:c/id "t1" :c/note "new"}])]
          (is (= "new"
                 (:c/note (first (d/q '[:find [(pull ?c [:c/id :c/note]) ...]
                                        :where [?c :c/id]]
                                      (:db-after tx)))))))))))

(deftest test-wildcard-pull-invalidates-on-any-change
  (testing "Wildcard pull [*] must invalidate when any attr changes"
    (with-temp-db label-schema
      (fn [conn]
        (d/transact conn [{:c/id "t1" :c/note "old"}])
        ;; Populate cache with wildcard pull
        (d/q '[:find [(pull ?c [*]) ...]
               :where [?c :c/id]]
             @conn)
        ;; Update note
        (let [tx (d/transact conn [{:c/id "t1" :c/note "new"}])]
          (is (= "new"
                 (:c/note (first (d/q '[:find [(pull ?c [*]) ...]
                                        :where [?c :c/id]]
                                      (:db-after tx)))))))))))

(deftest test-variable-pull-pattern-invalidates-on-any-change
  (testing "Variable pull pattern bound via :in must invalidate conservatively"
    (with-temp-db label-schema
      (fn [conn]
        (d/transact conn [{:c/id "t1" :c/note "old"}])
        ;; Populate cache with variable pattern
        (d/q '[:find [(pull ?c ?pattern) ...]
               :in $ ?pattern
               :where [?c :c/id]]
             @conn [:c/id :c/note])
        ;; Update note
        (let [tx (d/transact conn [{:c/id "t1" :c/note "new"}])]
          (is (= "new"
                 (:c/note (first (d/q '[:find [(pull ?c ?pattern) ...]
                                        :in $ ?pattern
                                        :where [?c :c/id]]
                                      (:db-after tx) [:c/id :c/note]))))))))))

(deftest test-where-attr-change-still-invalidates
  (testing "Changes to attrs in :where clauses still invalidate correctly"
    (with-temp-db label-schema
      (fn [conn]
        (d/transact conn [{:c/id "t1" :c/labels ["a" "b"]}
                          {:c/id "t2" :c/labels ["x"]}])
        ;; Query with :c/id in both :where and pull
        (is (= 2 (count (d/q '[:find [(pull ?c [:c/id :c/labels]) ...]
                               :where [?c :c/id]]
                             @conn))))
        ;; Retract an entity's :c/id — affects :where clause
        (let [tx (d/transact conn [[:db/retract [:c/id "t2"] :c/id "t2"]])]
          (is (= 1 (count (d/q '[:find [(pull ?c [:c/id :c/labels]) ...]
                                 :where [?c :c/id]]
                               (:db-after tx))))))))))

;; CLJ only: ClojureScript has no BigDecimal (`bigdec`), and the
;; scale-insensitivity collision the fix guards against cannot arise on JS
;; numbers — so there is nothing to test under CLJS.
#?(:clj
   (deftest test-bigdecimal-scale-not-collapsed-by-cache
     (testing "BigDecimals of equal value but different scale must not share a
            plan/result cache entry (Clojure = / hash are scale-insensitive:
            (= 1.50M 1.500M) => true with equal hash). Querying one scale must
            not make a later numerically-equal query return the first scale."
       (with-temp-db
         [{:db/ident :x/n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}]
         (fn [conn]
           (let [db @conn
                 ;; const-only fn binding: value flows through verbatim, so the
                 ;; result's scale is exactly the input's scale.
                 run (fn [legacy? s]
                       (binding [dq/*disable-planner* legacy?]
                         (str (ffirst (d/q '{:find [?v] :in [$ ?p ?f] :where [[(?f ?p) ?v]]}
                                           db (bigdec s) identity)))))]
             (doseq [legacy? [true false]]
               (let [tag (str "force-legacy=" legacy?)]
                 ;; seed cache with one scale, then query equal-value other scales
                 (is (= "0.001" (run legacy? "0.001")) tag)
                 (is (= "0.001000" (run legacy? "0.001000"))
                     (str tag " — second query must keep its own scale, not the cached one"))
                 (is (= "1.5" (run legacy? "1.5")) tag)
                 (is (= "1.50" (run legacy? "1.50")) tag)
                 (is (= "1.500" (run legacy? "1.500")) tag)))))))))

;; ---------------------------------------------------------------------------
;; What a cached result is keyed on. A result may only be served for a
;; database whose answer to the query is the same: the same store and branch,
;; the same datoms, and the same schema (which names resolve to which
;; attribute). Older attribute-ref snapshots can carry a retired name as an
;; alias in the schema. The alias has no datom.

(defn- with-refs-conn [f]
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :keep-history? false
             :schema-flexibility :write
             :attribute-refs? true}
        _ (d/create-database cfg)
        conn (d/connect cfg)]
    (try (f conn)
         (finally (d/release conn) (d/delete-database cfg)))))

(defn- cold-q [q & args]
  (binding [dq/*query-result-cache?* false] (apply d/q q args)))

(def ^:private fixed-tx-instant
  {:db/id "datomic.tx" :db/txInstant #?(:clj (java.util.Date. 4102444800000)
                                        :cljs (js/Date. 4102444800000))})

(deftest snapshots-with-different-aliases-do-not-share-results
  (with-refs-conn
    (fn [conn]
      (d/transact conn [{:db/ident :p/old :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}])
      (d/transact conn [{:p/old "Ann"}])
      (let [aid (:db/id (d/entity @conn :p/old))
            db @conn
            q '[:find ?v :where [_ :p/old ?v]]
            dropped (d/db-with db [[:db/add aid :db/ident :p/new] fixed-tx-instant])
            kept (utils/with-legacy-ident-alias dropped :p/old :p/new)]
        (is (= #{["Ann"]} (d/q q kept)))
        (is (= (cold-q q dropped) (d/q q dropped)))))))

(deftest a-write-through-the-new-name-invalidates-the-alias
  (with-refs-conn
    (fn [conn]
      (d/transact conn [{:db/ident :p/old :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}])
      (let [aid (:db/id (d/entity @conn :p/old))
            q '[:find ?v :where [_ :p/old ?v]]]
        (d/transact conn [[:db/add aid :db/ident :p/new]])
        (let [legacy (utils/with-legacy-ident-alias @conn :p/old :p/new)
              first-write (d/db-with legacy [{:db/id 1000 :p/new "a"}])]
          (is (= #{["a"]} (d/q q first-write)))
          (let [second-write (d/db-with first-write [[:db/add 1000 :p/new "b"]])]
            (is (= #{["b"]} (cold-q q second-write)))
            (is (= #{["b"]} (d/q q second-write)))))))))

#?(:clj
   (deftest a-restored-database-does-not-share-results-with-its-source
     (let [cfg (fn [] {:store {:backend :memory :id (random-uuid)}
                       :keep-history? true :schema-flexibility :write
                       :attribute-refs? true})
           src-cfg (doto (cfg) d/create-database)
           dst-cfg (doto (cfg) d/create-database)
           src (d/connect src-cfg)
           dst (d/connect dst-cfg)
           dir (str (Files/createTempDirectory "dh-query-cache" (make-array FileAttribute 0)) "/dump")
           q '[:find ?v :where [_ :a/x ?v]]]
       (try
         (d/transact src [{:db/ident :a/x :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}])
         (d/transact src [{:a/x "Ann"}])
         (d/transact src [[:db/add (:db/id (d/entity @src :a/x)) :db/ident :a/b]])
         (let [legacy (utils/with-legacy-ident-alias @src :a/x :a/b)]
           (m/export-db legacy dir)
           (m/import-db dst dir)
           (is (= #{["Ann"]} (d/q '[:find ?v :where [_ :a/b ?v]] @dst)))
           (is (= #{["Ann"]} (d/q q legacy)) "the historical source has an alias")
           (is (= (cold-q q @dst) (d/q q @dst))
               "the target has no alias; it must not get the source's row"))
         (finally
           (d/release src) (d/release dst)
           (d/delete-database src-cfg) (d/delete-database dst-cfg))))))

(deftest snapshots-whose-datoms-hash-alike-do-not-share-results
  (with-temp-db label-schema
    (fn [conn]
      (d/transact conn [{:c/id "t1"}])
      (let [db @conn
            q '[:find ?n :where [_ :c/note ?n]]
            ;; "Aa" and "BB" have the same hash, and the tx instant is the
            ;; same, so both snapshots have the same :hash, max-tx, max-eid.
            a (d/db-with db [{:c/id "t1" :c/note "Aa"} fixed-tx-instant])
            b (d/db-with db [{:c/id "t1" :c/note "BB"} fixed-tx-instant])]
        (is (= #{["Aa"]} (d/q q a)))
        (is (= #{["BB"]} (d/q q b)))))))

(def ^:private person-schema
  [{:db/ident :p/uid :db/valueType :db.type/string
    :db/unique :db.unique/identity :db/cardinality :db.cardinality/one}
   {:db/ident :p/name :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one}])

(deftest moving-a-lookup-ref-invalidates
  (with-temp-db person-schema
    (fn [conn]
      (d/transact conn [{:db/id -1 :p/uid "u1" :p/name "Pat"}
                        {:db/id -2 :p/name "Sam"}])
      (let [pat (d/q '[:find ?e . :where [?e :p/name "Pat"]] @conn)
            sam (d/q '[:find ?e . :where [?e :p/name "Sam"]] @conn)
            by-input '[:find ?n :in $ ?e :where [?e :p/name ?n]]
            in-where '[:find ?n :where [[:p/uid "u1"] :p/name ?n]]]
        (is (= #{["Pat"]} (d/q by-input @conn [:p/uid "u1"])))
        (is (= #{["Pat"]} (d/q in-where @conn)))
        (d/transact conn [[:db/retract pat :p/uid "u1"] [:db/add sam :p/uid "u1"]])
        (is (= #{["Sam"]} (d/q by-input @conn [:p/uid "u1"])))
        (is (= #{["Sam"]} (d/q in-where @conn)))))))

(deftest a-write-invalidates-a-tx-instant-query
  (with-temp-db label-schema
    (fn [conn]
      (let [q '[:find (count ?t) . :where [?t :db/txInstant]]
            before (d/q q @conn)]
        (d/transact conn [{:c/id "t1"}])
        (is (= (inc before) (cold-q q @conn)))
        (is (= (inc before) (d/q q @conn)))))))

(deftest a-purge-beside-another-write-invalidates
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :keep-history? true :schema-flexibility :write}
        _ (d/create-database cfg)
        conn (d/connect cfg)]
    (try
      (d/transact conn label-schema)
      (d/transact conn [{:c/id "t1" :c/note "x"}])
      (let [e (:db/id (d/entity @conn [:c/id "t1"]))
            q '[:find ?n :where [_ :c/note ?n]]]
        (is (= #{["x"]} (d/q q @conn)))
        (d/transact conn [[:db/purge e :c/note "x"] {:c/id "t2"}])
        (is (= #{} (cold-q q @conn)))
        (is (= #{} (d/q q @conn))))
      (finally (d/release conn) (d/delete-database cfg)))))

#?(:clj
   (deftest heads-whose-datoms-hash-alike-do-not-share-results
     (let [cfg {:store {:backend :memory :id (random-uuid)}
                :keep-history? false :schema-flexibility :write}
           _ (d/create-database cfg)
           conn (d/connect cfg)
           q '[:find ?n :where [_ :c/note ?n]]
           on-x (fn [] (let [c (d/connect (assoc cfg :branch :x))]
                         (try (d/q q @c) (finally (d/release c)))))]
       (try
         (d/transact conn label-schema)
         (d/transact conn [{:c/id "t1"}])
         (let [db @conn]
           (v/force-branch! (d/db-with db [{:c/id "t1" :c/note "Aa"} fixed-tx-instant]) :x #{:db})
           (is (= #{["Aa"]} (on-x)))
           (v/force-branch! (d/db-with db [{:c/id "t1" :c/note "BB"} fixed-tx-instant]) :x #{:db})
           (is (= #{["BB"]} (on-x))))
         (finally (d/release conn) (d/delete-database cfg))))))

(deftest a-transaction-function-sees-the-value-in-progress
  (with-temp-db {:keep-history? false} label-schema
    (fn [conn]
      (d/transact conn [{:c/id "t1" :c/note "Aa"}])
      (let [e (:db/id (d/entity @conn [:c/id "t1"]))
            seen (atom [])
            look (fn [db] (swap! seen conj (d/q '[:find ?n :where [_ :c/note ?n]] db)) [])]
        (d/transact conn [[:db.fn/call look]
                          [:db/add e :c/note "BB"]
                          [:db.fn/call look]])
        (is (= [#{["Aa"]} #{["BB"]}] @seen))))))

(deftest a-second-database-input-is-not-served-from-cache
  (with-temp-db label-schema
    (fn [conn]
      (d/transact conn [{:c/id "t1"} {:c/id "t2"}])
      (let [db @conn
            t1 (:db/id (d/entity db [:c/id "t1"]))
            t2 (:db/id (d/entity db [:c/id "t2"]))
            at (fn [ms] {:db/id "datomic.tx" :db/txInstant #?(:clj (java.util.Date. ms) :cljs (js/Date. ms))})
            ;; the same facts in opposite transaction order: equal as values
            a (-> db (d/db-with [[:db/add t1 :c/note "n1"] (at 4102444800000)])
                  (d/db-with [[:db/add t2 :c/note "n2"] (at 4102444900000)]))
            b (-> db (d/db-with [[:db/add t2 :c/note "n2"] (at 4102444800000)])
                  (d/db-with [[:db/add t1 :c/note "n1"] (at 4102444900000)]))
            q '[:find ?tx :in $ $x :where [$x _ :c/note "n1" ?tx]]]
        (is (not= (cold-q q db a) (cold-q q db b)))
        (is (= (cold-q q db a) (d/q q db a)))
        (is (= (cold-q q db b) (d/q q db b)))))))

(deftest reads-outside-attribute-position-invalidate
  (with-temp-db person-schema
    (fn [conn]
      (d/transact conn [{:db/id -1 :p/uid "u1" :p/name "Pat"}
                        {:db/id -2 :p/name "Sam"}])
      (let [pat (d/q '[:find ?e . :where [?e :p/name "Pat"]] @conn)
            sam (d/q '[:find ?e . :where [?e :p/name "Sam"]] @conn)
            by-list '[:find ?n :in $ ?e :where [?e :p/name ?n]]
            missing '[:find ?e :where [?e :p/name] [(missing? $ ?e :p/uid)]]
            exists '[:find ?e :in $ ?e :where [?e]]]
        ;; a lookup ref written as a list resolves on the planner only; the
        ;; base engine takes vectors (`lookup-ref?`)
        (is (= #{["Pat"]} (binding [dq/*disable-planner* false]
                            (d/q by-list @conn (list :p/uid "u1")))))
        (is (= #{[sam]} (d/q missing @conn)))
        (is (= #{} (d/q exists @conn 4242)))
        ;; writes only :p/uid, which none of the three names in a pattern
        (d/transact conn [[:db/retract pat :p/uid "u1"] [:db/add sam :p/uid "u1"]
                          {:db/id 4242 :p/uid "u2"}])
        (is (= #{["Sam"]} (binding [dq/*disable-planner* false]
                            (d/q by-list @conn (list :p/uid "u1")))))
        (is (= #{[pat]} (d/q missing @conn)))
        (is (= #{[4242]} (d/q exists @conn 4242)))))))

(deftest a-database-inside-an-input-is-not-served-from-cache
  (with-temp-db label-schema
    (fn [conn]
      (d/transact conn [{:c/id "t1"} {:c/id "t2"}])
      (let [db @conn
            t1 (:db/id (d/entity db [:c/id "t1"]))
            t2 (:db/id (d/entity db [:c/id "t2"]))
            at (fn [ms] {:db/id "datomic.tx" :db/txInstant #?(:clj (java.util.Date. ms) :cljs (js/Date. ms))})
            ;; the same facts in opposite transaction order: equal as values
            a (-> db (d/db-with [[:db/add t1 :c/note "n1"] (at 4102444800000)])
                  (d/db-with [[:db/add t2 :c/note "n2"] (at 4102444900000)]))
            b (-> db (d/db-with [[:db/add t2 :c/note "n2"] (at 4102444800000)])
                  (d/db-with [[:db/add t1 :c/note "n1"] (at 4102444900000)]))
            tx-of (fn [dbs] (:tx (first (d/datoms (first dbs) :eavt t1 :c/note))))
            q '[:find ?tx . :in $ ?dbs ?f :where [(?f ?dbs) ?tx]]]
        (is (not= (tx-of [a]) (tx-of [b])))
        (is (= (tx-of [a]) (d/q q db [a] tx-of)))
        (is (= (tx-of [b]) (d/q q db [b] tx-of)))
        (testing "in a collection's metadata"
          (let [via-meta (fn [v] (tx-of [(:db (meta v))]))]
            (is (= (tx-of [a]) (d/q q db (with-meta [1] {:db a}) via-meta)))
            (is (= (tx-of [b]) (d/q q db (with-meta [1] {:db b}) via-meta)))))
        #?(:clj
           (testing "inside a host collection"
             (is (= (tx-of [a]) (d/q q db (java.util.ArrayList. [a]) tx-of)))
             (is (= (tx-of [b]) (d/q q db (java.util.ArrayList. [b]) tx-of)))
             (let [via-entry (fn [^java.util.Map$Entry e] (tx-of [(.getKey e)]))]
               (is (= (tx-of [a]) (d/q q db (java.util.AbstractMap$SimpleImmutableEntry. a 1) via-entry)))
               (is (= (tx-of [b]) (d/q q db (java.util.AbstractMap$SimpleImmutableEntry. b 1) via-entry))))))))))

#?(:clj
   (deftest datoms-equal-but-for-their-tx-are-different-inputs
     (with-temp-db label-schema
       (fn [conn]
         (d/transact conn [{:c/id "t1"}])
         (let [from-100? (fn [d] (= 100 (:tx d)))
               q '[:find ?id :in $ ?d ?from-100? :where [_ :c/id ?id] [(?from-100? ?d)]]]
           (is (= #{["t1"]} (d/q q @conn (dd/datom 1 :c/id "t1" 100) from-100?)))
           (is (= #{} (d/q q @conn (dd/datom 1 :c/id "t1" 200) from-100?))))))))

(deftest an-aggregate-given-the-database-invalidates
  (with-temp-db label-schema
    (fn [conn]
      (d/transact conn [{:c/id "t1" :c/note "old"}])
      (let [note (fn [db ids] (:c/note (d/entity db [:c/id (first ids)])))
            q '[:find (aggregate ?note $ ?id) . :in $ ?note :where [_ :c/id ?id]]]
        (is (= "old" (d/q q @conn note)))
        (d/transact conn [{:c/id "t1" :c/note "new"}])
        (is (= "new" (d/q q @conn note)))))))

(deftest a-qualified-rule-is-not-a-logical-clause
  (with-temp-db label-schema
    (fn [conn]
      (d/transact conn [{:c/id "t1" :c/note "old"}])
      (let [rules '[[(demo/or-join ?n) [_ :c/note ?n]]]
            q '[:find ?n :in $ % :where (demo/or-join ?n)]]
        (is (= #{["old"]} (d/q q @conn rules)))
        (d/transact conn [{:c/id "t1" :c/note "new"}])
        (is (= #{["new"]} (d/q q @conn rules)))))))

(deftest a-lookup-ref-built-by-a-function-invalidates
  ;; Only the base engine resolves an entity given as a lookup ref built by a
  ;; function; the planner answers empty here either way.
  (binding [dq/*disable-planner* true]
    (with-temp-db person-schema
      (fn [conn]
        (d/transact conn [{:db/id -1 :p/uid "u1" :p/name "Pat"}
                          {:db/id -2 :p/name "Sam"}])
        (let [pat (d/q '[:find ?e . :where [?e :p/name "Pat"]] @conn)
              sam (d/q '[:find ?e . :where [?e :p/name "Sam"]] @conn)
              q '[:find ?n :in $ ?u :where [(vector :p/uid ?u) ?ref] [?ref :p/name ?n]]]
          (is (= #{["Pat"]} (d/q q @conn "u1")))
          (d/transact conn [[:db/retract pat :p/uid "u1"] [:db/add sam :p/uid "u1"]])
          (is (= #{["Sam"]} (d/q q @conn "u1"))))))))

(deftest a-database-bound-to-a-variable-invalidates
  (with-temp-db label-schema
    (fn [conn]
      (d/transact conn [{:c/id "t1" :c/note "old"}])
      (let [old? (fn [db id] (= "old" (:c/note (d/entity db [:c/id id]))))
            q '[:find ?id :in ?db [?id ...] ?old? :where [(?old? ?db ?id)]]]
        (is (= #{["t1"]} (d/q q @conn ["t1"] old?)))
        (d/transact conn [{:c/id "t1" :c/note "new"}])
        (is (= #{} (d/q q @conn ["t1"] old?)))))))

(deftest a-rule-named-like-a-clause-invalidates
  ;; The base engine resolves a supplied rule before the clause of that name.
  (binding [dq/*disable-planner* true]
    (with-temp-db label-schema
      (fn [conn]
        (d/transact conn [{:c/id "t1" :c/note "old"}])
        (let [rules '[[(or ?unused) [_ :c/note "old"]]]
              q '[:find ?n :in $ % :where [?e :c/id ?n] (or [?e :c/id ?n])]
              before (d/q q @conn rules)]
          (d/transact conn [{:c/id "t1" :c/note "new"}])
          (is (= (cold-q q @conn rules) (d/q q @conn rules)))
          (is (not= before (d/q q @conn rules))))))))

(deftest a-stored-lookup-ref-invalidates
  (binding [dq/*disable-planner* true]
    (with-temp-db (conj person-schema
                        {:db/ident :p/look :db/valueType :db.type/tuple
                         :db/tupleTypes [:db.type/keyword :db.type/string]
                         :db/cardinality :db.cardinality/one})
      (fn [conn]
        (d/transact conn [{:db/id -1 :p/uid "u1" :p/name "Pat" :p/look [:p/uid "u1"]}
                          {:db/id -2 :p/name "Sam"}])
        (let [pat (d/q '[:find ?e . :where [?e :p/name "Pat"]] @conn)
              sam (d/q '[:find ?e . :where [?e :p/name "Sam"]] @conn)
              q '[:find ?n :where [_ :p/look ?ref] [?ref :p/name ?n]]]
          (is (= #{["Pat"]} (d/q q @conn)))
          (d/transact conn [[:db/retract pat :p/uid "u1"] [:db/add sam :p/uid "u1"]])
          (is (= #{["Sam"]} (d/q q @conn))))))))

(deftest a-lookup-ref-stored-without-type-checks-invalidates
  ;; under :schema-flexibility :read a string attribute can hold a lookup ref
  (with-temp-db {:schema-flexibility :read}
    (conj person-schema {:db/ident :p/look :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one})
    (fn [conn]
      (d/transact conn [{:db/id -1 :p/uid "u1" :p/name "Pat" :p/look [:p/uid "u1"]}
                        {:db/id -2 :p/name "Sam"}])
      (let [pat (d/q '[:find ?e . :where [?e :p/name "Pat"]] @conn)
            sam (d/q '[:find ?e . :where [?e :p/name "Sam"]] @conn)
            base '[:find ?n :where [_ :p/look ?ref] [?ref :p/name ?n]]
            planner '[:find ?ref :where [_ :p/look ?ref] (not [?ref :p/name "Pat"])]
            run (fn [legacy? q] (binding [dq/*disable-planner* legacy?] (d/q q @conn)))
            cold (fn [legacy? q] (binding [dq/*disable-planner* legacy?] (cold-q q @conn)))
            base-before (run true base)
            planner-before (run false planner)]
        (d/transact conn [[:db/retract pat :p/uid "u1"] [:db/add sam :p/uid "u1"]])
        (is (= (cold true base) (run true base)))
        (is (= (cold false planner) (run false planner)))
        (is (not= base-before (run true base)))
        (is (not= planner-before (run false planner)))))))

(deftest a-stored-lookup-ref-in-transaction-position-invalidates
  (with-temp-db (conj person-schema
                      {:db/ident :p/look :db/valueType :db.type/tuple
                       :db/tupleTypes [:db.type/keyword :db.type/string]
                       :db/cardinality :db.cardinality/one})
    (fn [conn]
      ;; Pat's transaction entity holds the unique id the stored ref names
      (d/transact conn [{:db/id -1 :p/name "Pat"} [:db/add "datomic.tx" :p/uid "u1"]])
      (d/transact conn [{:p/look [:p/uid "u1"]}])
      (let [pat (d/q '[:find ?e . :where [?e :p/name "Pat"]] @conn)
            pat-tx (d/q '[:find ?tx . :where [?e :p/uid "u1" ?tx]] @conn)
            q '[:find ?tx :in $ ?pat :where [_ :p/look ?tx] (not [?pat :p/name "Pat" ?tx])]]
        (doseq [legacy? [true false]]
          (testing (str "disable-planner " legacy?)
            (binding [dq/*disable-planner* legacy?]
              (is (= #{} (d/q q @conn pat))))))
        (d/transact conn [[:db/retract (:db/id (d/entity @conn [:p/uid "u1"])) :p/uid "u1"]
                          [:db/add "datomic.tx" :p/uid "u1"]])
        (is (some? pat-tx))
        (doseq [legacy? [true false]]
          (testing (str "disable-planner " legacy?)
            (binding [dq/*disable-planner* legacy?]
              (is (= (cold-q q @conn pat) (d/q q @conn pat)))
              (is (= #{[[:p/uid "u1"]]} (d/q q @conn pat))))))))))

(deftest a-write-to-a-unique-attribute-keeps-unrelated-results
  (with-temp-db label-schema
    (fn [conn]
      (d/transact conn [{:c/id "t1" :c/note "n"}])
      (let [runs (atom 0)
            counting (fn [_] (swap! runs inc) true)
            q '[:find ?n :in $ ?pred :where [_ :c/note ?n] [(?pred ?n)]]]
        (is (= #{["n"]} (d/q q @conn counting)))
        ;; writes only :c/id, unique, which the query neither names nor
        ;; resolves a lookup ref through
        (d/transact conn [{:c/id "t2"}])
        (is (= #{["n"]} (d/q q @conn counting)))
        (is (= 1 @runs))))))

(deftest repeated-queries-hit-the-cache
  (with-temp-db label-schema
    (fn [conn]
      (d/transact conn [{:c/id "t1" :c/note "n"}])
      (let [runs (atom 0)
            counting (fn [_] (swap! runs inc) true)
            q '[:find ?id :in $ ?pred :where [?c :c/id ?id] [(?pred ?id)]]]
        (is (= #{["t1"]} (d/q q @conn counting)))
        (is (= 1 @runs))
        (testing "the same database value"
          (is (= #{["t1"]} (d/q q @conn counting)))
          (is (= 1 @runs)))
        (testing "the next database value, after a write to another attribute"
          (d/transact conn [{:c/id "t1" :c/note "m"}])
          (is (= #{["t1"]} (d/q q @conn counting)))
          (is (= 1 @runs)))
        (testing "a write to the queried attribute runs the query again"
          (d/transact conn [{:c/id "t2"}])
          (is (= #{["t1"] ["t2"]} (d/q q @conn counting)))
          (is (= 3 @runs)))))))
