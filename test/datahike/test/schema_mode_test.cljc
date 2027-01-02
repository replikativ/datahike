(ns datahike.test.schema-mode-test
  "An open database takes attributes without a declaration. What is declared is
   checked as in a closed one, whenever the declaration came."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [are is deftest testing]]
      :clj  [clojure.test :as t :refer [are is deftest testing]])
   [datahike.api :as d]
   [datahike.datom :as dd]
   [datahike.db :as db]
   [datahike.query :as q]
   #?@(:clj [[datahike.migrate :as m]
             [datahike.test.utils :as utils]
             [datahike.migrate.fs :as fs]])))

(def ^:private e1 17592186050001)
(def ^:private e2 17592186050002)
(def ^:private e3 17592186050003)

(defn- error [f] (try (f) nil (catch #?(:clj Exception :cljs :default) e (:error (ex-data e)))))

(defn- open-db
  ([schema] (open-db schema {}))
  ([schema config] (db/empty-db schema (merge {:schema-mode :open :keep-history? true} config))))

(def ^:private one-long {:db/valueType :db.type/long :db/cardinality :db.cardinality/one})
(def ^:private declare-n (assoc one-long :db/ident :n))

(deftest a-declared-type-is-checked
  (doseq [data [(open-db {:n one-long :any {:db/cardinality :db.cardinality/many}})
                (d/db-with (open-db nil) [declare-n {:db/ident :any :db/cardinality :db.cardinality/many}])]]
    (are [tx] (= :transact/schema (error #(d/db-with data tx)))
      [{:n "5"}]
      [[:db/add e1 :n "5"]]
      [[:db/add e1 :n 5] [:db/cas e1 :n 5 "6"]]
      [[:db/add e1 :undeclared 1] [:db/add e1 :n :five]]
      [{:db/ident 5}])
    (let [after (d/db-with data [{:db/id e1 :n 5 :any [1 "a" :b] :undeclared ["x" {:y 1}]}])]
      (is (= {:db/id e1 :n 5 :any #{1 "a" :b} :undeclared ["x" {:y 1}]}
             (update (d/pull after '[*] e1) :any set))))))

#?(:clj
   (deftest a-number-is-stored-as-its-type
     (let [data (d/db-with (open-db {:x {:db/valueType :db.type/double}}) [[:db/add e1 :x 5]])]
       (is (instance? Double (:v (first (d/datoms data {:index :eavt :components [e1 :x]})))))
       (is (= :transact/schema (error #(d/db-with data [[:db/add e1 :x 1/3]])))))))

(deftest datoms-given-to-init-db-are-checked
  (is (= 5 (:n (d/entity (db/init-db [(dd/datom e1 :n 5)] {:n one-long}) e1))))
  (is (= :transact/schema (error #(db/init-db [(dd/datom e1 :n "5")] {:n one-long})))))

(deftest recorded-values-of-another-type
  (doseq [[type v] [[:db.type/string 99] [:db.type/boolean "no"] [:db.type/long "1"] [:db.type/keyword 1]
                    [:db.type/bytes 7] [:db.type/uuid "x"] [:db.type/ref "x"] [:db.type/tuple 1]]]
    (is (= :transact/schema (error #(db/init-db [(dd/datom e1 :a v)] {:a (cond-> {:db/valueType type}
                                                                           (= :db.type/tuple type) (assoc :db/tupleType :db.type/long))})))
        (pr-str type v))))

(deftest a-limit-holds-for-declared-strings
  (let [data (open-db {:s {:db/valueType :db.type/string}} {:max-string-length 3})]
    (is (= :transact/max-length (error #(d/db-with data [[:db/add e1 :s "abcd"]]))))
    (is (= "abcd" (:u (d/entity (d/db-with data [[:db/add e1 :u "abcd"]]) e1))))))

(defn- everywhere [query & args]
  (let [[planned legacy] (for [off? [false true]]
                           (binding [q/*disable-planner* off? q/*query-result-cache?* false]
                             (apply d/q query args)))]
    (is (= planned legacy) (pr-str query))
    planned))

(def ^:private converted-and-declared
  "`:n` was a string before it was a number, and got its type then."
  [[[:db/add e1 :n "5"] [:db/add e2 :n 6]]
   [[:db/add e1 :n 5]]
   [declare-n]
   [[:db/add e3 :n 7]]])

(deftest a-type-declared-late
  (let [[_ mixed converted declared after] (reductions d/db-with (open-db nil) converted-and-declared)]
    (testing "needs current values of that type"
      (is (= :transact/schema (error #(d/db-with mixed [declare-n]))))
      (doseq [tx [[declare-n [:db/add e1 :n 5]] [[:db/add e1 :n 5] declare-n]]]
        (is (= {e1 5 e2 6} (into {} (map (juxt :e :v)) (d/datoms (d/db-with mixed tx) {:index :aevt :components [:n]}))))))
    (testing "holds from then on"
      (is (nil? (error #(d/db-with converted [[:db/add e1 :n "x"]]))))
      (is (= :transact/schema (error #(d/db-with declared [[:db/add e1 :n "x"]])))))
    (testing "leaves the past as it was"
      (let [past (d/as-of after (:max-tx mixed))]
        (is (= "5" (:n (d/entity past e1))))
        (is (= #{[e2]} (everywhere '[:find ?e :where [?e :n ?v] [(>= ?v 1)]] past)))
        (is (= #{[e1]} (everywhere '[:find ?e :where [?e :n "5"]] past)))
        (is (= #{[5] [6] [7]} (everywhere '[:find ?v :where [_ :n ?v] [(<= ?v 7)]] (d/history after))))
        (is (= #{[e1] [e2] [e3]} (everywhere '[:find ?e :where [?e :n ?v] [(>= ?v 1)]] after)))))))

(deftest a-ref-declared-late
  (let [declare-ref {:db/ident :r :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
        data (d/db-with (open-db nil) [[:db/add e1 :r "x"]])
        converted (d/db-with data [[:db/add e1 :r e2]])]
    (testing "needs a past of ids too, which an import translates"
      (is (= :transact/schema (error #(d/db-with converted [declare-ref])))))
    (is (= {:r {:db/id e2}} (d/pull (d/db-with (open-db nil) [[:db/add e2 :m 1] [:db/add e1 :r e2] declare-ref]) [:r] e1)))
    (testing "and ids that no new entity can get"
      (is (= :transact/schema (error #(d/db-with (open-db nil) [[:db/add e1 :r e3] declare-ref])))))))

(deftest a-referred-entity-keeps-its-id
  (let [new-id #(get (:tempids (d/with % [{:db/id "new" :m 1}])) "new")
        data (d/db-with (open-db nil) [{:db/ident :r :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                                       {:db/ident :t :db/valueType :db.type/tuple :db/cardinality :db.cardinality/one
                                        :db/tupleTypes [:db.type/ref :db.type/long]}])]
    (doseq [[op id] [[[:db/add e1 :r (+ e1 1000)] (+ e1 1000)]
                     [[:db/cas e1 :r nil (+ e1 1000)] (+ e1 1000)]
                     [[:db/add e1 :t [(+ e1 1000) 1]] (+ e1 1000)]]]
      (is (< id (new-id (d/db-with data [op]))) (pr-str op)))
    (is (< (+ e1 1000) (new-id (db/init-db [(dd/datom e1 :r (+ e1 1000))] {:r {:db/valueType :db.type/ref}}))))
    (is (= :entity-id/partition (error #(d/db-with data [[:db/add e1 :r 5000000000000]]))))))

(deftest a-tuple-declared-late
  (let [tuple {:db/ident :t :db/valueType :db.type/tuple :db/cardinality :db.cardinality/one}
        typed (assoc tuple :db/tupleTypes [:db.type/long :db.type/string])
        late (fn [v declaration] (error #(d/db-with (d/db-with (open-db nil) [[:db/add e1 :t v]]) [declaration])))]
    (is (not= :transact/schema (late [1 "a"] typed)))
    (doseq [[v declaration] [[["bad" 1] typed] [[1 2 3] typed] [[1 "a"] (assoc tuple :db/tupleAttrs [:n :m])]]]
      (is (= :transact/schema (late v declaration)) (pr-str v)))))

#?(:clj
   (deftest the-mode-belongs-to-the-store
     (let [config {:store {:backend :file :path (fs/temp-store-path! "dh-schema-mode") :id (random-uuid)}}]
       (d/create-database (assoc config :schema-mode :open))
       (try
         (doseq [also [{} {:schema-mode :open} {:schema-flexibility :read}]]
           (let [conn (d/connect (merge config also))]
             (is (= [:open :read] ((juxt :schema-mode :schema-flexibility) (:config @conn))))
             (doseq [again [{} {:schema-mode :open} {:schema-flexibility :read}]]
               (let [second-conn (d/connect (merge config again))]
                 (is (= (:config @conn) (:config @second-conn)))
                 (d/release second-conn)))
             (d/release conn)))
         (doseq [also [{:schema-mode :closed} {:schema-flexibility :write}]]
           (is (= :datahike.store/header-settings-mismatch (error #(d/connect (merge config also))))))
         (finally (d/delete-database config))))))

#?(:clj
   (deftest a-dump-keeps-the-form-from-before-the-type
     (let [conn! (fn [] (utils/setup-db {:store {:backend :memory :id (random-uuid)} :schema-mode :open :keep-history? true}))
           rows (fn [db] (mapv (juxt :e (comp pr-str :v) :tx :added) (d/datoms (d/history db) {:index :aevt :components [:n]})))
           double-n (assoc declare-n :db/valueType :db.type/double)]
       (doseq [txs [[[[:db/add e1 :n 1]] [[:db/add e1 :n 2.0]] [double-n]]
                    [[[:db/add e1 :n 1]] [double-n [:db/add e1 :n 2.0]]]
                    [[[:db/add e1 :n 1]] [double-n [:db/add e1 :n 1.0]]]]
               :let [source (conn!)]]
         (run! #(d/transact source %) txs)
         (doseq [sort? [true false], opts [{} {:batch-size 1} {:build-indexes? true}]]
           (testing (pr-str txs sort? opts)
             (let [path (str (fs/temp-dir! "dh-schema-mode-dump") "/dump")
                   target (conn!)]
               (m/export-db @source path {:history? true :sort? sort?})
               (m/import-db target path opts)
               (is (= (rows @source) (rows @target)))
               (is (:ok? (m/verify-against @target path)))
               (utils/teardown-db target))))
         (utils/teardown-db source)))))

#?(:clj
   (deftest a-dump-of-a-type-declared-late
     (let [conn! (fn [] (utils/setup-db {:store {:backend :memory :id (random-uuid)} :schema-mode :open :keep-history? true}))
           rows (fn [db] (mapv (juxt :e :v :tx :added) (d/datoms (d/history db) {:index :aevt :components [:n]})))
           source (conn!)]
       (doseq [tx converted-and-declared] (d/transact source tx))
       (doseq [history? [true false]
               opts [{} {:batch-size 1} {:build-indexes? true}]]
         (testing (pr-str history? opts)
           (let [path (str (fs/temp-dir! "dh-schema-mode-dump") "/dump")
                 target (conn!)]
             (m/export-db @source path {:history? history?})
             (is (:verified? (m/import-db target path opts)))
             (is (:ok? (m/verify-against @target path)))
             (if history?
               (is (= (rows @source) (rows @target)))
               (is (= #{5 6 7} (set (map second (rows @target))))))
             (is (= :transact/schema (error #(d/transact target [[:db/add e1 :n "x"]]))))
             (utils/teardown-db target))))
       (testing "and of one whose values do not fit"
         (let [records [[536870913 :db/txInstant #inst "2021-01-01" 536870913 true]
                        [536870914 :n "x" 536870913 true]
                        [536870914 :m 1 536870913 true]
                        [100 :db/ident :n 536870913 true]
                        [100 :db/valueType :db.type/long 536870913 true]
                        [100 :db/cardinality :db.cardinality/one 536870913 true]]]
           (doseq [opts [{} {:build-indexes? true :schema {:n one-long}}]]
             (let [target (conn!)]
               (is (thrown? Exception (m/import-source target (m/records->chunk-src records 10)
                                                       (assoc opts :source-meta {:expected-count 6}))))
               (utils/teardown-db target)))))
       (utils/teardown-db source))))
