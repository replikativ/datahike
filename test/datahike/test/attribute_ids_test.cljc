(ns datahike.test.attribute-ids-test
  "A datom holds the id of its attribute, in every database. Names are resolved
   at the edges: in transactions, queries, pull and index lookups."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [are is deftest testing]]
      :clj [clojure.test :as t :refer [are is deftest testing]])
   [datahike.api :as d]
   [datahike.constants :as c]
   [datahike.db :as db :refer [ref-datoms]]
   [datahike.datom :as dd]
   [datahike.db.interface :as dbi]))

#?(:cljs (def Throwable js/Error))

(defn- empty-db [flexibility]
  (db/empty-db nil {:schema-flexibility flexibility :keep-history? true}))

(def ^:private schema
  [{:db/ident :name :db/cardinality :db.cardinality/one :db/valueType :db.type/string :db/index true}
   {:db/ident :age :db/cardinality :db.cardinality/one :db/valueType :db.type/long}])

(defn- new-datoms [before after]
  (remove (set (d/datoms before :eavt)) (d/datoms after :eavt)))

(defn- error [f]
  (try (f) nil (catch #?(:clj Exception :cljs :default) e (:error (ex-data e)))))

(deftest a-new-database-holds-the-system-entities
  (doseq [flexibility [:read :write]
          :let [db (empty-db flexibility)
                ident (d/entid db :db/ident)]]
    (is (= (set ref-datoms) (set (d/datoms db :eavt)) (set (d/datoms db :aevt))))
    (is (= (set (filter #(= ident (:a %)) ref-datoms)) (set (d/datoms db :avet))))
    (is (= {} (d/schema db) (d/reverse-schema db)) "they are not the user's schema")
    (testing "a history has each of them once"
      (let [found (d/datoms (d/history db) {:index :aevt :components [] :limit -1})]
        (is (= (count ref-datoms) (count found)))
        (is (apply distinct? found))))
    (is (= (d/q '[:find ?e ?a ?v ?t ?s :where [?e ?a ?v ?t ?s]] db)
           (d/q '[:find ?e ?a ?v ?t ?s :where [?e ?a ?v ?t ?s]] (d/history db))))))

(deftest datoms-hold-ids
  (let [db0 (empty-db :write)
        db1 (d/db-with db0 schema)
        db2 (d/db-with db1 [{:name "Alice" :age 10}])
        declared (new-datoms db0 db1)]
    (is (every? number? (map :a (:tx-data (d/with db1 [{:name "Alice" :age 10}])))))
    (is (= [c/first-schema-id (inc c/first-schema-id)] (map #(d/entid db1 %) [:name :age])))
    (is (every? number? (map :a declared)))
    (is (= #{:name :age} (into #{} (comp (map :v) (filter keyword?)) declared))
        "a value that names a system entity is its id too")
    (testing "only what is indexed is in :avet"
      (is (= #{[:db/ident :name] [:db/ident :age] [:name "Alice"]}
             (into #{} (comp (remove (set (d/datoms db0 :avet)))
                             (map (fn [datom] [(d/ident db2 (:a datom)) (:v datom)])))
                   (d/datoms db2 :avet)))))))

(deftest an-attribute-is-named-by-its-id-too
  (let [db (d/db-with (empty-db :write) schema)
        [name-id age-id] (map #(d/entid db %) [:name :age])
        db (d/db-with db [[:db/add "a" name-id "Alice"] [:db/add "a" :age 10]])
        [datom] (d/datoms db :avet :name)
        {:keys [e v tx]} datom]
    (testing "index lookups, with each number of components"
      (doseq [a [:name name-id]]
        (are [index components] (= [datom] (d/datoms db {:index index :components components}))
          :avet [a] :avet [a v] :avet [a v e] :avet [a v e tx]
          :aevt [a] :aevt [a e] :aevt [a e v] :aevt [a e v tx]
          :eavt [e a] :eavt [e a v] :eavt [e a v tx])))
    (testing "queries, as a constant and as an input"
      (doseq [a [:name name-id]]
        (is (= #{["Alice"]}
               (d/q [:find '?n :where ['_ a '?n]] db)
               (d/q '[:find ?n :in $ ?a :where [_ ?a ?n]] db a)
               (d/q '[:find ?n :in $ [?a ...] :where [_ ?a ?n]] db [a])))))
    (is (= #{["Alice"]} (d/q '[:find ?n :where [_ ?a ?n] [?a :db/ident :name]] db)))
    (testing "transactions"
      (let [changed (d/db-with db [[:db/cas e age-id 10 11]])]
        (is (= 11 (:age (d/entity changed e))))
        (is (= :transact/cas (error #(d/db-with changed [[:db/cas e age-id 10 12]])))))
      (is (= {:name "Alice"} (d/pull (d/db-with db [[:db/retract e age-id 10]]) [:name :age] e)))
      (is (= {:name "Alice"} (d/pull (d/db-with db [[:db.fn/retractAttribute e age-id]]) [:name :age] e))))))

(deftest names-and-ids
  (let [db (d/db-with (empty-db :write)
                      (conj schema {:db/ident :email :db/cardinality :db.cardinality/one
                                    :db/valueType :db.type/string :db/unique :db.unique/identity}))
        db (d/db-with db [{:db/id "a" :email "a@x"} [:db/add "b" :db/ident :color/red]])
        a (:e (first (d/datoms db :avet :email)))]
    (is (= [:name :name :color/red :db/ident nil nil]
           (map #(d/ident db %) [(d/entid db :name) :name (d/entid db :color/red) (d/entid db :db/ident) a [:email "b@x"]])))
    (is (= [a a nil nil 99] (map #(d/entid db %) [[:email "a@x"] a [:email "b@x"] :nope 99])))
    (testing "a renamed attribute"
      (let [id (d/entid db :name)
            renamed (d/db-with db [{:db/id id :db/ident :full-name}])]
        (is (= :full-name (d/ident renamed id)))
        (let [named  (d/db-with db [[:db/add a :name "A"]])
              before (d/as-of (d/db-with named [[:db/add id :db/ident :full-name]]) (:max-tx named))]
          (is (= [:full-name id] [(d/ident before id) (d/entid before :full-name)])
              "a view of an earlier transaction goes by the names of today")
          (is (= #{["A"]} (d/q '[:find ?v :where [_ :full-name ?v]] before)) "as its queries do"))))))

(deftest undeclared-attributes-get-ids
  (let [db0 (empty-db :read)
        db1 (d/db-with db0 [{:db/id "a" :name "Alice" :likes [:tea :milk]}])
        id (d/entid db1 :name)]
    (is (= c/first-schema-id id))
    (is (= {:db/id id :db/ident :name} (d/pull db1 '[*] id)) "the attribute entity has a name only")
    (is (= #{["Alice"]} (d/q '[:find ?n :where [_ :name ?n]] db1)))
    (testing "a later use and a later declaration find it"
      (let [db2 (d/db-with db1 [{:name "Bob"}
                                {:db/ident :name :db/cardinality :db.cardinality/one :db/valueType :db.type/string}])]
        (is (= id (d/entid db2 :name)))
        (is (= 1 (count (d/q '[:find ?a :where [?a :db/ident :name]] db2))))
        (is (= #{["Alice"] ["Bob"]} (d/q '[:find ?n :where [_ :name ?n]] db2)))))
    (testing "a declaration has to fit what is there"
      (are [declaration message] (thrown-with-msg? Throwable message (d/db-with db1 [declaration]))
        {:db/ident :name :db/cardinality :db.cardinality/one :db/valueType :db.type/long} #"Cannot declare :name as :db.type/long"
        {:db/ident :name :db/cardinality :db.cardinality/one :db/valueType :db.type/ref} #"Cannot declare :name as :db.type/ref"
        {:db/ident :name :db/index true} #"enables indexing/uniqueness on a used attribute"
        {:db/ident :name :db/unique :db.unique/identity} #"enables indexing/uniqueness on a used attribute"))
    (testing "an attribute that nobody has used finds nothing"
      (is (nil? (d/entid db1 :nope)))
      (is (= #{} (d/q '[:find ?e :where [?e :nope]] db1)))
      (is (empty? (d/datoms db1 :aevt :nope)))
      (is (nil? (d/entid (d/db-with db1 [[:db/retract c/user0 :nope 1]]) :nope))
          "and retracting it installs nothing")))
  (testing "with :write an attribute has to be declared"
    (is (= :transact/schema (error #(d/db-with (empty-db :write) [{:name "Alice"}]))))))

(deftest a-keyword-value-is-not-resolved
  (let [db (d/db-with (empty-db :write)
                      [{:db/ident :place :db/cardinality :db.cardinality/one :db/valueType :db.type/keyword}])
        db (d/db-with db [{:place :the-location} {:place :db/id} {:place :db/ident}])]
    (is (= #{[:the-location] [:db/id] [:db/ident]} (d/q '[:find ?v :where [_ :place ?v]] db)))))

(deftest ids-of-the-schema-are-not-for-data
  (let [db (d/db-with (empty-db :write)
                      (conj schema {:db/ident :friend :db/cardinality :db.cardinality/one :db/valueType :db.type/ref}))]
    (doseq [tx [[{:db/id 1 :name "Alice"}]
                [[:db/add 5000 :name "Alice"]]
                [{:name "Alice" :friend 5000}]]]
      (is (= :entity-id/reserved (error #(d/db-with db tx))) (str tx)))
    (testing "a ref to a system entity or an attribute is fine"
      (let [db (d/db-with db [{:name "Alice" :friend (d/entid db :age)} {:name "Bob" :friend :db/doc}])]
        (is (= #{["Alice" :age] ["Bob" :db/doc]}
               (d/q '[:find ?n ?i :where [?e :name ?n] [?e :friend ?f] [?f :db/ident ?i]] db)))))))

(deftest system-entities-cannot-be-changed
  (doseq [db [(empty-db :read) (empty-db :write)]
          ident [:db/unique :db.cardinality/many]]
    (is (thrown-with-msg? Throwable #"Using namespace 'db' for attribute identifiers is not allowed"
                          (d/db-with db [{:db/ident ident}]))))
  (let [db (empty-db :write)
        id (d/entid db :db/ident)]
    (is (thrown-with-msg? Throwable #"is a system attribute :db/ident and cannot be changed"
                          (d/db-with db [[:db/add id :db/ident :name]])))
    (is (thrown-with-msg? Throwable #"is a system attribute :db/ident and cannot be changed"
                          (d/db-with db [{:db/id id :db/ident :name}])))))

(deftest an-attribute-compared-with-a-name-is-an-error
  (let [db (d/db-with (empty-db :write) schema)
        db (d/db-with db [{:name "Alice" :age 10}])
        compared? (fn [& args] (= :query/attribute-compared-with-name (error #(apply d/q args))))]
    (are [where] (compared? {:find '[?v] :where where} db)
      '[[?e ?a ?v] [(= ?a :name)]]
      '[[(not= :name ?a)] [?e ?a ?v]]
      '[[?e ?a ?v] [(contains? #{:name :age} ?a)]]
      '[[?e ?a ?v] [(= ?a :name) ?same]]
      '[[?e ?a ?v] (not [(= ?a :name)])]
      '[[?e ?a ?v] (or [(= ?a :name)] [(= ?a :age)])]
      '[[?e ?a ?v] (or-join [?a] (and [(= ?a :name)] [(any? ?a)]))]
      '[[?e :name ?v] (not-join [?e] [?e ?a ?x] [(= ?a :name)])]
      '[[$ ?e ?a ?v] [(= ?a :name)]])
    (is (compared? '[:find ?v :in $ % :where (named ?v)] db
                   '[[(named ?v) [?e ?a ?v] [(= ?a :name)]]]))
    (testing "the message says what to write, and that works"
      (is (thrown-with-msg? Throwable #"\[\?a :db/ident \?name\]"
                            (d/q '[:find ?v :where [?e ?a ?v] [(= ?a :name)]] db)))
      (is (= #{["Alice"]} (d/q '[:find ?v :where [?e ?a ?v] [?a :db/ident ?name] [(= ?name :name)]] db)))
      (is (= #{["Alice"]} (d/q '[:find ?v :in $ ?id :where [?e ?a ?v] [(= ?a ?id)]] db (d/entid db :name)))))
    (testing "a collection that also has ids can have the attribute"
      (is (= #{["Alice"]} (d/q '[:find ?v :in $ ?names :where [?e ?a ?v] [(contains? ?names ?a)]] db #{(d/entid db :name) :age})))
      (is (= #{["Alice" :other] [10 :other]}
             (d/q '[:find ?v ?l :where [?e :age 10] [?e ?a ?v] [(get {7 "x"} ?a :other) ?l]] db))))
    (testing "where the variable may hold a name, the comparison is fine"
      (is (= #{[1]} (d/q '[:find ?v :where [?e ?a ?v] [(= ?a :name)]] [["e" :name 1] ["e" :age 2]]))
          "a relation that is no database")
      (is (= #{[2]} (d/q '[:find ?v :in $ $2 :where [$2 ?e ?a ?v] [(= ?a :age)]] db [["e" :name 1] ["e" :age 2]])))
      (is (= #{["Alice"]} (d/q '[:find ?v :in $ ?a :where [?e ?a ?v] [(= ?a :name)]] db :name))
          "an input keeps the value it was given")
      (is (= #{["Alice"]} (d/q '[:find ?v :where [?e :name ?v] (not-join [?e] [?e :age ?a] [(= ?a :name)])] db))
          "a value of another pattern")
      (is (= #{["Alice"]} (d/q '[:find ?v :where [?x :db/ident ?a] [(= ?a :name)] [?e ?a ?v]] db))
          "the name of an attribute, used as an attribute")
      (is (= #{["Alice"]} (d/q '[:find ?v :in $ % :where (attribute ?a) [(= ?a :name)] [?e ?a ?v]] db
                               '[[(attribute ?a) [_ :db/ident ?a]]]))
          "what a rule gives")
      (is (= #{["Alice"]} (d/q '[:find ?v :where [?x ?a 10] [?e :name ?v] (not-join [?e] [?e :age ?a] [(= ?a :name)])] db))
          "another variable of the same name"))))

#?(:clj
   (deftest a-query-plan-is-printed-with-names
     (let [db (d/db-with (empty-db :write) (conj schema {:name "Alice" :age 10}))
           other (d/db-with (empty-db :write) (conj (vec (reverse schema)) {:name "Alice" :age 12}))
           plan (d/explain '[:find ?n ?a ?b :in $ $2
                             :where [?e :name ?n] [?e :age ?a] (not [?e :age 11])
                             [$2 ?f :name ?n] [$2 ?f :age ?b]]
                           db other)]
       (is (not (re-find #"\?[ef] \d" plan)) plan)
       (doseq [clause ["[?e :name ?n]" "[?e :age ?a]" "[?f :name ?n]" "[?f :age ?b]"]]
         (is (.contains ^String plan ^String clause) plan)))))

(deftest every-form-of-transaction-data-names-attributes-alike
  (let [db (d/db-with (empty-db :write) schema)
        db (d/db-with db [{:name "Alice" :age 10}])
        [alice] (map :e (d/datoms db :avet :name "Alice"))
        types (fn [db] (map :v (d/datoms db :eavt :name :db/valueType)))]
    (testing "a system entity as a value is stored by its id"
      (let [as-map  (d/db-with db [{:db/ident :x :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])
            as-list (d/db-with db [[:db/add "x" :db/ident :x] [:db/add "x" :db/valueType :db.type/long]
                                   [:db/add "x" :db/cardinality :db.cardinality/one]])]
        (is (= (map (juxt :e :a :v) (d/datoms as-map :eavt :x)) (map (juxt :e :a :v) (d/datoms as-list :eavt :x))))
        (is (every? number? (types db)))))
    (testing "and retracted by its name"
      (is (= :transact/schema (error #(d/db-with db [[:db/retract :name :db/valueType :db.type/string]]))))
      (is (= 1 (count (:tx-data (d/with db [[:db/retract :name :db/valueType :db.type/long]]))))
          "a type it does not have"))
    (testing "a value that is no type is refused in both modes"
      (doseq [db [db (empty-db :read)] wrong [:db.type/foo :db/doc]]
        (is (= :transact/schema (error #(d/db-with db [{:db/ident :y :db/valueType wrong :db/cardinality :db.cardinality/one}]))))))
    (testing "a datom with the name of its attribute"
      (let [tx (inc (:max-tx db))]
        (is (= [] (vec (d/datoms (d/db-with db [(dd/datom alice :name "Alice" tx false)]) :aevt :name))))
        (is (= #{"Alicia"} (set (map :v (d/datoms (d/db-with db [(dd/datom alice :name "Alicia" tx true)]) :aevt :name)))))))
    (testing "an id that is no attribute"
      (is (thrown-with-msg? Throwable #"Bad entity attribute 17" (d/db-with db [[:db/add -1 17 "x"]]))))
    (testing "transaction metadata has no reverse attributes"
      (is (= :transact/schema (error #(d/with (empty-db :read) [{:name "x"}] {:_name 1})))))))

(deftest pull-answers-with-names
  (let [db (d/db-with (empty-db :write)
                      (into schema [{:db/ident :child :db/cardinality :db.cardinality/many :db/valueType :db.type/ref}]))
        db (d/db-with db [{:db/id "a" :name "Alice"} {:name "Bob" :child ["a"]}])
        [alice bob] (map #(d/q '[:find ?e . :in $ ?n :where [?e :name ?n]] db %) ["Alice" "Bob"])]
    (is (= {:db/id bob :name "Bob" :child [{:db/id alice}]} (d/pull db '[*] bob)))
    (is (= {:name "Alice" :_child [{:db/id bob}]} (d/pull db [:name :_child] alice)))
    (is (= #{:name :child} (set (keys (d/entity db bob)))))
    (is (= {:db/ident :child :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
           (into {} (d/entity db :child))))
    (let [attribute (d/pull db '[*] (d/entid db :name))]
      (is (= [:name :db.type/string :db.cardinality/one]
             [(:db/ident attribute) (:db/ident (:db/valueType attribute)) (:db/ident (:db/cardinality attribute))])))))

(deftest datoms-given-with-names
  (testing "init-db takes datoms that name their attributes"
    (let [e (inc c/user0)
          db (db/init-db [(dd/datom e :name "Alice" (inc c/tx0)) (dd/datom e :age 10 (inc c/tx0))]
                         nil {:schema-flexibility :read})]
      (is (= {:name "Alice" :age 10} (d/pull db [:name :age] e)))
      (is (every? number? (map :a (d/datoms db :eavt))))
      (is (= c/first-schema-id (min (d/entid db :name) (d/entid db :age))))
      (is (= (inc c/first-schema-id) (:max-schema-id db))))))

(deftest the-former-option-is-a-fact
  (is (:attribute-refs? (dbi/-config (empty-db :read))))
  (is (:attribute-refs? (dbi/-config (db/empty-db nil {:attribute-refs? false})))))

(deftest an-attribute-that-a-transaction-uses-and-describes
  (let [db (empty-db :read)
        e c/user0
        x c/first-schema-id
        ref {:db/ident :x :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}]
    (testing "its data keeps it"
      (doseq [gone [[:db/retractEntity :x] [:db.fn/retractEntity x] [:db.purge/entity :x] [:db/retract x :db/ident :x]]]
        (is (= :transact/schema (error #(d/db-with db [[:db/add e :x 1] gone]))) (pr-str gone)))
      (is (empty? (d/q '[:find ?v :where [_ :x ?v]]
                       (d/db-with db [[:db/add e :x 1] [:db/retract e :x 1] [:db/add e :y 1]])))))
    (testing "its type holds for what came before"
      (is (= :transact/schema (error #(d/db-with db [[:db/add e :x 1] {:db/ident :x :db/valueType :db.type/string}]))))
      (is (= :transact/schema (error #(d/db-with db [[:db/add e :x "a"] ref])))))
    (testing "a ref is indexed, also for what came before"
      (doseq [with-ref [(d/db-with db [[:db/add e :x (inc e)] ref])
                        (-> db (d/db-with [[:db/add e :x (inc e)]])
                            (d/with {:tx-data [ref] :tx-options {:allow-index-backfill? true}})
                            :db-after)]]
        (is (= #{[e]} (d/q '[:find ?e :in $ ?o :where [?e :x ?o]] with-ref (inc e))))
        (is (= [e] (map :e (d/datoms with-ref :avet :x))))
        (is (empty? (d/datoms (d/db-with with-ref [[:db/retractEntity (inc e)]]) :aevt :x))
            "and goes with the entity it names")))
    (testing "a value that is no id of data is no reference"
      (doseq [v [-3 1.5 7 (+ x 5)]]
        (is (= :transact/schema (error #(d/db-with db [[:db/add e :x v] ref]))) (pr-str v))))
    (testing "the id it is about to get cannot be guessed"
      (is (= :entity-id/reserved (error #(d/db-with db [{:db/id x :x 1}]))))
      (is (= :entity-id/reserved (error #(d/db-with db [[:db/add x :x 1]])))))
    (testing "an upsert that comes late finds the same attribute"
      (let [db (d/db-with db [[:db/add -1 :x "A"]
                              [:db/add -2 :db/valueType :db.type/string]
                              [:db/add -2 :db/ident :x]])]
        (is (= #{["A"]} (d/q '[:find ?v :where [_ :x ?v]] db)))
        (is (= :db.type/string (:db/valueType (:x (d/schema db)))))))))

(deftest without-a-cardinality-an-attribute-has-one-value
  (let [many (d/db-with (empty-db :read) [{:db/ident :x :db/cardinality :db.cardinality/many}])
        x (d/entid many :x)
        drop-many [[:db/retract x :db/cardinality :db.cardinality/many]]]
    (is (some? (d/db-with many (conj drop-many {:x 1}))))
    (is (= :transact/schema (error #(d/db-with (d/db-with many [{:x [1 2]}]) drop-many))))))

(deftest names-of-the-system
  (let [db (d/db-with (empty-db :write) schema)
        id (d/entid db :name)
        string (d/entid db :db.type/string)]
    (testing "stand for their ids where a value is compared"
      (is (= #{[id]} (d/q '[:find ?a :where [?a :db/valueType :db.type/string] [(<= 2048 ?a)]] db)))
      (is (= #{[id]} (d/q '[:find ?a :in $ ?t :where [?a :db/valueType ?t] [(<= 2048 ?a)]] db :db.type/string)))
      (is (= #{[id]} (d/q '[:find ?a :in $ ?t :where [?a :db/valueType ?t] [(<= 2048 ?a)]] db string)))
      (is (= [string] (map :v (d/datoms db :eavt id :db/valueType :db.type/string))))
      (is (empty? (d/datoms db :eavt id :db/valueType :db.type/long))))
    (testing "are not for others, in any form"
      (doseq [tx [[[:db/add "a" :db/ident :db/typo]]
                  [[:db/add id :db/ident :db/typo]]
                  [{:db/id id :db/ident :db/typo}]]]
        (is (= :transact/schema (error #(d/db-with db tx))) (pr-str tx))))
    (testing "an attribute declared by number gets an id of attributes too"
      (let [[ident type cardinality] (map #(d/entid db %) [:db/ident :db/valueType :db/cardinality])
            db (d/db-with db [[:db/add -1 ident :z] [:db/add -1 type string] [:db/add -1 cardinality :db.cardinality/one]])]
        (is (< id (d/entid db :z) c/partition-size))))))

(deftest a-database-is-made-from-the-datoms-of-another
  (let [db (d/db-with (empty-db :read) [{:x 1} {:db/ident :tags :db/cardinality :db.cardinality/many} {:tags ["a" "b"]}
                                        {:db/ident :color/red}])
        copy (db/init-db (d/datoms db :eavt) nil {:schema-flexibility :read :keep-history? true})]
    (is (= (map (juxt :e :a :v :tx) (d/datoms db :eavt)) (map (juxt :e :a :v :tx) (d/datoms copy :eavt))))
    (is (= (:hash db) (:hash copy)))
    (is (= (d/schema db) (d/schema copy)))
    (is (= [1] (map :v (d/datoms copy :aevt :x))))
    (is (= (d/entid db :color/red) (d/entid copy :color/red)))
    (is (= {:tags ["a" "b"]} (d/pull copy [:tags] (:e (first (d/datoms copy :aevt :tags))))))))
