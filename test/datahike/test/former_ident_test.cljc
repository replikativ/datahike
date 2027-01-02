(ns datahike.test.former-ident-test
  "An earlier name of an entity stands for it until another entity takes it."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [are is deftest testing]]
      :clj  [clojure.test :as t :refer [are is deftest testing]])
   [clojure.walk :as walk]
   [datahike.api :as d]
   [datahike.datom :as dd]
   [datahike.db :as db]
   [datahike.query :as q]
   #?@(:clj [[clojure.test.check.clojure-test :refer [defspec]]
             [clojure.test.check.generators :as gen]
             [clojure.test.check.properties :as prop]
             [datahike.migrate :as m]
             [datahike.migrate.init :as init]
             [datahike.test.utils :as utils]
             [datahike.migrate.fs :as fs]])))

(def ^:private e1 17592186050001)
(def ^:private e2 17592186050002)
(def ^:private e3 17592186050003)

(defn- error [f] (try (f) nil (catch #?(:clj Exception :cljs :default) e (:error (ex-data e)))))

(defn- attr [ident type & {:as more}]
  (merge {:db/ident ident :db/valueType type :db/cardinality :db.cardinality/one} more))

(defn- empty-db [mode] (db/empty-db nil {:schema-mode mode :keep-history? true}))

(def ^:private schema
  [(attr :name :db.type/string :db/unique :db.unique/identity)
   (attr :age :db.type/long :db/index true)
   (attr :friend :db.type/ref :db/cardinality :db.cardinality/many)
   (attr :address :db.type/ref :db/isComponent true)
   {:db/ident :color/red}])

(def ^:private people
  [{:db/id e1 :name "Ann" :age 30 :friend e2 :address {:db/id e3 :name "Home"}}
   {:db/id e2 :name "Ben" :age 40 :friend :color/red}])

(def ^:private renames
  {:name :person/name, :age :person/age, :friend :person/friend, :address :person/address, :color/red :color/crimson})

(defn- rename [[from to]] [:db/add from :db/ident to])

(defn- renamed-db
  ([] (renamed-db :closed))
  ([mode] (-> (empty-db mode) (d/db-with schema) (d/db-with people) (d/db-with (map rename renames)))))

(defn- now
  "`form` with the present names."
  [form]
  (walk/postwalk #(get (assoc renames :_friend :person/_friend) % %) form))

(deftest reads-take-both-names
  (let [data (renamed-db)
        views {:current data, :history (d/history data), :as-of (d/as-of data (:max-tx data))
               :before (d/as-of data (dec (:max-tx data))) :since (d/since data 1)
               :filtered (d/filter data (constantly true))}]
    (doseq [[view data] views]
      (testing view
        (doseq [query '[[:find ?e ?v :where [?e :name ?v]]
                        [:find ?v . :where [?e :name "Ann"] [?e :age ?v]]
                        [:find ?n (sum ?v) :where [?e :name ?n] [?e :age ?v]]
                        [:find ?v :where [?e :age ?v] [(< 35 ?v)]]
                        [:find ?n ?m :where [?e :friend ?f] [?e :name ?n] [?f :name ?m]]
                        [:find ?e :where [?e :friend :color/red]]
                        [:find ?n :where [?e :name ?n] (not [?e :age _])]
                        [:find ?n :where [?e :name ?n] (or [?e :age 30] [?e :friend :color/red])]
                        [:find ?n ?a :where [?e :name ?n] [(get-else $ ?e :age 0) ?a]]
                        [:find ?n :where [?e :name ?n] [(missing? $ ?e :age)]]
                        [:find ?n :where [(get-else $ :color/red :db/ident :none) ?n]]
                        [:find (pull ?e [:age]) . :where [?e :name "Ben"]]
                        [:find ?v ?tx ?op :where [_ :age ?v ?tx ?op]]]
                off? [false true]]
          (binding [q/*disable-planner* off? q/*query-result-cache?* false]
            (let [answer (d/q (now query) data)
                  earlier (d/q query data)]
              (is (or (seq (if (coll? answer) answer [answer])) (= :since view)) (pr-str query))
              (is (= answer (if (map? earlier) (now earlier) earlier)) (pr-str query off?)))))
        (binding [q/*query-result-cache?* false]
          (are [query inputs] (= (apply d/q query data (now inputs)) (apply d/q query data inputs))
            '[:find ?e ?v :in $ ?a :where [?e ?a ?v]] [:name]
            '[:find ?e ?v :in $ [?a ...] :where [?e ?a ?v]] [[:name :age]]
            '[:find ?v :in $ ?e :where [?e :age ?v]] [[:name "Ann"]]
            '[:find ?e :in $ ?c :where [?e :friend ?c]] [:color/red]
            '[:find ?v :in $ % :where (age ?v)] '[[[(age ?v) [_ :age ?v]]]]))
        (are [f] (= (f (now [:name :age :friend :color/red])) (f [:name :age :friend :color/red]))
          (fn [names] (map #(d/entid data %) names))
          (fn [[n]] (d/entid data [n "Ann"]))
          (fn [[_ a]] (vec (d/datoms data :aevt a)))
          (fn [[_ a]] (vec (d/datoms data :avet a 30)))
          (fn [[_ a]] (vec (d/datoms data :eavt e1 a)))
          (fn [[n]] (vec (d/datoms data :eavt [n "Ann"])))
          (fn [[_ a]] (vec (d/seek-datoms data :avet a 35)))
          (fn [[_ a]] (vec (d/rseek-datoms data :avet a 35)))
          (fn [[_ a]] (vec (d/index-range data {:attrid a :start 20 :end 35}))))))))

(deftest pull-and-entity
  (let [data (renamed-db)]
    (testing "answer under the name that was asked for"
      (is (= {:name "Ann" :person/name "Ann" :person/age 30} (d/pull data [:name :person/name :person/age] e1)))
      (is (= {:name "Ann" :friend [{:name "Ben"}]} (d/pull data [:name {:friend [:name]}] [:name "Ann"])))
      (is (= {:_friend [{:age 30}]} (d/pull data [{:_friend [:age]}] e2)))
      (is (= {:address {:db/id e3 :person/name "Home"}} (d/pull data [:address] e1)))
      (let [entity (d/entity data [:name "Ann"])]
        (is (= ["Ann" "Ann" 30] [(:name entity) (:person/name entity) (:age entity)]))
        (is (= 4 (count (seq entity))) "which reads all attributes")
        (is (= ["Ann" "Ann" 30] [(:name entity) (:person/name entity) (:age entity)]))
        (is (= ["Ann"] (map :name (:_friend (d/entity data e2)))))))
    (testing "and otherwise under the present one"
      (is (= #{:person/name :person/age :person/friend :person/address} (set (keys (d/entity data e1)))))
      (is (= {:db/id e2 :person/name "Ben" :person/age 40 :person/friend [{:db/id (d/entid data :color/red) :db/ident :color/crimson}]}
             (d/pull data '[*] e2)))
      (is (= :person/name (d/ident data (d/entid data :name))))
      (is (= #{} (d/q '[:find ?e :where [?e :db/ident :name]] data)))
      (is (nil? (d/entid data [:db/ident :name])))
      (is (= [:name] (:db/formerIdents (:person/name (d/schema data)))))
      (is (not (contains? (d/schema data) :name))))))

(deftest writes-take-both-names
  (doseq [mode [:closed :open]
          :let [data (renamed-db mode)]
          tx [[{:name "Ann" :age 31}]
              [{:db/id [:name "Ann"] :age 31 :friend [:color/red {:name "Cid" :age 1}]}]
              [{:name "Dee" :_friend e1}]
              [[:db/add [:name "Ann"] :age 31] [:db/add e1 :friend :color/red]]
              [[:db/cas e1 :age 30 31]]
              [[:db/retract e1 :age 30]]
              [[:db/retract e1 :age]]
              [[:db.fn/retractAttribute e1 :address]]
              [[:db/retractEntity [:name "Ann"]]]
              [[:db/add :color/red :age 5] {:db/id :color/red :name "Red"}]
              [[:db/purge e1 :age 30]]]]
    (let [[by-earlier by-present] (map #(d/datoms (d/db-with data %) :eavt) [tx (now tx)])
          without-times (fn [datoms] (into #{} (comp (remove #(inst? (:v %))) (map (juxt :e :a :v))) datoms))]
      (is (= (without-times by-present) (without-times by-earlier)) (pr-str tx))
      (is (not= (without-times (d/datoms data :eavt)) (without-times by-earlier)) (pr-str tx))))
  (is (= :transact/syntax (error #(d/db-with (renamed-db) [{:age 1 :person/age 1}]))))
  (is (= :transact/schema (error #(d/db-with (renamed-db) [{:age "1"}])))))

(deftest the-life-of-a-name
  (let [before (-> (empty-db :closed) (d/db-with [(attr :a :db.type/string)]) (d/db-with [{:db/id e1 :a "x"}]))
        id (d/entid before :a)
        names (fn [data] [(d/ident data id) (set (:db/formerIdents (get (d/schema data) (d/ident data id))))])
        step (fn [data & tx] (d/db-with data tx))
        b (step before [:db/add id :db/ident :b])
        c (step b {:db/id id :db/ident :c})]
    (testing "several renames"
      (is (= [[:b #{:a}] [:c #{:a :b}]] (map names [b c])))
      (is (= [id id id] (map #(d/entid c %) [:a :b :c])))
      (is (= #{["x"]} (d/q '[:find ?v :where [_ :a ?v]] c))))
    (testing "renaming back, by any name"
      (is (= [:a #{:b :c}] (names (step c [:db/add :b :db/ident :a])))))
    (testing "in one transaction"
      (is (= [:c #{:a :b}] (names (step before [:db/add id :db/ident :b] [:db/add :b :db/ident :c]))))
      (is (= [:a #{:b}] (names (step before [:db/add id :db/ident :b] [:db/add id :db/ident :a])))))
    (testing "with the datoms of another transaction"
      (doseq [[from to] [[before b] [b c]]
              :let [tx-data (:tx-data (d/with from [[:db/add id :db/ident (d/ident to id)]]))
                    naming  (filter #(and (:added %) (= :db/ident (d/ident from (:a %)))) tx-data)]]
        (is (= (names to) (names (d/db-with from tx-data)) (names (d/db-with from naming))))))
    (testing "another entity takes an earlier name"
      (doseq [other [(attr :a :db.type/long) {:db/ident :a}]]
        (let [taken (step c other)]
          (is (= [:c #{:b}] (names taken)))
          (is (not= id (d/entid taken :a)))
          (is (= #{} (d/q '[:find ?v :where [_ :a ?v]] taken)))
          (is (= [:db/formerIdents :a false]
                 (some (fn [d] (when (= [id :a] [(:e d) (:v d)]) [(d/ident taken (:a d)) (:v d) (:added d)]))
                       (:tx-data (d/with c [other]))))))))
    (testing "a present name is not to be had"
      (let [two (step c (attr :other :db.type/long))]
        (is (error #(step two [:db/add :c :db/ident :other])))
        (is (error #(step two [:db/add :c :db/formerIdents :other])))
        (is (error #(step two [:db/add :other :db/formerIdents :a])) "nor is the earlier one of another")))
    (testing "given and freed by hand"
      (is (= id (d/entid (step c [:db/add id :db/formerIdents :z]) :z)))
      (is (= id (d/entid (step c {:db/id id :db/formerIdents [:z]}) :z)))
      (is (nil? (d/entid (step c [:db/retract id :db/formerIdents :a]) :a)))
      (is (error #(step c [:db/add id :db/formerIdents :db/z])))
      (is (error #(step c [:db/add e1 :db/formerIdents :z])))
      (doseq [entity [(array-map :db/ident :new :db/formerIdents [:z]) (array-map :db/formerIdents [:z] :db/ident :new)]]
        (is (= :new (let [data (step c entity)] (d/ident data (d/entid data :z)))))))
    (testing "retracting the name gives up all of them, unless the entity gets another"
      (let [named (-> c (step {:db/id "x" :db/ident :x}) (step [:db/add :x :db/ident :y]))
            x (d/entid named :x)]
        (doseq [tx [[[:db/retract x :db/ident :y]] [[:db/retractEntity x]] [[:db.fn/retractAttribute x :db/ident]]]
                :let [after (d/db-with named tx)]]
          (is (= [nil nil nil] [(d/entid after :x) (d/entid after :y) (d/ident after x)]))
          (is (empty? (d/datoms after :eavt x)))
          (is (not (contains? (:schema after) x))))
        (is (= [x x x nil] (map #(d/entid (step named [:db/retract x :db/ident :y] [:db/add x :db/ident :z]) %) [:x :y :z :w])))))
    (testing "views of the past go by the names of today"
      (is (= #{["x"]} (d/q '[:find ?v :where [_ :c ?v]] (d/as-of c (:max-tx before))))))))

(deftest definitions-follow
  (let [data (-> (empty-db :closed)
                 (d/db-with [(attr :a :db.type/long) (attr :b :db.type/long)
                             (attr :ab :db.type/tuple :db/tupleAttrs [:a :b] :db/unique :db.unique/identity)
                             {:db/ident :spec :db.entity/attrs [:a :b]}])
                 (d/db-with [{:db/id e1 :a 1 :b 2}]))
        after (-> data
                  (d/db-with [[:db/add :a :db/ident :a2] [:db/add :spec :db/ident :spec2] {:db/id e2 :a 3 :b 4}])
                  (d/db-with [(attr :a :db.type/string) {:db/id e3 :a "other" :a2 5 :b 6}]))]
    (is (= [:a2 :b] (get-in (d/schema after) [:ab :db/tupleAttrs])))
    (is (= #{:a2 :b} (set (get-in (d/schema after) [:spec2 :db.entity/attrs]))))
    (is (= #{[1 2] [3 4] [5 6]} (set (map :v (d/datoms after :avet :ab)))))
    (is (= e1 (:db/id (d/entity after [:ab [1 2]]))))
    (is (= [e1 9] ((juxt :db/id :b) (d/pull (d/db-with after [{:db/id [:ab [1 2]] :b 9}]) [:db/id :b] e1))))
    (is (= :transact/ensure (error #(d/db-with after [{:a "x" :b 1 :db/ensure :spec}]))))
    (is (nil? (error #(d/db-with after [{:a2 1 :b 1 :db/ensure :spec}]))))
    (testing "names that change places in one transaction"
      (is (= :transact/schema (error #(d/db-with data [(attr :o :db.type/long)
                                                       [:db/retract (d/entid data :a) :db/ident :a]
                                                       [:db/add :o :db/ident :a]
                                                       [:db/add (d/entid data :a) :db/ident :o]])))))))

(deftest a-name-in-a-definition-is-no-earlier-name
  (let [data (d/db-with (empty-db :open) [(attr :x :db.type/long) (attr :b :db.type/long)
                                          (attr :ab :db.type/tuple :db/tupleAttrs [:a :b])
                                          {:db/ident :spec :db.entity/attrs [:c]}])]
    (doseq [ident [:a :c]]
      (is (= :transact/schema (error #(d/db-with data [[:db/add :x :db/formerIdents ident]])))))))

(deftest init-db-knows-earlier-names
  (let [data (db/init-db [(dd/datom e1 :a 1) (dd/datom e2 :b 2)] {:b {:db/valueType :db.type/long :db/formerIdents [:a]}})]
    (is (= #{[e1 1] [e2 2]} (d/q '[:find ?e ?v :where [?e :b ?v]] data) (d/q '[:find ?e ?v :where [?e :a ?v]] data)))
    (is (= 1 (count (d/schema data)))))
  (testing "also from datoms"
    (doseq [[ident former] [[:db/ident :db/formerIdents] [10 161]]]
      (let [data (db/init-db [(dd/datom 3001 ident :now) (dd/datom 3001 former :before)])]
        (is (= [3001 3001 [:before]] [(d/entid data :now) (d/entid data :before) (get-in (d/schema data) [:now :db/formerIdents])])))))
  (testing "which belong to one entity"
    (doseq [other [{:b {:db/formerIdents [:x]}} {:x {:db/valueType :db.type/long}}]]
      (is (= :transact/schema (error #(db/init-db [] (merge {:a {:db/formerIdents [:x]}} other))))))))

(deftest an-open-database-knows-earlier-names
  (let [data (-> (empty-db :open) (d/db-with [{:db/id e1 :n 1}]) (d/db-with [[:db/add :n :db/ident :m]]))
        after (d/db-with data [{:db/id e2 :n 2} [:db/add e3 :n 3]])]
    (is (= #{[e1 1] [e2 2] [e3 3]} (d/q '[:find ?e ?v :where [?e :m ?v]] after)))
    (is (= (:max-schema-id data) (:max-schema-id after)) "nothing was installed")))

#?(:clj
   (do
     (defn- names-of [data] (select-keys data [:schema :rschema :ident-ref-map :ref-ident-map]))

     (defn- sorted-formers [names]
       (update names :schema update-vals #(cond-> % (:db/formerIdents %) (update :db/formerIdents set)
                                                  (:db.entity/attrs %) (update :db.entity/attrs set))))

     (defn- records [data view]
       (map (juxt :e :a :v :tx :added)
            (filter #(< 2047 (:e %) 13194139533312) (d/datoms view :eavt))))

     (def ^:private gen-op
       (let [id (gen/elements [3001 3002 3003]) ident (gen/elements [:a :b :c :d])]
         (gen/frequency [[6 (gen/fmap (fn [[e n]] [:db/add e :db/ident n]) (gen/tuple id ident))]
                         [2 (gen/fmap (fn [[e n]] {:db/id e :db/ident n}) (gen/tuple id ident))]
                         [1 (gen/fmap (fn [[e n]] [:db/retract e :db/ident n]) (gen/tuple id ident))]
                         [1 (gen/fmap (fn [e] [:db/retractEntity e]) id)]
                         [1 (gen/fmap (fn [[e n]] [:db/retract e :db/formerIdents n]) (gen/tuple id ident))]])))

     (defn- expected
       "The model: `{:now {entity name} :earlier {name entity}}` after a transaction, or nil if it is refused."
       [model tx]
       (let [settle (fn [{:keys [now earlier]}]
                      {:now now :earlier (into {} (filter (fn [[n e]] (and (now e) (not (some #{n} (vals now)))))) earlier)})]
         (some-> (reduce (fn [{:keys [now earlier start] :as m} op]
                           (let [[kind e a n] (if (map? op) [:db/add (:db/id op) :db/ident (:db/ident op)] op)
                                 named (now e)]
                             (cond
                               (= [:db/add :db/ident] [kind a])
                               (let [previous (or named (start e))]
                                 (cond
                                   (some (fn [[o m]] (and (= m n) (not= o e))) now) (reduced nil)
                                   :else
                                   (assoc m :now (assoc now e n)
                                          :earlier (cond-> (dissoc earlier n)
                                                     (and previous (not= previous n) (not (some #{previous} (vals (dissoc now e)))))
                                                     (assoc previous e)))))
                               (= [:db/retract :db/ident] [kind a])
                               (cond-> m (= named n) (update :now dissoc e))
                               (= :db/retractEntity kind)
                               (-> m (update :now dissoc e) (update :earlier #(into {} (remove (comp #{e} val)) %)))
                               :else
                               (cond-> m (= e (earlier n)) (update :earlier dissoc n)))))
                         (assoc model :start (:now model)) tx)
                 settle)))

     (defspec names-follow-the-datoms 300
       (prop/for-all [txs (gen/vector (gen/vector gen-op 1 4) 1 8) history? gen/boolean]
                     (let [start (db/empty-db nil {:schema-mode :open :keep-history? history?})]
                       (loop [data start, model {:now {} :earlier {}}, [tx & more] txs]
                         (if (nil? tx)
                           (let [view (if history? (d/history data) data)]
                             (= (sorted-formers (names-of data))
                                (sorted-formers (names-of (merge start (init/schema-from-records start (records data view)))))))
                           (let [after (try (d/db-with data tx) (catch clojure.lang.ExceptionInfo _ nil))
                                 model' (expected model tx)]
                             (cond
                               (not= (nil? after) (nil? model')) false
                               (nil? after) (recur data model more)
                               :else
                               (and (= (:now model') (into {} (filter #(< 3000 (key %) 3004)) (:ref-ident-map after)))
                                    (= (:earlier model')
                                       (into {} (keep (fn [n] (let [e (d/entid after n)]
                                                                (when (and e (not= n (d/ident after e))) [n e]))))
                                             [:a :b :c :d])
                                       (into {} (map (juxt :v :e)) (d/datoms after :aevt :db/formerIdents)))
                                    (recur after model' more)))))))))

     (deftest earlier-names-survive
       (doseq [history? [true false]
               :let [config (fn [] {:store {:backend :memory :id (random-uuid)} :schema-mode :open :keep-history? history?})
                     q '[:find ?e ?v :where [?e :n ?v]]
                     check (fn [data]
                             (is (= #{[e1 1]} (d/q q data) (d/q '[:find ?e ?v :where [?e :m ?v]] data)))
                             (is (= [:n] (:db/formerIdents (:m (d/schema data))))))]]
         (let [conn (utils/setup-db (config))
               _ (d/transact conn [{:db/id e1 :n 1}])
               source (:db-after (d/transact conn [[:db/add :n :db/ident :m]]))]
           (testing "reopening"
             (let [cfg (:config @conn)]
               (d/release conn)
               (let [again (d/connect cfg)] (check @again) (d/release again))))
           (testing "a dump"
             (let [path (str (fs/temp-dir! "dh-former-ident") "/dump")]
               (m/export-db source path {:history? history?})
               (doseq [opts [{} {:build-indexes? true} {:eids :allocate}]
                       :let [target (utils/setup-db (config))]]
                 (m/import-db target path opts)
                 (is (= #{[1]} (d/q '[:find ?v :where [_ :n ?v]] @target) (d/q '[:find ?v :where [_ :m ?v]] @target)) opts)
                 (d/release target))))
           (testing "init-db"
             (check (db/init-db (remove #(< (:e %) 2048) (d/datoms source :eavt)) nil {:keep-history? history?}))))))))
