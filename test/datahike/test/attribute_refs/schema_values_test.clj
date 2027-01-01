(ns datahike.test.attribute-refs.schema-values-test
  "Schema-level values under `:attribute-refs?`.

   Under refs a datom holds the attribute's ENTITY id, and three system
   attributes (`:db/valueType`, `:db/cardinality`, `:db/unique`) hold a system
   entity id as their VALUE. Which values are system refs is a property of the
   ATTRIBUTE (`:db/systemAttribRef`), never of the number: a plain long that
   happens to equal a system entity id is still a long.

   Entity specs (`:db.entity/attrs`, `:db.entity/preds`, `:db/ensure`) and the
   map-form attribute rename (`{:db/id aid :db/ident :new}`) must work the same
   as without refs."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.constants :as c]
            [datahike.db :as db]
            [datahike.schema :as ds]))

(defn- cfg
  ([] (cfg true))
  ([refs?]
   {:store {:backend :memory :id (java.util.UUID/randomUUID)}
    :keep-history? true
    :schema-flexibility :write
    :attribute-refs? refs?}))

(defn- with-conn
  ([f] (with-conn true f))
  ([refs? f]
   (let [cf (cfg refs?)]
     (d/create-database cf)
     (let [conn (d/connect cf)]
       (try (f conn) (finally (d/release conn) (d/delete-database cf)))))))

(defn- root-message [e]
  (loop [x e] (if-let [c (.getCause ^Throwable x)] (recur c) (ex-message x))))

(defn- sys-id [ident]
  (some #(when (= ident (:db/ident %)) (:db/id %)) c/system-schema))

(deftest a-long-that-equals-a-system-entity-id-is-a-long
  (doseq [n [(sys-id :dh.ref/temporal) (sys-id :db.cardinality/many) (sys-id :db.unique/identity)]]
    (testing (str ":db/maxLength " n " (the id of a system entity)")
      (with-conn
        (fn [conn]
          (d/transact conn [{:db/ident :p/name
                             :db/valueType :db.type/string
                             :db/cardinality :db.cardinality/one
                             :db/maxLength n}])
          (is (= n (:db/maxLength (get (:schema @conn) :p/name)))
              "the schema holds the number, not the system ident it collides with")
          (is (= n (:db/maxLength (d/pull @conn '[:db/maxLength] [:db/ident :p/name]))))
          (d/transact conn [{:p/name (apply str (repeat n \a))}])
          (is (thrown? Exception
                       (d/transact conn [{:p/name (apply str (repeat (inc n) \a))}]))
              "and it is enforced as a length"))))))

(def ^:private account-schema
  [{:db/ident :account/email
    :db/valueType :db.type/string
    :db/unique :db.unique/identity
    :db/cardinality :db.cardinality/one}
   {:db/ident :account/balance
    :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one}])

(defn positive-balance? [db eid]
  (pos? (:account/balance (d/entity db eid) 0)))

(deftest entity-specs-under-attribute-refs
  (with-conn
    (fn [conn]
      (d/transact conn account-schema)
      (d/transact conn [{:db/ident :account/guard
                         :db.entity/attrs [:account/email :account/balance]}
                        {:db/ident :account/positive
                         :db.entity/preds ['datahike.test.attribute-refs.schema-values-test/positive-balance?]}])
      (testing "the spec is stored and readable"
        (is (= #{:account/email :account/balance}
               (set (:db.entity/attrs (d/pull @conn '[:db.entity/attrs] [:db/ident :account/guard])))))
        (is (= #{:account/email :account/balance}
               (set (:db.entity/attrs (get (:schema @conn) :account/guard))))))
      (testing ":db.entity/attrs"
        (d/transact conn [{:account/email "a@x" :account/balance 1 :db/ensure :account/guard}])
        (is (= 1 (:account/balance (d/entity @conn [:account/email "a@x"]))))
        (is (re-find #"missing attributes #\{:account/balance\} of spec :account/guard"
                     (try (d/transact conn [{:account/email "b@x" :db/ensure :account/guard}]) ""
                          (catch Exception e (root-message e))))))
      (testing ":db.entity/preds"
        (d/transact conn [{:account/email "c@x" :account/balance 5 :db/ensure :account/positive}])
        (is (re-find #"failed predicates"
                     (try (d/transact conn [{:account/email "d@x" :account/balance -5
                                             :db/ensure :account/positive}]) ""
                          (catch Exception e (root-message e)))))))))

(deftest map-form-rename-under-attribute-refs
  (with-conn
    (fn [conn]
      (d/transact conn [{:db/ident :p/name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}])
      (let [aid (:db/id (d/entity @conn :p/name))]
        (d/transact conn [{:db/id 1000 :p/name "Ann"}])
        (d/transact conn [{:db/id aid :db/ident :p/renamed}])
        (is (= #{[1000 "Ann"]} (d/q '[:find ?e ?v :where [?e :p/renamed ?v]] @conn))
            "existing data answers to the new name")
        (d/transact conn [{:db/id 1001 :p/renamed "Bob"}])
        (is (= #{[1000 "Ann"] [1001 "Bob"]} (d/q '[:find ?e ?v :where [?e :p/renamed ?v]] @conn)))
        (is (= aid (:db/id (d/entity @conn :p/renamed))))))))

(deftest reusing-a-renamed-attributes-old-name-is-not-served-from-cache
  (with-conn
    (fn [conn]
      (d/transact conn [{:db/ident :p/name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}])
      (let [aid (:db/id (d/entity @conn :p/name))
            q '[:find ?e ?v :where [?e :p/name ?v]]]
        (d/transact conn [{:db/id 1000 :p/name "Ann"}])
        (is (= #{[1000 "Ann"]} (d/q q @conn)))
        (d/transact conn [[:db/add aid :db/ident :p/renamed]])
        (is (= #{} (d/q q @conn)))
        (d/transact conn [{:db/ident :p/name :db/valueType :db.type/long
                           :db/cardinality :db.cardinality/one}])
        (is (not= aid (:db/id (d/entity @conn :p/name))))
        (is (= #{} (d/q q @conn))
            "the name now denotes a different, empty attribute")))))

(defn- tx-error [conn tx]
  (try (d/transact conn tx) nil (catch Exception e (root-message e))))

(deftest retracting-one-spec-value-keeps-the-rest
  (doseq [refs? [true false]]
    (testing (str ":attribute-refs? " refs?)
      (with-conn refs?
        (fn [conn]
          (d/transact conn [{:db/ident :a/x :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                            {:db/ident :a/y :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])
          (d/transact conn [{:db/ident :a/guard :db.entity/attrs [:a/x :a/y]
                             :db.entity/preds ['clojure.core/some? 'clojure.core/any?]}])
          (d/transact conn [[:db/retract [:db/ident :a/guard] :db.entity/attrs :a/y]
                            [:db/retract [:db/ident :a/guard] :db.entity/preds 'clojure.core/any?]])
          (let [spec (get (:schema @conn) :a/guard)]
            (is (= [:a/x] (vec (:db.entity/attrs spec))))
            (is (= '[clojure.core/some?] (vec (:db.entity/preds spec)))))
          (is (re-find #"missing attributes #\{:a/x\}"
                       (str (tx-error conn [{:a/y "q" :db/ensure :a/guard}])))
              "the remaining required attribute is still enforced"))))))

(deftest ensure-checks-the-entity-not-the-transaction
  (doseq [refs? [true false]]
    (testing (str ":attribute-refs? " refs?)
      (with-conn refs?
        (fn [conn]
          (d/transact conn [{:db/ident :a/x :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                            {:db/ident :a/y :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])
          (d/transact conn [{:db/ident :a/guard :db.entity/attrs [:a/x :a/y]}])
          (d/transact conn [{:db/id 5000 :a/x "1" :a/y "2" :db/ensure :a/guard}])
          (is (nil? (tx-error conn [{:db/id 5000 :a/x "3" :db/ensure :a/guard}]))
              "an attribute the entity already has satisfies the spec")
          (is (re-find #"missing attributes #\{:a/y\}"
                       (str (tx-error conn [[:db/retract 5000 :a/y "2"]
                                            {:db/id 5000 :a/x "4" :db/ensure :a/guard}])))
              "a retracted attribute does not"))))))

(deftest map-form-rename-onto-an-existing-ident
  (with-conn
    (fn [conn]
      (d/transact conn [{:db/ident :a/x :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                        {:db/ident :a/y :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])
      (is (= "Schema with attribute :a/y already exists"
             (tx-error conn [{:db/id (:db/id (d/entity @conn :a/x)) :db/ident :a/y}]))))))

(deftest a-database-without-entity-spec-attributes-says-why
  (with-conn
    (fn [conn]
      ;; A database created before :db.entity/* joined the system schema:
      ;; its stored ident map has no entry for them.
      (let [old-db (update @conn :ident-ref-map dissoc :db.entity/attrs :db.entity/preds)
            msg (try (d/db-with old-db [{:db/ident :a/guard :db.entity/attrs [:a/x]}]) nil
                     (catch Exception e (root-message e)))]
        (is (re-find #"predates entity specs" (str msg)))
        (is (re-find #":db.entity/attrs" (str msg)))
        (is (re-find #"export-db" (str msg)))))))

;; ---- review round: ensure after the transaction, renames, spec removal ----

(def ^:private guard-schema
  [{:db/ident :a/x :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :a/y :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :a/g :db.entity/attrs [:a/x :a/y]}])

(deftest ensure-checks-the-entity-the-transaction-leaves
  (doseq [refs? [true false]]
    (testing (str "attribute-refs " refs?)
      (with-conn refs?
        (fn [conn]
          (d/transact conn guard-schema)
          (let [e (get-in (d/transact conn [{:db/id -1 :a/x "x" :a/y "y"}]) [:tempids -1])]
            (testing "a later retraction in the same transaction is seen"
              (is (thrown? Exception
                           (d/transact conn [{:db/id e :a/x "xx" :db/ensure :a/g}
                                             [:db/retract e :a/y "y"]])))
              (is (= "y" (:a/y (d/pull @conn '[:a/y] e))) "nothing was committed")))
          (testing "a later assertion in the same transaction is seen too"
            (let [r (d/transact conn [{:db/id -1 :a/x "x" :db/ensure :a/g}
                                      [:db/add -1 :a/y "y"]])]
              (is (= "y" (:a/y (d/pull @conn '[:a/y] (get-in r [:tempids -1]))))))))))))

(deftest an-attribute-a-spec-requires-is-not-renamed-under-it
  (testing "a spec names its attributes by ident, and the old name does not
            survive as an alias through a restore"
    (with-conn
      (fn [conn]
        (d/transact conn guard-schema)
        (let [aid (:db/id (d/pull @conn '[:db/id] [:db/ident :a/x]))
              g (:db/id (d/pull @conn '[:db/id] [:db/ident :a/g]))]
          (is (re-find #"entity spec :a/g requires it"
                       (try (d/transact conn [[:db/add aid :db/ident :a/renamed]]) ""
                            (catch Exception e (root-message e)))))
          (testing "the spec is changed first, in the same transaction or before"
            (d/transact conn [[:db/retract g :db.entity/attrs :a/x]
                              [:db/add g :db.entity/attrs :a/renamed]
                              [:db/add aid :db/ident :a/renamed]])
            (is (some? (d/transact conn [{:db/id -1 :a/renamed "x" :a/y "y" :db/ensure :a/g}])))
            (is (thrown? Exception (d/transact conn [{:db/id -1 :a/y "y" :db/ensure :a/g}])))))))))

(deftest a-rename-may-not-change-the-attribute-in-the-same-transaction
  (with-conn
    (fn [conn]
      (d/transact conn [{:db/ident :p/name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}])
      (d/transact conn [{:p/name "duplicate"} {:p/name "duplicate"}])
      (let [aid (:db/id (d/pull @conn '[:db/id] [:db/ident :p/name]))]
        (doseq [[label tx] [["two maps" [{:db/id aid :db/ident :p/new}
                                         {:db/id aid :db/unique :db.unique/value}]]
                            ["vector then map" [[:db/add aid :db/ident :p/new]
                                                {:db/id aid :db/unique :db.unique/value}]]]]
          (is (thrown-with-msg? Exception #"in the same transaction"
                                (try (d/transact conn tx)
                                     (catch Exception e (throw (ex-info (root-message e) {})))))
              label))
        (testing "the rename alone is fine, and the change is then validated"
          (d/transact conn [{:db/id aid :db/ident :p/new}])
          (is (thrown? Exception (d/transact conn [{:db/id aid :db/unique :db.unique/value}]))
              "two entities hold the same value"))))))

(deftest spec-datoms-and-enforcement-agree-after-removal
  (doseq [refs? [true false]]
    (testing (str "attribute-refs " refs?)
      (testing "ident retracted, one value retracted, ident asserted again"
        (with-conn refs?
          (fn [conn]
            (d/transact conn guard-schema)
            (let [g (:db/id (d/pull @conn '[:db/id] [:db/ident :a/g]))]
              (d/transact conn [[:db/retract g :db/ident :a/g]])
              (d/transact conn [[:db/retract g :db.entity/attrs :a/y]])
              (d/transact conn [[:db/add g :db/ident :a/g2]])
              (is (= [:a/x] (:db.entity/attrs (d/pull @conn '[:db.entity/attrs] g))))
              (is (thrown? Exception (d/transact conn [{:db/id -1 :a/y "y" :db/ensure :a/g2}]))
                  ":a/x is still required")
              (is (some? (d/transact conn [{:db/id -1 :a/x "x" :db/ensure :a/g2}]))
                  ":a/y no longer is")))))
      (testing "purging one value"
        (with-conn refs?
          (fn [conn]
            (d/transact conn guard-schema)
            (let [g (:db/id (d/pull @conn '[:db/id] [:db/ident :a/g]))]
              (d/transact conn [[:db/purge g :db.entity/attrs :a/y]])
              (is (= [:a/x] (:db.entity/attrs (d/pull @conn '[:db.entity/attrs] g))))
              (is (some? (d/transact conn [{:db/id -1 :a/x "x" :db/ensure :a/g}]))
                  ":a/y no longer is required"))))))))

(deftest system-ids-are-part-of-the-format
  (let [ids (into {} (keep (fn [{:db/keys [id ident]}] (when ident [ident id]))) c/system-schema)
        ;; [:find ?i ?e :where [?e :db/ident ?i]] of an empty database, peer 1.0.7705
        datomic '{:db.part/db 0 :db/add 1 :db/retract 2 :db.part/tx 3 :db.part/user 4 :db/system-tx 7
                  :db.sys/partiallyIndexed 8 :db.sys/reId 9 :db/ident 10 :db.install/partition 11
                  :db.install/valueType 12 :db.install/attribute 13 :db.install/function 14
                  :db/excise 15 :db.excise/attrs 16 :db.excise/beforeT 17 :db.excise/before 18
                  :db.alter/attribute 19 :db.type/ref 20 :db.type/keyword 21 :db.type/long 22
                  :db.type/string 23 :db.type/boolean 24 :db.type/instant 25 :db.type/fn 26
                  :db.type/bytes 27 :db.cardinality/one 35 :db.cardinality/many 36 :db.unique/value 37
                  :db.unique/identity 38 :fressian/tag 39 :db/valueType 40 :db/cardinality 41
                  :db/unique 42 :db/isComponent 43 :db/index 44 :db/noHistory 45 :db/lang 46
                  :db/code 47 :db.lang/clojure 48 :db.lang/java 49 :db/txInstant 50 :db/fulltext 51
                  :db/fn 52 :db.bootstrap/part 53 :db/retractEntity 54 :db.fn/retractEntity 54
                  :db/cas 55 :db.fn/cas 55 :db.type/uuid 56 :db.type/double 57 :db.type/float 58
                  :db.type/uri 59 :db.type/bigint 60 :db.type/bigdec 61 :db/doc 62 :db.type/tuple 63
                  :db.type/symbol 64 :db/tupleType 65 :db/tupleTypes 66 :db/tupleAttrs 67
                  :db/ensure 68 :db.entity/attrs 69 :db.entity/preds 70 :db.attr/preds 71
                  :db.tuple/discontinued 72}
        ours (apply dissoc ids (keys datomic))]
    (is (= (count ids) (count (set (vals ids)))) "every id is used once")
    (is (= (select-keys datomic (keys ids)) (select-keys ids (keys datomic)))
        "an entity Datomic also has, has Datomic's id")
    (testing "Datahike's own ids never move"
      (is (= {:db.type/number 128 :db.type/float-array 129 :db.type/double-array 130
              :db.type/store-ref 131 :db.type/value 132
              :db.type/timestamp 133 :db.type/date 134
              :db.type/valueType 144 :db.type/cardinality 145 :db.type/unique 146
              :db.type.install/attribute 147
              :db/maxLength 160
              :db.valid/from 176 :db.valid/to 177
              :db.secondary/type 192 :db.secondary/attrs 193 :db.secondary/config 194
              :db.secondary/status 195 :db.secondary/building-since-tx 196 :db.secondary/only 197
              :dh.ref/db 208 :dh.ref/attr 209 :dh.ref/value 210 :dh.ref/temporal 211 :dh.ref/type 212}
             ours)))
    (with-conn
      (fn [conn]
        (d/transact conn [{:db/ident :p/name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])
        (is (= 2048 c/first-schema-id (:db/id (d/pull @conn [:db/id] [:db/ident :p/name])))
            "the user's schema starts above the reserved ids")))))

(deftest every-value-type-can-be-declared
  (is (every? c/system-entities (map sys-id ds/builtin-value-types)))
  (with-conn
    (fn [conn]
      (d/transact conn [{:db/ident :p/bytes :db/valueType :db.type/bytes :db/cardinality :db.cardinality/one}
                        {:db/ident :p/floats :db/valueType :db.type/float-array :db/cardinality :db.cardinality/one}
                        {:db/ident :p/doubles :db/valueType :db.type/double-array :db/cardinality :db.cardinality/one}])
      (d/transact conn [{:p/bytes (byte-array [1 2]) :p/floats (float-array [1 2]) :p/doubles (double-array [1 2])}])
      (is (= [[1 2] [1.0 2.0] [1.0 2.0]]
             (map vec (d/q '[:find [?b ?f ?d] :where [?e :p/bytes ?b] [?e :p/floats ?f] [?e :p/doubles ?d]] @conn)))))))

(deftest entity-zero-is-an-entity
  (with-conn
    (fn [conn]
      (let [db @conn
            ident (sys-id :db/ident)]
        (is (= 0 (sys-id :db.part/db)))
        (is (= {:db/ident :db.part/db} (d/pull db [:db/ident] 0)))
        (is (= :db.part/db (:db/ident (d/entity db 0))))
        (is (= [[0 ident :db.part/db]] (map (juxt :e :a :v) (d/datoms db :eavt 0))))
        (is (= :db.part/db (:v (first (d/seek-datoms db :eavt 0)))))
        (doseq [q '[[:find ?i . :in $ ?e :where [?e :db/ident ?i]]
                    [:find ?i . :in $ [?e ...] :where [?e :db/ident ?i]]]]
          (is (= :db.part/db (d/q q db (if (= '?e (nth q 5)) 0 [0])))))
        (is (= 0 (d/q '[:find ?e . :where [?e :db/ident :db.part/db]] db)))
        (d/transact conn [{:db/ident :p/part :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}])
        (d/transact conn [{:p/part 0} {:p/part :db.part/db}])
        (is (= 2 (count (d/q '[:find ?e :where [?e :p/part 0]] @conn))))
        (is (= #{[:db.part/db]}
               (d/q '[:find ?i :where [_ :p/part ?p] [?p :db/ident ?i]] @conn)))))))

(deftest init-db-knows-the-system-entities
  (let [config {:attribute-refs? true :schema-flexibility :write}
        empty (db/empty-db nil config)
        initialized (db/init-db [] nil config)]
    (doseq [k [:ident-ref-map :ref-ident-map :max-t :max-schema-id :system-entities]]
      (is (= (k empty) (k initialized)) (str k)))
    (is (= (map (juxt :e :a :v) (d/datoms empty :avet)) (map (juxt :e :a :v) (d/datoms initialized :avet))))))
