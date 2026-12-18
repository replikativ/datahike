(ns datahike.test.cardinality-history-test
  "History stays complete across a :db.cardinality/many → one change.

   Card-one assertions enter the temporal index when they are made; card-many
   assertions only when they are retracted. A value asserted while the attribute
   was card-many and overwritten after it became card-one used to lose its
   ASSERTION from history: only the retraction was recorded, so `d/history`
   held a retraction of a fact it never asserted, and an export/import round
   trip of such a database failed verification.

   (`as-of` across such a change is a separate matter: it assembles card-one
   groups by the CURRENT schema, so a view of the card-many era misreads it.
   Not covered here.)"
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.test.utils :as utils]))

(defn- cfg [attribute-refs?]
  {:store {:backend :memory :id (java.util.UUID/randomUUID)}
   :keep-history? true
   :schema-flexibility :write
   :attribute-refs? attribute-refs?})

(defn- teardown [conn]
  (let [cfg (:config @conn)] (d/release conn) (d/delete-database cfg)))

(defn- tag-history
  "`[v added]` for every `:tag` datom in history, tx-independent."
  [db]
  (let [h (d/history db)]
    (set (for [dm (d/datoms h :aevt :tag)] [(:v dm) (:added dm)]))))

(def ^:private schema
  [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}
   {:db/ident :tag :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}])

(deftest many-to-one-keeps-the-overwritten-assertion
  (doseq [attribute-refs? [false true]
          indexed? [false true]
          same-tx? [false true]]
    (testing (str ":attribute-refs? " attribute-refs? ", :db/index " indexed?
                  ", change and overwrite in one tx " same-tx?)
      (let [conn (utils/setup-db (cfg attribute-refs?))]
        (try
          (d/transact conn (cond-> schema indexed? (assoc-in [1 :db/index] true)))
          (let [created (:max-tx (:db-after (d/transact conn [{:name "a" :tag [:x :y]}])))
                removed (:max-tx (:db-after (d/transact conn [[:db/retract [:name "a"] :tag :y]])))
                change {:db/id :tag :db/cardinality :db.cardinality/one}
                overwrite {:name "a" :tag :z}
                _ (when-not same-tx? (d/transact conn [change]))
                replaced (:max-tx (:db-after (d/transact conn (if same-tx? [change overwrite] [overwrite]))))
                expected (frequencies [[:x created true] [:y created true] [:y removed false]
                                       [:x replaced false] [:z replaced true]])
                h (d/history @conn)]
            (doseq [datoms (cond-> [(d/datoms h :aevt :tag)
                                    (d/datoms h :eavt (:db/id (d/entity @conn [:name "a"])) :tag)]
                             indexed? (conj (d/datoms h :avet :tag)))]
              (is (= expected (frequencies (map (juxt :v :tx :added) datoms)))))
            (is (= #{[:z]} (d/q '[:find ?t :where [_ :tag ?t]] @conn))))
          (finally (teardown conn)))))))

(deftest one-to-many-and-back-is-unaffected
  (testing "a card-one value, the change to many, and back: history unchanged in shape"
    (let [conn (utils/setup-db (cfg false))]
      (try
        (d/transact conn (assoc-in schema [1 :db/cardinality] :db.cardinality/one))
        (d/transact conn [{:name "a" :tag :x}])
        (d/transact conn [{:db/id :tag :db/cardinality :db.cardinality/many}])
        (d/transact conn [[:db/retract [:name "a"] :tag :x] {:name "a" :tag :y}])
        (d/transact conn [{:db/id :tag :db/cardinality :db.cardinality/one}])
        (d/transact conn [{:name "a" :tag :w}])
        (is (= #{[:x true] [:x false] [:y true] [:y false] [:w true]} (tag-history @conn)))
        (finally (teardown conn))))))
