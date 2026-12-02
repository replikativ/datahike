(ns datahike.test.query-ident-input-test
  "An ident passed through :in names an entity where a pattern expects one,
   as in Datomic: in the entity and tx positions and in a ref attribute's value
   position. Elsewhere it stays a keyword. Each case runs on both engines; the
   expected answers were checked against Datomic peer 1.0.7705 (#75)."
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [deftest is testing]]
      :clj  [clojure.test :as t :refer [deftest is testing]])
   [datahike.api :as d]
   [datahike.query :as dq]))

(defn- conn-with [cfg]
  (let [cfg (merge {:store {:backend :memory :id (random-uuid)}
                    :schema-flexibility :write}
                   cfg)]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (d/transact conn [{:db/ident :ident :db/valueType :db.type/ref
                         :db/cardinality :db.cardinality/one}
                        {:db/ident :tag :db/valueType :db.type/keyword
                         :db/cardinality :db.cardinality/one}
                        {:db/ident :parent :db/valueType :db.type/ref
                         :db/cardinality :db.cardinality/one}
                        {:db/ident :an/ident}
                        {:db/ident :other/ident}])
      (d/transact conn [{:db/id -1 :ident :an/ident :tag :an/ident}
                        {:db/id -2 :ident :an/ident :tag :x :parent -1}
                        {:db/id -3 :ident :other/ident :tag :an/ident :parent -2}])
      conn)))

(defn- answers [query & args]
  (let [run (fn [planner?]
              (binding [dq/*disable-planner* (not planner?)
                        dq/*query-result-cache?* false]
                (apply d/q query args)))]
    {:planner (run true) :base (run false)}))

(defn- same [x] {:planner x :base x})

(deftest ident-inputs-name-entities
  (doseq [refs? [false true]]
    (testing (str ":attribute-refs? " refs?)
      (let [db @(conn-with {:attribute-refs? refs?})
            ent (fn [tag-ident] (d/q '[:find ?e . :in $ ?i ?t
                                       :where [?e :ident ?i] [?e :tag ?t]]
                                     db [:db/ident tag-ident] :x))
            by-ident (into #{} (map vector)
                           (d/q '[:find [?e ...] :where [?e :ident :an/ident]] db))]
        (is (= 2 (count by-ident)) "the literal form, for reference")
        (is (some? (ent :an/ident)))

        (testing "in a ref attribute's value position"
          (is (= (same by-ident)
                 (answers '[:find ?e :in $ ?i :where [?e :ident ?i]] db :an/ident)))
          (is (= (same (into by-ident (d/q '[:find ?e :where [?e :ident :other/ident]] db)))
                 (answers '[:find ?e :in $ [?i ...] :where [?e :ident ?i]]
                          db [:an/ident :other/ident])))
          (is (= (same by-ident)
                 (answers '[:find ?e :in $ [[?i]] :where [?e :ident ?i]] db [[:an/ident]]))))

        (testing "the variable keeps the keyword the caller passed"
          (is (= (same #{[:an/ident]})
                 (answers '[:find ?i :in $ ?i :where [?e :ident ?i]] db :an/ident))))

        (testing "in entity position"
          (is (= (same #{[:an/ident]})
                 (answers '[:find ?a :in $ ?i :where [?i :db/ident ?a]] db :an/ident))))

        (testing "a lookup ref input still resolves"
          (is (= (same by-ident)
                 (answers '[:find ?e :in $ ?i :where [?e :ident ?i]] db [:db/ident :an/ident]))))

        (testing "a keyword attribute's value stays a keyword"
          (is (= (same (into #{} (map vector)
                             (d/q '[:find [?e ...] :where [?e :tag :an/ident]] db)))
                 (answers '[:find ?e :in $ ?i :where [?e :tag ?i]] db :an/ident))))

        (testing "a predicate sees the keyword, not the entity"
          (is (= (same #{})
                 (answers '[:find ?e :in $ ?i :where [?e :ident ?v] [(= ?v ?i)]]
                          db :an/ident))))

        (testing "one input used as an entity and as a keyword value"
          ;; per pattern: :ident resolves it, :tag compares the keyword
          (is (= (same #{[(d/q '[:find ?e . :where [?e :ident :an/ident] [?e :tag :an/ident]] db)]})
                 (answers '[:find ?e :in $ ?i :where [?e :ident ?i] [?e :tag ?i]]
                          db :an/ident))))

        (testing "through a rule"
          (is (= (same by-ident)
                 (answers '[:find ?e :in $ % ?i :where (r ?e ?i)]
                          db '[[(r ?e ?i) [?e :ident ?i]]] :an/ident))))

        (testing "through a recursive rule, whatever the keyword's role"
          ;; the use analysis followed the recursion without end
          (let [rules '[[(r ?e ?t) [?e :tag ?t]]
                        [(r ?e ?t) [?e :parent ?x] (r ?x ?t)]
                        [(anc ?a ?b) [?a :ident ?b]]
                        [(anc ?a ?b) [?a :parent ?x] (anc ?x ?b)]]]
            (is (apply = (vals (answers '[:find ?e :in $ % ?t :where (r ?e ?t)] db rules :x))))
            ;; the third entity's parent chain reaches :an/ident (Datomic: all three)
            (is (= (same (into by-ident (d/q '[:find ?e :where [?e :ident :other/ident]] db)))
                   (answers '[:find ?e :in $ % ?b :where (anc ?e ?b)] db rules :an/ident)))))

        (testing "an attribute the planner cannot read off the pattern"
          (is (= (same by-ident)
                 (answers '[:find ?e :in $ ?a ?i :where [?e ?a ?i]] db :ident :an/ident)))
          (is (= (same (into #{} (map vector)
                             (d/q '[:find [?e ...] :where [?e :tag :an/ident]] db)))
                 (answers '[:find ?e :in $ ?a ?i :where [?e ?a ?i]] db :tag :an/ident)))
          (let [aid (:db/id (d/entity db :ident))]
            (when refs?
              (is (= (same by-ident)
                     (answers [:find '?e :in '$ '?i :where ['?e aid '?i]] db :an/ident))))))

        (testing "on another source"
          (is (= (same by-ident)
                 (answers '[:find ?e :in $ $2 ?i :where [$2 ?e :ident ?i]] db db :an/ident))))

        (testing "two inputs naming the same entity keep their own rows"
          (let [aid (d/q '[:find ?a . :where [?a :db/ident :an/ident]] db)
                rows (fn [i] (into #{} (map (fn [[e]] [i e])) by-ident))]
            (is (= (same (into (rows :an/ident) (rows aid)))
                   (answers '[:find ?i ?e :in $ [?i ...] :where [?e :ident ?i]]
                            db [:an/ident aid])))
            (is (= (same (into (rows :an/ident) (rows [:db/ident :an/ident])))
                   (answers '[:find ?i ?e :in $ [?i ...] :where [?e :ident ?i]]
                            db [:an/ident [:db/ident :an/ident]])))))

        (testing "an ident that names nothing matches nothing"
          (is (= (same #{})
                 (answers '[:find ?e :in $ ?i :where [?e :ident ?i]] db :no/such))))))))

(deftest nil-scalar-input-matches-nothing
  ;; #1111: a nil :in value was treated as unbound, so a lookup by a nil id
  ;; matched every entity.
  (let [db @(conn-with {})]
    (is (= (same #{})
           (answers '[:find ?e :in $ ?i :where [?e :ident ?i]] db nil)))
    (is (= (same #{})
           (answers '[:find ?e :in $ ?id :where [?e :tag ?t] [(identity ?id) ?e]] db nil)))))
