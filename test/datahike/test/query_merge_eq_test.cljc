(ns datahike.test.query-merge-eq-test
  "Regression tests for equality obligations between fused merge positions.

   A fused entity-group is one scan clause plus N merge clauses on the same
   entity var. A free variable that occurs in more than one value/tx position
   of that group is a self-join CONSTRAINT, not N independent bindings. The
   engine used to represent only ONE such obligation — 'this merge's v equals
   the SCAN's v' — so two merges sharing a variable were never compared with
   each other and each projected its own value.

   Every expectation below is hand-computed from the fixture data, not taken
   from either engine."
  (:require
   #?(:clj [clojure.test :refer [is testing]]
      :cljs [cljs.test :refer-macros [is testing]])
   [clojure.core.async :refer [<!]]
   [datahike.test.async #?(:clj :refer :cljs :refer-macros) [deftest-async]]
   [datahike.test.read-parity :refer [check-reads]]
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as q]))

(defn- planned
  "Run `query` with the planner pinned ON."
  [query db & args]
  (binding [q/*disable-planner* false]
    (apply d/q query db args)))

;; ---------------------------------------------------------------------------
;; Fixture A — two card-many ref attributes.
;;
;;   1 :e [2 3]  :f [3]
;;   2 :e [1]    :f [1 4]
;;   3 :e [4]
;;   4 :e [4]    :f [2]

(def ^:private schema-a
  {:e {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
   :f {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}})

(defn- db-a []
  (d/db-with (db/empty-db schema-a)
             [{:db/id 17592186050001 :e [17592186050002 17592186050003] :f [17592186050003]}
              {:db/id 17592186050002 :e [17592186050001] :f [17592186050001 17592186050004]}
              {:db/id 17592186050003 :e [17592186050004]}
              {:db/id 17592186050004 :e [17592186050004] :f [17592186050002]}]))

;; [?a :e ?b] [?a :f ?b] [?a :f ?c]
;;   ?a=1: :e {2,3} ∩ :f {3} => ?b=3;  ?c ∈ :f {3}         => [1 3 3]
;;   ?a=2: :e {1}   ∩ :f {1,4} => ?b=1; ?c ∈ :f {1,4}      => [2 1 1] [2 1 4]
;;   ?a=3: no :f                                            => none
;;   ?a=4: :e {4}   ∩ :f {2} = {}                           => none
(def ^:private expected-a #{[17592186050001 17592186050003 17592186050003] [17592186050002 17592186050001 17592186050001] [17592186050002 17592186050001 17592186050004]})

(deftest-async test-two-merges-share-a-value-var
  (testing "the shared ?b must be equal in BOTH merge clauses, on every fused path"
    (let [db (db-a)]
      (is (= (into {} (map (fn [t] [t 4])) expected-a)
             (frequencies
              (planned '[:find ?a ?b ?c
                         :with ?d
                         :where [?a :e ?b] [?a :f ?b] [?a :f ?c] [?d :e ?d2]]
                       db)))
          ":with path — each answer once per the 4 ?d/?d2 witnesses")

      ;; per ?a/?b group: ?a=1 has one ?c (3); ?a=2 has two (1 and 4)
      (is (= #{[17592186050001 17592186050003 1] [17592186050002 17592186050001 2]}
             (set (planned '[:find ?a ?b (count ?c)
                             :where [?a :e ?b] [?a :f ?b] [?a :f ?c]]
                           db)))
          "columnar aggregate path")

      (is (= #{[{:db/id 17592186050001} 17592186050003 17592186050003] [{:db/id 17592186050002} 17592186050001 17592186050001] [{:db/id 17592186050002} 17592186050001 17592186050004]}
             (set (planned '[:find (pull ?a [:db/id]) ?b ?c
                             :where [?a :e ?b] [?a :f ?b] [?a :f ?c]]
                           db)))
          "pull path")

      (let [cases [['[:find ?a ?b ?c :where [?a :e ?b] [?a :f ?b] [?a :f ?c]] expected-a]
                   ;; Relation path driven by bound entities.
                   ['[:find ?a ?b ?c :in $ [?a ...] :where [?a :e ?b] [?a :f ?b] [?a :f ?c]]
                    expected-a [17592186050001 17592186050002 17592186050003 17592186050004]]
                   ;; Per-cursor anti-merge.
                   ['[:find ?a ?b ?c :where [?a :e ?b] [?a :f ?b] [?a :f ?c] (not [?a :e 99])] expected-a]
                   ['[:find ?a ?b ?c :where [?a :e ?b] [?a :f ?b] [?a :f ?c] [(identity ?a) ?z]] expected-a]]]
        (binding [q/*disable-planner* false]
          (is (true? (<! (check-reads db cases)))))))))

;; ---------------------------------------------------------------------------
;; Fixture B — card-one attributes, exercising the sorted-merge path.
;;
;;   1 :p 1 :q 1 :r 1 :s 5
;;   2 :p 1 :q 2 :r 1 :s 6
;;   3 :p 2 :q 2 :r 2 :s 7
;;   4 :p 3 :q 3 :r 4 :s 8

(def ^:private schema-b {:p {} :q {} :r {} :s {}})

(defn- db-b []
  (d/db-with (db/empty-db schema-b)
             [{:db/id 17592186050001 :p 1 :q 1 :r 1 :s 5}
              {:db/id 17592186050002 :p 1 :q 2 :r 1 :s 6}
              {:db/id 17592186050003 :p 2 :q 2 :r 2 :s 7}
              {:db/id 17592186050004 :p 3 :q 3 :r 4 :s 8}]))

(deftest-async test-card-one-merges-share-a-value-var
  (let [cases [;; Two merges share ?x. Only entity 2 has different :p and :q.
               ['[:find ?a ?x ?y :where [?a :p ?x] [?a :q ?x] [?a :r ?y]]
                #{[17592186050001 1 1] [17592186050003 2 2] [17592186050004 3 4]}]
               ;; All three clauses share ?x. Entity 4 now drops out.
               ['[:find ?a ?x :where [?a :p ?x] [?a :q ?x] [?a :r ?x]] #{[17592186050001 1] [17592186050003 2]}]
               ['[:find ?a ?x :where [?a :p ?x] [?a :r ?x]] #{[17592186050001 1] [17592186050002 1] [17592186050003 2]}]
               ;; No shared value column.
               ['[:find ?a ?x ?y ?z :where [?a :p ?x] [?a :q ?y] [?a :s ?z]]
                #{[17592186050001 1 1 5] [17592186050002 1 2 6] [17592186050003 2 2 7] [17592186050004 3 3 8]}]]]
    (binding [q/*disable-planner* false]
      (is (true? (<! (check-reads (db-b) cases)))))))

;; ---------------------------------------------------------------------------
;; Fixture C — two transactions, so tx vars actually differ.
;;
;;   tx1: 1 :e 2, 1 :f 2, 1 :g 2 | 2 :e 3, 2 :f 4, 2 :g 3
;;   tx2: 1 :e 5                 | 2 :f 5, 2 :g 5

(def ^:private schema-c
  {:e {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
   :f {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
   :g {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}})

(defn- db-c []
  (-> (db/empty-db schema-c)
      (d/db-with [{:db/id 17592186050001 :e [17592186050002] :f [17592186050002] :g [17592186050002]}
                  {:db/id 17592186050002 :e [17592186050003] :f [17592186050004] :g [17592186050003]}])
      (d/db-with [{:db/id 17592186050001 :e [17592186050005]}
                  {:db/id 17592186050002 :f [17592186050005] :g [17592186050005]}])))

(deftest-async test-two-merges-share-a-tx-var
  (let [cases [;; Only the tx1 pair survives when the ground :g drives the scan.
               ['[:find ?a ?b ?c :where [?a :g 17592186050002] [?a :e ?b ?t] [?a :f ?c ?t]] #{[17592186050001 17592186050002 17592186050002]}]
               ['[:find ?a ?b ?c :where [?a :e ?b ?t] [?a :f ?c ?t]] #{[17592186050001 17592186050002 17592186050002] [17592186050002 17592186050003 17592186050004]}]
               ;; No :f value equals a transaction id.
               ['[:find ?a ?b ?t :where [?a :e ?b ?t] [?a :g ?d] [?a :f ?t]] #{}]]]
    (binding [q/*disable-planner* false]
      (is (true? (<! (check-reads (db-c) cases)))))))

;; ---------------------------------------------------------------------------
;; Column alignment in the relation path.

(deftest-async test-relation-path-column-alignment
  (testing "a duplicate merge var must not consume an output column"
    ;; execute-fused-scan-rel appended a tuple column for EVERY merge with a
    ;; free value var, but out-attrs only allocated one for NEW vars — so the
    ;; column of every var introduced after a repeated one was off by one, and
    ;; ?y read ?x's value.
    ;;   :p = :q holds for 1, 3, 4 (see fixture B); add card-many :e so a
    ;;   third, later merge introduces a fresh var.
    (let [schema (assoc schema-b :e {:db/valueType :db.type/ref
                                     :db/cardinality :db.cardinality/many})
          db (d/db-with (db/empty-db schema)
                        [{:db/id 17592186050001 :p 1 :q 1 :r 1 :s 5 :e [17592186050002 17592186050003]}
                         {:db/id 17592186050002 :p 1 :q 2 :r 1 :s 6 :e [17592186050001]}
                         {:db/id 17592186050003 :p 2 :q 2 :r 2 :s 7 :e [17592186050004]}
                         {:db/id 17592186050004 :p 3 :q 3 :r 4 :s 8 :e [17592186050004]}])]
      (binding [q/*disable-planner* false]
        (let [cases [['[:find ?a ?x ?y ?z :in $ [?a ...]
                        :where [?a :p ?x] [?a :q ?x] [?a :s ?z] [?a :e ?y]]
                      #{[17592186050001 1 17592186050002 5] [17592186050001 1 17592186050003 5] [17592186050003 2 17592186050004 7] [17592186050004 3 17592186050004 8]} [17592186050001 17592186050002 17592186050003 17592186050004]]]]
          (is (true? (<! (check-reads db cases)))
              "?y must be an :e ref (2/3/4), never a copy of ?x"))))))

(deftest-async test-repeated-attribute-in-one-entity-group
  ;; `execute-sorted-merge` walks a group's merges in ATTRIBUTE order, advancing
  ;; one cursor per attribute. Two clauses on the SAME attribute therefore
  ;; collapse onto one cursor and the group yields nothing — silently, and only
  ;; for card-one attributes (a card-many group never takes that path).
  ;;
  ;; Such a group now takes the declaration-order :per-cursor-merge path, where
  ;; every clause has its own cursor. Expectations are hand-derived from the
  ;; data, not taken from the other engine.
  (let [db (d/db-with (db/empty-db {:p {:db/valueType :db.type/ref
                                        :db/cardinality :db.cardinality/one}
                                    :qq {:db/valueType :db.type/ref
                                         :db/cardinality :db.cardinality/one}})
                      [{:db/id 17592186050001 :p 17592186050001 :qq 17592186050002}      ;; 1 :p points at itself
                       {:db/id 17592186050002 :p 17592186050003 :qq 17592186050001}
                       {:db/id 17592186050003 :p 17592186050004 :qq 17592186050002}
                       {:db/id 17592186050004 :p 17592186050004 :qq 17592186050004}])]   ;; 4 :p and :qq both 4

    (let [cases [;; Only entity 4 has the same :p and :qq.
                 ['[:find ?a ?x ?y :where [?a :p ?x] [?a :p ?y] [?a :qq ?x]] #{[17592186050004 17592186050004 17592186050004]}]
                 ['[:find ?a ?x ?y ?z :where [?a :p ?x] [?a :p ?y] [?a :p ?z]]
                  #{[17592186050001 17592186050001 17592186050001 17592186050001] [17592186050002 17592186050003 17592186050003 17592186050003] [17592186050003 17592186050004 17592186050004 17592186050004] [17592186050004 17592186050004 17592186050004 17592186050004]}]
                 ['[:find ?a ?x :where [?a :p 17592186050004] [?a :p ?x]] #{[17592186050003 17592186050004] [17592186050004 17592186050004]}]
                 ['[:find ?a :where [?a :p 17592186050004] [?a :p 17592186050001]] #{}]
                 ['[:find ?a ?x ?y :where [?a :p ?x] [?a :qq ?y]]
                  #{[17592186050001 17592186050001 17592186050002] [17592186050002 17592186050003 17592186050001] [17592186050003 17592186050004 17592186050002] [17592186050004 17592186050004 17592186050004]}]]]
      (is (true? (<! (check-reads db cases)))))))
