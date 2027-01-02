(ns datahike.test.query-resource-additional-test
  (:require
   #?(:clj [clojure.test :refer [deftest is testing]]
      :cljs [cljs.test :refer-macros [deftest is testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as q]
   [datahike.query.resource :as resource]))

(defn- failure-data [f]
  (try (f) nil
       (catch #?(:clj Exception :cljs :default) e
         (ex-data e))))

(deftest temporal-joins-preserve-snapshots-and-enforce-the-guard
  (let [before (d/db-with (db/empty-db {:value {:db/index true}}
                                       {:keep-history? true})
                          (for [e (range 17592186050001 17592186050006)] {:db/id e :value 1}))
        after (d/db-with before [[:db/add 17592186050001 :value 2]])
        old-pairs (set (for [a (range 17592186050001 17592186050006) b (range 17592186050001 17592186050006)] [a b 1]))
        current-pairs (conj (set (for [a (range 17592186050002 17592186050006) b (range 17592186050002 17592186050006)] [a b 1]))
                            [17592186050001 17592186050001 2])
        query '[:find ?a ?b ?v :where [?a :value ?v] [?b :value ?v]]]
    (doseq [legacy? [false true]
            [source expected] [[after current-pairs]
                               [(d/as-of after (:max-tx before)) old-pairs]
                               [(d/history after) (conj old-pairs [17592186050001 17592186050001 2])]]]
      (binding [q/*disable-planner* legacy?]
        (is (= expected (d/q query source)))
        (is (= expected (binding [resource/*max-intermediate-slots* 1000]
                          (d/q query source))))
        (is (= :query/intermediate-limit
               (:error (binding [resource/*max-intermediate-slots* 40]
                         (failure-data #(d/q query source))))))))))

(deftest indexed-recursive-join-expansion-is-guarded
  (let [parents (range 17592186050001 17592186050007)
        hub 17592186050020
        leaves (range 17592186050031 17592186050037)
        edges (concat (for [p parents] [:db/add p :edge hub])
                      (for [c leaves] [:db/add hub :edge c]))
        source (d/db-with (db/empty-db {:edge {:db/valueType :db.type/ref
                                               :db/cardinality :db.cardinality/many
                                               :db/index true}})
                          edges)
        rules '[[(reach ?a ?b) [?a :edge ?b]]
                [(reach ?a ?b) [?a :edge ?m] (reach ?m ?b)]]
        query '[:find ?a ?b :in $ % :where (reach ?a ?b)]
        expected (set (concat (for [p parents] [p hub])
                              (for [c leaves] [hub c])
                              (for [p parents c leaves] [p c])))]
    ;; Twelve initial edges fit the delta-driven shortcut's small-delta shape;
    ;; their next join expands into thirty-six parent/leaf pairs.
    (doseq [legacy? [false true]]
      (binding [q/*disable-planner* legacy?]
        (is (= expected (d/q query source rules)))
        (is (= expected (binding [resource/*max-intermediate-slots* 2000]
                          (d/q query source rules))))
        (is (= :query/intermediate-limit
               (:error (binding [resource/*max-intermediate-slots* 80]
                         (failure-data #(d/q query source rules))))))))))

(deftest guarded-fallback-keeps-optional-anti-and-pushed-predicates
  (let [source (d/db-with (db/empty-db {:tag {:db/cardinality :db.cardinality/many}}
                                       {:keep-history? true})
                          [{:db/id 17592186050001 :tag [1 2 4] :nick "one"}
                           {:db/id 17592186050002 :tag [1 3]}
                           {:db/id 17592186050003 :tag [1 2] :blocked true}])
        query '[:find ?e ?tag ?nick
                :where [?e :tag ?tag]
                [(get-else $ ?e :nick "none") ?nick]
                (not [?e :blocked true])
                [(< ?tag 3)]]
        expected #{[17592186050001 1 "one"] [17592186050001 2 "one"] [17592186050002 1 "none"]}]
    (doseq [legacy? [false true]
            source [source (d/history source)]]
      (binding [q/*disable-planner* legacy?]
        (is (= expected (d/q query source)))
        (is (= expected (binding [resource/*max-intermediate-slots* 1000]
                          (d/q query source))))))))

(deftest guarded-multi-source-joins-use-each-sources-values
  (let [left (d/db-with (db/empty-db {:bucket {:db/index true}})
                        (for [e (range 17592186050001 17592186050007)] {:db/id e :bucket :shared}))
        right (d/db-with (db/empty-db {:bucket {:db/index true}})
                         (concat (for [e (range 17592186050020 17592186050026)] {:db/id e :bucket :shared})
                                 [{:db/id 17592186050099 :bucket :other}]))
        query '[:find ?a ?b :in $left $right
                :where [$left ?a :bucket ?v] [$right ?b :bucket ?v]]
        expected (set (for [a (range 17592186050001 17592186050007) b (range 17592186050020 17592186050026)] [a b]))]
    (doseq [legacy? [false true]]
      (binding [q/*disable-planner* legacy?]
        (is (= expected (d/q query left right)))
        (is (= expected (binding [resource/*max-intermediate-slots* 2000]
                          (d/q query left right))))
        (is (= :query/intermediate-limit
               (:error (binding [resource/*max-intermediate-slots* 60]
                         (failure-data #(d/q query left right))))))))))

#?(:clj
   (defn ^{:datahike/cost 1000} expensive-identity [x] x))

#?(:clj
   (deftest cost-probes-do-not-materialize-unguarded-fused-products
     (let [source (d/db-with
                   (db/empty-db {:left {:db/cardinality :db.cardinality/many}
                                 :right {:db/cardinality :db.cardinality/many}})
                   [{:db/id 17592186050001 :left [1 2 3] :right [4 5 6]}])
           query '[:find ?l ?r ?copy
                   :in $ [?e ...]
                   :where [?e :left ?l] [?e :right ?r]
                   [(datahike.test.query-resource-additional-test/expensive-identity ?e) ?copy]]
           expected (set (for [l [1 2 3] r [4 5 6]] [l r 17592186050001]))
           probe-card (ns-resolve 'datahike.query.execute 'probe-card)
           fused-var (ns-resolve 'datahike.query.execute 'execute-fused-scan-rel)
           group {:op :entity-group :scan-op {:attr :left} :merge-ops [{:attr :right}]}]
       (testing "the cost probe declines fused materialization when the guard is active"
         (with-redefs-fn
           {fused-var (fn [_ _ _ _] [{:rels [{:tuples [[1] [2]]}]}])}
           (fn []
             (is (= 2 (probe-card source group {}))))))
       (binding [q/*disable-planner* false q/*query-result-cache?* false]
         (is (= expected (d/q query source [17592186050001])))
         (with-redefs-fn
           {fused-var (fn [& _]
                        (throw (ex-info "Unprotected fused materialization" {})))}
           (fn []
             (binding [resource/*max-intermediate-slots* 1000]
               (is (nil? (probe-card source group {})))
               (is (= expected (d/q query source [17592186050001]))))
             (binding [resource/*max-intermediate-slots* 20]
               (is (= :query/intermediate-limit
                      (:error (failure-data #(d/q query source [17592186050001]))))))))))))
