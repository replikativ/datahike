(ns datahike.test.gc-memory-test
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.index.interface :as idx]
            [datahike.versioning :as v]
            [datahike.writing :as writing]
            [konserve.core :as k]
            [superv.async :refer [<?? S]])
  (:import [java.util Date]
           [org.replikativ.persistent_sorted_set Branch PersistentSortedSet]))

(defn- with-memory [f]
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :schema-flexibility :read
             :keep-history? true
             :commit-graph? true
             :writer {:backend :self :writer-ownership :exclusive}}]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try (f conn cfg)
           (finally
             (d/release conn {:sync? true})
             (d/delete-database cfg))))))

(deftest collect-memory-history
  (with-memory
    (fn [conn cfg]
      (let [store (:store @conn)
            exists? #(k/exists? store % {:sync? true})
            collect! #(<?? S (d/gc-storage conn (Date. 0)))
            edit! (fn [branch values]
                    (v/branch! conn :db branch)
                    (let [own (d/connect (assoc cfg :branch branch))]
                      (try
                        (mapv (fn [value]
                                (d/transact own [{:n value}])
                                (d/commit-id @own))
                              values)
                        (finally (d/release own {:sync? true})))))]
        (d/transact conn [{:n 0}])
        (collect!)
        (let [base (d/commit-id @conn)
              [parent child] (edit! :work [1 2])
              [sibling] (edit! :discard [3])]
          (v/branch! conn child :review)
          (v/delete-branch! conn :work)
          (v/delete-branch! conn :discard)
          (is (every? exists? [child sibling :work :discard]))
          (collect!)
          (is (every? exists? [base parent child :review]))
          (is (not-any? exists? [sibling :work :discard]))
          (is (= #{0 1 2} (set (d/q '[:find [?n ...] :where [_ :n ?n]] (v/branch-as-db conn :review)))))
          (v/delete-branch! conn :review)
          (collect!)
          (is (not-any? exists? [parent child :review]))
          (is (= [0] (d/q '[:find [?n ...] :where [_ :n ?n]] (v/commit-as-db conn base)))))))))

(deftest resident-root-with-stored-children
  (with-memory
    (fn [conn _]
      ;; A built tree can have stored nodes. Editing it replaces only one
      ;; path, so a root with no address can still name durable children.
      (let [before (d/db-with @conn (mapv #(hash-map :n %) (range 1500)))
            store (:store before)
            _ (idx/-flush (:eavt before) :memory)
            _ (writing/flush-pending-nodes! store true)
            mixed (:eavt (d/db-with before [{:n 1500}]))
            ^Branch root (.root ^PersistentSortedSet mixed)
            anchors (set (keep identity (.addresses root)))]
        (is (seq anchors))
        (is (= anchors (idx/-mark mixed)))
        (testing "detached roots still refuse marking"
          (is (thrown-with-msg? Exception #"flushed before marking"
                                (idx/-mark (idx/with-storage :datahike.index/persistent-set mixed nil)))))
        (testing "a missing stored child aborts marking even with a warm cache"
          (k/dissoc store (first anchors) {:sync? true})
          (is (thrown-with-msg? Exception #"Node not found"
                                (idx/-mark mixed))))))))
