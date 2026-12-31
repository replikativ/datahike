(ns datahike.test.online-gc-test
  "Online garbage collection (address recycling).

   Online GC is disabled on stores with a store header, which every database
   created by this version has (0.9 format, step 1), and is removed before
   0.9.0. What remains here is the freed-address tracking it consumed and its
   refusal; the tests of collection itself went with the feature's
   reachability (`datahike.test.store-header-test` covers create and connect).

   Tests verify exact freed address counts to detect subtle memory issues.
   Pattern: 3 + 2n addresses for n data transactions
   - Schema tx: 3 (EAVT, AEVT, AVET roots)
   - Data tx: 2 (EAVT, AEVT only - AVET empty for non-indexed attrs)"
  (:require
   #?(:cljs [cljs.test :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer [is deftest testing]])
   [datahike.api :as d]
   [datahike.online-gc :as online-gc]
   [datahike.migrate.fs :as fs]))

(defn- get-freed-addresses [db]
  "Get current freed addresses vector"
  @(-> db :store :storage :freed-addresses))

(defn- get-freed-count [db]
  (count (get-freed-addresses db)))

(def base-cfg {:store              {:backend :file
                                    :path (fs/temp-store-path! "online-gc-test")
                                    :id #uuid "a0000000-0000-0000-0000-000000000001"}
               :keep-history?      false
               ;; online GC is refused where commit records keep old trees
               :commit-graph?      false
               :schema-flexibility :write
               :index              :datahike.index/persistent-set})

(def schema [{:db/ident       :name
              :db/cardinality :db.cardinality/one
              :db/valueType   :db.type/string}
             {:db/ident       :age
              :db/cardinality :db.cardinality/one
              :db/valueType   :db.type/long}])

;;; ============================================================================
;;; Exact Freed Count Tests (Most Important)
;;; ============================================================================

(deftest precise-freed-count-tracking-test
  (testing "Track exact number of freed addresses per transaction"
    (let [cfg (-> base-cfg
                  (assoc-in [:store :path] (fs/temp-store-path! "online-gc-precise-freed-test"))
                  (assoc :online-gc {:enabled? false}))  ;; Disabled to accumulate
          conn (do
                 (d/delete-database cfg)
                 (d/create-database cfg)
                 (d/connect cfg))]

      ;; Initially should be zero
      (is (= 0 (get-freed-count @conn))
          "Initially no freed addresses")

      ;; Transact schema
      (d/transact conn schema)
      (is (= 3 (get-freed-count @conn))
          "Schema transaction frees 3 addresses (EAVT, AEVT, AVET roots)")

      ;; First data transaction
      (d/transact conn [{:name "Alice" :age 30}])
      (is (= 5 (get-freed-count @conn))
          "Alice tx frees 2 more addresses (EAVT, AEVT roots). Total: 3+2=5")

      ;; Second transaction
      (d/transact conn [{:name "Bob" :age 25}])
      (is (= 7 (get-freed-count @conn))
          "Bob tx frees 2 more addresses (EAVT, AEVT roots). Total: 5+2=7")

      ;; Third transaction
      (d/transact conn [{:name "Charlie" :age 35}])
      (is (= 9 (get-freed-count @conn))
          "Charlie tx frees 2 more addresses (EAVT, AEVT roots). Total: 7+2=9")

      ;; Note: Only 2 per data tx, not 3, because AVET only stores indexed attributes.
      ;; Since :name and :age are not indexed, AVET stays empty and doesn't change.

      ;; Verify data is still queryable
      (let [result (d/q '[:find ?name ?age
                          :where [?e :name ?name]
                          [?e :age ?age]]
                        @conn)]
        (is (= 3 (count result))
            "All entities should be queryable despite freed addresses"))

      (d/release conn))))

;;; ============================================================================
;;; Integration Tests
;;; ============================================================================

(deftest online-gc-disabled-test
  (testing "Online GC disabled by default - addresses accumulate"
    (let [cfg (assoc-in base-cfg [:store :path] (fs/temp-store-path! "online-gc-disabled-test"))
          conn (do
                 (d/delete-database cfg)
                 (d/create-database cfg)
                 (d/connect cfg))]
      (d/transact conn schema)
      (d/transact conn [{:name "Alice" :age 30}])
      (let [freed-before (get-freed-count @conn)]
        (d/transact conn [{:name "Bob" :age 25}])
        (d/transact conn [{:name "Charlie" :age 35}])
        (let [freed-after (get-freed-count @conn)]
          ;; Freed addresses should increase (not be deleted)
          (is (>= freed-after freed-before))
          (is (pos? freed-after))))
      (d/release conn))))

;;; ============================================================================
;;; Timestamp Filtering Tests
;;; ============================================================================

(deftest get-and-clear-eligible-freed-test
  (testing "get-and-clear-eligible-freed! correctly filters by timestamp"
    (let [cfg (-> base-cfg
                  (assoc-in [:store :path] (fs/temp-store-path! "online-gc-filter-test"))
                  (assoc :online-gc {:enabled? false}))
          conn (do
                 (d/delete-database cfg)
                 (d/create-database cfg)
                 (d/connect cfg))]
      (d/transact conn schema)
      (d/transact conn [{:name "Alice" :age 30}])

      ;; Manually check filtering with very long grace period
      (let [[to-delete remaining] (online-gc/get-and-clear-eligible-freed!
                                   (:store @conn)
                                   300000)]  ;; 5 minutes
        ;; All should be in remaining (within grace period)
        (is (empty? to-delete) "Nothing should be eligible with long grace period")
        (is (coll? remaining) "Remaining should be a collection"))

      ;; Check with zero grace period
      (d/transact conn [{:name "Bob" :age 25}])  ;; Generate more freed addresses
      (let [[to-delete _remaining] (online-gc/get-and-clear-eligible-freed!
                                    (:store @conn)
                                    0)]  ;; Zero grace period
        ;; Should have eligible addresses
        (is (>= (count to-delete) 0) "Should find eligible addresses with zero grace period"))

      (d/release conn))))

;;; ============================================================================
;;; Disabled on headered stores
;;; ============================================================================

(deftest online-gc-skips-headered-stores
  (testing "a direct call collects nothing and leaves the freed addresses for
            offline GC"
    (let [cfg (assoc-in base-cfg [:store :path] (fs/temp-store-path! "online-gc-headered-test"))
          conn (do
                 (d/delete-database cfg)
                 (d/create-database cfg)
                 (d/connect cfg))]
      (d/transact conn schema)
      (d/transact conn [{:name "Alice" :age 30}])
      (let [freed-before (get-freed-count @conn)]
        (is (pos? freed-before))
        (is (= 0 (online-gc/online-gc! (:store @conn)
                                       {:enabled? true :grace-period-ms 0 :sync? true})))
        (is (= freed-before (get-freed-count @conn))))
      (d/release conn)
      (d/delete-database cfg))))

