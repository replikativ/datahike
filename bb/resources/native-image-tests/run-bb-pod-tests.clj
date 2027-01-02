#!/usr/bin/env bb

(require '[babashka.pods :as pods]
         '[babashka.fs :as fs]
         '[clojure.test :refer [run-tests deftest testing is]])
(import '[java.util Date])

;; native-image appends .exe on Windows; the rest of the tree spells it dthk.
;; Same lookup as tools.test/cli-binary.
(pods/load-pod (or (first (filter fs/exists? ["./dthk" "./dthk.exe"]))
                   (throw (ex-info "No dthk binary; run 'bb ni-cli' first." {}))))

(require '[datahike.pod :as d])

(def config {:keep-history? true,
             :search-cache-size 10000,
             :index :datahike.index/persistent-set,
             :store {:id #uuid "550e8400-e29b-41d4-a716-446655440763", :backend :memory :scope "test.datahike.io"},
             :store-cache-size 1000,
             :writer {:backend :self},
             :crypto-hash? false,
             :schema-mode :open,
             :branch :main})

;; Transactions and entities take their numbers from one counter.
(defn tx [t] (+ 13194139533312 t))
(defn user [t] (+ 17592186044416 t))

(deftest pod-workflow

  (testing "delete-database"
    (is (= nil
           (d/delete-database config))))

  (testing "create-database"
    (is (= {:keep-history? true
            :search-cache-size 10000
            :index :datahike.index/persistent-set
            :store {:id #uuid "550e8400-e29b-41d4-a716-446655440763", :backend :memory :scope "test.datahike.io"}
            :store-cache-size 1000
            :attribute-refs? true
            ;; `normalize-writer-config` (datahike#977) stamps the ownership a
            ;; self writer runs with — :shared, the fenced default — into every
            ;; config it returns, so the pod reports it too.
            :writer {:backend :self :writer-ownership :shared}
            :crypto-hash? false
            :schema-mode :open
            :schema-flexibility :read
            :branch :main}
           ;; without what depends on the defaults
           (dissoc (d/create-database config)
                   :commit-graph? :index-config :max-string-length :max-bytes-length
                   :max-tuple-string-length :max-float-array-length :max-double-array-length))))

  (testing "database-exists?"
    (is (= true
           (d/database-exists? config))))

  (let [conn (d/connect config)]
    (testing "connect"
      (is (string? conn))
      (is (clojure.string/starts-with? conn "conn:")))
    (testing "transact"
      (is (= [:tempids :db-before :db-after :tx-meta :tx-data]
             (keys (d/transact conn [{:name  "Alice", :age   20}
                                     {:name  "Bob", :age   30}
                                     {:name  "Charlie", :age   40}
                                     {:age 15}])))))
    ; (testing "transact with bad arg"
    ;   (is (thrown? clojure.lang.ExceptionInfo
    ;                (keys (d/transact
    ;                       "foo"
    ;                       [{:name  "Alice", :age   20}
    ;                        {:name  "Bob", :age   30}
    ;                        {:name  "Charlie", :age   40}
    ;                        {:age 15}])))))
    (testing "with-db"
      (is (= #{[(user 3) "Bob" 30] [(user 2) "Alice" 20] [(user 4) "Charlie" 40]}
             (d/with-db [db (d/db conn)]
               (d/q {:query '{:find [?e ?n ?a]
                              :where
                              [[?e :name ?n]
                               [?e :age ?a]]}
                     :args [(d/db conn)]})))))
    (testing "release-db"
      (let [db (d/db conn)]
        (is (= {}
               (d/release-db db)))))
    (testing "q"
      (is (= #{[(user 3) "Bob" 30] [(user 2) "Alice" 20] [(user 4) "Charlie" 40]}
             (d/q {:query '{:find [?e ?n ?a]
                            :where
                            [[?e :name ?n]
                             [?e :age ?a]]}
                   :args [(d/db conn)]})
             (d/q '[:find ?e ?n ?a
                    :where
                    [?e :name ?n]
                    [?e :age ?a]]
                  (d/db conn)))))
    (let [timestamp (Date.)]
      (Thread/sleep 1)
      (d/transact conn {:tx-data [{:db/id (user 4) :age 25}]})
      (d/transact conn [{:name "FOO"  :age "BAR"}])
      (testing "pull"
        (is (= {:db/id (user 2), :age 20, :name "Alice"}
               (d/pull (d/db conn) '[*] (user 2)))))
      (testing "pull-many"
        (is (= [{:db/id (user 2), :age 20, :name "Alice"}
                {:db/id (user 3), :age 30, :name "Bob"}
                {:db/id (user 4), :age 25, :name "Charlie"}]
               (d/pull-many (d/db conn) '[*] [(user 2) (user 3) (user 4)]))))
      (testing "metrics"
        (let [db (d/db conn)
              metrics (d/metrics db {:per-entity-counts? true})]
          (is (= (d/metrics db) (dissoc metrics :per-entity-counts)))
          (is (= {:temporal-count 2, :temporal-avet-count 0}
                 (select-keys metrics [:temporal-count :temporal-avet-count])))
          ;; one of the instants belongs to the transaction that made the database
          (is (= {:age 5, :name 4, :db/txInstant 4}
                 (select-keys (:per-attr-counts metrics) [:age :name :db/txInstant])))
          (is (= {(user 2) 2, (user 3) 2, (user 4) 2, (user 5) 1, (user 8) 2
                  (tx 1) 1, (tx 6) 1, (tx 7) 1}
                 (into {} (filter #(< (tx 0) (key %))) (:per-entity-counts metrics))))))
      (testing "as-of tx-id"
        (is (= #{[(user 4) "Charlie" 25] [(user 3) "Bob" 30] [(user 8) "FOO" "BAR"] [(user 2) "Alice" 20]}
               (d/q '[:find ?e ?n ?a
                      :where
                      [?e :name ?n]
                      [?e :age ?a]]
                    (d/as-of (d/db conn) (tx 7))))))
      (testing "as-of timestamp"
        (is (= #{[(user 3) "Bob" 30] [(user 2) "Alice" 20] [(user 4) "Charlie" 40]}
               (d/q '[:find ?e ?n ?a
                      :where
                      [?e :name ?n]
                      [?e :age ?a]]
                    (d/as-of (d/db conn) timestamp)))))
      (testing "since tx-id"
        (is (= #{[(user 8) "FOO" "BAR"]}
               (d/q '[:find ?e ?n ?a
                      :where
                      [?e :name ?n]
                      [?e :age ?a]]
                    (d/since (d/db conn) (tx 6))))))
      (testing "since timestamp"
        (is (= #{[(user 8) "FOO" "BAR"]}
               (d/q '[:find ?e ?n ?a
                      :where
                      [?e :name ?n]
                      [?e :age ?a]]
                    (d/since (d/db conn) timestamp)))))
      (testing "history"
        (is (= #{[(user 4) "Charlie" 25] [(user 3) "Bob" 30] [(user 8) "FOO" "BAR"] [(user 2) "Alice" 20] [(user 4) "Charlie" 40]}
               (d/q '[:find ?e ?n ?a
                      :where
                      [?e :name ?n]
                      [?e :age ?a]]
                    (d/history (d/db conn))))))
      (testing "datoms"
        (let [name-id (d/entid (d/db conn) :name)
              age-id (d/entid (d/db conn) :age)]
          (is (= :age (d/ident (d/db conn) age-id)))
          (is (= [[(user 2) age-id 20 (tx 1) true]]
                 (d/datoms (d/db conn) :eavt (user 2) :age 20)))
          (is (= #{[(user 3) age-id 30 (tx 1) true] [(user 3) name-id "Bob" (tx 1) true]}
                 (set (d/datoms (d/db conn) {:index :eavt :components [(user 3)]}))))))
      (testing "schema"
        (d/transact conn {:tx-data [{:db/ident :email :db/valueType :db.type/string :db/unique :db.unique/identity
                                     :db/index true :db/cardinality :db.cardinality/one}
                                    {:db/ident :score :db/valueType :db.type/long :db/cardinality :db.cardinality/one}]})
        (is (= {:email {:db/ident :email, :db/valueType :db.type/string, :db/unique :db.unique/identity
                        :db/index true, :db/cardinality :db.cardinality/one, :db/id 2050}
                :score {:db/ident :score, :db/valueType :db.type/long, :db/cardinality :db.cardinality/one, :db/id 2051}}
               (select-keys (d/schema (d/db conn)) [:email :score])))
        (testing "entity"
          (is (= {:age "BAR" :name "FOO"}
                 (d/entity (d/db conn) (user 8)))))))))

(defn -main [& _args]
  (let [{:keys [fail error]} (run-tests)]
    (when (and fail error (pos? (+ fail error)))
      (System/exit 1))))

(when (= *file* (System/getProperty "babashka.file"))
  (apply -main *command-line-args*))
