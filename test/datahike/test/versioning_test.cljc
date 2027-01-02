(ns datahike.test.versioning-test
  (:require #?(:cljs [cljs.test :as t :refer-macros [is deftest testing]]
               :clj  [clojure.test :as t :refer [is deftest testing]])
            [datahike.versioning :refer
             [branch-history branch! delete-branch! merge! merge-async! force-branch! branch-as-db parent-commit-ids
              commit-id commit-as-db]]
            [datahike.db.utils :refer [db?]]
            [datahike.api :as d]
            [datahike.migrate.fs :as fs]
            [konserve.core :as k]
            [superv.async :refer [<?? S]]))

(deftest datahike-versioning-test
  (testing "Testing versioning functionality."
    (let [cfg {:store              {:backend :file
                                    :path    (fs/temp-store-path! "dh-versioning-test")
                                    :id #uuid "1e510000-0000-0000-0000-00000000001e"}
               :keep-history?      true
               :schema-flexibility :write
               :index              :datahike.index/persistent-set}
          conn (do
                 (d/delete-database cfg)
                 (d/create-database cfg)
                 (d/connect cfg))
          schema [{:db/ident       :age
                   :db/cardinality :db.cardinality/one
                   :db/valueType   :db.type/long}]
          _ (d/transact conn schema)
          store (:store @conn)]
      (testing "Test branching."
        (branch! conn :main :foo)
        (is (= (k/get store [:branches] nil {:sync? true})
               #{:main :foo})))
      (testing "Test merging."
        (let [foo-conn (d/connect (assoc cfg :branch :foo))]
          (d/transact foo-conn [{:age 42}])
          ;; extracted data from foo and decide to merge it into :main
          (merge! conn #{:foo} [{:age 42}])
          (d/release foo-conn))
        (is (= 4 (count (<?? S (branch-history conn)))))
        (is (= 2 (count (parent-commit-ids @conn)))))
      (testing "Force branch."
        (force-branch! @conn :foo2 #{:foo})
        (is (db? (branch-as-db store :foo2))))
      (testing "Load different references on current db."
        (is (= (commit-as-db store (commit-id @conn))
               (branch-as-db store :main)
               @conn)))
      (testing "Check branch history."
        (let [conn-foo2 (d/connect (assoc cfg :branch :foo2))]
          (is (= 4 (count (<?? S (branch-history conn-foo2)))))
          (d/release conn-foo2)))
      (testing "Delete branch."
        (delete-branch! conn :foo)
        (is (= (k/get store [:branches] nil {:sync? true})
               #{:main :foo2})))
      (d/release conn))))

#?(:clj
   (defn- with-feature-branch
     "Calls `(f conn feature)` with connections to two branches of a new store."
     [ownership f]
     (let [cfg {:store {:backend :memory :id (random-uuid)}
                :schema-flexibility :read
                :writer {:backend :self :writer-ownership ownership}}]
       (d/create-database cfg)
       (let [conn (d/connect cfg)]
         (d/transact conn [{:name "a"}])
         (branch! conn :main :feature)
         (let [feature (d/connect (assoc cfg :branch :feature))]
           (try
             (d/transact feature [{:name "b"}])
             (f conn feature)
             (finally
               (d/release feature)
               (d/release conn)
               (d/delete-database cfg))))))))

#?(:clj
   (deftest merge-with-an-unknown-parent-fails-alone
     (doseq [ownership [:shared :exclusive]]
       (testing (name ownership)
         (with-feature-branch ownership
           (fn [conn _]
             (let [head (commit-id @conn)
                   refused #(try (merge! conn % [{:name "refused"}])
                                 :merged
                                 (catch Exception e (:type (ex-data e))))]
               (is (= :parent-does-not-exist-in-store (refused #{:nope})))
               (is (= :parent-does-not-exist-in-store (refused #{:feature :nope})))
               (is (= :parent-cannot-be-nil (refused #{nil})))
               (is (= head (commit-id @conn)) "Nothing was committed")
               (d/transact conn [{:name "c"}])
               (merge! conn #{:feature} [{:name "b"}])
               (is (= #{"a" "b" "c"}
                      (set (d/q '[:find [?n ...] :where [_ :name ?n]] @conn)))))))))))

#?(:clj
   (deftest only-the-merge-commit-has-the-merged-parents
     (doseq [ownership [:shared :exclusive]]
       (testing (name ownership)
         (with-feature-branch ownership
           (fn [conn feature]
             (let [head (commit-id @conn)
                   merged (commit-id @feature)
                   report (merge! conn #{:feature} [{:name "b"}])
                   merge-commit (commit-id @conn)]
               (is (= #{head merged} (parent-commit-ids @conn)))
               (is (not (contains? report :datahike/merge-parents)))
               ;; What follows on the other branch was not merged.
               (d/transact feature [{:name "later"}])
               (d/transact conn [{:name "c"}])
               (is (= #{merge-commit} (parent-commit-ids @conn))))))))))

#?(:clj
   (deftest merges-that-share-a-commit-keep-all-their-parents
     (doseq [ownership [:shared :exclusive]]
       (testing (name ownership)
         (with-feature-branch ownership
           (fn [conn feature]
             (branch! conn :main :other)
             (let [other (d/connect (assoc (:config @conn) :branch :other))]
               (try
                 (d/transact other [{:name "o"}])
                 (let [parents #{(commit-id @conn) (commit-id @feature) (commit-id @other)}
                       replies [(merge-async! conn #{:feature} [{:name "b"}])
                                (merge-async! conn #{:other} [{:name "o"}])
                                (d/transact! conn [{:name "c"}])]]
                   (run! deref replies)
                   ;; One commit or several, depending on the timing.
                   (is (= parents
                          (into #{}
                                (comp (map #(get-in % [:meta :datahike/parents]))
                                      cat
                                      (filter parents))
                                (<?? S (branch-history conn))))))
                 (finally (d/release other))))))))))
