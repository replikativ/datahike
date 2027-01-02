(ns datahike.test.gc-tiered-branch-head-test
  "GC reads a branch head through the store with a nested read
   (`[branch :meta :datahike/commit-id]`). On a tiered store whose frontend did
   not hold it, konserve before 0.9.407 cached only that path as the branch
   head, and the next read of the branch loaded a stripped database. konserve
   0.9.407 (replikativ/konserve#205) caches whole values."
  (:require [clojure.test :refer [deftest is]]
            [datahike.api :as d]
            [datahike.migrate.fs :as fs]
            [konserve.core :as k]
            [superv.async :refer [<?? S]])
  (:import [java.util Date]))

(defn- tiered-cfg []
  (let [id (random-uuid)]
    {:store {:backend :tiered
             :id id
             :frontend-config {:backend :memory :id id}
             :backend-config {:backend :file :id id
                              :path (fs/temp-store-path! "dh-gc-tiered-branch-head")}}
     :keep-history? false
     :schema-flexibility :read
     ;; GC is implemented for the persistent-set index
     :index :datahike.index/persistent-set}))

(deftest a-cold-nested-read-of-the-branch-head-caches-it-whole
  (let [cfg (tiered-cfg)]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try
        (d/transact conn [{:db/ident :name :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}
                          {:name "Alice"}])
        (let [store (:store @conn)
              frontend (:frontend-store store)
              head (k/get (:backend-store store) [:branch :main] nil {:sync? true})]
          (is (map? head))
          ;; the frontend has not cached the branch head; GC's read, with its
          ;; cache fill awaited, so no other fill can hide its result
          (k/dissoc frontend [:branch :main] {:sync? true})
          (is (some? (k/get-in store [[:branch :main] :meta :datahike/commit-id] nil
                               {:sync? true :await-read-through? true})))
          (is (= head (k/get frontend [:branch :main] nil {:sync? true}))
              "the frontend caches the whole branch head, not the path"))
        (finally
          (d/release conn)
          (d/delete-database cfg))))))

(deftest gc-on-a-cold-branch-head-leaves-the-database-readable
  (let [cfg (tiered-cfg)]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try
        (d/transact conn [{:db/ident :name :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}
                          {:name "Alice"}])
        (k/dissoc (:frontend-store (:store @conn)) [:branch :main] {:sync? true})
        (<?? S (d/gc-storage conn (Date.)))
        (Thread/sleep 200)
        (finally
          (d/release conn))))
    ;; a new connection loads the branch head from storage
    (let [conn (d/connect cfg)]
      (try
        (is (= #{["Alice"]} (d/q '[:find ?n :where [_ :name ?n]] @conn)))
        (finally
          (d/release conn)
          (d/delete-database cfg))))))
