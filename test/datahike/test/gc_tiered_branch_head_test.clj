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

(deftest gc-leaves-a-cold-branch-head-whole
  (let [id (random-uuid)
        cfg {:store {:backend :tiered
                     :id id
                     :frontend-config {:backend :memory :id id}
                     :backend-config {:backend :file :id id
                                      :path (fs/temp-store-path! "dh-gc-tiered-branch-head")}}
             :keep-history? false
             :schema-flexibility :read
             ;; GC is implemented for the persistent-set index
             :index :datahike.index/persistent-set}]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try
        (d/transact conn [{:db/ident :name :db/valueType :db.type/string
                           :db/cardinality :db.cardinality/one}
                          {:name "Alice"}])
        (let [store (:store @conn)
              frontend (:frontend-store store)
              backend (:backend-store store)
              head (k/get backend :db nil {:sync? true})]
          (is (map? head))
          ;; the branch head as a frontend that never held it sees it
          (k/dissoc frontend :db {:sync? true})
          (<?? S (d/gc-storage conn (Date.)))
          ;; once any fill has landed
          (Thread/sleep 200)
          (is (contains? #{nil head} (k/get frontend :db nil {:sync? true}))
              "the frontend holds the whole branch head or nothing, never a part")
          (is (= head (k/get store :db nil {:sync? true})))
          (is (= #{["Alice"]} (d/q '[:find ?n :where [_ :name ?n]] @conn))))
        (finally
          (d/release conn)
          (d/delete-database cfg))))))
