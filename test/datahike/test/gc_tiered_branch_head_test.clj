(ns datahike.test.gc-tiered-branch-head-test
  "GC reads a branch head through the store. On a tiered store whose frontend
   does not hold it, a nested read cached only that path as the branch head
   (konserve before replikativ/konserve#205), and the next read of the branch
   loaded a stripped database."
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
          (let [nested-reads (atom [])
                get-in* k/get-in]
            ;; the deterministic check: GC reads no branch through a nested
            ;; path, which a tiered store's read-through cached as the value
            (with-redefs [k/get-in (fn [store key-vec & more]
                                     (when (next key-vec) (swap! nested-reads conj key-vec))
                                     (apply get-in* store key-vec more))]
              (<?? S (d/gc-storage conn (Date.))))
            (is (empty? @nested-reads) (str "nested reads: " @nested-reads)))
          ;; and the outcome, once any fill has landed
          (Thread/sleep 200)
          (is (contains? #{nil head} (k/get frontend :db nil {:sync? true}))
              "the frontend holds the whole branch head or nothing, never a part")
          (is (= head (k/get store :db nil {:sync? true})))
          (is (= #{["Alice"]} (d/q '[:find ?n :where [_ :name ?n]] @conn))))
        (finally
          (d/release conn)
          (d/delete-database cfg))))))
