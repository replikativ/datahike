(ns datahike.test.gc-late-branches-test
  "Branches that are created, replaced or deleted while a collection marks."
  (:require [clojure.core.async :as async]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.gc :as gc]
            [datahike.migrate.fs :as fs]
            [datahike.versioning :as dv]
            [konserve.core :as k]
            [superv.async :refer [<?? S]])
  (:import [java.util Date]))

(defn- with-db* [options f]
  (let [config (merge {:store {:backend :file :id (random-uuid)
                               :path (fs/temp-store-path! "dh-gc-late-branches")}
                       :schema-flexibility :read}
                      options)]
    (d/create-database config)
    (let [conn (d/connect config)]
      (try (f conn config)
           (finally (d/release conn)
                    (d/delete-database config))))))

(defn- write-all!
  "Give all 2,000 entities another name, so that no index leaf is kept."
  [conn prefix]
  (d/transact conn (mapv #(hash-map :db/id (inc %) :name (str prefix %)) (range 2000)))
  (Thread/sleep 5))

(defn- on-branch [config branch f]
  (let [conn (d/connect (assoc config :branch branch))]
    (try (f conn) (finally (d/release conn)))))

(defn- prefixes
  "The first letters of the names in `branch`, read from the store, and how many there are."
  [config branch]
  (on-branch config branch
             #(let [names (map first (d/q '[:find ?n :where [_ :name ?n]] @%))]
                [(set (map (fn [n] (subs n 0 1)) names)) (count names)])))

(defn- collect-with
  "Collect everything the branches do not name, and call `action` when the
   collection has listed the branches, before it reads the first head."
  [conn remove-before action]
  (let [walk @#'gc/reachable-in-branch
        once (delay (action))]
    (with-redefs [gc/reachable-in-branch (fn [& args] @once (apply walk args))]
      (let [deleted (<?? S (d/gc-storage conn remove-before {:min-age-ms 0}))]
        (is (realized? once))
        deleted))))

(deftest a-copy-outlives-its-source
  (doseq [[description options remove-before] [["with a cutoff" {} #(Date.)]
                                               ["with all history" {} #(Date. 0)]
                                               ["without commit records" {:commit-graph? false} #(Date. 0)]]]
    (testing description
      (testing "whose name is used again"
        (with-db* options
          (fn [conn config]
            (write-all! conn "a")
            (d/branch! conn :db :source)
            (on-branch config :source #(write-all! % "b"))
            (collect-with conn (remove-before)
                          (fn []
                            (d/branch! conn :source :copy)
                            (d/delete-branch! conn :source)
                            (d/branch! conn :db :source)))
            (d/release conn)
            (is (= [#{"b"} 2000] (prefixes config :copy)))
            (is (= [#{"a"} 2000] (prefixes config :source))))))
      (testing "that moves on"
        (with-db* options
          (fn [conn config]
            (write-all! conn "a")
            (collect-with conn (remove-before)
                          (fn []
                            (d/branch! conn :db :copy)
                            (write-all! conn "b")
                            (write-all! conn "c")))
            (d/release conn)
            (is (= [#{"a"} 2000] (prefixes config :copy)))
            (is (= [#{"c"} 2000] (prefixes config :db)))))))))

(deftest a-branch-that-is-reset-while-another-is-marked
  (with-db* {}
    (fn [conn config]
      (write-all! conn "a")
      (d/branch! conn :db :source)
      (d/branch! conn :db :target)
      (on-branch config :source #(write-all! % "b"))
      (let [walk @#'gc/reachable-in-branch
            source (dv/branch-as-db (:store @conn) :source)
            reset? (promise)]
        ;; :target is marked as it was, the others after the reset
        (with-redefs [gc/reachable-in-branch
                      (fn [store branch & args]
                        (async/thread
                          (when (not= :target branch) @reset?)
                          (let [result (<?? S (apply walk store branch args))]
                            (when (and (= :target branch) (not (realized? reset?)))
                              (dv/force-branch! source :target #{:source})
                              (d/delete-branch! conn :source)
                              (d/branch! conn :db :source)
                              (deliver reset? true))
                            result)))]
          (<?? S (d/gc-storage conn (Date.) {:min-age-ms 0}))))
      (d/release conn)
      (is (= [#{"b"} 2000] (prefixes config :target))))))

(deftest what-is-deleted-during-a-collection-is-taken-by-the-next
  (with-db* {}
    (fn [conn _]
      (write-all! conn "a")
      (d/branch! conn :db :gone)
      (write-all! conn "b")
      (collect-with conn (Date.) #(d/delete-branch! conn :gone))
      (Thread/sleep 5)
      (<?? S (d/gc-storage conn (Date.) {:min-age-ms 0}))
      (is (nil? (k/get (:store @conn) :gone nil {:sync? true})))
      (is (empty? (<?? S (d/gc-storage conn (Date.) {:min-age-ms 0})))))))

(deftest a-branch-that-moves-forward-is-marked-once
  (with-db* {}
    (fn [conn config]
      (write-all! conn "a")
      (let [walk @#'gc/reachable-in-branch
            walks (atom [])]
        (with-redefs [gc/reachable-in-branch
                      (fn [store branch & args]
                        (swap! walks conj branch)
                        (let [result (<?? S (apply walk store branch args))]
                          (write-all! conn "b")
                          (write-all! conn "c")
                          (async/go result)))]
          (<?? S (d/gc-storage conn (Date. 0) {:min-age-ms 0})))
        (is (= [:db] @walks)))
      (d/release conn)
      (is (= [#{"c"} 2000] (prefixes config :db))))))
