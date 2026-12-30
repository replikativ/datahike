(ns datahike.test.gc-late-branches-test
  "Branches that are created, replaced or deleted while a collection marks."
  (:require [clojure.core.async :as async]
            [clojure.set :as set]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.gc :as gc]
            [datahike.gc-roots :as roots]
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

(deftest a-branch-made-anew-from-an-old-descendant
  ;; :target is marked at A, then stands for B, a descendant of A that nothing
  ;; else names. B is as old as A.
  (with-db* {}
    (fn [conn config]
      (write-all! conn "a")
      (d/branch! conn :db :base)
      (d/branch! conn :db :target)
      (d/branch! conn :db :source)
      (on-branch config :source #(write-all! % "b"))
      (Thread/sleep 5)
      (let [walk @#'gc/reachable-in-branch
            moved? (promise)]
        (with-redefs [gc/reachable-in-branch
                      (fn [store branch & args]
                        (async/thread
                          (when (= :source branch) @moved?)
                          (let [result (<?? S (apply walk store branch args))]
                            (when (and (= :target branch) (not (realized? moved?)))
                              (d/delete-branch! conn :target)
                              (d/branch! conn :source :target)
                              (d/delete-branch! conn :source)
                              (d/branch! conn :base :source)
                              (deliver moved? true))
                            result)))]
          (<?? S (d/gc-storage conn (Date. 0) {:min-age-ms 0}))))
      (d/release conn)
      (is (= [#{"b"} 2000] (prefixes config :target)))
      (is (= [#{"a"} 2000] (prefixes config :source))))))

(defn- while-looking
  "Collect everything, and call `(action n)` in the `n`th look at the branches,
   when it has read their names and not yet their heads."
  [conn action]
  (let [read-all @#'gc/read-all
        looks (atom 0)]
    (with-redefs [gc/read-all (fn [& args] (action (swap! looks inc)) (apply read-all args))]
      (let [deleted (<?? S (d/gc-storage conn (Date.) {:min-age-ms 0}))]
        [@looks deleted]))))

(deftest a-branch-made-while-the-heads-are-read
  (doseq [options [{} {:commit-graph? false}]]
    (with-db* options
      (fn [conn config]
        (write-all! conn "a")
        (d/branch! conn :db :target)
        (let [walk @#'gc/reachable-in-branch
              move (delay ; :target stands for b, which nothing else names
                     (d/branch! conn :db :source)
                     (on-branch config :source #(write-all! % "b"))
                     (d/delete-branch! conn :target)
                     (d/branch! conn :source :target)
                     (d/delete-branch! conn :source))]
          (with-redefs [gc/reachable-in-branch
                        (fn [store branch & args]
                          (let [result (<?? S (apply walk store branch args))]
                            (async/go result)))
                        ;; as if b were old
                        gc/covered? (let [covered? @#'gc/covered?]
                                      (fn [store id marked _] (covered? store id marked (Date. Long/MAX_VALUE))))]
            (let [[looks] (while-looking conn (fn [n]
                                                (when (= 1 n)
                                                  @move
                                                  (d/branch! conn :target :saved)
                                                  (d/delete-branch! conn :target)
                                                  (d/branch! conn :db :target))))]
              (is (< 1 looks) "the names changed"))))
        (d/release conn)
        (is (= [#{"b"} 2000] (prefixes config :saved)))
        (is (= [#{"a"} 2000] (prefixes config :target)))))))

(deftest branches-that-never-rest
  (with-db* {}
    (fn [conn _]
      (write-all! conn "a")
      (write-all! conn "b")
      (let [stored #(set (map :key (k/keys (:store @conn) {:sync? true})))
            before (stored)
            [looks deleted] (while-looking conn #(d/branch! conn :db (keyword (str "n" %))))]
        (is (= 9 looks))
        (is (= #{} deleted) "nothing is deleted")
        (is (set/subset? before (stored)))
        (is (seq (<?? S (d/gc-storage conn (Date.) {:min-age-ms 0}))) "until they rest")))))

(deftest a-busy-writer-does-not-stop-collections
  (doseq [options [{} {:commit-graph? false}]]
    (with-db* options
      (fn [conn config]
        (write-all! conn "a")
        (write-all! conn "b")
        (let [[looks deleted] (while-looking conn (fn [n] (dotimes [_ 3] (write-all! conn (str "c" n)))))]
          (is (= 1 looks))
          (is (seq deleted)))
        (d/release conn)
        (is (= [#{"c"} 2000] (prefixes config :db)))))))

(deftest a-stale-frontend-is-not-asked
  (let [id (random-uuid)
        file {:backend :file :id id :path (fs/temp-store-path! "dh-gc-late-tiered")}]
    (with-db* {:store {:backend :tiered :id id
                       :frontend-config {:backend :memory :id id}
                       :backend-config file}}
      (fn [conn config]
        (write-all! conn "a")
        (let [front (:frontend-store (:store @conn))
              stale (into {} (map (fn [key] [key (k/get (:store @conn) key nil {:sync? true})])) [:db :branches])]
          (is (every? some? (vals stale)))
          (d/branch! conn :db :copy)
          (write-all! conn "b")
          (Thread/sleep 5)
          ;; as if another process had done it
          (doseq [[key value] stale] (k/assoc front key value {:sync? true}))
          (<?? S (d/gc-storage conn (Date.) {:min-age-ms 0})))
        (d/release conn)
        (is (= [#{"a"} 2000] (prefixes config :copy)))
        (is (= [#{"b"} 2000] (prefixes config :db)))))))

(deftest an-unanswered-read-stops-the-collection
  (with-db* {}
    (fn [conn _]
      (write-all! conn "a")
      (let [shared (d/commit-id @conn)
            root (<?? S (roots/pin! @conn {}))
            get* k/get]
        (d/branch! conn :db :other)
        (write-all! conn "b")
        ;; the second branch must not take the failed read of the first for done
        (doseq [[dead times] {shared 1, (roots/record-key root) 100, roots/registry-key 1}]
          (let [failures (atom 0)
                before (set (map :key (k/keys (:store @conn) {:sync? true})))
                error (with-redefs [k/get (fn [store key & args]
                                            (if (and (= dead key) (not (:sync? (second args)))
                                                     (<= (swap! failures inc) times))
                                              (doto (async/chan) async/close!)
                                              (apply get* store key args)))]
                        (try (<?? S (d/gc-storage conn (Date. 0) {:min-age-ms 0})) nil
                             (catch Throwable e e)))]
            (is (pos? @failures))
            (is (some? error) (str dead))
            (is (set/subset? before (set (map :key (k/keys (:store @conn) {:sync? true})))))))))))
