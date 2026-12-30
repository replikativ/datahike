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

(defn- collect!
  "Collect what nothing names from `remove-before` on, however new it is."
  [conn remove-before]
  (<?? S (d/gc-storage conn remove-before {:min-age-ms 0})))

(defn- collect-with
  "Like `collect!`. Calls `action` when the collection has marked `branch`,
   before it marks anything else; without a branch, before it marks at all."
  [conn remove-before branch action]
  (let [walk @#'gc/reachable-in-branch
        acted (promise)
        act! #(deliver acted (try (action) nil (catch Throwable e e)))]
    (with-redefs [gc/reachable-in-branch
                  (let [first-walk (delay (act!))]
                    (fn [store key & args]
                      (async/thread
                        (cond
                          (nil? branch) @first-walk
                          (not= key branch) @acted)
                        (let [result (async/<!! (apply walk store key args))]
                          (when (and (= key branch) (not (realized? acted))) (act!))
                          result))))]
      (let [deleted (collect! conn remove-before)]
        (is (realized? acted))
        (some-> @acted throw)
        deleted))))

(def ^:private modes
  [["with a cutoff" {} #(Date.)]
   ["with all history" {} #(Date. 0)]
   ["without commit records" {:commit-graph? false} #(Date. 0)]])

(deftest a-copy-outlives-its-source
  (doseq [[description options remove-before] modes]
    (testing (str description ", the name of the source is used again")
      (with-db* options
        (fn [conn config]
          (write-all! conn "a")
          (d/branch! conn :db :source)
          (on-branch config :source #(write-all! % "b"))
          (collect-with conn (remove-before) nil
                        (fn []
                          (d/branch! conn :source :copy)
                          (d/delete-branch! conn :source)
                          (d/branch! conn :db :source)))
          (d/release conn)
          (is (= [#{"b"} 2000] (prefixes config :copy)))
          (is (= [#{"a"} 2000] (prefixes config :source))))))
    (doseq [times [1 2]]
      (testing (str description ", the source moves on " times " times")
        (with-db* options
          (fn [conn config]
            (write-all! conn "a")
            (collect-with conn (remove-before) nil
                          (fn []
                            (d/branch! conn :db :copy)
                            (dotimes [_ times] (write-all! conn "b"))))
            (d/release conn)
            (is (= [#{"a"} 2000] (prefixes config :copy)))
            (is (= [#{"b"} 2000] (prefixes config :db)))))))))

(deftest a-marked-branch-is-replaced
  (doseq [[description options remove-before] modes
          [how replace!] [["made anew" (fn [conn]
                                         (d/delete-branch! conn :target)
                                         (d/branch! conn :source :target))]
                          ["reset" (fn [conn]
                                     (dv/force-branch! (dv/branch-as-db (:store @conn) :source)
                                                       :target #{:source}))]]]
    (testing (str description ", " how)
      (with-db* options
        (fn [conn config]
          (write-all! conn "a")
          (d/branch! conn :db :target)
          (d/branch! conn :db :source)
          (on-branch config :source #(write-all! % "b"))
          ;; b descends from a and is as old. In the end only :target names it.
          (collect-with conn (remove-before) :target
                        (fn []
                          (replace! conn)
                          (d/delete-branch! conn :source)
                          (d/branch! conn :db :source)))
          (d/release conn)
          (is (= [#{"b"} 2000] (prefixes config :target)))
          (is (= [#{"a"} 2000] (prefixes config :source))))))))

(deftest a-blob-is-handed-on
  (with-db* {:schema-flexibility :write}
    (fn [conn config]
      (d/transact conn [{:db/ident :blob :db/valueType :db.type/store-ref
                         :db/cardinality :db.cardinality/one}])
      (let [blob (random-uuid)]
        (k/assoc (:store @conn) blob "bytes" {:sync? true})
        (d/branch! conn :db :source)
        (on-branch config :source #(d/transact % [{:blob blob}]))
        (Thread/sleep 5)
        (collect-with conn (Date. 0) :db
                      (fn []
                        (d/transact conn [{:blob blob}])
                        (d/delete-branch! conn :source)))
        (is (= "bytes" (k/get (:store @conn) blob nil {:sync? true})))))))

(deftest what-is-deleted-during-a-collection-is-taken-by-the-next
  (with-db* {}
    (fn [conn _]
      (write-all! conn "a")
      (d/branch! conn :db :gone)
      (write-all! conn "b")
      (collect-with conn (Date.) nil #(d/delete-branch! conn :gone))
      (Thread/sleep 5)
      (collect! conn (Date.))
      (is (nil? (k/get (:store @conn) :gone nil {:sync? true})))
      (is (empty? (collect! conn (Date.)))))))

(defn- while-reading-heads
  "Like `collect!`. Calls `(action n)` in the `n`th attempt to read all heads,
   when the names of the branches are read and the heads are not. Yields the
   number of attempts and what was deleted."
  [conn action]
  (let [read-all @#'gc/read-all
        attempts (atom 0)]
    (with-redefs [gc/read-all (fn [store keys]
                                (when (some #{:db} keys) (action (swap! attempts inc)))
                                (read-all store keys))]
      (let [deleted (collect! conn (Date.))]
        [@attempts deleted]))))

(deftest a-branch-is-handed-on-while-the-heads-are-read
  (doseq [[description options] modes]
    (testing description
      (with-db* options
        (fn [conn config]
          (write-all! conn "a")
          (d/branch! conn :db :target)
          (on-branch config :target #(write-all! % "b"))
          (let [[attempts] (while-reading-heads
                            conn (fn [n]
                                   (when (= 1 n)
                                     (d/branch! conn :target :saved)
                                     (d/delete-branch! conn :target)
                                     (d/branch! conn :db :target))))]
            (is (= 2 attempts)))
          (d/release conn)
          (is (= [#{"b"} 2000] (prefixes config :saved)))
          (is (= [#{"a"} 2000] (prefixes config :target))))))))

(deftest a-checkpoint-is-rewritten-while-the-heads-are-read
  (with-db* {:commit-graph? false}
    (fn [conn _]
      (write-all! conn "a")
      (let [root (<?? S (roots/root! @conn {:kind :checkpoint :record {:datahike.gc/keys #{}}}))
            read-all @#'gc/read-all
            rewrite (delay (<?? S (roots/set-record! @conn root {:datahike.gc/keys #{(random-uuid)}})))
            reads (atom 0)]
        (with-redefs [gc/read-all (fn [store keys]
                                    (async/thread
                                      (let [records (async/<!! (read-all store keys))]
                                        (when (some #{:db} keys) (swap! reads inc) @rewrite)
                                        records)))]
          (collect! conn (Date.)))
        (is (= 2 @reads))))))

(deftest branches-that-never-rest
  (with-db* {}
    (fn [conn _]
      (write-all! conn "a")
      (write-all! conn "b")
      (let [stored #(set (map :key (k/keys (:store @conn) {:sync? true})))
            before (stored)
            [_ deleted] (while-reading-heads conn #(d/branch! conn :db (keyword (str "n" %))))]
        (is (= #{} deleted) "nothing is deleted")
        (is (set/subset? before (stored)))
        (is (seq (collect! conn (Date.))) "until they rest")))))

(deftest a-busy-writer-does-not-stop-collections
  (doseq [[description options] modes]
    (testing description
      (with-db* options
        (fn [conn config]
          (write-all! conn "a")
          (write-all! conn "b")
          (let [[attempts deleted] (while-reading-heads conn (fn [_] (write-all! conn "c")))]
            (is (= 1 attempts))
            (is (seq deleted)))
          (d/release conn)
          (is (= [#{"c"} 2000] (prefixes config :db))))))))

(deftest an-unchanged-pin-is-marked-once
  (doseq [fuse? [false true]]
    (with-db* {:fuse-index-roots? fuse?}
      (fn [conn _]
        (write-all! conn "a")
        (let [root (<?? S (roots/pin! @conn {}))
              walk @#'gc/reachable-in-branch
              walks (atom [])]
          (write-all! conn "b")
          (with-redefs [gc/reachable-in-branch (fn [store key & args]
                                                 (swap! walks conj key)
                                                 (apply walk store key args))]
            (collect! conn (Date.)))
          (is (= {:db 1 (roots/record-key root) 1} (frequencies @walks))))))))

(deftest a-stale-frontend-is-not-asked
  (let [id (random-uuid)]
    (with-db* {:store {:backend :tiered :id id
                       :frontend-config {:backend :memory :id id}
                       :backend-config {:backend :file :id id
                                        :path (fs/temp-store-path! "dh-gc-late-tiered")}}}
      (fn [conn config]
        (write-all! conn "a")
        (let [store (:store @conn)
              stale (into {} (map (fn [key] [key (k/get store key nil {:sync? true})])) [:db :branches])]
          (is (every? some? (vals stale)))
          (d/branch! conn :db :copy)
          (write-all! conn "b")
          (Thread/sleep 5)
          ;; as if another process had done it
          (doseq [[key value] stale] (k/assoc (:frontend-store store) key value {:sync? true}))
          (collect! conn (Date.)))
        (d/release conn)
        (is (= [#{"a"} 2000] (prefixes config :copy)))
        (is (= [#{"b"} 2000] (prefixes config :db)))))))

(deftest an-unanswered-read-stops-the-collection
  (with-db* {}
    (fn [conn _]
      (write-all! conn "a")
      (let [shared (d/commit-id @conn)
            root (<?? S (roots/pin! @conn {}))
            get* k/get
            stored #(set (map :key (k/keys (:store @conn) {:sync? true})))]
        (d/branch! conn :db :other)
        (write-all! conn "b")
        (doseq [dead [shared (roots/record-key root) roots/registry-key :branches :other]
                how [:closed :error]]
          (let [failed? (atom false)
                before (stored)
                error (with-redefs [k/get (fn [store key & args]
                                            (cond
                                              ;; closed once, or an error each time
                                              (not (and (= dead key) (not (:sync? (second args)))
                                                        (or (compare-and-set! failed? false true)
                                                            (= :error how))))
                                              (apply get* store key args)

                                              (= :closed how) (doto (async/chan) async/close!)
                                              :else (throw (AssertionError. "a dead read"))))]
                        (try (collect! conn (Date. 0)) nil
                             (catch Throwable e e)))]
            (is @failed?)
            (is (some? error) (str dead how))
            (is (set/subset? before (stored)))))))))
