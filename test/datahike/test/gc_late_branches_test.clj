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

(defn- heads-only
  "A cutoff after everything that is written during the test: no commit is
   retained for being recent."
  []
  (Date. (+ 3600000 (System/currentTimeMillis))))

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

;; The sweep lists all keys and then deletes those that nothing names. The head
;; of a deleted branch is one of them. If the name is used again in between,
;; that key holds the head of the new branch.
(deftest a-name-is-used-again-while-the-sweep-deletes
  (doseq [[description options remove-before] modes]
    (testing description
      (with-db* options
        (fn [conn config]
          (write-all! conn "a")
          (d/branch! conn :db :again)
          (on-branch config :again #(write-all! % "b"))
          (d/delete-branch! conn :again)
          (Thread/sleep 5)
          (let [list-keys k/keys
                made (atom 0)
                deleted (with-redefs [k/keys (fn [& args]
                                               (async/thread
                                                 (let [listed (async/<!! (apply list-keys args))]
                                                   (when (= 1 (swap! made inc))
                                                     (d/branch! conn :db :again))
                                                   listed)))]
                          (collect! conn (remove-before)))]
            (is (= 1 @made))
            (is (not (contains? deleted :again)))
            (is (seq deleted) "what only the deleted branch had is deleted"))
          (d/release conn)
          (is (= [#{"a"} 2000] (prefixes config :again))))))))

(defn- deletes
  "Collect and yield the deleted keys, those under `true` with the condition that
   they are still what was listed."
  [conn remove-before]
  (let [dissoc-key k/dissoc
        seen (atom [])]
    (with-redefs [k/dissoc (fn [store key & [opts :as args]]
                             (swap! seen conj [(contains? opts :expected-revision) key])
                             (apply dissoc-key store key args))]
      (is (= (collect! conn remove-before) (set (map second @seen)))))
    (-> (group-by first @seen)
        (update-vals #(set (map second %))))))

;; On a remote store a delete with a condition costs a read and a delete, one
;; without is part of a batch.
(deftest only-nodes-of-the-index-are-deleted-without-a-condition
  (testing "their addresses are used once"
    (with-db* {}
      (fn [conn _]
        (write-all! conn "a")
        (d/branch! conn :db :gone)
        (write-all! conn "b")
        (d/delete-branch! conn :gone)
        (Thread/sleep 5)
        (let [commit (get-in @conn [:meta :datahike/commit-id])
              _ (write-all! conn "c")
              {conditional true others false} (deletes conn (Date.))]
          (is (every? #(and (uuid? %) (= 4 (.version ^java.util.UUID %))) others))
          (is (< (count conditional) (count others)))
          (is (contains? conditional commit))
          (is (contains? conditional :gone))))))
  (testing "online GC of another process may use them again"
    (with-db* {:commit-graph? false}
      (fn [conn _]
        (write-all! conn "a")
        (write-all! conn "b")
        (is (= [true] (keys (deletes conn (Date.))))))))
  (testing "an application may write its objects again"
    (with-db* {}
      (fn [conn _]
        (d/transact conn [{:db/ident :blob :db/valueType :db.type/store-ref
                           :db/cardinality :db.cardinality/one}])
        (write-all! conn "a")
        (write-all! conn "b")
        (is (= [true] (keys (deletes conn (Date.)))))))))

(defn- first-readings
  "Counts the attempts of `capture`: whether a call of `read-all` with `keys`
   is the first reading of the records in an attempt, and which."
  []
  (let [lists? (atom false) attempts (atom 0)]
    (fn ([] @attempts)
      ([keys]
       (let [now? (boolean (some #{:branches} keys))
             [before? _] (reset-vals! lists? now?)]
         (when (and before? (not now?)) (swap! attempts inc)))))))

(defn- while-reading-heads
  "Like `collect!`. Calls `(action n)` in the `n`th attempt to read all heads,
   when the names of the branches are read and the heads are not. Yields the
   number of attempts and what was deleted."
  [conn action]
  (let [read-all @#'gc/read-all
        attempt (first-readings)]
    (with-redefs [gc/read-all (fn [store keys]
                                (some-> (attempt keys) action)
                                (read-all store keys))]
      (let [deleted (collect! conn (Date.))]
        [(attempt) deleted]))))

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
            attempt (first-readings)]
        (with-redefs [gc/read-all (fn [store keys]
                                    (let [first? (attempt keys)]
                                      (async/thread
                                        (let [records (async/<!! (read-all store keys))]
                                          (when first? @rewrite)
                                          records))))]
          (collect! conn (Date.)))
        (is (= 2 (attempt)))))))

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

(defn- reading-one-by-one
  "Like `collect!`, but reads the records of an attempt one after the other,
   `:db` first, and calls `(action n key)` after each of the first reading.
   Yields the number of attempts and what was deleted."
  [conn remove-before action]
  (let [read-all @#'gc/read-all
        attempt (first-readings)]
    (with-redefs [gc/read-all (fn [store keys]
                                (let [n (attempt keys)]
                                  (if-not n
                                    (read-all store keys)
                                    (async/thread
                                      (reduce (fn [records key]
                                                (let [record (async/<!! (read-all store [key]))]
                                                  (action n key)
                                                  (merge records record)))
                                              {} (sort-by #(not= :db %) keys))))))]
      (let [deleted (collect! conn remove-before)]
        [(attempt) deleted]))))

(deftest a-busy-writer-does-not-stop-collections
  (doseq [[description options] modes
          branches [1 2]
          ;; two branches without commit records have to rest, see below
          :when (or (= 1 branches) (not (false? (:commit-graph? options))))]
    (testing (str description ", " branches " branches")
      (with-db* options
        (fn [conn config]
          (write-all! conn "a")
          (write-all! conn "b")
          (when (= 2 branches) (d/branch! conn :db :other))
          (let [[attempts deleted]
                (reading-one-by-one conn (Date.)
                                    (fn [_ key] (when (= :db key) (dotimes [_ 3] (write-all! conn "c")))))]
            (is (= 1 attempts))
            (is (seq deleted)))
          (d/release conn)
          (is (= [#{"c"} 2000] (prefixes config :db)))
          (when (= 2 branches) (is (= [#{"b"} 2000] (prefixes config :other)))))))))

(deftest a-blob-is-handed-to-a-branch-that-was-read-already
  (doseq [options [{:keep-history? false} {:keep-history? false :commit-graph? false}]
          from [:branch :checkpoint]
          ;; without commit records nothing tells the first of two commits
          :let [attempts* (if (false? (:commit-graph? options)) 2 1)]]
    (testing (str options from)
      (with-db* (merge {:schema-flexibility :write} options)
        (fn [conn config]
          (d/transact conn [{:db/ident :blob :db/valueType :db.type/store-ref
                             :db/cardinality :db.cardinality/one}])
          (let [blob (random-uuid)
                _ (k/assoc (:store @conn) blob "bytes" {:sync? true})
                root (when (= :checkpoint from)
                       (<?? S (roots/root! @conn {:kind :checkpoint :record {:datahike.gc/keys #{blob}}})))]
            (when (= :branch from)
              (d/branch! conn :db :source)
              (on-branch config :source #(d/transact % [{:db/id 1000 :blob blob}])))
            (Thread/sleep 5)
            (let [[attempts] (reading-one-by-one
                              conn (heads-only)
                              (fn [n key]
                                (when (= [1 :db] [n key])
                                  (d/transact conn [{:db/id 1000 :blob blob}])
                                  (d/transact conn [{:db/id 1001 :blob (random-uuid)}])
                                  (if root
                                    (<?? S (roots/set-record! @conn root {:datahike.gc/keys #{}}))
                                    (on-branch config :source #(d/transact % [[:db/retract 1000 :blob blob]])))
                                  (Thread/sleep 5))))]
              (is (= attempts* attempts)))
            (is (= "bytes" (k/get (:store @conn) blob nil {:sync? true})))))))))

(deftest a-blob-that-a-branch-held-in-between
  (testing "a branch that is read first holds it when all records are read, and
            has handed it on when they are read again"
    (with-db* {:schema-flexibility :write :keep-history? false}
      (fn [conn config]
        (d/transact conn [{:db/ident :blob :db/valueType :db.type/store-ref
                           :db/cardinality :db.cardinality/one}])
        (let [blob (random-uuid)
              add! #(d/transact % [{:db/id 1000 :blob blob}])
              drop! #(d/transact % [[:db/retract 1000 :blob blob]])]
          (k/assoc (:store @conn) blob "bytes" {:sync? true})
          (doseq [branch [:source :target]] (d/branch! conn :db branch))
          (on-branch config :source add!)
          (Thread/sleep 5)
          (let [reads (atom 0)
                read-all @#'gc/read-all]
            (with-redefs [gc/read-all
                          (fn [store keys]
                            (async/thread
                              (let [one #(async/<!! (read-all store [%]))
                                    act (fn [records] (Thread/sleep 5) records)]
                                (if (some #{:branches} keys)
                                  (async/<!! (read-all store keys))
                                  (case (int (swap! reads inc))
                                    1 (let [records (one :db)]
                                        (add! conn)
                                        (on-branch config :source drop!)
                                        (act (merge records (one :source) (one :target))))
                                    2 (let [records (merge (one :target) (one :source))]
                                        (on-branch config :target add!)
                                        (drop! conn)
                                        (act (merge records (one :db)))))))))]
              (collect! conn (heads-only)))
            (is (= 2 @reads) "one attempt")
            (is (= "bytes" (k/get (:store @conn) blob nil {:sync? true})))))))))

(deftest a-reset-does-not-tell-what-the-branch-was
  (testing "the parents given to `force-branch!` leave out the commit in between"
    (with-db* {:schema-flexibility :write :keep-history? false}
      (fn [conn config]
        (d/transact conn [{:db/ident :blob :db/valueType :db.type/store-ref
                           :db/cardinality :db.cardinality/one}])
        (let [blob (random-uuid)
              store (:store @conn)
              add! #(d/transact % [{:db/id 1000 :blob blob}])
              drop! #(d/transact % [[:db/retract 1000 :blob blob]])
              attempt (first-readings)
              second? (atom false)
              read-all @#'gc/read-all]
          (k/assoc store blob "bytes" {:sync? true})
          (doseq [branch [:a :source :target]] (d/branch! conn :db branch))
          (on-branch config :source add!)
          (Thread/sleep 5)
          (with-redefs [gc/read-all
                        (fn [store keys]
                          (let [n (attempt keys)]
                            (async/thread
                              (let [one #(async/<!! (read-all store [%]))
                                    rest* #(async/<!! (read-all store (remove #{:a} keys)))]
                                (cond
                                  (= 1 n) (let [records (one :a)]
                                            (on-branch config :a add!)
                                            (on-branch config :source drop!)
                                            (reset! second? true)
                                            (merge records (rest*)))
                                  (and (not (some #{:branches} keys)) (compare-and-set! second? true false))
                                  (let [records (rest*)
                                        before (get-in (k/get store :a nil {:sync? true}) [:meta :datahike/parents])]
                                    (on-branch config :target add!)
                                    (dv/force-branch! (dv/branch-as-db store :db) :a before)
                                    (Thread/sleep 5)
                                    (merge records (one :a)))
                                  :else (async/<!! (read-all store keys)))))))]
            (collect! conn (heads-only)))
          (is (= 2 (attempt)))
          (is (= "bytes" (k/get store blob nil {:sync? true}))))))))

(deftest a-root-that-expired-since-the-reaping-can-be-renewed
  (with-db* {}
    (fn [conn _]
      (let [key (random-uuid)
            _ (k/assoc (:store @conn) key "bytes" {:sync? true})
            root (<?? S (roots/root! @conn {:kind :checkpoint :record {:datahike.gc/keys #{key}}}))
            reap roots/reap-expired!
            late? (atom false)
            expired? roots/expired?]
        (Thread/sleep 5)
        (with-redefs [roots/reap-expired! (fn [& args]
                                            (async/go (let [remaining (async/<! (apply reap args))]
                                                        (reset! late? true)
                                                        remaining)))
                      roots/expired? (fn [& args] (or @late? (apply expired? args)))]
          (collect! conn (Date.)))
        (is (contains? (<?? S (roots/roots (:store @conn))) root))
        (is (= "bytes" (k/get (:store @conn) key nil {:sync? true})))))))

(deftest a-branch-may-have-any-name
  (testing "a name that is also a key of records does not hide a new branch"
    (let [read-all @#'gc/read-all acted (atom false)]
      (with-db* {:commit-graph? false}
        (fn [conn config]
          (d/branch! conn :db :datahike.gc/rev)
          (write-all! conn "a")
          (with-redefs [gc/read-current ; without revisions
                        (fn [store key] (async/go [(async/<! (k/get store key ::gc/absent)) nil]))
                        gc/read-all (fn [store keys]
                                      (when (and (not (some #{:branches} keys)) (compare-and-set! acted false true))
                                        (d/branch! conn :db :copy)
                                        (write-all! conn "b"))
                                      (read-all store keys))]
            (collect! conn (Date.)))
          (d/release conn)
          (is (= [#{"a"} 2000] (prefixes config :copy))))))))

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
