(ns datahike.test.branch-source-test
  "What `branch!` copies when others write and collect at the same time."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.gc :as gc]
            [datahike.gc-roots :as roots]
            [datahike.store :as ds]
            [konserve.core :as k])
  (:import [clojure.lang ExceptionInfo]))

(defn- file-store [id]
  {:backend :file :id id
   :path (str (System/getProperty "java.io.tmpdir") "/dh-branch-source-" id)})

(defn- with-db* [store f]
  (let [config {:store store :schema-flexibility :read}]
    (d/create-database config)
    (let [conn (d/connect config)]
      (try (f conn config)
           (finally (d/release conn)
                    (d/delete-database config))))))

(defn- names
  "All names in `branch`, read from the store by a new connection."
  [config branch]
  (let [conn (d/connect (assoc config :branch branch))]
    (try (set (d/q '[:find [?n ...] :where [_ :name ?n]] @conn))
         (finally (d/release conn)))))

(defn- error-type [f]
  (try (f) nil
       (catch ExceptionInfo e (:type (ex-data e)))))

(defn- while-branching
  "Call `(branch)`, and `(action)` in the middle of it: when it has read its
  source and prepares the `nth` record made from it."
  [nth action branch]
  (let [config->stored ds/config->stored
        thread (Thread/currentThread)
        calls (atom 0)
        acting? (atom false)]
    (with-redefs [ds/config->stored ; for the root, then for the head
                  (fn [config]
                    (when (and (identical? thread (Thread/currentThread))
                               (not @acting?)
                               (= nth (swap! calls inc)))
                      (reset! acting? true)
                      (try (action) (finally (reset! acting? false))))
                    (config->stored config))]
      (let [result (branch)]
        (is (<= nth @calls) "the action took place")
        result))))

(defn- rename-all!
  "Replace every index node, so that nothing keeps those of the commit before."
  [conn prefix]
  (d/transact conn (mapv #(hash-map :db/id (inc %) :name (str prefix %)) (range 2000))))

(defn- move-and-collect! [conn]
  (rename-all! conn "later")
  (Thread/sleep 5)
  @(d/gc-storage conn (java.util.Date.) {:min-age-ms 0}))

(defn- open-roots [conn]
  (roots/roots (:store @conn) {:sync? true}))

(deftest a-collection-does-not-take-the-source
  (doseq [nth [1 2]]
    (testing (str "a branch, at record " nth)
      (with-db* (file-store (random-uuid))
        (fn [conn config]
          (rename-all! conn "n")
          (Thread/sleep 5)
          (while-branching nth #(move-and-collect! conn) #(d/branch! conn :db :new))
          (is (= {} (open-roots conn)) "the root is released")
          (d/release conn) ; which has the index nodes in memory
          (is (= 2000 (count (names config :new)))))))
    (testing (str "a commit, at record " nth)
      (with-db* (file-store (random-uuid))
        (fn [conn config]
          (rename-all! conn "n")
          (Thread/sleep 5)
          (let [commit (d/commit-id @conn)
                error (while-branching nth #(move-and-collect! conn)
                                       (fn [] (error-type #(d/branch! conn commit :new))))]
            (is (= {} (open-roots conn)))
            (if (= 1 nth)
              (do (is (= :from-branch-does-not-point-to-existing-branch-or-commit error))
                  (is (= #{:db} (d/branches conn))))
              (do (is (nil? error))
                  (d/release conn)
                  (is (= 2000 (count (names config :new))))))))))))

(deftest a-running-collection
  (with-db* (file-store (random-uuid))
    (fn [conn _]
      (d/transact conn [{:name "a"}])
      (let [commit (d/commit-id @conn)
            _ (d/transact conn [{:name "b"}])]
        (with-redefs [gc/cutoff-collections (constantly {:active 1 :generation 1})]
          (is (= :branch/gc-running (error-type #(d/branch! conn commit :by-commit))))
          (is (= {} (open-roots conn)))
          (testing "keeps the head of a branch"
            (d/branch! conn :db :by-branch)
            (d/branch! conn (d/commit-id @conn) :by-head)))
        (is (= #{:db :by-branch :by-head} (d/branches conn)))))))

(deftest a-deleted-branch-until-it-is-collected
  (with-db* (file-store (random-uuid))
    (fn [conn config]
      (d/transact conn [{:name "a"}])
      (d/branch! conn :db :old)
      (d/delete-branch! conn :old)
      (d/branch! conn :old :new)
      (is (= #{"a"} (names config :new)))
      (testing "its name can be used again"
        (d/transact conn [{:name "b"}])
        (d/branch! conn :db :old)
        (is (= #{"a" "b"} (names config :old)))))))

(deftest another-creator-is-not-overwritten
  (with-db* (file-store (random-uuid))
    (fn [conn config]
      (d/transact conn [{:name "a"}])
      (is (= :branch-already-exists
             (while-branching
              1
              (fn []
                (d/branch! conn :db :new)
                (let [new (d/connect (assoc config :branch :new))]
                  (d/transact new [{:name "theirs"}])
                  (d/release new)))
              (fn [] (error-type #(d/branch! conn :db :new))))))
      (is (= #{"a" "theirs"} (names config :new))))))

(deftest a-tiered-store-is-asked-for-the-current-state
  (let [id (random-uuid)]
    (with-db* {:backend :tiered :id id
               :frontend-config {:backend :memory :id id}
               :backend-config (file-store id)}
      (fn [conn config]
        (let [store (:store @conn)
              ;; as if another process had done it: the frontend does not know
              elsewhere (fn [key f]
                          (let [stale (k/get store key nil {:sync? true})]
                            (f)
                            (k/assoc (:frontend-store store) key stale {:sync? true})))]
          (d/transact conn [{:name "a"}])
          (elsewhere :db #(d/transact conn [{:name "b"}]))
          (d/branch! conn :db :new)
          (is (= #{"a" "b"} (names config :new)))
          (elsewhere :branches
                     (fn []
                       (d/branch! conn :db :taken)
                       (let [taken (d/connect (assoc config :branch :taken))]
                         (d/transact taken [{:name "theirs"}])
                         (d/release taken))))
          (is (= :branch-already-exists (error-type #(d/branch! conn :db :taken))))
          (is (= #{"a" "b" "theirs"} (names config :taken))))))))

(deftest commits-copied-from-another-store
  (with-db* (file-store (random-uuid))
    (fn [source _]
      (d/transact source [{:name "a"}])
      (with-db* (file-store (random-uuid))
        (fn [conn config]
          (let [copy! (fn []
                        (doseq [key (map :key (k/keys (:store @source) {:sync? true}))
                                :when (uuid? key)]
                          (k/assoc (:store @conn) key
                                   (k/get (:store @source) key nil {:sync? true}) {:sync? true}))
                        (d/commit-id @source))]
            (testing "can be branched from, and the branch opened here"
              (d/branch! conn (copy!) :theirs)
              (is (= #{"a"} (names config :theirs))))
            (testing "can be fast-forwarded to, and the branch opened again"
              (d/transact source [{:name "b"}])
              (let [theirs (d/connect (assoc config :branch :theirs))]
                (d/fast-forward! theirs (copy!))
                (d/release theirs {:sync? true}))
              (is (= #{"a" "b"} (names config :theirs))))))))))
