(ns datahike.test.versioning-fencing-test
  (:require [clojure.core.async :as a]
            [datahike.registry :as registry]
            [datahike.gc-roots :as roots]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.versioning :as v]
            [konserve.core :as k])
  (:import [java.util.concurrent CyclicBarrier TimeUnit]
           [java.util.concurrent.atomic AtomicInteger]))

(defn- cfg [tag]
  (let [id (random-uuid)]
    {:store {:backend :file
             :path (str (System/getProperty "java.io.tmpdir") "/dh-versioning-fence-" tag "-" id)
             :id id}
     :keep-history? false
     :schema-flexibility :write}))

(defn- call-result [f]
  (try
    (f)
    ::ok
    (catch Throwable e e)))

(defn- await-result [f]
  (deref f 30000 ::timed-out))

(defn- revisioned-read? [args]
  (boolean (some #(and (map? %) (:with-revision? %)) args)))

(deftest concurrent-branch-creations-compose-in-the-registry
  (testing "two creators of different branches cannot overwrite one another's
            update to the :branches GC whitelist"
    (let [c (cfg "different")]
      (d/delete-database c)
      (d/create-database c)
      (let [conn (d/connect c)
            store (:store @conn)
            orig-get k/get
            reads (AtomicInteger.)
            barrier (CyclicBarrier. 2)]
        (try
          (with-redefs [k/get (fn [s key & args]
                                (let [result (apply orig-get s key args)]
                                  (when (and (= key :branches)
                                             (revisioned-read? args)
                                             (<= (.incrementAndGet reads) 2))
                                    (.await barrier 30 TimeUnit/SECONDS))
                                  result))]
            (let [a (future (call-result #(v/branch! conn :db :a)))
                  b (future (call-result #(v/branch! conn :db :b)))]
              (is (= [::ok ::ok] [(await-result a) (await-result b)]))))
          (is (= #{:db :a :b} (k/get store :branches nil {:sync? true})))
          (is (some? (k/get store :a nil {:sync? true})))
          (is (some? (k/get store :b nil {:sync? true})))
          (finally
            (d/release conn)
            (d/delete-database c)))))))

(deftest concurrent-creators-of-one-name-have-one-winner
  (testing "the target head itself is conditional, including when the key is
            absent, so equal-name creators cannot silently overwrite"
    (let [c (cfg "same")]
      (d/delete-database c)
      (d/create-database c)
      (let [conn (d/connect c)
            store (:store @conn)
            orig-get k/get
            reads (AtomicInteger.)
            barrier (CyclicBarrier. 2)]
        (try
          (let [results
                (with-redefs [k/get (fn [s key & args]
                                      (let [result (apply orig-get s key args)]
                                        (when (and (= key :same)
                                                   (revisioned-read? args)
                                                   (<= (.incrementAndGet reads) 2))
                                          (.await barrier 30 TimeUnit/SECONDS))
                                        result))]
                  (let [a (future (call-result #(v/branch! conn :db :same)))
                        b (future (call-result #(v/branch! conn :db :same)))]
                    [(await-result a) (await-result b)]))
                errors (remove #{::ok} results)]
            (is (= 1 (count (filter #{::ok} results))))
            (is (= 1 (count errors)))
            (is (= :branch-already-exists (:type (ex-data (first errors))))))
          (is (= #{:db :same} (k/get store :branches nil {:sync? true})))
          (finally
            (d/release conn)
            (d/delete-database c)))))))

(deftest concurrent-create-and-delete-compose-in-the-registry
  (testing "a branch deletion and an unrelated creation both survive"
    (let [c (cfg "create-delete")]
      (d/delete-database c)
      (d/create-database c)
      (let [conn (d/connect c)
            store (:store @conn)]
        (v/branch! conn :db :old)
        (let [orig-get k/get
              reads (AtomicInteger.)
              barrier (CyclicBarrier. 2)]
          (try
            (with-redefs [k/get (fn [s key & args]
                                  (let [result (apply orig-get s key args)]
                                    (when (and (= key :branches)
                                               (revisioned-read? args)
                                               (<= (.incrementAndGet reads) 2))
                                      (.await barrier 30 TimeUnit/SECONDS))
                                    result))]
              (let [created (future (call-result #(v/branch! conn :db :new)))
                    deleted (future (call-result #(v/delete-branch! conn :old)))]
                (is (= [::ok ::ok]
                       [(await-result created) (await-result deleted)]))))
            (is (= #{:db :new} (k/get store :branches nil {:sync? true})))
            (finally
              (d/release conn)
              (d/delete-database c))))))))

(deftest concurrent-database-creation-has-one-winner
  (testing "the initial :db head is claimed with an absent-key CAS"
    (let [c (cfg "database")
          orig-get k/get
          reads (AtomicInteger.)
          barrier (CyclicBarrier. 2)]
      (d/delete-database c)
      (try
        (let [results
              (with-redefs [k/get (fn [s key & args]
                                    (let [result (apply orig-get s key args)]
                                      (when (and (= key :db)
                                                 (nil? result)
                                                 (<= (.incrementAndGet reads) 2))
                                        (.await barrier 30 TimeUnit/SECONDS))
                                      result))]
                (let [a (future (call-result #(d/create-database c)))
                      b (future (call-result #(d/create-database c)))]
                  [(await-result a) (await-result b)]))
              errors (remove #{::ok} results)]
          (is (= 1 (count (filter #{::ok} results))))
          (is (= 1 (count errors)))
          ;; Filestore may refuse the second store creator before Datahike
          ;; reaches its :db CAS. Object stores let both connect and the CAS is
          ;; the arbiter. Either is a safe, explicit loser.
          (is (or (= :db-already-exists (:type (ex-data (first errors))))
                  (re-find #"File store already exists" (ex-message (first errors))))
              (pr-str {:class (class (first errors))
                       :message (ex-message (first errors))
                       :data (ex-data (first errors))
                       :cause (some-> (ex-cause (first errors)) class)}))
          (is (d/database-exists? c)))
        (finally
          (d/delete-database c))))))

(deftest database-creation-passes-the-absent-revision
  (let [c (cfg "database-option")
        orig-assoc k/assoc
        db-opts (atom nil)]
    (d/delete-database c)
    (try
      (with-redefs [k/assoc (fn [store key value & args]
                              (when (= key :db)
                                (reset! db-opts (last args)))
                              (apply orig-assoc store key value args))]
        (d/create-database c))
      (is (= k/absent (:expected-revision @db-opts))
          "the check-then-create path closes its race at the mutable head write")
      (finally
        (d/delete-database c)))))

(deftest a-legacy-database-heals-instead-of-refusing
  (testing "A database upgraded in place has no :revision in its konserve
            metadata, and konserve refuses :expected-revision nil loudly. The
            branch head heals through commit! (first write unconditional), but
            :branches is written by NOTHING except the branch operations
            themselves — so passing the nil through made every branch operation
            on a legacy database fail forever, with no write that could heal it.
            Transacting first does not help and this test proves that too."
    (let [c {:store {:backend :memory
                     :id #uuid "a17e2a71-0000-0000-0000-000000000201"}
             :schema-flexibility :read
             :keep-history? false}
          _ (d/delete-database c)
          _ (d/create-database c)
          conn (d/connect c)
          store (:store @(:wrapped-atom conn))]
      (try
        ;; make the store look exactly like an upgraded-in-place database
        (doseq [key [:branches :db]]
          (swap! (:state store) update key (fn [[m v]] [(dissoc m :revision) v])))
        (is (some? @(d/transact! conn {:tx-data [{:legacy/n 1}]}))
            "transacting a legacy head self-heals (first commit unfenced)")
        (is (contains? (v/branch! conn :db :feature) :feature)
            "and creating a branch on the legacy registry heals the same way")
        (is (contains? (set (v/branches (:store @(:wrapped-atom conn)))) :feature))
        (v/delete-branch! conn :feature)
        (is (not (contains? (set (v/branches (:store @(:wrapped-atom conn)))) :feature))
            "as does deleting one — the registry now carries a revision")
        (finally (d/release conn))))))

(deftest failed-force-cannot-unregister-a-concurrent-winner
  (let [config {:store {:backend :memory :id (random-uuid)}
                :schema-flexibility :read :keep-history? true :commit-graph? true}
        _ (d/create-database config)
        conn (d/connect config)
        batch k/multi-assoc
        first? (atom true)
        writing (promise)
        resume (promise)]
    (try
      (let [before @conn
            _ (d/transact conn [{:item "winner"}])
            after @conn
            publish #(v/force-branch! % :candidate #{(d/commit-id %)})]
        (with-redefs [k/multi-assoc
                      (fn [& args]
                        (if (compare-and-set! first? true false)
                          (do (deliver writing true)
                              (await-result resume)
                              (throw (ex-info "failed values" {:type ::failed-values})))
                          (apply batch args)))]
          (let [failed (future (call-result #(publish before)))]
            (try
              (is (true? (await-result writing)))
              (is (= #{:db} (v/branches conn)) "nothing to roll back before values land")
              (is (= ::ok (await-result (future (call-result #(publish after))))))
              (finally (deliver resume true)))
            (is (= ::failed-values (:type (ex-data (await-result failed)))))
            (is (= #{:candidate :db} (v/branches conn)))
            (is (= (d/commit-id after) (d/commit-id @conn)))
            (is (some? (k/get (:store @conn) :candidate nil {:sync? true}))))))
      (finally (d/release conn true) (d/delete-database config)))))

(defn- async-result [ch]
  (let [[result src] (a/alts!! [ch (a/timeout 30000)])]
    (cond
      (not= ch src) (throw (ex-info "Async operation timed out" {}))
      (instance? Throwable result) (throw result)
      :else result)))

(deftest queued-writers-share-a-turn-until-completion
  (let [key (random-uuid)
        wait (a/chan)
        started (promise)
        events (atom [])
        leader (registry/ordered! key false #(do (deliver started true) wait))
        follower (registry/ordered! key false #(do (swap! events conj :second)
                                                   (a/go (ex-info "failed" {}))))
        last-op (future (registry/ordered! key true #(swap! events conj :last)))]
    (try
      (is (true? (await-result started)))
      (is (= :independent (await-result
                           (future (registry/ordered! (random-uuid) true (constantly :independent))))))
      (is (empty? @events))
      (finally (a/close! wait)))
    (is (nil? (async-result leader)))
    (is (thrown-with-msg? Exception #"failed" (async-result follower)))
    (is (= [:second :last] (await-result last-op)))))

(deftest local-contention-and-an-independent-writer
  (doseq [[config n] [[{:store {:backend :memory :id (random-uuid)}} 128]
                      [(cfg "mixed") 12]]]
    (d/create-database config)
    (let [conn (d/connect config)
          base (d/commit-id @conn)
          store (:store @conn)
          names (mapv #(keyword (str "job-" %)) (range n))
          run (fn [jobs]
                (let [start (promise)
                      tasks (mapv (fn [i [f branch]]
                                    (future
                                      (await-result start)
                                      (call-result
                                       #(if (even? i)
                                          (f branch {:sync? true})
                                          (async-result (f branch {:sync? false}))))))
                                  (range) jobs)]
                  (deliver start true)
                  (is (= {::ok (count jobs)} (frequencies (map await-result tasks))))))
          create #(v/branch! conn :db %1 %2)
          drop-branch #(v/delete-branch! conn %1 %2)
          jobs #(map (partial vector %1) %2)
          [left right] (split-at (quot n 2) names)]
      (try
        (run (jobs create left))
        (is (= (conj (set left) :db) (v/branches conn)))
        (run (interleave (jobs create right) (jobs drop-branch left)))
        (is (= (conj (set right) :db) (v/branches conn)))
        ;; Bypass local admission with a backend write between read and CAS.
        (let [write k/assoc
              injected? (atom false)]
          (with-redefs [k/assoc (fn [s key & args]
                                  (when (and (= :branches key)
                                             (compare-and-set! injected? false true))
                                    (write s :external (k/get s :db nil {:sync? true}) {:sync? true})
                                    (write s key (conj (set right) :db :external) {:sync? true}))
                                  (apply write s key args))]
            (v/delete-branch! conn (first right)))
          (is @injected?))
        (run (jobs drop-branch (rest right)))
        (is (= #{:db :external} (v/branches conn)))
        (is (= {} (roots/roots store {:sync? true})))
        (is (= base (d/commit-id @conn)))
        (finally (d/release conn true) (d/delete-database config))))))

(deftest interrupted-waiter-cannot-release-the-next-writer-early
  (let [key (random-uuid)
        blocker (a/chan)
        leader (registry/ordered! key false (constantly blocker))
        cancelled (future
                    (.interrupt (Thread/currentThread))
                    (try (registry/ordered! key true (constantly :unexpected))
                         (catch InterruptedException _ :cancelled)))
        _ (is (= :cancelled (await-result cancelled)))
        next-op (registry/ordered! key false #(a/go :done))]
    (try
      (is (= :waiting (let [[value source] (a/alts!! [next-op (a/timeout 100)])]
                        (if (= source next-op) value :waiting))))
      (finally (a/close! blocker)))
    (is (nil? (async-result leader)))
    (is (= :done (async-result next-op)))))

(deftest creator-sees-an-unregistered-head
  (let [config {:store {:backend :memory :id (random-uuid)} :schema-flexibility :read}
        _ (d/create-database config)
        conn (d/connect config)
        store (:store @conn)
        write k/assoc
        read-key k/get
        installed (promise)
        observed (promise)
        resume (promise)]
    (try
      (v/branch! conn :db :old)
      (d/transact conn [{:value "new"}])
      (with-redefs [k/assoc (fn [s key & args]
                              (let [result (apply write s key args)]
                                (when (and (= key :same) (not (realized? installed)))
                                  (deliver installed result)
                                  (await-result resume))
                                result))
                    k/get (fn [s key & args]
                            (let [result (apply read-key s key args)]
                              (when (and (= key :same) (realized? installed))
                                (deliver observed true))
                              result))]
        (let [creator (future (call-result #(v/branch! conn :db :same)))
              _ (is (not= ::timed-out (await-result installed)))
              other (future (call-result #(v/branch! conn :old :same)))]
          (try (is (true? (await-result observed)))
               (finally (deliver resume true)))
          (is (= ::ok (await-result creator)))
          (is (= :branch-already-exists (:type (ex-data (await-result other)))))
          (is (= (d/commit-id @conn)
                 (get-in (k/get store :same nil {:sync? true}) [:meta :datahike/commit-id])))))
      (finally (d/release conn true) (d/delete-database config)))))
