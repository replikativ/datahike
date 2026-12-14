(ns datahike.test.migrate-resume-build-test
  "`{:build-indexes? true :resume? true}`: an interrupted index build continues
   from its checkpoint and publishes the database an uninterrupted build would.

   What a resumed build may reuse, and what the tests pin:

     trees     each finished tree is flushed and named in a durable GC root
               whose id is derived from the source and the options
     spool     reused when its manifest checks out file by file and its digest
               equals the one the checkpoint recorded; otherwise re-spooled,
               and the trees are kept only if the new digest is the same

   Crashes are injected between two trees, in the middle of a sort and in the
   middle of the spool; the target is a `:file` store, reconnected after each."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.gc-guard :as guard]
            [datahike.gc-roots :as roots]
            [datahike.migrate :as m]
            [datahike.migrate.fs :as fs]
            [datahike.migrate.init :as init]
            [datahike.migrate.sort :as msort]
            [konserve.core :as k]
            [konserve.store :as ks]
            [datahike.store :as dh-store]))

(def ^:private schema
  [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}
   {:db/ident :score :db/valueType :db.type/long :db/cardinality :db.cardinality/one
    :db/index true}
   {:db/ident :tag :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}
   {:db/ident :pal :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}])

(defn- cfg [backend]
  (cond-> {:store {:backend backend :id (java.util.UUID/randomUUID)}
           :keep-history? true :schema-flexibility :write
           :index :datahike.index/persistent-set}
    (= :file backend) (assoc-in [:store :path] (fs/temp-store-path! "dh-resume-build-"))))

(defn- dump! []
  (let [c (cfg :memory)
        _ (d/create-database c)
        conn (d/connect c)
        store (ks/create-store {:backend :memory :id (java.util.UUID/randomUUID)} {:sync? true})
        target {:store store :prefix "resume-build"}]
    (d/transact conn schema)
    (doseq [k (range 10)]
      (d/transact conn (vec (for [i (range 6)]
                              {:name (str "e" k "-" i) :score (* k i) :tag [(keyword (str "t" i))]}))))
    (doseq [k (range 10)]
      (d/transact conn [{:db/id [:name (str "e" k "-0")] :score (- k)}
                        [:db/retract [:name (str "e" k "-1")] :tag :t1]
                        {:db/id [:name (str "e" k "-2")] :pal [:name (str "e" k "-3")]}]))
    (d/transact conn [[:db/retractEntity [:name "e3-4"]]])
    (m/export-db @conn target {:history? true :chunk-size 50})
    (d/release conn) (d/delete-database c)
    target))

(defn- fingerprint [db]
  {:history (mapv (juxt :e :a :v :tx :added) (d/datoms (d/history db) :eavt))
   :avet (mapv (juxt :e :a :v :tx) (d/datoms db :avet))
   :max-eid (:max-eid db) :max-tx (:max-tx db) :hash (:hash db)})

(defn- create! [c] (d/create-database c) (d/connect c))

(defn- of-build
  "The roots in registry `reg` that belong to build `bid` — one per run."
  [reg bid]
  (into {} (filter (fn [[_ e]] (= (str bid) (str (get-in e [:owner :datahike/import]))))) reg))
(defn- crash! [conn] (try (d/release conn) (catch Throwable _ nil)))
(defn- teardown [conn] (let [c (:config @conn)] (crash! conn) (d/delete-database c)))

(defn- reference [dump]
  (let [conn (create! (cfg :memory))]
    (try (m/import-db conn dump {:sync? true :build-indexes? true :sort-buffer 64})
         (fingerprint @conn)
         (finally (teardown conn)))))

(defn- opts [scratch] {:sync? true :build-indexes? true :resume? true
                       :scratch-dir scratch :sort-buffer 64 :spool-chunk-size 50})

(defn- scratch-of
  "The build's scratch directory under `scratch`, or nil. Its name carries the
   build id and the target store."
  [scratch id]
  (some #(when (and (.startsWith ^String % (str "dh-import-" id))
                    (not (.endsWith ^String % ".lock")))
           (str scratch "/" %))
        (or (fs/list-names scratch) [])))

(defn- scratch-dirs
  "The build scratch directories under `scratch`, without their sibling lock
   files."
  [scratch]
  (filter #(and (.startsWith ^String % "dh-import-") (not (.endsWith ^String % ".lock")))
          (or (fs/list-names scratch) [])))

(defn- fail-nth-tree
  "The k-th tree build throws: trees 1..k-1 are built and checkpointed."
  [k f]
  (let [n (atom 0)
        orig @#'init/build-index!]
    (with-redefs [init/build-index! (fn [& args]
                                      (when (= k (swap! n inc))
                                        (throw (ex-info "injected: tree build died" {:error :test/injected})))
                                      (apply orig args))]
      (f))))

(defn- fail-mid-sort
  "The k-th external sort reads half its input, then throws."
  [k f]
  (let [n (atom 0)
        orig msort/external-sort-to-file]
    (with-redefs [msort/external-sort-to-file
                  (fn [records & more]
                    (if (= k (swap! n inc))
                      (do (dorun (take 100 records))
                          (throw (ex-info "injected: sort died" {:error :test/injected})))
                      (apply orig records more)))]
      (f))))

(defn- count-tree-builds [f]
  (let [n (atom 0)
        orig @#'init/build-index!]
    (with-redefs [init/build-index! (fn [& args] (swap! n inc) (apply orig args))]
      (let [r (f)] [r @n]))))

(defn- interrupt-and-resume
  "First run under `inject` (must throw), then a resume in a NEW connection.
   `between` runs on the scratch dir between the two."
  [dump inject & {:keys [between]}]
  (let [c (cfg :file)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        conn (create! c)
        err (try (inject #(m/import-db conn dump (opts scratch))) nil
                 (catch Exception e (ex-data e)))
        _ (crash! conn)
        conn (d/connect c)
        roots-before (roots/roots (:store @conn) {:sync? true})
        _ (when between (between scratch (:import-id err)))
        [rep builds] (count-tree-builds #(m/import-db conn dump (opts scratch)))]
    (try
      {:err err :roots-before roots-before :report rep :builds builds
       :fp (fingerprint @conn) :scratch scratch
       :roots-after (roots/roots (:store @conn) {:sync? true})}
      (finally (teardown conn)))))

(deftest a-crash-between-trees-keeps-the-finished-trees
  (let [dump (dump!)
        ref (reference dump)
        r (interrupt-and-resume dump #(fail-nth-tree 3 %))]
    (is (= :import/build-interrupted (:error (:err r))) "precondition: the first run died")
    (is (seq (of-build (:roots-before r) (:import-id (:err r)))) "its checkpoint root outlived it")
    (is (= (:import-id (:err r)) (:import-id (:report r))) "the resume found it by the derived id")
    (is (= ref (:fp r)) "the published database equals an uninterrupted build's")
    (is (true? (:verified? (:report r))))
    (is (true? (:resumed? (:report r))))
    (is (true? (:spool-reused? (:report r))) "the spool was reused, not re-read")
    (is (= 2 (:trees-reused (:report r))) "the two finished trees were reused")
    (is (= 4 (:builds r)) "and only the other four were built")
    (is (= (keys (of-build (:roots-before r) (:import-id (:err r))))
           (keys (of-build (:roots-after r) (:import-id (:report r)))))
        "the resume released its own root on success, and left the adopted one to expire")
    (is (nil? (scratch-of (:scratch r) (:import-id (:report r))))
        "and the scratch deleted")))

(deftest a-crash-in-the-middle-of-a-sort
  (let [dump (dump!)
        ref (reference dump)
        ;; sort 2 is the :aevt family's, after :eavt's two trees
        r (interrupt-and-resume dump #(fail-mid-sort 2 %))]
    (is (= :import/build-interrupted (:error (:err r))))
    (is (= ref (:fp r)))
    (is (true? (:verified? (:report r))))
    (is (= 2 (:trees-reused (:report r))) ":eavt's trees survived")
    (is (= 4 (:builds r)))))

(deftest a-finished-family-leaves-no-sorted-file-behind
  (let [dump (dump!)
        c (cfg :file)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        conn (create! c)
        ;; tree 4 is :aevt's temporal: :eavt finished, :aevt's sort still owned
        err (try (fail-nth-tree 4 #(m/import-db conn dump (opts scratch))) nil
                 (catch Exception e (ex-data e)))
        dir (scratch-of scratch (:import-id err))
        manifest (read-string (slurp (str dir "/spool.edn")))
        listed (set (concat (:files manifest) (:schema-files manifest) ["spool.edn" ".lock"]))
        others (remove listed (fs/list-names dir))]
    (is (some? (:import-id err)))
    (is (<= (count others) 1) (str "at most the in-flight family's sorted file, got " (vec others)))
    (m/abandon-import! conn {:import-id (:import-id err) :scratch-dir scratch})
    (teardown conn)))

(deftest a-damaged-spool-is-re-spooled-and-the-trees-kept
  (let [dump (dump!)
        ref (reference dump)
        r (interrupt-and-resume
           dump #(fail-nth-tree 3 %)
           :between (fn [scratch id]
                      (let [dir (scratch-of scratch id)
                            f (first (:files (read-string (slurp (str dir "/spool.edn")))))]
                        (spit (str dir "/" f) "garbage" :append true))))]
    (is (= ref (:fp r)))
    (is (false? (:spool-reused? (:report r))) "the damaged spool was not trusted")
    (is (= 2 (:trees-reused (:report r))) "the re-spooled records had the same digest, so the trees stand")))

(deftest a-crash-while-spooling-starts-the-spool-over
  (let [dump (dump!)
        ref (reference dump)
        n (atom 0)
        boom (map (fn [r] (when (= 150 (swap! n inc)) (throw (ex-info "injected" {}))) r))
        c (cfg :file)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        conn (create! c)]
    ;; the same transform with a throw injected: the caller says so with the
    ;; same :resume-key (a CHANGED transform is refused, see below)
    (is (thrown? Exception (m/import-db conn dump (assoc (opts scratch) :xform boom :resume-key "id-v1"))))
    (crash! conn)
    (let [conn (d/connect c)
          rep (m/import-db conn dump (assoc (opts scratch) :xform (map identity) :resume-key "id-v1"))]
      (is (= ref (fingerprint @conn)))
      (is (false? (:spool-reused? rep)))
      (is (zero? (:trees-reused rep)))
      (is (true? (:verified? rep)))
      (teardown conn))))

(deftest resuming-a-published-build-only-verifies
  (let [dump (dump!)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        conn (create! (cfg :file))
        first-rep (m/import-db conn dump (opts scratch))
        before (fingerprint @conn)
        again (m/import-db conn dump (opts scratch))]
    (is (true? (:verified? first-rep)))
    (is (= before (fingerprint @conn)))
    (is (= {:status :complete} (:resumed-from again)))
    (is (true? (:verified? again)))
    (is (= (:tx-count first-rep) (:tx-count again)))
    (teardown conn)))

(deftest abandon-import-gives-the-build-up
  (let [dump (dump!)
        c (cfg :file)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        conn (create! c)
        err (try (fail-nth-tree 3 #(m/import-db conn dump (opts scratch))) nil
                 (catch Exception e (ex-data e)))
        id (:import-id err)
        res (m/abandon-import! conn {:import-id id :scratch-dir scratch})]
    (is (= [id] (:released res)))
    (is (empty? (of-build (roots/roots (:store @conn) {:sync? true}) id)))
    (is (nil? (scratch-of scratch id)))
    (let [rep (m/import-db conn dump (opts scratch))]
      (is (false? (:resumed? rep)) "the next run starts over")
      (is (zero? (:trees-reused rep)))
      (is (true? (:verified? rep))))
    (teardown conn)))

;; ---------------------------------------------------------------------------
;; review findings (#1130)

(defn- crashed-target
  "A file target whose resumable build died at the 3rd tree. [conn cfg scratch err]"
  [dump]
  (let [c (cfg :file)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        conn (create! c)
        err (try (fail-nth-tree 3 #(m/import-db conn dump (opts scratch))) nil
                 (catch Exception e (ex-data e)))]
    (crash! conn)
    [(d/connect c) c scratch err]))

(defn- refusal [f] (try (f) nil (catch Exception e (:error (ex-data e)))))

(deftest changed-options-are-refused-not-published
  (testing "A resume under different options used to reuse the spool the old
            options wrote and publish it — counts replayed from the old manifest,
            so verification could not see it."
    (let [dump (dump!)
          [conn _ scratch _] (crashed-target dump)]
      (is (= :import/resume-mismatch
             (refusal #(m/import-db conn dump (assoc (opts scratch) :eids :allocate))))
          "another :eids")
      (is (= :import/resume-mismatch
             (refusal #(m/import-db conn dump (assoc (opts scratch)
                                                     :xform (remove (fn [r] (= :score (nth r 1))))
                                                     :resume-key "drop-score"))))
          "another transform")
      (is (= :import/resume-needs-key
             (refusal #(m/import-db conn dump (assoc (opts scratch) :xform (map identity)))))
          "a transform it cannot compare")
      (is (empty? (d/q '[:find ?e :where [?e :name _]] @conn)) "and nothing was published")
      (teardown conn))))

(deftest a-collection-between-crash-and-resume-spares-the-checkpoint
  (let [dump (dump!)
        ref (reference dump)
        [conn _ scratch _] (crashed-target dump)]
    (d/gc-storage conn (java.util.Date.) {:min-age-ms 0})
    (let [rep (m/import-db conn dump (opts scratch))]
      (is (= 2 (:trees-reused rep)) "the checkpointed trees survived the sweep")
      (is (= ref (fingerprint @conn)))
      (is (true? (:verified? rep))))
    (teardown conn)))

(deftest an-expired-checkpoint-starts-over-correctly
  (let [dump (dump!)
        ref (reference dump)
        c (cfg :file)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        conn (create! c)
        short (assoc (opts scratch) :checkpoint-ttl-ms 300)]
    (try (fail-nth-tree 3 #(m/import-db conn dump short)) (catch Exception _ nil))
    (crash! conn)
    (Thread/sleep 1000)
    (let [conn (d/connect c)]
      (roots/reap-expired! (:store @conn) {:sync? true})
      (d/gc-storage conn (java.util.Date.) {:min-age-ms 0})
      (let [rep (m/import-db conn dump (opts scratch))]
        (is (false? (:resumed? rep)) "the root is gone, so this is a new build")
        (is (zero? (:trees-reused rep)) "and it trusts no tree")
        (is (= ref (fingerprint @conn)))
        (is (true? (:verified? rep))))
      (teardown conn))))

(deftest a-failure-after-publish-is-itself-and-cleans-up
  (testing "The dangling-ref check runs after the publishing commit. Its
            failure is not an interrupted build."
    (let [dump (dump!)
          c (cfg :file)
          scratch (fs/temp-store-path! "dh-resume-scratch-")
          conn (create! c)
          err (with-redefs [m/dangling-refs (fn [& _] (throw (ex-info "injected: after publish"
                                                                      {:error :test/after-publish})))]
                (try (m/import-db conn dump (assoc (opts scratch) :check-refs? true)) nil
                     (catch Exception e (ex-data e))))]
      (is (= :test/after-publish (:error err)) "the original error, not :import/build-interrupted")
      (is (empty? (filter (fn [[_ e]] (get-in e [:owner :datahike/import]))
                          (roots/roots (:store @conn) {:sync? true})))
          "the root is released")
      (is (empty? (scratch-dirs scratch))
          "and the scratch deleted")
      (teardown conn))))

(deftest a-failed-verification-is-itself-publishes-nothing-and-cleans-up
  (testing "Verification runs on the built trees BEFORE the publishing commit.
            Its failure publishes nothing, and it is not an interrupted build:
            a resume would build the same trees and fail it again."
    (let [dump (dump!)
          c (cfg :file)
          scratch (fs/temp-store-path! "dh-resume-scratch-")
          conn (create! c)
          max-eid0 (:max-eid @conn)
          err (with-redefs [m/verification-result
                            (fn [& _] (throw (ex-info "injected: verification failed"
                                                      {:error :test/verify-failed})))]
                (try (m/import-db conn dump (opts scratch)) nil
                     (catch Exception e (ex-data e))))]
      (is (= :test/verify-failed (:error err)) "the original error, not :import/build-interrupted")
      (is (and (= max-eid0 (:max-eid @conn))
               (nil? (get-in @conn [:meta :datahike.import/cursor])))
          "nothing was published")
      (is (empty? (filter (fn [[_ e]] (get-in e [:owner :datahike/import]))
                          (roots/roots (:store @conn) {:sync? true})))
          "the root is released")
      (is (empty? (scratch-dirs scratch))
          "and the scratch deleted")
      (teardown conn))))

(deftest a-crash-between-publish-and-cleanup
  (let [dump (dump!)
        c (cfg :file)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        conn (create! c)
        _ (with-redefs [m/quiet-release-root! (fn [& _] (throw (ex-info "injected: died in cleanup" {})))]
            (try (m/import-db conn dump (opts scratch)) (catch Exception _ nil)))
        _ (crash! conn)
        conn (d/connect c)
        before (fingerprint @conn)
        rep (m/import-db conn dump (opts scratch))]
    (is (= {:status :complete} (:resumed-from rep)) "the publish had landed")
    (is (true? (:verified? rep)))
    (is (= before (fingerprint @conn)))
    (is (empty? (filter (fn [[_ e]] (get-in e [:owner :datahike/import]))
                        (roots/roots (:store @conn) {:sync? true})))
        "the leftover root is released now")
    (is (empty? (scratch-dirs scratch))
        "and the leftover scratch deleted")
    (teardown conn)))

(deftest two-builds-of-one-target-do-not-share-a-spool
  (let [dump (dump!)
        ref (reference dump)
        c (cfg :file)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        conn (create! c)
        run #(try (m/import-db conn dump (opts scratch)) (catch Exception e (ex-data e)))
        a (future (run))
        b (future (run))
        rs [(deref a 120000 ::hung) (deref b 120000 ::hung)]]
    (is (not-any? #{::hung} rs))
    (is (some :verified? rs) "one of them published")
    (is (every? #(or (:verified? %)
                     (#{:import/scratch-in-use :import/build-interrupted} (:error %)))
                rs)
        (str "the other was refused: " (pr-str rs)))
    (is (= ref (fingerprint @conn)))
    (teardown conn)))

(deftest two-targets-from-one-dump-keep-their-own-scratch
  (let [dump (dump!)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        c1 (cfg :file) c2 (cfg :file)
        conn1 (create! c1) conn2 (create! c2)
        e1 (try (fail-nth-tree 3 #(m/import-db conn1 dump (opts scratch))) nil (catch Exception e (ex-data e)))
        e2 (try (fail-nth-tree 3 #(m/import-db conn2 dump (opts scratch))) nil (catch Exception e (ex-data e)))]
    (is (= (:import-id e1) (:import-id e2)) "the same build id: same dump, same options")
    (is (= 2 (count (scratch-dirs scratch)))
        "but two scratch directories")
    (let [r1 (m/import-db conn1 dump (opts scratch))
          r2 (m/import-db conn2 dump (opts scratch))]
      (is (true? (:spool-reused? r1)))
      (is (true? (:spool-reused? r2)) "neither deleted the other's spool")
      (is (= (fingerprint @conn1) (fingerprint @conn2))))
    (teardown conn1) (teardown conn2)))

;; ---------------------------------------------------------------------------
;; review round (Astra 6.3)

(defn- edit-manifest! [scratch id f]
  (let [path (str (scratch-of scratch id) "/spool.edn")]
    (spit path (pr-str (f (read-string (slurp path)))))))

(deftest a-damaged-manifest-is-not-trusted-even-with-intact-files
  (let [dump (dump!)
        ref (reference dump)]
    (testing "counts the checkpoint did not record"
      (let [r (interrupt-and-resume
               dump #(fail-nth-tree 3 %)
               :between (fn [scratch id]
                          (edit-manifest! scratch id #(update-in % [:stats :max-eid] + 1000))))]
        (is (false? (:spool-reused? (:report r))) "re-spooled: the manifest's stats are not the checkpoint's")
        (is (= ref (:fp r)) "and the published maxima are the records', not the manifest's")))
    (testing "a digest that is not the one its file hashes give"
      (let [r (interrupt-and-resume
               dump #(fail-nth-tree 3 %)
               :between (fn [scratch id]
                          (edit-manifest! scratch id #(assoc % :digest "0000"))))]
        (is (false? (:spool-reused? (:report r))))
        (is (= ref (:fp r)))))))

(deftest the-checks-a-spool-was-written-under-are-part-of-the-identity
  ;; `:validate-records? :skip` is in the identity too, but the options schema
  ;; admits only a boolean there today, so no public call can pass it
  (let [dump (dump!)
        [conn _ scratch _] (crashed-target dump)]
    (is (= :import/resume-mismatch
           (refusal #(m/import-db conn dump (assoc (opts scratch) :checksums :skip)))))
    (is (empty? (d/q '[:find ?e :where [?e :name _]] @conn)))
    (teardown conn)))

(deftest a-record-source-that-does-not-identify-itself-is-refused
  (let [conn (create! (cfg :file))
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        t (inc 536870912)
        src {:chunks [0] :read (fn [_ _] [[t :db/txInstant #inst "2021-01-01" t true]])}]
    (is (= :import/resume-needs-source-id
           (refusal #(m/import-source conn src (assoc (opts scratch) :verify? false :schema {}
                                                      :source-meta {:history? true})))))
    (is (empty? (roots/roots (:store @conn) {:sync? true})) "no root was taken")
    (teardown conn)))

(deftest an-expired-but-unreaped-checkpoint-is-not-renewed
  (let [dump (dump!)
        ref (reference dump)
        c (cfg :file)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        conn (create! c)
        short (assoc (opts scratch) :checkpoint-ttl-ms 300)]
    (try (fail-nth-tree 3 #(m/import-db conn dump short)) (catch Exception _ nil))
    (crash! conn)
    (Thread/sleep 1000)
    (let [conn (d/connect c)
          [_ e] (first (roots/roots (:store @conn) {:sync? true}))]
      (is (roots/expired? e) "precondition: expired, and no collector reaped it")
      (let [rep (m/import-db conn dump (opts scratch))]
        (is (= (get-in e [:owner :datahike/import]) (:import-id rep)))
        (is (false? (:resumed? rep)) "a new build, not a renewal of the expired root")
        (is (zero? (:trees-reused rep)) "trusting none of its trees")
        (is (false? (:spool-reused? rep)))
        (is (= ref (fingerprint @conn)))
        (is (true? (:verified? rep))))
      (teardown conn))))

(defn- store-id-of [conn]
  (dh-store/canonical-store-id (:store @conn) (get-in @conn [:config :store])))

(deftest a-failing-initialisation-releases-everything-it-took
  (let [dump (dump!)
        [conn _ scratch err] (crashed-target dump)
        before (set (keys (roots/roots (:store @conn) {:sync? true})))]
    (testing "installing the write hook fails, after this run's root was created"
      (is (= :test/hook-failed
             (with-redefs [k/add-write-hook! (fn [& _] (throw (ex-info "injected" {:error :test/hook-failed})))]
               (refusal #(m/import-db conn dump (opts scratch))))))
      (is (not (guard/in-flight? (store-id-of conn))) "the guard is released")
      (is (= before (set (keys (roots/roots (:store @conn) {:sync? true}))))
          "the root this run created is released; the adopted one stays")
      (let [rep (m/import-db conn dump (opts scratch))]
        (is (true? (:resumed? rep)) "and the scratch lock: the next call resumes")
        (is (= (:import-id err) (:import-id rep)))
        (is (true? (:verified? rep)))))
    (teardown conn)))

(deftest a-resumable-build-needs-its-durable-root
  (let [dump (dump!)
        conn (create! (cfg :file))
        scratch (fs/temp-store-path! "dh-resume-scratch-")]
    (is (= :test/no-root
           (with-redefs [roots/root! (fn [& _] (throw (ex-info "injected" {:error :test/no-root})))]
             (refusal #(m/import-db conn dump (opts scratch)))))
        "refused, rather than run with nothing protecting its checkpoint")
    (is (not (guard/in-flight? (store-id-of conn))))
    (is (empty? (d/q '[:find ?e :where [?e :name _]] @conn)))
    (teardown conn)))

;; ---------------------------------------------------------------------------
;; verification round: per-run roots, copy-on-adopt, publication at the writer

(deftest a-file-moved-across-the-manifest-boundary-is-not-trusted
  (testing "the last data file and its hash moved to the front of the schema
            lists: every file still checks out, and the digest covers the two
            lists separately, so it no longer matches"
    (let [dump (dump!)
          ref (reference dump)
          r (interrupt-and-resume
             dump #(fail-nth-tree 3 %)
             :between (fn [scratch id]
                        (edit-manifest! scratch id
                                        (fn [m]
                                          (-> m
                                              (assoc :files (pop (vec (:files m)))
                                                     :shas (pop (vec (:shas m))))
                                              (assoc :schema-files (into [(peek (vec (:files m)))] (:schema-files m))
                                                     :schema-shas (into [(peek (vec (:shas m)))] (:schema-shas m))))))))]
      (is (false? (:spool-reused? (:report r))))
      (is (= ref (:fp r))))))

(deftest a-resume-adopts-the-checkpoint-into-its-own-root
  (let [dump (dump!)
        ref (reference dump)
        [conn _ scratch err] (crashed-target dump)
        bid (:import-id err)
        old (keys (of-build (roots/roots (:store @conn) {:sync? true}) bid))
        seen (atom nil)
        orig @#'init/build-index!
        rep (with-redefs [init/build-index!
                          (fn [& args]
                            (when-not @seen
                              (reset! seen (of-build (roots/roots (:store @conn) {:sync? true}) bid)))
                            (apply orig args))]
              (m/import-db conn dump (opts scratch)))]
    (is (= 1 (count old)) "precondition: the crashed run's root")
    (is (= 2 (count @seen)) "while the resume ran, its own root stood beside the old one")
    (is (= 2 (:trees-reused rep)) "and named the adopted trees")
    (is (= ref (fingerprint @conn)))
    (is (= old (keys (of-build (roots/roots (:store @conn) {:sync? true}) bid)))
        "the old root is left to expire; the resume released only its own")
    (is (= {:released [bid] :roots (vec old) :deleted []}
           (m/abandon-import! conn {:import-id bid :scratch-dir scratch}))
        "abandon-import! releases what is left")
    (teardown conn)))

(defn- second-scratch [] (fs/temp-store-path! "dh-resume-scratch-other-"))

(deftest two-concurrent-runs-only-the-first-publishes
  (testing "two runs of one build, each with its own scratch (two hosts): the
            one paused before publishing loses at the writer, releases its own
            root and scratch, and the winner's database is untouched"
    (let [dump (dump!)
          ref (reference dump)
          c (cfg :file)
          conn (create! c)
          scratch-a (fs/temp-store-path! "dh-resume-scratch-")
          scratch-b (second-scratch)
          paused (promise)
          go-on (promise)
          orig @#'m/verification-result
          a (future
              (with-redefs [m/verification-result
                            (fn [& args]
                              (when (= "run-a" (.getName (Thread/currentThread)))
                                (deliver paused true)
                                @go-on)
                              (apply orig args))]
                (.setName (Thread/currentThread) "run-a")
                (try (m/import-db conn dump (opts scratch-a)) nil
                     (catch Exception e (ex-data e)))))]
      (is (deref paused 60000 false) "precondition: run A built its trees and waits")
      (let [rep-b (m/import-db conn dump (opts scratch-b))]
        (is (true? (:verified? rep-b)) "run B published")
        (deliver go-on true)
        (let [err-a (deref a 60000 ::hung)
              bid (:import-id rep-b)]
          (is (= :import/target-taken (:error err-a)) (pr-str err-a))
          (is (empty? (of-build (roots/roots (:store @conn) {:sync? true}) bid))
              "the loser released its own root (and the winner its own)")
          (is (nil? (scratch-of scratch-a bid)) "and the loser's scratch")
          (d/gc-storage conn (java.util.Date.) {:min-age-ms 0})
          (is (= ref (fingerprint @conn)) "the winner's database reads back whole after a collection")))
      (teardown conn))))

(deftest a-run-whose-own-root-expired-does-not-publish
  (let [dump (dump!)
        conn (create! (cfg :file))
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        orig @#'m/verification-result
        ;; a process stalled past its lease: no background renewal, and a
        ;; pause longer than the lease plus its grace before the publish
        err (with-redefs [m/start-checked-renewal! (fn [& _] (fn [] nil))
                          m/verification-result (fn [& args] (Thread/sleep 1200) (apply orig args))]
              (try (m/import-db conn dump (assoc (opts scratch) :checkpoint-ttl-ms 300)) nil
                   (catch Exception e (ex-data e))))]
    (is (= :import/build-interrupted (:error err)) (pr-str err))
    (is (= :gc/root-lost (:cause-error err)))
    (is (empty? (d/q '[:find ?e :where [?e :name _]] @conn)) "nothing was published")
    (teardown conn)))

(deftest abandon-while-another-run-is-active
  (let [dump (dump!)
        c (cfg :file)
        conn (create! c)
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        other (second-scratch)
        abandoned (atom nil)
        n (atom 0)
        orig @#'init/build-index!
        err (with-redefs [init/build-index!
                          (fn [& args]
                            (when (= 3 (swap! n inc))
                              (let [bid (some (fn [[_ e]] (get-in e [:owner :datahike/import]))
                                              (roots/roots (:store @conn) {:sync? true}))]
                                (reset! abandoned
                                        {:unforced (refusal #(m/abandon-import! conn {:import-id bid
                                                                                      :scratch-dir other}))
                                         :same-scratch (refusal #(m/abandon-import! conn {:import-id bid
                                                                                          :scratch-dir scratch
                                                                                          :force? true}))
                                         :other-scratch (m/abandon-import! conn {:import-id bid
                                                                                 :scratch-dir other
                                                                                 :force? true})})))
                            (apply orig args))]
              (try (m/import-db conn dump (opts scratch)) nil
                   (catch Exception e (ex-data e))))]
    (is (= :import/build-in-progress (:unforced @abandoned))
        "a root renewed this recently may belong to a running build: refused without :force?")
    (is (= :import/scratch-in-use (:same-scratch @abandoned))
        "a forced abandon through the running build's scratch is still refused by its lock")
    (is (= 1 (count (:roots (:other-scratch @abandoned))))
        "a forced one through another scratch releases the running build's root")
    (is (= :import/build-interrupted (:error err)) "and the running build does not publish")
    (is (empty? (d/q '[:find ?e :where [?e :name _]] @conn)))
    (teardown conn)))

;; ---------------------------------------------------------------------------
;; final round

(deftest a-checkpoint-still-being-validated-is-not-adoptable
  (testing "a resume's own root holds the adopted record as :adopting until its
            checks pass; a third run adopts the original, not that copy"
    (let [dump (dump!)
          [conn _ scratch err] (crashed-target dump)
          bid (:import-id err)
          other (second-scratch)
          seen (atom nil)
          orig init/open-spool!]
      (let [rep (with-redefs [init/open-spool!
                              (fn [& args]
                                (when-not @seen
                                  (let [reg (of-build (roots/roots (:store @conn) {:sync? true}) bid)
                                        statuses (into {} (map (fn [[id _]]
                                                                 [id (get-in (k/get (:store @conn) (roots/record-key id)
                                                                                    nil {:sync? true})
                                                                             [:datahike.import/build :status])]))
                                                       reg)]
                                    (reset! seen {:statuses statuses
                                                  :adopted (second (#'m/adopt-checkpoint @conn bid))})))
                                (apply orig args))]
                  (m/import-db conn dump (opts other)))]
        (is (= #{:ready :adopting} (set (vals (:statuses @seen))))
            "the crashed run's record is :ready, the resume's copy :adopting")
        (is (= :ready (get-in @seen [:statuses (:adopted @seen)]))
            "a third run would adopt the validated original")
        (is (true? (:verified? rep))))
      (teardown conn))))

(deftest a-failed-checkpoint-write-does-not-publish
  (let [dump (dump!)
        conn (create! (cfg :file))
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        n (atom 0)
        orig roots/set-record!
        err (with-redefs [roots/set-record! (fn [& args]
                                              (if (= 2 (swap! n inc))
                                                (throw (ex-info "injected: checkpoint write failed" {}))
                                                (apply orig args)))]
              (try (m/import-db conn dump (opts scratch)) nil
                   (catch Exception e (ex-data e))))]
    (is (= :import/build-interrupted (:error err)) (pr-str err))
    (is (= :import/checkpoint-write-failed (:cause-error err)))
    (is (empty? (d/q '[:find ?e :where [?e :name _]] @conn)) "nothing was published")
    (teardown conn)))

(deftest the-scratch-lock-lives-outside-the-scratch
  (let [dump (dump!)
        conn (create! (cfg :file))
        scratch (fs/temp-store-path! "dh-resume-scratch-")
        rep (m/import-db conn dump (opts scratch))
        locks (filter #(.endsWith ^String % ".lock") (fs/list-names scratch))]
    (is (true? (:verified? rep)))
    (is (empty? (scratch-dirs scratch)) "the scratch directory is gone")
    (is (= 1 (count locks)) "its lock file stays beside it, a stable inode for the next build")
    (teardown conn)))
