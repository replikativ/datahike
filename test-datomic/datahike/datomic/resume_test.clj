(ns datahike.datomic.resume-test
  "A resumable `import-from-datomic!` (`:resume? true`) against `datomic:mem`:
   interrupted, reconnected and resumed with a `partition-mapping`, and a
   cursor that belongs to another Datomic database."
  (:require [clojure.test :refer [deftest testing is]]
            [datomic.api :as dt]
            [datahike.api :as d]
            [datahike.migrate.datomic :as dtm]
            [datahike.migrate.fs :as fs]
            [datahike.migrate.init]
            [datahike.writer :as dwriter]))

(defn- datomic-db!
  "Twelve transactions of people; `tag` makes two databases of the same shape
   hold different values."
  [tag]
  (let [uri (str "datomic:mem://dh-resume-" (random-uuid))]
    (dt/create-database uri)
    (let [c (dt/connect uri)]
      @(dt/transact c [{:db/ident :p/name :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                       {:db/ident :p/pal :db/valueType :db.type/ref
                        :db/cardinality :db.cardinality/one}])
      (doseq [i (range 12)]
        @(dt/transact c [{:db/id "p" :p/name (str tag "-" i)}
                         {:p/name (str tag "-pal-" i) :p/pal "p"}]))
      [uri c])))

(defn- dh-cfg []
  {:store {:backend :file :path (fs/temp-store-path! "dh-dtm-resume-") :id (random-uuid)}
   :keep-history? true :schema-flexibility :write})

(defn- create! [cfg] (d/create-database cfg) (d/connect cfg))
(defn- crash! [conn] (try (d/release conn) (catch Throwable _ nil)))
(defn- teardown [conn] (let [c (:config @conn)] (crash! conn) (d/delete-database c)))

(defn- fail-writer-call [k f]
  (let [n (atom 0) orig dwriter/load-entities-migrating]
    (with-redefs [dwriter/load-entities-migrating
                  (fn [& args]
                    (when (= k (swap! n inc))
                      (throw (ex-info "injected: writer unreachable" {:error :test/injected})))
                    (apply orig args))]
      (f))))

(defn- fingerprint [db]
  {:history (mapv (juxt :e :a :v :tx :added) (d/datoms (d/history db) :eavt))
   :max-eid (:max-eid db) :max-tx (:max-tx db)})

(defn- opts [dtm-conn]
  {:resume? true :window 2 :batch-size 8 :resume-key "pm-1"
   :eids (dtm/partition-mapping dtm-conn {:base 1000})})

(deftest a-partition-mapping-import-resumes-after-a-reconnect
  (testing "the mapping's overlap check is against the target as the import
            found it, not against the entities the import itself wrote"
    (let [[uri dc] (datomic-db! "a")
          ref (let [conn (create! (dh-cfg))]
                (try (dtm/import-from-datomic! conn dc (opts dc)) (fingerprint @conn)
                     (finally (teardown conn))))
          cfg (dh-cfg)
          conn (create! cfg)]
      (is (thrown? Exception (fail-writer-call 3 #(dtm/import-from-datomic! conn dc (opts dc)))))
      (crash! conn)
      (let [conn (d/connect cfg)
            rep (dtm/import-from-datomic! conn dc (opts dc))]
        (is (true? (:resumed? rep)))
        (is (true? (:verified? rep)))
        (is (= ref (fingerprint @conn)) "the same database as the uninterrupted resumable import")
        (crash! conn)
        (let [conn (d/connect cfg)
              again (dtm/import-from-datomic! conn dc (opts dc))]
          (is (= :complete (get-in again [:resumed-from :status])))
          (is (true? (:verified? again)) "a finished import re-verifies after a reconnect")
          (teardown conn)))
      (dt/release dc) (dt/delete-database uri))))

(deftest a-cursor-from-another-datomic-database-is-refused
  (testing "two databases with the same log bounds are not the same source"
    (let [[ua ca] (datomic-db! "a")
          [ub cb] (datomic-db! "b")
          cfg (dh-cfg)
          conn (create! cfg)]
      (is (thrown? Exception (fail-writer-call 3 #(dtm/import-from-datomic! conn ca (opts ca)))))
      (crash! conn)
      (let [conn (d/connect cfg)
            ;; a mapping above what the first run wrote, so the overlap check
            ;; passes and the identity is what is compared
            err (try (dtm/import-from-datomic! conn cb (assoc (opts cb) :eids (dtm/partition-mapping cb {:base 5000})))
                     nil
                     (catch Exception e (ex-data e)))]
        (is (= :import/resume-mismatch (:error err)) (pr-str err))
        (is (= [:source-id] (:fields err)))
        (teardown conn))
      (dt/release ca) (dt/delete-database ua)
      (dt/release cb) (dt/delete-database ub))))

(deftest a-bulk-import-resumes-and-re-verifies
  (testing "the index build's complete cursor records the baseline too, so a
            call after it published only verifies"
    (let [[uri dc] (datomic-db! "bulk")
          scratch (fs/temp-store-path! "dh-dtm-resume-scratch-")
          opts {:build-indexes? true :resume? true :scratch-dir scratch
                :resume-key "pm-bulk" :sort-buffer 8}
          ref (let [conn (create! (dh-cfg))]
                (try (dtm/import-from-datomic! conn dc {:build-indexes? true}) (fingerprint @conn)
                     (finally (teardown conn))))
          cfg (dh-cfg)
          conn (create! cfg)
          n (atom 0)
          orig @#'datahike.migrate.init/build-index!]
      (is (thrown? Exception
                   (with-redefs [datahike.migrate.init/build-index!
                                 (fn [& args]
                                   (when (= 3 (swap! n inc))
                                     (throw (ex-info "injected: tree build died" {:error :test/injected})))
                                   (apply orig args))]
                     (dtm/import-from-datomic! conn dc opts))))
      (crash! conn)
      (let [conn (d/connect cfg)
            rep (dtm/import-from-datomic! conn dc opts)]
        (is (true? (:resumed? rep)))
        (is (= 2 (:trees-reused rep)))
        (is (= ref (fingerprint @conn)))
        (let [again (dtm/import-from-datomic! conn dc opts)]
          (is (= {:status :complete} (:resumed-from again)))
          (is (true? (:verified? again))))
        (teardown conn))
      (dt/release dc) (dt/delete-database uri))))
