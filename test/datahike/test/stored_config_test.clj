(ns datahike.test.stored-config-test
  "Head and commit records keep the database's creation settings, not the
  connecting process's store access details or process-local settings. The
  credential checks read the records and the bytes on disk; the remaining
  tests pin what connect still needs from a record, and that records written
  by earlier releases (which held the whole config) still open."
  (:require [clojure.string :as str]
            [konserve.secret :as credentials]
            [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.gc-roots :as roots]
            [datahike.store :as ds]
            [datahike.versioning :as v]
            [konserve.core :as k])
  (:import [datahike.datom Datom]
           [java.io File]
           [java.nio.file Files]))

(def ^:private secret "dummy-password-7f3c91")

(defn- fresh-dir [n]
  (let [d (str (System/getProperty "java.io.tmpdir") "/datahike-stored-config-" n)]
    (when (.exists (File. d))
      (run! #(.delete ^File %) (reverse (file-seq (File. d)))))
    d))

(defn- config
  ([dir id] (config dir id {}))
  ([dir id store-extra]
   {:store (merge {:backend :file :path dir :id id} store-extra)
    :schema-flexibility :read
    :keep-history? true
    :writer {:backend :self :writer-ownership :shared}
    :search-cache-size 5
    :store-cache-size 77}))

(defn- contains-secret?
  "Whether any string in the plain maps and vectors of record `x` holds the
  secret. Index values (sets, datoms) are leaves: credentials never live there,
  and walking them would load the trees."
  [x]
  (boolean
   (some #(and (string? %) (str/includes? % secret))
         (tree-seq #(and (or (map? %) (vector? %)) (not (instance? Datom %)))
                   #(if (map? %) (mapcat identity %) (seq %))
                   x))))

(defn- disk-contains-secret?
  "Whether any file under `dir` holds `secret` verbatim. Meaningful only for
  a store written uncompressed."
  [dir]
  (let [needle (.getBytes ^String secret "UTF-8")]
    (boolean
     (some (fn [^File f]
             (when (.isFile f)
               (let [bs (Files/readAllBytes (.toPath f))
                     s (String. bs "ISO-8859-1")]
                 (str/includes? s (String. needle "ISO-8859-1")))))
           (file-seq (File. dir))))))

(defn- head-and-commit [conn]
  (let [store (:store @conn)
        head (k/get store :main nil {:sync? true})
        cid (get-in head [:meta :datahike/commit-id])]
    [head (k/get store cid nil {:sync? true})]))

(deftest records-keep-no-store-credentials-or-process-settings
  (let [dir (fresh-dir "records")
        id (random-uuid)
        ;; :none so the on-disk scan can see a leaked string; zstd is
        ;; covered below.
        cfg (config dir id {:password secret
                            :user "dummy-user"
                            :config {:encoding {:compressor {:type :none}}}})]
    (d/create-database cfg)
    (testing "the records create writes"
      (let [conn (d/connect cfg)
            [head commit] (head-and-commit conn)]
        (doseq [r [head commit]]
          (is (= {:backend :file :id id
                  :config {:encoding {:compressor {:type :none}}}}
                 (get-in r [:config :store])))
          (is (not (contains? (:config r) :writer)))
          (is (not (contains? (:config r) :search-cache-size)))
          (is (not (contains? (:config r) :store-cache-size)))
          (is (not (contains-secret? r))))
        (testing "and the ones a transaction writes"
          (d/transact conn [{:name "a"} {:name "b"}])
          (let [[head commit] (head-and-commit conn)]
            (is (some? commit))
            (doseq [r [head commit]]
              (is (= {:backend :file :id id
                      :config {:encoding {:compressor {:type :none}}}}
                     (get-in r [:config :store])))
              (is (not (contains? (:config r) :writer)))
              (is (not (contains? (:config r) :search-cache-size)))
              (is (not (contains? (:config r) :store-cache-size)))
              (is (not (contains-secret? r))))
            (testing "the creation settings are those of the store header, not repeated"
              (is (= {:branch :main}
                     (select-keys (:config head) [:keep-history? :schema-mode :schema-flexibility :branch]))))))
        (testing "the connection keeps the full config with wrapped credentials"
          (let [password (get-in @conn [:config :store :password])]
            (is (credentials/secret? password))
            (is (= secret (credentials/reveal password))))
          (is (= 77 (get-in @conn [:config :store-cache-size]))))
        (d/release conn))
      (testing "nothing on disk holds the secret"
        (is (not (disk-contains-secret? dir)))))
    (testing "a reconnect that names no credentials and no compressor opens it"
      (let [conn (d/connect (-> cfg
                                (update :store dissoc :password :user :config)
                                (dissoc :writer :search-cache-size :store-cache-size)))]
        (is (= 2 (count (d/q '[:find ?e :where [?e :name _]] @conn))))
        (d/transact conn [{:name "c"}])
        (d/release conn)))
    (d/delete-database cfg)))

(deftest the-compressor-is-kept
  (let [dir (fresh-dir "zstd")
        id (random-uuid)
        cfg (config dir id {:password secret})]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (d/transact conn [{:name "a"}])
      (is (= {:backend :file :id id :config {:encoding {:compressor {:type :zstd}}}}
             (get-in (first (head-and-commit conn)) [:config :store])))
      (d/release conn))
    (testing "a connect naming none adopts it from the record"
      (let [conn (d/connect (update cfg :store dissoc :password))]
        (is (= {:type :zstd} (get-in @conn [:config :store :config :encoding :compressor])))
        (d/release conn)))
    (d/delete-database cfg)))

(deftest a-tier-compressor-is-kept-and-tier-details-are-not
  (let [id (random-uuid)
        tiered {:backend :tiered :id id
                :frontend-config {:backend :memory :id id}
                :backend-config {:backend :file :id id :path "/srv/db"
                                 :password secret
                                 :config {:encoding {:compressor {:type :lz4}}}}}
        stored (ds/config->stored {:store tiered :keep-history? true
                                   :writer {:backend :self} :store-cache-size 77})]
    (is (= {:store {:backend :tiered :id id
                    :config {:encoding {:compressor {:type :lz4}}}}
            :keep-history? true}
           stored))
    (testing "connect adopts it as the configured compressor"
      (is (= :lz4 (ds/configured-compressor (:store stored)))))
    (testing "idempotent"
      (is (= stored (ds/config->stored stored))))))

(deftest connect-still-checks-the-creation-settings
  (let [dir (fresh-dir "consistency")
        id (random-uuid)
        cfg (assoc (config dir id {:password secret})
                   :index-config {:branching-factor 64})]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (d/transact conn [{:name "a"}])
      (d/release conn))
    (testing "a different :keep-history? is refused"
      (is (= :config-does-not-match-stored-db
             (try (d/connect (assoc cfg :keep-history? false)) nil
                  (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))))
    (testing "a conflicting create-time-fixed index setting is refused, by the store header"
      (is (= :config-does-not-match-stored-db
             (try (d/connect (assoc cfg :index-config {:branching-factor 128})) nil
                  (catch clojure.lang.ExceptionInfo e (:type (ex-data e)))))))
    (testing "an unspecified create-time-fixed setting is adopted"
      (let [conn (d/connect (dissoc cfg :index-config))]
        (is (= 64 (get-in @conn [:config :index-config :branching-factor])))
        (d/release conn)))
    (d/delete-database cfg)))

(deftest records-from-earlier-releases-still-open
  (let [dir (fresh-dir "legacy")
        id (random-uuid)
        cfg (config dir id {:password secret
                            :config {:encoding {:compressor {:type :none}}}})
        legacy-config (fn [record]
                        ;; What an earlier release wrote: the writing
                        ;; process's whole config.
                        (assoc record :config (-> (:config record)
                                                  (assoc :store (:store cfg)
                                                         :writer (:writer cfg)
                                                         :search-cache-size 5
                                                         :store-cache-size 77))))
        legacy-cid (atom nil)]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (d/transact conn [{:name "a"}])
      (let [store (:store @conn)
            [head commit] (head-and-commit conn)]
        (reset! legacy-cid (get-in head [:meta :datahike/commit-id]))
        (k/assoc store @legacy-cid (legacy-config commit) {:sync? true})
        (k/assoc store :main (legacy-config head) {:sync? true})
        (is (contains-secret? (k/get store :main nil {:sync? true}))
            "the fixture holds the secret"))
      (d/release conn))
    (let [conn (d/connect (update cfg :store dissoc :password))]
      (testing "connect opens a legacy head"
        (is (= 1 (count (d/q '[:find ?e :where [?e :name _]] @conn)))))
      (testing "a legacy commit opens as a db"
        (is (= 1 (count (d/q '[:find ?e :where [?e :name _]]
                             (v/commit-as-db conn @legacy-cid))))))
      (testing "a GC pin copied from a legacy commit does not copy the credentials"
        (let [root-id (roots/pin! @conn {} {:sync? true})
              r (k/get (:store @conn) (roots/record-key root-id) nil {:sync? true})]
          (is (= @legacy-cid (get-in r [:meta :datahike/commit-id])))
          (is (not (contains-secret? r)))
          (is (not (contains? (:config r) :writer)))
          (roots/release! @conn root-id {:sync? true})))
      (testing "a branch made from it does not copy the credentials"
        (v/branch! conn :main :feature)
        (let [b (k/get (:store @conn) :feature nil {:sync? true})]
          (is (= :feature (get-in b [:config :branch])))
          (is (not (contains-secret? b)))
          (is (not (contains? (:config b) :writer)))))
      (testing "the next commit replaces the legacy head"
        (d/transact conn [{:name "b"}])
        (let [[head commit] (head-and-commit conn)]
          (is (not (contains-secret? head)))
          (is (not (contains-secret? commit)))))
      (testing "a historical commit opens as a db"
        (let [cid (get-in (first (head-and-commit conn)) [:meta :datahike/commit-id])
              db (v/commit-as-db conn cid)]
          (is (= 2 (count (d/q '[:find ?e :where [?e :name _]] db))))))
      (d/release conn))
    (d/delete-database cfg)))

(deftest force-branch-and-connect-only-keys
  (let [dir (fresh-dir "force")
        id (random-uuid)
        cfg (assoc (config dir id {:password secret})
                   :allow-unsafe-config false)]
    (d/create-database (assoc cfg :remote-peer {:backend :datahike-server
                                                :url "http://localhost:1"
                                                :token secret}))
    (let [conn (d/connect cfg)
          [head commit] (head-and-commit conn)]
      (testing "create does not record :remote-peer"
        (doseq [r [head commit]]
          (is (not (contains? (:config r) :remote-peer)))
          (is (not (contains-secret? r)))))
      (d/transact conn [{:name "a"}])
      (testing "force-branch! writes clean records"
        (v/force-branch! @conn :forced #{:main})
        (let [store (:store @conn)
              head (k/get store :forced nil {:sync? true})
              commit (k/get store (get-in head [:meta :datahike/commit-id]) nil {:sync? true})]
          (doseq [r [head commit]]
            (is (= :forced (get-in r [:config :branch])))
            (is (not (contains-secret? r)))
            (is (not (contains? (:config r) :writer))))))
      (d/release conn))
    (testing "an explicit :allow-unsafe-config false still reconnects"
      (let [conn (d/connect cfg)]
        (is (= 1 (count (d/q '[:find ?e :where [?e :name _]] @conn))))
        (d/release conn)))
    (d/delete-database cfg)))

(deftest a-checkpoint-record-is-written-clean
  (let [dir (fresh-dir "checkpoint")
        id (random-uuid)
        cfg (config dir id {:password secret})]
    (d/create-database cfg)
    (let [conn (d/connect cfg)
          db @conn
          [_ commit] (head-and-commit conn)
          ;; a record carrying a legacy config, as a caller copying an old
          ;; commit would hand it over
          legacy (assoc commit :config (assoc (:config commit)
                                              :store (:store cfg)
                                              :writer (:writer cfg)))
          root-id (roots/root! db {:kind :checkpoint :record legacy} {:sync? true})
          read-record #(k/get (:store db) (roots/record-key root-id) nil {:sync? true})]
      (is (not (contains-secret? (read-record))))
      (roots/set-record! db root-id legacy {:sync? true})
      (is (not (contains-secret? (read-record))))
      (is (not (contains? (:config (read-record)) :writer)))
      (roots/release! db root-id {:sync? true})
      (d/release conn))
    (d/delete-database cfg)))
