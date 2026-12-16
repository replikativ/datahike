(ns datahike.test.store-header-test
  "The store header (0.9 format, step 1): written once at creation, read and
   checked before any branch head is fetched or decoded, by connect, the local
   writer and the GC entry points."
  (:require [clojure.test :refer [deftest testing is]]
            [clojure.core.async :as async]
            [datahike.api :as d]
            [datahike.connector :as dc]
            [datahike.gc :as gc]
            [datahike.migrate.fs :as mfs]
            [datahike.online-gc :as online-gc]
            [datahike.schema-cache]
            [datahike.store-header :as sh]
            [datahike.writer :as w]
            [datahike.writing :as dw]
            [konserve.core :as k]
            [konserve.store :as ks]))

(def ^:private schema
  [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])

(defn- file-cfg [prefix]
  {:store {:backend :file :path (mfs/temp-store-path! prefix) :id (random-uuid)}
   :keep-history? true
   :schema-flexibility :write
   :max-string-length 0})

(defn- mem-cfg []
  {:store {:backend :memory :id (random-uuid)}
   :keep-history? true
   :schema-flexibility :write
   :max-string-length 0})

(defn- raw-store
  "The store as konserve opens it, WITHOUT Datahike's handlers or cache."
  [cfg]
  (ks/connect-store (:store cfg) {:sync? true}))

(defn- release-raw [cfg store]
  (ks/release-store (:store cfg) store {:sync? true}))

(defn- raw-header [cfg]
  (let [s (raw-store cfg)]
    (try (k/get s sh/header-key nil {:sync? true})
         (finally (release-raw cfg s)))))

(defn- rewrite-header!
  "Replace the stored header with `(f header)`, behind every connection's back."
  [cfg f]
  (let [s (raw-store cfg)]
    (try (k/assoc s sh/header-key (f (k/get s sh/header-key nil {:sync? true})) {:sync? true})
         (finally (release-raw cfg s)))))

(defn- thrown-data [f]
  (try (f) nil
       (catch Throwable e (ex-data e))))

(defn- with-key-reads
  "Run `f` recording every key read through konserve's get/get-in, in order."
  [f]
  (let [reads (atom [])
        get* k/get
        get-in* k/get-in]
    (with-redefs [k/get (fn
                          ([s key] (swap! reads conj key) (get* s key))
                          ([s key not-found] (swap! reads conj key) (get* s key not-found))
                          ([s key not-found opts] (swap! reads conj key) (get* s key not-found opts)))
                  k/get-in (fn
                             ([s ks] (swap! reads conj (first ks)) (get-in* s ks))
                             ([s ks not-found] (swap! reads conj (first ks)) (get-in* s ks not-found))
                             ([s ks not-found opts] (swap! reads conj (first ks)) (get-in* s ks not-found opts)))]
      [(thrown-data f) @reads])))

(defn- teardown [cfg]
  (d/delete-database cfg))

(deftest header-written-once-at-creation
  (let [cfg (file-cfg "hdr-once-")]
    (try
      (d/create-database cfg)
      (testing "the header is plain data a konserve store reads without Datahike's handlers"
        (let [h (raw-header cfg)]
          (is (= 1 (:format-version h)))
          (is (= #{} (:required-capabilities h)))
          (is (= {} (:optional h)))
          (is (= 0 (:epoch h)))
          (is (string? (get-in h [:created-by :datahike/version])))
          (is (= {:keep-history? true :schema-flexibility :write :attribute-refs? false
                  :index :datahike.index/persistent-set :crypto-hash? false
                  :max-string-length 0}
                 (:settings h)))))
      (testing "a second create neither succeeds nor writes a second header"
        (let [before (raw-header cfg)]
          (is (= :db-already-exists (:type (thrown-data #(d/create-database cfg)))))
          (is (= before (raw-header cfg)))))
      (testing "connect reads the header first, before the branch head"
        (let [[err reads] (with-key-reads #(d/release (d/connect cfg)))]
          (is (nil? err))
          (is (= sh/header-key (first reads)))
          (is (< (.indexOf ^java.util.List reads sh/header-key)
                 (.indexOf ^java.util.List reads :db)))))
      (finally (teardown cfg)))))

(deftest unknown-format-version-refused-before-the-head
  (testing "file store: the head is never fetched"
    (let [cfg (file-cfg "hdr-version-")]
      (try
        (d/create-database cfg)
        (rewrite-header! cfg #(assoc % :format-version 99))
        (let [[err reads] (with-key-reads #(d/connect cfg))]
          (is (= :datahike.store/unknown-format-version (:error err)))
          (is (= 99 (:format-version err)))
          (is (not-any? #{:db} reads) "the branch head was read before the header refused the store"))
        (finally (teardown cfg)))))
  (testing "memory store: a head that throws when touched is never touched"
    (let [cfg (mem-cfg)]
      (try
        (d/create-database cfg)
        (let [s (raw-store cfg)
              touched (atom 0)
              poison (reify clojure.lang.ILookup
                       (valAt [_ _] (swap! touched inc) (throw (ex-info "head decoded" {:poison true})))
                       (valAt [_ _ _] (swap! touched inc) (throw (ex-info "head decoded" {:poison true}))))]
          (k/assoc s :db poison {:sync? true})
          (k/assoc s sh/header-key (assoc (k/get s sh/header-key nil {:sync? true}) :format-version 99)
                   {:sync? true})
          (is (= :datahike.store/unknown-format-version (:error (thrown-data #(d/connect cfg)))))
          (is (zero? @touched)))
        (finally (teardown cfg))))))

(deftest unknown-required-capability-refused
  (let [cfg (file-cfg "hdr-cap-")]
    (try
      (d/create-database cfg)
      (rewrite-header! cfg #(update % :required-capabilities conj :some-library/feature))
      (let [[err reads] (with-key-reads #(d/connect cfg))]
        (is (= :datahike.store/unknown-required-capability (:error err)))
        (is (= #{:some-library/feature} (:unknown err)))
        (is (not-any? #{:db} reads)))
      (testing "once the process declares it understood, the store opens"
        (sh/declare-understood! :some-library/feature)
        (try
          (let [conn (d/connect cfg)]
            (is (some? @conn))
            (d/release conn))
          (finally (sh/retract-understood! :some-library/feature))))
      (finally (teardown cfg)))))

(deftest malformed-header-refused
  (let [cfg (file-cfg "hdr-malformed-")]
    (try
      (d/create-database cfg)
      (rewrite-header! cfg #(assoc % :required-capabilities [:not :a :set]))
      (is (= :datahike.store/malformed-header (:error (thrown-data #(d/connect cfg)))))
      (rewrite-header! cfg (constantly "not a map"))
      (is (= :datahike.store/malformed-header (:error (thrown-data #(d/connect cfg)))))
      (finally (teardown cfg)))))

(deftest unknown-optional-fields-ignored-and-preserved
  (let [cfg (file-cfg "hdr-optional-")]
    (try
      (d/create-database cfg)
      (rewrite-header! cfg #(-> %
                                (assoc-in [:optional :future/hint] {:rows 42})
                                (assoc :future-top-level-field "kept")))
      (testing "ignored by connect"
        (let [conn (d/connect cfg)]
          (d/transact conn schema)
          (is (= {:rows 42} (get-in (sh/opened (:store @conn)) [:header :optional :future/hint])))
          (d/release conn)))
      (testing "kept by a rewrite that rebuilds the header from what it knows"
        (let [s (raw-store cfg)]
          (try
            (sh/update-header! s (fn [h] (sh/make-header (:settings h) "0.9-test" #{})) {:sync? true})
            (finally (release-raw cfg s))))
        (let [h (raw-header cfg)]
          (is (= {:rows 42} (get-in h [:optional :future/hint])))
          (is (= "kept" (:future-top-level-field h)))
          (is (= "0.9-test" (get-in h [:created-by :datahike/version])))))
      (finally (teardown cfg)))))

(deftest creation-interrupted-after-the-header
  (let [cfg (file-cfg "hdr-crash-")]
    (try
      ;; Crash after the header and the first immutable writes, before the head.
      (is (= "simulated crash"
             (try (with-redefs [datahike.schema-cache/mark-schema-meta-durable!
                                (fn [& _] (throw (ex-info "simulated crash" {})))]
                    (d/create-database cfg))
                  nil
                  (catch Throwable e (ex-message e)))))
      (let [s (raw-store cfg)]
        (try
          (is (some? (k/get s sh/header-key nil {:sync? true})))
          (is (not (k/exists? s :db {:sync? true})))
          ;; mark the header, to see that finishing keeps it rather than rewriting it
          (k/assoc s sh/header-key
                   (assoc-in (k/get s sh/header-key nil {:sync? true}) [:optional :test/marker] 1)
                   {:sync? true})
          (finally (release-raw cfg s))))
      (testing "connect reports created but empty"
        (let [err (thrown-data #(d/connect cfg))]
          (is (= :db-does-not-exist (:type err)))
          (is (= :datahike.store/created-but-empty (:error err)))))
      (testing "database-exists? is false, so exists?-then-create finishes it"
        (is (false? (d/database-exists? cfg))))
      (testing "a create with other settings is refused"
        (is (= :datahike.store/header-settings-mismatch
               (:error (thrown-data #(d/create-database (assoc cfg :keep-history? false)))))))
      (testing "create-database with the same config finishes it, keeping the header"
        (d/create-database cfg)
        (is (= 1 (get-in (raw-header cfg) [:optional :test/marker])))
        (let [conn (d/connect cfg)]
          (d/transact conn schema)
          (is (= #{[:name]} (set (d/q '[:find ?i :where [_ :db/ident ?i] [(= ?i :name)]] @conn))))
          (d/release conn))
        (is (true? (d/database-exists? cfg))))
      (finally (teardown cfg))))
  (testing "delete-database removes a created-but-empty store"
    (let [cfg (file-cfg "hdr-crash-delete-")]
      (try (with-redefs [datahike.schema-cache/mark-schema-meta-durable!
                         (fn [& _] (throw (ex-info "simulated crash" {})))]
             (d/create-database cfg))
           (catch Throwable _))
      (d/delete-database cfg)
      (is (false? (ks/store-exists? (:store cfg) {:sync? true}))))))

(defn- make-legacy!
  "A store with a branch head and no header, as Datahike 0.8 left it."
  [cfg]
  (d/create-database cfg)
  (let [conn (d/connect cfg)]
    (d/transact conn schema)
    (d/transact conn [{:name "Ada"}])
    (d/release conn))
  (let [s (raw-store cfg)]
    (try (k/dissoc s sh/header-key {:sync? true})
         (finally (release-raw cfg s)))))

(deftest legacy-store-refused-and-never-headered
  (let [cfg (file-cfg "hdr-legacy-")]
    (try
      (make-legacy! cfg)
      (let [[err reads] (with-key-reads #(d/connect cfg))]
        (is (= :datahike.store/legacy-format (:error err)))
        (is (re-find #"0\.8" (ex-message (try (d/connect cfg) (catch Throwable e e)))))
        (is (not-any? #{:db} reads)))
      (is (= :datahike.store/legacy-format (:error (thrown-data #(d/create-database cfg)))))
      (is (true? (d/database-exists? cfg)) "it is a database, just not one this version opens")
      (is (nil? (raw-header cfg)))
      (testing "the internal opt-in opens it, writes and collects without adding a header"
        (binding [sh/*open-legacy-stores* true]
          (let [conn (d/connect cfg)]
            (is (= #{["Ada"]} (d/q '[:find ?n :where [_ :name ?n]] @conn)))
            (d/transact conn [{:name "Grace"}])
            @(d/gc-storage conn)
            (is (= #{["Ada"] ["Grace"]} (d/q '[:find ?n :where [_ :name ?n]] @conn)))
            (d/release conn)))
        (is (nil? (raw-header cfg))))
      (is (= :datahike.store/legacy-format (:error (thrown-data #(d/connect cfg))))
          "the opt-in does not outlive its binding")
      (testing "delete-database removes it"
        (d/delete-database cfg)
        (is (false? (d/database-exists? cfg))))
      (finally (teardown cfg)))))

(deftest application-capabilities
  (let [cfg (file-cfg "hdr-app-cap-")]
    (try
      (testing "only namespaced capabilities outside Datahike's namespace"
        (is (= :datahike.store/invalid-capability
               (:error (thrown-data #(sh/declare-understood! :unqualified)))))
        (is (= :datahike.store/invalid-capability
               (:error (thrown-data #(sh/declare-understood! :datahike/anything))))))
      (testing "a database cannot require a capability this process does not understand"
        (is (= :datahike.store/unknown-required-capability
               (:error (thrown-data #(deref (dw/create-database-requiring
                                             cfg #{:test-app/constraints}))))))
        (is (false? (ks/store-exists? (:store cfg) {:sync? true}))))
      (sh/declare-understood! :test-app/constraints)
      (try
        (is (map? @(dw/create-database-requiring cfg #{:test-app/constraints})))
        (is (= #{:test-app/constraints} (:required-capabilities (raw-header cfg))))
        (let [conn (d/connect cfg)]
          (d/transact conn schema)
          (d/release conn))
        (finally (sh/retract-understood! :test-app/constraints)))
      (testing "a process that does not declare it cannot open the store"
        (let [[err reads] (with-key-reads #(d/connect cfg))]
          (is (= :datahike.store/unknown-required-capability (:error err)))
          (is (not-any? #{:db} reads))))
      (finally (teardown cfg)))))

(deftest gc-entry-points-check-the-header
  (let [cfg (file-cfg "hdr-gc-")]
    (try
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn schema)
          (dotimes [i 3] (d/transact conn [{:name (str "n" i)}]))
          (testing "the offline GC keeps the header"
            @(d/gc-storage conn)
            (is (= 1 (:format-version (raw-header cfg)))))
          (testing "a required capability added since connect stops the collector"
            (rewrite-header! cfg #(update % :required-capabilities conj :other-library/edges))
            (is (= :datahike.store/unknown-required-capability
                   (:error (thrown-data #(deref (d/gc-storage conn))))))
            (let [res (async/<!! (gc/gc-storage! @conn))]
              (is (= :datahike.store/unknown-required-capability (:error (ex-data res))))))
          (testing "a raised epoch stops it too (the upgrade-barrier hook)"
            (rewrite-header! cfg #(-> % (update :required-capabilities disj :other-library/edges)
                                      (assoc :epoch 1)))
            (is (= :datahike.store/epoch-advanced
                   (:error (ex-data (async/<!! (gc/gc-storage! @conn)))))))
          (testing "the background collector stops on a refusal instead of retrying"
            (let [cycles (atom 0)
                  gc-storage! gc/gc-storage!]
              (with-redefs [gc/gc-storage! (fn [& args] (swap! cycles inc) (apply gc-storage! args))]
                (let [stop (gc/start-background-gc! conn {:interval-ms 10})]
                  (Thread/sleep 300)
                  (let [after-first @cycles]
                    (Thread/sleep 300)
                    (is (pos? after-first))
                    (is (= after-first @cycles) "the loop kept collecting after a refusal"))
                  (stop)))))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest online-gc-disabled-on-headered-stores
  (let [cfg (assoc (file-cfg "hdr-ogc-") :keep-history? false :commit-graph? false)]
    (try
      (testing "create refuses to enable it"
        (is (= :datahike.store/online-gc-disabled
               (:error (thrown-data #(d/create-database (assoc cfg :online-gc {:enabled? true}))))))
        (is (false? (ks/store-exists? (:store cfg) {:sync? true}))))
      (d/create-database cfg)
      (testing "connect refuses to enable it, also on a connection already open"
        (is (= :datahike.store/online-gc-disabled
               (:error (thrown-data #(d/connect (assoc cfg :online-gc {:enabled? true}))))))
        (let [conn (d/connect cfg)]
          (is (= :datahike.store/online-gc-disabled
                 (:error (thrown-data #(d/connect (assoc cfg :online-gc {:enabled? true}))))))
          (testing "a direct call collects nothing"
            (d/transact conn schema)
            (dotimes [i 3] (d/transact conn [{:name (str "n" i)}]))
            (is (= 0 (online-gc/online-gc! (:store @conn) {:enabled? true :grace-period-ms 0})))
            (is (= 0 (async/<!! (online-gc/online-gc! (:store @conn)
                                                      {:enabled? true :grace-period-ms 0
                                                       :sync? false})))))
          (d/release conn)))
      (finally (teardown cfg)))))

(deftest create-time-settings-mismatch
  (let [cfg (mem-cfg)]
    (try
      (d/create-database cfg)
      (testing "connect config against the header: today's config mismatch"
        (is (= :config-does-not-match-stored-db
               (:type (thrown-data #(d/connect (assoc cfg :keep-history? false)))))))
      (testing "a head that disagrees with the header is refused"
        (let [conn (d/connect cfg)
              s (:store @conn)]
          (d/release conn)
          (k/update s :db #(assoc-in % [:config :keep-history?] false) {:sync? true})
          (let [err (thrown-data #(d/connect cfg))]
            (is (= :datahike.store/header-settings-mismatch (:error err)))
            (is (= {:keep-history? {:header true :head false}} (:conflicts err))))))
      (finally (teardown cfg)))))

(deftest the-local-writer-needs-a-checked-store
  (let [cfg (mem-cfg)]
    (try
      (d/create-database cfg)
      (let [conn (d/connect cfg)
            db @conn
            unchecked (dc/conn-from-db (update db :store dissoc sh/opened-key))]
        (is (= :datahike.store/header-not-checked
               (:error (thrown-data #(w/create-writer {:backend :self} unchecked)))))
        (d/release conn))
      (finally (teardown cfg)))))
