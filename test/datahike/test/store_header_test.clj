(ns datahike.test.store-header-test
  "The store header (0.9 format, step 1): written once at creation, read and
   checked before any branch head is fetched or decoded, by connect, the local
   writer and the GC entry points."
  (:require [clojure.test :refer [deftest testing is]]
            [clojure.java.io :as io]
            [clojure.core.async :as async]
            [datahike.api :as d]
            [datahike.api.impl :as api-impl]
            [datahike.connector :as dc]
            [datahike.gc :as gc]
            [datahike.migrate.fs :as mfs]
            [datahike.online-gc :as online-gc]
            [datahike.schema-cache]
            [datahike.store-header :as sh]
            [datahike.writer :as w]
            [datahike.writing]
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
          (is (= #{:datahike/dev-format} (:required-capabilities h))
              "every header written on the development branch requires the dev format")
          (is (= {} (:optional h)))
          (is (= 0 (:epoch h)))
          (is (string? (get-in h [:created-by :datahike/version])))
          (is (= {:keep-history? true :schema-flexibility :write :attribute-refs? false
                  :index :datahike.index/persistent-set
                  :index-config {:branching-factor 512 :diff-buf-size 0}
                  :crypto-hash? false :commit-graph? true :fuse-index-roots? false
                  :max-string-length 0 :max-bytes-length 0 :max-float-array-length 0
                  :max-double-array-length 0 :max-tuple-string-length 0}
                 (:settings h))
              "every create-time setting, the defaults made explicit")
          (is (= (:settings h) (select-keys (sh/settings {}) sh/settings-keys))
              "an absent setting and its default are one")))
      (testing "the first head carries exactly the header's settings"
        (let [s (raw-store cfg)]
          (try
            (is (= (:settings (raw-header cfg))
                   (select-keys (:config (k/get s :main nil {:sync? true})) sh/settings-keys)))
            (finally (release-raw cfg s)))))
      (testing "a second create neither succeeds nor writes a second header"
        (let [before (raw-header cfg)]
          (is (= :db-already-exists (:type (thrown-data #(d/create-database cfg)))))
          (is (= before (raw-header cfg)))))
      (testing "connect reads the header first, before the branch head"
        (let [[err reads] (with-key-reads #(d/release (d/connect cfg)))]
          (is (nil? err))
          (is (= sh/header-key (first reads)))
          (is (< (.indexOf ^java.util.List reads sh/header-key)
                 (.indexOf ^java.util.List reads :main)))))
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
          (is (not-any? #{:main} reads) "the branch head was read before the header refused the store"))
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
          (k/assoc s :main poison {:sync? true})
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
        (is (not-any? #{:main} reads)))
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

(deftest settings-without-a-key-are-refused
  (let [cfg (file-cfg "hdr-settings-key-")]
    (try
      (d/create-database cfg)
      (rewrite-header! cfg #(update % :settings dissoc :commit-graph?))
      (is (= :datahike.store/malformed-header (:error (thrown-data #(d/connect cfg))))
          "a header names every create-time setting; none is left to a default")
      (finally (teardown cfg)))))

(deftest a-header-without-the-dev-format-is-refused
  (let [cfg (file-cfg "hdr-dev-format-")]
    (try
      (d/create-database cfg)
      (rewrite-header! cfg #(update % :required-capabilities disj sh/dev-format-capability))
      (let [err (thrown-data #(d/connect cfg))]
        (is (= :datahike.store/missing-required-capability (:error err)))
        (is (= #{sh/dev-format-capability} (:missing err))))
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
          (is (not (k/exists? s :main {:sync? true})))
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
  "A store as Datahike 0.8 left it: no header, and the main branch's head under
   `:db`."
  [cfg]
  (d/create-database cfg)
  (let [conn (d/connect cfg)]
    (d/transact conn schema)
    (d/transact conn [{:name "Ada"}])
    (let [store (:store @(:wrapped-atom conn))]
      (k/assoc store :db (assoc-in (k/get store :main nil {:sync? true}) [:config :branch] :db)
               {:sync? true})
      (k/assoc store :branches #{:db} {:sync? true})
      (k/dissoc store :main {:sync? true}))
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
        (is (not-any? #{:db :main} reads)))
      (is (= :datahike.store/legacy-format (:error (thrown-data #(d/create-database cfg)))))
      (is (true? (d/database-exists? cfg)) "it is a database, just not one this version opens")
      (is (nil? (raw-header cfg)))
      (testing "the internal opt-in opens it, writes and collects without adding a header"
        (binding [sh/*open-legacy-stores* true]
          (let [conn (d/connect (assoc cfg :branch :db))]
            (is (= #{["Ada"]} (d/q '[:find ?n :where [_ :name ?n]] @conn)))
            (d/transact conn [{:name "Grace"}])
            @(d/gc-storage conn)
            (is (= #{["Ada"] ["Grace"]} (d/q '[:find ?n :where [_ :name ?n]] @conn)))
            (is (= :cannot-delete-main-db-branch (:type (thrown-data #(d/delete-branch! conn :db)))))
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
        (doseq [cap [:datahike/anything :datahike.store/x :datahike.anything.deeper/x]]
          (is (= :datahike.store/invalid-capability
                 (:error (thrown-data #(sh/declare-understood! cap))))
              (str cap " is in the reserved datahike namespace hierarchy")))
        (is (contains? (sh/declare-understood! :datahikeish/not-reserved) :datahikeish/not-reserved))
        (sh/retract-understood! :datahikeish/not-reserved))
      (testing "arguments are checked before anything runs asynchronously"
        (is (= :datahike.store/invalid-argument
               (:error (thrown-data #(w/create-database-requiring cfg :not-a-coll)))))
        (is (= :datahike.store/invalid-argument
               (:error (thrown-data #(w/create-database-requiring "not a map" #{}))))))
      (testing "a database cannot require a capability this process does not understand"
        (is (= :datahike.store/unknown-required-capability
               (:error (thrown-data #(api-impl/create-database-requiring
                                      cfg #{:test-app/constraints})))))
        (is (false? (ks/store-exists? (:store cfg) {:sync? true}))))
      (sh/declare-understood! :test-app/constraints)
      (try
        (testing "it runs :initial-tx like create-database"
          (is (map? (api-impl/create-database-requiring (assoc cfg :initial-tx schema)
                                                        #{:test-app/constraints})))
          (let [conn (d/connect cfg)]
            (is (= #{[:name]} (set (d/q '[:find ?i :where [_ :db/ident ?i] [(= ?i :name)]] @conn))))
            (d/release conn)))
        (is (= #{:test-app/constraints :datahike/dev-format}
               (:required-capabilities (raw-header cfg))))
        (finally (sh/retract-understood! :test-app/constraints)))
      (testing "a process that does not declare it cannot open the store"
        (let [[err reads] (with-key-reads #(d/connect cfg))]
          (is (= :datahike.store/unknown-required-capability (:error err)))
          (is (not-any? #{:main} reads))))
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
          (testing "the background loop stops instead of waking and warning forever"
            (let [calls (atom 0)
                  online-gc! online-gc/online-gc!]
              (with-redefs [online-gc/online-gc! (fn [& args] (swap! calls inc) (apply online-gc! args))]
                (let [stop-ch (online-gc/start-background-gc! (:store @conn) {:interval-ms 10})]
                  (Thread/sleep 300)
                  (is (zero? @calls))
                  (async/close! stop-ch)))))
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
          (k/update s :main #(assoc-in % [:config :keep-history?] false) {:sync? true})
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

;; =============================================================================
;; Fix round 1
;; =============================================================================

(defn- tiered-cfg [prefix & {:as store-opts}]
  (let [id (random-uuid)]
    {:store (merge {:backend :tiered :id id
                    :frontend-config {:backend :memory :id id}
                    :backend-config {:backend :file :path (mfs/temp-store-path! prefix) :id id}}
                   store-opts)
     :keep-history? true
     :schema-flexibility :write
     :max-string-length 0}))

(deftest branch-names-are-checked-at-the-storage-boundary
  (let [cfg (mem-cfg)]
    (try
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn schema)
          (is (= :datahike.store/invalid-branch-name
                 (:error (thrown-data #(d/branch! conn :main #_{:clj-kondo/ignore [:type-mismatch]} [:header]))))
              "the header key is not a branch")
          (doseq [bad [:db [:header] :branches :datahike/gc-roots :datahike.anything/x
                       "db" (random-uuid) nil]]
            (testing (pr-str bad)
              (is (= :datahike.store/invalid-branch-name
                     (:error (thrown-data #(d/branch! conn :main bad))))
                  "as the new branch")
              (is (= :datahike.store/invalid-branch-name
                     (:error (thrown-data #(d/force-branch! @conn bad #{:main}))))
                  "as the forced branch")
              (is (= :datahike.store/invalid-branch-name
                     (:error (thrown-data #(d/delete-branch! conn bad))))
                  "as the deleted branch")))
          (is (= :datahike.store/invalid-branch-name
                 (:error (thrown-data #(d/branch! conn :branches :b1))))
              "as the source of a branch")
          (is (= :datahike.store/invalid-branch-name
                 (:error (thrown-data #(d/merge-db conn #{:branches} []))))
              "as a merge parent")
          (is (= :datahike.store/invalid-branch-name
                 (:error (thrown-data #(d/connect (assoc cfg :branch :branches)))))
              "as the branch a connection writes")
          (is (= #{:main} (d/branches conn)) "nothing was written")
          (testing "an ordinary branch still works"
            (d/branch! conn :main :feature)
            (is (= #{:main :feature} (d/branches conn))))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest the-main-branch-is-main
  (let [cfg (mem-cfg)]
    (try
      (testing "0.8's name is refused at creation, which writes nothing"
        (let [e (try (d/create-database (assoc cfg :branch :db)) (catch Throwable e e))]
          (is (= :datahike.store/invalid-branch-name (:error (ex-data e))))
          (is (re-find #":main" (ex-message e))))
        (is (false? (d/database-exists? cfg))))
      (d/create-database cfg)
      (let [conn (d/connect cfg)
            named (d/connect (assoc cfg :branch :main))
            store (:store @(:wrapped-atom conn))]
        (try
          (is (identical? conn named) "naming no branch means :main")
          (is (= :main (get-in @conn [:config :branch])))
          (is (k/exists? store :main {:sync? true}))
          (is (not (k/exists? store :db {:sync? true})) "the 0.8 key marks 0.8 stores only")
          (testing "0.8's name is refused where a branch is read or written"
            (doseq [[what f] {"connect" #(d/connect (assoc cfg :branch :db))
                              "source" #(d/branch! conn :db :b1)
                              "merge parent" #(d/merge-db conn #{:db} [])
                              "fast-forward" #(d/fast-forward! conn :db)}]
              (is (= :datahike.store/invalid-branch-name (:error (thrown-data f))) what)))
          (is (some? (:db-after (d/transact conn schema))) "the refusals leave the writer running")
          (is (= :cannot-delete-main-db-branch (:type (thrown-data #(d/delete-branch! conn :main)))))
          (is (= #{:main} (d/branches conn)))
          (finally (d/release named) (d/release conn))))
      (finally (teardown cfg)))))

(deftest a-headerless-store-is-never-opened-without-the-opt-in
  (testing "an empty store ends the open before any tier is populated or head read"
    (let [cfg (mem-cfg)
          s (ks/create-store (:store cfg) {:sync? true})]
      (try
        (let [[err reads] (with-key-reads #(d/connect cfg))]
          (is (= :db-does-not-exist (:type err)))
          (is (not-any? #{:main} reads)))
        (finally (release-raw cfg s) (ks/delete-store (:store cfg) {:sync? true})))))
  (testing "a tiered store is judged by its backend, also with a warm frontend"
    (let [cfg (tiered-cfg "hdr-tiered-")]
      (try
        (d/create-database cfg)
        (d/release (d/connect cfg))
        ;; a newer header lands in the backend; the frontend still caches the old one
        (let [backend (get-in cfg [:store :backend-config])
              b (ks/connect-store backend {:sync? true})]
          (try (k/assoc b sh/header-key (assoc (k/get b sh/header-key nil {:sync? true}) :format-version 99)
                        {:sync? true})
               (finally (ks/release-store backend b {:sync? true}))))
        (let [frontend (get-in cfg [:store :frontend-config])
              f (ks/connect-store frontend {:sync? true})]
          (is (= 1 (:format-version (k/get f sh/header-key nil {:sync? true})))
              "precondition: the frontend holds the stale header")
          (ks/release-store frontend f {:sync? true}))
        (is (= :datahike.store/unknown-format-version (:error (thrown-data #(d/connect cfg)))))
        (finally (teardown cfg))))))

(deftest the-legacy-opt-in-is-needed-for-every-hand-out
  (let [cfg (file-cfg "hdr-legacy-reuse-")]
    (try
      (make-legacy! cfg)
      (let [legacy (assoc cfg :branch :db)
            conn (binding [sh/*open-legacy-stores* true] (d/connect legacy))
            store (:store @(:wrapped-atom conn))]
        (try
          (is (= :datahike.store/legacy-format (:error (thrown-data #(d/connect cfg)))))
          (is (= :datahike.store/invalid-branch-name (:error (thrown-data #(d/connect legacy))))
              "a registered legacy connection is not reused without the opt-in")
          (is (= :datahike.store/legacy-format
                 (:error (thrown-data #(sh/assert-opened! store "test")))))
          (is (= :datahike.store/legacy-format
                 (:error (ex-data (async/<!! (sh/recheck! store {:sync? false}))))))
          (binding [sh/*open-legacy-stores* true]
            (let [again (d/connect legacy)]
              (is (identical? conn again))
              (d/release again))
            (is (nil? (async/<!! (sh/recheck! store {:sync? false})))))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest creation-needs-a-fenced-store
  (testing "a tiered store that gives up conditional writes is refused before anything is opened"
    (doseq [policy [:write-behind :write-around :frontend-only]]
      (let [cfg (tiered-cfg "hdr-unfenced-" :write-policy policy)]
        (is (= :datahike.store/unfenced-store (:error (thrown-data #(d/create-database cfg))))
            (str policy))
        (is (false? (ks/store-exists? (:store cfg) {:sync? true}))))))
  (testing "write-through is fenced"
    (let [cfg (tiered-cfg "hdr-fenced-" :write-policy :write-through)]
      (try
        (is (map? (d/create-database cfg)))
        (finally (teardown cfg)))))
  (testing "concurrent creates of one memory store id: exactly one succeeds"
    (dotimes [_ 5]
      (let [cfg (mem-cfg)
            start (promise)
            fs (doall (for [_ (range 4)]
                        (future @start
                                (try (d/create-database cfg) :ok
                                     (catch Throwable e (or (:type (ex-data e)) e))))))]
        (try
          (deliver start true)
          (let [rs (mapv deref fs)]
            (is (= 1 (count (filter #{:ok} rs))) (pr-str rs))
            (is (every? #{:ok :db-already-exists} rs) (pr-str rs)))
          (finally (teardown cfg)))))))

(deftest raw-store-accessors-check-the-header
  (let [cfg (mem-cfg)]
    (try
      (d/create-database cfg)
      (let [conn (d/connect cfg)
            _ (d/transact conn schema)
            cid (get-in @conn [:meta :datahike/commit-id])
            db @conn]
        (d/release conn)
        (let [s (raw-store cfg)
              header (k/get s sh/header-key nil {:sync? true})]
          (try
            (testing "a readable header: the raw store reads as before"
              (is (= cid (get-in (d/commit-as-db s cid) [:meta :datahike/commit-id])))
              (is (= cid (get-in (d/branch-as-db s :main) [:meta :datahike/commit-id]))))
            (k/assoc s sh/header-key (assoc header :format-version 99) {:sync? true})
            (testing "an unknown format is refused before any head or commit is read"
              (let [[err reads] (with-key-reads #(d/commit-as-db s cid))]
                (is (= :datahike.store/unknown-format-version (:error err)))
                (is (not-any? #{cid} reads)))
              (let [[err reads] (with-key-reads #(d/branch-as-db s :main))]
                (is (= :datahike.store/unknown-format-version (:error err)))
                (is (not-any? #{:main} reads)))
              (is (= :datahike.store/unknown-format-version
                     (:error (thrown-data #(d/force-branch! db :forced #{:main}))))
                  "force-branch! with a db value rechecks its store"))
            (k/dissoc s sh/header-key {:sync? true})
            (testing "a headerless store is read only as 0.8, under the opt-in"
              (is (= :datahike.store/legacy-format (:error (thrown-data #(d/branch-as-db s :main)))))
              (binding [sh/*open-legacy-stores* true]
                (is (= cid (get-in (d/branch-as-db s :main) [:meta :datahike/commit-id])))))
            (finally (release-raw cfg s)))))
      (finally (teardown cfg))))
  (testing "an empty store holds no database"
    (let [cfg (mem-cfg)
          s (ks/create-store (:store cfg) {:sync? true})]
      (try
        (is (= :datahike.store/no-database (:error (thrown-data #(d/branch-as-db s :main)))))
        (finally (release-raw cfg s) (ks/delete-store (:store cfg) {:sync? true}))))))

(deftest the-header-is-the-authority-for-create-time-settings
  (let [cfg (assoc (mem-cfg) :commit-graph? true)]
    (try
      (d/create-database cfg)
      (testing ":allow-unsafe-config does not let a connect change a header-fixed setting"
        (let [err (thrown-data #(d/connect (assoc cfg :keep-history? false :allow-unsafe-config true)))]
          (is (= :config-does-not-match-stored-db (:type err)))
          (is (= :datahike.store/header-settings-mismatch (:error err)))
          (is (= {:keep-history? {:header true :config false}} (:conflicts err)))))
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn schema)
          (testing "a reused connection refuses a conflicting store-fixed setting"
            (is (= :datahike.store/header-settings-mismatch
                   (:error (thrown-data #(d/connect (assoc cfg :commit-graph? false
                                                           :allow-unsafe-config true)))))))
          (testing "a head that disagrees with the header is refused on every read, not only the first"
            (k/update (:store @(:wrapped-atom conn)) :main
                      #(assoc-in % [:config :keep-history?] false) {:sync? true})
            (is (= :datahike.store/header-settings-mismatch (:error (thrown-data #(deref conn))))
                "deref")
            (is (= :datahike.store/header-settings-mismatch
                   (:error (thrown-data #(d/transact conn [{:name "x"}]))))
                "the writer's re-read")
            (is (= :datahike.store/header-settings-mismatch
                   (:error (thrown-data #(d/branch-as-db conn :main))))
                "branch-as-db"))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest gc-checks-before-the-head-is-refreshed
  (let [cfg (file-cfg "hdr-gc-refresh-")]
    (try
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn schema)
          (rewrite-header! cfg #(assoc % :format-version 99))
          (testing "d/gc-storage through the writer refuses before the writer re-reads the head"
            (let [reloads (atom 0)
                  reload datahike.writing/reload-branch-head]
              (with-redefs [datahike.writing/reload-branch-head
                            (fn [& args] (swap! reloads inc) (apply reload args))]
                (is (= :datahike.store/unknown-format-version
                       (:error (thrown-data #(deref (d/gc-storage conn))))))
                (is (zero? @reloads)))))
          (testing "the read-only marks run the same check"
            (let [db @(:wrapped-atom conn)]
              (is (= :datahike.store/unknown-format-version
                     (:error (ex-data (async/<!! (gc/reachable-store-refs db))))))
              (is (= :datahike.store/unknown-format-version
                     (:error (ex-data (async/<!! (gc/reachable-external-secondary-roots db))))))))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest creation-interrupted-after-the-head-before-the-branch-set
  ;; DOCUMENTS today's behaviour; closing this window is a follow-up. A crash
  ;; between the `:main` head and the `:branches` set leaves a database that
  ;; opens and transacts but has no branch set, which the collector refuses.
  (let [cfg (file-cfg "hdr-crash-branches-")]
    (try
      (let [assoc* k/assoc]
        (is (= "simulated crash"
               (try (with-redefs [k/assoc (fn [s key & more]
                                            (if (= :branches key)
                                              (throw (ex-info "simulated crash" {}))
                                              (apply assoc* s key more)))]
                      (d/create-database cfg))
                    nil
                    (catch Throwable e (ex-message e))))))
      (let [s (raw-store cfg)]
        (try
          (is (some? (k/get s sh/header-key nil {:sync? true})))
          (is (k/exists? s :main {:sync? true}))
          (is (not (k/exists? s :branches {:sync? true})))
          (finally (release-raw cfg s))))
      (is (true? (d/database-exists? cfg)))
      (is (= :db-already-exists (:type (thrown-data #(d/create-database cfg))))
          "create does not finish it")
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn schema)
          (is (nil? (d/branches conn)))
          (is (some? (thrown-data #(deref (d/gc-storage conn))))
              "the collector refuses a store without a branch set")
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest refusals-release-the-store
  (let [cfg (file-cfg "hdr-release-")
        releases (atom 0)
        release ks/release-store]
    (try
      (d/create-database cfg)
      (rewrite-header! cfg #(assoc % :format-version 99))
      (with-redefs [ks/release-store (fn [& args] (swap! releases inc) (apply release args))]
        (is (some? (thrown-data #(d/connect cfg))))
        (is (= 1 @releases) "connect")
        (reset! releases 0)
        (is (some? (thrown-data #(d/create-database cfg))))
        (is (= 1 @releases) "create"))
      (finally (teardown cfg))))
  (let [cfg (mem-cfg)
        s (ks/create-store (:store cfg) {:sync? true})
        releases (atom 0)
        release ks/release-store]
    (try
      (with-redefs [ks/release-store (fn [& args] (swap! releases inc) (apply release args))]
        (is (= :db-does-not-exist (:type (thrown-data #(d/connect cfg)))))
        (is (= 1 @releases) "connect to an empty store"))
      (finally (release-raw cfg s) (ks/delete-store (:store cfg) {:sync? true})))))

;; =============================================================================
;; Create-time settings: one representation, adopted before anything is built
;; =============================================================================

(defn- header-of [conn]
  (:header (sh/opened (:store @(:wrapped-atom conn)))))

(defn- stored-settings [conn branch]
  (select-keys (:config (k/get (:store @(:wrapped-atom conn)) branch nil {:sync? true}))
               sh/settings-keys))

(def ^:private long-string (apply str (repeat 5000 "x")))

(deftest a-connect-cannot-add-a-create-time-setting
  ;; created without value-size caps: unbounded, recorded as 0
  (let [cfg (dissoc (mem-cfg) :max-string-length)]
    (try
      (d/create-database cfg)
      (testing "a cap the database was created without is a config mismatch, not a new setting"
        (let [err (thrown-data #(d/connect (assoc cfg :max-string-length 4096)))]
          (is (= :config-does-not-match-stored-db (:type err)))
          (is (= {:max-string-length {:header 0 :config 4096}} (:conflicts err)))))
      (testing "so a transaction under the caller's cap never reaches a head, and the next open succeeds"
        (let [conn (d/connect cfg)]
          (try
            (d/transact conn schema)
            (d/transact conn [{:name long-string}])
            (is (= 0 (get-in @conn [:config :max-string-length])))
            (is (= (:settings (header-of conn)) (stored-settings conn :main)))
            (finally (d/release conn))))
        (let [conn (d/connect cfg)]
          (is (= 1 (count (d/q '[:find ?e :where [?e :name]] @conn))))
          (d/release conn)))
      (testing "giving the header's value is no conflict"
        (d/release (d/connect (assoc cfg :max-string-length 0))))
      (finally (teardown cfg)))))

(deftest an-omitted-setting-is-the-headers
  (let [cfg (-> (mem-cfg) (dissoc :max-string-length)
                (assoc :value-caps :default :index-config {:branching-factor 64}))
        plain (dissoc cfg :value-caps :index-config)]
    (try
      (d/create-database cfg)
      (let [conn (d/connect plain)]
        (try
          (is (= 4096 (get-in @conn [:config :max-string-length])))
          (is (= {:branching-factor 64 :diff-buf-size 0} (get-in @conn [:config :index-config])))
          (is (= 64 (:datahike/branching-factor (:store @(:wrapped-atom conn))))
              "the storage handlers are built from the header's settings")
          (d/transact conn schema)
          (is (= :transact/max-length
                 (:error (thrown-data #(d/transact conn [{:name long-string}]))))
              "the header's cap is enforced")
          (testing "a reused connection is handed out under the same rule"
            (let [again (d/connect plain)]
              (is (identical? conn again))
              (d/release again))
            (is (= :datahike.store/header-settings-mismatch
                   (:error (thrown-data #(d/connect (assoc plain :max-string-length 100)))))))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest unsafe-config-does-not-add-an-absent-setting
  ;; created without :commit-graph?, :fuse-index-roots? or :index-config
  (let [cfg (mem-cfg)]
    (try
      (d/create-database cfg)
      (doseq [[k v] [[:commit-graph? false]
                     [:fuse-index-roots? true]
                     [:index-config {:branching-factor 64}]
                     [:index-config {:diff-buf-size 8}]]]
        (testing (pr-str k v)
          (let [err (thrown-data #(d/connect (assoc cfg k v :allow-unsafe-config true)))]
            (is (= :config-does-not-match-stored-db (:type err)))
            (is (= :datahike.store/header-settings-mismatch (:error err)))
            (is (= [k] (keys (:conflicts err)))))))
      (testing "omitted under :allow-unsafe-config, they are the header's, in every head"
        (let [conn (d/connect (assoc cfg :allow-unsafe-config true))]
          (try
            (is (= (:settings (header-of conn))
                   (select-keys (:config @conn) sh/settings-keys)))
            (d/transact conn schema)
            (d/transact conn [{:name "a"}])
            (is (= (:settings (header-of conn)) (stored-settings conn :main)))
            (finally (d/release conn))))
        ;; (0.8 also persists :allow-unsafe-config itself, so the next open
        ;; needs it again.)
        (let [conn (d/connect (assoc cfg :allow-unsafe-config true))]
          (is (= (:settings (header-of conn)) (stored-settings conn :main)))
          (d/release conn)))
      (finally (teardown cfg)))))

(deftest force-branch-publishes-only-the-headers-settings
  (let [cfg (mem-cfg)]
    (try
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn schema)
          (let [store (:store @(:wrapped-atom conn))
                stored-keys #(set (map :key (k/keys store {:sync? true})))
                before (stored-keys)]
            (testing "a db value with other create-time settings is refused before anything is written"
              (doseq [db [(assoc-in @conn [:config :keep-history?] false)
                          (assoc-in @conn [:config :index-config :branching-factor] 64)
                          (assoc-in @conn [:config :commit-graph?] false)]]
                (is (= :datahike.store/header-settings-mismatch
                       (:error (thrown-data #(d/force-branch! db :forced #{:main}))))))
              (is (= before (stored-keys)))
              (is (= #{:main} (d/branches conn))))
            (testing "a db value lacking a setting publishes the header's"
              (d/force-branch! (update @conn :config dissoc :commit-graph? :max-string-length :index-config)
                               :forced #{:main})
              (is (= (:settings (header-of conn)) (stored-settings conn :forced)))))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest fast-forward-publishes-only-the-headers-settings
  ;; A fast-forward makes an existing record the head without `commit!`, so it
  ;; checks the record itself.
  (let [cfg (mem-cfg)]
    (try
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn schema)
          (d/branch! conn :main :feature)
          (let [feature (d/connect (assoc cfg :branch :feature))]
            (try (d/transact feature [{:name "b"}])
                 (finally (d/release feature))))
          (let [store (:store @(:wrapped-atom conn))
                intact (k/get store :feature nil {:sync? true})
                before (k/get store :main nil {:sync? true})]
            (testing "a target with other create-time settings is refused, and the head stays"
              (doseq [[k v] {:keep-history? false :commit-graph? false}]
                (k/assoc store :feature (assoc-in intact [:config k] v) {:sync? true})
                (is (= :datahike.store/header-settings-mismatch
                       (:error (thrown-data #(d/fast-forward! conn :feature)))))
                (is (= (get-in before [:meta :datahike/commit-id])
                       (get-in (k/get store :main nil {:sync? true}) [:meta :datahike/commit-id])
                       (d/commit-id @conn)))))
            (testing "a store key that is not a branch is refused as a target"
              (is (= :datahike.store/invalid-branch-name
                     (:error (thrown-data #(d/fast-forward! conn :branches))))))
            (testing "a target lacking a setting is published with the header's"
              (k/assoc store :feature (update intact :config dissoc :commit-graph? :max-string-length)
                       {:sync? true})
              (d/fast-forward! conn :feature)
              (is (= (get-in intact [:meta :datahike/commit-id]) (d/commit-id @conn)))
              (is (= (:settings (header-of conn)) (stored-settings conn :main)))))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(defn- copy-store-files!
  "Replace the files of the store at `to` with those of the store at `from`:
   another process replacing the database under the same store."
  [from to]
  (doseq [f (.listFiles (io/file to)) :when (.isFile ^java.io.File f)]
    (io/delete-file f))
  (doseq [f (.listFiles (io/file from)) :when (.isFile ^java.io.File f)]
    (io/copy f (io/file to (.getName ^java.io.File f)))))

(deftest gc-refuses-a-database-replaced-under-the-same-store
  (let [cfg (file-cfg "hdr-gc-replaced-")
        replacement (-> (file-cfg "hdr-gc-replacement-")
                        (assoc-in [:store :id] (get-in cfg [:store :id]))
                        (assoc :keep-history? false))]
    (try
      (d/create-database cfg)
      (d/create-database replacement)
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn schema)
          (dotimes [i 3] (d/transact conn [{:name (str "n" i)}]))
          ;; the view the background collector works from: no deref
          (let [db @(:wrapped-atom conn)]
            (testing "a db value whose settings differ from the header is not collected under"
              (is (= :datahike.store/header-settings-mismatch
                     (:error (ex-data (async/<!! (gc/gc-storage! (assoc-in db [:config :keep-history?] false))))))))
            (testing "a head of another lineage under the same header is refused"
              (k/update (:store db) :main #(assoc-in % [:meta :datahike/id] (random-uuid)) {:sync? true})
              (is (= :datahike.store/lineage-changed
                     (:error (ex-data (async/<!! (gc/gc-storage! db))))))
              (k/update (:store db) :main #(assoc-in % [:meta :datahike/id] (get-in db [:meta :datahike/id]))
                        {:sync? true})
              (is (set? (async/<!! (gc/gc-storage! db))) "the same database collects again"))
            (testing "a replacement with other :keep-history? is refused by the old connection's collectors"
              (copy-store-files! (get-in replacement [:store :path]) (get-in cfg [:store :path]))
              (is (= :datahike.store/header-replaced
                     (:error (ex-data (async/<!! (gc/gc-storage! db))))))
              (let [cycles (atom 0)
                    gc-storage! gc/gc-storage!]
                (with-redefs [gc/gc-storage! (fn [& args] (swap! cycles inc) (apply gc-storage! args))]
                  (let [stop (gc/start-background-gc! conn {:interval-ms 10})]
                    (Thread/sleep 300)
                    (let [after-first @cycles]
                      (Thread/sleep 300)
                      (is (pos? after-first))
                      (is (= after-first @cycles) "the background collector stopped"))
                    (stop))))))
          (finally (d/release conn))))
      (finally (teardown replacement) (teardown cfg)))))

(deftest an-omitted-non-default-setting-is-the-headers
  ;; created with settings that are NOT what config loading fills in
  (let [cfg (assoc (mem-cfg) :keep-history? false :commit-graph? false)
        bare {:store (:store cfg)}]
    (try
      (d/create-database cfg)
      (let [conn (d/connect bare)]
        (try
          (is (false? (get-in @conn [:config :keep-history?]))
              "the default config loading put in its place is not a conflict")
          (is (false? (get-in @conn [:config :commit-graph?])))
          (testing "a reuse that omits it is handed the connection"
            (let [again (d/connect bare)]
              (is (identical? conn again))
              (d/release again)))
          (testing "naming another value is refused, fresh or reused"
            (is (= {:keep-history? {:header false :config true}}
                   (:conflicts (thrown-data #(d/connect (assoc bare :keep-history? true)))))))
          (finally (d/release conn))))
      (is (= :config-does-not-match-stored-db
             (:type (thrown-data #(d/connect (assoc bare :keep-history? true))))))
      (finally (teardown cfg)))))

(deftest gc-marks-with-the-headers-settings
  (let [cfg (file-cfg "hdr-gc-settings-")
        history-count (fn [conn]
                        (count (d/q '[:find ?v ?t ?op :where [100 :name ?v ?t ?op]]
                                    (d/history @conn))))]
    (try
      (d/create-database cfg)
      (let [conn (d/connect cfg)
            before (try
                     (d/transact conn schema)
                     (dotimes [i 5]
                       (d/transact conn [{:db/id 100 :name (str "v" i)}]))
                     (let [before (history-count conn)]
                       (is (= 9 before))
                       ;; an incomplete db value: the settings check passes
                       ;; (nothing to compare); the mark must still walk the
                       ;; temporal trees
                       (is (set? (async/<!! (gc/gc-storage!
                                             (update @conn :config dissoc :keep-history? :attribute-refs?)
                                             (java.util.Date.) {:min-age-ms 0}))))
                       (is (set? (async/<!! (gc/reachable-store-refs
                                             (update @conn :config dissoc :keep-history?)))))
                       before)
                     (finally (d/release conn)))
            conn (d/connect cfg)]
        (try
          (is (= before (history-count conn)) "the temporal nodes survived the sweep")
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest creation-on-another-branch-is-refused
  (let [cfg (assoc (mem-cfg) :branch :experiment)]
    (let [err (thrown-data #(d/create-database cfg))]
      (is (= :datahike.store/create-on-non-default-branch (:error err)))
      (is (= :experiment (:branch err))))
    (is (false? (d/database-exists? (dissoc cfg :branch))) "nothing was created")))

(deftest a-connections-config-handed-back-in-is-the-callers-own
  ;; caller intent is read from the map handed to connect, every time: a
  ;; `(:config @conn)` names every setting, with the header's values
  (let [cfg (assoc (mem-cfg) :keep-history? false)
        bare {:store (:store cfg)}]
    (try
      (d/create-database cfg)
      (let [conn (d/connect bare)
            conn-cfg (:config @conn)]
        (try
          (is (nil? (meta conn-cfg)) "nothing of the caller's intent is kept on the config")
          (testing "warm reuse"
            (let [again (d/connect conn-cfg)]
              (is (identical? conn again) "unchanged, it is accepted")
              (d/release again))
            (is (= {:keep-history? {:header false :config true}}
                   (:conflicts (thrown-data #(d/connect (assoc conn-cfg :keep-history? true)))))
                "edited, it is refused")
            (is (= :datahike.store/header-settings-mismatch
                   (:error (thrown-data #(d/connect (update conn-cfg :index-config assoc :branching-factor 64))))))
            (let [again (d/connect (dissoc conn-cfg :keep-history?))]
              (is (identical? conn again) "a removed setting is the header's again")
              (d/release again)))
          (finally (d/release conn))))
      (testing "fresh connect"
        (let [conn (d/connect bare)
              conn-cfg (:config @conn)]
          (d/release conn)
          (let [again (d/connect conn-cfg)]
            (is (false? (get-in @again [:config :keep-history?])) "unchanged, it is accepted")
            (d/release again))
          (is (= {:keep-history? {:header false :config true}}
                 (:conflicts (thrown-data #(d/connect (assoc conn-cfg :keep-history? true)))))
              "edited, it is refused")))
      (testing "the stored head's config carries no caller intent"
        (let [conn (d/connect bare)]
          (try
            (d/transact conn schema)
            (is (nil? (meta (:config (k/get (:store @(:wrapped-atom conn)) :main nil {:sync? true})))))
            (finally (d/release conn)))))
      (finally (teardown cfg)))))

(deftest nested-nils-in-a-supplied-setting-are-not-settings
  (let [cfg (assoc (mem-cfg) :index-config {:branching-factor nil})]
    (try
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (is (= 512 (get-in @conn [:config :index-config :branching-factor])))
          (finally (d/release conn))))
      (testing "an explicit false or 0 is still a setting"
        (is (= {:max-string-length {:header 0 :config 4096}}
               (:conflicts (thrown-data #(d/connect (assoc cfg :max-string-length 4096))))))
        (let [conn (d/connect (assoc cfg :max-string-length 0 :keep-history? true))]
          (d/release conn))
        (is (= {:keep-history? {:header true :config false}}
               (:conflicts (thrown-data #(d/connect (assoc cfg :keep-history? false)))))))
      (finally (teardown cfg)))))

(deftest creation-checks-the-branch-it-publishes
  (let [cfg (mem-cfg)]
    (try
      (is (= :datahike.store/create-on-non-default-branch
             (:error (thrown-data #(binding [datahike.config/*default-db-branch* :experiment]
                                     (d/create-database cfg)))))
          "rebinding the default branch does not change where the first head goes")
      (is (false? (d/database-exists? cfg)))
      (finally (ks/delete-store (:store cfg) {:sync? true})))))

(defn- reopen-config
  "What the Kabel listener reopens a database with: the header's settings and
   local store access."
  [cfg]
  (-> (:settings (raw-header cfg))
      (assoc :store (:store cfg) :writer {:backend :self})))

(deftest internal-connect-options-are-ignored
  (let [cfg (assoc (mem-cfg) :keep-history? false)
        backfill (assoc (mem-cfg) :allow-index-backfill? true)]
    (try
      (d/create-database cfg)
      (d/create-database backfill)
      (testing "no option selects the reopen policy"
        (is (= :config-does-not-match-stored-db
               (:type (thrown-data #(d/connect {:store (:store backfill)}
                                               {:datahike.connector/adopt-stored-config? true}))))))
      (testing "what the caller supplied cannot be injected"
        (is (= :datahike.store/header-settings-mismatch
               (:error (thrown-data #(d/connect (assoc cfg :keep-history? true)
                                                {sh/supplied-key {}}))))))
      (finally (teardown cfg) (teardown backfill)))))

(deftest reopen-takes-the-rest-of-the-config-from-the-head
  (let [cfg (assoc (mem-cfg) :allow-index-backfill? true :allow-unsafe-config false)]
    (try
      (d/create-database cfg)
      (let [conn (dc/reopen (reopen-config cfg))]
        (try
          (is (true? (get-in @conn [:config :allow-index-backfill?])))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest reopen-reuses-a-live-connection
  ;; e.g. the pg server opened the database before the Kabel listener starts
  (let [cfg (assoc (mem-cfg) :allow-index-backfill? true)]
    (try
      (d/create-database cfg)
      (let [reopen (reopen-config cfg)
            conn (d/connect cfg)]
        (try
          (let [again (dc/reopen reopen)]
            (is (identical? conn again))
            (d/release again))
          (testing "an ordinary connect omitting the setting is still refused"
            (is (= :config-does-not-match-existing-connections
                   (:type (thrown-data #(d/connect {:store (:store cfg)}))))))
          (testing "the ordinary checks still run"
            (is (= :datahike.store/header-settings-mismatch
                   (:error (thrown-data #(dc/reopen (assoc reopen :keep-history? false)))))))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest reopen-does-not-inherit-a-live-connections-unsafe-flag
  ;; a process opened the database with :allow-unsafe-config true (no stored
  ;; config check); a reopen that does not set the flag itself gets what an
  ;; ordinary connect without it gets
  (let [cfg (mem-cfg)]
    (try
      (d/create-database cfg)
      (let [conn (d/connect (assoc cfg :allow-unsafe-config true))]
        (try
          (is (= :config-does-not-match-existing-connections
                 (:type (thrown-data #(d/connect cfg)))))
          (is (= :config-does-not-match-existing-connections
                 (:type (thrown-data #(dc/reopen (reopen-config cfg))))))
          (finally (d/release conn))))
      (finally (teardown cfg)))))

(deftest only-create-time-settings-are-adopted-from-a-header
  (let [header {:settings (assoc (sh/settings {}) :allow-unsafe-config true)}]
    (is (= (set sh/settings-keys) (set (keys (sh/header-settings header)))))
    (is (not (contains? (sh/adopt-settings {} {} header) :allow-unsafe-config)))))

(deftest a-stored-unsafe-flag-does-not-skip-the-consistency-check
  (let [cfg (assoc (file-cfg "unsafe-head") :allow-unsafe-config true)
        reopen (reopen-config (do (d/create-database cfg) cfg))]
    (try
      (testing "a database moved under another store id is refused"
        (is (= :store-identity-mismatch
               (:type (thrown-data #(dc/reopen (assoc-in reopen [:store :id] (random-uuid))))))))
      (testing "under its own id it reopens"
        (let [conn (dc/reopen reopen)]
          (d/release conn)
          (is (some? conn))))
      (testing "the reopening process's own flag still skips it"
        (let [conn (dc/reopen (-> reopen
                                  (assoc-in [:store :id] (random-uuid))
                                  (assoc :allow-unsafe-config true)))]
          (d/release conn)
          (is (some? conn))))
      (finally (teardown cfg)))))
