(ns datahike.test.stratum-vt-test
  "Tests for the stratum secondary-index adapter's `:valid-time` (SCD2) mode.

   When the index config declares `:valid-time true`, the adapter:

   - Materialises `:_valid_from` / `:_valid_to` columns on every row,
     populated from the writing tx's `:db.valid/from` / `:db.valid/to`
     tx-meta (falling back to `:db/txInstant` for non-vt-bearing txes).
   - On entity update, the previous open row's `:_valid_to` is closed
     to the new tx's vt-from, and a new row is appended carrying the
     merged-with-previous attribute values plus the new vt-window.
   - `IValidTimeAware/-search-at-vt` translates `valid-at` / window-
     overlap into stratum WHERE predicates on the two vt columns.

   No Thread/sleep is needed: `instantiate-secondary` auto-detects
   whether AEVT has any datoms for the indexed attrs at registration
   time. When the index is registered on an empty (or empty-for-
   these-attrs) DB, status is set to `:ready` directly and no async
   `build-secondary-index!` dispatch fires — eliminating the race
   between the async backfill and subsequent user writes."
  (:require [clojure.test :as t :refer [is deftest testing]]
            [datahike.datom :as dd]
            [datahike.api :as d]
            [datahike.index.secondary :as sec]
            [datahike.index.secondary.stratum]
            [datahike.migrate :as m]
            [datahike.migrate.fs :as fs]
            [datahike.migrate.manifest :as manifest]
            [datahike.versioning :as dv]
            [stratum.api :as st]
            [stratum.dataset :as sd]))

(defn- fresh-conn
  ([] (fresh-conn {}))
  ([config]
   (let [cfg (merge {:store {:backend :memory :id (random-uuid)}
                     :schema-flexibility :write
                     :keep-history? true}
                    config)]
     (d/create-database cfg)
     (d/connect cfg))))

(defn- index-dataset [conn idx-ident]
  (.-dataset ^datahike.index.secondary.stratum.StratumIndex
   (-> (d/db conn) :secondary-indices idx-ident)))

(defn- vt-rows [conn idx-ident]
  (vec (st/q {:from (index-dataset conn idx-ident)
              :select [:eid
                       :_valid_from :_valid_to
                       :_system_from :_system_to
                       :name :salary]})))

(defn- error-data [f]
  (try (f) nil
       (catch clojure.lang.ExceptionInfo e (ex-data e))))

(defn- at-request [at]
  {:system {:mode :current}
   :valid {:mode :at :at at}})

(defn- register-vt-index! [conn]
  (d/transact conn [{:db/ident :emp/name
                     :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one
                     :db/unique :db.unique/identity}
                    {:db/ident :emp/salary
                     :db/valueType :db.type/long
                     :db/cardinality :db.cardinality/one}
                    {:db/ident :idx/employees
                     :db.secondary/type :stratum
                     :db.secondary/attrs [:emp/name :emp/salary]
                     :db.secondary/config {:valid-time true}
                     :db.secondary/status :ready}]))

;; ============================================================================
;; Dataset shape — vt config wires through

(deftest vt-mode-flag-creates-vt-columns
  (let [conn (fresh-conn)]
    (register-vt-index! conn)
    (let [ds (index-dataset conn :idx/employees)]
      (testing "vt cols exist on the empty initial dataset"
        (is (contains? (set (keys (st/columns ds))) :_valid_from))
        (is (contains? (set (keys (st/columns ds))) :_valid_to)))
      (testing "metadata round-trips the valid-axis config"
        ;; Stratum's bitemporal config carries both axes by default —
        ;; we assert the valid axis specifically.
        (is (= {:from-col :_valid_from :to-col :_valid_to :unit :micros}
               (get-in (:metadata ds) [:bitemporal :valid]))))
      (testing "system-time axis is present for SCD2 audit symmetry"
        (is (= {:from-col :_system_from :to-col :_system_to :unit :micros}
               (get-in (:metadata ds) [:bitemporal :system])))))))

;; ============================================================================
;; SCD2 layout — close-on-upsert

(deftest scd2-upsert-closes-old-row-and-opens-new
  (let [conn (fresh-conn)]
    (register-vt-index! conn)
    (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 100000}]
                      :tx-meta {:db.valid/from #inst "2024-01-01"
                                :db.valid/to   #inst "2024-07-01"}})
    (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 110000}]
                      :tx-meta {:db.valid/from #inst "2024-07-01"}})
    (let [rows (vt-rows conn :idx/employees)]
      (testing "two rows: the closed tx1 row + the open tx2 row"
        (is (= 2 (count rows))))
      (testing "tx1's row is closed at tx2's :db.valid/from"
        (let [tx1 (first (filter #(= 100000 (:salary %)) rows))]
          (is (= 1704067200000000 (:_valid_from tx1))) ;; 2024-01-01
          (is (= 1719792000000000 (:_valid_to   tx1))) ;; 2024-07-01
          (is (= "Bob" (:name tx1)))))
      (testing "tx2's row carries the new salary + open vt-to (MAX_VALUE)"
        (let [tx2 (first (filter #(= 110000 (:salary %)) rows))]
          (is (= 1719792000000000 (:_valid_from tx2))) ;; 2024-07-01
          (is (= Long/MAX_VALUE    (:_valid_to   tx2)))
          (is (= "Bob" (:name tx2))))))))

(deftest repeated-updates-leave-one-current-row
  (let [conn (fresh-conn)]
    (register-vt-index! conn)
    (dotimes [i 5]
      (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary i}]
                        :tx-meta {:db.valid/from (java.util.Date. (+ 1700000000000 (* i 86400000)))}}))
    (let [rows (st/q {:from (index-dataset conn :idx/employees)
                      :select [:salary :_valid_from :_valid_to]
                      :where [[:= :_system_to Long/MAX_VALUE]]})]
      (is (= [0 1 2 3 4] (sort (map :salary rows))) "one row per window")
      (is (= [4] (map :salary (filter #(= Long/MAX_VALUE (:_valid_to %)) rows)))))))

;; ============================================================================
;; IValidTimeAware — search-at-vt

(deftest search-at-vt-returns-correct-as-of-eid
  (let [conn (fresh-conn)]
    (register-vt-index! conn)
    (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 100000}]
                      :tx-meta {:db.valid/from #inst "2024-01-01"
                                :db.valid/to   #inst "2024-07-01"}})
    (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 110000}]
                      :tx-meta {:db.valid/from #inst "2024-07-01"}})
    (let [idx (-> (d/db conn) :secondary-indices :idx/employees)]
      (testing "vt-aware?: the StratumIndex implements IValidTimeAware"
        (is (sec/vt-aware? idx)))
      (testing "valid-at #inst 2024-04-15 → only tx1's row matches"
        (let [bs (sec/-search-at-vt idx
                                    {:where [[:= :salary 100000]]}
                                    nil
                                    (at-request #inst "2024-04-15"))]
          (is (not (.isEmpty bs)))))
      (testing "valid-at #inst 2024-09-15 → only tx2's row matches"
        (let [bs (sec/-search-at-vt idx
                                    {:where [[:= :salary 110000]]}
                                    nil
                                    (at-request #inst "2024-09-15"))]
          (is (not (.isEmpty bs))))))))

(deftest point-valid-time-order-and-candidate-page-filter-before-limit
  (let [conn (fresh-conn)]
    (register-vt-index! conn)
    (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 100000}]
                      :tx-meta {:db.valid/from #inst "2024-01-01"
                                :db.valid/to #inst "2024-07-01"}})
    (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 110000}]
                      :tx-meta {:db.valid/from #inst "2024-07-01"}})
    (let [db (d/valid-at (d/db conn) #inst "2024-04-15")
          idx (-> (d/db conn) :secondary-indices :idx/employees)
          query-spec {:attribute :emp/salary
                      :direction :asc
                      :where []}
          ordered (sec/slice-ordered-with-vt
                   db idx query-spec nil :emp/salary :asc 1)
          page (sec/candidate-page
                db :idx/employees idx query-spec nil {:limit 1})]
      (is (= [100000] (mapv :value ordered)))
      (is (= [100000] (mapv :value (:candidates page))))
      (is (:exhausted? page)))))

(deftest secondary-value-keeps-a-finite-current-valid-window
  (let [conn (fresh-conn)]
    (register-vt-index! conn)
    (let [eid (get-in
               (d/transact conn
                           {:tx-data [{:db/id -1
                                       :emp/name "Bob"
                                       :emp/salary 100000}]
                            :tx-meta {:db.valid/from #inst "2024-01-01"
                                      :db.valid/to #inst "2024-07-01"}})
               [:tempids -1])
          idx (-> (d/db conn) :secondary-indices :idx/employees)]
      (is (= 100000 (sec/-sec-value idx :emp/salary eid))))))

(deftest populated-valid-time-build-refuses-invented-history
  (let [conn (fresh-conn)]
    (d/transact conn [{:db/ident :emp/salary
                       :db/valueType :db.type/long
                       :db/cardinality :db.cardinality/one}])
    (d/transact conn [{:emp/salary 100000}])
    (let [failure (error-data
                   #(sec/create-index :stratum
                                      {:attrs #{:emp/salary}
                                       :valid-time true}
                                      (d/db conn)))]
      (is (= :secondary/stratum-valid-time-backfill-required
             (:type failure)))
      (is (= 1 (:row-count failure))))))

(deftest schema-registration-refuses-current-value-vt-backfill
  (let [conn (fresh-conn)]
    (d/transact conn [{:db/ident :emp/salary
                       :db/valueType :db.type/long
                       :db/cardinality :db.cardinality/one}])
    (d/transact conn [{:emp/salary 100000}])
    (let [failure (error-data
                   #(d/transact
                     conn
                     [{:db/ident :idx/employees
                       :db.secondary/type :stratum
                       :db.secondary/attrs [:emp/salary]
                       :db.secondary/config {:valid-time true}}]))]
      (is (= :secondary/transaction-history-backfill-required
             (:type failure)))
      (is (nil? (get-in (d/schema (d/db conn))
                        [:idx/employees :db.secondary/status])))
      (is (nil? (get-in (d/db conn)
                        [:secondary-indices :idx/employees]))
          "the failed transaction publishes neither :building nor an index"))))

(deftest secondary-system-axis-uses-the-primary-transaction-instants
  (let [conn (fresh-conn)
        first-instant #inst "2030-01-01T00:00:00.100Z"
        second-instant #inst "2030-01-01T00:00:00.101Z"]
    (register-vt-index! conn)
    (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 100000}]
                      :tx-meta {:db/txInstant first-instant
                                :db.valid/from #inst "2024-01-01"}})
    (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 110000}]
                      :tx-meta {:db/txInstant second-instant
                                :db.valid/from #inst "2024-07-01"}})
    (let [rows (vt-rows conn :idx/employees)
          old-row (first (filter #(= 100000 (:salary %)) rows))
          new-row (first (filter #(= 110000 (:salary %)) rows))]
      (is (= 1893456000100000 (:_system_from old-row)))
      (is (= 1893456000101000 (:_system_to old-row)))
      (is (= 1893456000101000 (:_system_from new-row)))
      (is (= Long/MAX_VALUE (:_system_to new-row))))))

;; ============================================================================
;; vt-mode off — adapter still works (regression / parity check)

(deftest non-vt-config-skips-vt-columns
  (let [conn (fresh-conn)
        _ (d/transact conn [{:db/ident :emp/salary
                             :db/valueType :db.type/long
                             :db/cardinality :db.cardinality/one}
                            {:db/ident :idx/employees-plain
                             :db.secondary/type :stratum
                             :db.secondary/attrs [:emp/salary]
                             :db.secondary/config {}
                             :db.secondary/status :ready}])
        ds (index-dataset conn :idx/employees-plain)]
    (testing "an ordinary Stratum generation declines native valid-time search"
      (is (not (sec/vt-aware?
                (-> (d/db conn) :secondary-indices :idx/employees-plain)))))
    (testing "no :bitemporal in metadata → no vt-config exposed"
      (is (nil? (:bitemporal (:metadata ds)))))
    (testing "no _valid_from / _valid_to columns"
      (is (not (contains? (set (keys (st/columns ds))) :_valid_from)))
      (is (not (contains? (set (keys (st/columns ds))) :_valid_to))))))

;; ============================================================================
;; Versioning — release/reconnect + branch round-trip preserve SCD2 layout
;;
;; The adapter implements the immutable durable-generation lifecycle
;; (`-sec-prepare` seals, `-sec-restore` opens the exact generation).
;; Stratum commit 1 (feature/valid-time) made `:metadata {:valid-time
;; ...}` round-trip through seal/open; these tests confirm the
;; integration end-to-end through the datahike write/read path.

(defn- file-cfg []
  {:store {:backend :file
           :id (java.util.UUID/randomUUID)
           :path (fs/temp-store-path! "datahike-stratum-vt-test-")}
   :keep-history? true
   :schema-flexibility :write})

(deftest vt-mode-survives-release-and-reconnect
  (let [cfg (file-cfg)
        _ (d/create-database cfg)
        conn (d/connect cfg)]
    (try
      (register-vt-index! conn)
      (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 100000}]
                        :tx-meta {:db.valid/from #inst "2024-01-01"
                                  :db.valid/to   #inst "2024-07-01"}})
      (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 110000}]
                        :tx-meta {:db.valid/from #inst "2024-07-01"}})
      (let [pre-rows (vt-rows conn :idx/employees)]
        (testing "two rows present before release"
          (is (= 2 (count pre-rows))))
        (d/release conn)
        (let [conn2 (d/connect cfg)]
          (try
            (let [ds (index-dataset conn2 :idx/employees)
                  post-rows (vt-rows conn2 :idx/employees)]
              (testing "vt metadata round-trips through konserve"
                (is (= {:from-col :_valid_from :to-col :_valid_to :unit :micros}
                       (get-in (:metadata ds) [:bitemporal :valid]))))
              (testing "vt columns are tagged :micros on restore"
                (is (= :micros (:temporal-unit (get (st/columns ds) :_valid_from))))
                (is (= :micros (:temporal-unit (get (st/columns ds) :_valid_to)))))
              (testing "SCD2 row set is identical after reconnect"
                (is (= (set pre-rows) (set post-rows)))))
            (finally
              (d/release conn2)))))
      (finally
        (d/delete-database cfg)))))

;; ============================================================================
;; d/valid-at marker + search-with-vt routing

(deftest valid-at-marker-routes-to-search-at-vt
  (let [conn (fresh-conn)]
    (register-vt-index! conn)
    (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 100000}]
                      :tx-meta {:db.valid/from #inst "2024-01-01"
                                :db.valid/to   #inst "2024-07-01"}})
    (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 110000}]
                      :tx-meta {:db.valid/from #inst "2024-07-01"}})
    (let [db (d/db conn)
          idx (-> db :secondary-indices :idx/employees)]
      (testing "valid-at marker lands on the db's metadata"
        (let [marked (d/valid-at db #inst "2024-04-15")]
          (is (= #inst "2024-04-15"
                 (:datahike/valid-at (meta marked))))))
      (testing "valid-at nil clears the marker"
        (let [marked (d/valid-at db #inst "2024-04-15")
              cleared (d/valid-at marked nil)]
          (is (nil? (:datahike/valid-at (meta cleared))))))
      (testing "search-with-vt routes through -search-at-vt when marker is set + index is vt-aware"
        (let [marked (d/valid-at db #inst "2024-04-15")
              bs (sec/search-with-vt marked idx
                                     {:where [[:= :salary 100000]]}
                                     nil)]
          (is (not (.isEmpty bs)))))
      (testing "an unqualified query declines the audit representation"
        (let [plain-error (error-data
                           #(sec/search-with-vt db idx
                                                {:where [[:= :salary 100000]]}
                                                nil))
              bs-marker (sec/search-with-vt
                         (d/valid-at db #inst "2024-09-15")  ;; after the closed window
                         idx
                         {:where [[:= :salary 100000]]}
                         nil)]
          (is (= :secondary/stratum-temporal-view-unsupported
                 (:type plain-error)))
          (is (= :primary-current-row-not-represented
                 (:reason plain-error)))
          (is (.isEmpty bs-marker) "with valid-at after the window, vt-pushdown filters the row out"))))))

(deftest vt-mode-survives-branch
  (let [cfg (file-cfg)
        _ (d/create-database cfg)
        conn (d/connect cfg)]
    (try
      (register-vt-index! conn)
      (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 100000}]
                        :tx-meta {:db.valid/from #inst "2024-01-01"
                                  :db.valid/to   #inst "2024-07-01"}})
      (let [main-rows (vt-rows conn :idx/employees)]
        (testing "main has one row"
          (is (= 1 (count main-rows))))
        (dv/branch! conn :main :feature)
        (let [feat-conn (d/connect (assoc cfg :branch :feature))]
          (try
            (testing "feature branch inherits vt-mode metadata"
              (let [ds (index-dataset feat-conn :idx/employees)]
                (is (= {:from-col :_valid_from :to-col :_valid_to :unit :micros}
                       (get-in (:metadata ds) [:bitemporal :valid])))))
            (testing "feature branch sees the same SCD2 rows"
              (is (= (set main-rows)
                     (set (vt-rows feat-conn :idx/employees)))))
            (testing "writing to feature branch keeps main unchanged"
              (d/transact feat-conn
                          {:tx-data [{:emp/name "Bob" :emp/salary 200000}]
                           :tx-meta {:db.valid/from #inst "2024-07-01"}})
              (is (= 2 (count (vt-rows feat-conn :idx/employees))))
              (is (= 1 (count (vt-rows conn :idx/employees)))
                  "main branch should still show only the original row"))
            (finally
              (d/release feat-conn)))))
      (finally
        (d/release conn)
        (d/delete-database cfg)))))

;; ============================================================================
;; System-time symmetry on SCD2 surgery (DH-5 / Phase E)
;;
;; When the vt-mode adapter closes an old row's `_valid_to`, it must
;; also close that row's `_system_to` to the current tx's instant, so
;; a `FOR SYSTEM_TIME AS OF <pre-correction>` query still sees the
;; row as "open at the time the DB knew it." Without this, backdated
;; corrections silently rewrite past system-time views — the very
;; bug stratum's P0-1 fixed at the dataset layer.
;; ============================================================================

(deftest scd2-closes-system-to-on-old-row
  (let [conn (fresh-conn)]
    (register-vt-index! conn)
    (d/transact conn {:tx-meta {:db/txInstant #inst "2024-06-01T00:00:00Z"
                                :db.valid/from #inst "2024-01-01"}
                      :tx-data [{:emp/name "Bob" :emp/salary 100000}]})
    (d/transact conn {:tx-meta {:db/txInstant #inst "2024-08-01T00:00:00Z"
                                :db.valid/from #inst "2024-07-01"}
                      :tx-data [{:emp/name "Bob" :emp/salary 110000}]})
    (let [idx (-> (d/db conn) :secondary-indices :idx/employees)
          ds (index-dataset conn :idx/employees)
          rows (vec (st/q {:from ds
                           :select [:eid :salary :_valid_from :_valid_to
                                    :_system_from :_system_to]}))]
      ;; THREE rows, and each answers a different question. This is a
      ;; CORRECTION — tx2 declares no `:db.valid/to`, so it revises a belief
      ;; that was recorded as open-ended — and a correction must not rewrite
      ;; what the database believed BEFORE it arrived.
      ;;
      ;; The superseded row therefore keeps its original valid window and only
      ;; its `_system_to` closes; the corrected history is a NEW row. Closing
      ;; both windows on the original, as this used to, leaves no row saying
      ;; "on 2024-07-01 we believed 100000 was valid indefinitely" — so
      ;; `FOR SYSTEM_TIME AS OF 2024-07-01` would answer with knowledge that
      ;; did not exist until 2024-08-01, which is the one thing a system axis
      ;; exists to prevent.
      (let [tx2-instant (* 1000 (.getTime #inst "2024-08-01T00:00:00Z"))
            sys-open?   #(= Long/MAX_VALUE (:_system_to %))
            preserved   (first (remove sys-open? rows))
            current     (first (filter #(and (sys-open? %)
                                             (= Long/MAX_VALUE (:_valid_to %)))
                                       rows))
            corrected   (first (filter #(and (sys-open? %)
                                             (not= Long/MAX_VALUE (:_valid_to %)))
                                       rows))]
        (testing "three rows after the SCD2 correction"
          (is (= 3 (count rows))))
        (testing "the pre-correction belief is PRESERVED — system-closed at the
                  correcting instant, valid window untouched"
          (is (some? preserved))
          (is (= tx2-instant (:_system_to preserved))
              "superseded row's _system_to should equal the correcting tx's txInstant")
          (is (= Long/MAX_VALUE (:_valid_to preserved))
              "and its valid window is NOT rewritten — that is what makes
               FOR SYSTEM_TIME AS OF <before the correction> answerable")
          (is (= 100000 (:salary preserved))))
        (testing "corrected history: the old salary, now bounded, believed since tx2"
          (is (some? corrected))
          (is (= 100000 (:salary corrected)))
          (is (= tx2-instant (:_system_from corrected))))
        (testing "current: the new salary, open on both axes"
          (is (some? current))
          (is (= 110000 (:salary current)))
          (is (= tx2-instant (:_system_from current)))
          (is (= Long/MAX_VALUE (:_system_to current)))))
      (testing "native valid-at selects the current system belief before matching"
        (is (.isEmpty
             (sec/search-with-vt
              (d/valid-at (d/db conn) #inst "2024-09-01")
              idx {:where [[:= :salary 100000]]} nil))
            "the preserved pre-correction row is system-closed")
        (is (not (.isEmpty
                  (sec/search-with-vt
                   (d/valid-at (d/db conn) #inst "2024-09-01")
                   idx {:where [[:= :salary 110000]]} nil))))))))

;; ============================================================================
;; A restated value in the history indexes
;;
;; A valid-time attribute writes an unchanged value again under the later
;; transaction. That is an assertion of its own, so history holds it too. The
;; deprecated hitchhiker tree does not record it, hence the explicit index.

(defn- pss-conn
  ([] (pss-conn {}))
  ([config] (fresh-conn (assoc config :index :datahike.index/persistent-set))))

(defn- salary-history [db bob]
  (mapv (juxt :v :tx :added) (d/datoms (d/history db) :eavt bob :emp/salary)))

(defn- every-assertion-once
  "What `:hash` counts: each assertion the current and history indexes hold."
  [db]
  (->> (concat (d/datoms db :eavt)
               (filter :added (d/datoms (d/history db) :eavt)))
       (into #{} (map (juxt :e :a :v :tx)))
       (transduce (map (fn [[e a v]] (hash (dd/datom e a v)))) + 0)))

(defn- salary-at! [conn bob salary from]
  (-> (d/transact conn {:tx-data [{:db/id bob :emp/salary salary}]
                        :tx-meta {:db.valid/from from}})
      :db-after :max-tx))

(defn- with-bob
  "`f` gets the connection, Bob's id and the transaction that gave him 50000."
  [f]
  (let [conn (pss-conn)]
    (try
      (register-vt-index! conn)
      (let [t (-> (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 50000}]
                                    :tx-meta {:db.valid/from #inst "2024-01-01"}})
                  :db-after :max-tx)]
        (f conn (:db/id (d/entity (d/db conn) [:emp/name "Bob"])) t))
      (finally (d/release conn)))))

(deftest a-restated-value-is-in-history
  (with-bob
    (fn [conn bob t1]
      (let [t2 (salary-at! conn bob 50000 #inst "2024-07-01")
            db (d/db conn)]
        (is (= [[50000 t1 true] [50000 t2 true]] (salary-history db bob))
            "both assertions, and no retraction: the value never changed")
        (is (= (:hash db) (every-assertion-once db)))
        (testing "each time finds the assertion that was current then"
          (is (= [[50000 t1]] (mapv (juxt :v :tx) (d/datoms (d/as-of db t1) :eavt bob :emp/salary))))
          (is (= [[50000 t2]] (mapv (juxt :v :tx) (d/datoms (d/as-of db t2) :eavt bob :emp/salary)))))
        (let [t3 (salary-at! conn bob 60000 #inst "2024-10-01")
              db (d/db conn)]
          (is (= [[50000 t1 true] [50000 t2 true] [50000 t3 false] [60000 t3 true]]
                 (sort-by (juxt second first) (salary-history db bob)))
              "a later change retracts it once")
          (is (= [60000] (mapv :v (d/datoms (d/as-of db t3) :eavt bob :emp/salary))))
          (is (= (:hash db) (every-assertion-once db))))))))

;; What several writes of one transaction leave of a value held before it. The
;; value is one assertion however often it is written, and it is retracted only
;; if the transaction ends without it.
(deftest a-value-written-repeatedly-in-one-transaction
  (doseq [[label writes current history]
          [["twice" [[:db/add 50000] [:db/add 50000]]
            50000 #{[50000 :before true] [50000 :tx true]}]
           ["retracted, then asserted" [[:db/retract 50000] [:db/add 50000]]
            50000 #{[50000 :before true] [50000 :tx true]}]
           ["asserted, retracted, asserted" [[:db/add 50000] [:db/retract 50000] [:db/add 50000]]
            50000 #{[50000 :before true] [50000 :tx true]}]
           ["changed and changed back" [[:db/add 50000] [:db/add 60000] [:db/add 50000]]
            50000 #{[50000 :before true] [50000 :tx true]}]
           ["changed twice" [[:db/add 60000] [:db/add 65000]]
            65000 #{[50000 :before true] [50000 :tx false] [65000 :tx true]}]
           ["asserted, then changed" [[:db/add 50000] [:db/add 60000]]
            60000 #{[50000 :before true] [50000 :tx false] [60000 :tx true]}]
           ["asserted, then retracted" [[:db/add 50000] [:db/retract 50000]]
            nil #{[50000 :before true] [50000 :tx false]}]]]
    (testing label
      (with-bob
        (fn [conn bob t1]
          (let [{db :db-after :keys [tx-data]}
                (d/transact conn {:tx-data (mapv (fn [[op v]] [op bob :emp/salary v]) writes)
                                  :tx-meta {:db.valid/from #inst "2024-07-01"}})
                t2 (:max-tx db)
                value (fn [db] (:v (first (d/datoms db :eavt bob :emp/salary))))]
            (is (= current (value db)))
            (is (= history (set (map (fn [[v tx added]] [v ({t1 :before t2 :tx} tx) added])
                                     (salary-history db bob)))))
            (is (= (frequencies (filter #(= t2 (second %)) (salary-history db bob)))
                   (frequencies (map (juxt :v :tx :added) (filter #(= :emp/salary (:a %)) tx-data))))
                ":tx-data reports what history holds")
            (is (= (:hash db) (every-assertion-once db)))
            (testing "stays so after later writes, also through a dump"
              (let [t3 (salary-at! conn bob 50000 #inst "2024-08-01")
                    _ (salary-at! conn bob 70000 #inst "2024-09-01")
                    db (d/db conn)
                    dump (str (fs/temp-store-path! "datahike-restated-value-"))
                    target (pss-conn)]
                (is (= (:hash db) (every-assertion-once db)))
                (is (= [50000 current 50000 70000] (mapv #(value (d/as-of db %)) [t1 t2 t3 (inc t3)])))
                (try
                  (m/export-db db dump {:history? true})
                  (m/import-db target dump)
                  (let [db (d/db target)
                        bob (:db/id (d/entity db [:emp/name "Bob"]))
                        txs (sort (map second (filter last (salary-history db bob))))]
                    (is (= (if current [50000 current 50000 70000] [50000 50000 70000])
                           (mapv #(value (d/as-of db %)) txs))
                        "at each transaction that wrote a salary"))
                  (finally (d/release target)))))))))))

(deftest valid-at-finds-every-window-of-a-restated-value
  (with-bob
    (fn [conn bob _]
      (d/transact conn {:tx-data [{:db/id bob :emp/salary 50000}]
                        :tx-meta {:db.valid/from #inst "2024-07-01"
                                  :db.valid/to #inst "2024-10-01"}})
      (let [db (d/db conn)
            from-at (fn [db t]
                      (d/q '[:find [?from ...]
                             :in $ $all ?e
                             :where [$ ?e :emp/salary 50000 ?tx true]
                             [$all ?tx :db.valid/from ?from]]
                           (d/valid-at db t) db bob))]
        (is (= [#inst "2024-01-01"] (from-at (d/history db) #inst "2024-03-01")))
        (is (= [#inst "2024-07-01"] (from-at (d/history db) #inst "2024-08-01")))
        (is (= [#inst "2024-01-01"] (from-at (d/history db) #inst "2024-11-01"))
            "after the second window closed, the first still covers")
        (is (= [#inst "2024-01-01"]
               (from-at (d/history (d/as-of db (:max-tx db))) #inst "2024-03-01")))))))

(deftest a-restated-value-with-attribute-refs
  (let [conn (pss-conn {:attribute-refs? true})]
    (try
      (register-vt-index! conn)
      (let [write #(d/transact conn {:tx-data [%] :tx-meta {:db.valid/from %2}})
            _ (write {:emp/name "Bob" :emp/salary 50000} #inst "2024-01-01")
            bob (:db/id (d/entity (d/db conn) [:emp/name "Bob"]))
            base (- (:hash @conn) (every-assertion-once @conn))
            _ (write {:db/id bob :emp/salary 50000} #inst "2024-07-01")
            db (d/db conn)]
        (is (= [50000 50000]
               (d/q '[:find [?s ...] :with ?tx :in $ ?e :where [?e :emp/salary ?s ?tx true]]
                    (d/history db) bob)))
        (is (= base (- (:hash db) (every-assertion-once db)))))
      (finally (d/release conn)))))

(deftest a-pair-stored-by-an-older-version-is-no-gap
  (testing "older versions stored both the retraction and the assertion of a
            value replaced by itself. A later restatement does not show that
            the value was gone in between"
    (with-bob
      (fn [conn bob t1]
        (d/transact conn [{:emp/name "Eve" :emp/salary 1}])
        ;; dated to another transaction, so stored as given
        (d/transact conn [(dd/datom bob :emp/salary 50000 (inc t1) false)
                          (dd/datom bob :emp/salary 50000 (inc t1) true)])
        (let [t (salary-at! conn bob 50000 #inst "2099-01-01")
              exported (->> (manifest/export-datoms (d/db conn) true)
                            (filter #(and (= bob (:e %)) (= :emp/salary (:a %))))
                            (mapv (juxt :tx :added)))]
          (is (= [[t1 true] [t true]] exported))))))
  (testing "unless that transaction ended with another value"
    (with-bob
      (fn [conn bob t1]
        (d/transact conn [{:emp/name "Eve" :emp/salary 1}])
        (d/transact conn [(dd/datom bob :emp/salary 50000 (inc t1) false)
                          (dd/datom bob :emp/salary 50000 (inc t1) true)
                          (dd/datom bob :emp/salary 60000 (inc t1) true)])
        (let [t (salary-at! conn bob 50000 #inst "2099-01-01")
              exported (->> (manifest/export-datoms (d/db conn) true)
                            (filter #(and (= bob (:e %)) (= :emp/salary (:a %))))
                            (map (juxt :v :tx :added)))]
          (is (= #{[50000 t1 true] [50000 (inc t1) false] [60000 (inc t1) true]
                   [60000 t false] [50000 t true]}
                 (set exported))))))))

(deftest a-cardinality-many-value-replaced-by-itself
  (let [conn (pss-conn)
        target (pss-conn)
        dump (str (fs/temp-store-path! "datahike-restated-value-"))]
    (try
      (d/transact conn [{:db/ident :name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                        {:db/ident :tag :db/valueType :db.type/long
                         :db/cardinality :db.cardinality/many}
                        {:db/ident :idx/tags :db.secondary/type :stratum
                         :db.secondary/attrs [:tag]
                         :db.secondary/config {:valid-time true}
                         :db.secondary/status :ready}])
      (d/transact conn {:tx-data [{:name "a" :tag 5}]
                        :tx-meta {:db.valid/from #inst "2024-01-01"}})
      (d/transact conn {:tx-data [[:db/retract [:name "a"] :tag 5] [:db/add [:name "a"] :tag 5]]
                        :tx-meta {:db.valid/from #inst "2024-07-01"}})
      (is (= (:hash @conn) (every-assertion-once @conn)))
      (m/export-db @conn dump {:history? true})
      (is (m/import-db target dump) "the dump holds what its import stores")
      (is (= [5] (d/q '[:find [?t ...] :where [?e :name "a"] [?e :tag ?t]] @target)))
      (finally (d/release conn) (d/release target)))))

(deftest a-recorded-retraction-stays
  (testing "datoms that carry another transaction's id are stored as given"
    (with-bob
      (fn [conn bob t1]
        (d/transact conn [{:emp/name "Eve" :emp/salary 1}])
        (let [tx (inc t1)
              db (:db-after (d/transact conn [(dd/datom bob :emp/salary 50000 tx false)
                                              (dd/datom bob :emp/salary 50000 tx true)]))]
          (is (contains? (set (salary-history db bob)) [50000 tx false])))))))

(deftest a-history-cutoff-keeps-the-restated-value
  (testing "the cutoff removes the first assertion; the second is the current
            value and has to stay in history, or an export with history
            leaves the value out"
    (with-bob
      (fn [conn bob _]
        (Thread/sleep 20)
        (let [cutoff (java.util.Date.)
              _ (Thread/sleep 20)
              t2 (salary-at! conn bob 50000 #inst "2024-07-01")
              _ (d/transact conn [[:db.history.purge/before cutoff]])
              db (d/db conn)
              dump (str (fs/temp-store-path! "datahike-restated-value-"))
              target (pss-conn)]
          (is (= [50000] (mapv :v (d/datoms db :eavt bob :emp/salary))))
          (is (= [[50000 t2 true]] (salary-history db bob)))
          (is (= (:hash db) (every-assertion-once db)))
          (try
            (m/export-db db dump {:history? true})
            (m/import-db target dump)
            (is (= #{["Bob" 50000]}
                   (d/q '[:find ?n ?s :where [?e :emp/name ?n] [?e :emp/salary ?s]]
                        (d/db target))))
            (finally (d/release target))))))))

;; ============================================================================
;; Purge
;;
;; The index keeps rows of past windows, so a purge has to erase the value from
;; all of them, and not end it at some date as a retraction does.

(defn- cells
  "Every distinct value a column of the index holds, in current and past rows."
  [conn col]
  (into #{} (keep col) (st/q {:from (index-dataset conn :idx/employees) :select [:eid col]})))

(defn- dictionary [conn col]
  (set (:dict (get (sd/columns (index-dataset conn :idx/employees)) col))))

(defn- salaries [db]
  (set (d/q '[:find [?s ...] :where [?e :emp/salary ?s]] db)))

(defn- with-three-salaries
  "Bob earned 1, 1 again and 2, each from its own date; Eve earned 1."
  [f]
  (let [conn (pss-conn)
        write #(d/transact conn {:tx-data [%] :tx-meta {:db.valid/from %2}})]
    (try
      (register-vt-index! conn)
      (write {:emp/name "Eve" :emp/salary 1} #inst "2024-01-01")
      (write {:emp/name "Bob" :emp/salary 1} #inst "2024-01-01")
      (write {:emp/name "Bob" :emp/salary 1} #inst "2024-03-01")
      (write {:emp/name "Bob" :emp/salary 2} #inst "2024-05-01")
      (f conn (:db/id (d/entity @conn [:emp/name "Bob"])))
      (finally (d/release conn)))))

(defn- of-entity [conn eid col]
  (into #{} (comp (filter #(= eid (:eid %))) (keep col))
        (st/q {:from (index-dataset conn :idx/employees) :select [:eid col]})))

(deftest purge-erases-a-value-from-every-window
  (testing "a past value"
    (with-three-salaries
      (fn [conn bob]
        (d/transact conn [[:db/purge bob :emp/salary 1]])
        (is (= #{2} (of-entity conn bob :salary)))
        (is (= #{"Bob"} (of-entity conn bob :name)))
        (is (= #{1 2} (salaries @conn)) "Eve's equal salary stays")
        (is (= #{1 2} (cells conn :salary))))))
  (testing "the current value"
    (with-three-salaries
      (fn [conn bob]
        (d/transact conn [[:db/purge bob :emp/salary 2]])
        (is (= #{1} (of-entity conn bob :salary)))
        (is (= #{1} (salaries @conn))))))
  (testing "every value of an attribute"
    (with-three-salaries
      (fn [conn bob]
        (d/transact conn [[:db.purge/attribute bob :emp/salary]])
        (is (= #{} (of-entity conn bob :salary)))
        (is (= #{"Bob"} (of-entity conn bob :name)))
        (testing "and the next write starts from there"
          (d/transact conn {:tx-data [{:db/id bob :emp/salary 3}]
                            :tx-meta {:db.valid/from #inst "2024-07-01"}})
          (is (= #{3} (of-entity conn bob :salary)))
          (is (= #{1 3} (salaries @conn)))))))
  (testing "an entity"
    (with-three-salaries
      (fn [conn bob]
        (is (= #{"Bob" "Eve"} (dictionary conn :name)))
        (d/transact conn [[:db.purge/entity bob]])
        (is (empty? (filter #(= bob (:eid %)) (vt-rows conn :idx/employees)))
            "no row is left")
        (is (= #{"Eve"} (cells conn :name)))
        (is (= #{"Eve"} (dictionary conn :name)) "nor its name in the column's dictionary")
        (testing "and the name can be used again"
          (d/transact conn {:tx-data [{:emp/name "Bob" :emp/salary 4}]
                            :tx-meta {:db.valid/from #inst "2024-07-01"}})
          (is (= #{"Bob" "Eve"} (cells conn :name)))
          (is (= #{1 4} (salaries @conn))))))))

(deftest purge-and-write-in-one-transaction
  (with-three-salaries
    (fn [conn bob]
      (d/transact conn {:tx-data [[:db.purge/attribute bob :emp/salary]
                                  [:db/add bob :emp/salary 5]]
                        :tx-meta {:db.valid/from #inst "2024-07-01"}})
      (is (= #{1 5} (salaries @conn)))
      (is (= #{5} (of-entity conn bob :salary)))))
  (with-three-salaries
    (fn [conn bob]
      (d/transact conn {:tx-data [[:db/add bob :emp/salary 5]
                                  [:db/purge bob :emp/salary 5]]
                        :tx-meta {:db.valid/from #inst "2024-07-01"}})
      (is (not (contains? (of-entity conn bob :salary) 5))))))

(deftest a-history-cutoff-erases-what-history-no-longer-holds
  (let [conn (pss-conn)
        pause #(Thread/sleep 20)
        write #(d/transact conn {:tx-data [%] :tx-meta {:db.valid/from %2}})]
    (try
      (register-vt-index! conn)
      (write {:emp/name "Bob" :emp/salary 1} #inst "2024-01-01")
      (pause)
      (write {:emp/name "Bob" :emp/salary 2} #inst "2024-03-01")
      (pause)
      (let [cutoff (java.util.Date.)
            bob (:db/id (d/entity @conn [:emp/name "Bob"]))]
        (pause)
        (write {:emp/name "Bob" :emp/salary 3} #inst "2024-05-01")
        (write {:emp/name "Bob" :emp/salary 4} #inst "2024-07-01")
        (d/transact conn [[:db.history.purge/before cutoff]])
        (is (= #{3 4}
               (set (d/q '[:find [?s ...] :in $ ?e :where [?e :emp/salary ?s _ true]] (d/history @conn) bob))
               (of-entity conn bob :salary)))
        (is (= #{"Bob"} (of-entity conn bob :name))))
      (finally (d/release conn)))))

(deftest a-purge-reaches-an-index-without-valid-time
  (let [conn (pss-conn)]
    (try
      (d/transact conn [{:db/ident :name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                        {:db/ident :age :db/valueType :db.type/double :db/cardinality :db.cardinality/one}
                        {:db/ident :idx/employees :db.secondary/type :stratum
                         :db.secondary/attrs [:name :age] :db.secondary/config {}
                         :db.secondary/status :ready}])
      (d/transact conn [{:name "Bob" :age 1.5} {:name "Eve" :age 2.5}])
      (d/transact conn [{:name "Bob" :age 3.5}])
      (d/transact conn [[:db/purge [:name "Eve"] :age 2.5]])
      (is (= #{3.5} (cells conn :age)))
      (d/transact conn [[:db.purge/entity [:name "Bob"]]])
      (is (= #{} (cells conn :age)))
      (is (= #{"Eve"} (cells conn :name) (dictionary conn :name)))
      (finally (d/release conn)))))

(deftest purging-a-string-that-other-rows-share
  (let [conn (pss-conn)
        id #(:db/id (d/entity @conn [:emp/name %]))
        write (fn [& maps] (d/transact conn {:tx-data (vec maps) :tx-meta {:db.valid/from #inst "2024-01-01"}}))]
    (try
      (d/transact conn [{:db/ident :emp/name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                        {:db/ident :emp/city :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                        {:db/ident :idx/employees :db.secondary/type :stratum
                         :db.secondary/attrs [:emp/name :emp/city]
                         :db.secondary/config {:valid-time true}
                         :db.secondary/status :ready}])
      (write {:emp/name "Bob" :emp/city "Oslo"} {:emp/name "Eve" :emp/city "Oslo"} {:emp/name "Kim" :emp/city "Rome"})
      (testing "clears the entity's cells and keeps the string for the others"
        (d/transact conn [[:db/purge (id "Bob") :emp/city "Oslo"]])
        (is (= #{} (of-entity conn (id "Bob") :city)))
        (is (= #{"Oslo"} (of-entity conn (id "Eve") :city)))
        (is (= #{"Oslo" "Rome"} (dictionary conn :city))))
      (testing "the last one takes the string out of the dictionary"
        (d/transact conn [[:db/purge (id "Eve") :emp/city "Oslo"]])
        (is (= #{"Rome"} (cells conn :city) (dictionary conn :city)))
        (is (= #{"Bob" "Eve" "Kim"} (cells conn :name))))
      (finally (d/release conn)))))
