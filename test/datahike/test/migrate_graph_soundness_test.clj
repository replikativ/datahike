(ns datahike.test.migrate-graph-soundness-test
  "Paths to a restore that succeeds but is WRONG, each built as a small graph
   and checked commit by commit, not only at line ends. One test per path the
   review of the commit-graph export named; the docstring of each says what
   the restore got wrong before its fix."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.blob]
            [datahike.gc-guard :as guard]
            [datahike.gc-roots]
            [datahike.migrate :as m]
            [datahike.migrate.fs]
            [datahike.store :as dh-store]
            [datahike.tools :as dt]
            [datahike.test.migrate-graph-test :as g]
            [datahike.versioning :as dv]
            [datahike.writer :as dwriter]
            [konserve.core :as k]
            [konserve.memory]
            [superv.async :refer [<?? S]]))

(def ^:private base-ms (.getTime #inst "2020-01-01T00:00:00.000-00:00"))
(defn- t [n] (java.util.Date. (long (+ base-ms (* n 60000)))))
(defn- tx! [conn n data] (d/transact conn {:tx-data data :tx-meta {:db/txInstant (t n)}}))
(defn- cid [conn] (dv/commit-id @conn))

(defn- mem-cfg [] {:store {:backend :memory :id (random-uuid)} :keep-history? true
                   :schema-flexibility :write})

(defn- temp-dir []
  (str (java.nio.file.Files/createTempDirectory "dh-graph-s-" (make-array java.nio.file.attribute.FileAttribute 0))
       "/dump"))

(defn- schema! [conn]
  (tx! conn 1 [{:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db/unique :db.unique/identity}
               {:db/ident :v :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
               {:db/ident :x :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
               {:db/ident :nh :db/valueType :db.type/long :db/cardinality :db.cardinality/one
                :db/noHistory true}]))

(defn round-trip
  "Build a source with `build!` (given conn and cfg; returns a map of named
   commit ids), export it, import it. `{:ids :man :rep :src :dst :cleanup}`, or
   `:error` when the import threw."
  ([build!] (round-trip build! {}))
  ([build! export-opts] (round-trip build! export-opts {}))
  ([build! export-opts {:keys [config import-opts]}]
   (let [cfg (merge (mem-cfg) config)
         _ (d/create-database cfg)
         conn (d/connect cfg)
         ids (build! conn cfg)
         dir (temp-dir)
         man (m/export-graph conn dir export-opts)
         cfg2 (merge (mem-cfg) config)
         _ (d/create-database cfg2)
         conn2 (d/connect cfg2)
         rep (try (m/import-db conn2 dir (or import-opts {})) (catch Exception e e))]
     {:ids ids :man man :dir dir
      :rep (when-not (instance? Exception rep) rep)
      :error (when (instance? Exception rep) rep)
      :src (:store @conn) :dst (:store @conn2) :conn conn :conn2 conn2
      :cleanup (fn [] (d/release conn2) (d/delete-database cfg2)
                 (d/release conn) (d/delete-database cfg))})))

(defn commit-diffs
  "Every exported commit whose restored snapshot differs from the source's,
   with the differing keys. Not only line ends: intermediate commits too."
  [{:keys [man rep src dst]}]
  (into {}
        (for [{:keys [id]} (:commits man)
              :let [s (g/snapshot (dv/commit-as-db src id))
                    new (get-in rep [:commit-map id])
                    r (when new (g/snapshot (dv/commit-as-db dst new)))]
              :when (not= s r)]
          [id (if r (vec (for [k (keys s) :when (not= (get s k) (get r k))] k)) :not-restored)])))

(defn- current-values [db e a]
  (mapv :v (d/datoms db :eavt e a)))

;; ---------------------------------------------------------------------------
;; 1. a cardinality-one noHistory value overwritten inside a line

(deftest card-one-no-history-overwrite-inside-a-line
  (testing "start holds A, the line writes B, then an unrelated transaction:
            every commit of the line holds exactly one current value"
    (let [{:keys [ids rep error] :as rt}
          (round-trip
           (fn [conn _]
             (schema! conn)
             (tx! conn 2 [{:k "a" :nh 1}])
             ;; a pin makes the commit holding A the start of the next line
             (let [a (cid conn)]
               (dv/branch! conn :db :side)
               (tx! conn 3 [{:k "a" :nh 2}])
               (let [b (cid conn)]
                 (tx! conn 4 [{:k "other" :v 1}])
                 ;; a schema change on the state the line leaves
                 (tx! conn 5 [{:db/id :nh :db/doc "noHistory, card-one"}])
                 {:a a :b b :end (cid conn)}))))]
      (try
        (is (nil? error))
        (let [e (:db/id (d/entity (dv/commit-as-db (:src rt) (:b ids)) [:k "a"]))]
          (is (= [2] (current-values (dv/commit-as-db (:dst rt) (get-in rep [:commit-map (:b ids)])) e :nh))
              "the commit that wrote B holds B alone"))
        (is (= {} (commit-diffs rt)) "every commit, not only the line end")
        (finally ((:cleanup rt)))))))

(deftest card-one-no-history-value-removed-at-its-commit
  (testing "start holds A; the line replaces it by B and later retracts B: the
            commits after A was replaced do not hold A. (B itself is not in any
            history, so the commit that wrote it lacks it, spec 3.3, 'What is
            exact'.)"
    (let [{:keys [ids rep error src dst] :as rt}
          (round-trip
           (fn [conn _]
             (schema! conn)
             (tx! conn 2 [{:k "a" :nh 1}])
             (dv/branch! conn :db :side)
             (tx! conn 3 [{:k "a" :nh 2}])
             (let [b (cid conn)]
               (tx! conn 4 [{:k "other" :v 1}])
               (let [b2 (cid conn)]
                 (tx! conn 5 [[:db/retract [:k "a"] :nh 2]])
                 (let [b3 (cid conn)]
                   (tx! conn 6 [{:k "more" :v 2}])
                   {:b b :b2 b2 :b3 b3})))))
          e (:db/id (d/entity (dv/commit-as-db src (:b ids)) [:k "a"]))
          restored #(dv/commit-as-db dst (get-in rep [:commit-map (get ids %)]))]
      (try
        (is (nil? error))
        (is (= [] (current-values (restored :b) e :nh)) "A is gone where B replaced it")
        (is (= [] (current-values (restored :b2) e :nh)))
        (is (= #{(:b ids) (:b2 ids)} (set (keys (commit-diffs rt))))
            "only the commits that held B differ, and only in B")
        (finally ((:cleanup rt)))))))

;; ---------------------------------------------------------------------------
;; 2. an attribute that becomes noHistory inside a line

(deftest attribute-becomes-no-history-inside-a-line
  (testing "the old value deleted after the policy change is gone in the restore"
    (let [{:keys [error] :as rt}
          (round-trip
           (fn [conn _]
             (schema! conn)
             (tx! conn 2 [{:k "a" :x 1}])
             (dv/branch! conn :db :side)
             (tx! conn 3 [{:db/id :x :db/noHistory true}])
             (tx! conn 4 [[:db/retract [:k "a"] :x 1]])
             (tx! conn 5 [{:k "b"}])
             {}))]
      (try
        (is (nil? error))
        (is (= {} (commit-diffs rt)))
        (finally ((:cleanup rt))))))
  (testing "the policy change and the deletion in one transaction"
    (let [{:keys [error] :as rt}
          (round-trip
           (fn [conn _]
             (schema! conn)
             (tx! conn 2 [{:k "a" :x 1}])
             (dv/branch! conn :db :side)
             (tx! conn 3 [{:db/id :x :db/noHistory true} [:db/retract [:k "a"] :x 1]])
             (tx! conn 4 [{:k "b"}])
             {}))]
      (try
        (is (nil? error))
        (is (= {} (commit-diffs rt)))
        (finally ((:cleanup rt)))))))

;; ---------------------------------------------------------------------------
;; 3. a purge after a merge in the same line

(deftest purge-after-a-merge-with-an-ancestor
  (testing "the merge is rebuilt on its real first parent, not on the ancestor
            that still passes after the purge"
    (let [{:keys [ids man error] :as rt}
          (round-trip
           (fn [conn _]
             (schema! conn)
             (let [m0 (cid conn)]
               (tx! conn 2 [{:k "a" :v 1}])
               (let [d1 (cid conn)]
                 (dv/merge! conn #{m0} [{:k "m"}] {:db/txInstant (t 3)})
                 (let [merge (cid conn)]
                   (tx! conn 4 [[:db/purge [:k "a"] :v 1]])
                   {:m0 m0 :d1 d1 :merge merge})))))]
      (try
        (is (nil? error))
        (is (= (:d1 ids) (first (:parents (some #(when (= (:merge ids) (:id %)) %) (:commits man)))))
            "the merge's first parent")
        (is (= {} (commit-diffs rt)))
        (finally ((:cleanup rt)))))))

(defn- force-to!
  "Point :db at `db`'s content with `parents`."
  [conn db parents]
  (dv/force-branch! db :db parents))

(deftest non-monotone-continuity-along-a-line
  (testing "two successive force-branch! replacements: a purged variant, then
            an unpurged one whose last transaction entity is the same, then the
            purged one again. The line passes the point reads; each commit is
            restored as it was"
    (let [{:keys [error] :as rt}
          (round-trip
           (fn [conn cfg]
             (schema! conn)
             (tx! conn 2 [{:k "a" :v 1}])
             (dv/branch! conn :db :anchor)
             (tx! conn 3 [{:k "b"}])
             (let [c1 (cid conn)
                   _ (dv/branch! conn :db :purged)
                   _ (dv/branch! conn :db :kept)
                   purged (d/connect (assoc cfg :branch :purged))
                   kept (d/connect (assoc cfg :branch :kept))]
               ;; the same transaction id and instant on both
               (tx! purged 4 [[:db/purge [:k "a"] :v 1]])
               (tx! kept 4 [])
               (tx! purged 5 [])
               (tx! kept 5 [])
               (force-to! conn (dv/commit-as-db (:store @conn) (cid purged)) #{c1})
               (let [c2 (cid conn)]
                 (force-to! conn @kept #{c2})
                 (let [c3 (cid conn)]
                   (tx! conn 6 [{:k "c"}])
                   (d/release purged) (d/release kept)
                   (dv/delete-branch! conn :purged)
                   (dv/delete-branch! conn :kept)
                   {:c1 c1 :c2 c2 :c3 c3})))))]
      (try
        (is (nil? error))
        (is (= {} (commit-diffs rt)))
        (finally ((:cleanup rt)))))))

;; ---------------------------------------------------------------------------
;; 3b. what the cheap inner check sees, and the exact mode

(deftest card-many-value-purged-inside-a-line
  (testing "a cardinality-many value added to an existing entity and purged in
            the next commit of the same line: its live assertion is in no
            temporal index, so a count of temporal datoms alone sees nothing;
            the commit that held it is restored with it"
    (let [{:keys [ids rep error dst src] :as rt}
          (round-trip
           (fn [conn _]
             (schema! conn)
             (tx! conn 2 [{:db/ident :tags :db/valueType :db.type/long
                           :db/cardinality :db.cardinality/many}
                          {:k "a" :v 1}])
             (dv/branch! conn :db :side)
             (tx! conn 3 [{:k "a" :tags 5}])
             (let [c1 (cid conn)]
               (tx! conn 4 [[:db/purge [:k "a"] :tags 5]])
               (tx! conn 5 [{:k "b"}])
               {:c1 c1})))]
      (try
        (is (nil? error))
        (let [e (:db/id (d/entity (dv/commit-as-db src (:c1 ids)) [:k "a"]))]
          (is (= [5] (current-values (dv/commit-as-db dst (get-in rep [:commit-map (:c1 ids)])) e :tags))))
        (is (= {} (commit-diffs rt)))
        (finally ((:cleanup rt)))))))

(defn- same-shape-variants!
  "A line whose middle commit a `force-branch!` replaced by a variant with the
   same transaction ids, the same transaction entity and the same datom
   counts, differing in one value only: point reads and counts cannot tell
   it from the commit that follows."
  [conn cfg]
  (schema! conn)
  (tx! conn 2 [{:k "a" :v 1}])
  (dv/branch! conn :db :anchor)
  (let [c1 (cid conn)
        _ (dv/branch! conn :db :one)
        _ (dv/branch! conn :db :two)
        one (d/connect (assoc cfg :branch :one))
        two (d/connect (assoc cfg :branch :two))]
    (tx! one 3 [{:k "b" :v 1}])
    (tx! two 3 [{:k "b" :v 2}])
    (force-to! conn @one #{c1})
    (let [c2 (cid conn)]
      (force-to! conn @two #{c2})
      (let [c3 (cid conn)]
        (tx! conn 4 [{:k "c"}])
        (d/release one) (d/release two)
        (dv/delete-branch! conn :one)
        (dv/delete-branch! conn :two)
        {:c1 c1 :c2 c2 :c3 c3}))))

(deftest verify-commits-catches-a-same-shape-force-branch
  (testing "by default (:verify-commits? true) every commit inside a line is
            checked against what the replay gives it, one scan per commit:
            the replaced commit is cut out and every commit is restored exactly"
    (let [{:keys [ids man error] :as rt} (round-trip same-shape-variants!)]
      (try
        (is (nil? error))
        (is (= {} (commit-diffs rt)))
        (is (some #(= (:c3 ids) (:commit %)) (get-in man [:report :resets]))
            "the commit after the replaced one is a reset")
        (finally ((:cleanup rt))))))
  (testing "the opt-out (:verify-commits? false) cannot see it (a case
            doc/migration.md names): the line passes by counts, the manifest
            says so, and the import refuses the replaced commit, whose
            restored state differs from the state digest its entry records"
    (let [{:keys [ids man error] :as rt} (round-trip same-shape-variants! {:verify-commits? false})]
      (try
        (is (some #(= :counts (:inner-check %)) (:lines man)))
        (is (= :import/graph-state-mismatch (:error (ex-data error))))
        (is (= (:c2 ids) (:commit (ex-data error))))
        (finally ((:cleanup rt)))))))

;; ---------------------------------------------------------------------------
;; 4. graph integrity

(defn- two-sibling-lines! [conn cfg]
  (schema! conn)
  (dv/branch! conn :db :other)
  (let [o (d/connect (assoc cfg :branch :other))]
    (tx! conn 2 [{:k "on-db" :v 1}])
    (tx! o 2 [{:k "on-other" :v 2}])
    (d/release o))
  {})

(defn- line-dirs-with-range [man]
  (let [by-line (group-by :line (:commits man))]
    (->> (:lines man)
         (filter #(= :replay (:kind %)))
         (group-by (fn [l] (mapv :tx-range (get by-line (:line l)))))
         vals
         (filter #(= 2 (count %)))
         first)))

(defn- rename! [from to] (.renameTo (io/file from) (io/file to)))

(deftest swapped-sibling-lines-are-refused
  (let [cfg (mem-cfg)
        _ (d/create-database cfg)
        conn (d/connect cfg)
        _ (two-sibling-lines! conn cfg)
        dir (temp-dir)
        man (m/export-graph conn dir)
        [l1 l2] (line-dirs-with-range man)
        cfg2 (mem-cfg)]
    (try
      (is (some? l1) "two sibling lines with the same transaction range")
      (rename! (str dir "/" (:dir l1)) (str dir "/swap"))
      (rename! (str dir "/" (:dir l2)) (str dir "/" (:dir l1)))
      (rename! (str dir "/swap") (str dir "/" (:dir l2)))
      (d/create-database cfg2)
      (let [conn2 (d/connect cfg2)]
        (try
          (is (thrown? Exception (m/import-db conn2 dir)))
          (is (= 0 (count (d/datoms @conn2 :eavt)))
              "refused before anything is written")
          (finally (d/release conn2))))
      (finally
        (d/delete-database cfg2)
        (d/release conn) (d/delete-database cfg)))))

(defn- rewrite-manifest! [dir f]
  (let [p (str dir "/manifest.edn")]
    (spit p (pr-str (f (edn/read-string {:readers {'datahike/Datom identity}} (slurp p)))))))

(deftest manifest-tampering-is-refused-before-writing
  (doseq [[label f] [["a higher format version" #(assoc % :datahike.migrate/format-version 3)]
                     ["a lower format version" #(assoc % :datahike.migrate/format-version 1)]
                     ["a commit before its parent"
                      (fn [m] (update m :commits (fn [cs] (vec (reverse cs)))))]
                     ["a parent that is not in the graph"
                      (fn [m] (update m :commits (fn [cs] (update cs (dec (count cs)) assoc :parents [(random-uuid)]))))]
                     ["a range that does not join its predecessor"
                      (fn [m] (update m :commits (fn [cs] (update cs (dec (count cs)) update :tx-range (fn [[lo hi]] [(dec lo) hi])))))]
                     ["a record count that does not add up"
                      (fn [m] (update m :commits (fn [cs] (update cs (dec (count cs)) update :records inc))))]]]
    (testing label
      (let [cfg (mem-cfg)
            _ (d/create-database cfg)
            conn (d/connect cfg)
            _ (two-sibling-lines! conn cfg)
            dir (temp-dir)
            _ (m/export-graph conn dir)
            _ (rewrite-manifest! dir f)
            cfg2 (mem-cfg)]
        (d/create-database cfg2)
        (let [conn2 (d/connect cfg2)]
          (try
            (is (thrown? Exception (m/import-db conn2 dir)))
            (is (= #{:db} (set (dv/branches conn2))))
            (is (= 0 (count (d/datoms @conn2 :eavt))))
            (finally
              (d/release conn2)
              (d/delete-database cfg2)
              (d/release conn) (d/delete-database cfg))))))))

;; ---------------------------------------------------------------------------
;; 5. max-eid

(deftest max-eid-does-not-regress
  (testing "the highest entity's only value is a noHistory one, deleted in the line"
    (let [{:keys [error ids rep dst] :as rt}
          (round-trip
           (fn [conn _]
             (schema! conn)
             (tx! conn 2 [{:k "a"}])
             (dv/branch! conn :db :side)
             (tx! conn 3 [{:db/id "n" :nh 1}])
             (tx! conn 4 [[:db/retract 5 :nh 1]])
             {:end (cid conn)}))]
      (try
        (is (nil? error))
        (is (= {} (commit-diffs rt)))
        (is (= (:max-eid (dv/commit-as-db (:src rt) (:end ids)))
               (:max-eid (dv/commit-as-db dst (get-in rep [:commit-map (:end ids)])))))
        (finally ((:cleanup rt))))))
  (testing "the highest entity purged"
    (let [{:keys [error] :as rt}
          (round-trip
           (fn [conn _]
             (schema! conn)
             (tx! conn 2 [{:k "a"}])
             (dv/branch! conn :db :side)
             (tx! conn 3 [{:k "z" :v 1}])
             (tx! conn 4 [[:db.purge/entity [:k "z"]]])
             (tx! conn 5 [{:k "after"}])
             {}))]
      (try
        (is (nil? error))
        (is (= {} (commit-diffs rt)))
        (finally ((:cleanup rt)))))))

;; ---------------------------------------------------------------------------
;; 6. the source store's identity

(deftest source-store-id-recorded
  (let [cfg (mem-cfg)
        _ (d/create-database cfg)
        conn (d/connect cfg)
        _ (schema! conn)
        dir (temp-dir)
        man (m/export-graph conn dir)]
    (try
      (is (= (get-in cfg [:store :id]) (:source-store-id man)))
      (finally (d/release conn) (d/delete-database cfg)))))

;; ---------------------------------------------------------------------------
;; 8. the writer gate, and the ::as-given default

(deftest graph-import-refuses-a-remote-writer
  (let [cfg (mem-cfg)
        _ (d/create-database cfg)
        conn (d/connect cfg)
        _ (two-sibling-lines! conn cfg)
        dir (temp-dir)
        _ (m/export-graph conn dir)
        cfg2 (mem-cfg)]
    (d/create-database cfg2)
    (let [conn2 (d/connect cfg2)
          ;; what a connection through a remote writer derefs to
          remote (datahike.connector.Connection.
                  (atom (assoc-in @conn2 [:config :writer :backend] :kabel)))]
      (try
        (is (= :import/graph-needs-local-writer
               (try (m/import-db remote dir) nil
                    (catch clojure.lang.ExceptionInfo e (:error (ex-data e))))))
        (is (= #{:db} (set (dv/branches conn2))) "nothing written")
        (finally
          (d/release conn2) (d/delete-database cfg2)
          (d/release conn) (d/delete-database cfg))))))

(defn- nh-retractions [db]
  (count (remove :added (d/datoms (d/history db) :aevt :nh))))

(deftest as-given-default-unchanged
  (testing "outside the graph replay nothing changed: a load records a given
            noHistory retraction in history (as given), a transaction does not"
    (let [cfg (mem-cfg)
          _ (d/create-database cfg)
          conn (d/connect cfg)]
      (try
        (schema! conn)
        (tx! conn 2 [{:k "a" :nh 1}])
        (let [e (:db/id (d/entity @conn [:k "a"]))
              tx (inc (long (:max-tx @conn)))]
          (tx! conn 3 [[:db/retract e :nh 1]])
          (is (= 0 (nh-retractions @conn)) "transact: no history for a noHistory value")
          @(d/load-entities conn [[tx :db/txInstant (t 4) tx true]
                                  [e :nh 7 tx true]
                                  [(inc tx) :db/txInstant (t 5) (inc tx) true]
                                  [e :nh 7 (inc tx) false]])
          (is (= 1 (nh-retractions @conn)) "load-entities: the retraction as given")
          (let [mig {:eids identity :tx-floor (long (:max-tx @conn)) :require-total? true}
                tx2 (inc (long (:max-tx @conn)))
                e2 (inc (long (:max-eid @conn)))]
            @(datahike.writer/load-entities-migrating
              conn [[tx2 :db/txInstant (t 6) tx2 true] [e2 :nh 8 tx2 true]
                    [(inc tx2) :db/txInstant (t 7) (inc tx2) true] [e2 :nh 8 (inc tx2) false]]
              mig nil)
            (is (= 2 (nh-retractions @conn)) "a migrating load: the retraction as given")))
        (finally (d/release conn) (d/delete-database cfg))))))

;; ---------------------------------------------------------------------------
;; 9. a commit larger than one batch

(deftest large-commits-are-built-in-batches
  (testing "with :batch-size 2 every commit of more than two records, resets
            included, is built on a scratch branch and committed whole: the
            graph is restored exactly, and no scratch branch is left"
    (let [cfg (mem-cfg)
          [conn ids] (g/build-graph! cfg)
          dir (temp-dir)
          man (m/export-graph conn dir)
          cfg2 (mem-cfg)
          opened (atom 0)
          orig @#'datahike.migrate/open-scratch!]
      (d/create-database cfg2)
      (let [conn2 (d/connect cfg2)]
        (try
          (let [rep (with-redefs-fn {#'datahike.migrate/open-scratch!
                                     (fn [& args] (swap! opened inc) (apply orig args))}
                      #(m/import-db conn2 dir {:batch-size 2}))]
            (is (pos? @opened) "the scratch path ran")
            (is (some #(= :reset (:kind %)) (:lines man)))
            (is (= {} (g/line-ends-equal (:store @conn) (:store @conn2) man (:commit-map rep))))
            (is (= [] (g/shape-diffs (:store @conn) (:store @conn2) man (:commit-map rep))))
            (is (= #{:db :feature :keep :chain :kw} (set (dv/branches conn2)))))
          (finally
            (d/release conn2) (d/delete-database cfg2)
            (d/release conn) (d/delete-database cfg)))))))

;; ---------------------------------------------------------------------------
;; 7. concurrency and GC

(deftest the-captured-graph-survives-a-collection
  (testing "a branch deleted and collected while the export runs is still
            exported whole: the export holds roots on what it captured"
    (let [cfg (assoc (mem-cfg) :store {:backend :file :id (random-uuid)
                                       :path (str (java.nio.file.Files/createTempDirectory
                                                   "dh-graph-gc-" (make-array java.nio.file.attribute.FileAttribute 0)) "/store")})
          [conn _] (g/build-graph! cfg)
          dir (temp-dir)
          orig @#'datahike.migrate/export-line!
          fired (atom false)
          man (with-redefs-fn {#'datahike.migrate/export-line!
                               (fn [& args]
                                 (when (compare-and-set! fired false true)
                                   (dv/delete-branch! conn :feature)
                                   (dv/delete-branch! conn :chain)
                                   (<?? S (d/gc-storage conn (java.util.Date. 0) {:min-age-ms 0})))
                                 (apply orig args))}
                #(m/export-graph conn dir))
          cfg2 (mem-cfg)]
      (d/create-database cfg2)
      (let [conn2 (d/connect cfg2)]
        (try
          (is @fired)
          (is (contains? (:heads man) :feature))
          (let [rep (m/import-db conn2 dir)]
            (is (contains? (set (dv/branches conn2)) :feature))
            (is (= (:max-tx (dv/commit-as-db (:store @conn) (get-in man [:heads :feature])))
                   (:max-tx (dv/branch-as-db (:store @conn2) :feature)))))
          (is (empty? (filter #(= "export-graph: the captured graph" (:note %))
                              (vals (datahike.gc-roots/roots (:store @conn) {:sync? true}))))
              "the export's roots are released")
          (finally
            (d/release conn2) (d/delete-database cfg2)
            (d/release conn) (d/delete-database cfg)))))))

(deftest a-vanished-commit-fails-the-export
  (let [cfg (mem-cfg)
        [conn ids] (g/build-graph! cfg)
        dir (temp-dir)
        orig @#'datahike.migrate/export-line!
        fired (atom false)]
    (try
      (is (= :export/graph-commit-vanished
             (try (with-redefs-fn {#'datahike.migrate/export-line!
                                   (fn [& args]
                                     (when (compare-and-set! fired false true)
                                       (k/dissoc (:store @conn) (:pinned ids) {:sync? true}))
                                     (apply orig args))}
                    #(m/export-graph conn dir))
                  nil
                  (catch clojure.lang.ExceptionInfo e (:error (ex-data e))))))
      (is (not (.exists (io/file dir "manifest.edn"))) "no manifest, so no dump")
      (finally (d/release conn) (d/delete-database cfg)))))

(deftest a-head-collected-before-the-walk-fails-the-export
  (testing "a captured head whose record is gone before the graph is walked
            is an error, not a manifest naming a head the dump lacks"
    (let [cfg (mem-cfg)
          [conn _] (g/build-graph! cfg)
          dir (temp-dir)
          head (dv/commit-id (dv/branch-as-db (:store @conn) :feature))
          orig @#'datahike.migrate/graph-pins]
      (try
        (is (= :export/graph-commit-vanished
               (try (with-redefs-fn {#'datahike.migrate/graph-pins
                                     (fn [& args]
                                       (k/dissoc (:store @conn) head {:sync? true})
                                       (apply orig args))}
                      #(m/export-graph conn dir))
                    nil
                    (catch clojure.lang.ExceptionInfo e (:error (ex-data e))))))
        (is (not (.exists (io/file dir "manifest.edn"))) "no manifest, so no dump")
        (finally (d/release conn) (d/delete-database cfg))))))

(deftest a-moved-branch-fails-the-fallback-export
  (testing "a store without commit records is read through the branch: a
            branch that moved after its head was captured is an error, not new
            content under the captured commit id"
    (let [cfg (assoc (mem-cfg) :commit-graph? false)
          _ (d/create-database cfg)
          conn (d/connect cfg)
          dir (temp-dir)
          orig dv/branch-as-db
          fired (atom false)]
      (try
        (schema! conn)
        (tx! conn 2 [{:k "a" :v 1}])
        (is (= :export/graph-head-moved
               (try (with-redefs [dv/branch-as-db (fn [& args]
                                                    (when (compare-and-set! fired false true)
                                                      (tx! conn 3 [{:k "b" :v 2}]))
                                                    (apply orig args))]
                      (m/export-graph conn dir))
                    nil
                    (catch clojure.lang.ExceptionInfo e (:error (ex-data e))))))
        (is @fired)
        (is (not (.exists (io/file dir "manifest.edn"))) "no manifest, so no dump")
        (finally (d/release conn) (d/delete-database cfg))))))

(deftest restored-blobs-are-protected-until-named
  (testing "the blobs a graph import writes are under a root and the guard
            from the first blob to the last commit, as in `import-db`"
    (let [path (str (java.nio.file.Files/createTempDirectory "dh-graph-blob-" (make-array java.nio.file.attribute.FileAttribute 0)) "/store")
          cfg (assoc (mem-cfg) :store {:backend :file :id (random-uuid) :path path})
          _ (d/create-database cfg)
          conn (d/connect cfg)
          bytes (.getBytes "a blob" "UTF-8")
          bid (datahike.blob/blob-id bytes)]
      (k/bassoc (:store @conn) bid bytes {:sync? true})
      (tx! conn 1 [{:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                    :db/unique :db.unique/identity}
                   {:db/ident :file :db/valueType :db.type/store-ref :db/cardinality :db.cardinality/one}])
      (dv/branch! conn :db :other)
      (tx! conn 2 [{:k "doc" :file bid}])
      (let [dir (temp-dir)
            _ (m/export-graph conn dir)
            cfg2 (mem-cfg)
            _ (d/create-database cfg2)
            conn2 (d/connect cfg2)
            seen (atom nil)
            orig @#'datahike.migrate/restore-blobs!]
        (try
          (with-redefs-fn {#'datahike.migrate/restore-blobs!
                           (fn [& args]
                             (let [r (apply orig args)]
                               (reset! seen (vec (for [[_ e] (datahike.gc-roots/roots (:store @conn2) {:sync? true})
                                                       :when (= :checkpoint (:kind e))]
                                                   e)))
                               r))}
            #(m/import-db conn2 dir))
          (is (seq @seen) "a checkpoint root while the blobs are unnamed")
          (is (empty? (filter #(= :checkpoint (:kind %))
                              (vals (datahike.gc-roots/roots (:store @conn2) {:sync? true}))))
              "released afterwards")
          (is (= "a blob" (k/bget (:store @conn2) bid
                                  (fn [{:keys [input-stream]}] (slurp input-stream))
                                  {:sync? true})))
          (finally
            (d/release conn2) (d/delete-database cfg2)
            (d/release conn) (d/delete-database cfg)))))))

(defn- cause-errors [e]
  (set (keep #(:error (ex-data %)) (take-while some? (iterate ex-cause e)))))

(deftest a-timed-out-replay-keeps-its-gc-protection
  (testing "a replayed commit whose write timed out may still land: the
            guard, the blob root, the connections and the import's branches
            stay until it does, then all of them go"
    (let [path (str (java.nio.file.Files/createTempDirectory "dh-graph-to-" (make-array java.nio.file.attribute.FileAttribute 0)) "/store")
          cfg (assoc (mem-cfg) :store {:backend :file :id (random-uuid) :path path})
          _ (d/create-database cfg)
          conn (d/connect cfg)
          bytes (.getBytes "a blob" "UTF-8")
          bid (datahike.blob/blob-id bytes)]
      (k/bassoc (:store @conn) bid bytes {:sync? true})
      (tx! conn 1 [{:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                    :db/unique :db.unique/identity}
                   {:db/ident :file :db/valueType :db.type/store-ref :db/cardinality :db.cardinality/one}])
      (dv/branch! conn :db :other)
      (tx! conn 2 [{:k "doc" :file bid}])
      (let [o (d/connect (assoc cfg :branch :other))]
        (tx! o 3 [{:k "other"}])
        (d/release o))
      (let [dir (temp-dir)
            _ (m/export-graph conn dir)
            cfg2 (mem-cfg)
            _ (d/create-database cfg2)
            conn2 (d/connect cfg2)
            store-id (dh-store/canonical-store-id (:store @conn2) (get-in @conn2 [:config :store]))
            checkpoints (fn [] (filter #(= :checkpoint (:kind %))
                                       (vals (datahike.gc-roots/roots (:store @conn2) {:sync? true}))))
            held (promise)
            orig dwriter/load-entities-migrating]
        (try
          (let [r (with-redefs [dwriter/load-entities-migrating
                                (fn [& args]
                                  (if (realized? held)
                                    (apply orig args)
                                    (let [p (dt/throwable-promise)]
                                      (deliver held [args p])
                                      p)))]
                    (try (m/import-db conn2 dir {:writer-timeout-ms 300}) nil
                         (catch Exception e e)))]
            (is (contains? (cause-errors r) :writer/timeout) (str "got " (pr-str r)))
            (is (guard/in-flight? store-id) "the guard is still held")
            (is (seq (checkpoints)) "the blob root is still registered")
            ;; the late write lands
            (let [[args p] (deref held 1000 nil)]
              (p (deref (apply orig args) 20000 ::late-write-hung)))
            (let [deadline (+ (System/currentTimeMillis) 10000)]
              (while (and (or (guard/in-flight? store-id) (seq (checkpoints))
                              (not= #{:db} (set (dv/branches conn2))))
                          (< (System/currentTimeMillis) deadline))
                (Thread/sleep 50)))
            (is (not (guard/in-flight? store-id)) "the guard is released once the write resolved")
            (is (empty? (checkpoints)) "and so is the root")
            (is (= #{:db} (set (dv/branches conn2))) "and the import's branches are gone"))
          (finally
            (d/release conn2) (d/delete-database cfg2)
            (d/release conn) (d/delete-database cfg)))))))

(deftest source-branches-named-like-the-import-s-own
  (testing "a source whose branches are named like the import's scratch and
            temporary branches: restored exactly, and only its own branches
            remain"
    (let [cfg (mem-cfg)
          [conn ids] (g/build-graph! cfg)
          ;; a branch named like the scratch, with a commit of its own, early
          ;; in the graph, so that its line is replayed before large commits
          _ (dv/branch! conn (:mid ids) :datahike.import/scratch)
          _ (let [c (d/connect (assoc cfg :branch :datahike.import/scratch))]
              (tx! c 20 [{:k "on-scratch" :v 1}])
              (d/release c))
          ;; and branches named like the temporary ones this graph needs
          probe-dir (temp-dir)
          temp (:temp (datahike.migrate.graph/assign-branches (m/export-graph conn probe-dir)))
          _ (doseq [b temp] (dv/branch! conn :db b))
          dir (temp-dir)
          man (m/export-graph conn dir)
          cfg2 (mem-cfg)]
      (is (seq temp))
      (d/create-database cfg2)
      (let [conn2 (d/connect cfg2)]
        (try
          (let [rep (m/import-db conn2 dir {:batch-size 2})]
            (is (= {} (g/line-ends-equal (:store @conn) (:store @conn2) man (:commit-map rep))))
            (is (= [] (g/shape-diffs (:store @conn) (:store @conn2) man (:commit-map rep))))
            (is (= (set (dv/branches conn)) (set (dv/branches conn2)))))
          (finally
            (d/release conn2) (d/delete-database cfg2)
            (d/release conn) (d/delete-database cfg)))))))

(deftest a-failed-import-leaves-no-branch-behind
  (let [cfg (mem-cfg)
        [conn _] (g/build-graph! cfg)
        dir (temp-dir)
        _ (m/export-graph conn dir)
        cfg2 (mem-cfg)
        orig @#'datahike.migrate/replay-line!
        calls (atom 0)]
    (d/create-database cfg2)
    (let [conn2 (d/connect cfg2)]
      (try
        (is (thrown? Exception
                     (with-redefs-fn {#'datahike.migrate/replay-line!
                                      (fn [& args]
                                        (when (= 5 (swap! calls inc))
                                          (throw (ex-info "injected" {:error ::injected})))
                                        (apply orig args))}
                       #(m/import-db conn2 dir {:batch-size 2}))))
        (is (= 5 @calls))
        (is (= #{:db} (set (dv/branches conn2))) "no branch the import created is left")
        (finally
          (d/release conn2) (d/delete-database cfg2)
          (d/release conn) (d/delete-database cfg))))))

(deftest lines-out-of-replay-order-are-refused-before-writing
  (testing "the commit list in order, the lines reversed: a line before the
            line that produces its start is refused before anything is written"
    (let [cfg (mem-cfg)
          [conn _] (g/build-graph! cfg)
          dir (temp-dir)
          _ (m/export-graph conn dir)
          _ (rewrite-manifest! dir #(update % :lines (comp vec reverse)))
          cfg2 (mem-cfg)]
      (d/create-database cfg2)
      (let [conn2 (d/connect cfg2)]
        (try
          (is (= :import/graph-damaged
                 (try (m/import-db conn2 dir) nil
                      (catch clojure.lang.ExceptionInfo e (:error (ex-data e))))))
          (is (= #{:db} (set (dv/branches conn2))))
          (is (= 0 (count (d/datoms @conn2 :eavt))))
          (finally
            (d/release conn2) (d/delete-database cfg2)
            (d/release conn) (d/delete-database cfg)))))))

(defn- renumber-lines!
  "Renumber every line of the dump at `dir` by `f`, its directory to `dir-of`
   of the new number."
  [dir f dir-of]
  (let [m (edn/read-string {:readers {'datahike/Datom identity}} (slurp (str dir "/manifest.edn")))]
    (doseq [l (:lines m)]
      (rename! (str dir "/" (:dir l)) (str dir "/" (dir-of (f (:line l))) ".new")))
    (doseq [l (:lines m)]
      (rename! (str dir "/" (dir-of (f (:line l))) ".new") (str dir "/" (dir-of (f (:line l))))))
    (rewrite-manifest! dir (fn [m]
                             (-> m
                                 (update :lines (fn [ls] (mapv #(-> % (update :line f) (assoc :dir (dir-of (f (:line %))))) ls)))
                                 (update :commits (fn [cs] (mapv #(update % :line f) cs))))))))

(deftest line-directories-past-six-digits
  (let [cfg (mem-cfg)
        _ (d/create-database cfg)
        conn (d/connect cfg)
        _ (two-sibling-lines! conn cfg)
        canonical (fn [i] (let [s (str i)] (str "lines/" (apply str (repeat (- 6 (count s)) "0")) s)))]
    (try
      (testing "line numbers past 999999 have seven digits, as the export writes them"
        (let [dir (temp-dir)
              man (m/export-graph conn dir)
              _ (renumber-lines! dir #(+ 999999 %) canonical)
              cfg2 (mem-cfg)]
          (d/create-database cfg2)
          (let [conn2 (d/connect cfg2)]
            (try
              (let [rep (m/import-db conn2 dir)]
                (is (= {} (g/line-ends-equal (:store @conn) (:store @conn2) man (:commit-map rep)))))
              (finally (d/release conn2) (d/delete-database cfg2))))))
      (testing "a directory that is not its line's canonical name is refused"
        (let [dir (temp-dir)
              _ (m/export-graph conn dir)
              _ (renumber-lines! dir identity #(str "lines/0" (subs (canonical %) 6)))
              cfg2 (mem-cfg)]
          (d/create-database cfg2)
          (let [conn2 (d/connect cfg2)]
            (try
              (is (= :import/graph-damaged
                     (try (m/import-db conn2 dir) nil
                          (catch clojure.lang.ExceptionInfo e (:error (ex-data e))))))
              (is (= 0 (count (d/datoms @conn2 :eavt))))
              (finally (d/release conn2) (d/delete-database cfg2))))))
      (finally (d/release conn) (d/delete-database cfg)))))

;; ---------------------------------------------------------------------------
;; 10. failure paths release what they acquired

(deftest a-late-write-is-cleaned-up-after-the-caller-released-its-connection
  (testing "the caller releases its connection after the timeout; the
            import's branches are still deleted once the late write lands"
    (let [cfg (mem-cfg)
          [conn _] (g/build-graph! cfg)
          dir (temp-dir)
          _ (m/export-graph conn dir)
          cfg2 (mem-cfg)
          _ (d/create-database cfg2)
          conn2 (d/connect cfg2)
          store-id (dh-store/canonical-store-id (:store @conn2) (get-in @conn2 [:config :store]))
          held (promise)
          calls (atom 0)
          orig dwriter/load-entities-migrating]
      (try
        (let [r (with-redefs [dwriter/load-entities-migrating
                              (fn [& args]
                                ;; hold a write on a branch of the import's own
                                (if (and (not (realized? held)) (= 6 (swap! calls inc)))
                                  (let [p (dt/throwable-promise)]
                                    (deliver held [args p])
                                    p)
                                  (apply orig args)))]
                  (try (m/import-db conn2 dir {:writer-timeout-ms 300}) nil
                       (catch Exception e e)))]
          (is (contains? (cause-errors r) :writer/timeout) (str "got " (pr-str r)))
          (is (< 1 (count (dv/branches conn2))) "the import's branches wait for the write")
          (d/release conn2)
          (let [[args p] (deref held 1000 nil)]
            (p (deref (apply orig args) 20000 ::late-write-hung)))
          (let [deadline (+ (System/currentTimeMillis) 10000)]
            (while (and (guard/in-flight? store-id) (< (System/currentTimeMillis) deadline))
              (Thread/sleep 50)))
          (Thread/sleep 200)
          (is (not (guard/in-flight? store-id)))
          (let [c (d/connect cfg2)]
            (try
              (is (= #{:db} (set (dv/branches c))) "no branch of the import is left")
              (finally (d/release c)))))
        (finally
          (d/delete-database cfg2)
          (d/release conn) (d/delete-database cfg))))))

(defn- export-roots [store]
  (filter #(= "export-graph: the captured graph" (:note %))
          (vals (datahike.gc-roots/roots store {:sync? true}))))

(deftest a-failure-while-protecting-the-graph-releases-the-roots
  (testing "reading a later head's record throws while the export takes its
            roots: the roots taken so far are released"
    (let [cfg (mem-cfg)
          [conn _] (g/build-graph! cfg)
          dir (temp-dir)
          store (:store @conn)
          last-head (dv/commit-id (dv/branch-as-db store :kw))
          orig k/get
          fired (atom false)]
      (try
        (is (= ::injected
               (try (with-redefs [k/get (fn [s key & more]
                                          (when (and (= key last-head) (compare-and-set! fired false true))
                                            (throw (ex-info "injected" {:error ::injected})))
                                          (apply orig s key more))]
                      (m/export-graph conn dir))
                    nil
                    (catch clojure.lang.ExceptionInfo e (some #(:error (ex-data %)) (take-while some? (iterate ex-cause e)))))))
        (is @fired)
        (is (empty? (export-roots store)) "no root of the export is left")
        (finally (d/release conn) (d/delete-database cfg))))))

(deftest a-malformed-carried-list-leaks-no-guard
  (testing "a line manifest whose carried blobs are not a collection is
            refused, and the import holds no guard afterwards"
    (let [cfg (mem-cfg)
          _ (d/create-database cfg)
          conn (d/connect cfg)
          _ (two-sibling-lines! conn cfg)
          dir (temp-dir)
          man (m/export-graph conn dir)
          l (first (filter #(= :replay (:kind %)) (:lines man)))
          lm-path (str dir "/" (:dir l) "/manifest.edn")
          _ (spit lm-path (pr-str (assoc (edn/read-string {:readers {'datahike/Datom identity}} (slurp lm-path))
                                         :store-refs {:carried 42 :external [] :self-contained? true})))
          sha (datahike.migrate.digest/sha256-hex (.getBytes ^String (slurp lm-path) "UTF-8"))
          _ (rewrite-manifest! dir (fn [m] (update m :lines (fn [ls] (mapv #(if (= (:line %) (:line l))
                                                                              (assoc % :manifest-sha256 sha) %)
                                                                           ls)))))
          cfg2 (mem-cfg)
          _ (d/create-database cfg2)
          conn2 (d/connect cfg2)
          store-id (dh-store/canonical-store-id (:store @conn2) (get-in @conn2 [:config :store]))]
      (try
        (is (thrown? Exception (m/import-db conn2 dir)))
        (is (not (guard/in-flight? store-id)) "the guard is released")
        (is (= #{:db} (set (dv/branches conn2))))
        (finally
          (d/release conn2) (d/delete-database cfg2)
          (d/release conn) (d/delete-database cfg))))))

;; ---------------------------------------------------------------------------
;; 11. targets, retained noHistory history, reified references

(defn- error-of [f]
  (try (f) nil
       (catch Exception e (or (some #(:error (ex-data %)) (take-while some? (iterate ex-cause e)))
                              (type e)))))

(deftest a-graph-import-needs-a-target-that-keeps-commits
  (let [cfg (mem-cfg)
        [conn _] (g/build-graph! cfg)
        graph-dir (temp-dir)
        flat-dir (temp-dir)
        _ (m/export-graph conn graph-dir)
        _ (m/export-graph conn flat-dir {:commit-graph? false})]
    (try
      (testing "a commit graph into a target without commit records is refused
                before writing"
        (let [cfg2 (assoc (mem-cfg) :commit-graph? false)
              _ (d/create-database cfg2)
              conn2 (d/connect cfg2)]
          (try
            (is (= :import/graph-target-without-commit-graph (error-of #(m/import-db conn2 graph-dir))))
            (is (= #{:db} (set (dv/branches conn2))))
            (is (= 0 (count (d/datoms @conn2 :eavt))))
            (finally (d/release conn2) (d/delete-database cfg2)))))
      (testing "a linear graph too, which would otherwise import flattened"
        (let [lcfg (mem-cfg)
              _ (d/create-database lcfg)
              lconn (d/connect lcfg)
              ldir (temp-dir)
              cfg2 (assoc (mem-cfg) :commit-graph? false)]
          (schema! lconn)
          (tx! lconn 2 [{:k "a" :v 1}])
          (m/export-graph lconn ldir)
          (d/create-database cfg2)
          (let [conn2 (d/connect cfg2)]
            (try
              (is (= :import/graph-target-without-commit-graph (error-of #(m/import-db conn2 ldir))))
              (is (= 0 (count (d/datoms @conn2 :eavt))))
              (finally (d/release conn2) (d/delete-database cfg2)
                       (d/release lconn) (d/delete-database lcfg))))))
      (testing "independent lines still import there"
        (let [cfg2 (assoc (mem-cfg) :commit-graph? false)
              _ (d/create-database cfg2)
              conn2 (d/connect cfg2)]
          (try
            (is (:verified? (m/import-db conn2 flat-dir)))
            (finally (d/release conn2) (d/delete-database cfg2)))))
      (finally (d/release conn) (d/delete-database cfg)))))

(deftest a-graph-import-replays-through-the-db-branch
  (testing "a connection on another branch is refused before writing"
    (let [cfg (mem-cfg)
          [conn _] (g/build-graph! cfg)
          dir (temp-dir)
          _ (m/export-graph conn dir)
          cfg2 (mem-cfg)
          _ (d/create-database cfg2)
          conn2 (d/connect cfg2)
          _ (dv/branch! conn2 :db :elsewhere)
          other (d/connect (assoc cfg2 :branch :elsewhere))]
      (try
        (is (= :import/graph-needs-db-branch (error-of #(m/import-db other dir))))
        (is (= #{:db :elsewhere} (set (dv/branches conn2))))
        (is (= 0 (count (d/datoms @conn2 :eavt))))
        (finally
          (d/release other) (d/release conn2) (d/delete-database cfg2)
          (d/release conn) (d/delete-database cfg))))))

(deftest purge-of-history-retained-before-an-attribute-became-no-history
  (testing "A, then B under history, then :db/noHistory, a fork, a purge of A:
            the line no longer continues its start, and every commit is
            restored as it was"
    (let [{:keys [error] :as rt}
          (round-trip
           (fn [conn _]
             (schema! conn)
             (tx! conn 2 [{:k "a" :x 1}])
             (tx! conn 3 [{:k "a" :x 2}])
             (tx! conn 4 [{:db/id :x :db/noHistory true}])
             (dv/branch! conn :db :side)
             (tx! conn 5 [[:db/purge [:k "a"] :x 1]])
             (tx! conn 6 [{:k "b"}])
             {}))]
      (try
        (is (nil? error) (str error))
        (is (= {} (commit-diffs rt)))
        (finally ((:cleanup rt)))))))

(deftest a-reference-to-an-exported-commit-is-refused
  (testing "a reified reference whose temporal pins a commit of the exported
            graph would name the old commit after the restore: refused"
    (let [cfg (mem-cfg)
          _ (d/create-database cfg)
          conn (d/connect cfg)
          dir (temp-dir)]
      (try
        (schema! conn)
        (let [c1 (cid conn)]
          (dv/branch! conn :db :side)
          (tx! conn 2 [{:dh.ref/db (get-in cfg [:store :id]) :dh.ref/attr :k :dh.ref/value "a"
                        :dh.ref/temporal (str "commit=" c1)}]))
        (is (= :export/graph-commit-reference (error-of #(m/export-graph conn dir))))
        (is (not (.exists (io/file dir "manifest.edn"))))
        (finally (d/release conn) (d/delete-database cfg))))))

(deftest a-failed-cleanup-connect-leaves-no-branch-behind
  (testing "the cleanup's own connection cannot be opened, and the caller
            releases its connection after a timeout: no import branch is left"
    (let [cfg (mem-cfg)
          [conn _] (g/build-graph! cfg)
          dir (temp-dir)
          _ (m/export-graph conn dir)
          cfg2 (mem-cfg)
          _ (d/create-database cfg2)
          conn2 (d/connect cfg2)
          store-id (dh-store/canonical-store-id (:store @conn2) (get-in @conn2 [:config :store]))
          held (promise)
          calls (atom 0)
          orig dwriter/load-entities-migrating
          orig-connect d/connect]
      (try
        (let [r (with-redefs [dwriter/load-entities-migrating
                              (fn [& args]
                                (if (and (not (realized? held)) (= 6 (swap! calls inc)))
                                  (let [p (dt/throwable-promise)]
                                    (deliver held [args p])
                                    p)
                                  (apply orig args)))
                              d/connect
                              (fn [c & more]
                                (if (contains? #{nil :db} (:branch c))
                                  (throw (ex-info "injected" {:error ::no-connect}))
                                  (apply orig-connect c more)))]
                  (try (m/import-db conn2 dir {:writer-timeout-ms 300}) nil
                       (catch Exception e e)))]
          (is (some? r))
          (d/release conn2)
          (when-let [[args p] (deref held 1000 nil)]
            (p (deref (apply orig args) 20000 ::late-write-hung)))
          (let [deadline (+ (System/currentTimeMillis) 10000)]
            (while (and (guard/in-flight? store-id) (< (System/currentTimeMillis) deadline))
              (Thread/sleep 50)))
          (Thread/sleep 200)
          (is (not (guard/in-flight? store-id)))
          (let [c (d/connect cfg2)]
            (try
              (is (= #{:db} (set (dv/branches c))) "no branch of the import is left")
              (finally (d/release c)))))
        (finally
          (d/delete-database cfg2)
          (d/release conn) (d/delete-database cfg))))))

;; ---------------------------------------------------------------------------
;; 12. a policy change inside a line; aliases in a fallback restore

(deftest a-purge-before-an-attribute-becomes-no-history-inside-a-line
  (testing "a value written under kept history, purged in the next commit, and
            the attribute made noHistory before the line ends: the ends agree,
            and the commit that held the value is restored with it"
    (let [{:keys [ids rep error src dst] :as rt}
          (round-trip
           (fn [conn _]
             (schema! conn)
             (tx! conn 2 [{:k "a" :v 1}])
             (dv/branch! conn :db :side)
             (tx! conn 3 [{:k "a" :x 7}])
             (let [c1 (cid conn)]
               (tx! conn 4 [[:db/purge [:k "a"] :x 7]])
               (tx! conn 5 [{:db/id :x :db/noHistory true}])
               (tx! conn 6 [{:k "b"}])
               {:c1 c1})))]
      (try
        (is (nil? error) (str error))
        (let [e (:db/id (d/entity (dv/commit-as-db src (:c1 ids)) [:k "a"]))]
          (is (= [7] (current-values (dv/commit-as-db dst (get-in rep [:commit-map (:c1 ids)])) e :x))))
        (is (= {} (commit-diffs rt)))
        (finally ((:cleanup rt)))))))

(deftest branches-sharing-a-head-restore-without-commit-records
  (testing "a fallback dump whose branches share a head commit restores into a
            target that keeps no commit records: the alias is branched from the
            restored branch, not from a commit id"
    (let [cfg (mem-cfg)
          _ (d/create-database cfg)
          conn (d/connect cfg)
          dir (temp-dir)]
      (try
        (schema! conn)
        (tx! conn 2 [{:k "a" :v 1}])
        (dv/branch! conn :db :alias)
        (let [man (m/export-graph conn dir {:commit-graph? false})
              cfg2 (assoc (mem-cfg) :commit-graph? false)]
          (is (= 1 (count (:lines man))))
          (d/create-database cfg2)
          (let [conn2 (d/connect cfg2)]
            (try
              (is (nil? (error-of #(m/import-db conn2 dir))))
              (is (= #{:db :alias} (set (dv/branches conn2))))
              (is (= (g/snapshot (dv/branch-as-db (:store @conn) :db))
                     (g/snapshot (dv/branch-as-db (:store @conn2) :alias))))
              (finally (d/release conn2) (d/delete-database cfg2)))))
        (finally (d/release conn) (d/delete-database cfg))))))

;; ---------------------------------------------------------------------------
;; 13. a backdated assertion after a purge; store targets need no filesystem

(defn- backdated-after-purge!
  "An existing entity; inside a line, `:v 1` asserted in one commit, then purged
   and replaced in the next by `:v 2` asserted with the first assertion's own
   transaction id."
  [conn _]
  (schema! conn)
  (tx! conn 2 [{:k "a"}])
  (dv/branch! conn :db :side)
  (let [e (:db/id (d/entity @conn [:k "a"]))
        t (inc (long (:max-tx @conn)))]
    (tx! conn 3 [[:db/add e :v 1]])
    (let [c1 (cid conn)]
      (tx! conn 4 [[:db/purge e :v 1] [:db/add e :v 2 t]])
      (tx! conn 5 [{:k "b"}])
      {:c1 c1 :e e})))

(deftest a-backdated-assertion-after-a-purge
  (testing "by default the commit that held :v 1 is restored with it"
    (let [{:keys [ids rep error dst man] :as rt} (round-trip backdated-after-purge!)]
      (try
        (is (nil? error) (str error))
        (is (= [1] (current-values (dv/commit-as-db dst (get-in rep [:commit-map (:c1 ids)])) (:e ids) :v)))
        (is (= {} (commit-diffs rt)))
        (is (every? #(= :exact (:inner-check %)) (:lines man)))
        (is (= [] (get-in rep [:verification :counts-only-lines])))
        (finally ((:cleanup rt))))))
  (testing "the opt-out's counts cannot see it (a case doc/migration.md
            names); the import refuses the commit"
    (let [{:keys [ids error] :as rt} (round-trip backdated-after-purge! {:verify-commits? false})]
      (try
        (is (= :import/graph-state-mismatch (:error (ex-data error))))
        (is (= (:c1 ids) (:commit (ex-data error))))
        (finally ((:cleanup rt)))))))

(deftest a-store-target-import-builds-no-filesystem-path
  (testing "an ordinary dump in a konserve store imports without any
            filesystem path: a browser has none"
    (let [cfg (mem-cfg)
          _ (d/create-database cfg)
          conn (d/connect cfg)
          store (konserve.memory/new-mem-store (atom {}) {:sync? true})
          target {:store store :prefix "dump"}
          cfg2 (mem-cfg)]
      (try
        (schema! conn)
        (tx! conn 2 [{:k "a" :v 1}])
        (m/export-db @conn target {:sort? false})
        (d/create-database cfg2)
        (let [conn2 (d/connect cfg2)
              joins (atom 0)
              orig datahike.migrate.fs/join]
          (try
            (let [rep (with-redefs [datahike.migrate.fs/join (fn [& parts] (swap! joins inc) (apply orig parts))]
                        (m/import-db conn2 target))]
              (is (:verified? rep))
              (is (= 0 @joins) "no filesystem path was built"))
            (finally (d/release conn2) (d/delete-database cfg2))))
        (finally (d/release conn) (d/delete-database cfg))))))

;; ---------------------------------------------------------------------------
;; 14. the erasure procedure doc/migration.md gives

(deftest erasure-before-a-graph-export
  (testing "a pinned commit holds a value a later commit purged"
    (let [path (str (java.nio.file.Files/createTempDirectory "dh-graph-erase-" (make-array java.nio.file.attribute.FileAttribute 0)) "/store")
          cfg (assoc (mem-cfg) :store {:backend :file :id (random-uuid) :path path})
          _ (d/create-database cfg)
          conn (d/connect cfg)
          store (:store @conn)
          secret? (fn [db] (seq (filter #(= 4242 (:v %)) (d/datoms (d/history db) :eavt))))]
      (try
        (schema! conn)
        (tx! conn 2 [{:k "s" :v 4242}])
        (let [a (cid conn)
              pin (datahike.gc-roots/pin! @conn {:ttl-ms nil} {:sync? true})]
          ;; the purge commit is the head: its parent is the pinned commit
          (tx! conn 3 [[:db.purge/entity [:k "s"]]])
          (<?? S (d/gc-storage conn (java.util.Date.) {:min-age-ms 0}))
          (testing "while the pin lives, the collection keeps the commit and
                    even {:pins? false} exports it: the purge commit's parent
                    still reaches it"
            (let [man (m/export-graph conn (temp-dir) {:pins? false})]
              (is (some #(= a (:id %)) (:commits man)))))
          (testing "released, collected: the commit is gone, the export lists
                    no such commit, and the restore holds no trace of the value"
            (datahike.gc-roots/release! @conn pin {:sync? true})
            (<?? S (d/gc-storage conn (java.util.Date.) {:min-age-ms 0}))
            (is (nil? (dv/commit-as-db store a)) "commit-as-db on the old id finds nothing")
            (let [dir (temp-dir)
                  man (m/export-graph conn dir)
                  cfg2 (mem-cfg)]
              (is (not-any? #(= a (:id %)) (:commits man)) "the manifest lists every exported commit")
              (d/create-database cfg2)
              (let [conn2 (d/connect cfg2)]
                (try
                  (let [rep (m/import-db conn2 dir)]
                    (is (:verified? rep))
                    (is (every? (fn [new] (not (secret? (dv/commit-as-db (:store @conn2) new))))
                                (vals (:commit-map rep)))
                        "no restored commit holds the value, in its history either"))
                  (finally (d/release conn2) (d/delete-database cfg2)))))))
        (finally (d/release conn) (d/delete-database cfg))))))

;; ---------------------------------------------------------------------------
;; 14. states no replay of the history reproduces: each commit is checked by
;; its whole state, and restored as its indexes where it must be

(defn- tags-schema! [conn]
  (schema! conn)
  (tx! conn 1 [{:db/ident :tags :db/valueType :db.type/string
                :db/cardinality :db.cardinality/many}]))

(defn- reasserted-with-an-old-tx!
  "A card-many value asserted at t2, retracted at t3, asserted again at t4
   with t2 as its explicit transaction: the current index holds it, the
   history shows the re-assertion as the original one."
  [conn _]
  (tags-schema! conn)
  (tx! conn 2 [{:k "a" :tags "x"}])
  (dv/branch! conn :db :side)
  (let [e (:db/id (d/entity @conn [:k "a"]))
        t2 (:max-tx @conn)]
    (tx! conn 3 [[:db/retract e :tags "x"]])
    (tx! conn 4 [[:db/add e :tags "x" t2]])
    (let [c4 (cid conn)]
      (tx! conn 5 [{:k "b"}])
      {:c4 c4 :e e})))

(defn- purge-leaving-an-orphan!
  "A value replaced, then the history purged before a cutoff between the
   two: the retraction of the first value stays, its assertion is gone."
  [conn _]
  (schema! conn)
  (tx! conn 2 [{:k "a" :v 1}])
  (dv/branch! conn :db :side)
  (tx! conn 3 [{:k "a" :v 2}])
  (tx! conn 4 [{:k "b"}])
  (tx! conn 5 [[:db.history.purge/before (t 3)]])
  (let [p (cid conn)]
    (tx! conn 6 [{:k "c"}])
    {:purged p}))

(defn- dated-ahead!
  "A value asserted with the id of the NEXT transaction, which then writes
   other data."
  [conn _]
  (schema! conn)
  (tx! conn 2 [{:k "a"}])
  (dv/branch! conn :db :side)
  (let [e (:db/id (d/entity @conn [:k "a"]))
        t3 (inc (long (:max-tx @conn)))]
    (tx! conn 3 [[:db/add e :v 7 (inc t3)]])
    (let [ahead (cid conn)]
      (tx! conn 4 [{:k "b" :v 1}])
      (tx! conn 5 [{:k "c"}])
      {:ahead ahead :e e})))

(defn- dated-at-tx0!
  "A value asserted with `tx0`, the bootstrap's transaction id."
  [conn _]
  (schema! conn)
  (tx! conn 2 [{:k "a"}])
  (dv/branch! conn :db :side)
  (let [e (:db/id (d/entity @conn [:k "a"]))]
    (tx! conn 3 [[:db/add e :v 7 datahike.constants/tx0]])
    (let [c (cid conn)]
      (tx! conn 4 [{:k "c"}])
      {:c c :e e})))

(defn- schema-without-a-transaction!
  "A commit whose stored schema was changed with no datom: `force-branch!`
   of a database value with an edited schema map."
  [conn _]
  (schema! conn)
  (tx! conn 2 [{:k "a"}])
  (dv/branch! conn :db :side)
  (let [p (cid conn)]
    (dv/force-branch! (assoc-in @conn [:schema :v :db/doc] "changed") :db #{p})
    (let [changed (cid conn)]
      (tx! conn 4 [{:k "c"}])
      {:changed changed})))

(defn- schema-diffs
  "The exported commits whose restored stored schema differs from the
   source's."
  [{:keys [man rep src dst]}]
  (set (for [{:keys [id]} (:commits man)
             :let [new (get-in rep [:commit-map id])]
             :when (not= (:schema (dv/commit-as-db src id))
                         (when new (:schema (dv/commit-as-db dst new))))]
         id)))

(defn- restores-exactly [build! k]
  (let [{:keys [ids man rep error] :as rt} (round-trip build!)]
    (try
      (is (nil? error) (str error))
      (is (= {} (commit-diffs rt)) "every commit's indexes")
      (is (= #{} (schema-diffs rt)) "every commit's stored schema")
      (is (some #(= (get ids k) (:commit %)) (get-in man [:report :resets]))
          "the commit no replay reproduces is a reset")
      (is (every? :state-digest (:commits man)))
      (is (some #{:commit-state} (get-in rep [:verification :checked])))
      man
      (finally ((:cleanup rt))))))

(defn- line-of [man id]
  (let [n (:line (some #(when (= id (:id %)) %) (:commits man)))]
    (some #(when (= n (:line %)) %) (:lines man))))

(deftest a-re-assertion-with-an-old-transaction-id
  (testing "the current datom the history hides is restored, at its commit
            and after it"
    (let [{:keys [ids] :as rt} (round-trip reasserted-with-an-old-tx!)
          man (:man rt)]
      (try
        (is (nil? (:error rt)) (str (:error rt)))
        (is (= ["x"] (current-values (dv/commit-as-db (:dst rt) (get-in rt [:rep :commit-map (:c4 ids)]))
                                     (:e ids) :tags)))
        (is (= :raw (:load (line-of man (:c4 ids)))) "restored as its indexes")
        (finally ((:cleanup rt))))
      (restores-exactly reasserted-with-an-old-tx! :c4)))
  (testing "loaded in batches of two datoms, through the scratch branch"
    (let [rt (round-trip reasserted-with-an-old-tx! {} {:import-opts {:batch-size 2}})]
      (try
        (is (nil? (:error rt)) (str (:error rt)))
        (is (= {} (commit-diffs rt)))
        (finally ((:cleanup rt))))))
  (testing "as a head of the fallback dump (each branch on its own)"
    (let [rt (round-trip reasserted-with-an-old-tx! {:commit-graph? false})]
      (try
        (is (nil? (:error rt)) (str (:error rt)))
        (is (some #(= :raw (:load %)) (:lines (:man rt))))
        (is (= #{} (set (for [[b c] (:heads (:man rt))
                              :when (not= (g/snapshot (dv/commit-as-db (:src rt) c))
                                          (g/snapshot (dv/commit-as-db (:dst rt) (get-in rt [:rep :heads b]))))]
                          b))))
        (finally ((:cleanup rt)))))))

(deftest a-commit-whose-indexes-cannot-be-loaded-directly
  (testing "under :attribute-refs? the indexes are not loaded directly: the
            commit is exported as its replay, and the import refuses it by
            its state rather than restoring it wrongly"
    (let [{:keys [ids error] :as rt} (round-trip reasserted-with-an-old-tx! {}
                                                 {:config {:attribute-refs? true}})]
      (try
        (is (= :import/graph-state-mismatch (:error (ex-data error))))
        (is (= (:c4 ids) (:commit (ex-data error))))
        (is (not-any? :load (:lines (:man rt))))
        (finally ((:cleanup rt)))))))

(deftest a-purge-that-leaves-an-orphan-retraction
  (testing "the retraction whose assertion was purged is restored, and the
            commits after it replay on top of it"
    (let [man (restores-exactly purge-leaving-an-orphan! :purged)]
      (is (= 1 (count (filter #(= :raw (:load %)) (:lines man))))
          "one commit restored as its indexes, the next replayed on it"))))

(deftest datoms-dated-outside-their-commits
  (testing "a value dated after its commit's max-tx"
    (restores-exactly dated-ahead! :ahead))
  (testing "a value dated tx0"
    (restores-exactly dated-at-tx0! :c)))

(deftest a-schema-changed-without-a-transaction
  (testing "the stored schema is restored, by a reset that carries it"
    (let [man (restores-exactly schema-without-a-transaction! :changed)]
      (is (every? #(nil? (:load %)) (:lines man)) "replayed, not loaded as indexes"))))

(deftest the-import-checks-every-commit-s-state
  (testing "an exporter that predicts wrongly (here: every commit continues
            its predecessor, none needs its indexes) writes a line that does
            not reproduce a commit; the import refuses it by its state digest"
    (with-redefs-fn {#'datahike.migrate/continues? (fn [& _] true)
                     #'datahike.migrate/needs-raw? (fn [& _] false)}
      (fn []
        (let [{:keys [ids error] :as rt} (round-trip reasserted-with-an-old-tx!)]
          (try
            (is (= :import/graph-state-mismatch (:error (ex-data error))))
            (is (= (:c4 ids) (:commit (ex-data error))))
            (finally ((:cleanup rt)))))))))
