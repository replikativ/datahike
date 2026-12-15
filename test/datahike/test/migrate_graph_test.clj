(ns datahike.test.migrate-graph-test
  "The commit-graph export (`export-graph`) and its replay (`import-db` on a
   graph dump), round-tripped within 0.8.

   One generated graph carries every shape the format has to describe, and
   each check compares the restore against the source:

     * every line END: all six indexes, datom for datom, ids included, plus
       `:max-tx` and `:max-eid`. Ids are kept per line in 0.8, so an exact
       comparison is the right one here (0.9 renumbers, section 3.4 of the
       format note);
     * the graph shape: each exported commit's parents in the restore are the
       mapped parents of the source commit, and the heads are the mapped heads;
     * the report: exactly the resets, dropped edges and skipped roots the
       scenario creates, and nothing else.

   Then the fallback rows of the \"what an export can carry\" table: a database
   that keeps no history, `:commit-graph? false` on export, and a store that
   keeps no commit records."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.gc-roots :as roots]
            [datahike.index.interface :as di]
            [datahike.migrate :as m]
            [datahike.migrate.graph :as mg]
            [datahike.versioning :as dv]
            [konserve.core :as k]))

;; ---------------------------------------------------------------------------
;; helpers

(def ^:private base-ms (.getTime #inst "2020-01-01T00:00:00.000-00:00"))

(defn- t [n] (java.util.Date. (long (+ base-ms (* n 60000)))))

(defn- tx! [conn n data]
  (d/transact conn {:tx-data data :tx-meta {:db/txInstant (t n)}}))

(defn- mem-cfg
  ([] (mem-cfg {}))
  ([extra] (merge {:store {:backend :memory :id (random-uuid)}
                   :keep-history? true :schema-flexibility :write}
                  extra)))

(defn- temp-dir []
  (str (java.nio.file.Files/createTempDirectory "dh-graph-" (make-array java.nio.file.attribute.FileAttribute 0))
       "/dump"))

(def ^:private index-keys [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet])

(defn snapshot
  "Everything the exact comparison compares: the six indexes' datoms with
   their ids, `:max-tx` and `:max-eid`."
  [db]
  (into {:max-tx (:max-tx db) :max-eid (:max-eid db)}
        (for [k index-keys :let [idx (get db k)] :when idx]
          [k (mapv (comp vec seq) (di/-all idx))])))

(defn- record [store cid] (k/get store cid nil {:sync? true}))

(defn- parents-of [store cid] (set (get-in (record store cid) [:meta :datahike/parents])))

(defn- restore! [dir cfg]
  (d/create-database cfg)
  (let [conn (d/connect cfg)]
    (try [conn (m/import-db conn dir)]
         (catch Exception e (d/release conn) (throw e)))))

(defn line-ends-equal
  "`{commit [:equal?]}`-style findings for every line end of `manifest`: nil
   when all are exact, else the first differing keys per commit."
  [src-store dst-store manifest commit-map]
  (into {}
        (for [{:keys [commits]} (:lines manifest)
              :let [end (peek commits)
                    s (snapshot (dv/commit-as-db src-store end))
                    new (get commit-map end)
                    r (when new (snapshot (dv/commit-as-db dst-store new)))]
              :when (not= s r)]
          [end (if r (vec (for [k (keys s) :when (not= (get s k) (get r k))] k)) :not-restored)])))

(defn shape-diffs
  "Commits whose restored parents are not the mapped source edges."
  [src-store dst-store manifest commit-map]
  (let [dropped (set (map (juxt :commit :parent)
                          (concat (get-in manifest [:report :dropped-parents])
                                  (get-in manifest [:report :missing-parents])
                                  (get-in manifest [:report :cut-cycles]))))]
    (vec (for [{:keys [id parents]} (:commits manifest)
               :let [edges (set (remove #(contains? dropped [id %]) (parents-of src-store id)))
                     want (set (map commit-map edges))
                     got (parents-of dst-store (get commit-map id))]
               :when (or (not= want got) (not= (set parents) edges))]
           {:commit id :want want :got got :manifest-parents parents :edges edges}))))

;; ---------------------------------------------------------------------------
;; the graph

(defn build-graph!
  "A source database with every shape the export describes. Returns the
   connection and the commit ids the expectations name."
  [cfg]
  (d/create-database cfg)
  (let [conn (d/connect cfg)
        cid #(dv/commit-id @%)
        ids (atom {:root (cid conn)})]
    (tx! conn 1 [{:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                  :db/unique :db.unique/identity}
                 {:db/ident :v :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                 {:db/ident :nh :db/valueType :db.type/long :db/cardinality :db.cardinality/one
                  :db/noHistory true}
                 {:db/ident :nhm :db/valueType :db.type/long :db/cardinality :db.cardinality/many
                  :db/noHistory true}
                 {:db/ident :tags :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}])
    (tx! conn 2 [{:k "a" :v 1 :nh 1 :nhm [1 2] :tags [:x]}])
    (swap! ids assoc :mid (cid conn))
    (tx! conn 3 [{:k "b" :v 2}])
    ;; a fork from mid-history, not from the head
    (dv/branch! conn (:mid @ids) :feature)
    (let [feature (d/connect (assoc cfg :branch :feature))]
      ;; :db/noHistory overwritten inside a line (card-one, and a card-many
      ;; value removed with no replacement) ...
      (tx! conn 4 [{:k "a" :v 10 :nh 2} [:db/retract [:k "a"] :nhm 1]])
      ;; ... and across the fork
      (tx! feature 5 [{:k "f" :v 5} {:db/id [:k "a"] :nh 3 :tags [:y]}])
      (tx! feature 6 [{:k "g"}])
      ;; an empty commit: no transaction, the parent's max-tx
      @(d/load-entities conn [])
      (swap! ids assoc :empty (cid conn))
      (dv/merge! conn #{:feature} [{:k "f" :v 50}] {:db/txInstant (t 7)})
      (swap! ids assoc :merge (cid conn))
      (tx! conn 8 [{:k "c"}])
      ;; a merge with one of its own ancestors: both parents pass the check
      (dv/merge! conn #{(:mid @ids)} [{:k "m"}] {:db/txInstant (t 9)})
      (swap! ids assoc :ancestor-merge (cid conn))
      ;; a purge on one branch after a fork: :keep still holds "b"
      (dv/branch! conn :db :keep)
      (tx! conn 10 [{:k "e"}])
      (tx! conn 11 [[:db.purge/entity [:k "b"]]])
      (swap! ids assoc :purge (cid conn))
      (tx! conn 12 [{:k "d"}])
      ;; force-branch! in the middle of a chain
      (dv/branch! conn :db :chain)
      (let [chain (d/connect (assoc cfg :branch :chain))]
        (tx! chain 13 [{:k "x1"}])
        (tx! chain 14 [{:k "x2"}])
        (let [before (cid chain)]
          (d/release chain)
          (dv/force-branch! @feature :chain #{before})
          (swap! ids assoc :forced (get-in (record (:store @conn) :chain) [:meta :datahike/commit-id]))))
      (let [chain (d/connect (assoc cfg :branch :chain))]
        (tx! chain 15 [{:k "x3"}])
        (tx! chain 16 [{:k "x4"}])
        (d/release chain))
      ;; a parent given as a branch keyword
      (dv/force-branch! @conn :kw #{:db})
      (swap! ids assoc :kw (get-in (record (:store @conn) :kw) [:meta :datahike/commit-id]))
      ;; a pinned commit no head reaches
      (dv/branch! conn :db :tmp)
      (let [tmp (d/connect (assoc cfg :branch :tmp))]
        (tx! tmp 17 [{:k "tmp"}])
        (swap! ids assoc :pinned (cid tmp)
               :pin-id (roots/pin! @tmp {:ttl-ms nil} {:sync? true}))
        (d/release tmp))
      (dv/delete-branch! conn :tmp)
      (d/release feature))
    [conn @ids]))

(defn expected-report [ids]
  {:fallback nil
   :dropped-parents [{:commit (:kw ids) :parent :db}]
   :missing-parents []
   :cut-cycles []
   :resets (sort-by (comp str :commit)
                    [{:commit (:purge ids) :reason :not-continuing}
                     {:commit (:forced ids) :reason :not-continuing}
                     {:commit (:kw ids) :reason :no-parents}])
   :ambiguous []
   :skipped-roots []
   :lossy-resets []
   :leftover-temp []})

(defn- by-id [manifest] (into {} (map (juxt :id identity)) (:commits manifest)))

(deftest graph-round-trip
  (let [cfg (mem-cfg)
        [conn ids] (build-graph! cfg)
        src (:store @conn)
        dir (temp-dir)
        man (m/export-graph conn dir)
        cfg2 (mem-cfg)
        [conn2 rep] (restore! dir cfg2)
        dst (:store @conn2)
        cm (:commit-map rep)
        commits (by-id man)]
    (try
      (testing "the manifest"
        (is (= mg/format-version (:datahike.migrate/format-version man)))
        (is (= :commit-graph (:datahike.migrate/dump-kind man)))
        (is (= #{:db :feature :keep :chain :kw} (set (keys (:heads man)))))
        (is (= [(:pinned ids)] (mapv :commit (:roots man))) "the pin is a root")
        (is (= (expected-report ids) (update (:report man) :resets #(sort-by (comp str :commit) %)))
            "exactly the resets and cuts the scenario creates")
        (is (= :root (:role (get commits (:root ids)))))
        (is (= :empty (:role (get commits (:empty ids)))))
        (is (= (:max-tx (get commits (:empty ids)))
               (:max-tx (get commits (first (parents-of src (:empty ids)))))))
        (is (= :merge (:role (get commits (:merge ids)))))
        (is (= (dv/commit-id (dv/commit-as-db src (:empty ids)))
               (first (:parents (get commits (:merge ids)))))
            "the merge's first parent is the branch it was transacted on")
        (is (= :merge (:role (get commits (:ancestor-merge ids)))))
        (is (not= (:mid ids) (first (:parents (get commits (:ancestor-merge ids)))))
            "a merge with an ancestor continues the larger max-tx")
        (is (= #{1 2 3 4 5} (set (:attribute-eids man))) "every attribute entity")
        (is (= (map :id (:commits man)) (distinct (map :id (:commits man)))))
        (let [pos (zipmap (map :id (:commits man)) (range))]
          (is (every? (fn [{:keys [id parents]}] (every? #(< (pos %) (pos id)) parents))
                      (:commits man))
              "commits are in topological order")))

      (testing "every line end is restored exactly"
        (is (= {} (line-ends-equal src dst man cm))))

      (testing "the graph has the source's shape"
        (is (= [] (shape-diffs src dst man cm)))
        (is (= (into {} (map (fn [[b c]] [b (get cm c)])) (:heads man)) (:heads rep)))
        (doseq [[b c] (:heads rep)]
          (is (= c (get-in (record dst b) [:meta :datahike/commit-id])) (str b " head")))
        (is (= #{:db :feature :keep :chain :kw} (set (dv/branches conn2)))
            "branch names restored, temporary branches gone")
        (is (= [(get cm (:pinned ids))] (mapv :new-commit (:roots rep)))
            "the pinned commit is replayed and reported for re-pinning"))

      (testing "the restored :db connection is live"
        (is (= (:max-tx (dv/commit-as-db src (get-in man [:heads :db]))) (:max-tx @conn2)))
        (tx! conn2 30 [{:k "after"}])
        (is (= 1 (count (d/q '[:find ?e :where [?e :k "after"]] @conn2)))))
      (finally
        (d/release conn2) (d/delete-database cfg2)
        (d/release conn) (d/delete-database cfg)))))

(defn- export-and-restore-findings
  "Export the scenario through `export!`, restore it, and return what the
   comparisons above find: an exception, or `{:ends .. :shape .. :report ..}`."
  [export! tamper!]
  (let [cfg (mem-cfg)
        [conn ids] (build-graph! cfg)
        dir (temp-dir)
        man (export! conn dir)
        _ (tamper! dir man ids)
        man (read-string (slurp (str dir "/manifest.edn")))
        cfg2 (mem-cfg)]
    (try
      (let [[conn2 rep] (try (restore! dir cfg2) (catch Exception e [nil e]))]
        (try
          (if (instance? Exception rep)
            {:exception (ex-message rep) :data (ex-data rep)}
            {:ends (line-ends-equal (:store @conn) (:store @conn2) man (:commit-map rep))
             :shape (shape-diffs (:store @conn) (:store @conn2) man (:commit-map rep))
             ;; nil when the report is the one the scenario creates
             :report (let [want (expected-report ids)
                           found (update (:report man) :resets #(sort-by (comp str :commit) %))]
                       (when (not= want found) {:expected want :found found}))})
          (finally (when conn2 (d/release conn2)))))
      (finally
        (d/delete-database cfg2)
        (d/release conn) (d/delete-database cfg)))))

(defn- caught? [{:keys [exception ends shape report]}]
  (boolean (or exception (seq ends) (seq shape) report)))

(deftest the-checks-have-teeth
  (testing "untampered, nothing is found: the complete findings, so a
            failure names its cause"
    (is (= {:ends {} :shape [] :report nil}
           (export-and-restore-findings m/export-graph (fn [& _])))))
  (testing "a wrong first parent for the merge (the other branch's head)"
    (is (caught? (export-and-restore-findings
                  m/export-graph
                  (fn [dir man ids]
                    (let [mc (some #(when (= (:merge ids) (:id %)) %) (:commits man))
                          [fp other] (:parents mc)
                          man (-> man
                                  (update :commits (partial mapv #(if (= (:merge ids) (:id %))
                                                                    (assoc % :parents [other fp])
                                                                    %)))
                                  (update :lines (partial mapv #(if (= (:merge ids) (first (:commits %)))
                                                                  (assoc % :start other)
                                                                  %))))]
                      (spit (str dir "/manifest.edn") (pr-str man))))))))
  (testing "the consistency check switched off: the purged line is replayed on its unpurged start"
    (is (caught? (with-redefs-fn {#'datahike.migrate/passing
                                  (fn [checks _ _] (vec (for [[p m] checks :when (:viable? m)] p)))}
                   #(export-and-restore-findings m/export-graph (fn [& _]))))))
  (testing "the replay records only the first parent of a merge (and of a reset's line)"
    (let [orig @#'datahike.migrate/replay-commit!]
      (is (caught? (with-redefs-fn {#'datahike.migrate/replay-commit!
                                    (fn [c r o s op] (orig c r (dissoc o :merge-parents) s op))}
                     #(export-and-restore-findings m/export-graph (fn [& _])))))))
  (testing "the noHistory removals dropped"
    (is (caught? (with-redefs-fn {#'datahike.migrate/write-removals! (fn [& _] nil)}
                   #(export-and-restore-findings m/export-graph (fn [& _])))))))

;; ---------------------------------------------------------------------------
;; the fallback rows

(defn- small-branches! [cfg]
  (d/create-database cfg)
  (let [conn (d/connect cfg)]
    (tx! conn 1 [{:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                  :db/unique :db.unique/identity}
                 {:db/ident :v :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])
    (tx! conn 2 [{:k "a" :v 1}])
    (dv/branch! conn :db :other)
    (let [o (d/connect (assoc cfg :branch :other))]
      (tx! o 3 [{:k "o" :v 3}])
      (tx! conn 4 [{:k "a" :v 2}])
      (d/release o))
    conn))

(defn- heads-equal [src dst man rep]
  (into {} (for [[b c] (:heads man)
                 :let [s (snapshot (dv/branch-as-db src b))
                       r (snapshot (dv/branch-as-db dst b))]
                 :when (not= s r)]
             [b (vec (for [k (keys s) :when (not= (get s k) (get r k))] k))])))

(deftest fallback-rows
  (doseq [[label cfg-extra export-opts reason history?]
          [["no history kept" {:keep-history? false} {} :no-history false]
           [":commit-graph? false on export" {} {:commit-graph? false} :not-requested true]
           ["a store without commit records" {:commit-graph? false} {} :no-commit-graph true]]]
    (testing label
      (let [cfg (mem-cfg cfg-extra)
            conn (small-branches! cfg)
            dir (temp-dir)
            man (m/export-graph conn dir export-opts)
            cfg2 (mem-cfg cfg-extra)
            [conn2 rep] (restore! dir cfg2)]
        (try
          (is (= reason (get-in man [:report :fallback])))
          (is (false? (:graph? man)))
          (is (= history? (:history? man)))
          (is (every? #(= :reset (:role %)) (:commits man)) "each head on its own")
          (is (every? #(= [] (:parents %)) (:commits man)))
          (is (= {} (heads-equal (:store @conn) (:store @conn2) man rep))
              "each branch's head restored exactly")
          (is (= #{:db :other} (set (dv/branches conn2))))
          (finally
            (d/release conn2) (d/delete-database cfg2)
            (d/release conn) (d/delete-database cfg)))))))

(deftest selected-branches
  (let [cfg (mem-cfg)
        conn (small-branches! cfg)
        dir (temp-dir)
        man (m/export-graph conn dir {:branches #{:other}})
        cfg2 (mem-cfg)
        [conn2 rep] (restore! dir cfg2)]
    (try
      (is (= #{:other} (set (keys (:heads man)))))
      (is (= {} (line-ends-equal (:store @conn) (:store @conn2) man (:commit-map rep))))
      (is (= #{:db :other} (set (dv/branches conn2)))
          ":db is the target's own; :other is restored with everything it descends from")
      (is (thrown-with-msg? Exception #"no such branch"
                            (m/export-graph conn (temp-dir) {:branches #{:nope}})))
      (finally
        (d/release conn2) (d/delete-database cfg2)
        (d/release conn) (d/delete-database cfg)))))

(deftest refusals
  (let [cfg (mem-cfg)
        conn (small-branches! cfg)
        dir (temp-dir)
        _ (m/export-graph conn dir)
        cfg2 (mem-cfg)]
    (d/create-database cfg2)
    (let [conn2 (d/connect cfg2)]
      (try
        (is (thrown-with-msg? Exception #"resume"
                              (m/import-db conn2 dir {:resume? true :eids :preserve})))
        (tx! conn2 1 [{:db/ident :z :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])
        (is (thrown-with-msg? Exception #"not empty" (m/import-db conn2 dir)))
        (is (thrown-with-msg? Exception #"not empty" (m/export-graph conn dir)))
        (finally
          (d/release conn2) (d/delete-database cfg2)
          (d/release conn) (d/delete-database cfg))))))
