(ns datahike.test.migrate-graph-dump-test
  "The commit-graph dump (`export-graph-dump`, `verify-graph-dump`).

   Every history below is checked by a REFERENCE FOLD that shares nothing with
   the exporter's difference path: it applies the dump to in-memory sets of
   five-tuples, one per commit, and compares each commit with a full scan of
   the source commit. The histories are the cases that broke the replay design
   of #1281."
  (:require [clojure.core.async :as async]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [datahike.api :as d]
            [datahike.constants :as c]
            [datahike.db]
            [datahike.gc :as gc]
            [datahike.gc-roots :as roots]
            [datahike.index.secondary :as sec]
            [datahike.index.secondary.scriptum]
            [datahike.migrate :as m]
            [datahike.migrate.cbor :as mcbor]
            [datahike.migrate.compress :as mz]
            [datahike.migrate.digest :as dig]
            [datahike.migrate.fs :as mfs]
            [datahike.migrate.graph-dump :as gd]
            [datahike.migrate.manifest :as mman]
            [datahike.schema-cache :as sc]
            [datahike.store :as ds]
            [datahike.versioning :as dv]
            [konserve.core :as k]
            [superv.async :refer [<?? S]]))

(def ^:private base-ms (.getTime #inst "2020-01-01T00:00:00.000-00:00"))
(defn- t [n] (java.util.Date. (long (+ base-ms (* n 60000)))))
(defn- tx! [conn n data] (d/transact conn {:tx-data data :tx-meta {:db/txInstant (t n)}}))
(defn- cid [conn] (dv/commit-id @conn))

(defn- mem-cfg [] {:store {:backend :memory :id (random-uuid)} :keep-history? true
                   :schema-flexibility :write})

(def ^:private temp-roots
  "The temp directories the running test created; removed after it."
  (atom []))

(defn- delete-tree! [path]
  (let [root (.toPath (io/file path))]
    (when (java.nio.file.Files/exists root (make-array java.nio.file.LinkOption 0))
      (with-open [s (java.nio.file.Files/walk root (make-array java.nio.file.FileVisitOption 0))]
        (doseq [^java.nio.file.Path p (reverse (vec (iterator-seq (.iterator s))))]
          (java.nio.file.Files/deleteIfExists p))))))

(use-fixtures :each
  (fn [f]
    (try (f)
         (finally
           (run! delete-tree! @temp-roots)
           (reset! temp-roots [])))))

(defn- temp-root!
  "A fresh directory under java.io.tmpdir, removed after the test."
  [prefix]
  (let [d (str (java.nio.file.Files/createTempDirectory prefix (make-array java.nio.file.attribute.FileAttribute 0)))]
    (swap! temp-roots conj d)
    d))

(defn- temp-dir [] (str (temp-root! "dh-graph-dump-") "/dump"))

(defn- export!
  "`export-graph-dump` that fails on a canonical retry: a test that is not
   about the retry must not need one."
  ([conn dir] (export! conn dir {}))
  ([conn dir opts] (m/export-graph-dump conn dir (merge {:on-canonical-retry :fail} opts))))

(defn- export-roots [conn]
  (filter #(= "export-graph-dump: the captured graph" (:note (val %)))
          (roots/roots (:store @conn) {:sync? true})))

(defmacro ^:private with-conn [[conn cfg-sym cfg] & body]
  `(let [~cfg-sym ~cfg
         _# (d/create-database ~cfg-sym)
         ~conn (d/connect ~cfg-sym)]
     (try ~@body (finally (d/release ~conn) (d/delete-database ~cfg-sym)))))

(defn- export-error [conn dir opts]
  (try (export! conn dir opts) nil (catch Exception e e)))

(defn- schema! [conn]
  (tx! conn 1 [{:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db/unique :db.unique/identity}
               {:db/ident :v :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
               {:db/ident :x :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
               {:db/ident :tags :db/valueType :db.type/string :db/cardinality :db.cardinality/many}
               {:db/ident :nh :db/valueType :db.type/long :db/cardinality :db.cardinality/one
                :db/noHistory true}]))

;; ---------------------------------------------------------------------------
;; the reference fold

(defn- tuples [s] (into #{} (map gd/datom-tuple) s))

(defn- source-state
  "The source commit `id` as sets of five-tuples, read by a full scan, or nil
   when the store no longer holds it."
  [conn manifest id]
  (let [store (:store @conn)
        db (or (dv/commit-as-db store id)
               (some (fn [[b h]] (when (= h id)
                                   (let [db (dv/branch-as-db store b)]
                                     (when (= id (dv/commit-id db)) db))))
                     (:heads manifest)))]
    (when db
      {:eavt (tuples (:eavt db))
       :temporal-eavt (when (:history? manifest) (tuples (:temporal-eavt db)))
       :max-tx (:max-tx db) :max-eid (:max-eid db)})))

(defn reference-fold
  "Apply the dump at `dir` to in-memory sets per commit and compare every
   commit with a full scan of its source. `{:commits n :mismatches [..]}`."
  [conn dir]
  (let [manifest (gd/read-manifest dir)
        open (atom {})
        cur (atom nil)
        out (atom {:commits 0 :mismatches []})
        apply-part (fn [state {:keys [index op datoms]}]
                     (update state index (fnil (if (= op :remove)
                                                 #(apply disj %1 %2)
                                                 into)
                                               #{})
                             datoms))]
    (gd/reduce-items
     dir manifest
     (fn [_ {:keys [t] :as item}]
       (case t
         :commit (let [{:keys [base full?]} item
                       b (when base (get @open base))]
                   (when (and base (nil? b))
                     (swap! out update :mismatches conj {:id (:id item) :reason :base-not-open}))
                   (reset! cur {:header item
                                :state (if full? {:eavt #{} :temporal-eavt #{}}
                                           (select-keys b [:eavt :temporal-eavt]))}))
         :datoms (swap! cur update :state apply-part item)
         (:secondary-only :secondary-only-lost) nil
         :end (let [{:keys [header state]} @cur
                    id (:id header)
                    src (source-state conn manifest id)]
                (swap! out update :commits inc)
                (when-not (and src
                               (= (:eavt src) (:eavt state))
                               (or (not (:history? manifest))
                                   (= (:temporal-eavt src) (:temporal-eavt state)))
                               (= (:max-tx src) (:max-tx header))
                               (= (:max-eid src) (:max-eid header)))
                  (swap! out update :mismatches conj
                         {:id id
                          :missing (when src (take 5 (remove (:eavt state) (:eavt src))))
                          :extra (when src (take 5 (remove (:eavt src) (:eavt state))))
                          :t-missing (when src (take 5 (remove (:temporal-eavt state) (:temporal-eavt src))))
                          :t-extra (when src (take 5 (remove (:temporal-eavt src) (:temporal-eavt state))))}))
                (doseq [p (cons (:base header) (:parents header)) :when p]
                  (when-let [s (get @open p)]
                    (if (> (:left s) 1)
                      (swap! open update-in [p :left] dec)
                      (swap! open dissoc p))))
                (when (pos? (:children header))
                  (swap! open assoc id (assoc state :left (:children header))))))
       nil)
     nil)
    @out))

(defn round-trip
  "Build a source with `build!` (conn, cfg -> map of named commit ids),
   export it and check it: the reference fold and the verifier, every entry."
  ([build!] (round-trip build! {}))
  ([build! {:keys [config export-opts]}]
   (let [cfg (merge (mem-cfg) config)
         _ (d/create-database cfg)
         conn (d/connect cfg)
         ids (build! conn cfg)
         dir (temp-dir)
         man (try (export! conn dir (or export-opts {}))
                  (catch Exception e e))]
     {:ids ids :conn conn :cfg cfg :dir dir
      :man (when-not (instance? Exception man) man)
      :error (when (instance? Exception man) man)
      :fold (when-not (instance? Exception man) (reference-fold conn dir))
      :verify (when-not (instance? Exception man) (m/verify-graph-dump conn dir {:verify-every 1}))
      :cleanup #(do (d/release conn) (d/delete-database cfg))})))

(defmacro ^:private with-round-trip [[sym & args] & body]
  `(let [~sym (round-trip ~@args)]
     (try ~@body (finally ((:cleanup ~sym))))))

(defn- exact?
  "The common assertions: the export succeeded, every commit folds to its
   source, the verifier agrees."
  [{:keys [error fold verify]}]
  (is (nil? error) (some-> error ex-message))
  (is (pos? (:commits fold 0)))
  (is (= [] (:mismatches fold)))
  (is (:ok? verify) (pr-str (select-keys verify [:first-mismatch :heads :unavailable])))
  (is (= :complete (:source-comparison verify)))
  (is (= (:commits fold) (:entries verify) (:compared verify) (:checked verify))))

(defn- entries
  "The commit headers of a dump, in order."
  [dir]
  (let [man (gd/read-manifest dir)]
    (gd/reduce-items dir man (fn [acc item] (if (= :commit (:t item)) (conj acc item) acc)) [])))

(defn- entry-of [dir id] (some #(when (= id (:id %)) %) (entries dir)))

(defn- all-datoms [dir]
  (let [man (gd/read-manifest dir)]
    (gd/reduce-items dir man (fn [acc item] (if (= :datoms (:t item)) (into acc (:datoms item)) acc)) [])))

;; ---------------------------------------------------------------------------
;; a plain graph

(defn- small-graph! [conn cfg]
  (schema! conn)
  (tx! conn 2 [{:k "a" :v 1}])
  (dv/branch! conn :main :side)
  (let [side (d/connect (assoc cfg :branch :side))]
    (tx! side 3 [{:k "s" :v 3}])
    (tx! conn 4 [{:k "a" :v 2}])
    (let [db-head (cid conn) side-head (cid side)]
      (dv/merge! conn #{side-head} [{:k "s" :v 3}] {:db/txInstant (t 5)})
      (d/release side)
      {:db-head db-head :side-head side-head :merge (cid conn)})))

(deftest a-small-graph
  (with-round-trip [rt small-graph!]
    (exact? rt)
    (let [{:keys [man dir ids]} rt
          merge (entry-of dir (:merge ids))]
      (is (= 3 (:datahike.migrate/format-version man)))
      (is (= #{:main :side} (set (keys (:heads man)))))
      (testing "the merge's base is the previous head of the branch it was written on"
        (is (= (:db-head ids) (:base merge)))
        (is (= :branch (:base-rule merge)))
        (is (= [(:side-head ids)] (:parents merge))))
      (testing "one root, written in full"
        (is (= 1 (count (:roots man))))
        (is (:full? (first (entries dir)))))
      (testing "0.8's import refuses it by name"
        (let [e (try (m/import-db (:conn rt) (:dir rt)) nil (catch Exception e e))]
          (is (= :import/unsupported-format-version (:error (ex-data e))))
          (is (re-find #"commit-graph dump" (ex-message e))))))))

;; ---------------------------------------------------------------------------
;; the cases that broke #1281

(deftest purge-then-re-assert
  (with-round-trip [rt (fn [conn _]
                         (schema! conn)
                         (tx! conn 2 [{:k "a" :v 1 :tags ["x" "y"]}])
                         (dv/branch! conn :main :side)
                         (tx! conn 3 [[:db/purge [:k "a"] :v 1] [:db/purge [:k "a"] :tags "x"]])
                         (tx! conn 4 [{:k "a" :v 1 :tags ["x"]}])
                         (tx! conn 5 [{:k "b"}])
                         {})]
    (exact? rt)))

(deftest history-purge-before
  (with-round-trip [rt (fn [conn _]
                         (schema! conn)
                         (tx! conn 2 [{:k "a" :v 1}])
                         (dv/branch! conn :main :side)
                         (tx! conn 3 [{:k "a" :v 2}])
                         (tx! conn 4 [{:k "b"}])
                         (tx! conn 5 [[:db.history.purge/before (t 3)]])
                         (tx! conn 6 [{:k "c"}])
                         {})]
    (exact? rt)))

(deftest bootstrap-datom-purged-under-attribute-refs
  (with-round-trip [rt (fn [conn _]
                         (d/transact conn [{:db/ident :label :db/valueType :db.type/string
                                            :db/cardinality :db.cardinality/one}])
                         (dv/branch! conn :main :side)
                         (d/transact conn [[:db.purge/attribute c/tx0 :db/txInstant]])
                         (d/transact conn [{:label "other"}])
                         {})
                    {:config {:attribute-refs? true}}]
    (exact? rt)
    (testing "the attribute is the stored id"
      (is (every? #(number? (second %)) (all-datoms (:dir rt)))))))

(deftest attribute-becomes-no-history
  (with-round-trip [rt (fn [conn _]
                         (schema! conn)
                         (tx! conn 2 [{:k "a" :x 1}])
                         (tx! conn 3 [{:k "a" :x 2}])
                         (dv/branch! conn :main :side)
                         (tx! conn 4 [{:db/id :x :db/noHistory true}])
                         (tx! conn 5 [{:k "a" :x 3}])
                         (tx! conn 6 [[:db/purge [:k "a"] :x 1]])
                         (tx! conn 7 [{:k "a" :nh 1}])
                         (tx! conn 8 [{:k "a" :nh 2}])
                         {})]
    (exact? rt)))

(deftest cardinality-changes
  (testing "many -> one, with the overwrite after the change"
    (with-round-trip [rt (fn [conn _]
                           (schema! conn)
                           (tx! conn 2 [{:k "a" :tags ["x" "y"]}])
                           (dv/branch! conn :main :side)
                           (tx! conn 3 [[:db/retract [:k "a"] :tags "y"]])
                           (tx! conn 4 [{:db/id :tags :db/cardinality :db.cardinality/one}])
                           (tx! conn 5 [{:k "a" :tags "z"}])
                           {})]
      (exact? rt)))
  (testing "one -> many"
    (with-round-trip [rt (fn [conn _]
                           (schema! conn)
                           (tx! conn 2 [{:k "a" :v 1}])
                           (tx! conn 3 [{:db/id :v :db/cardinality :db.cardinality/many}])
                           (tx! conn 4 [{:k "a" :v 2}])
                           (tx! conn 5 [[:db/retract [:k "a"] :v 1]])
                           {})]
      (exact? rt))))

(deftest force-branch-replacements
  (testing "a hand-edited value: a datom and the schema changed with no transaction"
    (with-round-trip [rt (fn [conn _]
                           (schema! conn)
                           (tx! conn 2 [{:k "a" :v 1}])
                           (let [p (cid conn)
                                 edited (-> (d/db-with @conn [{:k "b" :v 9}])
                                            (assoc-in [:schema :v :db/doc] "edited"))]
                             (dv/force-branch! edited :main #{p})
                             {:forced (cid conn)}))]
      (exact? rt)
      (is (:schema (entry-of (:dir rt) (get-in rt [:ids :forced])))
          "the entry carries the changed schema")))
  (testing "unrelated content: trees built from an empty database, sharing no node"
    (with-round-trip [rt (fn [conn _]
                           (schema! conn)
                           (tx! conn 2 [{:k "a" :v 1}])
                           (let [fresh (-> (datahike.db/empty-db nil (:config @conn) (:store @conn))
                                           (assoc :store (:store @conn) :meta (:meta @conn))
                                           (d/db-with [{:db/ident :k :db/valueType :db.type/string
                                                        :db/cardinality :db.cardinality/one
                                                        :db/unique :db.unique/identity}])
                                           (d/db-with (for [i (range 50)] {:k (str "o" i)})))]
                             (dv/force-branch! fresh :main #{(cid conn)})
                             {:forced (cid conn)}))]
      (exact? rt)
      (is (= 1 (count (:roots (:man rt))))))))

(deftest explicit-transaction-ids
  (with-round-trip [rt (fn [conn _]
                         (schema! conn)
                         (tx! conn 2 [{:k "a" :tags ["x"]}])
                         (dv/branch! conn :main :side)
                         (let [e (:db/id (d/entity @conn [:k "a"]))
                               t2 (:max-tx @conn)]
                           (tx! conn 3 [[:db/retract e :tags "x"]])
                           (tx! conn 4 [[:db/add e :tags "x" t2]])
                           ;; dated ahead: the id of a later transaction
                           (tx! conn 5 [[:db/add e :v 7 (+ 3 (long (:max-tx @conn)))]])
                           (tx! conn 6 [{:k "b"}])
                           {}))]
    (exact? rt)))

(deftest user-datom-at-tx0-on-a-system-entity
  (with-round-trip [rt (fn [conn _]
                         (d/transact conn [{:db/ident :label :db/valueType :db.type/string
                                            :db/cardinality :db.cardinality/one}])
                         (dv/branch! conn :main :side)
                         (d/transact conn [[:db/add 10 :label "custom" c/tx0]])
                         (d/transact conn [{:label "other"}])
                         {})
                    {:config {:attribute-refs? true}}]
    (exact? rt)))

(deftest empty-commits
  (with-round-trip [rt (fn [conn _]
                         (schema! conn)
                         (tx! conn 2 [{:k "a"}])
                         (let [p (cid conn)]
                           ;; the same value committed again: a commit that adds nothing
                           (dv/force-branch! @conn :main #{p})
                           {:p p :empty (cid conn)}))]
    (exact? rt)
    (let [{:keys [dir ids]} rt
          e (entry-of dir (:empty ids))]
      (is (= (:p ids) (:base e)))
      (is (not (:full? e)))
      (is (nil? (:schema e)) "no schema when it did not change"))))

(deftest merge-content-from-the-non-base-parent
  (with-round-trip [rt (fn [conn cfg]
                         (schema! conn)
                         (tx! conn 2 [{:k "a" :v 1}])
                         (dv/branch! conn :main :side)
                         (let [side (d/connect (assoc cfg :branch :side))]
                           (dotimes [i 4] (tx! side (+ 3 i) [{:k (str "s" i) :v i}]))
                           (let [db-head (cid conn) side-head (cid side)]
                             ;; the merge commit on :main holds :side's value
                             (dv/force-branch! @side :main #{db-head side-head})
                             (d/release side)
                             {:db-head db-head :side-head side-head})))]
    (exact? rt)
    (let [m (some #(when (= 2 (count (cons (:base %) (:parents %)))) %) (entries (:dir rt)))]
      (is (= (get-in rt [:ids :db-head]) (:base m)) "the base is :main's previous head, by the branch rule")
      (is (= :branch (:base-rule m))))))

(deftest repeated-merges-between-two-branches
  (with-round-trip [rt (fn [conn cfg]
                         (schema! conn)
                         (tx! conn 2 [{:k "a" :v 1}])
                         (dv/branch! conn :main :side)
                         (let [side (d/connect (assoc cfg :branch :side))]
                           (dotimes [i 3]
                             (tx! side (+ 10 (* 4 i)) [{:k (str "s" i) :v i}])
                             (dv/merge! conn #{(cid side)} [{:k (str "s" i) :v i}] {:db/txInstant (t (+ 11 (* 4 i)))})
                             (tx! conn (+ 12 (* 4 i)) [{:k "a" :v (+ 100 i)}])
                             (dv/merge! side #{(cid conn)} [{:k "a" :v (+ 100 i)}] {:db/txInstant (t (+ 13 (* 4 i)))}))
                           (d/release side)
                           {}))]
    (exact? rt)))

(deftest deleted-and-recreated-branch
  (with-round-trip [rt (fn [conn cfg]
                         (schema! conn)
                         (tx! conn 2 [{:k "a"}])
                         (dv/branch! conn :main :tmp)
                         (let [tmp (d/connect (assoc cfg :branch :tmp))]
                           (tx! tmp 3 [{:k "old"}])
                           (d/release tmp))
                         (dv/delete-branch! conn :tmp)
                         (tx! conn 4 [{:k "b"}])
                         (dv/branch! conn :main :tmp)
                         (let [tmp (d/connect (assoc cfg :branch :tmp))]
                           (tx! tmp 5 [{:k "new"}])
                           (d/release tmp))
                         {})]
    (exact? rt)
    (is (= #{:main :tmp} (set (keys (:heads (:man rt))))))))

(deftest several-names-on-one-commit
  (with-round-trip [rt (fn [conn _]
                         (schema! conn)
                         (tx! conn 2 [{:k "a"}])
                         (dv/branch! conn :main :alias)
                         {})]
    (exact? rt)
    (let [{:keys [man]} rt]
      (is (= (get-in man [:heads :main]) (get-in man [:heads :alias])))
      (is (= 1 (count (filter #(= (get-in man [:heads :main]) (:id %)) (entries (:dir rt)))))
          "one entry for the commit both names point at"))))

(deftest no-commit-graph
  (with-round-trip [rt (fn [conn _]
                         (schema! conn)
                         (tx! conn 2 [{:k "a" :v 1}])
                         (dv/branch! conn :main :side)
                         (tx! conn 3 [{:k "a" :v 2}])
                         {})
                    {:config {:commit-graph? false}}]
    (exact? rt)
    (let [{:keys [man]} rt]
      (is (false? (:commit-graph? man)))
      (is (= 2 (count (:roots man))) "each head a root")
      (is (every? #(= :no-commit-graph (:reason %)) (get-in man [:report :cut-edges])))
      (is (every? :full? (entries (:dir rt)))))))

(deftest no-history
  (with-round-trip [rt (fn [conn _]
                         (schema! conn)
                         (tx! conn 2 [{:k "a" :v 1}])
                         (dv/branch! conn :main :side)
                         (tx! conn 3 [{:k "a" :v 2}])
                         (tx! conn 4 [[:db/retractEntity [:k "a"]]])
                         {})
                    {:config {:keep-history? false}}]
    (exact? rt)
    (is (false? (:history? (:man rt))))
    (is (not-any? #(= :temporal-eavt (:index %))
                  (gd/reduce-items (:dir rt) (gd/read-manifest (:dir rt)) conj [])))))

(deftest attribute-refs
  (with-round-trip [rt (fn [conn cfg]
                         (schema! conn)
                         (tx! conn 2 [{:k "a" :v 1 :tags ["x"]}])
                         (dv/branch! conn :main :side)
                         (let [side (d/connect (assoc cfg :branch :side))]
                           (tx! side 3 [{:db/ident :renamed-v :db/id :v}])
                           (tx! side 4 [{:k "a" :renamed-v 5}])
                           (tx! conn 5 [{:k "a" :v 3}])
                           (dv/merge! conn #{(cid side)} [] {:db/txInstant (t 6)})
                           (d/release side))
                         {})
                    {:config {:attribute-refs? true}}]
    (exact? rt)))

(deftest a-branch-name-edn-cannot-carry
  (doseq [b [(keyword "feature,") (keyword (str "feature" (char 0xD800)))]]
    (testing (pr-str b)
      (let [{:keys [error dir cleanup]} (round-trip (fn [conn _]
                                                      (schema! conn)
                                                      (tx! conn 2 [{:k "a"}])
                                                      (dv/branch! conn :main b)
                                                      {}))]
        (try
          (is (= :export/graph-unprintable-branch (:error (ex-data error))))
          (is (= [b] (:names (ex-data error))))
          (is (not (.exists (io/file dir "manifest.edn"))))
          (finally (cleanup)))))))

;; ---------------------------------------------------------------------------
;; graph bookkeeping: pins, keyword, missing and cyclic parents

(defn- write-commit!
  "Store a copy of commit `from`'s record under a new id with `parents`, and
   point `branch` at it."
  [store from parents branch]
  (let [rec (k/get store from nil {:sync? true})
        id (random-uuid)
        rec (-> rec
                (assoc-in [:meta :datahike/commit-id] id)
                (assoc-in [:meta :datahike/parents] parents)
                (assoc-in [:config :branch] branch))]
    (k/assoc store id rec {:sync? true})
    (when branch
      (k/assoc store branch rec {:sync? true})
      (k/update store :branches #(conj % branch) {:sync? true}))
    id))

(defn- pins-graph! [conn _]
  (schema! conn)
  (tx! conn 2 [{:k "a"}])
  (let [pinned (cid conn)
        pin (<?? S (roots/pin! @conn))]
    (tx! conn 3 [{:k "b"}])
    ;; force-branch! stores the parents it is given
    (dv/force-branch! @conn :main #{:side (cid conn)})
    (let [store (:store @conn)
          ghost (random-uuid)
          orphan (write-commit! store (cid conn) #{(cid conn) ghost} :orphan)]
      {:pinned pinned :pin pin :ghost ghost :orphan orphan})))

(deftest pins-keyword-and-missing-parents
  (with-round-trip [rt pins-graph!]
    (exact? rt)
    (let [{:keys [man ids]} rt
          cut (get-in man [:report :cut-edges])]
      (is (= [(:pinned ids)] (map :commit (:pins man))))
      (is (some #(and (= :keyword (:reason %)) (= :side (:parent %))) cut))
      (is (some #(and (= :missing (:reason %)) (= (:ghost ids) (:parent %))) cut))
      (is (= 2 (:cut-edge-count (:report man)))))))

(deftest a-cycle-fails-the-export
  (let [cfg (mem-cfg)
        _ (d/create-database cfg)
        conn (d/connect cfg)]
    (try
      (schema! conn)
      (tx! conn 2 [{:k "a"}])
      (let [store (:store @conn)
            a (random-uuid) b (random-uuid)
            rec (k/get store (cid conn) nil {:sync? true})]
        (k/assoc store a (-> rec (assoc-in [:meta :datahike/commit-id] a)
                             (assoc-in [:meta :datahike/parents] #{b})) {:sync? true})
        (k/assoc store b (-> rec (assoc-in [:meta :datahike/commit-id] b)
                             (assoc-in [:meta :datahike/parents] #{a})) {:sync? true})
        (k/assoc store :loop (-> rec (assoc-in [:meta :datahike/commit-id] a)
                                 (assoc-in [:meta :datahike/parents] #{b})) {:sync? true})
        (k/update store :branches #(conj % :loop) {:sync? true})
        (let [dir (temp-dir)
              e (try (export! conn dir) nil (catch Exception e e))]
          (is (= :export/graph-cycle (:error (ex-data e))))
          (is (= #{a b} (set (:commits (ex-data e)))))
          (is (not (.exists (io/file dir "manifest.edn"))))))
      (finally (d/release conn) (d/delete-database cfg)))))

(deftest a-moved-head-fails-the-export
  (let [cfg (mem-cfg)
        _ (d/create-database cfg)
        conn (d/connect cfg)]
    (try
      (schema! conn)
      (tx! conn 2 [{:k "a"}])
      (let [dir (temp-dir)
            moved? (atom false)
            e (try (export! conn dir
                            {:progress-fn (fn [{:keys [phase]}]
                                            (when (and (= :commit phase) (not @moved?))
                                              (reset! moved? true)
                                              (tx! conn 3 [{:k "b"}])))})
                   nil
                   (catch Exception e e))]
        (is (= :export/graph-head-moved (:error (ex-data e))))
        (is (not (.exists (io/file dir "manifest.edn")))))
      (finally (d/release conn) (d/delete-database cfg)))))

(deftest a-cutoff-collection-fails-the-export
  (let [cfg (mem-cfg)
        _ (d/create-database cfg)
        conn (d/connect cfg)]
    (try
      (schema! conn)
      (tx! conn 2 [{:k "a"}])
      (let [dir (temp-dir)
            ran? (atom false)
            e (try (export! conn dir
                            {:progress-fn (fn [{:keys [phase]}]
                                            (when (and (= :commit phase) (not @ran?))
                                              (reset! ran? true)
                                              (try (<?? S (gc/gc-storage! @conn (java.util.Date. 1000)))
                                                               ;; a memory store refuses the mark;
                                                               ;; the collection has started all the same
                                                   (catch Exception _ nil))))})
                   nil
                   (catch Exception e e))]
        (is (= :export/graph-cutoff-collection (:error (ex-data e))) (pr-str (ex-data e)))
        (is (not (.exists (io/file dir "manifest.edn")))))
      (finally (d/release conn) (d/delete-database cfg)))))

(deftest the-roots-are-released
  (with-round-trip [rt small-graph!]
    (exact? rt)
    (is (empty? (filter #(= "export-graph-dump: the captured graph" (:note (val %)))
                        (roots/roots (:store @(:conn rt)) {:sync? true}))))))

;; ---------------------------------------------------------------------------
;; the checks have teeth

(defn- rewrite-chunk!
  "Replace the items of the dump's only chunk by `(f items)` and re-sign the
   manifest, so the chunk hash no longer protects it."
  [dir f]
  (let [man (gd/read-manifest dir)
        [{:keys [file]}] (:chunks man)
        items (f (gd/reduce-items dir man conj []))
        encs (mapv mcbor/encode-record items)
        raw (mcbor/concat-records encs)
        p (str dir "/" file)]
    (with-open [o (io/output-stream p)] (.write o ^bytes (mz/compress-bytes (:compression man) raw)))
    (spit (str dir "/manifest.edn")
          (pr-str (assoc man :chunks [(assoc (first (:chunks man)) :count (count items)
                                             :sha256 (dig/sha256-hex raw))])))))

(defn- commit-spans
  "The items of each entry, in order."
  [items]
  (->> items
       (reduce (fn [acc it] (if (= :commit (:t it)) (conj acc [it]) (conj (pop acc) (conj (peek acc) it))))
               [])))

(defn- parse-acc [{:keys [xor sum count]}]
  {:xor (.longValue (BigInteger. ^String xor 16)) :sum (.longValue (BigInteger. ^String sum 16)) :count count})

(defn- restate-flipped
  "Change one string value in the last entry's additions and restate that
   entry's digest to match: a forgery the fold cannot see."
  [items]
  (let [spans (commit-spans items)
        span (peek spans)
        pi (first (keep-indexed (fn [i it] (when (and (= :datoms (:t it)) (= :add (:op it))
                                                      (some #(string? (nth % 2)) (:datoms it)))
                                             i))
                                span))
        part (nth span pi)
        di (first (keep-indexed (fn [i d] (when (string? (nth d 2)) i)) (:datoms part)))
        good (get-in part [:datoms di])
        bad (update good 2 str "!")
        end (peek span)
        index (:index part)
        acc (-> (parse-acc (get-in end [:digest index]))
                (dig/subtract (gd/add-tuple (dig/accumulator) good))
                (dig/combine (gd/add-tuple (dig/accumulator) bad)))
        span' (-> span
                  (assoc-in [pi :datoms di] bad)
                  (assoc-in [(dec (count span)) :digest index] (dig/finalize acc)))]
    (vec (apply concat (conj (pop spans) span')))))

(deftest tampering-is-caught
  (testing "a changed byte without a re-signed manifest: the chunk hash"
    (with-round-trip [rt small-graph!]
      (let [{:keys [dir conn]} rt
            man (gd/read-manifest dir)
            f (io/file dir (:file (first (:chunks man))))
            raw (mz/decompress-bytes :gzip (java.nio.file.Files/readAllBytes (.toPath f)))]
        (aset-byte raw 100 (unchecked-byte (inc (aget raw 100))))
        (with-open [o (io/output-stream f)] (.write o ^bytes (mz/compress-bytes :gzip raw)))
        (is (= :chunk (get-in (m/verify-graph-dump conn dir {:verify-every 1}) [:first-mismatch :reason]))))))
  (testing "one datom flipped, the manifest re-signed: the fold"
    (with-round-trip [rt small-graph!]
      (let [{:keys [dir conn]} rt
            flipped (atom false)]
        (rewrite-chunk! dir (fn [items]
                              (mapv (fn [it]
                                      (if-let [i (and (= :datoms (:t it)) (not @flipped)
                                                      (first (keep-indexed #(when (string? (nth %2 2)) %1) (:datoms it))))]
                                        (do (reset! flipped true)
                                            (update-in it [:datoms i 2] str "!"))
                                        it))
                                    items)))
        (let [r (m/verify-graph-dump conn dir {:verify-every 1})]
          (is (not (:ok? r)))
          (is (= :fold (get-in r [:first-mismatch :reason]))))
        (is (seq (:mismatches (reference-fold conn dir))) "the reference fold sees it too"))))
  (testing "one datom flipped and its entry's digest restated: the source scan"
    (with-round-trip [rt small-graph!]
      (let [{:keys [dir conn]} rt]
        (rewrite-chunk! dir restate-flipped)
        (let [r (m/verify-graph-dump conn dir {:verify-every 1})]
          (is (not (:ok? r)))
          (is (= :source (get-in r [:first-mismatch :reason])) (pr-str (:first-mismatch r)))))))
  (testing "one entry dropped"
    (with-round-trip [rt small-graph!]
      (let [{:keys [dir conn]} rt]
        (rewrite-chunk! dir (fn [items]
                              (let [spans (commit-spans items)]
                                (vec (apply concat (concat (subvec spans 0 2) (subvec spans 3)))))))
        (let [r (m/verify-graph-dump conn dir {:verify-every 1})]
          (is (not (:ok? r)))
          (is (#{:base-not-open :parent-not-open} (get-in r [:first-mismatch :reason])))))))
  (testing "two entries swapped"
    (with-round-trip [rt small-graph!]
      (let [{:keys [dir conn]} rt]
        (rewrite-chunk! dir (fn [items]
                              (let [spans (commit-spans items)]
                                (vec (apply concat (-> spans (assoc 1 (spans 2)) (assoc 2 (spans 1))))))))
        (let [r (m/verify-graph-dump conn dir {:verify-every 1})]
          (is (not (:ok? r)))
          (is (#{:base-not-open :parent-not-open} (get-in r [:first-mismatch :reason]))))))))

(deftest a-missed-pair-is-caught-by-the-node-digest
  (testing "a missed addition in one commit and its missed removal in the
            next cancel in the running digest; the per-commit digest of the
            commit's own nodes catches the first"
    (let [cfg (mem-cfg)
          _ (d/create-database cfg)
          conn (d/connect cfg)]
      (try
        (schema! conn)
        (tx! conn 2 [{:k "a"}])
        (tx! conn 3 [{:k "a" :x 42}])
        (let [added-at (cid conn)]
          (tx! conn 4 [[:db/retract [:k "a"] :x 42]])
          (let [x42? (fn [d] (= 42 (:v d)))
                lossy (fn [real] (fn [a b] (-> (real a b)
                                               (update :added #(vec (remove x42? %)))
                                               (update :removed #(vec (remove x42? %))))))
                run (fn [] (let [dir (temp-dir)]
                             (try [(m/export-graph-dump conn dir) dir] (catch Exception e [e dir]))))]
            (testing "a lossy tree difference is retried by the canonical scan, which is exact"
              (binding [gd/diff-sets (lossy gd/diff-sets)]
                (let [[man dir] (run)]
                  (is (map? man) (some-> man ex-message))
                  (is (= 2 (get-in man [:report :canonical-retries])))
                  (is (= [] (:mismatches (reference-fold conn dir)))))))
            (testing "when the canonical scan misses it too, the commit fails"
              (binding [gd/diff-sets (lossy gd/diff-sets)
                        gd/canonical-diff (lossy gd/canonical-diff)]
                (let [[e dir] (run)]
                  (is (= :export/graph-digest-mismatch (:error (ex-data e))))
                  (is (= added-at (:commit (ex-data e))) "caught at the commit that added it")
                  (is (not (.exists (io/file dir "manifest.edn")))))))
            (testing "the head's own state is right, so a scan at the head alone passes"
              (is (= (gd/scan-digest (:eavt @conn))
                     (gd/node-digest (:eavt @conn) (#'gd/node-cache 100)))))))
        (finally (d/release conn) (d/delete-database cfg))))))

;; ---------------------------------------------------------------------------
;; :db.secondary/only values (review item 1)

(defn- secondary-only-store!
  "A file store with secondary-only `:doc/body` (and with `notes?` a second
   one, `:doc/note`, on a second index) and three commits writing them."
  ([commit-graph?] (secondary-only-store! commit-graph? {}))
  ([commit-graph? {:keys [notes? config]}]
   (let [cfg (merge {:store {:backend :file :path (str (temp-root! "dh-gd-sec-store-") "/db") :id (random-uuid)}
                     :keep-history? true :schema-flexibility :write :commit-graph? commit-graph?}
                    config)
         _ (d/create-database cfg)
         conn (d/connect cfg)]
     (d/transact conn (cond-> [{:db/ident :doc/title :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                                :db/unique :db.unique/identity}
                               {:db/ident :doc/body :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                                :db.secondary/only true}]
                        notes? (conj {:db/ident :doc/note :db/valueType :db.type/string
                                      :db/cardinality :db.cardinality/one :db.secondary/only true})))
     (d/transact conn (cond-> [{:db/ident :idx/ft :db.secondary/type :scriptum :db.secondary/attrs [:doc/body]
                                :db.secondary/config {:path (temp-root! "dh-gd-sec-")}}]
                        notes? (conj {:db/ident :idx/notes :db.secondary/type :scriptum
                                      :db.secondary/attrs [:doc/note]
                                      :db.secondary/config {:path (temp-root! "dh-gd-sec-")}})))
     (Thread/sleep 400)
     (d/transact conn [(cond-> {:doc/title "a" :doc/body "first body"} notes? (assoc :doc/note "note a"))])
     (d/transact conn [{:doc/title "a" :doc/body "second body"}])
     (d/transact conn [(cond-> {:doc/title "b" :doc/body "other body"} notes? (assoc :doc/note "note b"))])
     (Thread/sleep 400)
     [conn cfg])))

(defn- secondary-values [dir]
  (gd/reduce-items dir (gd/read-manifest dir)
                   (fn [acc i] (if (= :secondary-only (:t i)) (into acc (map second) (:values i)) acc))
                   #{}))

(deftest secondary-only-values
  (testing "each commit carries the values it made current, read from its own generation"
    (let [[conn cfg] (secondary-only-store! true)
          dir (temp-dir)]
      (try
        (let [man (export! conn dir)]
          (is (= #{"first body" "second body" "other body"} (secondary-values dir)))
          (is (= 0 (get-in man [:report :secondary-only-unexported-count])))
          (is (= [] (:mismatches (reference-fold conn dir))))
          (is (:ok? (m/verify-graph-dump conn dir {:verify-every 1}))))
        (finally (d/release conn) (d/delete-database cfg)))))
  (testing "a value superseded before the only exported commit is reported, not exported"
    (let [[conn cfg] (secondary-only-store! false)
          dir (temp-dir)]
      (try
        (let [man (export! conn dir)
              un (get-in man [:report :secondary-only-unexported])]
          (is (= #{"second body" "other body"} (secondary-values dir)))
          (is (= 1 (get-in man [:report :secondary-only-unexported-count])))
          (is (= [:superseded] (map :reason un)))
          (is (= :doc/body (:attribute (first un)))))
        (finally (d/release conn) (d/delete-database cfg))))))

(deftest secondary-only-values-are-verified
  (testing "a value changed and its chunk re-signed: the recomputed hash"
    (let [[conn cfg] (secondary-only-store! true)
          dir (temp-dir)]
      (try
        (export! conn dir)
        (rewrite-chunk! dir (fn [items] (mapv #(if (= :secondary-only (:t %)) (update-in % [:values 0 1] str "!") %)
                                              items)))
        (is (= :secondary-only-hash
               (get-in (m/verify-graph-dump conn dir {:verify-every 1}) [:first-mismatch :reason])))
        (finally (d/release conn) (d/delete-database cfg)))))
  (testing "a value dropped: the hashes the entry's datoms require"
    (let [[conn cfg] (secondary-only-store! true)
          dir (temp-dir)]
      (try
        (export! conn dir)
        (rewrite-chunk! dir (fn [items] (vec (remove #(= :secondary-only (:t %)) items))))
        (is (= :secondary-only-missing
               (get-in (m/verify-graph-dump conn dir {:verify-every 1}) [:first-mismatch :reason])))
        (finally (d/release conn) (d/delete-database cfg)))))
  (testing "a read that fails is a failure, never a value"
    (let [[conn cfg] (secondary-only-store! true)
          dir (temp-dir)]
      (try
        (let [e (with-redefs [gd/attribute-reader
                              (fn [_ _] {:read (fn [_ _ _] (throw (ex-info "read failed" {:type :io})))})]
                  (export-error conn dir {}))]
          (is (= :export/graph-secondary-read-failed (:error (ex-data e))))
          (is (not (.exists (io/file dir "manifest.edn")))))
        (finally (d/release conn) (d/delete-database cfg)))))
  (testing "a value the index cannot recover, or one whose hash does not match,
            is reported as lost, and the verifier accepts the report"
    (doseq [[reader reason] [[(fn [_ _] {:read (fn [_ _ _] ::gd/not-held)}) :not-held]
                             [(fn [_ _] {:read (fn [_ _ _] ::gd/not-addressable)}) :not-addressable]
                             [(fn [_ _] {:read (fn [_ _ _] "not the value")}) :hash-mismatch]]]
      (let [[conn cfg] (secondary-only-store! true)
            dir (temp-dir)]
        (try
          (let [man (with-redefs [gd/attribute-reader reader]
                      (export! conn dir))]
            (is (= 3 (get-in man [:report :secondary-only-unexported-count])))
            (is (= #{reason} (set (map :reason (get-in man [:report :secondary-only-unexported])))))
            (is (= #{} (secondary-values dir)))
            (is (:ok? (m/verify-graph-dump conn dir {:verify-every 1}))))
          (finally (d/release conn) (d/delete-database cfg)))))))

(deftest reports-of-superseded-values-are-verified
  (let [reason (fn [conn dir] (get-in (m/verify-graph-dump conn dir {:verify-every 1}) [:first-mismatch :reason]))
        report! (fn [dir f]
                  (let [file (io/file dir "manifest.edn")]
                    (spit file (pr-str (update (gd/read-manifest dir) :report f)))))]
    (testing "a value that an earlier entry carries is not lost"
      (let [[conn cfg] (secondary-only-store! true)
            dir (temp-dir)]
        (try
          (export! conn dir)
          (let [superseded (gd/reduce-items dir (gd/read-manifest dir)
                                            (fn [acc i]
                                              (if (and (= :datoms (:t i)) (= :temporal-eavt (:index i)))
                                                (into acc (keep (fn [[e a v _ added]]
                                                                  (when (and added (= :doc/body a)) [(:id i) [e a v]])))
                                                      (:datoms i))
                                                acc))
                                            [])
                [id eah] (first superseded)]
            (is (= 1 (count superseded)))
            (rewrite-chunk! dir (fn [items]
                                  (vec (mapcat #(if (and (= :end (:t %)) (= id (:id %)))
                                                  [{:t :secondary-only-lost :id id :items [(conj eah :superseded)]} %]
                                                  [%])
                                               items))))
            (report! dir #(assoc % :secondary-only-unexported-count 1
                                 :secondary-only-unexported [{:reason :superseded}]))
            (is (= :secondary-only-loss-unmatched (reason conn dir))))
          (finally (d/release conn) (d/delete-database cfg)))))
    (testing "a value no entry carries is reported"
      (let [[conn cfg] (secondary-only-store! false)
            dir (temp-dir)]
        (try
          (export! conn dir)
          (rewrite-chunk! dir (fn [items] (vec (remove #(= :secondary-only-lost (:t %)) items))))
          (report! dir #(assoc % :secondary-only-unexported-count 0 :secondary-only-unexported []))
          (is (= :secondary-only-loss-unmatched (reason conn dir)))
          (finally (d/release conn) (d/delete-database cfg)))))))

(deftest secondary-only-values-stream-in-batches
  (let [[conn cfg] (secondary-only-store! true)
        dir (temp-dir)]
    (try
      (d/transact conn (vec (for [i (range 7)] {:doc/title (str "t" i) :doc/body (str "body " i)})))
      (Thread/sleep 400)
      (export! conn dir {:secondary-part-size 2})
      (let [items (gd/reduce-items dir (gd/read-manifest dir)
                                   (fn [acc i] (if (= :secondary-only (:t i)) (conj acc i) acc)) [])]
        (is (every? #(<= 1 (count (:values %)) 2) items))
        (is (= 10 (count (mapcat :values items)))))
      (is (:ok? (m/verify-graph-dump conn dir {:verify-every 1})))
      (finally (d/release conn) (d/delete-database cfg)))))

;; ---------------------------------------------------------------------------
;; refusals before anything is read or written

(deftest invalid-options-are-refused-first
  (with-conn [conn _ (mem-cfg)]
    (schema! conn)
    (doseq [[k v] [[:part-size 0] [:secondary-part-size -1] [:chunk-bytes 0]
                   [:node-cache-size 1.5] [:verify-every 0] [:progress-fn 7]]]
      (testing (pr-str k v)
        (let [dir (temp-dir)
              e (export-error conn dir {k v})]
          (is (= :export/graph-invalid-option (:error (ex-data e))))
          (is (= k (:option (ex-data e))))
          (is (not (.exists (io/file dir))) "nothing was created"))))
    (is (= :verify/invalid-option
           (:error (ex-data (try (m/verify-graph-dump conn (temp-dir) {:verify-every 0})
                                 (catch Exception e e))))))
    (is (empty? (export-roots conn)))))

(deftest an-empty-branch-registry-is-refused
  (with-conn [conn _ (mem-cfg)]
    (schema! conn)
    (tx! conn 2 [{:k "a"}])
    (let [store (:store @conn)
          good (temp-dir)
          _ (export! conn good)
          branches (k/get store :branches nil {:sync? true})]
      (try
        (doseq [empty-registry [#{} nil]]
          (if (nil? empty-registry)
            (k/dissoc store :branches {:sync? true})
            (k/assoc store :branches empty-registry {:sync? true}))
          (testing (str "export, registry " (pr-str empty-registry))
            (let [dir (temp-dir)
                  e (export-error conn dir {})]
              (is (= :export/graph-branches-unreadable (:error (ex-data e))))
              (is (not (.exists (io/file dir "manifest.edn"))))))
          (testing (str "verify, registry " (pr-str empty-registry))
            (is (= :verify/source-branches-unreadable
                   (:error (ex-data (try (m/verify-graph-dump conn good {}) (catch Exception e e))))))))
        (finally (k/assoc store :branches branches {:sync? true}))))))

(deftest a-running-cutoff-collection-refuses-the-export
  (testing "a collection with a cutoff, started through gc-storage! and held
            after it registered, refuses the export; once its channel has
            delivered, the export runs"
    (with-conn [conn cfg (mem-cfg)]
      (schema! conn)
      (let [sid (ds/canonical-store-id (:store @conn) (:store cfg))
            dir (temp-dir)
            entered (promise)
            release (promise)
            forget sc/forget-schema-meta-durable!]
        (with-redefs [sc/forget-schema-meta-durable! (fn [& args]
                                                       (deliver entered true)
                                                       (deref release 30000 nil)
                                                       (apply forget args))]
          (let [ch (gc/gc-storage! @conn (java.util.Date. 1000))]
            (try
              (is (deref entered 10000 false) "the collection started")
              (is (= 1 (:active (gc/cutoff-collections sid))))
              (let [e (export-error conn dir {})]
                (is (= :export/graph-cutoff-collection (:error (ex-data e))))
                (is (re-find #"is running" (ex-message e)))
                (is (not (.exists (io/file dir)))))
              (finally
                (deliver release true)
                ;; a memory store refuses the mark; deregistration happens
                ;; whatever the collection delivers
                (async/<!! ch)))))
        (is (= 0 (:active (gc/cutoff-collections sid))))
        (is (map? (export! conn dir)) "exports once it has ended")))))

(deftest root-acquisition-fails-closed
  (with-conn [conn _ (mem-cfg)]
    (schema! conn)
    (tx! conn 2 [{:k "a"}])
    (testing "a root that cannot be registered fails the export before the walk"
      (let [dir (temp-dir)
            e (with-redefs [roots/root! (fn [& _] (throw (ex-info "registry write failed" {})))]
                (export-error conn dir {}))]
        (is (= :export/graph-root-failed (:error (ex-data e))))
        (is (not (.exists (io/file dir "manifest.edn"))))))
    (testing "a root whose renewal cannot start is released, and the export fails"
      (let [dir (temp-dir)
            e (with-redefs [roots/start-renewal! (fn [& _] (throw (ex-info "no renewal" {})))]
                (export-error conn dir {}))]
        (is (= :export/graph-root-failed (:error (ex-data e))))
        (is (empty? (export-roots conn)))
        (is (not (.exists (io/file dir "manifest.edn"))))))))

(deftest a-root-gone-before-publishing-fails-the-export
  (testing "the registry entry disappears between renewals: assert-live! before
            the manifest catches it, although no renewal ran to notice"
    (with-conn [conn _ (mem-cfg)]
      (schema! conn)
      (tx! conn 2 [{:k "a"}])
      (let [dir (temp-dir)
            gone? (atom false)
            e (export-error conn dir
                            {:progress-fn (fn [{:keys [phase]}]
                                            (when (and (= :commit phase) (not @gone?))
                                              (reset! gone? true)
                                              (doseq [[id _] (export-roots conn)]
                                                (roots/release! @conn id {:sync? true}))))})]
        (is @gone?)
        (is (= :export/graph-root-lost (:error (ex-data e))) (pr-str (ex-data e)))
        (is (not (.exists (io/file dir "manifest.edn"))))))))

(deftest mixed-settings-fail-the-export
  (testing "a record written with history under a connection without it"
    (with-conn [conn _ (assoc (mem-cfg) :keep-history? false)]
      (schema! conn)
      (tx! conn 2 [{:k "a"}])
      (let [store (:store @conn)
            head (cid conn)
            id (random-uuid)
            rec (-> (k/get store head nil {:sync? true})
                    (assoc-in [:meta :datahike/commit-id] id)
                    (assoc-in [:meta :datahike/parents] #{head})
                    (assoc-in [:config :branch] :hist)
                    (assoc-in [:config :keep-history?] true))
            _ (k/assoc store id rec {:sync? true})
            _ (k/assoc store :hist rec {:sync? true})
            _ (k/update store :branches #(conj % :hist) {:sync? true})
            dir (temp-dir)
            e (export-error conn dir {})]
        (is (= :export/graph-mixed-config (:error (ex-data e))))
        (is (= id (:commit (ex-data e))))
        (is (not (.exists (io/file dir "manifest.edn"))))))))

(deftest reports-are-bounded-while-counting
  (with-redefs [gd/report-cap 1]
    (with-round-trip [rt pins-graph!]
      (exact? rt)
      (is (= 2 (get-in rt [:man :report :cut-edge-count])))
      (is (= 1 (count (get-in rt [:man :report :cut-edges])))))))

;; ---------------------------------------------------------------------------
;; publishing the manifest

(deftest the-manifest-is-checked-before-publishing
  (testing "the caller's printer limits do not truncate it"
    (with-conn [conn cfg (mem-cfg)]
      (small-graph! conn cfg)
      (let [dir (temp-dir)
            man (binding [*print-length* 1 *print-level* 2 *print-namespace-maps* true]
                  (export! conn dir))]
        (is (= man (gd/read-manifest dir)))
        (is (:ok? (m/verify-graph-dump conn dir {:verify-every 1}))))))
  (testing "a pin id EDN cannot carry"
    (with-conn [conn _ (mem-cfg)]
      (schema! conn)
      (tx! conn 2 [{:k "a"}])
      (let [pin (roots/pin! @conn {:id (keyword "pin,")} {:sync? true})
            dir (temp-dir)
            e (export-error conn dir {})]
        (is (= :export/graph-unprintable-pin (:error (ex-data e))))
        (is (= [pin] (:names (ex-data e))))
        (is (not (.exists (io/file dir "manifest.edn"))))
        (roots/release! @conn pin {:sync? true}))))
  (testing "a manifest that cannot be moved into place is not published"
    (with-conn [conn _ (mem-cfg)]
      (schema! conn)
      (tx! conn 2 [{:k "a"}])
      (let [dir (temp-dir)
            rename mfs/rename!
            e (with-redefs [mfs/rename! (fn [from to]
                                          (if (str/ends-with? (str to) "manifest.edn") false (rename from to)))]
                (export-error conn dir {}))]
        (is (= :export/rename-failed (:error (ex-data e))))
        (is (not (.exists (io/file dir "manifest.edn"))))
        (is (not (.exists (io/file dir "manifest.edn.tmp"))))
        (is (empty? (export-roots conn)))))))

(deftest a-node-only-the-cache-holds-fails-the-export
  (testing "a node deleted from the store while the storage cache still holds
            it: the node digest confirms every node it has not seen"
    (with-conn [conn _ {:store {:backend :file :path (str (temp-root! "dh-gd-node-") "/db")
                                :id (random-uuid)}
                        :keep-history? true :schema-flexibility :write}]
      (schema! conn)
      (tx! conn 2 (vec (for [i (range 3000)] {:k (str "e" i) :v i})))
      (let [store (:store @conn)
            ^org.replikativ.persistent_sorted_set.PersistentSortedSet eavt (:eavt @conn)
            root (.root eavt)
            _ (is (instance? org.replikativ.persistent_sorted_set.Branch root))
            ^objects addrs (aget ^objects (.addressesAndSlots ^org.replikativ.persistent_sorted_set.Branch root) 0)
            victim (aget addrs 1)]
        (k/dissoc store victim {:sync? true})
        (is (= (gd/scan-digest eavt) (gd/node-digest eavt (#'gd/node-cache 100)))
            "the warm cache still serves it")
        (let [dir (temp-dir)
              e (export-error conn dir {})]
          (is (= :export/graph-node-missing (:error (ex-data e))) (pr-str (ex-data e)))
          (is (= victim (:address (ex-data e))))
          (is (not (.exists (io/file dir "manifest.edn")))))))))

;; ---------------------------------------------------------------------------
;; the verifier compares with the source, not only with itself

(defn- verify-reason [rt]
  (get-in (m/verify-graph-dump (:conn rt) (:dir rt) {:verify-every 1}) [:first-mismatch :reason]))

(deftest verify-compares-the-heads
  (with-round-trip [rt small-graph!]
    (exact? rt)
    (let [{:keys [conn dir]} rt]
      (testing "a head that moved after the export"
        (tx! conn 9 [{:k "late"}])
        (let [r (m/verify-graph-dump conn dir {:verify-every 1})]
          (is (not (:ok? r)))
          (is (nil? (:first-mismatch r)) "the dump itself is sound")
          (is (= [:main] (map :branch (get-in r [:heads :differs]))))
          (is (:ok? (m/verify-graph-dump conn dir {:allow-head-changes? true})))))
      (testing "a branch the dump does not declare"
        (spit (str dir "/manifest.edn") (pr-str (update (gd/read-manifest dir) :heads dissoc :side)))
        (let [r (m/verify-graph-dump conn dir {})]
          (is (not (:ok? r)))
          (is (= [:side] (map :branch (get-in r [:heads :missing])))))))))

(deftest verify-compares-entries-with-the-source
  (testing "a merge's other parent removed and its child count lowered: the
            entry's own metadata still names it, so the dump implies a cut
            the manifest does not report; the source holds the parent, so it
            was no cut at all"
    (with-round-trip [rt small-graph!]
      (exact? rt)
      (let [{:keys [dir ids]} rt
            merge-id (:merge ids)]
        (rewrite-chunk! dir (fn [items]
                              (let [h (some #(when (and (= :commit (:t %)) (= merge-id (:id %))) %) items)
                                    dropped (first (:parents h))]
                                (assert dropped)
                                (mapv (fn [it]
                                        (cond (and (= :commit (:t it)) (= merge-id (:id it))) (assoc it :parents [])
                                              (and (= :commit (:t it)) (= dropped (:id it))) (update it :children dec)
                                              :else it))
                                      items))))
        (is (= :cut-edge-count (get-in (m/verify-graph-dump nil dir {}) [:first-mismatch :reason])))
        (let [r (m/verify-graph-dump (:conn rt) dir {:verify-every 1})]
          (is (not (:ok? r)))
          (is (= {:reason :source-fields :fields [:cut-present]}
                 (select-keys (:first-mismatch r) [:reason :fields])))))))
  (testing "a recorded branch changed"
    (with-round-trip [rt small-graph!]
      (rewrite-chunk! (:dir rt) (fn [items]
                                  (mapv #(if (and (= :commit (:t %)) (= (:merge (:ids rt)) (:id %)))
                                           (assoc % :branch :elsewhere) %)
                                        items)))
      (is (= :source-fields (verify-reason rt))))))

(deftest verify-is-never-ok-without-a-comparison
  (with-round-trip [rt small-graph!]
    (with-conn [other _ (mem-cfg)]
      (let [dir (:dir rt)
            r (m/verify-graph-dump other dir {})]
        (is (not (:ok? r)))
        (is (= :incomplete (:source-comparison r)))
        (is (zero? (:compared r)))
        (is (pos? (:unavailable r)))
        (is (not (:ok? (m/verify-graph-dump other dir {:allow-unavailable? true
                                                       :allow-head-changes? true})))
            "never ok with nothing compared"))
      (let [r (m/verify-graph-dump nil (:dir rt) {})]
        (is (:ok? r))
        (is (= :none (:source-comparison r)))))))

(defn- header-of [items id] (some #(when (and (= :commit (:t %)) (= id (:id %))) %) items))

(deftest verify-checks-the-entry-grammar
  (doseq [[what f reason]
          [["an unknown op" (fn [items _] (mapv #(if (= :datoms (:t %)) (assoc % :op :invalid) %) items))
            :unknown-op]
           ["an unknown index" (fn [items _] (mapv #(if (= :datoms (:t %)) (assoc % :index :aevt) %) items))
            :unknown-index]
           ["an entry's counts" (fn [items _] (mapv #(if (= :end (:t %)) (update-in % [:counts :eavt+] inc) %) items))
            :entry-counts]
           ["a full state with a base"
            (fn [items {:keys [merge]}] (mapv #(if (and (= :commit (:t %)) (= merge (:id %))) (assoc % :full? true) %) items))
            :full-with-parents]
           ["a parent named twice"
            (fn [items {:keys [merge]}] (mapv #(if (and (= :commit (:t %)) (= merge (:id %)))
                                                 (update % :parents conj (:base %)) %)
                                              items))
            :duplicate-parent]
           ["an entry written twice"
            (fn [items _] (let [spans (commit-spans items)] (vec (apply concat (conj spans (first spans))))))
            :duplicate-entry]]]
    (testing what
      (with-round-trip [rt small-graph!]
        (rewrite-chunk! (:dir rt) #(f % (:ids rt)))
        (is (= reason (verify-reason rt))))))
  (testing "the manifest's item count"
    (with-round-trip [rt small-graph!]
      (let [dir (:dir rt)]
        (spit (str dir "/manifest.edn") (pr-str (update-in (gd/read-manifest dir) [:counts :items] inc)))
        (is (= :manifest-counts (verify-reason rt)))))))

;; ---------------------------------------------------------------------------
;; fix round 2

(deftest fused-and-unfused-roots-on-a-file-store
  (doseq [fuse? [false true]]
    (testing (str ":fuse-index-roots? " fuse? ", reopened cold before the export")
      (let [cfg {:store {:backend :file :path (str (temp-root! "dh-gd-fuse-") "/db") :id (random-uuid)}
                 :keep-history? true :schema-flexibility :write
                 :fuse-index-roots? fuse? :crypto-hash? false}
            _ (d/create-database cfg)
            conn (d/connect cfg)
            ids (small-graph! conn cfg)
            _ (d/release conn)
            conn (d/connect cfg)]
        (try
          (is (= fuse? (some? (:eavt-root (k/get (:store @conn) :main nil {:sync? true}))))
              "the head record embeds its root exactly when fused")
          (let [dir (temp-dir)
                man (export! conn dir)]
            (is (= (set (vals ids)) (set (filter (set (vals ids)) (map :id (entries dir))))))
            (is (pos? (get-in man [:counts :commits])))
            (is (= [] (:mismatches (reference-fold conn dir))))
            (let [r (m/verify-graph-dump conn dir {:verify-every 1})]
              (is (:ok? r) (pr-str (:first-mismatch r)))))
          (finally (d/release conn) (d/delete-database cfg)))))))

(deftest verify-takes-the-settings-from-the-source
  (doseq [[k v] [[:commit-graph? false] [:history? false]]]
    (testing (str "a dump declaring " k " " v)
      (with-round-trip [rt small-graph!]
        (exact? rt)
        (let [dir (:dir rt)]
          (spit (str dir "/manifest.edn") (pr-str (assoc (gd/read-manifest dir) k v)))
          (let [r (m/verify-graph-dump (:conn rt) dir {:verify-every 1})]
            (is (not (:ok? r)))
            (is (= v (get-in r [:config :dump k])))
            (is (not= v (get-in r [:config :source k])))))))))

(deftest a-store-without-a-commit-graph-still-verifies
  (with-round-trip [rt (fn [conn _] (schema! conn) (tx! conn 2 [{:k "a"}]) (tx! conn 3 [{:k "b"}]) {})
                    {:config {:commit-graph? false}}]
    (exact? rt)
    (is (nil? (get-in rt [:verify :config])))))

(deftest secondary-only-values-under-attribute-refs
  (let [[conn cfg] (secondary-only-store! true {:config {:attribute-refs? true}})
        dir (temp-dir)]
    (try
      (export! conn dir)
      (is (= #{"first body" "second body" "other body"} (secondary-values dir)))
      (is (:ok? (m/verify-graph-dump conn dir {:verify-every 1})))
      (testing "the ident-ref-map removed, and the values it made required: the
                schema hash carries the map"
        (rewrite-chunk! dir (fn [items]
                              (vec (keep #(cond (= :secondary-only (:t %)) nil
                                                (= :commit (:t %)) (dissoc % :ident-ref-map)
                                                :else %)
                                         items))))
        (is (= :fold (get-in (m/verify-graph-dump conn dir {:verify-every 1}) [:first-mismatch :reason]))))
      (finally (d/release conn) (d/delete-database cfg)))))

(deftest secondary-only-losses-are-checked
  (testing "a value replaced by a loss of another entity and attribute"
    (let [[conn cfg] (secondary-only-store! true)
          dir (temp-dir)]
      (try
        (export! conn dir)
        (rewrite-chunk! dir (fn [items]
                              (mapv #(if (= :secondary-only (:t %))
                                       {:t :secondary-only-lost :id (:id %)
                                        :items [[999999 :unrelated/attribute (ffirst (:values %)) :superseded]]}
                                       %)
                                    items)))
        (is (= :secondary-only-loss-unmatched
               (get-in (m/verify-graph-dump conn dir {:verify-every 1}) [:first-mismatch :reason])))
        (finally (d/release conn) (d/delete-database cfg)))))
  (testing "a loss the manifest does not count"
    (let [[conn cfg] (secondary-only-store! false)
          dir (temp-dir)]
      (try
        (let [man (export! conn dir)]
          (is (= 1 (get-in man [:report :secondary-only-unexported-count])))
          (is (:ok? (m/verify-graph-dump conn dir {:verify-every 1})))
          (spit (str dir "/manifest.edn")
                (pr-str (assoc-in man [:report :secondary-only-unexported-count] 0)))
          (is (= :secondary-only-loss-count
                 (get-in (m/verify-graph-dump conn dir {:verify-every 1}) [:first-mismatch :reason]))))
        (finally (d/release conn) (d/delete-database cfg))))))

(deftest one-unavailable-secondary-does-not-hide-another
  (let [[conn cfg] (secondary-only-store! true {:notes? true})
        real @#'gd/attribute-reader
        body-gone (fn [db a] (if (= :doc/body a)
                               {:unavailable (ex-info "adapter down" {:error :export/secondary-only-unreadable})}
                               (real db a)))]
    (try
      (with-redefs [gd/attribute-reader body-gone]
        (testing "by default the export fails, naming the attribute"
          (let [dir (temp-dir)
                e (export-error conn dir {})]
            (is (= :export/graph-secondary-unavailable (:error (ex-data e))))
            (is (= :doc/body (:attribute (ex-data e))))
            (is (not (.exists (io/file dir "manifest.edn"))))))
        (testing "with :report the body values are lost and the notes exported"
          (let [dir (temp-dir)
                man (export! conn dir {:on-unreadable-secondary :report})]
            (is (= #{"note a" "note b"} (secondary-values dir)))
            (is (= #{:unreadable} (set (map :reason (get-in man [:report :secondary-only-unexported])))))
            (is (= 3 (get-in man [:report :secondary-only-unexported-count])))
            (is (:ok? (m/verify-graph-dump conn dir {:verify-every 1}))))))
      (finally (d/release conn) (d/delete-database cfg)))))

(deftest verify-compares-the-pins
  (with-round-trip [rt pins-graph!]
    (exact? rt)
    (let [{:keys [dir conn]} rt
          man (gd/read-manifest dir)]
      (is (true? (:pins? man)))
      (is (= {:missing [] :differs []} (get-in rt [:verify :pins])))
      (testing "a pin the dump does not declare"
        (spit (str dir "/manifest.edn") (pr-str (assoc man :pins [])))
        (let [r (m/verify-graph-dump conn dir {})]
          (is (not (:ok? r)))
          (is (= [(:pin (:ids rt))] (map :pin (get-in r [:pins :missing]))))
          (is (:ok? (m/verify-graph-dump conn dir {:allow-pin-changes? true}))))))))

(deftest the-last-checks-run-right-before-publishing
  (testing "a collection with a cutoff that starts while the manifest is built"
    (with-conn [conn _ (mem-cfg)]
      (schema! conn)
      (tx! conn 2 [{:k "a"}])
      (let [dir (temp-dir)
            read-back mman/read-manifest-map
            e (with-redefs [mman/read-manifest-map
                            (fn [text]
                              (try (<?? S (gc/gc-storage! @conn (java.util.Date. 1000)))
                                   (catch Exception _ nil))
                              (read-back text))]
                (export-error conn dir {}))]
        (is (= :export/graph-cutoff-collection (:error (ex-data e))))
        (is (not (.exists (io/file dir "manifest.edn"))))
        (is (not (.exists (io/file dir "manifest.edn.tmp")))))))
  (testing "an expired root the registry still lists"
    (with-conn [conn _ (mem-cfg)]
      (schema! conn)
      (tx! conn 2 [{:k "a"}])
      (let [dir (temp-dir)
            long-ago (java.util.Date. 1000)
            e (export-error conn dir
                            {:progress-fn
                             (fn [{:keys [phase done]}]
                               (when (and (= :commit phase) (= 1 done))
                                 (k/update (:store @conn) roots/registry-key
                                           (fn [reg] (into {} (map (fn [[id entry]]
                                                                     [id (if (= "export-graph-dump: the captured graph" (:note entry))
                                                                           (assoc entry :expires-at long-ago :renewed-at long-ago)
                                                                           entry)]))
                                                           reg))
                                           {:sync? true})))})]
        (is (= :export/graph-root-lost (:error (ex-data e))) (pr-str (ex-data e)))
        (is (re-find #"expired" (ex-message e)))
        (is (not (.exists (io/file dir "manifest.edn"))))))))

(deftest a-wrong-fast-difference-does-not-choose-the-base
  (testing "rule 2 scored with a lossy fast difference picks the wrong parent;
            the retry chooses again with canonical differences"
    (with-conn [conn cfg (mem-cfg)]
      (schema! conn)
      (tx! conn 2 [{:k "a"}])
      (dv/branch! conn :main :x)
      (dv/branch! conn :main :y)
      (let [x (d/connect (assoc cfg :branch :x))
            y (d/connect (assoc cfg :branch :y))]
        (try
          (tx! x 3 [{:k "x1"}])
          (tx! y 3 (vec (for [i (range 40)] {:k (str "y" i)})))
          (let [x-head (cid x)
                y-head (cid y)]
            (dv/force-branch! (d/db-with @y [{:k "forced"}]) :main #{x-head y-head})
            (let [forced (cid conn)
                  real gd/diff-sets
                  lossy (fn [a b] (let [r (real a b)]
                                    (if (> (+ (count (:added r)) (count (:removed r))) 10)
                                      {:added [] :removed []}
                                      r)))
                  dir (temp-dir)
                  man (binding [gd/diff-sets lossy]
                        (m/export-graph-dump conn dir {:on-canonical-retry :report}))
                  entry (entry-of dir forced)]
              (is (pos? (get-in man [:report :canonical-retries])))
              (is (= :size (:base-rule entry)))
              (is (= y-head (:base entry)) "the parent with the smaller true difference")
              (is (= [] (:mismatches (reference-fold conn dir))))
              (testing "and with :on-canonical-retry :fail the retry fails the export"
                (let [e (binding [gd/diff-sets lossy] (export-error conn (temp-dir) {}))]
                  (is (= :export/graph-canonical-retry (:error (ex-data e))))))))
          (finally (d/release x) (d/release y)))))))

(deftest verify-checks-tuples-and-roots
  (testing "a malformed five-tuple"
    (with-round-trip [rt small-graph!]
      (rewrite-chunk! (:dir rt) (fn [items]
                                  (let [done (volatile! false)]
                                    (mapv #(if (and (= :datoms (:t %)) (not @done))
                                             (do (vreset! done true) (assoc-in % [:datoms 0 0] "e"))
                                             %)
                                          items))))
      (is (= :invalid-tuple (verify-reason rt)))))
  (testing "one tuple added and removed in one entry: the digests cancel; its
            value an array, decoded twice into two equal arrays"
    (with-round-trip [rt small-graph!]
      (let [merge-id (:merge (:ids rt))
            t [1 :k (byte-array [1 2 3]) 536870913 true]]
        (rewrite-chunk! (:dir rt) (fn [items]
                                    (vec (mapcat #(if (and (= :commit (:t %)) (= merge-id (:id %)))
                                                    [% {:t :datoms :id merge-id :index :eavt :op :add :datoms [t]}
                                                     {:t :datoms :id merge-id :index :eavt :op :remove :datoms [t]}]
                                                    [%])
                                                 items))))
        (is (= :added-and-removed (verify-reason rt))))))
  (testing "the manifest's roots are the full entries"
    (with-round-trip [rt small-graph!]
      (let [dir (:dir rt)]
        (spit (str dir "/manifest.edn") (pr-str (assoc (gd/read-manifest dir) :roots [(:merge (:ids rt))])))
        (is (= :roots (verify-reason rt)))))))

(deftest check-node-existence-can-be-turned-off
  (with-round-trip [rt small-graph! {:export-opts {:check-node-existence? false}}]
    (exact? rt)))

;; ---------------------------------------------------------------------------
;; fix round 3

(defn- store-ref-graph!
  "A store whose head schema has no store-ref attribute: the head is the
   snapshot before the attribute was added, forced onto the commit that
   wrote a value of it. Only the head's ancestors have one."
  [conn _]
  (schema! conn)
  (tx! conn 2 [{:k "a"}])
  (let [before @conn]
    (tx! conn 3 [{:db/ident :doc/file :db/valueType :db.type/store-ref
                  :db/cardinality :db.cardinality/one}])
    (tx! conn 4 [{:k "f" :doc/file (random-uuid)}])
    (let [with-ref (cid conn)]
      (dv/force-branch! before :main #{with-ref})
      {:with-ref with-ref :head (cid conn)})))

(deftest store-refs-are-refused-or-declared
  (testing "by default a store-ref attribute in any exported schema fails the
            export, here one only the head's ancestors have"
    (with-conn [conn cfg (mem-cfg)]
      (let [{:keys [with-ref]} (store-ref-graph! conn cfg)
            dir (temp-dir)]
        (is (nil? (get-in @conn [:schema :doc/file])) "the head's schema has none")
        (let [e (export-error conn dir {})]
          (is (= :export/graph-store-ref-unsupported (:error (ex-data e))) (ex-message e))
          (is (= :doc/file (:attribute (ex-data e))))
          (is (= with-ref (:commit (ex-data e))))
          (is (re-find #":store-refs :external" (ex-message e)))
          (is (not (.exists (io/file dir "manifest.edn"))))))))
  (testing "with :store-refs :external the dump declares the attributes, and
            the verifier surfaces the declaration"
    (with-round-trip [rt store-ref-graph! {:export-opts {:store-refs :external}}]
      (exact? rt)
      (let [{:keys [man dir]} rt
            declared {:policy :external :attributes [:doc/file]}]
        (is (= declared (:store-refs man)))
        (is (= declared (get-in rt [:verify :store-refs])))
        (testing "and checks it against the entries"
          (spit (str dir "/manifest.edn") (pr-str (assoc-in man [:store-refs :attributes] [:doc/other])))
          (is (= :store-refs (verify-reason rt)))
          (spit (str dir "/manifest.edn") (pr-str (dissoc man :store-refs)))
          (is (= :store-refs (verify-reason rt)))))))
  (testing "cardinality-many store-refs with history, two values live: the
            declaration names the attribute and counts nothing (a live
            many-valued assertion reaches the temporal index only when
            retracted, so a count from it would be a wrong zero)"
    (with-round-trip [rt (fn [conn _]
                           (schema! conn)
                           (tx! conn 2 [{:db/ident :doc/files :db/valueType :db.type/store-ref
                                         :db/cardinality :db.cardinality/many}])
                           (tx! conn 3 [{:k "f" :doc/files [(random-uuid) (random-uuid)]}])
                           {})
                      {:export-opts {:store-refs :external}}]
      (exact? rt)
      (is (= 2 (count (filter #(= :doc/files (second %)) (all-datoms (:dir rt))))))
      (is (= {:policy :external :attributes [:doc/files]} (:store-refs (:man rt))))
      (is (= (:store-refs (:man rt)) (get-in rt [:verify :store-refs])))))
  (testing "a store without store-ref attributes declares nothing"
    (with-round-trip [rt small-graph! {:export-opts {:store-refs :external}}]
      (exact? rt)
      (is (nil? (:store-refs (:man rt))))))
  (testing "the option is validated"
    (with-conn [conn _ (mem-cfg)]
      (schema! conn)
      (is (= :export/graph-invalid-option
             (:error (ex-data (export-error conn (temp-dir) {:store-refs :carry}))))))))

(deftest a-value-superseded-inside-one-commit
  (testing "history on, an existing parent, a secondary-only value B1 -> B2
            inside ONE commit. The writer's batching cannot be forced
            deterministically from a test, so the commit is shaped as the
            other tests shape commits: the state after both transactions is
            forced onto the commit before them, which leaves one entry with a
            base whose difference asserts B1 and supersedes it"
    (let [[conn cfg] (secondary-only-store! true)]
      (try
        (let [before (cid conn)]
          (d/transact conn [{:doc/title "b" :doc/body "B1"}])
          (d/transact conn [{:doc/title "b" :doc/body "B2"}])
          (Thread/sleep 400)
          (dv/force-branch! @conn :main #{before})
          (let [forced (cid conn)
                dir (temp-dir)
                man (export! conn dir)
                h1 (sec/secondary-only-hash "B1")
                losses (filter #(= h1 (:hash %)) (get-in man [:report :secondary-only-unexported]))]
            (is (= [:superseded] (map :reason losses)) "B1 is reported superseded")
            (is (= [forced] (map :commit losses)))
            (is (= before (:base (entry-of dir forced))) "in an entry with a base")
            (is (contains? (secondary-values dir) "B2"))
            (let [r (m/verify-graph-dump conn dir {:verify-every 1})]
              (is (:ok? r) (pr-str (:first-mismatch r))))))
        (finally (d/release conn) (d/delete-database cfg))))))

(deftest stored-attributes-are-what-datahike-accepts
  (testing "a string attribute (datahike.db.utils/ident-name?) is a valid
            stored attribute; a persistent-set store cannot hold one beside the
            keyword system attributes (its comparator casts), so this is
            checked on the grammar itself"
    (is (#'gd/tuple-ok? :eavt [42 "name" "Alice" 536870914 true]))
    (is (#'gd/tuple-ok? :eavt [42 :name "Alice" 536870914 true]))
    (is (#'gd/tuple-ok? :eavt [42 73 "Alice" 536870914 true]))
    (is (not (#'gd/tuple-ok? :eavt [42 'name "Alice" 536870914 true])))
    (is (#'gd/loss-ok? [42 "body" "h" :not-held]))))

(deftest verify-checks-every-source-record
  (testing "a source record whose settings depart from the store's"
    (with-round-trip [rt small-graph!]
      (exact? rt)
      (let [{:keys [conn ids]} rt
            store (:store @conn)
            id (:db-head ids)]
        (k/assoc store id (assoc-in (k/get store id nil {:sync? true}) [:config :keep-history?] false)
                 {:sync? true})
        (is (= :source-record-config (verify-reason rt))))))
  (testing "a pin whose kind changed"
    (with-round-trip [rt pins-graph!]
      (exact? rt)
      (let [{:keys [dir conn]} rt
            man (gd/read-manifest dir)]
        (spit (str dir "/manifest.edn")
              (pr-str (update man :pins (fn [ps] (mapv #(update % :kind {:pin :ref :ref :pin}) ps)))))
        (let [r (m/verify-graph-dump conn dir {})]
          (is (not (:ok? r)))
          (is (seq (get-in r [:pins :differs]))))))))

(deftest a-record-under-another-id
  (testing "the exporter refuses a record that names another commit"
    (with-conn [conn cfg (mem-cfg)]
      (let [{:keys [db-head side-head]} (small-graph! conn cfg)
            store (:store @conn)]
        (k/assoc store db-head (k/get store side-head nil {:sync? true}) {:sync? true})
        (let [e (export-error conn (temp-dir) {})]
          (is (= :export/graph-record-mismatch (:error (ex-data e))))
          (is (= db-head (:commit (ex-data e))))))))
  (testing "the verifier, without a source, checks an entry's id against its metadata"
    (with-round-trip [rt small-graph!]
      (let [merge-id (:merge (:ids rt))]
        (rewrite-chunk! (:dir rt) (fn [items]
                                    (mapv #(if (and (= :commit (:t %)) (= merge-id (:id %)))
                                             (assoc-in % [:meta :datahike/commit-id] (random-uuid))
                                             %)
                                          items)))
        (is (= :id-not-in-meta
               (get-in (m/verify-graph-dump nil (:dir rt) {}) [:first-mismatch :reason])))))))

;; ---------------------------------------------------------------------------
;; memory shape

;; Opt-in (^:slow; `bb test migrate-slow`): about a minute, and a file store
;; of about 45 MB under java.io.tmpdir, removed afterwards.

(defn- heap-used
  "Heap in use after collection, in bytes."
  []
  (System/gc) (System/gc)
  (.getUsed (.getHeapMemoryUsage (java.lang.management.ManagementFactory/getMemoryMXBean))))

(defn- tree-bytes [path]
  (with-open [s (java.nio.file.Files/walk (.toPath (io/file path)) (make-array java.nio.file.FileVisitOption 0))]
    (reduce + (map (fn [^java.nio.file.Path p] (if (java.nio.file.Files/isRegularFile p (make-array java.nio.file.LinkOption 0))
                                                 (java.nio.file.Files/size p) 0))
                   (iterator-seq (.iterator s))))))

(deftest ^:slow memory-shape-of-a-long-linear-history
  (testing "over a 3k-commit linear history the exporter holds the compact
            index and nothing else that grows: measured, not assumed"
    (let [path (str (temp-root! "dh-gd-mem-") "/db")
          cfg {:store {:backend :file :path path :id (random-uuid)}
               :keep-history? true :schema-flexibility :write}
          _ (d/create-database cfg)
          conn (d/connect cfg)
          n 3000
          early 500
          late (- n 200)]
      (try
        (d/transact conn [{:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                           :db/unique :db.unique/identity}
                          {:db/ident :v :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])
        (dotimes [i n] (d/transact conn [{:k (str "e" (mod i 500)) :v i}]))
        (println "memory-shape: source store" (tree-bytes path) "bytes for" n "commits")
        (let [samples (atom {:max-open 0 :max-cache 0})
              man (export!
                   conn (temp-dir)
                   {:node-cache-size 5000
                    :progress-fn (fn [{:keys [phase done open node-cache]}]
                                   (when (= :commit phase)
                                     (swap! samples #(-> % (update :max-open max open)
                                                         (update :max-cache max node-cache)))
                                     (when (#{early late} done)
                                       (swap! samples assoc done (heap-used)))))})
              stats (::gd/stats (meta man))
              {:keys [max-open max-cache]} @samples
              growth (- (get @samples late) (get @samples early))]
          (is (<= n (get-in man [:counts :commits]) (+ n 3)))
          (is (<= max-open 1) "a linear history keeps one open commit")
          (is (<= max-cache 5000) "the node cache is bounded")
          (is (< (:bytes-per-commit stats) 64) (pr-str stats))
          (is (< growth (* 16 1024 1024))
              (str "heap grew by " growth " bytes between commit " early " and " late)))
        (finally (d/release conn) (d/delete-database cfg))))))
