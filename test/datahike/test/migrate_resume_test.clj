(ns datahike.test.migrate-resume-test
  "`{:resume? true}`: an interrupted streaming import continues from the cursor
   its last committed batch recorded, and ends as the uninterrupted import would.

   The oracle is an UNINTERRUPTED import of the same source with the same
   options, compared datom for datom over the full history — entity ids,
   transaction ids, values, added flags — plus `:max-eid`/`:max-tx` and the
   report's verification. Each crash is injected at a different seam:

     between commits   the writer call for batch k throws before applying it
     inside a commit   a konserve write throws partway through a batch's nodes
     in the batcher    the record stream throws between two flushes

   and the interrupted connection is released and a NEW one opened on the same
   file store before resuming, the way a restarted process would."
  (:require [clojure.test :refer [deftest testing is]]
            [clojure.core.async :as async]
            [datahike.api :as d]
            [datahike.blob :as blob]
            [datahike.commit-delta :as delta]
            [datahike.constants :as const]
            [datahike.gc-guard :refer [with-unreferenced-writes]]
            [datahike.migrate :as m]
            [datahike.migrate.fs :as fs]
            [datahike.tools :as dt]
            [datahike.writer :as dwriter]
            [konserve.core :as k]
            [konserve.store :as ks]))

;; ---------------------------------------------------------------------------
;; fixtures

(def ^:private schema
  [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}
   {:db/ident :score :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
   {:db/ident :tag :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}
   {:db/ident :pal :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}])

(defn- mem-cfg []
  {:store {:backend :memory :id (java.util.UUID/randomUUID)}
   :keep-history? true :schema-flexibility :write})

(defn- file-cfg []
  {:store {:backend :file :path (fs/temp-store-path! "dh-resume-test-")
           :id (java.util.UUID/randomUUID)}
   :keep-history? true :schema-flexibility :write})

(defn- source-db
  "History worth comparing: overwrites, card-many add/retract, refs, a fully
   retracted entity — over enough transactions for many batches."
  []
  (let [cfg (mem-cfg)
        _ (d/create-database cfg)
        conn (d/connect cfg)]
    (d/transact conn schema)
    (doseq [k (range 12)]
      (d/transact conn (vec (for [i (range 5)]
                              {:name (str "e" k "-" i) :score (* k i)
                               :tag [(keyword (str "t" i))]}))))
    (doseq [k (range 12)]
      (d/transact conn [{:db/id [:name (str "e" k "-0")] :score (- k)}
                        [:db/retract [:name (str "e" k "-1")] :tag :t1]
                        {:db/id [:name (str "e" k "-2")] :pal [:name (str "e" k "-3")]}]))
    (d/transact conn [[:db/retractEntity [:name "e3-4"]]])
    conn))

(defn- dump!
  "The source as a dump in a konserve memory store, small chunks so a source
   spans many."
  []
  (let [src (source-db)
        store (ks/create-store {:backend :memory :id (java.util.UUID/randomUUID)} {:sync? true})
        target {:store store :prefix "resume"}]
    (m/export-db @src target {:history? true :chunk-size 40})
    (let [cfg (:config @src)] (d/release src) (d/delete-database cfg))
    target))

(defn- open [cfg] (d/connect cfg))

(defn- create! [cfg] (d/create-database cfg) (open cfg))

(defn- crash!
  "Drop a connection the way a dying process does: whatever release can manage."
  [conn]
  (try (d/release conn) (catch Throwable _ nil)))

(defn- teardown [conn]
  (let [cfg (:config @conn)] (crash! conn) (d/delete-database cfg)))

(defn- fingerprint
  "Everything an import decides: full history, datom for datom, and the id
   high-water marks."
  [db]
  {:history (mapv (juxt :e :a :v :tx :added) (d/datoms (d/history db) :eavt))
   :max-eid (:max-eid db)
   :max-tx (:max-tx db)})

(def ^:private base-opts {:sync? true :batch-size 25})

(defn- reference
  "The uninterrupted import, into a fresh memory store."
  [dump opts]
  (let [conn (create! (mem-cfg))]
    (try
      (let [rep (m/import-db conn dump (merge base-opts opts))]
        (assoc (fingerprint @conn) :report (select-keys rep [:verified? :tx-count :datom-count])))
      (finally (teardown conn)))))

(defn- interrupted-then-resumed
  "Import `dump` into a file store with `inject` active until it throws, crash,
   reconnect, resume (possibly several times). Returns the fingerprint and the
   reports."
  [dump opts inject {:keys [resume-opts] :or {resume-opts {}}}]
  (let [cfg (file-cfg)
        conn (create! cfg)
        first-run (try (inject #(m/import-db conn dump (merge base-opts opts {:resume? true})))
                       :completed
                       (catch Throwable e (or (:error (ex-data e)) :threw)))
        _ (crash! conn)
        conn2 (open cfg)
        cursor (get-in @conn2 [:meta :datahike.import/cursor])]
    (try
      (let [rep (m/import-db conn2 dump (merge base-opts opts resume-opts {:resume? true}))]
        (assoc (fingerprint @conn2)
               :first-run first-run
               :cursor-before cursor
               :resume-report rep
               :report (select-keys rep [:verified? :tx-count :datom-count])))
      (finally (teardown conn2)))))

;; ---------------------------------------------------------------------------
;; crash injection

(defn- fail-writer-call
  "The k-th `load-entities-migrating` throws before reaching the writer: batches
   1..k-1 are committed, batch k is not."
  [k]
  (fn [f]
    (let [n (atom 0)
          orig dwriter/load-entities-migrating]
      (with-redefs [dwriter/load-entities-migrating
                    (fn [& args]
                      (when (= k (swap! n inc))
                        (throw (ex-info "injected: writer unreachable" {:error :test/injected})))
                      (apply orig args))]
        (f)))))

(defn- fail-konserve-write
  "Let `after` commits (on a multi-key store), or `node-after` writes of
   immutable values (on a per-key store such as `:file`), through, then tear the
   next commit: write the first half of its keys — index nodes and the commit's
   record, which a commit writes before the head — and fail. A store that went away in the middle of a commit, after
   some of its nodes landed and before the head moved. Covers both commit paths:
   one `multi-assoc` per commit on a multi-key store, one `assoc` per key
   otherwise."
  [after node-after]
  (fn [f]
    (let [n (atom 0)
          nodes (atom 0)
          torn? (atom false)
          orig-multi k/multi-assoc
          orig-assoc k/assoc
          err #(ex-info "injected: store write failed" {:error :test/injected})
          finish (fn [res opts]
                   (if (:sync? opts)
                     (throw (err))
                     (async/go (async/<! res) (err))))]
      (with-redefs [k/multi-assoc
                    (fn [store writes metas opts]
                      (if (or @torn? (> (swap! n inc) after))
                        (let [part (vec (take (quot (count writes) 2) writes))]
                          (reset! torn? true)
                          (finish (orig-multi store part (select-keys metas (map first part)) opts) opts))
                        (orig-multi store writes metas opts)))
                    k/assoc
                    (fn
                      ([store key val] (orig-assoc store key val))
                      ([store key val opts] (orig-assoc store key val opts))
                      ([store key val meta opts]
                       (if (and (map? meta) (:immutable? meta)
                                (or @torn? (> (swap! nodes inc) node-after)))
                         (do (reset! torn? true)
                             (finish (async/go nil) opts))
                         (orig-assoc store key val meta opts))))]
        (f)))))

(defn- checkpoints-only
  "`inject` with every commit writing its index nodes."
  [inject]
  (fn [f] (with-redefs [delta/max-commits 1] (inject f))))

(defn- injected-xform
  "A stateless transducer that throws at raw record `k` — the batcher dies with
   records buffered but not flushed."
  [k]
  (let [n (atom 0)]
    (map (fn [r]
           (when (= k (swap! n inc))
             (throw (ex-info "injected: batcher died" {:error :test/injected})))
           r))))

(defn- no-injection [f] (f))

;; ---------------------------------------------------------------------------

(deftest a-resumed-import-equals-an-uninterrupted-one
  (let [dump (dump!)]
    (doseq [eids [:preserve :offset]
            [label inject fresh?] [["between commits (batch 3)" (fail-writer-call 3) false]
                                   ["between commits (batch 1): nothing committed" (fail-writer-call 1) true]
                                   ["inside a commit that holds its change" (fail-konserve-write 3 3) false]
                                   ["inside a commit that writes its nodes" (checkpoints-only (fail-konserve-write 3 40)) false]]]
      (testing (str eids ", " label)
        (let [ref (reference dump {:eids eids})
              r (interrupted-then-resumed dump {:eids eids} inject {})]
          (is (not= :completed (:first-run r)) "precondition: the first run really was interrupted")
          (is (= (:history ref) (:history r)) "the full history, datom for datom")
          (is (= (select-keys ref [:max-eid :max-tx]) (select-keys r [:max-eid :max-tx])))
          (is (= (:report ref) (:report r)) "verified, with the same tx-count and datom-count")
          (is (true? (get-in r [:report :verified?])))
          (if fresh?
            (do (is (nil? (:cursor-before r)) "no batch committed, so no cursor")
                (is (false? (get-in r [:resume-report :resumed?])) "and the second run starts fresh"))
            (do (is (= :in-progress (get-in r [:cursor-before :status])))
                (is (true? (get-in r [:resume-report :resumed?])))
                (is (= :in-progress (get-in r [:resume-report :resumed-from :status]))))))))))

(deftest a-batcher-crash-resumes-from-the-last-committed-batch
  (let [dump (dump!)
        ref (reference dump {:eids :preserve :xform (map identity)})
        r (interrupted-then-resumed dump
                                    {:eids :preserve :xform (injected-xform 170)
                                     :xform-stateless? true :resume-key "identity-v1"}
                                    no-injection
                                    {:resume-opts {:xform (map identity)}})]
    (is (not= :completed (:first-run r)) "precondition: the batcher died")
    (is (= :in-progress (get-in r [:cursor-before :status])) "and a cursor was committed before it")
    (is (pos? (get-in r [:cursor-before :offset] 1)))
    (is (= (:history ref) (:history r)))
    (is (= (:report ref) (:report r)))))

(deftest two-crashes-then-a-resume
  (let [dump (dump!)
        cfg (file-cfg)
        ref (reference dump {:eids :preserve})
        conn (create! cfg)
        opts (merge base-opts {:eids :preserve :resume? true})]
    (is (thrown? Exception ((fail-writer-call 2) #(m/import-db conn dump opts))))
    (crash! conn)
    (let [conn (open cfg)]
      (is (thrown? Exception ((fail-writer-call 4) #(m/import-db conn dump opts))))
      (crash! conn))
    (let [conn (open cfg)
          rep (m/import-db conn dump opts)]
      (is (= (:history ref) (:history (fingerprint @conn))))
      (is (true? (:verified? rep)))
      (teardown conn))))

(deftest resuming-a-complete-import-only-verifies
  (let [dump (dump!)
        conn (create! (mem-cfg))
        opts (merge base-opts {:eids :preserve :resume? true})
        first (m/import-db conn dump opts)
        before (fingerprint @conn)
        again (m/import-db conn dump opts)]
    (is (true? (:verified? first)))
    (is (= :complete (get-in @conn [:meta :datahike.import/cursor :status])))
    (is (= before (fingerprint @conn)) "nothing re-applied")
    (is (true? (:verified? again)))
    (is (= (:tx-count first) (:tx-count again)))
    (teardown conn)))

;; ---------------------------------------------------------------------------
;; a source that splits one transaction across batches (`hard-max`), and a
;; computed mapping, through `import-source`

(def ^:private src-lo 13194139534312)

(defn- big-tx-records
  "Schema, three small transactions, then ONE transaction of 300 records — more
   than `4 × :batch-size`, so the batcher's backstop splits it — then more."
  []
  (let [t (fn [k] (+ const/tx0 1 k))
        tx (fn [k entities]
             (into [[(t k) :db/txInstant (java.util.Date. (+ 1609459200000 (* 1000 k))) (t k) true]]
                   (mapcat (fn [i]
                             (let [e (+ src-lo (* 1000 k) i)]
                               (cond-> [[e :name (str "n" k "-" i) (t k) true]]
                                 (pos? i) (conj [e :pal (dec e) (t k) true])))))
                   (range entities)))]
    (vec (concat [[(t 0) :db/txInstant #inst "2021-01-01" (t 0) true]
                  [100 :db/ident :name (t 0) true]
                  [100 :db/valueType :db.type/string (t 0) true]
                  [100 :db/cardinality :db.cardinality/one (t 0) true]
                  [101 :db/ident :pal (t 0) true]
                  [101 :db/valueType :db.type/ref (t 0) true]
                  [101 :db/cardinality :db.cardinality/one (t 0) true]]
                 (tx 1 5) (tx 2 5) (tx 3 5)
                 (tx 4 150)
                 (tx 5 5) (tx 6 5)))))

(defn- packer []
  (reify clojure.lang.ILookup
    (valAt [this k] (.valAt this k nil))
    (valAt [_ k nf]
      (cond (not (number? k)) nf
            (>= (long k) src-lo) (+ 1000 (- (long k) src-lo))
            :else k))))

(defn- source-opts []
  {:sync? true :batch-size 20 :eids (packer) :resume-key "packer-v1"
   :source-meta {:history? true :expected-count (count (big-tx-records))
                 :source-id :big-tx-fixture}})

(defn- import-source-into [conn extra]
  (m/import-source conn (m/records->chunk-src (big-tx-records) 30) (merge (source-opts) extra)))

(deftest a-split-transaction-resumes-onto-the-same-target-transaction
  (let [ref-conn (create! (mem-cfg))
        _ (import-source-into ref-conn {})
        ref (fingerprint @ref-conn)
        cfg (file-cfg)
        conn (create! cfg)
        ;; batches: schema+tx1-3, then the 300-record tx in pieces of 4×20 = 80
        _ (is (thrown? Exception ((fail-writer-call 4) #(import-source-into conn {:resume? true}))))
        _ (crash! conn)
        conn (open cfg)
        cursor (get-in @conn [:meta :datahike.import/cursor])
        rep (import-source-into conn {:resume? true})]
    (is (some? (:t-split cursor)) "precondition: the crash landed inside the split transaction")
    (is (= (:history ref) (:history (fingerprint @conn)))
        "the rest of it lands on the same target transaction")
    (is (= (:max-tx ref) (:max-tx @conn)))
    (is (true? (:verified? rep)))
    (is (= 7 (:tx-count rep)) "every source transaction counted once")
    (teardown ref-conn)
    (teardown conn)))

;; ---------------------------------------------------------------------------
;; refusals

(defn- refusal [f]
  (try (f) nil (catch Exception e (:error (ex-data e)))))

(deftest what-cannot-be-resumed-is-refused-before-anything-is-written
  (let [dump (dump!)]
    (doseq [[label opts err] [[":allocate keeps its id map in memory only"
                               {} :import/resume-needs-deterministic-mapping]
                              [":eids :allocate spelled out"
                               {:eids :allocate} :import/resume-needs-deterministic-mapping]
                              ["an :xform not declared stateless"
                               {:eids :preserve :xform (map identity)} :import/resume-stateful-xform]
                              ["an :xform without a :resume-key"
                               {:eids :preserve :xform (map identity) :xform-stateless? true}
                               :import/resume-needs-key]
                              ["a function :eids without a :resume-key"
                               {:eids (fn [e] e)} :import/resume-needs-key]
                              [":on-error :collect"
                               {:eids :preserve :on-error :collect} :import/resume-collect-unsupported]
                              [":build-indexes?"
                               {:eids :preserve :build-indexes? true} :import/resume-unsupported-on-index-build]]]
      (testing label
        (let [conn (create! (mem-cfg))]
          (is (= err (refusal #(m/import-db conn dump (merge base-opts opts {:resume? true})))))
          (is (empty? (d/q '[:find ?e :where [?e :name _]] @conn)) "and nothing was written")
          (teardown conn))))))

(deftest a-cursor-for-a-different-source-or-options-is-refused
  (let [dump (dump!)
        other (let [src (source-db)
                    store (ks/create-store {:backend :memory :id (java.util.UUID/randomUUID)} {:sync? true})
                    target {:store store :prefix "other"}]
                (d/transact src [{:name "only-in-other"}])
                (m/export-db @src target {:history? true :chunk-size 40})
                (teardown src)
                target)
        cfg (mem-cfg)
        conn (create! cfg)
        opts (merge base-opts {:eids :preserve :resume? true})]
    (is (thrown? Exception ((fail-writer-call 3) #(m/import-db conn dump opts))))
    (let [before (fingerprint @conn)]
      (is (= :import/resume-mismatch (refusal #(m/import-db conn other opts))) "another dump")
      (is (= :import/resume-mismatch (refusal #(m/import-db conn dump (assoc opts :eids :offset))))
          "other options")
      (is (= before (fingerprint @conn)) "and neither wrote anything")
      (is (true? (:verified? (m/import-db conn dump opts))) "the right source and options still resume"))
    (teardown conn)))

(deftest a-non-empty-target-without-a-cursor-is-still-refused
  (let [dump (dump!)
        conn (create! (mem-cfg))]
    (d/transact conn schema)
    (d/transact conn [{:name "already here"}])
    (is (= :import/non-empty-target
           (refusal #(m/import-db conn dump (merge base-opts {:eids :preserve :resume? true})))))
    (teardown conn)))

(deftest a-batch-size-change-does-not-block-a-resume
  (let [dump (dump!)
        ref (reference dump {:eids :preserve})
        r (interrupted-then-resumed dump {:eids :preserve} (fail-writer-call 3)
                                    {:resume-opts {:batch-size 7}})]
    (is (= (:history ref) (:history r)))
    (is (true? (get-in r [:report :verified?])))))

;; ---------------------------------------------------------------------------
;; review findings (#1128): each a way the first version resumed to a different
;; database, or let something through it should have refused

(deftest a-commit-whose-reply-was-lost-is-not-applied-again
  (testing "The batch committed — cursor included — and then the caller died
            before hearing so. The resume must start AFTER it."
    (let [dump (dump!)
          ref (reference dump {:eids :preserve})
          r (interrupted-then-resumed
             dump {:eids :preserve}
             (fn [f]
               (let [n (atom 0)
                     orig dwriter/load-entities-migrating]
                 (with-redefs [dwriter/load-entities-migrating
                               (fn [& args]
                                 (let [p (apply orig args)]
                                   (when (= 3 (swap! n inc))
                                     @p ; the commit lands …
                                     (throw (ex-info "injected: reply lost" {:error :test/injected})))
                                   p))]
                   (f))))
             {})]
      (is (not= :completed (:first-run r)))
      (is (= (:history ref) (:history r)) "nothing applied twice")
      (is (true? (get-in r [:report :verified?]))))))

(deftest a-sort-false-dump-is-refused
  (let [src (source-db)
        store (ks/create-store {:backend :memory :id (java.util.UUID/randomUUID)} {:sync? true})
        dump {:store store :prefix "unsorted"}
        _ (m/export-db @src dump {:history? true :sort? false :chunk-size 40})
        conn (create! (mem-cfg))]
    (is (= :import/resume-unordered-source
           (refusal #(m/import-db conn dump (merge base-opts {:eids :preserve :resume? true})))))
    (is (empty? (d/q '[:find ?e :where [?e :name _]] @conn)) "before anything is written")
    (teardown conn)
    (teardown src)))

(deftest a-partial-map-is-refused-when-resumable
  (testing "What the importer allocates for an id a map does not name exists
            only in memory: a resume would allocate it again, elsewhere."
    (let [records (big-tx-records)
          partial (into {} (for [[e] records :when (and (< e const/tx0) (even? e))] [e (+ 5000 e)]))
          conn (create! (mem-cfg))]
      (is (= :import/resume-partial-mapping
             (:cause-error (ex-data (try (import-source-into conn {:resume? true :eids partial}) nil
                                         (catch Exception e e))))))
      (teardown conn))))

(deftest a-partial-map-cannot-merge-two-entities
  (testing "Uninterrupted, too: an id allocated for an unnamed entity must not
            then be handed to a named one by the map."
    (let [t (inc const/tx0)
          records [[t :db/txInstant #inst "2021-01-01" t true]
                   [100 :db/ident :name t true]
                   [100 :db/valueType :db.type/string t true]
                   [100 :db/cardinality :db.cardinality/one t true]
                   [7 :name "unnamed" t true]          ; allocated: the next free id
                   [8 :name "named" t true]]            ; mapped onto that same id (101:
                                                        ; 100 raised :max-eid to 100)
          conn (create! (mem-cfg))
          err (try (m/import-source conn (m/records->chunk-src records)
                                    {:sync? true :verify? false :eids {100 100 8 101}})
                   nil
                   (catch Exception e (ex-data e)))]
      (is (= :import/eid-collision (:cause-error err)))
      (teardown conn))))

(defn- gappy-records
  "Transaction ids with GAPS (as a Datomic source has: `tx0 + t`), and a ref to
   an earlier transaction."
  []
  (let [t (fn [k] (+ const/tx0 1 (* 1000 k)))
        tx (fn [k extra]
             (into [[(t k) :db/txInstant (java.util.Date. (+ 1609459200000 (* 1000 k))) (t k) true]]
                   (concat (for [i (range 8)] [(+ 2000 (* 10 k) i) :name (str "n" k "-" i) (t k) true])
                           extra)))]
    (vec (concat [[(t 0) :db/txInstant #inst "2021-01-01" (t 0) true]
                  [100 :db/ident :name (t 0) true]
                  [100 :db/valueType :db.type/string (t 0) true]
                  [100 :db/cardinality :db.cardinality/one (t 0) true]
                  [101 :db/ident :audit/tx (t 0) true]
                  [101 :db/valueType :db.type/ref (t 0) true]
                  [101 :db/cardinality :db.cardinality/one (t 0) true]]
                 (mapcat #(tx % []) (range 1 6))
                 ;; late: a ref to transaction 2
                 (tx 6 [[2900 :audit/tx (t 2) (t 6) true] [2900 :name "audit" (t 6) true]])))))

(defn- gappy-opts []
  {:sync? true :batch-size 10 :eids :preserve :resume? true
   :source-meta {:history? true :expected-count (count (gappy-records)) :source-id :gappy}})

(deftest non-consecutive-tx-ids-and-a-ref-to-a-transaction-survive-a-resume
  (let [ref-conn (create! (mem-cfg))
        _ (m/import-source ref-conn (m/records->chunk-src (gappy-records) 10) (gappy-opts))
        ref (fingerprint @ref-conn)
        cfg (file-cfg)
        conn (create! cfg)
        _ (is (thrown? Exception ((fail-writer-call 3)
                                  #(m/import-source conn (m/records->chunk-src (gappy-records) 10) (gappy-opts)))))
        _ (crash! conn)
        conn (open cfg)
        rep (m/import-source conn (m/records->chunk-src (gappy-records) 10) (gappy-opts))]
    (is (true? (:resumed? rep)))
    (is (= ref (fingerprint @conn)) "the same database as the uninterrupted resumable import")
    (is (= #{[(+ const/tx0 1 2000)]}
           (d/q '[:find ?tx :where [?e :audit/tx ?tx] [?e :name "audit"]] @conn))
        "the ref names transaction 2 by the source's own id")
    (is (true? (:verified? rep)))
    (teardown ref-conn)
    (teardown conn)))

(deftest a-write-between-crash-and-resume-is-refused
  (let [dump (dump!)
        cfg (file-cfg)
        conn (create! cfg)
        opts (merge base-opts {:eids :preserve :resume? true})]
    (is (thrown? Exception ((fail-writer-call 3) #(m/import-db conn dump opts))))
    (crash! conn)
    (let [conn (open cfg)]
      (d/transact conn [{:name "foreign"}])
      (is (= :import/resume-target-changed (refusal #(m/import-db conn dump opts))))
      (teardown conn))))

(deftest a-finished-import-written-to-and-reconnected
  (let [dump (dump!)
        cfg (file-cfg)
        conn (create! cfg)
        opts (merge base-opts {:eids :preserve :resume? true})
        first-rep (m/import-db conn dump opts)
        _ (crash! conn)
        conn (open cfg)
        again (m/import-db conn dump opts)]
    (is (true? (:verified? first-rep)))
    (is (true? (:verified? again)) "after a reconnect, a second call re-verifies")
    (d/transact conn [{:name "after the import"}])
    (let [later (m/import-db conn dump opts)]
      (is (= :target-changed-since-import (get-in later [:verification :reason]))
          "once written to, it says so instead of failing the count"))
    (is (< (count (pr-str (get-in @conn [:meta :datahike.import/cursor]))) 1500)
        "the cursor every later commit carries stays small")
    (teardown conn)))

(deftest two-resumers-cannot-both-apply-a-batch
  (let [dump (dump!)
        ref (reference dump {:eids :preserve})
        cfg (file-cfg)
        conn (create! cfg)
        opts (merge base-opts {:eids :preserve :resume? true})]
    (is (thrown? Exception ((fail-writer-call 2) #(m/import-db conn dump opts))))
    (crash! conn)
    (let [conn (open cfg)
          a (future (try (m/import-db conn dump opts) (catch Exception e (ex-data e))))
          b (future (try (m/import-db conn dump opts) (catch Exception e (ex-data e))))
          results [(deref a 60000 ::hung) (deref b 60000 ::hung)]]
      (is (not-any? #{::hung} results))
      (is (some :verified? results) "one of them finished")
      (is (every? #(or (:verified? %) (= :resume/conflict (:cause-error %))
                       (= :import/resume-target-changed (:cause-error %))
                       (= :import/resume-target-changed (:error %)))
                  results)
          (str "the other stopped on the compare-and-set: " (pr-str results)))
      (is (= (:history ref) (:history (fingerprint @conn))) "and nothing was applied twice")
      (teardown conn))))

(deftest offset-over-huge-ids-is-refused-on-the-streaming-path
  (let [t (inc const/tx0)
        big 13194139534312
        records [[t :db/txInstant #inst "2021-01-01" t true]
                 [100 :db/ident :name t true]
                 [100 :db/valueType :db.type/string t true]
                 [100 :db/cardinality :db.cardinality/one t true]
                 [big :name "huge" t true]]
        conn (create! (mem-cfg))
        err (try (m/import-source conn (m/records->chunk-src records)
                                  {:sync? true :verify? false :eids :offset})
                 nil (catch Exception e (ex-data e)))]
    (is (= :import/eid-above-tx0 (:cause-error err)))
    (teardown conn)))

;; ---------------------------------------------------------------------------
;; review round (Astra 6.3)

(deftest an-ordinary-transact-between-two-batches-stops-the-import
  (testing "the writer compare-and-sets the head's :max-tx as well as the
            cursor position: a transaction between two batches leaves the
            position alone, and the import keeps the source's tx ids"
    (let [dump (dump!)
          conn (create! (file-cfg))
          once (atom false)
          err (try (m/import-db conn dump (merge base-opts
                                                 {:eids :preserve :resume? true
                                                  :progress-fn (fn [{:keys [phase]}]
                                                                 (when (and (= :batch phase)
                                                                            (compare-and-set! once false true))
                                                                   (d/transact conn [{:name "interloper"}])))}))
                   nil (catch Exception e (ex-data e)))]
      (is @once "precondition: a transaction landed between two batches")
      (is (= :import/resume-target-changed (:cause-error err)) (pr-str err))
      (is (= 1 (count (d/q '[:find ?e :where [?e :name "interloper"]] @conn)))
          "the foreign transaction stays; the import stopped instead of writing over its id")
      (teardown conn))))

(defn- install-only-records
  "Transaction 2 holds nothing but a `:db.install/attribute` record, which
   replay ignores: it changes no `:max-tx`."
  []
  (let [t1 (+ const/tx0 1) t2 (+ const/tx0 2) t3 (+ const/tx0 3) t4 (+ const/tx0 4)]
    [[t1 :db/txInstant #inst "2021-01-01" t1 true]
     [100 :db/ident :name t1 true]
     [100 :db/valueType :db.type/string t1 true]
     [100 :db/cardinality :db.cardinality/one t1 true]
     [0 :db.install/attribute 100 t2 true]
     [t3 :db/txInstant #inst "2021-01-03" t3 true]
     [1000 :name "a" t3 true]
     [t4 :db/txInstant #inst "2021-01-04" t4 true]
     [1001 :name "b" t4 true]]))

(deftest the-cursor-max-tx-is-the-databases-not-the-records
  (let [opts {:sync? true :verify? false :eids :preserve :resume? true :batch-size 1
              :source-meta {:history? true :source-id :install-only}}
        src #(m/records->chunk-src (install-only-records) 100)
        cfg (file-cfg)
        conn (create! cfg)]
    ;; batch 1 = t1, batch 2 = the install-only t2; batch 3 dies
    (is (thrown? Exception ((fail-writer-call 3) #(m/import-source conn (src) opts))))
    (is (= (:max-tx @conn) (get-in @conn [:meta :datahike.import/cursor :max-tx]))
        "the cursor's :max-tx is what the database holds")
    (crash! conn)
    (let [conn (open cfg)
          rep (m/import-source conn (src) opts)]
      (is (true? (:resumed? rep)) "the import resumes its own checkpoint")
      (is (= #{["a"] ["b"]} (d/q '[:find ?n :where [_ :name ?n]] @conn)))
      (teardown conn))))

(deftest a-non-resumable-import-fails-a-malformed-chunk-before-committing-it
  (testing "the whole chunk is prepared before any of it is batched, as on main"
    (let [t (fn [i] (+ const/tx0 i))
          records (into [[(t 1) :db/txInstant #inst "2021-01-01" (t 1) true]
                         [100 :db/ident :name (t 1) true]
                         [100 :db/valueType :db.type/string (t 1) true]
                         [100 :db/cardinality :db.cardinality/one (t 1) true]]
                        (concat
                         (mapcat (fn [i] [[(t i) :db/txInstant #inst "2021-01-02" (t i) true]
                                          [(+ 1000 i) :name (str "n" i) (t i) true]])
                                 (range 2 12))
                         [[(t 12) :db/txInstant #inst "2021-01-03" (t 12) true]
                          [nil :name "malformed" (t 12) true]]))
          conn (create! (mem-cfg))
          err (try (m/import-source conn (m/records->chunk-src records 1000)
                                    {:sync? true :verify? false :batch-size 1})
                   nil (catch Exception e (ex-data e)))]
      (is (some? err) "the malformed record fails the import")
      (is (empty? (d/q '[:find ?e :where [?e :name]] @conn))
          "and no batch of its chunk was committed first")
      (teardown conn))))

(deftest a-resumable-merge-keeps-its-baseline-under-verify-false
  (testing "the merge baseline is recorded even when the first run does not
            verify, so a resume that does counts only what the import added"
    (let [t (fn [i] (+ const/tx0 10 i))
          records (into [[(t 0) :db/txInstant #inst "2021-01-01" (t 0) true]
                         [100 :db/ident :merged/name (t 0) true]
                         [100 :db/valueType :db.type/string (t 0) true]
                         [100 :db/cardinality :db.cardinality/one (t 0) true]]
                        (mapcat (fn [i] [[(t i) :db/txInstant #inst "2021-01-02" (t i) true]
                                         [(+ 1000 i) :merged/name (str "m" i) (t i) true]])
                                (range 1 20)))
          src #(m/records->chunk-src records 4)
          opts {:sync? true :batch-size 4 :eids :offset :merge? true :resume? true
                :source-meta {:history? true :source-id :merge-baseline
                              :expected-count (count records)}}
          cfg (file-cfg)
          conn (create! cfg)
          _ (d/transact conn [{:db/ident :other :db/valueType :db.type/string
                               :db/cardinality :db.cardinality/one}])
          _ (d/transact conn [{:other "already here"} {:other "and here"}])]
      (is (thrown? Exception ((fail-writer-call 3)
                              #(m/import-source conn (src) (assoc opts :verify? false)))))
      (crash! conn)
      (let [conn (open cfg)
            rep (m/import-source conn (src) opts)]
        (is (true? (:resumed? rep)))
        (is (true? (:verified? rep))
            "the resume verifies against the target as the first run found it")
        (teardown conn)))))

(deftest a-source-that-does-not-identify-itself-is-refused
  (let [records (install-only-records)
        chunk-src {:chunks [0]
                   :read (fn [_ _] records)}
        conn (create! (mem-cfg))]
    (is (= :import/resume-needs-source-id
           (refusal #(m/import-source conn chunk-src {:sync? true :verify? false :eids :preserve
                                                      :resume? true :source-meta {:history? true}}))))
    (is (not (d/q '[:find ?e . :where [?e :name]] @conn)) "nothing was written")
    (teardown conn)))

(deftest a-remote-writer-is-refused
  (testing "the cursor reaches the writer as a function; a remote writer cannot be sent one"
    (is (= :import/resume-needs-local-writer
           (refusal #(#'m/resume-cursor! {:config {:writer {:backend :kabel}}}
                                         {:source-id "s" :opts-digest "o"} {}
                                         {:resume? true :eids :preserve}))))))

(deftest a-legacy-dump-is-refused-when-resumable
  (let [f (java.io.File/createTempFile "legacy-resume-" ".cbor")]
    (with-open [in (clojure.java.io/input-stream
                    (clojure.java.io/resource "datahike/test/fixtures/legacy-dump-0.7.cbor"))]
      (clojure.java.io/copy in f))
    (let [conn (create! (mem-cfg))]
      (is (= :import/resume-unsupported-legacy-dump
             (refusal #(m/import-db conn (str f) {:sync? true :resume? true :eids :preserve}))))
      (is (not (d/q '[:find ?e . :where [?e :db/ident _] [(> ?e 1000)]] @conn)))
      (teardown conn))
    (.delete f)))

(deftest a-refused-resume-writes-no-blobs
  (testing "the resumability preflight runs before the carried blobs are restored"
    (let [cfg (fn [] (let [id (java.util.UUID/randomUUID)]
                       {:store {:backend :file :path (fs/temp-store-path! "dh-resume-blob-") :id id}
                        :schema-flexibility :write :keep-history? false}))
          scfg (cfg)
          _ (d/create-database scfg)
          src (d/connect scfg)
          bytes (.getBytes "attachment bytes" "UTF-8")
          key (blob/blob-id bytes)
          dir (fs/temp-store-path! "dh-resume-blob-dump-")]
      (d/transact src [{:db/ident :issue/title :db/valueType :db.type/string
                        :db/cardinality :db.cardinality/one}
                       {:db/ident :issue/attachment :db/valueType :db.type/store-ref
                        :db/cardinality :db.cardinality/one}])
      (with-unreferenced-writes (:id (:store scfg))
        (k/bassoc (:store @src) key bytes {:sync? true})
        (d/transact src [{:issue/title "carried" :issue/attachment key}]))
      (m/export-db @src dir {:sort? false})
      (let [conn (create! (cfg))]
        (is (= :import/resume-unordered-source
               (refusal #(m/import-db conn dir {:sync? true :resume? true :eids :preserve}))))
        (is (nil? (k/bget (:store @conn) key (fn [_] :present) {:sync? true}))
            "the blob was not written")
        (teardown conn))
      (teardown src))))

;; ---------------------------------------------------------------------------
;; verification round (Astra)

(deftest a-transact-in-the-same-group-commit-as-a-batch-stops-the-import
  (testing "the writer hands every report in a group commit the group's final
            database. Simulated: batch 2's report carries a database that also
            holds an ordinary transaction committed after it. The next batch's
            expectation comes from the cursor the writer committed, so the
            compare-and-set still sees the transaction."
    (let [dump (dump!)
          conn (create! (file-cfg))
          n (atom 0)
          orig dwriter/load-entities-migrating
          err (with-redefs [dwriter/load-entities-migrating
                            (fn [& args]
                              (let [p (apply orig args)]
                                (if (= 2 (swap! n inc))
                                  (let [rep @p
                                        _ (d/transact conn [{:name "same group"}])
                                        p2 (dt/throwable-promise)]
                                    (deliver p2 (assoc rep :db-after @conn))
                                    p2)
                                  p)))]
                (try (m/import-db conn dump (merge base-opts {:eids :preserve :resume? true}))
                     nil (catch Exception e (ex-data e))))]
      (is (= :import/resume-target-changed (:cause-error err)) (pr-str err))
      (is (= 1 (count (d/q '[:find ?e :where [?e :name "same group"]] @conn))))
      (teardown conn))))

(defn- split-records
  "Schema in t1, then t2 split by the backstop (`:max-pending 2`): `t2` is
   the records of transaction 2, t3 one more transaction."
  [t2]
  (let [t (fn [k] (+ const/tx0 k))]
    (into [[(t 1) :db/txInstant #inst "2021-01-01" (t 1) true]
           [100 :db/ident :name (t 1) true]
           [100 :db/valueType :db.type/string (t 1) true]
           [100 :db/cardinality :db.cardinality/one (t 1) true]]
          (concat (map #(conj (vec %) (t 2) true) t2)
                  [[(t 3) :db/txInstant #inst "2021-01-03" (t 3) true]
                   [1003 :name "c" (t 3) true]]))))

(defn- split-run [records k]
  (let [opts {:sync? true :verify? false :eids :preserve :resume? true :batch-size 1 :max-pending 2
              :source-meta {:history? true :source-id [:split records]}}
        src #(m/records->chunk-src records 100)
        ref (let [c (create! (mem-cfg))]
              (try (:tx-count (m/import-source c (src) opts)) (finally (teardown c))))
        cfg (file-cfg)
        conn (create! cfg)
        _ (is (thrown? Exception ((fail-writer-call k) #(m/import-source conn (src) opts))))
        cursor (get-in @conn [:meta :datahike.import/cursor])
        _ (crash! conn)
        conn (open cfg)
        rep (m/import-source conn (src) opts)]
    (teardown conn)
    {:cursor cursor :ref ref :tx-count (:tx-count rep)}))

(deftest a-split-transaction-with-an-ignored-half-is-counted-once
  (testing "the committed half holds only ignored install records"
    (let [r (split-run (split-records [[0 :db.install/attribute 100] [0 :db.install/attribute 100]
                                       [1001 :name "a"]])
                       4)]
      (is (= (+ const/tx0 2) (get-in r [:cursor :t-split])) "precondition: the crash split transaction 2")
      (is (false? (get-in r [:cursor :t-split-counted?])))
      (is (= (:ref r) (:tx-count r)))))
  (testing "the remaining half holds only ignored install records"
    (let [r (split-run (split-records [[1001 :name "a"] [1002 :name "b"]
                                       [0 :db.install/attribute 100]])
                       4)]
      (is (= (+ const/tx0 2) (get-in r [:cursor :t-split])) "precondition: the crash split transaction 2")
      (is (true? (get-in r [:cursor :t-split-counted?])))
      (is (= (:ref r) (:tx-count r))))))

(defn- copy-dir! [from to]
  (let [src (java.io.File. ^String from)]
    (doseq [^java.io.File f (file-seq src) :when (.isFile f)]
      (let [dest (java.io.File. (str to "/" (subs (.getPath f) (inc (count (.getPath src))))))]
        (.mkdirs (.getParentFile dest))
        (java.nio.file.Files/copy (.toPath f) (.toPath dest)
                                  ^"[Ljava.nio.file.CopyOption;" (make-array java.nio.file.CopyOption 0))))))

(deftest a-moved-dump-resumes
  (testing "the cursor names a chunk by the manifest's file name, not its path"
    (let [src (source-db)
          dir (fs/temp-store-path! "dh-resume-dump-a-")
          moved (fs/temp-store-path! "dh-resume-dump-b-")
          _ (m/export-db @src dir {:history? true :chunk-size 40})
          ref (reference dir {:eids :preserve})
          cfg (file-cfg)
          conn (create! cfg)
          opts (merge base-opts {:eids :preserve :resume? true})]
      (is (thrown? Exception ((fail-writer-call 3) #(m/import-db conn dir opts))))
      (crash! conn)
      (copy-dir! dir moved)
      (let [conn (open cfg)
            rep (m/import-db conn moved opts)]
        (is (true? (:resumed? rep)))
        (is (true? (:verified? rep)))
        (is (= (:history ref) (:history (fingerprint @conn))))
        (teardown conn))
      (teardown src))))

(deftest non-resumable-transaction-numbering-is-mains
  (testing "a non-resumable import advances :max-tx per metadata record, as on
            main (a transaction with two metadata attributes takes two ids);
            the resumable path keeps the source's ids instead"
    (let [t (fn [k] (+ const/tx0 k))
          records [[(t 1) :db/txInstant #inst "2021-01-01" (t 1) true]
                   [(t 1) :db.valid/from #inst "2020-01-01" (t 1) true]
                   [100 :db/ident :name (t 1) true]
                   [100 :db/valueType :db.type/string (t 1) true]
                   [100 :db/cardinality :db.cardinality/one (t 1) true]
                   [(t 2) :db/txInstant #inst "2021-01-02" (t 2) true]
                   [1000 :name "a" (t 2) true]]
          conn (create! (mem-cfg))
          _ (m/import-source conn (m/records->chunk-src records 100)
                             {:sync? true :verify? false :eids :preserve})
          tx-of-a (d/q '[:find ?tx . :where [_ :name "a" ?tx]] @conn)]
      (is (= (t 3) tx-of-a))
      (teardown conn))))

(deftest a-split-transaction-interrupted-twice-is-counted-once
  (testing "transaction 2 in three batches — data, install-only, data — with a
            crash after each of the first two: the install-only half keeps the
            earlier count"
    (let [t (fn [k] (+ const/tx0 k))
          records (split-records [[1001 :name "a"] [1002 :name "b"]
                                  [0 :db.install/attribute 100] [0 :db.install/attribute 100]
                                  [1003 :name "d"]])
          opts {:sync? true :verify? false :eids :preserve :resume? true :batch-size 1 :max-pending 2
                :source-meta {:history? true :source-id [:split-twice records]}}
          src #(m/records->chunk-src records 100)
          ref (let [c (create! (mem-cfg))]
                (try (:tx-count (m/import-source c (src) opts)) (finally (teardown c))))
          cfg (file-cfg)
          conn (create! cfg)
          _ (is (thrown? Exception ((fail-writer-call 4) #(m/import-source conn (src) opts))))
          c1 (get-in @conn [:meta :datahike.import/cursor])
          _ (crash! conn)
          conn (open cfg)
          _ (is (thrown? Exception ((fail-writer-call 2) #(m/import-source conn (src) opts))))
          c2 (get-in @conn [:meta :datahike.import/cursor])
          _ (crash! conn)
          conn (open cfg)
          rep (m/import-source conn (src) opts)]
      (is (= [(t 2) true] [(:t-split c1) (:t-split-counted? c1)]) "precondition: the data half counted it")
      (is (= [(t 2) true] [(:t-split c2) (:t-split-counted? c2)])
          "the install-only half kept the count")
      (is (= ref (:tx-count rep)))
      (teardown conn))))
