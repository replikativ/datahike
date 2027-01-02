(ns datahike.test.audit-verify-test
  "End-to-end test for `datahike.audit/verify-chain`.

   Sets up a real :file-backend db with `:crypto-hash? true`, transacts
   a few commits, then exercises:

     - clean walk: verify-chain reports :status :ok
     - tamper detection: rewriting a non-head stored commit (e.g. its
       :max-tx) makes that commit's cid mismatch on recompute
     - advisory mode: when :crypto-hash? is off, walk completes but
       per-commit status is :advisory and overall status is :advisory
     - explicit head-cid: caller can pass a specific cid to start from"
  #?(:cljs (:require [cljs.test :as t :refer-macros [is deftest testing]]
                     [datahike.api :as d]
                     [datahike.audit :as audit]
                     [datahike.index.audit :as idx-audit]
                     [konserve.core :as k])
     :clj  (:require [clojure.test :as t :refer [is deftest testing]]
                     [datahike.api :as d]
                     [datahike.audit :as audit]
                     [datahike.commit-delta :as delta]
                     [datahike.datom :as dd]
                     [datahike.index.audit :as idx-audit]
                     [datahike.store-header]
                     [konserve.core :as k]
                     [org.replikativ.persistent-sorted-set.impl.nodes :as nodes])))

#?(:clj
   (defn- temp-store-path []
     (str (System/getProperty "java.io.tmpdir") "/datahike-audit-verify-"
          (java.util.UUID/randomUUID))))

(defn- file-cfg
  "Persistent file-store config — required, since :crypto-hash? is a
   no-op on the memory backend."
  [crypto-hash?]
  {:store              {:backend :file
                        :path    #?(:clj (temp-store-path) :cljs nil)
                        :id      #?(:clj (java.util.UUID/randomUUID)
                                    :cljs (random-uuid))}
   :crypto-hash?       crypto-hash?
   :keep-history?      true
   :schema-flexibility :write
   :index              :datahike.index/persistent-set})

(defn- bootstrap [crypto?]
  (let [cfg (file-cfg crypto?)]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (d/transact conn [{:db/ident :name :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}])
      (d/transact conn [{:name "alice"}])
      (d/transact conn [{:name "bob"}])
      [conn cfg])))

(defn- cleanup [conn cfg]
  (d/release conn)
  (d/delete-database cfg))

;; ============================================================================

(deftest clean-chain-verifies-ok
  (let [[conn cfg] (bootstrap true)]
    (try
      (let [report (audit/verify-chain (d/db conn))]
        (is (= :ok (:status report)))
        (is (audit/ok? report))
        (is (zero? (count (:mismatches report))))
        (is (zero? (count (:missing report))))
        (is (every? #{:ok} (map :status (:commits report))))
        (is (>= (count (:commits report)) 4)
            "genesis + schema + alice + bob = 4 commits at least"))
      (finally (cleanup conn cfg)))))

(deftest tamper-on-non-head-commit-is-detected
  (let [[conn cfg] (bootstrap true)]
    (try
      (let [db (d/db conn)
            head (get-in db [:meta :datahike/commit-id])
            head-stored (k/get (:store db) [:commit head] nil {:sync? true})
            ;; Pick the immediate parent and rewrite its :max-tx field
            target-cid (first (-> head-stored :meta :datahike/parents))
            target-stored (k/get (:store db) [:commit target-cid] nil {:sync? true})
            tampered (assoc target-stored :max-tx 999999)
            _ (k/assoc (:store db) [:commit target-cid] tampered {:sync? true})
            report (audit/verify-chain db)]
        (is (= :mismatch (:status report)))
        (is (false? (audit/ok? report)))
        (is (= 1 (count (:mismatches report))))
        (is (= target-cid (-> report :mismatches first :cid)))
        (is (not= target-cid (-> report :mismatches first :recomputed))
            "recomputed cid differs from stored cid (the tamper signal)"))
      (finally (cleanup conn cfg)))))

(deftest non-crypto-hash-mode-is-advisory
  (let [[conn cfg] (bootstrap false)]
    (try
      (let [report (audit/verify-chain (d/db conn))]
        (is (= :advisory (:status report))
            "without :crypto-hash?, the chain can be walked but not verified")
        (is (every? #{:advisory} (map :status (:commits report))))
        (is (every? #{:crypto-hash-disabled} (map :reason (:commits report)))))
      (finally (cleanup conn cfg)))))

(deftest verify-from-explicit-head-cid
  (let [[conn cfg] (bootstrap true)]
    (try
      (let [db (d/db conn)
            head (get-in db [:meta :datahike/commit-id])
            ;; Use a known earlier cid (the immediate parent) as the head
            prev-cid (first (-> db :meta :datahike/parents))
            report (audit/verify-chain db prev-cid)]
        (is (= :ok (:status report)))
        (is (= prev-cid (:head report)))
        (is (every? (fn [e] (not= head (:cid e))) (:commits report))
            "walking from prev-cid never visits head"))
      (finally (cleanup conn cfg)))))

(deftest non-db-input-throws
  (testing "verify-chain refuses anything that isn't a db value"
    (let [[conn cfg] (bootstrap true)]
      (try
        (is (thrown-with-msg? clojure.lang.ExceptionInfo
                              #"expected a db value"
                              (audit/verify-chain conn)))
        (finally (cleanup conn cfg))))))

;; ============================================================================
;; Secondary-index integration — only run when stratum is on the classpath.
;; Stratum's default generation UUID is immutable but opaque. It therefore
;; exercises the honest advisory path while still proving that detectable
;; commit-record tampering takes precedence over incomplete secondary audit.
;; ============================================================================

#?(:clj
   (def ^:private stratum-available?
     (try (require '[datahike.index.secondary.stratum]) true
          (catch Throwable _ false))))

#?(:clj
   (when stratum-available?
     (defn- bootstrap-stratum []
       (let [cfg (file-cfg true)]
         (d/create-database cfg)
         (let [conn (d/connect cfg)]
           (d/transact conn [{:db/ident :p/name :db/valueType :db.type/string
                              :db/cardinality :db.cardinality/one}
                             {:db/ident :p/age :db/valueType :db.type/long
                              :db/cardinality :db.cardinality/one}])
           (d/transact conn [{:db/ident :idx/strat
                              :db.secondary/type :stratum
                              :db.secondary/attrs [:p/name :p/age]}])
           (d/transact conn [{:p/name "Alice" :p/age 30}
                             {:p/name "Bob" :p/age 25}])
           [conn cfg])))))

#?(:clj
   (when stratum-available?
     (deftest stratum-secondary-is-advisory-until-generations-are-content-addressed
       (testing "an opaque Stratum generation ID is not mislabeled as a
                 content-addressed Merkle root"
         (let [[conn cfg] (bootstrap-stratum)]
           (try
             (let [db (d/db conn)
                   head (get-in db [:meta :datahike/commit-id])
                   stored (k/get (:store db) [:commit head] nil {:sync? true})
                   strat-root (get-in stored [:merkle-roots :secondary :idx/strat])
                   strat-key (get-in stored [:secondary-index-keys :idx/strat])
                   report (audit/verify-chain db)]
               (is (nil? strat-root))
               (is (uuid? (:dataset-commit-id strat-key)))
               (is (= :advisory (:status report)))
               (is (= :secondary-not-audit-grade
                      (->> (:commits report)
                           (keep :reason)
                           (filter #{:secondary-not-audit-grade})
                           first))))
             (finally (cleanup conn cfg))))))

     (deftest stratum-deep-verify-ok
       (testing ":deep? true succeeds when primary storage is intact.
                 Stratum's opaque generation ID keeps the chain advisory,
                 while deep verification reports the unsupported secondary
                 without inventing a mismatch."
         (let [[conn cfg] (bootstrap-stratum)]
           (try
             (let [r (audit/verify-chain (d/db conn) nil {:deep? true})
                   strat-uns (first (filter #(= :idx/strat (:index %))
                                            (-> r :deep :unsupported)))]
               (is (= :advisory (:status r))
                   "opaque secondary generations cannot make an audit-grade chain")
               (is (= :ok (-> r :deep :status)))
               (is (empty? (-> r :deep :diffs)) "no diffs")
               (is (some? strat-uns)
                   "stratum surfaces under :unsupported")
               (is (contains? #{:advisory :stratum-audit-unavailable
                                :stratum-generation-id-not-content-addressed
                                :no-store :unsynced}
                              (:reason strat-uns))
                   "reason depends on whether stratum.audit is loaded
                    and whether the dataset opted into :crypto-hash?"))
             (finally (cleanup conn cfg))))))

     (deftest stratum-secondary-root-tampering-detected
       (testing "rewriting the stored :merkle-roots :secondary entry
                 makes the recomputed cid diverge (layer-1 catches it)"
         (let [[conn cfg] (bootstrap-stratum)]
           (try
             (let [db (d/db conn)
                   head (get-in db [:meta :datahike/commit-id])
                   head-stored (k/get (:store db) [:commit head] nil {:sync? true})
                   tampered (assoc-in head-stored
                                      [:merkle-roots :secondary :idx/strat]
                                      #?(:clj  (java.util.UUID/randomUUID)
                                         :cljs (random-uuid)))
                   _ (k/assoc (:store db) [:commit head] tampered {:sync? true})
                   ;; verify-chain starts from db's in-memory head cid; the
                   ;; recompute now reads the tampered stored commit and
                   ;; will produce a different cid.
                   report (audit/verify-chain db)]
               (is (= :mismatch (:status report)))
               (is (= 1 (count (:mismatches report))))
               (is (= head (-> report :mismatches first :cid))))
             (finally (cleanup conn cfg))))))

     (deftest stratum-tamper-detected
       (testing "rewriting a non-head commit makes the chain mismatch
                 even when the commit referenced a secondary index"
         (let [[conn cfg] (bootstrap-stratum)]
           (try
             (let [db (d/db conn)
                   head (get-in db [:meta :datahike/commit-id])
                   head-stored (k/get (:store db) [:commit head] nil {:sync? true})
                   target-cid (first (-> head-stored :meta :datahike/parents))
                   target-stored (k/get (:store db) [:commit target-cid] nil {:sync? true})
                   tampered (assoc target-stored :max-tx 999999)
                   _ (k/assoc (:store db) [:commit target-cid] tampered {:sync? true})
                   report (audit/verify-chain db)]
               (is (= :mismatch (:status report)))
               (is (= 1 (count (:mismatches report))))
               (is (= target-cid (-> report :mismatches first :cid))))
             (finally (cleanup conn cfg))))))))

;; ============================================================================
;; Proximum end-to-end through commit!. The whole point of this test is to
;; drive `d/transact` so it goes through `commit!` → `db->stored` → the
;; Proximum generation sealing. If the bridge calls the wrong sync! (an
;; earlier regression invoked the low-level VectorStore sync! against the
;; HnswIndex, NPE'd, and got past CI because no existing test exercised
;; this path), we catch it here.
;;
;; We don't transact any embedding values — registering the secondary alone
;; is enough to exercise the flush. Transacting actual float-array values
;; would require either type=bytes (won't hash for the merkle leaf) or
;; schema-flexibility :read with a hasch coercion for [F (separate issue).
;; ============================================================================

#?(:clj
   (def ^:private proximum-available?
     (try (require 'datahike.index.secondary.proximum) true
          (catch Throwable _ false))))

#?(:clj
   (when proximum-available?
     (deftest proximum-secondary-contributes-merkle-root
       (testing "a crypto-addressed proximum generation surfaces under
                 :merkle-roots :secondary; audit walks clean. Regression guard for the
                 NPE caused by calling the wrong (VectorStore-shaped)
                 sync! against the HnswIndex while sealing."
         (let [cfg (file-cfg true)]
           (d/create-database cfg)
           (let [conn (d/connect cfg)]
             (try
               (d/transact conn
                           [{:db/ident :idx/vectors
                             :db.secondary/type :proximum
                             :db.secondary/attrs [:person/embedding]
                             :db.secondary/config
                             {:dim 4 :distance :cosine
                              :store-config {:backend :memory
                                             :id (java.util.UUID/randomUUID)}
                              :crypto-hash? true}}])
               (let [db (d/db conn)
                     head (get-in db [:meta :datahike/commit-id])
                     stored (k/get (:store db) [:commit head] nil {:sync? true})
                     prox-root (get-in stored [:merkle-roots :secondary :idx/vectors])
                     prox-key (get-in stored [:secondary-index-keys :idx/vectors])
                     report (audit/verify-chain db)]
                 (is (some? prox-root)
                     "proximum must contribute a non-nil merkle-root")
                 (is (uuid? prox-root))
                 (is (= prox-root (:generation-id prox-key))
                     "the immutable generation id and folded root match")
                 (is (not (contains? prox-key :generation-strategy))
                     "local cache mechanics are not persisted as root semantics")
                 (is (= :ok (:status report))
                     "with proximum contributing a real root, audit walks clean"))
               (finally (cleanup conn cfg)))))))))

;; ============================================================================
;; Detached Scriptum snapshots are content-addressed independently of the
;; adapter's optional tuning flags. Even the empty ready state has a real root.
;; ============================================================================

;; ============================================================================
;; Deep-verify mismatch path via a fake IAuditable index.
;; This exercises `audit/verify-chain :deep? true`'s handling of a
;; library-side `:audit/merkle-mismatch` signal without depending on a
;; specific backend's working crypto-hash path through datahike.
;; ============================================================================

(deftest deep-verify-mismatch-from-fake-index
  (testing ":deep? reports :mismatch when an IAuditable impl returns
            :status :mismatch from -recompute-merkle-root"
    (let [[conn cfg] (bootstrap true)]
      (try
        (let [db (d/db conn)
              fake-stored-root #?(:clj (java.util.UUID/randomUUID) :cljs (random-uuid))
              ;; Splice a fake secondary index into the live db + stored
              ;; commit so the auditor walks it. The fake's
              ;; -recompute-merkle-root returns a :mismatch result map.
              fake-index (reify
                           idx-audit/IAuditable
                           (-merkle-root [_] fake-stored-root)
                           (-recompute-merkle-root [_]
                             {:status :mismatch
                              :root nil
                              :errors [{:type :audit/merkle-mismatch
                                        :details :fake}]}))
              db-with-fake (assoc db :secondary-indices {:idx/fake fake-index})
              head (get-in db [:meta :datahike/commit-id])
              head-stored (k/get (:store db) [:commit head] nil {:sync? true})
              stored-with-fake (assoc-in head-stored [:merkle-roots :secondary :idx/fake]
                                         fake-stored-root)
              _ (k/assoc (:store db) [:commit head] stored-with-fake {:sync? true})
              r (audit/verify-chain db-with-fake nil {:deep? true})]
          (is (= :mismatch (:status r)))
          (is (= :mismatch (-> r :deep :status)))
          (is (some #(= :idx/fake (:index %)) (-> r :deep :diffs))
              "the fake index is flagged in :diffs"))
        (finally (cleanup conn cfg))))))

(deftest deep-verify-reports-a-stored-secondary-with-no-live-adapter
  (testing "a missing live adapter is visible in the deep report, not silently omitted"
    (let [[conn cfg] (bootstrap true)]
      (try
        (let [db (d/db conn)
              head (get-in db [:meta :datahike/commit-id])
              stored (k/get (:store db) [:commit head] nil {:sync? true})
              root #?(:clj (java.util.UUID/randomUUID) :cljs (random-uuid))
              stored' (assoc-in stored [:merkle-roots :secondary :idx/missing] root)
              _ (k/assoc (:store db) [:commit head] stored' {:sync? true})
              report (audit/verify-chain db nil {:deep? true})]
          (is (= :secondary-index-unavailable
                 (->> report :deep :unsupported
                      (some #(when (= :idx/missing (:index %)) (:reason %))))))
          (is (= :ok (get-in report [:deep :status]))
              "unsupported is advisory but explicit"))
        (finally (cleanup conn cfg))))))

;; ============================================================================
;; PSS deep-verify — actual walk of konserve nodes, with tampering directly
;; at the underlying store. These exercise the per-index
;; `-recompute-merkle-root` walker in datahike.index.persistent-set, not just
;; the protocol contract.
;; ============================================================================

#?(:clj
   (defn- tamper-leaf!
     "Overwrite one leaf in `pset`'s konserve store: read the leaf at
      `leaf-addr`, perturb its first datom's :v, and write the modified
      Leaf back at the SAME address — so the address no longer matches
      the content. Returns the leaf address that was tampered."
     [store leaf-addr]
     (let [orig          (k/get store leaf-addr nil {:sync? true})
           keys-list     (vec (.keys ^org.replikativ.persistent_sorted_set.Leaf orig))
           first-d       (first keys-list)
           tampered-d    (dd/datom (:e first-d) (:a first-d)
                                   (str (:v first-d) "-TAMPERED")
                                   (:tx first-d) (:added first-d))
           tampered-keys (java.util.Arrays/asList
                          (into-array Object (cons tampered-d (rest keys-list))))
           settings      (.-_settings ^org.replikativ.persistent_sorted_set.Leaf orig)
           tampered-leaf (org.replikativ.persistent_sorted_set.Leaf.
                          tampered-keys settings)]
       (k/assoc store leaf-addr tampered-leaf {:sync? true})
       leaf-addr)))

#?(:clj
   (defn- bootstrap-pss-deep
     "Build a file-backed db with enough datoms to force a multi-level
      PSS B-tree (root Branch + child Leaves) under :crypto-hash?. Every commit is
      a checkpoint, so that the roots are nodes in the store.
      Returns [conn cfg]."
     []
     (let [cfg (file-cfg true)]
       (d/create-database cfg)
       (let [conn (d/connect cfg)]
         (d/transact conn [{:db/ident :name :db/valueType :db.type/string
                            :db/cardinality :db.cardinality/one}])
         ;; ~5000 datoms across batches → branching factor 512 forces a Branch root
         (with-redefs [delta/max-commits 1]
           (doseq [batch (partition-all 1000 (range 5000))]
             (d/transact conn (vec (for [i batch] {:name (str "u" i)})))))
         [conn cfg]))))

#?(:clj
   (deftest pss-deep-verify-clean-is-ok
     (testing ":deep? true on an untampered PSS-backed db reports :ok"
       (let [[conn cfg] (bootstrap-pss-deep)]
         (try
           (let [r (audit/verify-chain (d/db conn) nil {:deep? true})]
             (is (= :ok (:status r)))
             (is (= :ok (-> r :deep :status)))
             (is (empty? (-> r :deep :diffs))))
           (finally (cleanup conn cfg)))))))

#?(:clj
   (deftest pss-deep-verify-detects-leaf-tampering
     (testing "rewriting a single PSS leaf at the konserve store level
               makes :deep? true report :mismatch with the affected
               primary index in :diffs"
       (let [[conn cfg] (bootstrap-pss-deep)]
         (try
           (let [db        (d/db conn)
                 store     (:store db)
                 root-addr (idx-audit/-merkle-root (:eavt db))
                 ^org.replikativ.persistent_sorted_set.Branch root-node
                 (k/get store root-addr nil {:sync? true})
                 leaf-addr (first (.addresses root-node))
                 _ (tamper-leaf! store leaf-addr)]
             ;; Drop the live conn so subsequent reads cannot serve a hot,
             ;; pre-tamper copy from the writer's in-memory CachedStorage.
             (d/release conn)
             (let [conn2 (d/connect cfg)
                   r     (audit/verify-chain (d/db conn2) nil {:deep? true})
                   diffs (-> r :deep :diffs)
                   eavt-diff (first (filter #(= :eavt-key (:index %)) diffs))
                   first-err (-> eavt-diff :errors first)]
               (is (= :mismatch (:status r))
                   "deep tampering must surface as overall :mismatch")
               (is (= :mismatch (-> r :deep :status)))
               (is (some? eavt-diff)
                   ":eavt-key (the index we tampered through) must appear in :diffs")
               (is (= :audit/merkle-mismatch (:type first-err)))
               (is (= leaf-addr (:expected first-err))
                   "the mismatch points at the actual tampered address")
               (is (every? #(= leaf-addr (-> % :errors first :expected)) diffs)
                   "all diffs (e.g. temporal-eavt sharing the same leaf
                    by content-address) point at the same physical leaf")
               (d/release conn2)))
           (finally (try (d/delete-database cfg) (catch Throwable _))))))))

#?(:clj
   (deftest pss-deep-verify-detects-branch-tampering
     (testing "rewriting a PSS branch (changing one of its child
               addresses to a bogus uuid) is also detected"
       (let [[conn cfg] (bootstrap-pss-deep)]
         (try
           (let [db        (d/db conn)
                 store     (:store db)
                 root-addr (idx-audit/-merkle-root (:eavt db))
                 ^org.replikativ.persistent_sorted_set.Branch root-node
                 (k/get store root-addr nil {:sync? true})
                 keys-list (.keys root-node)
                 keys-arr  (.toArray keys-list (make-array Object 0))
                 addrs     (.addresses root-node)
                 new-addrs-arr (into-array Object
                                           (cons (java.util.UUID/randomUUID)
                                                 (rest addrs)))
                 settings  (.-_settings root-node)
                 tampered  (org.replikativ.persistent_sorted_set.Branch.
                            (.level root-node)
                            (count keys-list)
                            keys-arr
                            new-addrs-arr
                            nil
                            settings)
                 _ (k/assoc store root-addr tampered {:sync? true})]
             (d/release conn)
             (let [conn2 (d/connect cfg)
                   r     (audit/verify-chain (d/db conn2) nil {:deep? true})
                   diffs (-> r :deep :diffs)
                   eavt-diff (first (filter #(= :eavt-key (:index %)) diffs))
                   first-err (-> eavt-diff :errors first)]
               (is (= :mismatch (:status r)))
               (is (some? eavt-diff))
               (is (= :audit/merkle-mismatch (:type first-err)))
               (is (= root-addr (:expected first-err))
                   "we tampered the root branch itself; mismatch is at root")
               (d/release conn2)))
           (finally (try (d/delete-database cfg) (catch Throwable _))))))))

#?(:clj
   (def ^:private scriptum-available?
     (try (require '[datahike.index.secondary.scriptum]) true
          (catch Throwable _ false))))

#?(:clj
   (when scriptum-available?
     (deftest scriptum-detached-generation-is-audit-grade-by-default
       (testing "a detached Scriptum generation has a content root without an
                 additional adapter crypto flag"
         (let [cfg (file-cfg true)]
           (d/create-database cfg)
           (let [conn (d/connect cfg)]
             (try
               (d/transact conn [{:db/ident :p/name :db/valueType :db.type/string
                                  :db/cardinality :db.cardinality/one}])
               (d/transact conn [{:db/ident :idx/sc :db.secondary/type :scriptum
                                  :db.secondary/attrs [:p/name]}])
               (d/transact conn [{:p/name "Alice"}])
               (let [db (d/db conn)
                     stored-head (k/get (:store db)
                                        [:commit (get-in db [:meta :datahike/commit-id])]
                                        nil {:sync? true})
                     sc-root (get-in stored-head [:merkle-roots :secondary :idx/sc])
                     report (audit/verify-chain db nil {:deep? true})]
                 (is (uuid? sc-root))
                 (is (= :ok (:status report)))
                 (is (= :ok (get-in report [:deep :status]))))
               (finally (cleanup conn cfg)))))))))

#?(:clj
   (when scriptum-available?
     (deftest scriptum-with-crypto-hash-is-audit-grade
       (testing "scriptum opted into :crypto-hash? exposes :merkle-root
                 and audit walks :ok end-to-end"
         (let [cfg (file-cfg true)
               scriptum-path (str (System/getProperty "java.io.tmpdir")
                                  "/scriptum-audit-"
                                  (java.util.UUID/randomUUID))]
           (d/create-database cfg)
           (let [conn (d/connect cfg)]
             (try
               (d/transact conn [{:db/ident :p/name :db/valueType :db.type/string
                                  :db/cardinality :db.cardinality/one}])
               (d/transact conn [{:db/ident :idx/sc :db.secondary/type :scriptum
                                  :db.secondary/attrs [:p/name]
                                  :db.secondary/config {:path scriptum-path
                                                        :crypto-hash? true}}])
               (d/transact conn [{:p/name "Alice"}])
               (let [db (d/db conn)
                     stored-head (k/get (:store db)
                                        [:commit (get-in db [:meta :datahike/commit-id])]
                                        nil {:sync? true})
                     sc-root (get-in stored-head [:merkle-roots :secondary :idx/sc])
                     report (audit/verify-chain db nil {:deep? true})]
                 (is (some? sc-root)
                     "scriptum's :content-hash should reach merkle-roots")
                 (is (uuid? sc-root))
                 (is (= :ok (:status report))
                     "every commit verifies cleanly with audit-grade scriptum")
                 (is (= :ok (get-in report [:deep :status]))))
               (finally (cleanup conn cfg)))))))))

#?(:clj
   (deftest an-address-covers-the-whole-node
     (let [[conn cfg] (bootstrap-pss-deep)]
       (try
         (let [db     (d/db conn)
               store  (:store db)
               status #(get-in (audit/verify-chain db nil {:deep? true}) [:deep :status])
               addr   (idx-audit/-merkle-root (:eavt db))
               node   (k/get store addr nil {:sync? true})
               blob   (nodes/node->blob node)
               ;; written past the storage, under the address the original has
               store! (fn [blob]
                        (k/assoc store addr (nodes/blob->branch (nodes/reader-context {}) blob)
                                 {:sync? true}))]
           (is (nodes/branch? node))
           (is (uuid? (nodes/salt node)))
           (doseq [[what changed]
                   {"a separator key" (update blob :keys update 0
                                              (fn [d] (dd/datom (dec (:e d)) (:a d) (:v d) (:tx d) (:added d))))
                    "a child's address" (update blob :addresses assoc 0 (peek (:addresses blob)))
                    "the count of elements" (update blob :subtree-count inc)
                    "the branching factor" (assoc blob :branching-factor 8)
                    "the salt" (assoc blob :salt (random-uuid))}]
             (testing what
               (store! changed)
               (is (= :mismatch (status)))))
           (store! blob)
           (is (= :ok (status)) "and the original is accepted again"))
         (finally (cleanup conn cfg))))))

#?(:clj
   (deftest equal-content-has-its-own-address-each-time
     (let [[a cfg-a] (bootstrap true)
           [b cfg-b] (bootstrap true)]
       (try
         (let [roots (fn [conn] (map #(idx-audit/-merkle-root (get @conn %)) [:eavt :aevt]))
               before (roots a)]
           (is (not-any? (set before) (roots b)) "in two stores")
           (d/transact a [{:db/id 17592186059999 :name "x"}])
           (d/transact a [[:db/retractEntity 17592186059999]])
           (is (not-any? (set before) (roots a)) "and when a database returns to it"))
         (finally (cleanup a cfg-a) (cleanup b cfg-b))))))

#?(:clj
   (deftest a-commit-id-covers-what-reads-depend-on
     (let [[conn cfg] (bootstrap-pss-deep)]
       (try
         (let [db      (d/db conn)
               store   (:store db)
               cid     (get-in db [:meta :datahike/commit-id])
               parent  (first (get-in db [:meta :datahike/parents]))
               read    #(k/get store % nil {:sync? true})
               report  #(try (audit/verify-chain db nil {:deep? true})
                             (catch Exception e {:status (:error (ex-data e))}))
               ;; the status while `key` holds another value
               while-changed (fn [key f]
                               (let [value (read key)]
                                 (k/assoc store key (f value) {:sync? true})
                                 (try (:status (report))
                                      (finally (k/assoc store key value {:sync? true})))))
               schema-key [:schema (:schema-meta-key (read [:commit cid]))]]
           (is (= :ok (:status (report))))
           (testing "the schema"
             (is (= :mismatch (while-changed schema-key #(assoc-in % [:schema :name :db/doc] "changed"))))
             (is (= :mismatch (while-changed schema-key #(dissoc % :salt)))))
           (testing "the state of the allocator and the counts"
             (doseq [k [:max-tx :max-t :max-schema-id :tx-count :op-count]]
               (is (= :mismatch (while-changed [:commit cid] #(update % k inc))) (str k))))
           (testing "a sound record under the id of another commit"
             (is (= :mismatch (while-changed [:commit cid] (constantly (read [:commit parent]))))))
           (testing "the header"
             (is (= :datahike.store/header-replaced
                    (while-changed [:header] #(assoc-in % [:settings :max-string-length] 123))))
             (is (= :datahike.store/lineage-changed
                    (while-changed [:header] #(assoc-in % [:database :id] (random-uuid))))))
           (testing "the header, as a connection that came later has read it"
             (let [header (read [:header])]
               (d/release conn)
               (let [changed (datahike.store-header/mark-opened
                              store (assoc-in header [:settings :max-string-length] 123))]
                 (k/assoc store [:header] (:header (datahike.store-header/opened changed)) {:sync? true})
                 (is (= :mismatch (:status (audit/verify-chain (assoc db :store changed)))))
                 (k/assoc store [:header] header {:sync? true}))))
           (is (= :ok (:status (report)))))
         (finally (cleanup conn cfg))))))

#?(:clj
   (deftest a-version-that-is-not-known-does-not-change-the-id
     (with-redefs [datahike.store-header/writer-versions
                   (assoc datahike.store-header/writer-versions :konserve/version nil)]
       (let [[conn cfg] (bootstrap true)]
         (try
           (is (= :ok (:status (audit/verify-chain @conn nil {:deep? true}))))
           (finally (cleanup conn cfg)))))))
