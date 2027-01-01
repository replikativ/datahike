(ns datahike.test.fusion-test
  "Index-root fusion (EXPERIMENTAL, opt-in :fuse-index-roots?): inline each
   index's root node into the db-record and skip its separate konserve write.
   Covers: per-commit object-write reduction, cold-reopen exactness (incl.
   history), GC over fused records, crypto-hash audit, and connect-time
   adoption of the stored flag."
  (:require [datahike.api :as d]
            [boring.core :as boring]
            [datahike.audit :as audit]
            [datahike.cbor :as cbor]
            [datahike.gc :as gc]
            [datahike.index.interface :as di]
            [datahike.writing :as dw]
            [konserve.core :as k]
            [superv.async :refer [<?? S]]
            [clojure.test :refer [deftest is testing]])
  (:import [java.lang.ref Reference]
           [org.replikativ.persistent_sorted_set PersistentSortedSet]))

(defn- mk-cfg [label extra]
  (merge {:store {:backend :file
                  :path (str (System/getProperty "java.io.tmpdir") "/dh-fusion-test-" label "-" (java.util.UUID/randomUUID))
                  :id (java.util.UUID/randomUUID)}
          :schema-flexibility :read :keep-history? true
          :writer {:backend :self :writer-ownership :exclusive}}
         extra))

(defn- count-keys [store] (count (k/keys store {:sync? true})))

(defn- build!
  "300 entities bulk, then 20 small update commits; returns net new objects for
   the 20 commits."
  [conn]
  (d/transact conn (vec (for [i (range 300)] {:db/id (inc i) :n i})))
  (let [before (count-keys (:store @conn))]
    (dotimes [i 20] (d/transact conn [{:db/id (inc i) :n (+ 1000 i)}]))
    (- (count-keys (:store @conn)) before)))

(defn- check-data [db]
  (and (= 300 (d/q '[:find (count ?e) . :where [?e :n _]] db))
       (= 20  (d/q '[:find (count ?e) . :where [?e :n ?v] [(>= ?v 1000)]] db))
       (= 320 (d/q '[:find (count ?v) . :with ?e :where [?e :n ?v]] (d/history db)))))

(deftest fusion-write-reduction-and-roundtrip
  (testing "fusion writes fewer objects per commit and cold-reopens exactly"
    (let [run (fn [extra]
                (let [cfg (mk-cfg (str "wr" (hash extra)) extra)]
                  (when (d/database-exists? cfg) (d/delete-database cfg))
                  (d/create-database cfg)
                  (let [conn (d/connect cfg)
                        growth (build! conn)]
                    (d/release conn)
                    (let [conn (d/connect cfg)
                          ok?  (check-data @conn)]
                      (d/release conn)
                      (d/delete-database cfg)
                      [growth ok?]))))
          [g-off ok-off] (run {})
          [g-on  ok-on]  (run {:fuse-index-roots? true})]
      (is ok-off "unfused store reopens exactly")
      (is ok-on "fused store reopens exactly (incl. history)")
      (is (< g-on g-off)
          (str "fusion writes fewer objects (" g-on " vs " g-off ")"))
      ;; at the default branching-factor every index is a single leaf root, so
      ;; fusion inlines the whole index: net growth = the commit-id record only
      (is (= 20 g-on) "single-leaf indexes fully inline: 1 object (the cid) per commit"))))

(deftest a-database-sent-to-a-peer-brings-its-inlined-roots
  (doseq [crypto? [false true]]
    (let [cfg (mk-cfg "wire" {:fuse-index-roots? true :crypto-hash? crypto?
                              :index-config {:branching-factor 16}})
          _ (d/create-database cfg)
          conn (d/connect cfg)
          reg (cbor/registry)
          _ (build! conn)
          sent (boring/encode @conn {:registry reg})
          report (boring/encode (d/transact conn [{:db/id 1 :n 7}]) {:registry reg})
          ;; a later commit, so that no record holds the roots that were sent as its head
          _ (d/transact conn [{:db/id 1 :n 8}])
          _ (d/release conn)
          peer (d/connect cfg)
          store (:store @peer)]
      (cbor/register-store! (:store cfg) store)
      (try
        (is (check-data (boring/decode sent {:registry reg})))
        (let [{:keys [db-before db-after]} (boring/decode report {:registry reg})
              n #(d/q '[:find ?n . :where [1 :n ?n]] (dw/stored->db % store))]
          (is (= [1000 7] [(n db-before) (n db-after)])))
        (finally
          (cbor/unregister-store! (:store cfg))
          (d/release peer)
          (d/delete-database cfg))))))

(deftest fusion-gc-and-crypto-audit
  (testing "GC walks fused records; crypto deep audit verifies the inlined root"
    (let [cfg (mk-cfg "gc-crypto" {:fuse-index-roots? true :crypto-hash? true
                                   :index-config {:diff-buf-size 64 :branching-factor 16}})]
      (when (d/database-exists? cfg) (d/delete-database cfg))
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (build! conn)
        (d/release conn))
      (let [conn (d/connect cfg)]
        (is (= :ok (:status (audit/verify-chain @conn nil {:deep? true})))
            "cold deep verify over fused+diff-buf store")
        ;; full-range GC: sweeps commits older than now except branch heads;
        ;; must walk the fused records (seeded roots) without raising
        (<?? S (gc/gc-storage! @conn (java.util.Date.)))
        (d/release conn))
      (let [conn (d/connect cfg)]
        (is (check-data @conn) "data exact after GC + cold reopen")
        ;; full-range GC sweeps old commit records (heads retained), so the
        ;; chain walk is legitimately :incomplete — the bytes-level deep
        ;; verification of the surviving head is what fusion must preserve
        (let [res (audit/verify-chain @conn nil {:deep? true})]
          (is (= :ok (get-in res [:deep :status]))
              "head deep verify still :ok after GC"))
        (d/release conn))
      (d/delete-database cfg))))

(deftest fusion-connect-adoption
  (testing ":fuse-index-roots? is adopted from the stored config on reconnect"
    (let [cfg (mk-cfg "adopt" {:fuse-index-roots? true})]
      (when (d/database-exists? cfg) (d/delete-database cfg))
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (d/transact conn [{:db/id 1 :n 1}])
        (d/release conn))
      (let [conn (d/connect (dissoc cfg :fuse-index-roots?))]
        (is (true? (:fuse-index-roots? (:config @conn))) "stored flag adopted")
        (d/transact conn [{:db/id 2 :n 2}])
        (is (= 2 (d/q '[:find (count ?e) . :where [?e :n _]] @conn)))
        (d/release conn))
      (d/delete-database cfg))))

(defn- forget-nodes!
  "Do to the indexes of `db` what the garbage collector may do at any time when
   memory is short, and empty the node cache."
  [db]
  (doseq [k [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet]
          :let [root (.-_root ^PersistentSortedSet (get db k))]
          :when (instance? Reference root)]
    (.clear ^Reference root))
  (reset! (-> db :store :storage :cache) @(di/make-node-cache 10)))

(deftest fused-roots-outlive-the-node-cache
  ;; A fused root is no object of its own in the store: the database that is open
  ;; has to hold on to it.
  (doseq [index-config [{} {:diff-buf-size 256}]]
    (testing (pr-str index-config)
      (let [cfg (mk-cfg "evicted" {:fuse-index-roots? true :index-config index-config})]
        (d/create-database cfg)
        (let [conn (d/connect cfg)]
          (build! conn)
          (forget-nodes! @conn)
          (is (check-data @conn) "reads after a commit")
          (forget-nodes! @conn)
          (d/transact conn [{:db/id 1 :n 1000}])
          (forget-nodes! @conn)
          (is (check-data @conn) "after a commit that leaves some indexes as they were")
          (d/release conn))
        (let [conn (d/connect cfg)]
          (dotimes [_ 2]
            (is (check-data @conn) "reads after connecting")
            (forget-nodes! @conn))
          (d/transact conn [{:db/id 1 :n 0}])
          (forget-nodes! @conn)
          (is (= 0 (:n (d/entity @conn 1))) "commits after connecting")
          (d/release conn))
        (d/delete-database cfg)))))
