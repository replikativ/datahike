(ns datahike.test.migrate-tx-refs-test
  "A ref to a transaction, as a scalar or as a tuple element, still names that
   transaction after an import. The index build used to send such a ref through
   the caller's entity mapping, so a function or lookup mapping moved it onto an
   entity id, and under `:allocate` a ref to a transaction later in the dump got
   an entity id of its own."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.migrate :as m])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- fresh []
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :keep-history? true
             :schema-flexibility :write}]
    (d/create-database cfg)
    (d/connect cfg)))

(defn- teardown [conn]
  (let [cfg (:config @conn)]
    (d/release conn)
    (d/delete-database cfg)))

(defn- temp-dir []
  (.toFile (Files/createTempDirectory "dh-tx-refs" (make-array FileAttribute 0))))

(defn- delete-tree [^java.io.File f]
  (when (.isDirectory f)
    (run! delete-tree (.listFiles f)))
  (.delete f))

(defn- populate!
  "Returns the keys whose ref names a transaction that only appears later."
  [conn]
  (d/transact conn [{:db/ident :k :db/valueType :db.type/string
                     :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
                    {:db/ident :at :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                    {:db/ident :at-pair :db/valueType :db.type/tuple
                     :db/tupleTypes [:db.type/ref :db.type/long] :db/cardinality :db.cardinality/one}])
  (let [t1 (:max-tx (:db-after (d/transact conn [{:k "a"}])))]
    ;; the transaction that writes the ref, and an earlier one
    (d/transact conn [{:k "b" :at :db/current-tx}])
    (d/transact conn [{:k "c" :at t1 :at-pair [t1 1]}])
    ;; a transaction that only appears later
    (let [later (+ 2 (long (:max-tx @conn)))]
      (d/transact conn [{:k "d" :at later :at-pair [later 2]}])
      (d/transact conn [{:k "e"}])
      (assert (= later (:max-tx @conn))))
    #{"d"}))

(defn- tx-refs
  "{key [instant-of-:at instant-of-the-tuple's-ref]}: each ref by the instant of
   the transaction it names, nil where it names no transaction."
  [db]
  (let [inst (fn [id] (when id (:db/txInstant (d/pull db [:db/txInstant] id))))]
    (into {} (for [[k at pair] (d/q '[:find ?k ?at ?pair
                                      :where [?e :k ?k]
                                      [(get-else $ ?e :at -1) ?at]
                                      [(get-else $ ?e :at-pair [-1 0]) ?pair]]
                                    db)]
               [k [(when (pos? at) (inst at))
                   (when (pos? (first pair)) (inst (first pair)))]]))))

(def ^:private shift
  "A computed entity mapping, disjoint from the source's ids."
  (fn [e] (+ (long e) 5000)))

(def ^:private imports
  "[label import options, whether a ref to a later transaction is restored]"
  [["index build, :allocate" {:build-indexes? true :eids :allocate} true]
   ["index build, :preserve" {:build-indexes? true :eids :preserve} true]
   ["index build, a function" {:build-indexes? true :eids shift} false]
   ["index build, a lookup" {:build-indexes? true
                             :eids (reify clojure.lang.ILookup
                                     (valAt [_ e] (shift e))
                                     (valAt [_ e _] (shift e)))} false]
   ["streaming, :allocate" {:eids :allocate} false]
   ["streaming, a function" {:eids shift} false]])

(deftest a-ref-to-a-transaction-names-it-after-import
  (let [src (fresh)]
    (try
      (let [later-keys (populate! src)
            expected (tx-refs @src)]
        (is (every? (fn [[_ [at]]] (some? at)) (dissoc expected "a" "e"))
            "precondition: the source's refs name transactions")
        (doseq [history? [true false]
                [label opts later?] imports]
          (testing (str label (if history? ", history" ", current-only"))
            (let [tmp (temp-dir)
                  dir (str tmp "/dump")
                  dst (fresh)]
              (try
                (m/export-db @src dir {:history? history?})
                (let [report (m/import-db dst dir opts)
                      ;; a ref to a later transaction is restored by the index
                      ;; build under :allocate and :preserve only
                      drop-later #(if later? % (apply dissoc % later-keys))]
                  (is (true? (:verified? report)))
                  (is (= (drop-later expected) (drop-later (tx-refs @dst)))))
                (finally (teardown dst) (delete-tree tmp)))))))
      (finally (teardown src)))))

(deftest a-window-closed-later-is-restored
  (let [closed #inst "2026-02-01"
        window (fn [db] (d/q '[:find ?at ?k :where [?tx :db.valid/to ?at] [?e :k ?k ?tx]] db))
        src (fresh)
        tmp (temp-dir)
        dir (str tmp "/dump")]
    (try
      (d/transact src [{:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])
      (let [tx (d/transact src {:tx-data [{:k "a"}] :tx-meta {:db.valid/from #inst "2026-01-01"}})]
        (d/transact src [{:k "b"}])
        (d/transact src [[:db/add (:max-tx (:db-after tx)) :db.valid/to closed]]))
      (is (= #{[closed "a"]} (window @src)) "precondition")
      (m/export-db @src dir {:history? true})
      (doseq [opts [{} {:eids :preserve} {:resume? true :eids :preserve} {:build-indexes? true}]]
        (testing opts
          (let [dst (fresh)]
            (try
              (m/import-db dst dir opts)
              (is (= #{[closed "a"]} (window @dst)))
              (finally (teardown dst))))))
      (finally (teardown src) (delete-tree tmp)))))
