(ns datahike.test.migrate-tx-refs-test
  "A ref to a transaction, as a scalar or as a tuple element, still names that
   transaction after an import. The index build used to send such a ref through
   the caller's entity mapping, so a function or lookup mapping moved it onto an
   entity id, and under `:allocate` a ref to a transaction later in the dump got
   an entity id of its own."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.db.ids :as ids]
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
    ;; a transaction that only appears later: the next one and its entity take
    ;; a `t` each
    (let [later (ids/t->tx (+ 3 (long (:max-t @conn))))]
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
   ["index build, a function" {:build-indexes? true :eids shift} true]
   ["index build, a lookup" {:build-indexes? true
                             :eids (reify clojure.lang.ILookup
                                     (valAt [_ e] (shift e))
                                     (valAt [_ e _] (shift e)))} true]
   ["streaming, :allocate" {:eids :allocate} false]
   ["streaming, :preserve" {:eids :preserve} true]
   ["streaming, :offset" {:eids :offset} true]
   ["streaming, a function" {:eids shift} true]])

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
                      ;; only a replay that allocates transaction ids as they
                      ;; come cannot name a later one
                      drop-later #(if later? % (apply dissoc % later-keys))]
                  (is (true? (:verified? report)))
                  (is (= (drop-later expected) (drop-later (tx-refs @dst)))))
                (finally (teardown dst) (delete-tree tmp)))))))
      (finally (teardown src)))))

(deftest a-merge-moves-transactions-above-the-target-s
  (let [src (fresh)]
    (try
      (populate! src)
      (let [expected (tx-refs @src)
            tmp (temp-dir)
            dir (str tmp "/dump")]
        (m/export-db @src dir {:history? true})
        (doseq [[label opts] [[":offset" {:eids :offset}]
                              [":offset, resumable" {:eids :offset :resume? true}]
                              ["a function" {:eids (fn [e] (+ (long e) 5000))}]]]
          (testing label
            (let [dst (fresh)]
              (try
                (d/transact dst [{:db/ident :other :db/valueType :db.type/string
                                  :db/cardinality :db.cardinality/one}])
                (dotimes [i 5] (d/transact dst [{:other (str i)}]))
                (let [before (:max-tx @dst)
                      datoms #(set (filter (fn [d] (<= (:tx d) before)) (d/datoms (d/history %) :eavt)))
                      kept (datoms @dst)
                      report (m/import-db dst dir (assoc opts :merge? true))]
                  (is (true? (:verified? report)))
                  (is (= kept (datoms @dst)) "the target's own transactions got nothing added")
                  (is (= expected (tx-refs @dst))))
                (finally (teardown dst))))))
        (delete-tree tmp))
      (finally (teardown src)))))

(defn- with-dump
  "Export what `fill` transacts, and call `f` with the source and the dump."
  [cfg fill f]
  (let [cfg (merge {:store {:backend :memory :id (random-uuid)}
                    :keep-history? true :schema-flexibility :write} cfg)
        _ (d/create-database cfg)
        src (d/connect cfg)
        tmp (temp-dir)]
    (try
      (fill src)
      (m/export-db @src (str tmp "/dump") {:history? (:keep-history? cfg)})
      (f src (str tmp "/dump"))
      (finally (teardown src) (delete-tree tmp)))))

(defn- target [src]
  (let [cfg (assoc (select-keys (:config @src) [:keep-history? :schema-flexibility])
                   :store {:backend :memory :id (random-uuid)})]
    (d/create-database cfg)
    (d/connect cfg)))

(def ^:private keyed
  [{:db/ident :k :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :at :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}])

(deftest a-window-closed-later-is-restored
  (let [closed #inst "2026-02-01"
        window (fn [db] (d/q '[:find ?at ?k :where [?tx :db.valid/to ?at] [?e :k ?k ?tx]] db))]
    (with-dump
      {}
      (fn [src]
        (d/transact src keyed)
        (let [tx (d/transact src {:tx-data [{:k "a"}] :tx-meta {:db.valid/from #inst "2026-01-01"}})]
          (d/transact src [{:k "b"}])
          (d/transact src [[:db/add (:max-tx (:db-after tx)) :db.valid/to closed]])))
      (fn [src dir]
        (is (= #{[closed "a"]} (window @src)) "precondition")
        (doseq [opts [{} {:eids :allocate} {:build-indexes? true}]]
          (testing opts
            (let [dst (target src)]
              (try
                (m/import-db dst dir opts)
                (is (= #{[closed "a"]} (window @dst)))
                (finally (teardown dst))))))))))

(deftest a-restore-gives-out-no-id-that-the-source-gave-out
  ;; without history nothing in the dump tells of the last entities
  (let [gone (atom nil)]
    (with-dump
      {:keep-history? false}
      (fn [src]
        (d/transact src keyed)
        (d/transact src [{:k "a"}])
        (d/transact src [{:k "b"} {:k "c"}])
        (reset! gone (:db/id (d/entity @src [:k "c"])))
        (d/transact src [[:db/retractEntity @gone]]))
      (fn [src dir]
        (doseq [opts [{} {:build-indexes? true} {:resume? true}]]
          (testing opts
            (let [dst (target src)]
              (try
                (m/import-db dst dir opts)
                (is (= (select-keys @src [:max-t :max-schema-id]) (select-keys @dst [:max-t :max-schema-id])))
                (d/transact dst [{:k "new"}])
                (is (< @gone (:db/id (d/entity @dst [:k "new"]))))
                (finally (teardown dst))))))))))

(deftest an-id-that-only-a-ref-names-stays-taken
  (let [named (+ 17592186044416 50)]
    (doseq [opts [{} {:build-indexes? true}]]
      (testing opts
        (with-dump
          {}
          (fn [src] (d/transact src keyed) (d/transact src [{:k "a" :at named}]))
          (fn [src _]
            (let [dst (target src)
                  tx (:max-tx @src)
                  records [[2048 :db/ident :at tx true]
                           [2048 :db/valueType :db.type/ref tx true]
                           [2048 :db/cardinality :db.cardinality/one tx true]
                           [17592186044418 :at named tx true]]]
              (try
                (m/import-source dst (m/records->chunk-src records)
                                 (merge {:eids :preserve :verify? false
                                         :schema {:at {:db/ident :at :db/valueType :db.type/ref
                                                       :db/cardinality :db.cardinality/one}}} opts))
                (is (= 50 (:max-t @dst)))
                (finally (teardown dst))))))))))

(deftest a-transaction-during-an-import-stops-it
  (with-dump
    {}
    (fn [src] (d/transact src keyed) (dotimes [i 20] (d/transact src [{:k (str i)}])))
    (fn [src dir]
      (let [dst (target src)
            other (promise)
            error (try (m/import-db dst dir
                                    {:batch-size 5
                                     :progress-fn (fn [_]
                                                    (when-not (realized? other)
                                                      (deliver other (d/transact dst [{:k "other"}]))))})
                       nil
                       (catch Exception e (ex-data e)))]
        (try
          (is (= :import/concurrent-write (:cause-error error)))
          (is (= 1 (count (filter #(= "other" (:v %)) (d/datoms @dst :eavt)))))
          (finally (teardown dst)))))))
