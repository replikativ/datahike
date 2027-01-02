(ns datahike.test.migrate-import-source-test
  "The PUBLIC door onto the record seam: `import-source` and `records->chunk-src`.

   `migrate-source-test` already covers the seam itself — it reaches `run-import`
   through `#'` because there was no public entry, and pins `source-meta`, the
   eid policies, `:merge?`, the batcher hazards and chunk-descriptor opacity.
   None of that is repeated here. What is new, and untested before this, is that
   a caller OUTSIDE the namespace can drive the same importer, plus the one
   helper that entry point ships with.

   Two things below exist because they broke while being written, and neither is
   visible from the sync JVM path a casual test would take:

     * `:read` is `<?-`'d, so under `:sync? false` it must return a CHANNEL.
       Returning the chunk directly raised \"No implementation of method: :take!
       of protocol: ReadPort\" — and `default-sync?` is FALSE on ClojureScript,
       so that was every Node caller by default rather than an edge case.
     * a chunk may hold SEVERAL whole transactions but never half of one, since
       the batcher's flush rule keys on `t` changing."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.constants :as c]
            [datahike.db.ids :as ids]
            [datahike.migrate :as m]
            [datahike.test.utils :as utils]
            [clojure.core.async :as a]
            [clojure.set]))

(def ^:private t1 (ids/t->tx 1))
(def ^:private t2 (ids/t->tx 2))
;; after the two entities of the second one, as this version numbers them
(def ^:private t3 (ids/t->tx 5))

(defn- records
  "Transaction-grouped, `:db/txInstant` first, schema before the data using it —
   the order the contract requires. Carries a cardinality-one overwrite so the
   history assertion is not vacuous."
  []
  [[t1 :db/txInstant #inst "2021-01-01" t1 true]
   [100 :db/ident :person/name t1 true]
   [100 :db/valueType :db.type/string t1 true]
   [100 :db/cardinality :db.cardinality/one t1 true]
   [t2 :db/txInstant #inst "2021-02-01" t2 true]
   [200 :person/name "Ann" t2 true]
   [201 :person/name "Bob" t2 true]
   [t3 :db/txInstant #inst "2021-03-01" t3 true]
   [200 :person/name "Anna" t3 true]
   [200 :person/name "Ann" t3 false]])

(defn- fresh-conn []
  (utils/setup-db {:store {:backend :memory :id (java.util.UUID/randomUUID)}
                   :keep-history? true
                   :schema-flexibility :write}))

(defn- teardown [conn]
  (let [cfg (:config @conn)] (d/release conn) (d/delete-database cfg)))

(deftest a-caller-outside-the-namespace-can-import
  (testing "the whole point of the entry point: records, history and the SOURCE's
            transaction times all land, with no manifest, no checksums, no blobs"
    (let [conn (fresh-conn)
          recs (records)
          report (m/import-source conn (m/records->chunk-src recs 3)
                                  {:source-meta {:history? true
                                                 :expected-count (count recs)
                                                 :max-tx t3}})]
      (is (true? (:verified? report)))
      (is (= [] (:errors report)))
      (is (= {:status :ok :expected (count recs) :actual (count recs)}
             (:verification report))
          "the count check ran against :expected-count from source-meta")
      (is (= 0 (:max-tx-drift report)) "and the drift check against :max-tx")
      (is (= 3 (:tx-count report)))
      (is (= #{"Anna" "Bob"}
             (into #{} (map first) (d/q '[:find ?n :where [?e :person/name ?n]] @conn)))
          "the card-one overwrite applied")
      (is (= #{["Ann" true] ["Ann" false] ["Anna" true] ["Bob" true]}
             (into #{} (map (juxt first second))
                   (d/q '[:find ?n ?op :where [?e :person/name ?n _ ?op]] (d/history @conn))))
          "history: assert, retract and re-assert all present")
      (is (= [#inst "1970-01-01" #inst "2021-01-01" #inst "2021-02-01" #inst "2021-03-01"]
             (sort (map first (d/q '[:find ?i :where [_ :db/txInstant ?i]] @conn))))
          "the SOURCE's transaction times, not the import's")
      (teardown conn))))

(deftest a-history-source-into-a-target-without-history-is-refused-up-front
  (testing "`:source-meta {:history? true}` into a `:keep-history? false` target
            is refused BEFORE anything is written — as the dump path refuses it
            through `:keep-history?` in the manifest's config.

            It used to write every record and then throw \"history is only
            allowed on temporal indexed databases\" from the report's count, with
            the data committed and the report lost."
    ;; `:schema` on the index-build half: without one it is refused for lacking
    ;; a schema before the history check is reached, so the case under test
    ;; would not be exercised
    (doseq [opts [{} {:build-indexes? true
                      :schema {:person/name {:db/valueType :db.type/string
                                             :db/cardinality :db.cardinality/one}}}]]
      (testing (pr-str opts)
        (let [conn (utils/setup-db {:store {:backend :memory :id (java.util.UUID/randomUUID)}
                                    :keep-history? false
                                    :schema-flexibility :write})
              max-tx-before (:max-tx @conn)
              datoms-before (count (d/datoms @conn :eavt))
              recs (records)
              err (try (m/import-source conn (m/records->chunk-src recs 3)
                                        (merge {:source-meta {:history? true
                                                              :expected-count (count recs)
                                                              :max-tx t3}}
                                               opts))
                       nil
                       (catch clojure.lang.ExceptionInfo e e))]
          (is (some? err) "refused")
          (is (= :import/config-mismatch (:error (ex-data err))))
          (is (= :keep-history? (:key (ex-data err))))
          (is (= max-tx-before (:max-tx @conn)) "no transaction was written")
          (is (= datoms-before (count (d/datoms @conn :eavt))) "no datom was written")
          (teardown conn))))))

(deftest the-async-path-works
  (testing "`:read` is `<?-`'d, so under `:sync? false` it must return a channel.
            `default-sync?` is FALSE on ClojureScript, so a `:read` returning the
            chunk directly broke every Node caller by DEFAULT. Driven here from
            the JVM with an explicit `{:sync? false}`, which is the same code."
    (let [conn (fresh-conn)
          result (a/<!! (m/import-source conn (m/records->chunk-src (records) 3)
                                         {:sync? false :verify? false}))]
      (is (not (instance? Throwable result))
          (str "async import threw: "
               (when (instance? Throwable result) (ex-message result))))
      (is (= 3 (:tx-count result)))
      (is (= #{"Anna" "Bob"}
             (into #{} (map first) (d/q '[:find ?n :where [?e :person/name ?n]] @conn)))
          "and produces the database the sync path does")
      (teardown conn))))

(deftest a-chunk-never-splits-a-transaction
  (testing "`records->chunk-src`'s size is a MINIMUM: a chunk grows past it until
            `t` changes. A chunk may therefore hold SEVERAL whole transactions —
            asserting one-per-chunk would be a stronger claim than the helper
            makes — but never half of one, because the batcher flushes on `t`
            changing and a split transaction would hand it a partial one."
    (let [recs [[1 :a 1 100 true] [2 :a 2 100 true] [3 :a 3 100 true]
                [4 :a 4 101 true]
                [5 :a 5 102 true] [6 :a 6 102 true]]
          src (m/records->chunk-src recs 2)
          chunks (:chunks src)
          ts (mapv (fn [c] (into #{} (map #(nth % 3)) c)) chunks)]
      (is (< 1 (count chunks)) "precondition: it actually chunked")
      (is (= (reduce + (map count ts)) (count (apply clojure.set/union ts)))
          (str "no `t` appears in two chunks, got "
               (pr-str (mapv (fn [c] (mapv #(nth % 3) c)) chunks))))
      (is (= recs (vec (mapcat #((:read src) % {:sync? true}) chunks)))
          "reading every chunk in order reproduces the input exactly")
      (is (= recs (vec (mapcat #((:read src) % {:sync? true}) chunks)))
          ":read is RE-ENTRANT — verify and the index build both read twice"))))

(defn- import-error [f]
  (try (f) nil
       (catch Exception e
         (->> (iterate #(.getCause ^Throwable %) e) (take-while some?) (keep ex-data) last))))

(deftest an-undeclared-attribute
  (let [recs [[t1 :db/txInstant #inst "2021-01-01" t1 true]
              [100 :db/ident :person/name t1 true]
              [100 :db/valueType :db.type/string t1 true]
              [100 :db/cardinality :db.cardinality/one t1 true]
              [t2 :db/txInstant #inst "2021-02-01" t2 true]
              ;; never declared
              [200 :person/nickname "Annie" t2 true]]
        import! (fn [conn opts]
                  (m/import-source conn (m/records->chunk-src recs)
                                   (merge {:sync? true :source-meta {:expected-count (count recs)}
                                           :schema {:person/name {:db/valueType :db.type/string}}}
                                          opts)))]
    (doseq [opts [{} {:build-indexes? true}]]
      (testing (str "is refused by name where types are enforced " opts)
        (let [conn (fresh-conn)
              ex (import-error #(import! conn opts))]
          (is (= {:error :transact/unknown-attribute :attribute :person/nickname}
                 (select-keys ex [:error :attribute])))
          (teardown conn)))
      (testing (str "is installed by an open database " opts)
        (let [conn (utils/setup-db {:store {:backend :memory :id (random-uuid)}
                                    :keep-history? true
                                    :schema-flexibility :read})]
          (is (true? (:verified? (import! conn opts))))
          (is (= [["Annie"]] (vec (d/q '[:find ?v :where [_ :person/nickname ?v]] @conn))))
          (is (number? (d/entid @conn :person/nickname)))
          (teardown conn))))))

(deftest an-attribute-declared-after-its-first-use
  (testing "An open source can use an attribute first and declare it later. It is
            one attribute, whatever the batches and the import path."
    (let [recs [[t1 :db/txInstant #inst "2021-01-01" t1 true]
                [200 :person/name "Ann" t1 true]
                [200 :person/friend 201 t1 true]
                [201 :person/name "Bob" t1 true]
                [t2 :db/txInstant #inst "2021-02-01" t2 true]
                [100 :db/cardinality :db.cardinality/one t2 true]
                [100 :db/ident :person/name t2 true]
                [100 :db/index true t2 true]
                [200 :person/name "Ann" t2 false]
                [200 :person/name "Anna" t2 true]
                [t3 :db/txInstant #inst "2021-03-01" t3 true]
                [100 :db/doc "a name" t3 true]
                [202 :person/name "Cyd" t3 true]]
          import! (fn [recs opts]
                    (let [conn (utils/setup-db {:store {:backend :memory :id (random-uuid)}
                                                :keep-history? true
                                                :schema-flexibility :read})]
                      [conn (m/import-source conn (m/records->chunk-src recs 1)
                                             (merge {:source-meta {:history? true :expected-count (count recs)}
                                                     :schema {:person/name {:db/cardinality :db.cardinality/one}}}
                                                    opts))]))]
      (doseq [eids [:allocate :preserve]
              :let [hashes (atom nil)]
              opts [{} {:build-indexes? true} {:batch-size 1}]]
        (testing (pr-str opts eids)
          (let [[conn report] (import! recs (assoc opts :eids eids))
                db @conn
                id (d/entid db :person/name)]
            (is (true? (:verified? report)))
            (is (= [id] (mapv :e (d/datoms db :avet :db/ident :person/name))))
            (is (= {:db/index true :db/doc "a name" :db/cardinality {:db/ident :db.cardinality/one}}
                   (d/pull db [:db/index :db/doc {:db/cardinality [:db/ident]}] id)))
            (is (= #{"Anna" "Bob" "Cyd"} (set (map :v (d/datoms db :aevt :person/name)))
                   (set (map :v (d/datoms db :avet :person/name)))))
            (is (= #{["Ann" true] ["Ann" false] ["Anna" true] ["Bob" true] ["Cyd" true]}
                   (set (map (juxt :v :added) (d/datoms (d/history db) :aevt :person/name)))))
            ;; an earlier batch cannot know the id the declaration will have
            (when-not (and (:batch-size opts) (= :preserve eids))
              (is (= (:hash db) (swap! hashes #(or % (:hash db)))) "the same database on every path"))
            (d/transact conn [{:person/name "Dan"}])
            (is (= 4 (count (d/datoms @conn :avet :person/name))))
            (teardown conn))))
      (testing "an entity with data of its own by then cannot be moved"
        (let [recs (into [(first recs) [100 :note "x" t1 true]] (rest recs))]
          (is (= :import/attribute-declared-after-use
                 (:error (import-error #(import! recs {:batch-size 1})))))
          (doseq [opts [{} {:build-indexes? true}]]
            (let [[conn report] (import! recs opts)]
              (is (true? (:verified? report)))
              (is (= "x" (:note (d/entity @conn :person/name))))
              (teardown conn))))))))

(deftest an-attribute-declared-a-ref-after-its-first-use
  (testing "Values from before the declaration are ids too, and move with the
            entities they name."
    (let [recs [[t1 :db/txInstant #inst "2021-01-01" t1 true]
                [200 :person/friend 201 t1 true]
                [200 :person/pair ["best" 201] t1 true]
                [200 :person/lucky 201 t1 true]
                [201 :person/name "Bob" t1 true]
                [t2 :db/txInstant #inst "2021-02-01" t2 true]
                [100 :db/ident :person/friend t2 true]
                [100 :db/valueType :db.type/ref t2 true]
                [100 :db/cardinality :db.cardinality/one t2 true]
                [101 :db/ident :person/pair t2 true]
                [101 :db/valueType :db.type/tuple t2 true]
                [101 :db/tupleTypes [:db.type/string :db.type/ref] t2 true]
                [101 :db/cardinality :db.cardinality/one t2 true]]
          schema {:person/friend {:db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                  :person/pair {:db/valueType :db.type/tuple :db/tupleTypes [:db.type/string :db.type/ref]
                                :db/cardinality :db.cardinality/one}}
          import! (fn [recs opts]
                    (let [conn (utils/setup-db {:store {:backend :memory :id (random-uuid)}
                                                :keep-history? true
                                                :schema-flexibility :read})]
                      (m/import-source conn (m/records->chunk-src recs 1)
                                       (merge {:source-meta {:history? true :expected-count (count recs)}} opts))
                      conn))]
      (doseq [eids [:allocate {200 (+ c/user0 200) 201 (+ c/user0 201)}]
              opts [{} {:build-indexes? true} {:batch-size 1}]]
        (testing (pr-str opts eids)
          (let [conn (import! recs (assoc opts :eids eids :schema schema))
                db @conn
                bob (:e (first (d/datoms db :aevt :person/name)))
                ann (:e (first (d/datoms db :aevt :person/friend)))]
            (is (= {:person/friend {:person/name "Bob"} :person/pair ["best" bob] :person/lucky 201}
                   (d/pull db [{:person/friend [:person/name]} :person/pair :person/lucky] ann)))
            (is (= #{[ann]} (d/q '[:find ?e :where [?f :person/name "Bob"] [?e :person/friend ?f]] db)))
            (teardown conn))))
      (testing "Without the final schema it is too late at the declaration."
        (doseq [recs [(vec (take 9 recs))
                      (into (vec (take 2 recs)) (drop 2) (remove #(= :person/friend (second %)) recs))]]
          (is (= :import/attribute-declared-after-use (:error (import-error #(import! recs {}))))))))))
