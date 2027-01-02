(ns datahike.test.migrate-system-numbering-test
  "An attribute-refs source whose system entities are numbered unlike the
   target's. Every database created before the system schema last grew is one:
   its user entities start where the current system schema still runs, and
   importing it used to map those user entities onto the target's system
   entities.

   The fixtures are REAL: an attribute-refs file store created with the code of
   c81aeed3 (#837, the last commit before #828 grew the system schema past 38
   entities), then exported by the current exporter (the directory dump) and by
   that commit's own exporter (the legacy single file).

   :person/name   string, unique identity   :person/friend  ref, card-many
   :person/kind   ref to a SYSTEM entity     :person/tags    keyword, card-many
   :person/age    long, card-one -> card-many in history
   plus tx-meta, retractions, a retractEntity and two tuple attributes."
  (:require [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.writer :as dw]
            [datahike.db.ids :as ids]
            [datahike.db.interface :as dbi]
            [datahike.migrate :as m]
            [datahike.migrate.cbor :as mcbor]
            [datahike.migrate.manifest :as mman]))

(def ^:private pre-828-dump "test/datahike/test/fixtures/attribute-refs-pre-828-dump")
(def ^:private pre-828-legacy "test/datahike/test/fixtures/attribute-refs-pre-828-legacy.cbor")

(def ^:private t1 536870913)
(def ^:private t2 536870914)

(defn- fresh-conn []
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :attribute-refs? true
             :keep-history? true
             :schema-flexibility :write}]
    (d/create-database cfg)
    (d/connect cfg)))

(defn- teardown [conn]
  (let [cfg (:config @conn)] (d/release conn) (d/delete-database cfg)))

(def ^:private shift
  "The source puts its system entities 1000 above the target's, so its user
   entities 10 and 20-23 sit on the target's :db/ident and value types."
  1000)

(defn- source
  "Records and source meta for that source, as `export-db` writes them: schema
   values (`:db/valueType`, …) are the source's own system ids, and a user ref
   to a system entity is a `SysRef`."
  [target-db]
  (let [sys (mman/system-idents target-db)
        sid (let [by-ident (into {} (map (fn [[e i]] [i (+ e shift)])) sys)]
              #(get by-ident %))
        recs [[t1 :db/txInstant #inst "2021-01-01" t1 true]
              [10 :db/ident :person/name t1 true]
              [10 :db/valueType (sid :db.type/string) t1 true]
              [10 :db/cardinality (sid :db.cardinality/one) t1 true]
              [20 :db/ident :person/friend t1 true]
              [20 :db/valueType (sid :db.type/ref) t1 true]
              [20 :db/cardinality (sid :db.cardinality/one) t1 true]
              [23 :db/ident :person/kind t1 true]
              [23 :db/valueType (sid :db.type/ref) t1 true]
              [23 :db/cardinality (sid :db.cardinality/one) t1 true]
              [t2 :db/txInstant #inst "2021-02-01" t2 true]
              [21 :person/name "Ann" t2 true]
              [22 :person/name "Bob" t2 true]
              [22 :person/friend 21 t2 true]
              [22 :person/kind (mcbor/->SysRef :db.type/string) t2 true]]]
    {:records recs
     :source-meta {:expected-count (count recs)
                   :system-idents (into {} (map (fn [[e i]] [(+ e shift) i])) sys)}}))

(defn- imported-correctly? [conn]
  (let [db @conn]
    (is (= #{["Ann"] ["Bob"]} (d/q '[:find ?n :where [_ :person/name ?n]] db)))
    (is (= #{["Bob" "Ann"]}
           (d/q '[:find ?n ?f :where [?e :person/friend ?x] [?e :person/name ?n]
                  [?x :person/name ?f]] db))
        "the ref between user entities still resolves")
    (is (= :db.type/ref (get-in (d/schema db) [:person/friend :db/valueType]))
        "a schema value names the target's own system entity")
    (is (= #{[:db.type/string]}
           (d/q '[:find ?i :where [?e :person/name "Bob"] [?e :person/kind ?k]
                  [?k :db/ident ?i]] db))
        "so does a user ref to a system entity")
    (is (= [:db/ident :db.type/ref :db.type/keyword :db.type/long]
           (map #(:db/ident (d/pull db [:db/ident] %)) [10 20 21 22]))
        "the target's system entities are untouched")))

(deftest a-renumbered-source-streams-into-fresh-ids
  (let [conn (fresh-conn)]
    (try
      (let [{:keys [records source-meta]} (source @conn)
            report (m/import-source conn (m/records->chunk-src records 4)
                                    {:source-meta source-meta})]
        (is (true? (:verified? report)))
        (imported-correctly? conn))
      (finally (teardown conn)))))

(deftest preserve-is-refused-where-an-entity-is-a-system-entity-here
  (doseq [layout [:0.8 :0.9]]
    (let [conn (fresh-conn)]
      (try
        (let [{:keys [records source-meta]} (source @conn)
              ;; user entities 10 and 20-23 in the partition of the system entities
              records (if (= :0.9 layout)
                        (mapv (fn [[e a v t op]] [(or (ids/source-tx e) e) a v (ids/source-tx t) op]) records)
                        records)
              import! #(m/import-source conn (m/records->chunk-src records 4)
                                        {:source-meta source-meta :eids :preserve})]
          (if (= :0.9 layout)
            (is (= :import/system-entity-collision
                   (try (import!) nil
                        (catch clojure.lang.ExceptionInfo e (:cause-error (ex-data e))))))
            (do (is (true? (:verified? (import!))))
                (imported-correctly? conn))))
        (finally (teardown conn))))))

(defn- pre-828-imported-correctly? [conn]
  (let [db @conn]
    (is (= #{["Ann"] ["Bob"] ["Dee"]} (d/q '[:find ?n :where [_ :person/name ?n]] db)))
    (is (= #{["Ann" :db.type/string] ["Bob" :db.cardinality/many] ["Dee" :db.type/tuple]}
           (d/q '[:find ?n ?i :where [?e :person/name ?n] [?e :person/kind ?k]
                  [?k :db/ident ?i]] db))
        "refs to system entities name the target's own")
    (is (= #{["Bob" "Ann"] ["Cy" "Ann"] ["Cy" "Bob"]}
           (d/q '[:find ?n ?f :where [?e :person/friend ?x] [?e :person/name ?n]
                  [?x :person/name ?f]] (d/history db)))
        "refs between user entities, all later retracted, in history")
    (is (= :db.type/keyword (get-in (d/schema db) [:person/tags :db/valueType])))
    (is (= [:db/valueType :db/cardinality :db/unique]
           (map #(:db/ident (d/pull db [:db/ident] %)) [40 41 42]))
        "entities 40-42, users in the source, are still the target's own")))

(deftest a-pre-828-dump-imports
  (doseq [eids [nil :preserve :allocate :offset]]
    (let [conn (fresh-conn)]
      (try
        (is (true? (:verified? (m/import-db conn pre-828-dump (if eids {:eids eids} {})))) (str eids))
        (pre-828-imported-correctly? conn)
        (finally (teardown conn))))))

(deftest a-pre-828-legacy-dump-says-what-to-do
  (testing "the single-file format records no numbering, so it cannot be
            translated; the error says to export again"
    (let [conn (fresh-conn)]
      (try
        (let [e (try (m/import-db conn pre-828-legacy) nil
                     (catch clojure.lang.ExceptionInfo e e))]
          (is (some #(= :import/legacy-system-overlap (:error (ex-data %)))
                    (take-while some? (iterate ex-cause e)))
              (pr-str (ex-message e))))
        (finally (teardown conn))))))

(defn- import-error [conn records opts]
  (try (m/import-source conn (m/records->chunk-src records 4) opts)
       nil
       (catch clojure.lang.ExceptionInfo e
         (some #(:error (ex-data %))
               (filter #(= :import/unknown-system-entity (:error (ex-data %)))
                       (take-while some? (iterate ex-cause e)))))))

(deftest an-undeclared-system-id-is-an-error-not-a-target-id
  (testing "a numeric schema value the source's :system-idents does not cover
            would otherwise land as a target id and verify"
    (let [conn (fresh-conn)]
      (try
        (let [{:keys [records source-meta]} (source @conn)
              ;; the TARGET's id for :db.type/string: valid here, and not an id
              ;; the shifted source declared
              target-string (dbi/-ref-for @conn :db.type/string)
              records' (mapv (fn [[e a v :as r]]
                               (if (and (= 10 e) (= :db/valueType a)) (assoc r 2 target-string) r))
                             records)]
          (is (not (contains? (:system-idents source-meta) target-string)) "precondition")
          (is (= :import/unknown-system-entity
                 (import-error conn records' {:source-meta source-meta}))))
        (finally (teardown conn)))))
  (testing "so is a tagged ref to a system entity the source did not declare"
    (let [conn (fresh-conn)]
      (try
        (let [{:keys [records source-meta]} (source @conn)
              meta' (update source-meta :system-idents
                            #(into {} (remove (fn [[_ i]] (= i :db.type/string))) %))]
          (is (= :import/unknown-system-entity
                 (import-error conn records {:source-meta meta'}))))
        (finally (teardown conn))))))

(deftest collect-reports-an-undeclared-tagged-ref-and-keeps-the-rest
  (let [conn (fresh-conn)]
    (try
      (let [{:keys [records source-meta]} (source @conn)
            records' (conj records [22 :person/kind (mcbor/->SysRef :db.type/no-such) t2 true])
            report (m/import-source conn (m/records->chunk-src records' 4)
                                    {:source-meta source-meta :on-error :collect})]
        (is (= [:import/unknown-system-entity] (mapv :error (:errors report))))
        (imported-correctly? conn))
      (finally (teardown conn)))))

(deftest load-entities-without-a-declared-numbering-leaves-schema-values-alone
  (testing "the public loader has no source numbering: a schema value is the
            target's id, also when a source entity happens to carry that id"
    (let [conn (fresh-conn)]
      (try
        (let [string (dbi/-ref-for @conn :db.type/string)
              one (dbi/-ref-for @conn :db.cardinality/one)]
          ;; the source entity's id IS the value-type id
          @(dw/load-entities conn [[string :db/ident :probe/name t1 true]
                                   [string :db/valueType string t1 true]
                                   [string :db/cardinality one t1 true]])
          (is (= :db.type/string (get-in (d/schema @conn) [:probe/name :db/valueType])))
          (d/transact conn [{:probe/name "x"}])
          (is (= #{["x"]} (d/q '[:find ?n :where [_ :probe/name ?n]] @conn))))
        (finally (teardown conn))))))

(deftest a-source-without-a-numbering-cannot-name-a-type-by-id
  (testing "0.8 stored `:db.type/instant` as 22, which is `:db.type/long` here"
    (let [conn (fresh-conn)
          records [[t1 :db/txInstant #inst "2021-01-01" t1 true]
                   [3000 :db/ident :person/born t1 true]
                   [3000 :db/valueType 22 t1 true]
                   [3000 :db/cardinality 11 t1 true]]]
      (try
        (is (= :import/unknown-system-entity (import-error conn records {})))
        (is (not (contains? (:schema @conn) :person/born)))
        (finally (teardown conn))))))

(deftest the-0.8-name-of-the-db-partition-is-translated
  (let [conn (fresh-conn)]
    (try
      (let [{:keys [records source-meta]} (source @conn)
            sid (into {} (map (fn [[e i]] [i e])) (:system-idents source-meta))
            part (sid :db.part/db)
            source-meta (assoc-in source-meta [:system-idents part] :db.part/sys)
            records (into records
                          [[30 :db/ident :person/pair t2 true]
                           [30 :db/valueType (sid :db.type/tuple) t2 true]
                           [30 :db/tupleTypes [:db.type/ref :db.type/long] t2 true]
                           [30 :db/cardinality (sid :db.cardinality/one) t2 true]
                           [21 :person/kind (mcbor/->SysRef :db.part/sys) t2 true]
                           [21 :person/pair [part 1] t2 true]])]
        (m/import-source conn (m/records->chunk-src records 4)
                         {:source-meta (assoc source-meta :expected-count (count records))})
        (is (= [[0 [0 1]]]
               (vec (d/q '[:find ?k ?p :where [?e :person/name "Ann"] [?e :person/kind ?k]
                           [?e :person/pair ?p]] @conn)))))
      (finally (teardown conn)))))

(deftest a-resumed-import-keeps-its-numbering
  (let [conn (fresh-conn)
        {:keys [records source-meta]} (source @conn)
        t3 (inc t2)
        records (into records [[t3 :db/txInstant #inst "2021-03-01" t3 true]
                               [24 :person/name "Cy" t3 true]])
        source-meta (assoc source-meta :source-id "s" :expected-count (count records))
        interrupt? (atom true)
        run #(m/import-source conn (m/records->chunk-src records 4)
                              {:source-meta % :resume? true :eids :offset :batch-size 4
                               :resume-key "k" :xform-stateless? true
                               :xform (map (fn [[_ _ v :as record]]
                                             (when (and @interrupt? (= "Cy" v)) (throw (ex-info "stop" {})))
                                             record))})]
    (try
      (is (thrown? Exception (run source-meta)))
      (reset! interrupt? false)
      (is (and (contains? (:schema @conn) :person/name)
               (empty? (d/q '[:find ?e :where [?e :person/name "Cy"]] @conn)))
          "interrupted after the schema was imported")
      (is (= :import/resume-mismatch
             (try (run (update source-meta :system-idents
                               (fn [ids] (into {} (map (fn [[e i]] [(inc e) i])) ids))))
                  (catch clojure.lang.ExceptionInfo e (:error (ex-data e))))))
      (run source-meta)
      (is (= #{["Ann"] ["Bob"] ["Cy"]} (d/q '[:find ?n :where [_ :person/name ?n]] @conn)))
      (finally (teardown conn)))))
