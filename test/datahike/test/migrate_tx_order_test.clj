(ns datahike.test.migrate-tx-order-test
  "The import applies a dump's records one at a time, so the order inside a
   transaction decides which schema each record meets. The export writes a
   transaction's data retractions first, then its schema records, then its data
   assertions: a retraction meets the schema from before the transaction, an
   assertion the schema after it. Ordered by entity id instead, data on an
   entity older than its attribute came before the schema change it depends
   on, and a unique value moving to an older entity was taken before it was
   released."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.migrate :as m]
            [datahike.migrate.sort :as msort])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(defn- fresh [attribute-refs?]
  (let [cfg {:store {:backend :memory :id (random-uuid)}
             :keep-history? true
             :schema-flexibility :write
             :attribute-refs? attribute-refs?}]
    (d/create-database cfg)
    (d/connect cfg)))

(defn- teardown [conn]
  (let [cfg (:config @conn)]
    (d/release conn)
    (d/delete-database cfg)))

(defn- dump-dir []
  (str (Files/createTempDirectory "dh-tx-order" (make-array FileAttribute 0)) "/dump"))

(def ^:private k-attr
  {:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
   :db/unique :db.unique/identity})

(defn- attr [ident type card & {:as more}]
  (merge {:db/ident ident :db/valueType type
          :db/cardinality (if (= card :many) :db.cardinality/many :db.cardinality/one)}
         more))

(defn- schema-with-data
  "Schema changes and data depending on them in one transaction, on entities
   older (lower id) than the attribute."
  [conn]
  (d/transact conn [k-attr])
  (d/transact conn [{:k "a"} {:k "b"}])
  ;; first use of a new attribute
  (d/transact conn [(attr :late :db.type/string :one) [:db/add [:k "a"] :late "v"]])
  ;; cardinality widened and used at once
  (d/transact conn [(attr :tag :db.type/keyword :one)])
  (d/transact conn [{:k "b" :tag :x}])
  (d/transact conn [{:db/id [:db/ident :tag] :db/cardinality :db.cardinality/many}
                    [:db/add [:k "b"] :tag :y]]))

(defn- unique-handoff [conn]
  (d/transact conn [k-attr (attr :email :db.type/string :one :db/unique :db.unique/value)])
  (d/transact conn [{:k "a"}])
  (d/transact conn [{:k "b" :email "x@y"}])
  ;; the newer entity gives the value up, the older one takes it
  (d/transact conn [[:db/retract [:k "b"] :email "x@y"] [:db/add [:k "a"] :email "x@y"]]))

(defn- index-off-with-retraction
  "A value retracted in the transaction that turns its attribute's index off:
   the retraction belongs in the historical AVET."
  [conn]
  (d/transact conn [k-attr (attr :score :db.type/long :one :db/index true)])
  (d/transact conn [{:k "a" :score 1} {:k "b" :score 2}])
  (d/transact conn [[:db/retract [:k "a"] :score 1]
                    {:db/id [:db/ident :score] :db/index false}]))

(defn- rename-with-retraction
  "Attribute refs: an attribute renamed in the transaction that retracts one of
   its values. The retraction removes a value written under the old name."
  [conn]
  (d/transact conn [k-attr (attr :old :db.type/string :many)])
  (d/transact conn [{:k "a" :old ["v" "w"]}])
  (let [aid (:db/id (d/entity @conn :old))]
    (d/transact conn [[:db/retract aid :db/ident :old]
                      [:db/add aid :db/ident :new]
                      [:db/retract [:k "a"] aid "v"]])))

(defn- facts
  "Every datom of a keyed entity as [key attribute value instant added?]. On a
   history value a renamed attribute appears under each of its idents."
  [db attribute-refs?]
  (let [rows (if attribute-refs?
               (d/q '[:find ?k ?a ?v ?inst ?op
                      :where [?e ?attr ?v ?tx ?op] [?e :k ?k] [?tx :db/txInstant ?inst]
                      [?attr :db/ident ?a]]
                    db)
               (d/q '[:find ?k ?a ?v ?inst ?op
                      :where [?e ?a ?v ?tx ?op] [?e :k ?k] [?tx :db/txInstant ?inst]]
                    db))]
    (set rows)))

(defn- avet-rows
  "The AVET rows of `attr` as [key value instant added?]."
  [db attr]
  (let [inst (fn [tx] (:db/txInstant (d/entity db tx)))
        k (fn [e] (:k (d/entity db e)))]
    (try (set (for [dt (d/datoms db {:index :avet :components [attr]})]
                [(k (:e dt)) (:v dt) (inst (:tx dt)) (:added dt)]))
         (catch Exception e [:throws (ex-message e)]))))

(defn- picture [db attribute-refs? history?]
  (cond-> {:current (facts db attribute-refs?)
           :schema (dissoc (d/schema db) :db/id)}
    history? (assoc :history (facts (d/history db) attribute-refs?))))

(def ^:private dumps
  "[export options, label]"
  [[{:history? true :sort? true} "sorted history"]
   [{:history? true :sort? false} "unsorted history"]
   [{:history? false :sort? true} "sorted current-only"]])

(defn- round-trip
  "Export `src` every way in `dumps`, import each into a fresh target and call
   `check` with the export options, the target and the import report."
  ([src attribute-refs? check] (round-trip src attribute-refs? dumps check))
  ([src attribute-refs? dumps check]
   (doseq [[opts label] dumps]
     (testing label
       (let [dst (fresh attribute-refs?)
             dir (dump-dir)]
         (try
           (m/export-db @src dir opts)
           (let [report (m/import-db dst dir)]
             (check opts @dst report))
           (finally (teardown dst))))))))

(defn- same-database
  ([build attribute-refs?] (same-database build attribute-refs? dumps))
  ([build attribute-refs? dumps]
   (let [src (fresh attribute-refs?)]
     (try
       (build src)
       (round-trip src attribute-refs? dumps
                   (fn [{:keys [history?]} dst report]
                     (is (true? (:verified? report)))
                     (is (= (picture @src attribute-refs? history?)
                            (picture dst attribute-refs? history?)))))
       (finally (teardown src))))))

(deftest schema-change-and-data-in-one-transaction
  (doseq [attribute-refs? [false true]]
    (testing (str "attribute-refs " attribute-refs?)
      (same-database schema-with-data attribute-refs?))))

(deftest unique-value-moved-to-an-older-entity
  (doseq [attribute-refs? [false true]]
    (testing (str "attribute-refs " attribute-refs?)
      (same-database unique-handoff attribute-refs?))))

(deftest retraction-in-the-transaction-that-drops-the-index
  (doseq [attribute-refs? [false true]]
    (testing (str "attribute-refs " attribute-refs?)
      (same-database index-off-with-retraction attribute-refs?)
      (let [src (fresh attribute-refs?)]
        (try
          (index-off-with-retraction src)
          (round-trip src attribute-refs? (filter (comp :history? first) dumps)
                      (fn [_ dst _]
                        (is (= (avet-rows (d/history @src) :score)
                               (avet-rows (d/history dst) :score)))))
          (finally (teardown src)))))))

(deftest retraction-in-the-transaction-that-renames-its-attribute
  ;; history dumps only: a current-only dump of a renamed attribute does not
  ;; import yet, whatever the order (the dump names the attribute by its final
  ;; ident, the timeline by the one it had when the value was written)
  (same-database rename-with-retraction true (filter (comp :history? first) dumps)))

(deftest a-lower-entity-can-take-a-renamed-ident-in-the-same-transaction
  (let [src (fresh true)]
    (try
      (d/transact src [(assoc (attr :test/name :db.type/string :one :db/index true) :db/id 600)])
      (d/transact src [{:db/id 1000 :test/name "first"}])
      (d/transact src [[:db/add 600 :db/ident :test/renamed]
                       (assoc (attr :test/name :db.type/long :one :db/index true) :db/id 500)
                       {:db/id 1001 :test/name 42}])
      (let [check (fn [_ db report]
                    (is (:verified? report))
                    (is (= ["first"] (mapv :v (d/datoms db :avet :test/renamed))))
                    (is (= [42] (mapv :v (d/datoms db :avet :test/name)))))]
        (round-trip src true check)
        (testing "sorted history from before ident retractions had their own phase"
          (let [dir (dump-dir)
                dst (fresh true)
                manifest (io/file dir "manifest.edn")
                old-order (fn [record]
                            (let [k (msort/sort-key record)]
                              (if (= 3 (nth k 1)) (assoc k 1 2) k)))]
            (try
              (with-redefs [msort/export-order {::msort/key-fn old-order}]
                (m/export-db @src dir {:history? true :sort? true}))
              (spit manifest (pr-str (dissoc (edn/read-string (slurp manifest)) :schema-order)))
              (let [report (m/import-db dst dir {:sort-buffer 3})]
                (check nil @dst report))
              (finally (teardown dst))))))
      (finally (teardown src)))))
