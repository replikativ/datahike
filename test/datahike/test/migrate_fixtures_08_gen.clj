(ns datahike.test.migrate-fixtures-08-gen
  "Generator for the 0.8 restore fixtures under `test/datahike/test/fixtures/0.8/`.

   Each fixture is a dump written by the 0.8 exporter (`datahike.migrate/export-db`),
   one per feature, plus an `expected.edn` beside it. The 0.9 storage format will
   never open a 0.8 store; the dump is the boundary, so these dumps are the gate
   the 0.9 importer has to pass: it must restore every one of them and produce
   the content `expected.edn` describes.

   The checked-in files were written by this namespace on datahike main at
   3950a784 (\"test(credentials): look for the host ...\", #1276), version string
   \"DEVELOPMENT\", konserve 0.9.418, persistent-sorted-set 0.5.151. Do NOT
   regenerate them on a later version without a reason: their value is that a
   0.8 writer wrote them. Regenerating on the same commit reproduces them byte
   for byte:

     clojure -M:test -e \"(require 'datahike.test.migrate-fixtures-08-gen) (datahike.test.migrate-fixtures-08-gen/generate!)\"

   Determinism: every store has a fixed `:id`, every user transaction carries a
   fixed `:db/txInstant` in `:tx-meta`, the wall clock is pinned (so a
   transaction the system makes on its own, such as a merge commit or a
   secondary index status change, gets the previous instant plus 1 ms), and the
   manifest's provenance (`:datahike/id`, `:datahike/created-at`) is pinned for
   the export call.

   ## Fixtures and what they leave out

     history         card-one overwrite, retract then reassert, a :db/noHistory
                     attribute overwritten twice, a retractEntity that also
                     retracts refs to it, an attribute and a :db/doc added
                     mid-history, transaction metadata. Full as-of sets.
     attribute-refs  :attribute-refs? true; every value type it can declare
                     (not bytes, float-array, double-array: 0.8 cannot declare
                     those under attribute refs), NaN/±Infinity/-0.0, tuples of
                     all three shapes, a composite holding a ref (unique
                     identity) and one unique value, a tuple with a ref
                     component, components.
     value-types     the same without attribute refs, plus the three binary
                     types.
     store-refs      :db.type/store-ref, one and many, with three blobs carried
                     in the dump, one of them named only by history (written,
                     then overwritten); reified :dh.ref/* references. Written from a
                     :file store (an in-memory one cannot export store-refs on
                     0.8). Not covered: a store-ref whose bytes live outside the
                     store; the export marks such a dump not self-contained and
                     the import refuses it.
     secondary       a stratum index and a scriptum index over a
                     :db.secondary/only attribute. The dump holds the
                     secondary-only VALUES, compared as the strings the index
                     resolves (never 0.8's primary hash); the stratum index's
                     own rows are compared (`:stratum-rows`), including an
                     updated quantity and retracted values. The index's `:path`
                     must be rewritten on restore. Not covered: a superseded
                     secondary-only value, which a {:history? true} export
                     refuses.
     read-mode       :schema-flexibility :read, one declared unique attribute and
                     undeclared ones of several types.
     branches        a COMMIT-GRAPH dump (`export-graph`, format version 2):
                     :db and :feature forked from it, a commit on each side,
                     a merge! into :db, an empty commit (no transaction) after
                     it, and :snapshot, force-branch!ed to :feature's value
                     with the parent given as the keyword :feature — a reset
                     whose only parent is dropped and reported. Commit ids are
                     pinned (`hasch.core/squuid`'s clock), so the manifest is
                     reproducible. `expected.edn` holds each head's content
                     under `:heads` and the graph under `:graph`: heads,
                     commits, parents and report entries by POSITION in the
                     manifest's commit list, each commit with the instants of
                     the transactions it adds — no commit or transaction ids.
     pg-shapes       what pg-datahike writes (reproduced with plain transactions,
                     :keep-history? false as its SQL CREATE DATABASE uses): NUMERIC
                     NaN/Infinity/-Infinity as the reserved BigDecimals 3E+200000,
                     2E+200000, -2E+200000 on a :db.type/bigdec column, a dropped
                     column (data retracted, hidden hint, catalog column
                     tombstoned with :datahike.pg.column/dropped?) and the
                     re-added column stored as :items/pg$att4. pg-datahike's full
                     catalog (OID allocator, namespace objects) is not reproduced.
     valid-time      :db.valid/from and :db.valid/to on transactions, read back
                     with d/valid-at over the history at three instants.

   Not covered by any fixture: a :keep-history? false database other than
   pg-shapes, hitchhiker-tree sources.

   ## expected.edn

   Written by `summarize` from the SOURCE database. It avoids entity, transaction
   and commit ids, which 0.9 renumbers:

     - an entity is named by its `:db/ident`, by `[:tx <txInstant>]` for a
       transaction entity, or by `[<unique attr> <value>]`: identity attributes
       before value ones, then by attribute name, then the EARLIEST value by
       txInstant (never by transaction id). A ref inside such a value (a
       composite holding a ref) is written as its target's name. Every entity in
       these fixtures has a name; `summarize` throws otherwise.
     - a ref value is written as the name of the entity it points to, also
       inside tuples.
     - a number that is not a Long or a finite Double is written as
       `[:num <class> <str>]`, so the class (Float, BigInt, BigDecimal and its
       scale, NaN, -0.0) is compared exactly; bytes and arrays as vectors.
     - a :db.secondary/only value is `[:secondary-only <value>]`, the value the
       secondary index resolves for the hash the primary holds.
     - with history, only datoms of transactions whose instant lies in 2020 are
       listed, which leaves out the bootstrap transaction and anything an
       importer writes on its own behalf. Without history (pg-shapes) no
       transaction keeps an instant, so every datom not on a system entity is.
     - maps and sets print in a defined order; files are UTF-8.

   Keys: `:config`, `:schema` (user attributes and declared secondary indexes),
   `:counts`, `:current`, `:history` (`[instant entity attr value added?]`),
   `:as-of` (datom count per transaction instant, or the full set where
   `:as-of-sets?`), `:queries` (each query with its sorted result), and
   fixture-specific extras (`:blobs`, `:secondary-indices`, `:fulltext`,
   `:stratum-rows`, `:branch`)."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.walk :as walk]
            [datahike.api :as d]
            [datahike.db.interface :as dbi]
            [datahike.migrate :as m]
            [datahike.migrate.manifest :as mman]
            [datahike.tools :as dt]
            [datahike.versioning :as dv]
            [datahike.blob :as blob]
            [datahike.index.entity-set :as es]
            [datahike.index.secondary :as sec]
            ;; register the index types: a restore of the secondary fixture
            ;; fails with "Unknown secondary index type: :stratum" without them
            [datahike.index.secondary.scriptum]
            [datahike.index.secondary.stratum]
            [hasch.core]
            [konserve.core :as k]))

(def root "test/datahike/test/fixtures/0.8")

;; ---------------------------------------------------------------------------
;; time

(def ^:private base-ms (.getTime #inst "2020-01-01T00:00:00.000-00:00"))

(defn t
  "The instant of the fixture's n-th minute."
  [n]
  (java.util.Date. (long (+ base-ms (* n 60000)))))

(defn- fixture-time? [^java.util.Date inst]
  (and inst
       (<= base-ms (.getTime inst))
       (< (.getTime inst) (.getTime #inst "2021-01-01T00:00:00.000-00:00"))))

(defn tx!
  "Transact `tx-data` at instant (t n), with optional extra transaction metadata."
  ([conn n tx-data] (tx! conn n tx-data nil))
  ([conn n tx-data meta]
   (d/transact conn {:tx-data tx-data
                     :tx-meta (merge {:db/txInstant (t n)} meta)})))

;; ---------------------------------------------------------------------------
;; canonical summary

(defn- attr-ident [db a]
  (if (keyword? a) a (dbi/-ident-for db a)))

(defn- system-ident? [kw]
  (let [n (namespace kw)]
    (or (nil? n) (= n "db") (str/starts-with? n "db.") (str/starts-with? n "dh."))))

(defn- scalar [v]
  (cond
    (bytes? v) [:bytes (vec v)]
    (instance? (Class/forName "[F") v) [:float-array (mapv str v)]
    (instance? (Class/forName "[D") v) [:double-array (mapv str v)]
    (instance? Long v) v
    ;; -0.0 is `=` to 0.0, so only a tag keeps them apart
    (instance? Double v) (if (and (Double/isFinite v)
                                  (not= (Double/doubleToRawLongBits v)
                                        (Double/doubleToRawLongBits -0.0)))
                           v
                           [:num "Double" (str v)])
    (number? v) [:num (.getSimpleName (class v)) (str v)]
    :else v))

(defn- canon-order
  "A total order on canonical values: by their printed form."
  [a b]
  (compare (pr-str a) (pr-str b)))

(defn- sort-canon [xs]
  (vec (sort canon-order xs)))

(defn- history-source [db]
  (if (dbi/-keep-history? db) (d/history db) db))

(def ^:private ref-like-types
  #{:db.type/ref :db.type/valueType :db.type/cardinality :db.type/unique})

(defn- value-type [schema a] (get-in schema [a :db/valueType]))

(defn- tuple-types [schema a v]
  (let [{:db/keys [tupleTypes tupleType tupleAttrs]} (get schema a)]
    (cond tupleTypes tupleTypes
          tupleType  (repeat (count v) tupleType)
          tupleAttrs (map #(value-type schema %) tupleAttrs)
          :else      (repeat (count v) nil))))

(defn- holds-ref?
  "Does a value of attribute `a` name another entity?"
  [schema a]
  (let [vt (value-type schema a)]
    (or (contains? ref-like-types vt)
        (and (= vt :db.type/tuple)
             (some #{:db.type/ref} (tuple-types schema a [nil nil nil nil]))))))

(defn- canon-value*
  "`v` of attribute `a`, with every entity id replaced by `name-of`."
  [name-of schema a v]
  (let [vt (value-type schema a)
        as-ref (fn [x] (if (number? x) (name-of x) (scalar x)))]
    (cond
      (contains? ref-like-types vt) (as-ref v)
      (and (= vt :db.type/tuple) (vector? v))
      (mapv (fn [x ty] (if (and (= ty :db.type/ref) (some? x)) (as-ref x) (scalar x)))
            v (tuple-types schema a v))
      :else (scalar v))))

(defn- naming
  "{:tx-inst {tx inst} :ekey {e name}} over every datom the database ever held.

   An entity is named by its :db/ident, by [:tx inst] for a transaction, or by
   its earliest value — earliest by txInstant, never by transaction id — of the
   best unique attribute: identity before value, then by attribute name.
   Candidates whose value names other entities (a ref, a composite holding a
   ref) are named in a second pass, with their refs written as the names the
   first pass found."
  [db]
  (let [hdb     (history-source db)
        schema  (dbi/-schema db)
        uniques (set (keep (fn [[k v]] (when (and (keyword? k) (map? v) (:db/unique v)) k)) schema))
        all     (d/datoms hdb :eavt)
        tx-inst (into {} (for [dd all
                               :when (= :db/txInstant (attr-ident db (:a dd)))]
                           [(:e dd) (:v dd)]))
        inst-ms (fn [tx] (some-> ^java.util.Date (get tx-inst tx) .getTime))
        rank    (fn [a] (if (= :db.unique/identity (get-in schema [a :db/unique])) 1 2))
        cands   (for [dd all
                      :let [a (attr-ident db (:a dd))]
                      :when (and (:added dd) (or (= a :db/ident) (contains? uniques a)))]
                  {:eid (:e dd) :a a :v (:v dd) :tx (:tx dd)})
        pick    (fn [name-of cands]
                  ;; [rank attr-name instant printed-value] orders candidates
                  (->> cands
                       (map (fn [{:keys [a v tx] :as c}]
                              (let [cv (if (= a :db/ident) v (canon-value* name-of schema a v))]
                                (assoc c
                                       :name (if (= a :db/ident) [:db/ident v] [a cv])
                                       :key [(if (= a :db/ident) 0 (rank a)) (str a)
                                             (or (inst-ms tx) Long/MAX_VALUE) (pr-str cv)]))))
                       (group-by :eid)
                       (into {} (map (fn [[e cs]] [e (:name (first (sort-by :key cs)))])))))
        tx-names (into {} (map (fn [[tx inst]] [tx [:tx inst]])) tx-inst)
        simple  (merge (pick nil (remove #(holds-ref? schema (:a %)) cands)) tx-names)
        name-of (fn [e] (or (get simple e)
                            (throw (ex-info "a ref in a naming candidate points at an unnamed entity"
                                            {:e e}))))
        full    (merge (pick name-of cands) tx-names)]
    {:tx-inst tx-inst
     :ekey    full}))

(defn- entity-name [{:keys [ekey]} e]
  (or (get ekey e)
      (throw (ex-info "fixture entity without a stable name" {:e e}))))

(defn- canon-value [names schema sec-read e a v]
  (cond
    (= a :db.secondary/building-since-tx) [:tx (get (:tx-inst names) v)]
    (= a :db.secondary/config) (if (map? v) (dissoc v :path) v)
    ;; the primary holds a content hash; name the value the index holds for it
    (and sec-read (get-in schema [a :db.secondary/only]))
    [:secondary-only (sec-read a e v)]
    :else (canon-value* #(entity-name names %) schema a v)))

(defn- canon-datom [db names schema sec-read dd]
  (let [a (attr-ident db (:a dd))]
    [(entity-name names (:e dd)) a (canon-value names schema sec-read (:e dd) a (:v dd))]))

(defn- user-datoms
  "The datoms a fixture compares. With history: those of transactions whose
   instant lies in 2020, which leaves out the bootstrap transaction and
   anything an importer writes on its own behalf. Without history no
   transaction keeps an instant, so: every datom not on a system entity."
  [db names datoms]
  (if (dbi/-keep-history? db)
    (filter #(fixture-time? (get (:tx-inst names) (:tx %))) datoms)
    (remove (fn [dd]
              (let [n (get (:ekey names) (:e dd))]
                (and (= :db/ident (first n)) (system-ident? (second n)))))
            datoms)))

(defn- canon-schema [db]
  (into (sorted-map)
        (for [[k v] (dbi/-schema db)
              :when (and (keyword? k) (map? v) (not (system-ident? k)))]
          [k (into (sorted-map)
                   (for [[pk pv] (dissoc v :db/id :db.secondary/building-since-tx)]
                     [pk (if (= pk :db.secondary/config) (dissoc pv :path) pv)]))])))

(defn- run-query [db {:keys [query args valid-at]}]
  (let [db  (if valid-at (d/valid-at (d/history db) valid-at) db)
        res (apply d/q query db args)]
    (if (coll? res)
      (sort-canon (map #(walk/postwalk scalar %) res))
      (scalar res))))

(defn summarize
  "The id-free description of `db` that expected.edn holds. `spec` is a fixture
   spec; it supplies `:queries` and `:as-of-sets?`."
  [db {:keys [queries as-of-sets?]}]
  (let [names    (naming db)
        schema   (dbi/-schema db)
        sec-read (mman/secondary-only-reader db)
        canon    #(canon-datom db names schema sec-read %)
        current  (sort-canon (map canon (user-datoms db names (d/datoms db :eavt))))
        hist?    (dbi/-keep-history? db)
        history  (when hist?
                   (sort-canon
                    (for [dd (user-datoms db names (d/datoms (d/history db) :eavt))]
                      (into [(get (:tx-inst names) (:tx dd))] (conj (canon dd) (:added dd))))))
        insts    (sort (filter fixture-time? (vals (:tx-inst names))))]
    (cond-> {:config  (into (sorted-map)
                            (select-keys (dbi/-config db) [:keep-history? :attribute-refs? :schema-flexibility]))
             :schema  (canon-schema db)
             :counts  (cond-> (sorted-map :current (count current) :txs (count insts))
                        hist? (assoc :history (count history)))
             :current current
             :queries (vec (for [q queries]
                             (into (sorted-map) (assoc q :result (run-query db q)))))}
      hist? (assoc :history history
                   :as-of (into (sorted-map)
                                (for [inst insts]
                                  (let [ds (map canon (user-datoms db names (d/datoms (d/as-of db inst) :eavt)))]
                                    [inst (if as-of-sets? (sort-canon ds) (count ds))])))))))

;; ---------------------------------------------------------------------------
;; fixtures

(defn- store-cfg [n] {:backend :memory :id (java.util.UUID. 0x0800 n)})

(def ^:private base-cfg
  {:index :datahike.index/persistent-set
   :keep-history? true
   :schema-flexibility :write
   :attribute-refs? false})

;; 1. history ---------------------------------------------------------------

(defn- build-history! [conn]
  (tx! conn 1 [{:db/ident :p/name :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db/unique :db.unique/identity}
               {:db/ident :p/age :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
               {:db/ident :p/email :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db/unique :db.unique/value}
               {:db/ident :p/tags :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}
               {:db/ident :p/friend :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
               {:db/ident :p/nick :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db/noHistory true}
               {:db/ident :tx/author :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
               {:db/ident :tx/reason :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])
  (tx! conn 2 [{:db/id -1 :p/name "alice" :p/age 30 :p/email "alice@example.org" :p/tags [:admin :dev]
                :p/nick "al"}
               {:db/id -2 :p/name "bob" :p/age 40 :p/email "bob@example.org" :p/tags [:dev]
                :p/friend [-1]}
               {:db/id -3 :p/name "carol" :p/age 50 :p/tags [:ops] :p/friend [-1 -2]}]
       {:tx/author "generator" :tx/reason "initial load"})
  ;; card-one overwrite, noHistory overwrite, card-many add + retract
  (tx! conn 3 [{:db/id [:p/name "alice"] :p/age 31 :p/nick "al2" :p/friend [[:p/name "carol"]]}
               [:db/add [:p/name "bob"] :p/tags :ops]
               [:db/retract [:p/name "bob"] :p/tags :dev]]
       {:tx/author "generator" :tx/reason "birthday"})
  ;; retract, then reassert the same value
  (tx! conn 4 [[:db/retract [:p/name "bob"] :p/email "bob@example.org"]])
  (tx! conn 5 [[:db/add [:p/name "bob"] :p/email "bob@example.org"]]
       {:tx/reason "restore email"})
  ;; a fully retracted entity, including the refs that point at it
  (tx! conn 6 [[:db/retractEntity [:p/name "carol"]]] {:tx/reason "carol leaves"})
  ;; schema change mid-history: a new attribute, a doc on an old one
  (tx! conn 7 [{:db/ident :p/score :db/valueType :db.type/double :db/cardinality :db.cardinality/one}
               {:db/id :p/age :db/doc "age in years"}])
  (tx! conn 8 [{:p/name "dave" :p/score 1.5 :p/age 20}
               {:db/id [:p/name "alice"] :p/score 9.25}])
  ;; the noHistory attribute again, and a card-one retraction
  (tx! conn 9 [{:db/id [:p/name "alice"] :p/nick "al3"}
               [:db/retract [:p/name "dave"] :p/age 20]]
       {:tx/author "generator"}))

(def ^:private history-queries
  [{:name "people" :query '[:find ?n ?a :where [?e :p/name ?n] [(get-else $ ?e :p/age -1) ?a]]}
   {:name "friends" :query '[:find ?n ?f :where [?e :p/friend ?x] [?e :p/name ?n] [?x :p/name ?f]]}
   {:name "nick" :query '[:find ?nick :where [?e :p/name "alice"] [?e :p/nick ?nick]]}
   {:name "lookup by unique value" :query '[:find ?n :where [?e :p/email "bob@example.org"] [?e :p/name ?n]]}
   {:name "tx metadata" :query '[:find ?inst ?author ?reason
                                 :where [?tx :db/txInstant ?inst] [?tx :tx/reason ?reason]
                                 [(get-else $ ?tx :tx/author "-") ?author]]}
   {:name "alice's ages over time"
    :query '[:find ?a ?inst ?added :in $ $h :where [?e :p/name "alice"] [$h ?e :p/age ?a ?tx ?added]
             [$h ?tx :db/txInstant ?inst]]
    :history-arg? true}])

;; 2. attribute refs, tuples, all value types --------------------------------

(def ^:private binary-attrs
  "Not declarable under `:attribute-refs? true` on 0.8: the transaction fails
   with \"Cannot store nil as a value at [:db/add <e> 2 nil]\", because these
   value types have no system entity to point `:db/valueType` at."
  #{:v/bytes :v/floats :v/doubles})

(defn- build-value-types!
  "Every value type, every tuple shape. With `binary?` false the three types in
   `binary-attrs` are left out."
  [conn binary?]
  (tx! conn 1 (cond->> [{:db/ident :v/key :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                         :db/unique :db.unique/identity}
                        {:db/ident :v/uuid :db/valueType :db.type/uuid :db/cardinality :db.cardinality/one
                         :db/unique :db.unique/value}
                        {:db/ident :v/long :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                        {:db/ident :v/bigint :db/valueType :db.type/bigint :db/cardinality :db.cardinality/one}
                        {:db/ident :v/bigdec :db/valueType :db.type/bigdec :db/cardinality :db.cardinality/one}
                        {:db/ident :v/float :db/valueType :db.type/float :db/cardinality :db.cardinality/one}
                        {:db/ident :v/double :db/valueType :db.type/double :db/cardinality :db.cardinality/many}
                        {:db/ident :v/nan :db/valueType :db.type/double :db/cardinality :db.cardinality/one}
                        {:db/ident :v/number :db/valueType :db.type/number :db/cardinality :db.cardinality/many}
                        {:db/ident :v/instant :db/valueType :db.type/instant :db/cardinality :db.cardinality/one}
                        {:db/ident :v/bytes :db/valueType :db.type/bytes :db/cardinality :db.cardinality/one}
                        {:db/ident :v/keyword :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
                        {:db/ident :v/symbol :db/valueType :db.type/symbol :db/cardinality :db.cardinality/one}
                        {:db/ident :v/boolean :db/valueType :db.type/boolean :db/cardinality :db.cardinality/one}
                        {:db/ident :v/string :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
                        {:db/ident :v/ref :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
                        {:db/ident :v/refs :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
                        {:db/ident :v/part :db/valueType :db.type/ref :db/cardinality :db.cardinality/many
                         :db/isComponent true}
                        {:db/ident :v/floats :db/valueType :db.type/float-array :db/cardinality :db.cardinality/one}
                        {:db/ident :v/doubles :db/valueType :db.type/double-array :db/cardinality :db.cardinality/one}
                        {:db/ident :v/hetero :db/valueType :db.type/tuple :db/cardinality :db.cardinality/one
                         :db/tupleTypes [:db.type/long :db.type/string :db.type/keyword]}
                        {:db/ident :v/homo :db/valueType :db.type/tuple :db/cardinality :db.cardinality/one
                         :db/tupleType :db.type/long}
                        {:db/ident :v/ref-tuple :db/valueType :db.type/tuple :db/cardinality :db.cardinality/one
                         :db/tupleTypes [:db.type/ref :db.type/string]}
                        {:db/ident :v/key+ref :db/valueType :db.type/tuple :db/cardinality :db.cardinality/one
                         :db/tupleAttrs [:v/key :v/ref] :db/unique :db.unique/identity}
                        {:db/ident :v/key+long :db/valueType :db.type/tuple :db/cardinality :db.cardinality/one
                         :db/tupleAttrs [:v/key :v/long] :db/unique :db.unique/value}]
                (not binary?) (into [] (remove (comp binary-attrs :db/ident)))))
  ;; A tuple's ref component is stored as given: a tempid or lookup ref inside a
  ;; tuple is NOT resolved on 0.8 (it is stored as the literal -1), so the
  ;; target is transacted first and its entity id written into the tuple.
  (tx! conn 2 [{:v/key "target"}])
  (tx! conn 3 [(cond-> {:db/id -2
                        :v/key "all"
                        :v/uuid #uuid "11111111-2222-3333-4444-555555555555"
                        :v/long 42
                        :v/bigint 123456789012345678901234567890N
                        :v/bigdec 3.14159265358979323846M
                        :v/float (float 1.5)
                        :v/double #{2.5 Double/POSITIVE_INFINITY Double/NEGATIVE_INFINITY -0.0}
                ;; NaN card-one only: in a card-many collection 0.8's transactor
                ;; drops NaN, or every value after it (see the report)
                        :v/nan Double/NaN
                        :v/number #{7 7.5}
                        :v/instant #inst "1999-12-31T23:59:59.999-00:00"
                        :v/bytes (byte-array [0 1 2 127 -128 -1])
                        :v/keyword :ns/kw
                        :v/symbol 'ns/sym
                        :v/boolean false
                        :v/string "unicode: äöü ☃ 😀"
                        :v/ref [:v/key "target"]
                        :v/refs [[:v/key "target"]]
                        :v/part [{:v/key "part-1" :v/long 1} {:v/key "part-2" :v/long 2}]
                        :v/floats (float-array [1.0 2.5 -3.25])
                        :v/doubles (double-array [0.1 0.2 1e300])
                        :v/hetero [1 "two" :three]
                        :v/homo [1 2 3]
                        :v/ref-tuple [(:db/id (d/entity @conn [:v/key "target"])) "points at target"]}
                 (not binary?) (#(apply dissoc % binary-attrs)))])
  (tx! conn 4 [{:db/id [:v/key "all"] :v/long 43 :v/bigdec 2.50M :v/boolean true}
               [:db/retract [:v/key "all"] :v/keyword :ns/kw]
               {:v/key "second" :v/ref [:v/key "all"] :v/long 7}])
  ;; a ref retargeted: the composite tuple must follow it
  (tx! conn 5 [{:db/id [:v/key "second"] :v/ref [:v/key "target"]}]))

(def ^:private attr-refs-queries
  [{:name "composite lookup with a ref"
    :query '[:find ?k :where [?t :v/key "target"] [(tuple "second" ?t) ?tup] [?e :v/key+ref ?tup] [?e :v/key ?k]]}
   {:name "composite unique value"
    :query '[:find ?k ?l :where [?e :v/key+long ?tup] [?e :v/key ?k] [?e :v/long ?l]]}
   {:name "who points at target"
    :query '[:find ?k :where [?t :v/key "target"] [?e :v/ref ?t] [?e :v/key ?k]]}
   {:name "ref inside a tuple"
    :query '[:find ?k ?s :where [?e :v/ref-tuple ?tup] [(nth ?tup 0) ?r] [(nth ?tup 1) ?s] [?r :v/key ?k]]}
   {:name "components"
    :query '[:find ?k :where [?e :v/key "all"] [?e :v/part ?p] [?p :v/key ?k]]}
   {:name "lookup by uuid"
    :query '[:find ?k :where [?e :v/uuid #uuid "11111111-2222-3333-4444-555555555555"] [?e :v/key ?k]]}
   {:name "pull" :query '[:find (pull ?e [:v/key :v/long :v/bigint :v/bigdec :v/float :v/instant
                                          :v/keyword :v/symbol :v/boolean :v/string :v/hetero :v/homo])
                          :where [?e :v/key "all"]]}])

;; 3a. store refs and reified cross-database references -------------------

(def ^:private blob-texts
  {:first   "the first blob payload"
   :second  "a second, different payload"
   ;; referenced once, then overwritten: reachable ONLY through history
   :history "a payload only history still names"})

(defn- blob-id-of [k] (blob/blob-id (.getBytes ^String (blob-texts k) "UTF-8")))

(def blob-payloads
  "Blobs written into the source store with `k/bassoc`, by content id."
  (into (sorted-map) (for [[k s] blob-texts] [(blob-id-of k) s])))

(defn- build-store-refs! [conn]
  (doseq [[id s] blob-payloads]
    (k/bassoc (:store @conn) id (.getBytes ^String s "UTF-8") {:sync? true}))
  (tx! conn 1 [{:db/ident :doc/name :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db/unique :db.unique/identity}
               {:db/ident :doc/file :db/valueType :db.type/store-ref :db/cardinality :db.cardinality/one}
               {:db/ident :doc/files :db/valueType :db.type/store-ref :db/cardinality :db.cardinality/many}
               {:db/ident :doc/links :db/valueType :db.type/ref :db/cardinality :db.cardinality/many
                :db/isComponent true}
               {:db/ident :link/key :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db/unique :db.unique/identity}])
  (let [id1 (blob-id-of :first) id2 (blob-id-of :second) id3 (blob-id-of :history)]
    (tx! conn 2 [{:doc/name "one" :doc/file id1}
                 {:doc/name "draft" :doc/file id3}
                 {:doc/name "both" :doc/files [id1 id2]
                  :doc/links [{:link/key "living"
                               :dh.ref/db #uuid "0000aaaa-0000-0000-0000-000000000001"
                               :dh.ref/attr :entity/uuid
                               :dh.ref/value "uuid:0000bbbb-0000-0000-0000-000000000002"
                               :dh.ref/type :derived-from}
                              {:link/key "record"
                               :dh.ref/db #uuid "0000aaaa-0000-0000-0000-000000000001"
                               :dh.ref/attr :doc/title
                               :dh.ref/value "str:Roadmap"
                               :dh.ref/temporal "tx=536871113"
                               :dh.ref/type :cites}]}])
    ;; a store-ref overwritten: history keeps the old id, the blob must stay
    ;; and the draft's blob overwritten, so no current datom names it
    (tx! conn 3 [{:db/id [:doc/name "one"] :doc/file id2}
                 {:db/id [:doc/name "draft"] :doc/file id1}])))

(def ^:private store-refs-queries
  [{:name "files" :query '[:find ?n ?f :where [?e :doc/name ?n] [?e :doc/file ?f]]}
   {:name "many files" :query '[:find ?n ?f :where [?e :doc/name ?n] [?e :doc/files ?f]]}
   {:name "references by type"
    :query '[:find ?k ?db ?attr ?v ?type ?temporal
             :where [?l :dh.ref/type ?type] [?l :link/key ?k] [?l :dh.ref/db ?db] [?l :dh.ref/attr ?attr]
             [?l :dh.ref/value ?v] [(get-else $ ?l :dh.ref/temporal "-") ?temporal]]}])

;; 3b. secondary indexes ------------------------------------------------------

(def scriptum-path
  "The scriptum index's `:path` as the dump records it. An importer has to
   rewrite it (`:xform` on `:db.secondary/config`)."
  "target/fixtures-08/scriptum-source")

(defn await-ready
  "Wait until every declared secondary index of `conn` is `:ready`."
  [conn idents]
  (let [deadline (+ (System/currentTimeMillis) 20000)]
    (loop []
      (let [st (map #(get-in (d/db conn) [:schema % :db.secondary/status]) idents)]
        (cond (every? #{:ready} st) st
              (< (System/currentTimeMillis) deadline) (do (Thread/sleep 25) (recur))
              :else (throw (ex-info "secondary index not ready" {:status st})))))))

(defn- build-secondary! [conn]
  (tx! conn 1 [{:db/ident :item/sku :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db/unique :db.unique/identity}
               {:db/ident :item/qty :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
               {:db/ident :item/price :db/valueType :db.type/double :db/cardinality :db.cardinality/one}
               {:db/ident :item/body :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db.secondary/only true}])
  (tx! conn 2 [{:db/ident :idx/columns :db.secondary/type :stratum
                :db.secondary/attrs [:item/sku :item/qty :item/price]}
               {:db/ident :idx/fulltext :db.secondary/type :scriptum
                :db.secondary/attrs [:item/body]
                :db.secondary/config {:path scriptum-path}}])
  (await-ready conn [:idx/columns :idx/fulltext])
  (tx! conn 3 [{:item/sku "a-1" :item/qty 3 :item/price 2.5 :item/body "red apples from the orchard"}
               {:item/sku "b-2" :item/qty 10 :item/price 0.25 :item/body "blue berries"}
               {:item/sku "c-3" :item/qty 1 :item/price 100.0 :item/body "a crate for apples"}])
  ;; :item/body is never overwritten or retracted: export {:history? true}
  ;; refuses a :db.secondary/only value the index no longer holds
  ;; (manifest/refuse-unresolvable!, "Cannot export :item/body for entity 7
  ;; losslessly"), and scriptum keeps only current values.
  (tx! conn 4 [{:db/id [:item/sku "a-1"] :item/qty 4 :item/price 2.75}
               [:db/retract [:item/sku "b-2"] :item/qty 10]
               [:db/retract [:item/sku "b-2"] :item/price 0.25]]))

(def ^:private secondary-queries
  [{:name "rows" :query '[:find ?s ?q ?p :where [?e :item/sku ?s] [?e :item/qty ?q] [?e :item/price ?p]]}
   {:name "skus" :query '[:find ?s :where [?e :item/sku ?s]]}
   {:name "sum qty" :query '[:find (sum ?q) . :where [?e :item/qty ?q]]}
   {:name "count with body" :query '[:find (count ?e) . :where [?e :item/body _]]}])

;; 4. :schema-flexibility :read ----------------------------------------------

(defn- build-read! [conn]
  (tx! conn 1 [{:db/ident :r/id :db/unique :db.unique/identity}])
  (tx! conn 2 [{:r/id "x" :name "first" :n 1 :f (float 0.5) :big 10N :dec 1.10M :kw :a/b
                :inst #inst "2001-01-01" :tags "one" :flag true :uuid #uuid "00000000-0000-0000-0000-0000000000ff"}
               {:r/id "y" :name "second" :n 2 :other-entity "not a ref" :vec [1 "two"]}])
  (tx! conn 3 [{:db/id [:r/id "x"] :n 11 :name "first, renamed"}
               [:db/retract [:r/id "y"] :other-entity "not a ref"]])
  (tx! conn 4 [{:r/id "z" :n 3 :name "third"}]))

(def ^:private read-queries
  [{:name "names" :query '[:find ?id ?n ?v :where [?e :r/id ?id] [?e :name ?n] [?e :n ?v]]}
   {:name "x" :query '[:find (pull ?e [:r/id :name :n :f :big :dec :kw :inst :tags :flag :uuid]) :where [?e :r/id "x"]]}])

;; 5. branches ----------------------------------------------------------------

(defn- build-branches!
  "Main :db and a :feature branch forked from it, a commit on each side, then a
   merge of :feature into :db, an empty commit, and :snapshot reset to
   :feature's value with a keyword parent. The graph dump is written from
   `conn`."
  [conn cfg]
  (tx! conn 1 [{:db/ident :b/key :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db/unique :db.unique/identity}
               {:db/ident :b/val :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
               {:db/ident :b/side :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}])
  (tx! conn 2 [{:b/key "shared" :b/val 1}])
  (dv/branch! conn :db :feature)
  (let [feature (d/connect (assoc cfg :branch :feature))]
    (tx! conn 3 [{:b/key "main-only" :b/val 2} {:db/id [:b/key "shared"] :b/side :main}])
    (tx! feature 4 [{:b/key "feature-only" :b/val 3} {:db/id [:b/key "shared"] :b/val 10 :b/side :feature}])
    (tx! feature 5 [[:db/retract [:b/key "feature-only"] :b/val 3]])
    (dv/merge! conn #{:feature}
               [{:b/key "feature-only" :b/val 30} {:db/id [:b/key "shared"] :b/side :feature}]
               {:db/txInstant (t 6)})
    ;; a commit that adds no transaction
    @(d/load-entities conn [])
    (dv/force-branch! @feature :snapshot #{:feature})
    (d/release feature)
    conn))

(def ^:private branch-queries
  [{:name "keys" :query '[:find ?k ?v :where [?e :b/key ?k] [(get-else $ ?e :b/val -1) ?v]]}
   {:name "sides" :query '[:find ?k ?s :where [?e :b/key ?k] [?e :b/side ?s]]}])

;; 6. pg-datahike shapes: reserved numeric values and a dropped column --------

(def pg-nan  (BigDecimal. (BigInteger/valueOf 3) -200000))
(def pg-inf  (BigDecimal. (BigInteger/valueOf 2) -200000))
(def pg-ninf (BigDecimal. (BigInteger/valueOf -2) -200000))

(defn- build-pg! [conn]
  ;; the hint and column-catalog schema pg-datahike installs (subset)
  (tx! conn 1 [{:db/ident :datahike.pg/for-ident :db/valueType :db.type/keyword
                :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
               {:db/ident :datahike.pg/column :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
               {:db/ident :datahike.pg/hidden :db/valueType :db.type/boolean :db/cardinality :db.cardinality/one}
               {:db/ident :pg/type :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
               {:db/ident :pg/typmod :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
               {:db/ident :pg/table-oid :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
               {:db/ident :pg/not-null :db/valueType :db.type/boolean :db/cardinality :db.cardinality/one}
               {:db/ident :datahike.pg.column/address-key :db/valueType :db.type/string
                :db/cardinality :db.cardinality/one :db/unique :db.unique/value}
               {:db/ident :datahike.pg.column/name-key :db/valueType :db.type/string
                :db/cardinality :db.cardinality/one :db/unique :db.unique/value}
               {:db/ident :datahike.pg.column/attnum :db/valueType :db.type/long
                :db/cardinality :db.cardinality/one :db/index true}
               {:db/ident :datahike.pg.column/name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
               {:db/ident :datahike.pg.column/storage-ident :db/valueType :db.type/keyword
                :db/cardinality :db.cardinality/one :db/index true}
               {:db/ident :datahike.pg.column/dropped? :db/valueType :db.type/boolean
                :db/cardinality :db.cardinality/one}])
  ;; CREATE TABLE items (id bigint PRIMARY KEY, price numeric(10,2), note text)
  (tx! conn 2 [{:db/ident :items/db-row-exists :db/valueType :db.type/boolean
                :db/cardinality :db.cardinality/one :pg/table-oid 16384}
               {:db/ident :items/id :db/valueType :db.type/long :db/cardinality :db.cardinality/one
                :db/unique :db.unique/identity :pg/type "int8" :pg/not-null true}
               {:db/ident :items/price :db/valueType :db.type/bigdec :db/cardinality :db.cardinality/one
                :pg/type "numeric" :pg/typmod (+ (bit-or (bit-shift-left 10 16) 2) 4)}
               {:db/ident :items/note :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :pg/type "text"}
               {:datahike.pg.column/address-key "[1259 16384 1]" :datahike.pg.column/name-key "[16384 \"id\"]"
                :datahike.pg.column/attnum 1 :datahike.pg.column/name "id"
                :datahike.pg.column/storage-ident :items/id :datahike.pg.column/dropped? false}
               {:datahike.pg.column/address-key "[1259 16384 2]" :datahike.pg.column/name-key "[16384 \"price\"]"
                :datahike.pg.column/attnum 2 :datahike.pg.column/name "price"
                :datahike.pg.column/storage-ident :items/price :datahike.pg.column/dropped? false}
               {:datahike.pg.column/address-key "[1259 16384 3]" :datahike.pg.column/name-key "[16384 \"note\"]"
                :datahike.pg.column/attnum 3 :datahike.pg.column/name "note"
                :datahike.pg.column/storage-ident :items/note :datahike.pg.column/dropped? false}])
  ;; INSERT ... including NUMERIC 'NaN', 'Infinity', '-Infinity'
  (tx! conn 3 [{:items/db-row-exists true :items/id 1 :items/price 12.50M :items/note "finite"}
               {:items/db-row-exists true :items/id 2 :items/price pg-nan :items/note "nan"}
               {:items/db-row-exists true :items/id 3 :items/price pg-inf}
               {:items/db-row-exists true :items/id 4 :items/price pg-ninf :items/note "minus infinity"}])
  ;; ALTER TABLE items DROP COLUMN note
  (tx! conn 4 (into [{:datahike.pg/for-ident :items/note :datahike.pg/hidden true}
                     [:db/retract [:datahike.pg.column/address-key "[1259 16384 3]"]
                      :datahike.pg.column/name-key "[16384 \"note\"]"]
                     [:db/add [:datahike.pg.column/address-key "[1259 16384 3]"]
                      :datahike.pg.column/dropped? true]]
                    (for [[id v] [[1 "finite"] [2 "nan"] [4 "minus infinity"]]]
                      [:db/retract [:items/id id] :items/note v])))
  ;; ALTER TABLE items ADD COLUMN note text: the ident is taken, so pg$att<attnum>
  (tx! conn 5 [{:db/ident :items/pg$att4 :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :pg/type "text"}
               {:datahike.pg/for-ident :items/pg$att4 :datahike.pg/column "note"}
               {:datahike.pg.column/address-key "[1259 16384 4]" :datahike.pg.column/name-key "[16384 \"note\"]"
                :datahike.pg.column/attnum 4 :datahike.pg.column/name "note"
                :datahike.pg.column/storage-ident :items/pg$att4 :datahike.pg.column/dropped? false}])
  (tx! conn 6 [{:db/id [:items/id 1] :items/pg$att4 "new note"}]))

(def ^:private pg-queries
  [{:name "rows" :query '[:find ?id ?p :where [?e :items/db-row-exists true] [?e :items/id ?id]
                          [(get-else $ ?e :items/price :null) ?p]]}
   {:name "live columns" :query '[:find ?n ?attnum ?ident
                                  :where [?c :datahike.pg.column/name ?n] [?c :datahike.pg.column/attnum ?attnum]
                                  [?c :datahike.pg.column/storage-ident ?ident]
                                  [?c :datahike.pg.column/dropped? false]]}
   {:name "dropped columns" :query '[:find ?attnum ?ident
                                     :where [?c :datahike.pg.column/dropped? true]
                                     [?c :datahike.pg.column/attnum ?attnum]
                                     [?c :datahike.pg.column/storage-ident ?ident]]}
   {:name "hidden" :query '[:find ?i :where [?h :datahike.pg/hidden true] [?h :datahike.pg/for-ident ?i]]}
   {:name "old note values" :query '[:find ?v :where [_ :items/note ?v]]}
   {:name "price above 100" :query '[:find ?id :where [?e :items/price ?p] [(> ?p 100M)] [?e :items/id ?id]]}])

;; ---------------------------------------------------------------------------

;; 7. valid time ----------------------------------------------------------------

(defn- build-valid-time!
  "`:db.valid/from` / `:db.valid/to` on the transaction entity, read with
   `d/valid-at` over the history."
  [conn]
  (tx! conn 1 [{:db/ident :emp/name :db/valueType :db.type/string :db/cardinality :db.cardinality/one
                :db/unique :db.unique/identity}
               {:db/ident :emp/salary :db/valueType :db.type/long :db/cardinality :db.cardinality/one}])
  (tx! conn 2 [{:emp/name "bob" :emp/salary 100000}]
       {:db.valid/from #inst "2024-01-01" :db.valid/to #inst "2024-07-01"})
  (tx! conn 3 [{:emp/name "bob" :emp/salary 110000}]
       {:db.valid/from #inst "2024-07-01"})
  (tx! conn 4 [{:emp/name "alice" :emp/salary 80000}]
       {:db.valid/from #inst "2024-01-01"}))

(def ^:private valid-time-queries
  (vec (for [at [#inst "2023-06-01" #inst "2024-04-15" #inst "2024-08-15"]]
         {:name (str "valid at " (.toInstant ^java.util.Date at))
          :valid-at at
          ;; additions only, as valid_at_test does: a retraction's datom
          ;; carries the old value. No join on :emp/name, whose datom is
          ;; valid only in the window of the transaction that wrote it.
          :query '[:find ?s :where [?e :emp/salary ?s ?tx true]]})))

(def fixtures
  "One entry per dump directory. `:dir` is relative to `root`."
  [{:dir "history" :store-n 1 :config base-cfg :build build-history!
    :export {:history? true} :queries history-queries :as-of-sets? true}
   {:dir "attribute-refs" :store-n 2 :config (assoc base-cfg :attribute-refs? true)
    :build #(build-value-types! % false) :export {:history? true} :queries attr-refs-queries}
   {:dir "value-types" :store-n 8 :config base-cfg
    :build #(build-value-types! % true) :export {:history? true} :queries attr-refs-queries}
   ;; A :file store, because exporting an in-memory database that declares a
   ;; store-ref attribute fails on 0.8 (:flush-before-marking, from the blob
   ;; walk's GC mark).
   {:dir "store-refs" :store-n 3 :config base-cfg :build build-store-refs!
    :store {:backend :file :path "target/fixtures-08/store-refs-source"}
    :export {:history? true} :queries store-refs-queries :blobs? true}
   {:dir "secondary" :store-n 4 :config base-cfg :build build-secondary!
    :export {:history? true} :queries secondary-queries :secondary? true}
   {:dir "read-mode" :store-n 5 :config (assoc base-cfg :schema-flexibility :read) :build build-read!
    :export {:history? true} :queries read-queries}
   {:dir "branches" :store-n 6 :config base-cfg :build build-branches! :branches? true
    :export {} :queries branch-queries}
   {:dir "pg-shapes" :store-n 7 :config (assoc base-cfg :keep-history? false) :build build-pg!
    :export {} :queries pg-queries}
   {:dir "valid-time" :store-n 9 :config base-cfg :build build-valid-time!
    :export {:history? true} :queries valid-time-queries}])

(defn- prepare-queries
  "History queries take the history db as an extra argument."
  [db queries]
  (for [q queries]
    (if (:history-arg? q) (assoc q :args [(d/history db)]) q)))

(defn- fulltext-hits
  "SKUs the scriptum index finds per word. The primary holds only a hash for a
   :db.secondary/only value, so this is where the dumped VALUE shows."
  [db]
  (let [ft (get-in db [:secondary-indices :idx/fulltext])]
    (into (sorted-map)
          (for [w ["apples" "berries" "crate" "orchard"]]
            [w (into (sorted-set)
                     (for [e (es/entity-bitset-seq (sec/-search ft {:query w :field :value} nil))]
                       (:item/sku (d/entity db e))))]))))

(defn- stratum-rows
  "What the stratum index ITSELF holds, read from its columns
   (`ISecondaryScannable/-sec-value`, a point query on the dataset), per SKU.
   A Datalog query may be answered from the primary indexes instead, so it
   cannot show that the index was rebuilt right. The entity id comes from the
   primary; every value from stratum. Plus the index's own row estimate."
  [db]
  (let [idx (get-in db [:secondary-indices :idx/columns])]
    {:estimate (sec/-estimate idx {})
     :rows (into (sorted-map)
                 (for [sku ["a-1" "b-2" "c-3"]
                       :let [e (:db/id (d/entity db [:item/sku sku]))]]
                   [sku (into (sorted-map)
                              (for [a [:item/sku :item/qty :item/price]]
                                [a (scalar (sec/-sec-value idx a e))]))]))}))

(defn summarize-fixture
  "`summarize` plus the fixture-specific extras. Used by the generator on the
   source and by the test on the restore."
  [db spec]
  (let [qs (prepare-queries db (:queries spec))]
    (cond-> (update (summarize db (assoc spec :queries qs)) :queries
                    (fn [rs] (mapv #(dissoc % :args :history-arg?) rs)))
      (:secondary? spec)
      (assoc :secondary-indices (into (sorted-set) (keys (:secondary-indices db)))
             :fulltext (fulltext-hits db)
             :stratum-rows (stratum-rows db)))))

(defn- delete-tree! [f]
  (let [f (io/file f)]
    (when (.isDirectory f) (doseq [c (.listFiles f)] (delete-tree! c)))
    (io/delete-file f true)))

(defn- deep-sort
  "Every map and set in `x` in a defined order, so printing it is
   deterministic. Vectors keep their order: they are sorted where it matters."
  [x]
  (walk/postwalk
   (fn [v]
     (cond (and (map? v) (not (record? v)) (not (sorted? v)))
           (into (sorted-map-by canon-order) v)
           (and (set? v) (not (sorted? v)))
           (into (sorted-set-by canon-order) v)
           :else v))
   x))

(defn- write-edn!
  "One map entry per top-level key and one element per line for the long
   vectors, so a diff of expected.edn reads datom by datom. UTF-8."
  [file x]
  (io/make-parents file)
  (binding [*print-namespace-maps* false]
    (spit file
          (str "{"
               (str/join "\n "
                         (for [[k v] (sort-by key canon-order (deep-sort x))]
                           (if (and (sequential? v) (< 3 (count v)))
                             (str (pr-str k) "\n [" (str/join "\n  " (map pr-str v)) "]")
                             (if (and (map? v) (< 3 (count v)))
                               (str (pr-str k) "\n {" (str/join "\n  " (map (fn [[mk mv]] (str (pr-str mk) " " (pr-str mv))) v)) "}")
                               (str (pr-str k) " " (pr-str v))))))
               "}\n")
          :encoding "UTF-8")))

(defn- pinned-export!
  "export-db with the manifest's provenance pinned, so a regeneration on the
   same commit writes the same bytes."
  [db dir opts]
  (let [orig hasch.core/uuid
        n    (atom 0)]
    (with-redefs [hasch.core/uuid (fn ([] (java.util.UUID. 0x0800 (swap! n inc)))
                                    ([x] (orig x)))
                  dt/get-date (constantly (java.util.Date. (long base-ms)))]
      (if (instance? clojure.lang.IDeref db)
        (m/export-graph db dir opts)
        (m/export-db db dir opts)))))

(defn- pinned-squuid
  "`hasch.core/squuid` on the pinned clock: a commit id is the content uuid
   with the time in its top bits, and the wall-clock second made the graph
   manifest differ on every run."
  ([] (pinned-squuid (java.util.UUID/randomUUID)))
  ([^java.util.UUID u]
   (java.util.UUID. (bit-or (bit-shift-left (quot (long base-ms) 1000) 32)
                            (bit-and 0x00000000ffffffff (.getMostSignificantBits u)))
                    (.getLeastSignificantBits u))))

(defn graph-summary
  "The commit graph of a graph dump without commit or transaction ids, read
   from `store` (the source, or a restore): the heads as the store's branch
   records name them, and per commit of the manifest (by position) its role,
   its parents as the store records them, its first parent, and the
   instants of the transactions it adds over its first parent (all of them for
   a root or a reset). `id-of` maps a manifest commit id to the one in
   `store`; `pos-of` maps a commit id in `store` to its position, nil for one
   it does not know, which then shows as `:unmapped`. The first parent exists
   only in the manifest (0.8 stores a commit's parents as a set): it is taken
   from there, and the test checks that the store records it as a parent."
  [store manifest id-of pos-of]
  (let [commits (:commits manifest)
        pos (zipmap (map :id commits) (range))
        ;; edges the export reports as cut: the source still records them
        cut (into #{} (map (juxt :commit :parent))
                  (mapcat #(get-in manifest [:report %]) [:dropped-parents :missing-parents :cut-cycles]))
        pos* (fn [cid] (if-some [p (pos-of cid)] p :unmapped))
        insts (fn [db low high]
                (vec (for [tx (range (inc (long low)) (inc (long high)))
                           :let [dd (first (d/datoms db :eavt tx :db/txInstant))]
                           :when dd]
                       (:v dd))))]
    {:heads (into (sorted-map)
                  (for [b (k/get store :branches nil {:sync? true})]
                    [b (pos* (get-in (k/get store b nil {:sync? true}) [:meta :datahike/commit-id]))]))
     :commits (vec (for [{:keys [id role parents]} commits
                         :let [cid (id-of id)
                               db (dv/commit-as-db store cid)
                               fp (when-not (#{:reset :root} role) (first parents))
                               low (if fp (:max-tx (dv/commit-as-db store (id-of fp))) 536870912)]]
                     {:role role
                      :parents (vec (sort-by str (map pos* (remove #(contains? cut [id %])
                                                                           (get-in (k/get store cid nil {:sync? true})
                                                                                   [:meta :datahike/parents])))))
                      :first-parent (some-> fp pos)
                      :txs (insts db low (:max-tx db))}))
     :report (into (sorted-map)
                   (for [[k v] (:report manifest)]
                     [k (if (sequential? v)
                          (mapv (fn [e] (cond-> e
                                          (contains? e :commit) (update :commit pos)
                                          (uuid? (:parent e)) (update :parent pos)))
                                v)
                          v)]))}))

(defn- source-cfg [spec]
  (assoc (:config spec) :store (merge (store-cfg (:store-n spec)) (:store spec))))

(defn- generate-one! [spec]
  (let [cfg (source-cfg spec)
        dir (io/file root (:dir spec))
        orig-squuid hasch.core/squuid
        orig-uuid hasch.core/uuid]
    ;; the graph dump names commits, and a commit id hashes the database's
    ;; `:datahike/id` (a random uuid at creation) and takes squuid's clock:
    ;; pin both from the creation commit on
    (when (:branches? spec)
      (let [n (atom 0)]
        (alter-var-root #'hasch.core/uuid
                        (constantly (fn ([] (java.util.UUID. 0x0900 (swap! n inc)))
                                      ([x] (orig-uuid x))))))
      (alter-var-root #'hasch.core/squuid (constantly pinned-squuid)))
    (delete-tree! scriptum-path)
    (when (d/database-exists? cfg) (d/delete-database cfg))
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try
        (delete-tree! dir)
        (if (:branches? spec)
          (do ((:build spec) conn cfg)
              (let [man (pinned-export! conn (str dir) (:export spec))
                    store (:store @conn)]
                (write-edn! (io/file dir "expected.edn")
                            {:heads (into (sorted-map)
                                          (for [b (keys (:heads man))]
                                            [b (summarize-fixture (dv/branch-as-db store b) spec)]))
                             :graph (graph-summary store man identity
                                                   (zipmap (map :id (:commits man)) (range)))})))
          (do ((:build spec) conn)
              (pinned-export! @conn (str dir) (:export spec))
              (write-edn! (io/file dir "expected.edn")
                          (cond-> (summarize-fixture @conn spec)
                            (:blobs? spec) (assoc :blobs blob-payloads)))))
        (finally
          (d/release conn)
          (d/delete-database cfg)
          (when-let [p (get-in cfg [:store :path])] (delete-tree! p))
          (delete-tree! scriptum-path)
          (alter-var-root #'hasch.core/squuid (constantly orig-squuid))
          (alter-var-root #'hasch.core/uuid (constantly orig-uuid)))))))

(defn generate!
  "Regenerate every fixture (or the ones whose `:dir` is in `only`)."
  ([] (generate! nil))
  ([only]
   (let [orig dt/get-date]
     ;; a pinned wall clock: transactions the system makes itself get
     ;; previous-instant + 1 ms. alter-var-root, not binding: the writer runs on
     ;; its own thread.
     (alter-var-root #'dt/get-date (constantly (constantly (java.util.Date. (long base-ms)))))
     (try
       (doseq [spec fixtures :when (or (nil? only) (contains? (set only) (:dir spec)))]
         (println "generating" (:dir spec))
         (generate-one! spec))
       (finally (alter-var-root #'dt/get-date (constantly orig)))))))
