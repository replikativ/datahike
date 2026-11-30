(ns datahike.test.migrate-roundtrip-matrix-test
  "Which export/import combinations restore a database, stated as one matrix.

   Each SCENARIO builds a small source database through ordinary transactions
   and covers one feature the importer has to get right. Each is exported and
   imported along every DIMENSION:

     export order   `:sort?` true / false
     history        `:history?` true / false (every source keeps history)
     attribute refs off / on, source and target alike
     import path    `:stream` (`import-db`) / `:build` (`:build-indexes? true`)
     eids policy    `:allocate`, `:preserve` (into an empty target), `:offset`,
                    a function and a lookup-only `ILookup` (the same mapping)

   The ORACLE compares target and source by value, never by id: every entity
   is named by a stable key (the unique `:k` every scenario entity carries, an
   attribute's ident, a transaction's instant), refs and ref tuple elements are
   resolved to those keys, attributes to their idents. A cell is supposed to give
   (see `judge`):

     history export   the source's current state, full history (every assertion
                      and retraction with its transaction), schema, current and
                      historical AVET, the source's transactions in their order,
                      and `:verified? true`
     current export   the source's current state, schema and current AVET, its
                      transactions in their order, `:verified? true`, and a
                      history holding exactly the current datoms, each asserted
                      once in the transaction that asserted it in the source

   The index build refuses `:attribute-refs? true` and `:eids :offset`; those
   cells must refuse with that reason and nothing written to the target.

   Every cell is classified as `:pass`, `:fails` (wrong result), `:throws` or
   `:refused`. Cells that are wrong today are listed in `known-failures` with
   the backlog id of the defect and how they fail (the parts that differ, or the
   error); the test asserts they STILL fail exactly that way, so a fix flips the
   cell and the list has to be updated with it."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.migrate :as m]
            [datahike.migrate.fs :as fs])
  (:import [java.io File]))

;; ---------------------------------------------------------------------------
;; Databases

(defn- cfg [aref?]
  {:store {:backend :memory :id (random-uuid)}
   :keep-history? true
   :schema-flexibility :write
   :attribute-refs? aref?
   :allow-index-backfill? true})

(defn- fresh [aref?]
  (let [config (cfg aref?)]
    (d/create-database config)
    (d/connect config)))

(defn- teardown [conn]
  (let [config (:config @conn)]
    (d/release conn)
    (d/delete-database config)))

(defn- delete-tree [^File f]
  (when (.isDirectory f)
    (run! delete-tree (.listFiles f)))
  (.delete f))

(defn- eid [db k] (:db/id (d/entity db [:k k])))

(defn- attr-eid [db ident] (:db/id (d/entity db ident)))

(defn- rename!
  "Retract-then-add: the spelling that retires the old ident."
  [conn from to]
  (let [aid (attr-eid @conn from)]
    (d/transact conn [[:db/retract aid :db/ident from] [:db/add aid :db/ident to]])))

;; ---------------------------------------------------------------------------
;; Scenarios. Every entity carries `:k`, its key for the oracle.

(def ^:private k-attr
  {:db/ident :k :db/valueType :db.type/string :db/cardinality :db.cardinality/one
   :db/unique :db.unique/identity})

(defn- attr [ident type card & {:as more}]
  (merge {:db/ident ident :db/valueType type
          :db/cardinality (if (= card :many) :db.cardinality/many :db.cardinality/one)}
         more))

(defn- plain [conn]
  (d/transact conn [k-attr (attr :name :db.type/string :one) (attr :n :db.type/long :one)
                    (attr :tags :db.type/keyword :many)])
  (d/transact conn [{:k "a" :name "Ann" :n 1 :tags [:x :y]} {:k "b" :name "Bob" :n 2}])
  (d/transact conn [{:k "a" :n 3} [:db/retract [:k "a"] :tags :x]])
  (d/transact conn [{:k "c" :name "Cy"}])
  (d/transact conn [[:db/retractEntity [:k "b"]]])
  ;; back to an earlier value, and a value retracted and asserted again
  (d/transact conn [{:k "a" :n 1 :tags :x}]))

(defn- card-widen [conn]
  (d/transact conn [k-attr (attr :tag :db.type/keyword :one)])
  (d/transact conn [{:k "a" :tag :x} {:k "b" :tag :y}])
  (d/transact conn [{:k "a" :tag :z}])
  (d/transact conn [{:db/id [:db/ident :tag] :db/cardinality :db.cardinality/many}])
  (d/transact conn [{:k "a" :tag :w}])
  (d/transact conn [[:db/retract [:k "b"] :tag :y]]))

(defn- card-narrow [conn]
  (d/transact conn [k-attr (attr :tags :db.type/keyword :many)])
  (d/transact conn [{:k "a" :tags [:x :y]} {:k "b" :tags [:z]}])
  (d/transact conn [[:db/retract [:k "a"] :tags :y]])
  (d/transact conn [{:db/id [:db/ident :tags] :db/cardinality :db.cardinality/one}])
  (d/transact conn [{:k "a" :tags :q}]))

(defn- index-toggle [conn]
  (d/transact conn [k-attr (attr :score :db.type/long :one)])
  (d/transact conn [{:k "a" :score 7} {:k "b" :score 11}])
  (d/transact conn [{:db/id [:db/ident :score] :db/index true}])
  (d/transact conn [{:k "c" :score 13} {:k "a" :score 8}])
  (d/transact conn [{:db/id [:db/ident :score] :db/index false}])
  (d/transact conn [{:k "b" :score 12}]))

(defn- unique-toggle [conn]
  (d/transact conn [k-attr (attr :code :db.type/string :one)])
  (d/transact conn [{:k "a" :code "x"} {:k "b" :code "y"}])
  (d/transact conn [{:db/id [:db/ident :code] :db/unique :db.unique/identity}])
  (d/transact conn [{:k "c" :code "z"} {:k "a" :code "w"}])
  (d/transact conn [[:db/retract [:db/ident :code] :db/unique :db.unique/identity]])
  (d/transact conn [{:k "d" :code "y"}]))

(defn- rename
  "A value written only under the old name, one rewritten under the new name,
   and the old name taken by a new attribute afterwards."
  [conn]
  (d/transact conn [k-attr (attr :p/name :db.type/string :one)])
  (d/transact conn [{:k "a" :p/name "Ann"} {:k "c" :p/name "Cy"}])
  (rename! conn :p/name :p/full)
  (d/transact conn [{:k "b" :p/full "Bob"}])
  (d/transact conn [{:k "a" :p/full "Anna"}])
  (d/transact conn [(attr :p/name :db.type/long :one)])
  (d/transact conn [{:k "b" :p/name 7}]))

(defn- double-rename [conn]
  (d/transact conn [k-attr (attr :p/a :db.type/string :one)])
  (d/transact conn [{:k "a" :p/a "one"}])
  (let [aid (attr-eid @conn :p/a)]
    (d/transact conn [[:db/retract aid :db/ident :p/a] [:db/add aid :db/ident :p/b]
                      [:db/retract aid :db/ident :p/b] [:db/add aid :db/ident :p/c]]))
  (d/transact conn [{:k "a" :p/c "two"}]))

(defn- rename-tuple-component [conn]
  (d/transact conn [k-attr (attr :pal :db.type/ref :one) (attr :label :db.type/string :one)])
  (d/transact conn [(attr :pair :db.type/tuple :one :db/tupleAttrs [:pal :label])])
  (d/transact conn [{:k "a" :label "A"}])
  (d/transact conn [{:k "b" :label "B" :pal [:k "a"]}])
  (rename! conn :pal :friend)
  (d/transact conn [{:k "c" :label "C" :friend [:k "b"]}]))

(defn- tuples
  "Composite (with a ref component), homogeneous and heterogeneous (with a ref
   element) tuples. Not a homogeneous ref tuple (`:db/tupleType :db.type/ref`):
   the transactor reads its value as a lookup ref, so no database holds one
   (see `datahike.migrate.ids/tuple-ref-slots`)."
  [conn]
  (d/transact conn [k-attr (attr :pal :db.type/ref :one) (attr :label :db.type/string :one)])
  (d/transact conn [(attr :pair :db.type/tuple :one :db/tupleAttrs [:pal :label])
                    (attr :coords :db.type/tuple :one :db/tupleType :db.type/long)
                    (attr :hetero :db.type/tuple :one :db/tupleTypes [:db.type/ref :db.type/string])])
  (d/transact conn [{:k "a" :label "A"} {:k "b" :label "B"}])
  (let [a (eid @conn "a") b (eid @conn "b")]
    (d/transact conn [{:k "c" :label "C" :pal a :coords [1 2 3] :hetero [b "x"]}])
    (d/transact conn [{:k "c" :pal b :coords [4 5 6] :hetero [a "y"]}])
    (d/transact conn [{:k "d" :label "D" :pal a}])))

(defn- tx-refs
  "Refs to transaction entities as scalar values."
  [conn]
  (d/transact conn [k-attr (attr :at :db.type/ref :one) (attr :note :db.type/string :one)])
  (let [t1 (:max-tx (:db-after (d/transact conn [{:k "a"}])))]
    ;; a ref to the transaction that writes it, and one to an earlier one
    (d/transact conn [{:k "b" :at :db/current-tx}])
    (d/transact conn [{:k "c" :at t1}])
    ;; a ref to a transaction that only appears later
    (let [later (+ 2 (long (:max-tx @conn)))]
      (d/transact conn [{:k "d" :at later}])
      (d/transact conn [{:k "e"}])
      (is (= later (:max-tx @conn)) "precondition: the referenced transaction exists"))
    ;; transaction metadata pointing at an entity
    (d/transact conn {:tx-data [{:k "f"}] :tx-meta {:note "meta" :at [:k "a"]}})))

(defn- tx-ref-tuples
  "Refs to transaction entities as tuple elements, kept apart from `tx-refs`
   so that a fix of one shows."
  [conn]
  (d/transact conn [k-attr (attr :at-pair :db.type/tuple :one :db/tupleTypes [:db.type/ref :db.type/long])])
  (let [t1 (:max-tx (:db-after (d/transact conn [{:k "a"}])))]
    (d/transact conn [{:k "c" :at-pair [t1 1]}])
    (let [later (+ 2 (long (:max-tx @conn)))]
      (d/transact conn [{:k "d" :at-pair [later 2]}])
      (d/transact conn [{:k "e"}])
      (is (= later (:max-tx @conn)) "precondition: the referenced transaction exists"))))

(defn- unique-handoff [conn]
  (d/transact conn [k-attr (attr :email :db.type/string :one :db/unique :db.unique/value)])
  (d/transact conn [{:k "a"}])
  (d/transact conn [{:k "b" :email "x@y"}])
  ;; the higher id gives the value up, the lower one takes it
  (d/transact conn [[:db/retract [:k "b"] :email "x@y"] [:db/add [:k "a"] :email "x@y"]]))

(defn- no-history [conn]
  (d/transact conn [k-attr (attr :secret :db.type/string :one)])
  (d/transact conn [{:k "a" :secret "s1"}])
  (d/transact conn [{:db/id [:db/ident :secret] :db/noHistory true}])
  (d/transact conn [{:k "a" :secret "s2"}])
  (d/transact conn [{:k "a" :secret "s3"}])
  (d/transact conn [{:db/id [:db/ident :secret] :db/noHistory false}])
  (d/transact conn [{:k "a" :secret "s4"}]))

(defn- components [conn]
  (d/transact conn [k-attr (attr :child :db.type/ref :many :db/isComponent true)])
  (d/transact conn [{:k "p" :child [{:k "c1"} {:k "c2"}]}])
  (d/transact conn [[:db/retract [:k "p"] :child [:k "c2"]]])
  (d/transact conn [{:k "q" :child [{:k "c3"}]}])
  (d/transact conn [[:db/retractEntity [:k "p"]]]))

(defn- schema-with-data
  "Schema changes and data depending on them in one transaction, the data
   entity older (lower id) than the attribute."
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

(def ^:private scenarios
  "name -> [build-fn, attribute-refs modes it applies to]. A rename is only
   meaningful under attribute refs: without them a datom holds the keyword."
  {:plain                  [plain #{false true}]
   :card-widen             [card-widen #{false true}]
   :card-narrow            [card-narrow #{false true}]
   :index-toggle           [index-toggle #{false true}]
   :unique-toggle          [unique-toggle #{false true}]
   :rename                 [rename #{true}]
   :double-rename          [double-rename #{true}]
   :rename-tuple-component [rename-tuple-component #{true}]
   :tuples                 [tuples #{false true}]
   :tx-refs                [tx-refs #{false true}]
   :tx-ref-tuples          [tx-ref-tuples #{false true}]
   :unique-handoff         [unique-handoff #{false true}]
   :no-history             [no-history #{false true}]
   :components             [components #{false true}]
   :schema-with-data       [schema-with-data #{false true}]})

;; ---------------------------------------------------------------------------
;; Oracle: a database as values, ids replaced by stable keys

(defn- system-ident? [k]
  (and (keyword? k)
       (let [n (namespace k)] (or (= "db" n) (some-> n (str/starts-with? "db."))))))

(defn- attr-ident [db a]
  (if (keyword? a) a (get (:ref-ident-map db) a [:attr-eid a])))

(defn- entity-keys
  "`:keys` {eid -> key}: `[:k v]` (the current value, else the last one),
   `[:ident kw]`, or `[:tx instant-ms n]` (the n-th transaction of that
   millisecond). `:tx-order` the transaction keys in transaction-id order."
  [db]
  (let [hist (d/datoms (d/history db) :eavt)
        by-attr (fn [ident] (filter #(= ident (attr-ident db (:a %))) hist))
        txs (->> (d/datoms db :eavt)
                 (filter #(= :db/txInstant (attr-ident db (:a %))))
                 (map (fn [d] [(:e d) (.getTime ^java.util.Date (:v d))]))
                 (sort-by first))
        tx-keys (into {} (for [[ms es] (group-by second txs)
                               [n [e]] (map-indexed vector es)]
                           [e [:tx ms n]]))
        k-keys (->> (concat (->> (by-attr :k) (filter :added) (sort-by :tx))
                            ;; the current value wins: a current-only dump knows no other
                            (filter #(= :k (attr-ident db (:a %))) (d/datoms db :eavt)))
                    (into {} (map (fn [d] [(:e d) [:k (:v d)]]))))
        ident-hist (->> (by-attr :db/ident) (filter :added) (sort-by :tx)
                        (into {} (map (fn [d] [(:e d) [:ident (:v d)]]))))
        ident-now (->> (d/datoms db :eavt)
                       (filter #(= :db/ident (attr-ident db (:a %))))
                       (into {} (map (fn [d] [(:e d) [:ident (:v d)]]))))
        idents (merge ident-hist ident-now)]
    {:keys (merge k-keys idents tx-keys)
     :tx-order (mapv (comp tx-keys first) txs)
     ;; every ident an attribute ever had -> the one it has now
     :aliases (into {} (for [d (by-attr :db/ident) :let [now (idents (:e d))] :when now]
                         [(:v d) (second now)]))}))

(defn- ref-mask
  "Which positions of attribute `a`'s value are entity ids: `:all`, `:each`,
   a vector of booleans for a tuple, or nil. A composite may still name a
   component by an ident it has given up (B3); `aliases` finds it."
  [schema aliases a]
  (let [{:db/keys [valueType tupleType tupleTypes tupleAttrs]} (get schema a)
        component (fn [c] (if (contains? schema c) c (aliases c)))]
    (cond
      (= :db.type/ref valueType) :all
      (= :db.type/ref tupleType) :each
      tupleTypes (mapv #(= :db.type/ref %) tupleTypes)
      tupleAttrs (mapv #(= :db.type/ref (get-in schema [(component %) :db/valueType])) tupleAttrs)
      :else nil)))

(defn- resolver [db]
  (let [{ks :keys aliases :aliases} (entity-keys db)
        schema (d/schema db)
        ekey (fn [e] (get ks e [:eid e]))
        value (fn [a v]
                (if (system-ident? a)
                  ;; under attribute refs a schema value names a system entity
                  (cond (number? v) (ekey v)
                        (vector? v) (mapv #(if (number? %) (ekey %) %) v)
                        :else v)
                  (let [mask (ref-mask schema aliases a)]
                    (cond
                      (nil? mask) v
                      (= :all mask) (ekey v)
                      (= :each mask) (mapv ekey v)
                      (not= (count mask) (count v)) [:tuple-arity v]
                      :else (mapv (fn [ref? x] (if (and ref? (some? x)) (ekey x) x)) mask v)))))]
    {:ekey ekey
     :datom (fn [d with-tx?]
              (let [a (attr-ident db (:a d))
                    row [(ekey (:e d)) a (value a (:v d))]]
                (if with-tx? (conj row (ekey (:tx d)) (:added d)) row)))}))

(defn- user-datom?
  "Not a transaction's instant (that is its key), not a system entity's
   datom (attribute refs install those; they are not the import's to restore)."
  [{:keys [ekey]} db d]
  (let [k (ekey (:e d))]
    (and (not= :db/txInstant (attr-ident db (:a d)))
         (not (and (= :ident (first k)) (system-ident? (second k)))))))

(defn- data-datom?
  "Not a schema datom: the current schema is compared through `d/schema`."
  [db d]
  (not (system-ident? (attr-ident db (:a d)))))

(defn- user-attrs [db]
  (sort (filter #(and (keyword? %) (not (system-ident? %))) (keys (d/schema db)))))

(defn- avet
  "{attribute -> its AVET rows} for the user attributes and `:db/ident` (the
   lookup of an attribute by name), system entities left out."
  [db r attrs]
  (into {} (for [a (cons :db/ident attrs)]
             [a (try (set (for [d (d/datoms db {:index :avet :components [a]})
                                :when (user-datom? r db d)]
                            ((:datom r) d true)))
                     (catch Exception e [:throws (ex-message e)]))])))

(defn- picture
  "Everything the oracle compares about `db`."
  [db]
  (let [r (resolver db)
        hdb (d/history db)
        attrs (user-attrs db)
        current (for [d (d/datoms db :eavt)
                      :when (and (user-datom? r db d) (data-datom? db d))]
                  ((:datom r) d true))]
    {;; the current data with the transaction that asserted each datom
     :current (frequencies current)
     ;; the same for the schema entities
     :current-schema (frequencies (for [d (d/datoms db :eavt)
                                        :when (and (user-datom? r db d) (not (data-datom? db d)))]
                                    ((:datom r) d true)))
     :history (set (for [d (d/datoms hdb :eavt) :when (user-datom? r db d)]
                     ((:datom r) d true)))
     :data-history (frequencies (for [d (d/datoms hdb :eavt)
                                      :when (and (user-datom? r db d) (data-datom? db d))]
                                  ((:datom r) d true)))
     :tx-order (:tx-order (entity-keys db))
     ;; every datom, transactions and schema included, read through AEVT as
     ;; through EAVT; nothing else here reads AEVT
     :aevt-agrees? (let [raw (fn [ds] (set (map (juxt :e :a :v :tx :added) ds)))]
                     (and (= (raw (d/datoms db :eavt)) (raw (d/datoms db :aevt)))
                          (= (raw (d/datoms hdb :eavt)) (raw (d/datoms hdb :aevt)))))
     ;; a transaction's instant is dated by that transaction
     :tx-stamps-own? (every? #(= (:e %) (:tx %))
                             (filter #(= :db/txInstant (attr-ident db (:a %)))
                                     (d/datoms hdb :eavt)))
     ;; attribute refs keep the instants in AVET too; they agree with EAVT
     :tx-avet-agrees? (or (not (:attribute-refs? (:config db)))
                          (let [raw (fn [ds] (set (for [d ds :when (= :db/txInstant (attr-ident db (:a d)))]
                                                    [(:e d) (:v d) (:tx d) (:added d)])))]
                            (and (= (raw (d/datoms db :eavt))
                                    (raw (d/datoms db {:index :avet :components [:db/txInstant]})))
                                 (= (raw (d/datoms hdb :eavt))
                                    (raw (d/datoms hdb {:index :avet :components [:db/txInstant]}))))))
     ;; {key -> eid} of every entity that ever had a key, and of the current ones
     :eids (into {} (for [d (d/datoms hdb :eavt) :when (= :k (attr-ident db (:a d)))]
                      [(:v d) (:e d)]))
     :current-eids (into {} (for [d (d/datoms db :eavt) :when (= :k (attr-ident db (:a d)))]
                              [(:v d) (:e d)]))
     :schema (into {} (for [a attrs] [a (dissoc (get (d/schema db) a) :db/id)]))
     :avet (avet db r attrs)
     :history-avet (avet hdb r attrs)
     ;; the next write must not reuse an id the database holds
     :max-ids-cover? (let [ds (d/datoms hdb :eavt)
                           txs (set (map :tx ds))]
                       (and (>= (long (:max-tx db)) (long (reduce max 0 txs)))
                            (>= (long (:max-eid db))
                                (long (reduce max 0 (remove txs (map :e ds)))))
                            ;; the next entity id is not one the database holds
                            (not (contains? (into txs (map :e ds)) (inc (long (:max-eid db)))))))}))

(defn- diff [x y]
  (cond
    (and (set? x) (set? y))
    {:missing (take 4 (set/difference x y)) :extra (take 4 (set/difference y x))}
    (and (map? x) (map? y) (every? integer? (vals x)))
    {:missing (take 4 (remove #(= (x %) (y %)) (keys x)))
     :extra (take 4 (remove #(contains? x %) (keys y)))}
    :else {:expected x :actual y}))

(defn- judge
  "{part -> difference} for every part of the target that does not match what
   this cell is supposed to give.

     history export   current state, full history, schema, current and
                      historical AVET
     current export   current state, schema, current AVET, and a data history
                      of exactly the source's current datoms, each asserted once
                      in the transaction that asserted it
     both             the source's transactions in their order (a streaming
                      import may add transactions after them, the index build
                      none), EAVT and AEVT agreeing, `:verified? true`, and the
                      ids the policy promises: the source's under `:preserve`,
                      the mapped ones under a function or lookup"
  [src dst {:keys [history? path eids]} report]
  (let [expected (if history?
                   (select-keys src [:current :current-schema :history :schema :avet :history-avet])
                   (assoc (select-keys src [:current :current-schema :schema :avet])
                          :data-history (:current src)))
        actual (select-keys dst (keys expected))
        order (:tx-order src)
        ids (if history? :eids :current-eids)
        promised-eids (case eids
                        :preserve (ids src)
                        (:fn :lookup) (update-vals (ids src) #(+ (long %) 5000))
                        nil)]
    (cond-> (into {} (for [[p v] expected :when (not= v (actual p))] [p (diff v (actual p))]))
      (not= order (if (= :build path)
                    (:tx-order dst)
                    (vec (take (count order) (:tx-order dst)))))
      (assoc :tx-order {:expected order :actual (:tx-order dst)})
      (not (:aevt-agrees? dst))
      (assoc :aevt :disagrees-with-eavt)
      (not (:tx-stamps-own? dst))
      (assoc :tx-stamps :not-their-own-transaction)
      (not (:tx-avet-agrees? dst))
      (assoc :tx-avet :disagrees-with-eavt)
      (not (:max-ids-cover? dst))
      (assoc :max-ids [(:max-eid dst) (:max-tx dst)])
      (and promised-eids (not= promised-eids (ids dst)))
      (assoc :eids {:expected promised-eids :actual (ids dst)})
      (not (true? (:verified? report)))
      (assoc :verified? (:verified? report)))))

;; ---------------------------------------------------------------------------
;; The matrix

(def ^:private eids-policies
  {:allocate :allocate
   :preserve :preserve
   :offset   :offset
   ;; a computed mapping, as a caller would write one for a disjoint id space
   :fn       (fn [e] (+ (long e) 5000))
   ;; the same as a lookup-only mapping, the shape `datahike.migrate.ids` reads
   :lookup   (reify clojure.lang.ILookup
               (valAt [_ e] (+ (long e) 5000))
               (valAt [_ e _] (+ (long e) 5000)))})

(defn- refusal-expected
  "What the index build names when it refuses this cell, or nil."
  [{:keys [path aref? eids]}]
  (when (= :build path)
    (cond aref? ":attribute-refs? true"
          (= :offset eids) ":eids :offset")))

(defn- target-state
  "Enough of `db` to tell that nothing was written."
  [db]
  [(count (d/datoms db :eavt)) (count (d/datoms (d/history db) :eavt))
   (:max-eid db) (:max-tx db) (:hash db)])

(defn- import! [dst dir {:keys [path eids]}]
  (try
    {:report (m/import-db dst dir (cond-> {:eids (eids-policies eids)}
                                    (= :build path) (assoc :build-indexes? true)))}
    (catch Exception e
      {:error (or (:error (ex-data e)) (type e)) :message (ex-message e)})))

(defn- run-cell [src-picture dir {:keys [aref?] :as cell}]
  (let [dst (fresh aref?)]
    (try
      (let [before (target-state @dst)
            {:keys [report error message]} (import! dst dir cell)
            reason (refusal-expected cell)]
        (cond
          (and reason (= :import/build-indexes-refused error))
          (if (and (= before (target-state @dst)) (str/includes? message reason))
            {:outcome :refused}
            {:outcome :fails :problems {:refusal (target-state @dst) :message message}})

          error
          {:outcome :throws :error error :message message}

          :else
          (let [problems (judge src-picture (picture @dst) cell report)]
            (if (empty? problems)
              {:outcome :pass}
              {:outcome :fails :problems problems}))))
      (finally (teardown dst)))))

(defn- scenario-cells
  "[cell result] for every dimension of one scenario under one attribute-refs
   mode: four dumps, ten imports each."
  [scenario build aref?]
  (let [src (fresh aref?)]
    (try
      (build src)
      (let [src-picture (picture @src)]
        (vec (for [sort? [true false]
                   history? [true false]
                   :let [root (fs/temp-dir! "dh-roundtrip-matrix")]
                   cell (try
                          (let [dir (fs/join root "dump")]
                            (m/export-db @src dir {:history? history? :sort? sort?})
                            (vec (for [path [:stream :build]
                                       eids [:allocate :preserve :offset :fn :lookup]
                                       :let [cell {:scenario scenario :sort? sort? :history? history?
                                                   :aref? aref? :path path :eids eids}]]
                                   [cell (run-cell src-picture dir cell)])))
                          (finally (delete-tree (File. ^String root))))]
               cell)))
      (finally (teardown src)))))

(defn- run-matrix
  "{cell -> result} for every scenario and dimension."
  []
  (into (sorted-map-by #(compare (str %1) (str %2)))
        (for [[scenario [build aref-modes]] scenarios
              aref? [false true]
              :when (contains? aref-modes aref?)
              cell (scenario-cells scenario build aref?)]
          cell)))

;; ---------------------------------------------------------------------------
;; What fails today. A rule names the backlog id of the defect (BACKLOG.md of
;; the import round) and matches every cell whose dimensions equal (or, for a
;; set, are in) the ones under `:match`, except those matching `:unless`; the
;; first matching rule wins. It records HOW the cell fails: the parts of the
;; target that differ (`:parts`), or the error and a piece of its message. A fix
;; changes that, even where another defect still fails the cell, and the rule
;; has to change with it. It records which parts differ, not how many rows: a
;; fix of part of what one part gets wrong (one of two wrong refs) goes
;; unnoticed until the part is right. A cell the index build refuses is never
;; a known failure: the refusal comes before anything a rule could describe.

(def ^:private late-schema
  "The scenarios whose schema is not all installed in their first transaction."
  #{:card-narrow :card-widen :index-toggle :no-history :schema-with-data :unique-toggle
    :double-rename})

(defn- d1-rules
  "D1 for one scenario: the parts its history and its current-only cells get
   wrong. Scalar refs are AVET-indexed, tuple refs are not."
  [scenario history-parts current-parts]
  (for [[note match] [["the bulk remapper shifts a ref to a transaction under a mapping"
                       {:aref? false :path :build :eids #{:fn :lookup}}]
                      ["a ref to a transaction that appears later gets an entity id"
                       {:aref? false :path :build :sort? true :eids :allocate}]
                      ["the same on replay; an unsorted current-only dump writes the transactions first"
                       {:aref? false :path :stream :eids #{:allocate :fn :lookup}}]
                      [":offset is not the identity under attribute refs"
                       {:aref? true :path :stream :eids #{:allocate :offset :fn}}]]
        history? [true false]]
    {:id "D1" :outcome :fails :note note
     :parts (if history? history-parts current-parts)
     :match (assoc match :scenario scenario :history? history?)
     :unless (when (= :stream (:path match)) {:sort? false :history? false})}))

(def known-failures
  (concat
   [{:id "D3" :outcome :throws :error ClassCastException :message "clojure.lang.IPersistentCollection"
     :note "a lookup-only ILookup mapping is merged into the system-id map"
     :match {:aref? true :path :stream :eids :lookup}}

   ;; unsorted dumps: ids, transactions included, are handed out in dump order
    {:id "A9" :outcome :fails :parts #{:tx-order}
     :note "the schema pass carries later transactions first, and they get the lower ids"
     :match {:scenario late-schema :path :stream :sort? false :history? false}
    ;; without attribute refs its later schema datom is retracted again (F11 keeps it)
     :unless {:scenario :unique-toggle :aref? false}}
    {:id "A3" :outcome :fails :parts #{:tx-order}
     :match {:scenario (disj late-schema :unique-toggle) :aref? false :path :build
             :sort? false :history? false :eids :allocate}}
    {:id "A3" :outcome :fails :parts #{:tx-order}
     :match {:scenario :card-widen :aref? false :path :build :sort? false :history? true :eids :allocate}}
    {:id "A3+F6" :outcome :fails :parts #{:tx-order :current}
     :match {:scenario :card-narrow :aref? false :path :build :sort? false :history? true :eids :allocate}}
    {:id "A3+A6" :outcome :fails :parts #{:tx-order :schema :current-schema :avet :history-avet}
     :note "a superseded :db/index true is installed as the final schema"
     :match {:scenario :index-toggle :aref? false :path :build :sort? false :history? true :eids :allocate}}
    {:id "A3+A6" :outcome :fails :parts #{:tx-order :history-avet}
     :match {:scenario :unique-toggle :aref? false :path :build :sort? false :history? true :eids :allocate}}
    {:id "A3+A8" :outcome :fails :parts #{:tx-order :schema :current-schema :current}
     :note "a superseded :db/noHistory true is installed as the final schema"
     :match {:scenario :no-history :aref? false :path :build :sort? false :history? true :eids :allocate}}
    {:id "A3" :outcome :throws :error :retract/schema :message "Schema with entity id"
     :match {:scenario :schema-with-data :aref? false :path :build :sort? false :history? true
             :eids :allocate}}

   ;; refs to transactions: `d1-rules`, concatenated below

   ;; history the source's own history view does not hold
    {:id "F6" :outcome :fails :parts #{:current}
     :note "after many->one the source's history omits values its current state holds"
     :match {:scenario :card-narrow :aref? false :path :build :history? true}}
    {:id "F6+A7" :outcome :throws :error :import/verify-failed :message "20 datom(s) were expected and 19"
     :note "the dump lacks b's current value (F6); the replay drops a's orphan retraction (A7)"
     :match {:scenario :card-narrow :path :stream :history? true}}
    {:id "A7" :outcome :fails :parts #{:history}
     :note "the replay drops a retraction with nothing current to remove (source side: A8)"
     :match {:scenario :no-history :path :stream :history? true}}
    {:id "A8" :outcome :fails :parts #{:current}
     :note "the source's history keeps an assertion without its retraction; the build trusts it"
     :match {:scenario :no-history :aref? false :path :build :history? true}}
    {:id "A6" :outcome :fails :parts #{:history-avet}
     :note "the index build writes historical AVET by the final schema only"
     :match {:scenario #{:index-toggle :unique-toggle} :aref? false :path :build :history? true}}

   ;; renames
    {:id "B2" :outcome :fails :parts #{:history :history-avet}
     :note "the source keeps the intermediate ident as a pair in one transaction; the dump nets it away"
     :match {:scenario :double-rename :path :stream :history? true}}
    {:id "B1+A9" :outcome :fails :parts #{:current :data-history :tx-order}
     :note "the value written under the old, re-bound name lands under the new attribute"
     :match {:scenario :rename :path :stream :history? false :sort? false}}
    {:id "B1" :outcome :throws :error :import/corrupt-datom :message "Attribute :p/name is not installed"
     :match {:scenario :rename :path :stream :history? false :sort? true}}
    {:id "B1" :outcome :throws :error :import/corrupt-datom :message "Attribute :pal is not installed"
     :match {:scenario :rename-tuple-component :path :stream :history? false}}

   ;; one transaction
    {:id "A4" :outcome :throws :error :import/verify-failed :message "Post-import verification failed"
     :note "cardinality widened and used in one transaction"
     :match {:scenario :schema-with-data :aref? false :path :stream}
     :unless {:sort? false :history? false}}
    {:id "A4" :outcome :throws :error :import/corrupt-datom :message "Attribute :late is not installed"
     :note "an attribute installed and used in one transaction"
     :match {:scenario :schema-with-data :aref? true :path :stream}
     :unless {:sort? false :history? false}}
    {:id "A5" :outcome :throws :error :import/corrupt-datom :message "because of unique constraint"
     :match {:scenario :unique-handoff :path :stream :history? true}}]
   (d1-rules :tx-refs #{:current :history :avet :history-avet} #{:current :data-history :avet})
   (d1-rules :tx-ref-tuples #{:current :history} #{:current :data-history})))

(defn- matches? [m cell]
  (and m (every? (fn [[k v]] (if (set? v) (contains? v (cell k)) (= v (cell k)))) m)))

(defn- rule-for [cell]
  (when-not (refusal-expected cell)
    (first (filter (fn [{:keys [match unless]}] (and (matches? match cell) (not (matches? unless cell))))
                   known-failures))))

(defn- as-expected?
  "Whether `row` came out as its rule records, or else passed or refused as
   it should."
  [{:keys [rule outcome problems error message] :as row}]
  (if rule
    (and (= (:outcome rule) outcome)
         (case outcome
           :fails (= (:parts rule) (set (keys problems)))
           :throws (and (= (:error rule) error) (str/includes? (str message) (:message rule)))))
    (= outcome (if (refusal-expected row) :refused :pass))))

(defn classify
  "The full matrix as rows, for reading at the REPL:
   `(run! prn (remove #(= :pass (:outcome %)) (classify)))`."
  []
  (for [[cell result] (run-matrix)]
    (merge cell result {:rule (rule-for cell)})))

(deftest round-trip-matrix
  (let [rows (classify)]
    (println "round-trip matrix:" (count rows) "cells" (frequencies (map :outcome rows)))
    (doseq [{:keys [rule] :as row} rows]
      (testing (pr-str (select-keys row [:scenario :sort? :history? :aref? :path :eids]))
        (is (as-expected? row)
            (str (if rule
                   (str "known failure " (:id rule) " no longer fails as recorded (" (pr-str (dissoc rule :match :unless)) "): ")
                   "unexpected outcome: ")
                 (pr-str (dissoc row :rule))))))
    (testing "every known-failure rule matches a cell"
      (doseq [rule known-failures]
        (is (some #(= rule (:rule %)) rows) (pr-str rule))))))
