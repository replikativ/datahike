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
                    and a computed function

   The ORACLE compares target and source by value, never by id: every entity
   is named by a stable key (the unique `:k` every scenario entity carries, an
   attribute's ident, a transaction's instant), refs and ref tuple elements are
   resolved to those keys, attributes to their idents. A cell is supposed to give:

     history export   the source's current state, full history (assertions and
                      retractions by transaction), schema, AVET (current and
                      historical), and `:verified? true`
     current export   the source's current state, schema and current AVET,
                      `:verified? true`, and a history holding nothing but the
                      assertions of that current state

   The index build refuses `:attribute-refs? true` and `:eids :offset`; those
   cells must refuse cleanly, with nothing written to the target.

   Every cell is classified as `:pass`, `:fails` (wrong result), `:throws` or
   `:refused`. Cells that are wrong today are listed in `known-failures` with
   the backlog id of the defect, and the test asserts they STILL fail that way:
   a fix flips the cell and the list has to be updated with it."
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

(defn- tx-refs [conn]
  (d/transact conn [k-attr (attr :at :db.type/ref :one) (attr :note :db.type/string :one)
                    (attr :at-pair :db.type/tuple :one :db/tupleTypes [:db.type/ref :db.type/long])])
  (let [t1 (:max-tx (:db-after (d/transact conn [{:k "a"}])))]
    ;; a ref to the transaction that writes it, and one to an earlier one
    (d/transact conn [{:k "b" :at :db/current-tx}])
    (d/transact conn [{:k "c" :at t1 :at-pair [t1 1]}])
    ;; a ref to a transaction that only appears later
    (let [later (+ 2 (long (:max-tx @conn)))]
      (d/transact conn [{:k "d" :at later :at-pair [later 2]}])
      (d/transact conn [{:k "e"}])
      (is (= later (:max-tx @conn)) "precondition: the referenced transaction exists"))
    ;; transaction metadata pointing at an entity
    (d/transact conn {:tx-data [{:k "f"}] :tx-meta {:note "meta" :at [:k "a"]}})))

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
   `[:ident kw]`, or
   `[:tx instant-ms n]` (the n-th transaction of that millisecond)."
  [db]
  (let [hist (d/datoms (d/history db) :eavt)
        by-attr (fn [ident] (filter #(= ident (attr-ident db (:a %))) hist))
        txs (->> (by-attr :db/txInstant)
                 (filter :added)
                 (map (fn [d] [(:e d) (.getTime ^java.util.Date (:v d))]))
                 (sort-by first)
                 (group-by second))
        tx-keys (into {} (for [[ms es] txs [n [e]] (map-indexed vector es)] [e [:tx ms n]]))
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
     ;; every ident an attribute ever had -> the one it has now
     :aliases (into {} (for [d (by-attr :db/ident) :let [now (idents (:e d))] :when now]
                         [(:v d) (second now)]))}))

(defn- ref-mask
  "Which positions of attribute `a`'s value are entity ids: `:all`, `:each`,
   a vector of booleans for a tuple, or nil. A composite may still name a
   component by an ident it has given up (B3); `aliases` finds it."
  [schema aliases a]
  (let [{:db/keys [valueType tupleType tupleTypes tupleAttrs]} (get schema a)]
    (cond
      (= :db.type/ref valueType) :all
      (= :db.type/ref tupleType) :each
      tupleTypes (mapv #(= :db.type/ref %) tupleTypes)
      tupleAttrs (mapv #(= :db.type/ref (get-in schema [(if (contains? schema %) % (aliases %)) :db/valueType]))
                       tupleAttrs)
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
                      :else (mapv (fn [ref? x] (if (and ref? (some? x)) (ekey x) x)) mask v)))))]
    {:ekey ekey
     :datom (fn [d with-tx?]
              (let [a (attr-ident db (:a d))
                    row [(ekey (:e d)) a (value a (:v d))]]
                (if with-tx? (conj row (ekey (:tx d)) (:added d)) row)))}))

(defn- user-datom? [{:keys [ekey]} db d]
  (let [a (attr-ident db (:a d))
        k (ekey (:e d))]
    (and (not= :db/txInstant a)
         ;; system entities (attribute refs) are not the import's to restore
         (not (and (= :ident (first k)) (system-ident? (second k)))))))

(defn- data-datom?
  "Not a schema datom: those are compared through `d/schema`."
  [db d]
  (not (system-ident? (attr-ident db (:a d)))))

(defn- user-attrs [db]
  (sort (filter #(and (keyword? %) (not (system-ident? %))) (keys (d/schema db)))))

(defn- avet [db r attrs with-tx?]
  (into {} (for [a attrs]
             [a (try (set (map #((:datom r) % with-tx?)
                               (d/datoms db {:index :avet :components [a]})))
                     (catch Exception e [:throws (ex-message e)]))])))

(defn- picture
  "Everything the oracle compares about `db`."
  [db]
  (let [r (resolver db)
        hdb (d/history db)
        attrs (user-attrs db)]
    {:current (set (for [d (d/datoms db :eavt)
                         :when (and (user-datom? r db d) (data-datom? db d))]
                     ((:datom r) d false)))
     :history (set (for [d (d/datoms hdb :eavt) :when (user-datom? r db d)]
                     ((:datom r) d true)))
     :schema (into {} (for [a attrs] [a (dissoc (get (d/schema db) a) :db/id)]))
     :avet (avet db r attrs false)
     :history-avet (avet hdb r attrs true)}))

(defn- only-current-history
  "What the target's history must be after a current-only import: the
   assertions of its current data and nothing else."
  [{:keys [current history]}]
  (= current (set (for [[e a v _ added] history
                        :when (not (system-ident? a))]
                    (if added [e a v] [:retracted e a v])))))

(defn- diff [x y]
  (if (and (set? x) (set? y))
    {:missing (take 4 (set/difference x y)) :extra (take 4 (set/difference y x))}
    {:expected x :actual y}))

(defn- judge
  "The parts of the target that do not match what this cell is supposed to give."
  [src dst history? report]
  (let [parts (if history?
                [:current :history :schema :avet :history-avet]
                [:current :schema :avet])]
    (cond-> (into {} (for [p parts :when (not= (p src) (p dst))] [p (diff (p src) (p dst))]))
      (and (not history?) (not (only-current-history dst)))
      (assoc :history :more-than-current)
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

(defn- refusal-expected? [{:keys [path aref? eids]}]
  (and (= :build path) (or aref? (= :offset eids))))

(defn- target-state [db]
  [(count (d/datoms db :eavt)) (:max-eid db) (:max-tx db)])

(defn- run-cell [src-picture dir {:keys [aref? history? path eids]}]
  (let [dst (fresh aref?)
        before (target-state @dst)]
    (try
      (let [report (m/import-db dst dir (cond-> {:eids (eids-policies eids)}
                                          (= :build path) (assoc :build-indexes? true)))
            problems (judge src-picture (picture @dst) history? report)]
        (if (empty? problems)
          {:outcome :pass}
          {:outcome :fails :problems problems}))
      (catch Exception e
        (let [data (ex-data e)]
          (if (= :import/build-indexes-refused (:error data))
            (if (= before (target-state @dst))
              {:outcome :refused}
              {:outcome :fails :problems {:refusal-wrote (target-state @dst)}})
            {:outcome :throws :error (:error data) :message (ex-message e)})))
      (finally (teardown dst)))))

(defn- run-matrix
  "{cell -> result} for every scenario and dimension."
  []
  (into
   (sorted-map-by #(compare (str %1) (str %2)))
   (for [[scenario [build aref-modes]] scenarios
         aref? [false true]
         :when (contains? aref-modes aref?)
         :let [src (fresh aref?)
               _ (build src)
               src-picture (picture @src)
               results
               (doall
                (for [sort? [true false]
                      history? [true false]
                      :let [root (fs/temp-dir! "dh-roundtrip-matrix")
                            dir (fs/join root "dump")
                            _ (m/export-db @src dir {:history? history? :sort? sort?})]
                      cell (doall
                            (for [path [:stream :build]
                                  eids [:allocate :preserve :offset :fn :lookup]
                                  :let [cell {:scenario scenario :sort? sort? :history? history?
                                              :aref? aref? :path path :eids eids}]]
                              [cell (run-cell src-picture dir cell)]))
                      :let [_ (delete-tree (File. ^String root))]]
                  cell))
               _ (teardown src)]
         cell results]
     cell)))

;; ---------------------------------------------------------------------------
;; What fails today. A rule names the backlog id of the defect (BACKLOG.md of
;; the import round) and matches every cell whose dimensions equal (or, for a
;; set, are in) the ones under `:match`, except those matching `:unless`. The
;; first matching rule wins. A cell the index build refuses is never a known
;; failure: the refusal comes before anything a rule could describe.

(def known-failures
  [{:id "D3" :outcome :throws
    :note "a lookup-only ILookup mapping is merged into the system-id map"
    :match {:aref? true :path :stream :eids :lookup}}
   {:id "A3" :outcome :fails
    :note "unsorted bulk restore with :allocate applies a superseded schema value"
    :match {:scenario #{:index-toggle :no-history} :aref? false :path :build
            :sort? false :history? true :eids :allocate}}
   {:id "A3" :outcome :throws
    :note "the same; here it retracts a schema value it has not installed"
    :match {:scenario :schema-with-data :aref? false :path :build
            :sort? false :history? true :eids :allocate}}
   {:id "D1" :outcome :fails
    :note "the bulk remapper shifts a ref to a transaction under a mapping"
    :match {:scenario :tx-refs :aref? false :path :build :eids #{:fn :lookup}}}
   {:id "D1" :outcome :fails
    :note "a ref to a transaction that appears later gets an entity id"
    :match {:scenario :tx-refs :aref? false :path :build :sort? true :eids :allocate}}
   {:id "D1" :outcome :fails
    :note "the same on replay; an unsorted current-only dump writes transactions first"
    :match {:scenario :tx-refs :aref? false :path :stream :eids #{:allocate :fn :lookup}}
    :unless {:sort? false :history? false}}
   {:id "D1" :outcome :fails
    :note "the same; :offset is not the identity under attribute refs"
    :match {:scenario :tx-refs :aref? true :path :stream :eids #{:allocate :offset :fn}}
    :unless {:sort? false :history? false}}
   {:id "A9" :outcome :fails
    :match {:scenario :card-narrow :aref? false :path :build :history? true}}
   {:id "A9" :outcome :throws
    :match {:scenario :card-narrow :path :stream :history? true}}
   {:id "B2" :outcome :fails
    :note "the source keeps the intermediate ident as a pair in one transaction; the dump nets it away"
    :match {:scenario :double-rename :path :stream :history? true}}
   {:id "A6" :outcome :fails
    :note "bulk import builds historical AVET from the final schema only"
    :match {:scenario #{:index-toggle :unique-toggle} :aref? false :path :build :history? true}}
   {:id "A7" :outcome :fails
    :note "the replay drops a retraction with nothing current to remove (source: A8)"
    :match {:scenario :no-history :path :stream :history? true}}
   {:id "A8" :outcome :fails
    :note "the source's history keeps an assertion without its retraction; the build trusts it"
    :match {:scenario :no-history :aref? false :path :build :history? true}}
   {:id "B1" :outcome :fails
    :note "current-only, renamed then re-bound ident: the value lands under the new attribute"
    :match {:scenario :rename :path :stream :history? false :sort? false}}
   {:id "B1" :outcome :throws
    :match {:scenario :rename :path :stream :history? false :sort? true}}
   {:id "B3" :outcome :throws
    :note "the composite names its renamed component by the old ident"
    :match {:scenario :rename-tuple-component :path :stream :history? false}}
   {:id "A4" :outcome :throws
    :note "cardinality widening (plain) / first use of an attribute (refs) in one transaction"
    :match {:scenario :schema-with-data :path :stream}
    :unless {:sort? false :history? false}}
   {:id "A5" :outcome :throws
    :match {:scenario :unique-handoff :path :stream :history? true}}])

(defn- matches? [m cell]
  (and m (every? (fn [[k v]] (if (set? v) (contains? v (cell k)) (= v (cell k)))) m)))

(defn- rule-for [cell]
  (when-not (refusal-expected? cell)
    (first (filter (fn [{:keys [match unless]}] (and (matches? match cell) (not (matches? unless cell))))
                   known-failures))))

(defn- expected-outcome [cell]
  (if-let [rule (rule-for cell)]
    (:outcome rule)
    (if (refusal-expected? cell) :refused :pass)))

(defn classify
  "The full matrix as rows, for reading at the REPL:
   `(run! prn (classify))`."
  []
  (for [[cell result] (run-matrix)]
    (merge cell result {:expected (expected-outcome cell) :rule (rule-for cell)})))

(deftest round-trip-matrix
  (let [rows (classify)
        counts (frequencies (map :outcome rows))]
    (println "round-trip matrix:" (count rows) "cells" counts)
    (doseq [{:keys [outcome expected rule] :as row} rows]
      (testing (pr-str (select-keys row [:scenario :sort? :history? :aref? :path :eids]))
        (is (= expected outcome)
            (str (when rule (str "known failure " (:id rule) " no longer fails as recorded; "))
                 (pr-str (dissoc row :rule))))))
    (testing "every known-failure rule matches a cell"
      (doseq [rule known-failures]
        (is (some #(= rule (:rule %)) rows) (pr-str rule))))))
