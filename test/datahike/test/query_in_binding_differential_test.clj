(ns datahike.test.query-in-binding-differential-test
  "Differential harness for `:in` bindings.

   Every case is one query with values supplied through `:in`, run through
   several engines and configurations that must agree:

     :ref      the relational engine (`*disable-planner*`), result cache off —
               the reference
     :planner  the planner, result cache off, plan cache warm (cases of one
               shape run back to back with different values, so a plan made for
               one value is reused for the next)
     :fold     the planner with `*fold-scalar-ins*` (values written into the
               clauses, no prepared execution)
     :cached   the planner with the result cache ON, run twice so the second
               call is served from it
     :shuffled the planner with the result cache ON, all cases in a second,
               shuffled order — another value sequence per shape

   The matrix: binding FORM (scalar, tuple, collection, relation, several vars,
   `_`, empty, duplicates, a native entity bitmap) x value KIND (eids, nil,
   idents, plain keywords, lookup refs, every scalar type, symbols, vectors,
   byte arrays, functions, pull patterns) x POSITION of the bound var (pattern
   e/a/v/tx over every value type, predicates, functions, rules, negation and
   disjunction, get-else/missing?/ground, nested q, pull, find specs,
   aggregates, :with, limit/offset/order-by) x DATABASE (keyword attributes,
   :attribute-refs?, no history, history/as-of/since views, two sources).

   Datomic is a second oracle for the shapes it supports: its answers are
   recorded once (see `export-datomic-cases!` and the script in
   test/resources/in-binding-datomic.clj) into an EDN fixture, which this test
   reads; Datomic is never needed at test time.

   CI budget: a fixed seed and a bounded sample (DATAHIKE_IN_DIFF_CASES,
   default 1500). Out of band, `(run-matrix {:n :all})` runs the full
   enumerated matrix."
  (:require
   [clojure.edn :as edn]
   [clojure.java.io :as io]
   [clojure.string :as str]
   [clojure.test :refer [deftest is testing]]
   [clojure.walk :as walk]
   [datahike.api :as d]
   [datahike.index.entity-set :as es]
   [datahike.query :as q]
   [datahike.query.execute :as qe]))

;; ---------------------------------------------------------------------------
;; Data. Written so that Datomic can transact the same transactions: refs go in
;; through lookup refs in a later transaction, never through tempids.
;; Long values stay >= 1000 so that no stored number is also a datahike entity
;; id (results are compared after translating entity ids, see `translate`).

(def schema
  [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :nick :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :uid :db/valueType :db.type/string :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}
   {:db/ident :code :db/valueType :db.type/string :db/cardinality :db.cardinality/one
    :db/unique :db.unique/value}
   {:db/ident :score :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
   {:db/ident :ratio :db/valueType :db.type/double :db/cardinality :db.cardinality/one}
   {:db/ident :price :db/valueType :db.type/bigdec :db/cardinality :db.cardinality/one}
   {:db/ident :big :db/valueType :db.type/bigint :db/cardinality :db.cardinality/one}
   {:db/ident :flag :db/valueType :db.type/boolean :db/cardinality :db.cardinality/one}
   {:db/ident :uuid :db/valueType :db.type/uuid :db/cardinality :db.cardinality/one}
   {:db/ident :at :db/valueType :db.type/instant :db/cardinality :db.cardinality/one}
   {:db/ident :kw :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
   {:db/ident :tag :db/valueType :db.type/keyword :db/cardinality :db.cardinality/many}
   {:db/ident :sym :db/valueType :db.type/symbol :db/cardinality :db.cardinality/one}
   {:db/ident :pair :db/valueType :db.type/tuple :db/tupleType :db.type/long
    :db/cardinality :db.cardinality/one}
   {:db/ident :friend :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
   {:db/ident :likes :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
   {:db/ident :color :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}])

(def blob-schema
  ;; datahike only: Datomic stores bytes but cannot query them by value
  [{:db/ident :blob :db/valueType :db.type/bytes :db/cardinality :db.cardinality/one}])

(def tx-batches
  "Transactions after the schema, in order. `:as-of`/`:since` views cut at the
   end of batch 2 (the refs), before batch 3 (the edits)."
  [;; 0: enum entities
   [{:db/ident :color/red} {:db/ident :color/blue} {:db/ident :color/green}]
   ;; 1: people
   [{:uid "u0" :code "c0" :name "alice" :nick "al" :score 1010 :ratio 0.5 :price 1.50M
     :big 10N :flag true :uuid #uuid "00000000-0000-0000-0000-000000000000"
     :at #inst "2020-01-01T00:00:00.000-00:00" :kw :red :tag [:red :blue] :sym 'alpha
     :pair [1001 2002]}
    {:uid "u1" :code "c1" :name "bob" :score 1020 :ratio 2.0 :price 2.5M :big 1020N
     :flag false :uuid #uuid "00000000-0000-0000-0000-000000000001"
     :at #inst "2021-01-01T00:00:00.000-00:00" :kw :blue :tag [:blue] :sym '?q
     :pair [1001 2003]}
    {:uid "u2" :name "carol" :nick "cc" :score 1030 :ratio -0.0 :tag [:green] :sym '_x}
    {:uid "u3" :name "dave" :score 1020 :ratio 0.0 :kw :red}
    {:uid "u4" :name "alice" :score 1040 :price 1.5M}]
   ;; 2: refs, acyclic on :friend (the reference engine does not terminate
   ;; on some recursive rules over a cycle)
   [{:db/id [:uid "u0"] :friend [:uid "u1"] :likes [[:uid "u1"] [:uid "u2"]] :color :color/red}
    {:db/id [:uid "u1"] :friend [:uid "u2"] :likes [[:uid "u3"]] :color :color/blue}
    {:db/id [:uid "u2"] :friend [:uid "u3"] :color :color/red}
    {:db/id [:uid "u4"] :friend [:uid "u3"]}]
   ;; 3: edits — history exists, and as-of/since views differ from now
   [[:db/retract [:uid "u1"] :score 1020]
    [:db/add [:uid "u1"] :score 1025]
    [:db/retract [:uid "u2"] :nick "cc"]
    {:uid "u5" :name "frank" :score 1050 :color :color/green :friend [:uid "u0"]}]])

(def blob-tx
  [{:db/id [:uid "u0"] :blob (byte-array [1 2 3])}
   {:db/id [:uid "u1"] :blob (byte-array [4 5])}])

(def db2-batches
  ;; the second source: same attribute names, overlapping uids, other values
  [[{:uid "u0" :name "alice-2" :score 1011}
    {:uid "u1" :name "bob"}
    {:uid "u7" :name "zed" :score 1077}]])

(defn- new-conn [cfg]
  (let [cfg (merge {:store {:backend :memory :id (random-uuid)}
                    :schema-flexibility :write
                    :keep-history? true}
                   cfg)]
    (d/create-database cfg)
    (d/connect cfg)))

(defn- tx-id [report] (get-in report [:tempids :db/current-tx]))

(defn- build-env* [cfg]
  (let [conn (new-conn cfg)
        ;; :db.type/bytes has no ident entity under :attribute-refs? (a
        ;; schema transaction naming it stores nil), so that mode has no :blob
        blob? (not (:attribute-refs? cfg))
        _ (d/transact conn (cond-> schema blob? (into blob-schema)))
        txs (mapv (fn [b] (tx-id (d/transact conn b))) tx-batches)
        _ (when blob? (d/transact conn blob-tx))
        db (d/db conn)
        conn2 (new-conn {})
        _ (d/transact conn2 schema)
        _ (doseq [b db2-batches] (d/transact conn2 b))
        db2 (d/db conn2)
        uids ["u0" "u1" "u2" "u3" "u4" "u5"]
        eid-of (into {} (map (fn [u] [u (d/q '[:find ?e . :in $ ?u :where [?e :uid ?u]] db u)])) uids)
        idents (d/q '[:find ?e ?i :where [?e :db/ident ?i]] db)]
    {:db db :db2 db2 :txs txs
     :cut (nth txs 2)
     :eid-of eid-of
     :eid->uid (into {} (map (fn [[u e]] [e u])) eid-of)
     :eid->ident (into {} idents)
     :ident->eid (into {} (map (fn [[e i]] [i e])) idents)}))

(defonce ^:private envs (atom {}))

(defn env [mode]
  (let [k (case mode :attr-refs :attr-refs :no-history :no-history :plain)]
    (or (get @envs k)
        (get (swap! envs assoc k (build-env* (case k
                                                 :attr-refs {:attribute-refs? true}
                                                 :no-history {:keep-history? false}
                                                 {})))
             k))))

(defn db-for [mode]
  (let [{:keys [db cut]} (env mode)]
    (case mode
      :history (d/history db)
      :as-of (d/as-of db cut)
      :since (d/since db cut)
      db)))

;; ---------------------------------------------------------------------------
;; Values. A case is EDN: values that cannot be written as data (an entity id,
;; which differs between databases, a byte array, a function) are placeholder
;; maps resolved per database by `materialize`.

(defn- ph [kind & kvs] (apply hash-map :%ph kind kvs))

(def value-pool
  "kind → value. `:datomic? false` marks values Datomic cannot take."
  [[:eid0 (ph :eid :uid "u0")]
   [:eid1 (ph :eid :uid "u1")]
   [:eid3 (ph :eid :uid "u3")]
   [:eid-none 99999]
   [:enum-eid (ph :ident-eid :ident :color/red)]
   [:attr-eid (ph :ident-eid :ident :name)]
   [:nil nil]
   [:ident :color/red]
   [:ident2 :color/blue]
   [:attr-kw :name]
   [:attr-kw-ref :friend]
   [:plain-kw :red]
   [:kw-none :nope/none]
   [:lookup [:uid "u1"]]
   [:lookup0 [:uid "u0"]]
   [:lookup-list (list :uid "u1")]
   [:lookup-none [:uid "zz"]]
   [:lookup-nonunique [:name "alice"]]
   [:lookup-unique-value [:code "c0"]]
   [:string "alice"]
   [:string2 "bob"]
   [:string-none "zz"]
   [:long 1020]
   [:long2 1010]
   [:int (ph :int :v 1020)]
   [:bigint 1020N]
   [:double-long 1020.0]
   [:double 0.5]
   [:double-zero 0.0]
   [:double-negzero -0.0]
   [:bigdec 1.50M]
   [:bigdec-scale 1.5M]
   [:ratio 1/2]
   [:true true]
   [:false false]
   [:uuid #uuid "00000000-0000-0000-0000-000000000001"]
   [:inst #inst "2020-01-01T00:00:00.000-00:00"]
   [:sym 'alpha]
   [:sym-var '?q]
   [:sym-blank '_x]
   [:tuple [1001 2002]]
   [:tuple-list (list 1001 2002)]
   [:bytes (ph :bytes :v [1 2 3])]
   [:fn-pos (ph :fn :name "pos?")]
   [:pull-name [:name]]
   [:pull-star '[*]]
   [:pull-nested [:name {:friend [:name]}]]
   [:tx2 (ph :tx :n 2)]])

(def value-of (into {} value-pool))
(def kinds (mapv first value-pool))

(def non-datomic-kinds #{:bytes :int})

(defn- placeholder? [x] (and (map? x) (contains? x :%ph)))

(defn materialize
  "Resolve placeholders against a datahike env."
  [e x]
  (walk/prewalk
   (fn [v]
     (if (placeholder? v)
       (case (:%ph v)
         :eid (get-in e [:eid-of (:uid v)])
         :ident-eid (get-in e [:ident->eid (:ident v)])
         :tx (nth (:txs e) (:n v))
         :int (int (:v v))
         :bytes (byte-array (:v v))
         :fn @(resolve (symbol "clojure.core" (:name v)))
         :bitset (let [bs (es/entity-bitset)]
                   (doseq [u (:uids v)] (es/entity-bitset-add! bs (get-in e [:eid-of u])))
                   bs))
       v))
   x))

;; ---------------------------------------------------------------------------
;; Positions: where the bound var `?x` is used. Each returns {:find :where
;; (:rules) (:with) (:src2?) (:datomic? false)}; `?y`/`?z` are the second and
;; third input vars where a template uses them.

(def rules-plain '[[(r ?a ?b) [?a :name ?b]]])
(def rules-rec '[[(reach ?a ?b) [?a :friend ?b]]
                 [(reach ?a ?b) [?a :friend ?m] (reach ?m ?b)]])

(def templates
  {;; entity position
   :e-name      {:find '[?n] :where '[[?x :name ?n]]}
   :e-proj      {:find '[?x ?n] :where '[[?x :name ?n]]}
   :e-attr-var  {:find '[?a] :where '[[?x ?a "alice"]]}
   :e-ref       {:find '[?f] :where '[[?x :friend ?f]]}
   :e-enum      {:find '[?e] :where '[[?e :color ?c] [?x :db/ident ?i] [(= ?c ?x)]]}
   :e-ident     {:find '[?i] :where '[[?x :db/ident ?i]]}
   ;; attribute position
   :a           {:find '[?v] :where '[[?e ?x ?v] [?e :uid "u0"]]}
   :a-alone     {:find '[?e] :where '[[?e ?x "alice"]]}
   ;; value position, per value type
   :v-string    {:find '[?e] :where '[[?e :name ?x]]}
   :v-unique    {:find '[?e] :where '[[?e :uid ?x]]}
   :v-long      {:find '[?e] :where '[[?e :score ?x]]}
   :v-double    {:find '[?e] :where '[[?e :ratio ?x]]}
   :v-bigdec    {:find '[?e] :where '[[?e :price ?x]]}
   :v-bigint    {:find '[?e] :where '[[?e :big ?x]]}
   :v-bool      {:find '[?e] :where '[[?e :flag ?x]]}
   :v-uuid      {:find '[?e] :where '[[?e :uuid ?x]]}
   :v-inst      {:find '[?e] :where '[[?e :at ?x]]}
   :v-kw        {:find '[?e] :where '[[?e :kw ?x]]}
   :v-kw-many   {:find '[?e] :where '[[?e :tag ?x]]}
   :v-sym       {:find '[?e] :where '[[?e :sym ?x]]}
   :v-tuple     {:find '[?e] :where '[[?e :pair ?x]]}
   :v-bytes     {:find '[?e] :where '[[?e :blob ?x]] :datomic? false}
   :v-ref       {:find '[?e] :where '[[?e :friend ?x]]}
   :v-ref-many  {:find '[?e] :where '[[?e :likes ?x]]}
   :v-enum      {:find '[?e] :where '[[?e :color ?x]]}
   :v-ref-proj  {:find '[?e ?x] :where '[[?e :friend ?x]]}
   :v-any-attr  {:find '[?e ?a] :where '[[?e ?a ?x]]}
   :v-join      {:find '[?n] :where '[[?e :friend ?x] [?x :name ?n]]}
   :v-ref-pre   {:find '[?e] :where '[[?x :name _] [?e :friend ?x]]}
   ;; transaction position
   :tx          {:find '[?n] :where '[[?e :name ?n ?x]]}
   ;; predicates and functions
   :pred-lt     {:find '[?e] :where '[[?e :score ?s] [(< ?s ?x)]]}
   :pred-eq     {:find '[?e] :where '[[?e :name ?n] [(= ?n ?x)]]}
   :pred-eq-ref {:find '[?e] :where '[[?e :friend ?f] [(= ?f ?x)]]}
   :pred-ne     {:find '[?e] :where '[[?e :kw ?k] [(not= ?k ?x)]]}
   :fn-id       {:find '[?y] :where '[[(identity ?x) ?y]]}
   :fn-join     {:find '[?e] :where '[[(identity ?x) ?y] [?e :name ?y]]}
   :fn-arg      {:find '[?e ?r] :where '[[?e :score ?s] [(+ ?s ?x) ?r]]}
   :fn-input    {:find '[?e] :where '[[?e :score ?s] [(?x ?s)]]}
   ;; rules
   :rule-v      {:find '[?e] :where '[(r ?e ?x)] :rules rules-plain}
   :rule-e      {:find '[?n] :where '[(r ?x ?n)] :rules rules-plain}
   :rule-rec-e  {:find '[?t] :where '[(reach ?x ?t)] :rules rules-rec}
   :rule-rec-v  {:find '[?s] :where '[(reach ?s ?x)] :rules rules-rec}
   ;; negation, disjunction
   :not-v       {:find '[?e] :where '[[?e :uid _] (not [?e :friend ?x])]}
   :not-e       {:find '[?n] :where '[[?e :name ?n] (not [?e :friend ?x])]}
   :not-str     {:find '[?e] :where '[[?e :uid _] (not [?e :name ?x])]}
   :not-join    {:find '[?e] :where '[[?e :uid _] (not-join [?e ?x] [?e :friend ?x])]}
   :or          {:find '[?e] :where '[(or [?e :name ?x] [?e :nick ?x])]}
   :or-ref      {:find '[?e] :where '[[?e :uid _] (or [?e :friend ?x] [?e :likes ?x])]}
   :or-join     {:find '[?e] :where '[[?e :uid _] (or-join [?e ?x] [?e :friend ?x] [?e :likes ?x])]}
   :or-and      {:find '[?e] :where '[[?e :uid _] (or (and [?e :friend ?x] [?e :score _]) [?e :likes ?x])]}
   ;; get-else / missing? / ground
   :get-else-out {:find '[?e] :where '[[?e :uid _] [(get-else $ ?e :nick "none") ?x]]}
   :get-else-e  {:find '[?v] :where '[[(get-else $ ?x :nick "none") ?v]]}
   :get-else-e2 {:find '[?v] :where '[[?x :uid _] [(get-else $ ?x :nick "none") ?v]]}
   :missing     {:find '[?n] :where '[[?x :name ?n] [(missing? $ ?x :nick)]]}
   :ground      {:find '[?e] :where '[[(ground ?x) ?y] [?e :name ?y]]}
   ;; nested q
   :nested-q    {:find '[?e] :where '[[(q [:find ?e2 :in $ ?v :where [?e2 :name ?v]] $ ?x) [[?e]]]]}
   ;; pull pattern as input
   :pull-in     {:find '[(pull ?e ?x)] :where '[[?e :uid "u0"]]}
   :pull-e      {:find '[(pull ?x [:name])] :where '[[?x :uid _]]}
   ;; find specs
   :find-coll   {:find '[[?e ...]] :where '[[?e :name ?x]]}
   :find-scalar {:find '[?e .] :where '[[?e :uid ?x]]}
   :find-tuple  {:find '[[?e ?n]] :where '[[?e :name ?n] [?e :uid ?x]]}
   :find-x-coll {:find '[[?x ...]] :where '[[?e :friend ?x]]}
   ;; aggregates
   :agg-count   {:find '[(count ?e)] :where '[[?e :tag ?x]]}
   :agg-min     {:find '[(min ?s)] :where '[[?e :tag ?x] [?e :score ?s]]}
   :agg-grouped {:find '[?x (count ?e)] :where '[[?e :tag ?x]]}
   :agg-sum-ref {:find '[(sum ?s)] :where '[[?e :friend ?x] [?e :score ?s]]}
   ;; :with
   :with        {:find '[?s] :with '[?e] :where '[[?e :color ?x] [?e :score ?s]]}
   ;; multi-var (?y ?z bound too)
   :multi-ev    {:find '[?n] :where '[[?x :name ?n] [?x :score ?y]] :vars 2}
   :multi-av    {:find '[?e] :where '[[?e ?x ?y]] :vars 2}
   :multi-ea    {:find '[?v] :where '[[?x ?y ?v]] :vars 2}
   :multi-eav   {:find '[?n] :where '[[?x ?y ?z] [?x :name ?n]] :vars 3}
   ;; two sources
   :src2-v      {:find '[?e] :where '[[$2 ?e :name ?x]] :src2? true}
   :src2-e      {:find '[?n] :where '[[$2 ?x :name ?n]] :src2? true}
   :src2-both   {:find '[?n ?n2] :where '[[?x :name ?n] [$2 ?x :name ?n2]] :src2? true}
   :src2-join   {:find '[?e] :where '[[?e :uid ?u] [$2 ?e2 :uid ?u] [$2 ?e2 :name ?x]] :src2? true}})

(def template-ids (vec (sort (keys templates))))

;; ---------------------------------------------------------------------------
;; Binding forms. A case binds ?x (and ?y/?z for :vars > 1) through one form.

(defn- in-vector [{:keys [src2? rules]} form nvars]
  (let [xs (take nvars '[?x ?y ?z])]
    (vec (concat '[$] (when src2? '[$2]) (when rules '[%])
                 (case form
                   :scalar xs
                   :tuple [(vec (concat xs '[?w]))]
                   :tuple-blank [(vec (concat xs '[_]))]
                   :coll (if (= 1 nvars) ['[?x ...]] xs)
                   :rel [[(vec (concat xs '[?w]))]]
                   :rel-blank [[(vec (concat xs '[_]))]])))))

(defn build-case
  "A case map from template id, binding form and values. `vals` is a vector
   of per-var values (scalar/tuple) or of rows (coll/rel)."
  [tid form vals & {:keys [db opts]}]
  (let [t (get templates tid)
        nvars (or (:vars t) 1)
        ;; the extra tuple/relation column ?w is projected so a relation
        ;; carries it through
        find (if (#{:tuple :rel} form)
               (cond-> (:find t)
                 (and (not (some seq? (:find t))) (every? symbol? (:find t))) (conj '?w))
               (:find t))
        query (vec (concat [:find] find
                           (when (:with t) (cons :with (:with t)))
                           [:in] (in-vector t form nvars)
                           [:where] (:where t)))
        args (vec (concat (when (:rules t) [(:rules t)])
                          (case form
                            :scalar vals
                            (:tuple :tuple-blank) [(conj (vec vals) "w")]
                            :coll (if (= 1 nvars) [vals] vals)
                            (:rel :rel-blank) [(mapv #(conj (vec %) "w") vals)])))]
    {:tid tid :form form :vals vals
     :db (or db (if (:src2? t) :plain :plain))
     :src2? (boolean (:src2? t))
     :query query :args args :opts opts}))

(defn- datomic-able? [{:keys [tid vals db opts form]}]
  (and (not= false (:datomic? (get templates tid)))
       (not (#{:attr-refs :no-history} db))
       (empty? opts)
       (not= :bitset form)
       (not (some (fn [v] (some #(and (placeholder? %) (#{:bytes :int :bitset} (:%ph %)))
                                (tree-seq coll? seq v)))
                  [vals]))))

;; ---------------------------------------------------------------------------
;; Running.

(def ^:private case-timeout-ms 8000)

(defn- canon
  "Comparable, type- and scale-sensitive form of a result: printed values,
   sets and collections as sorted vectors (multisets), arrays as vectors."
  [r]
  (let [c (fn c [x]
            (cond
              (bytes? x) [:bytes (vec x)]
              (map? x) (into (sorted-map-by #(compare (pr-str %1) (pr-str %2)))
                             (map (fn [[k v]] [(c k) (c v)])) x)
              (set? x) (vec (sort-by pr-str (map c x)))
              (vector? x) (mapv c x)
              (seq? x) (map c x)
              :else x))]
    (binding [*print-namespace-maps* false]
      (cond
        (and (vector? r) (= :raised (first r))) r
        (or (set? r) (sequential? r)) [:rows (vec (sort (map (comp pr-str c) r)))]
        :else [:value (pr-str (c r))]))))

(defn- error-tag [^Throwable e]
  (let [d (ex-data e)]
    [:raised (or (:error d) (symbol (.getName (class e))))]))

(defn run-case
  "Run one case on one configuration. Returns the canonical result."
  [{:keys [query args opts db src2?]} config]
  (let [e (env db)
        dbv (db-for db)
        args' (vec (concat [dbv] (when src2? [(:db2 e)]) (materialize e args)))
        {:keys [planner? fold? cache? twice?]} config
        thunk (fn []
                (binding [q/*disable-planner* (not planner?)
                          q/*query-result-cache?* (boolean cache?)
                          q/*fold-scalar-ins* (boolean fold?)
                          qe/*prepared-execution* (if fold? false qe/*prepared-execution*)]
                  (try
                    (let [run #(if (seq opts)
                                 (d/q (assoc opts :query query :args args'))
                                 (apply d/q query args'))]
                      (when twice? (run))
                      (canon (run)))
                    (catch Throwable t (error-tag t)))))
        fut (future (thunk))
        r (deref fut case-timeout-ms ::timeout)]
    (when (= r ::timeout) (future-cancel fut))
    (if (= r ::timeout) [:timeout] r)))

(def configs
  {:ref     {:planner? false}
   :planner {:planner? true}
   :fold    {:planner? true :fold? true}
   :cached  {:planner? true :cache? true :twice? true}})

(defn run-one
  "All configurations on one case; returns the case with :results and
   :diverged (the configs whose answer differs from :ref)."
  [c]
  (let [results (into {} (map (fn [[k cfg]] [k (run-case c cfg)])) configs)
        ref (:ref results)
        diverged (vec (for [[k r] results :when (and (not= :ref k) (not= r ref))] k))]
    (assoc c :results results :diverged diverged)))

;; ---------------------------------------------------------------------------
;; Case generation.

(def db-modes [:plain :attr-refs :no-history :history :as-of :since])

(defn- pick [^java.util.Random rng xs] (nth xs (.nextInt rng (count xs))))

(def ^:dynamic ^:private *drawn-kinds* nil)

(defn- rand-row [rng nvars]
  (vec (repeatedly nvars #(let [k (pick rng kinds)]
                            (some-> *drawn-kinds* (vswap! conj k))
                            (value-of k)))))

(declare gen-case*)

(defn gen-case
  "One generated case; `:kinds` records every value kind drawn into it."
  [rng]
  (binding [*drawn-kinds* (volatile! #{})]
    (let [c (gen-case* rng)]
      (assoc c :kinds @*drawn-kinds*))))

(defn- gen-case* [^java.util.Random rng]
  (let [tid (pick rng template-ids)
        t (get templates tid)
        nvars (or (:vars t) 1)
        form (pick rng [:scalar :scalar :scalar :tuple :tuple-blank :coll :coll :rel :rel-blank :bitset])
        db (if (:src2? t) :plain (pick rng [:plain :plain :plain :attr-refs :no-history :history :as-of :since]))
        opts (when (and (= 0 (.nextInt rng 8)) (every? symbol? (:find t)) (not (:with t)))
               ;; :limit/:offset only under a TOTAL order: without one the row
               ;; set at a cut-off is ambiguous and a difference is no bug
               (let [o (vec (mapcat (fn [v] [v :asc]) (:find t)))]
                 (pick rng [{:order-by o} {:order-by o :limit 2} {:order-by o :offset 1}
                            {:order-by o :offset 1 :limit 1}])))
        rows (fn [] (let [n (pick rng [0 1 2 3 3 4])
                          base (vec (repeatedly n #(rand-row rng nvars)))]
                      ;; duplicates within a collection
                      (if (and (seq base) (= 0 (.nextInt rng 4))) (conj base (first base)) base)))]
    (case form
      :scalar (build-case tid :scalar (rand-row rng nvars) :db db :opts opts)
      (:tuple :tuple-blank) (build-case tid form (rand-row rng nvars) :db db :opts opts)
      :coll (build-case tid :coll (if (= 1 nvars) (mapv first (rows)) (rand-row rng nvars))
                        :db db :opts opts)
      (:rel :rel-blank) (build-case tid form (rows) :db db :opts opts)
      :bitset (if (= 1 nvars)
                (assoc (build-case tid :coll [] :db db :opts opts)
                       :form :bitset
                       :args (let [a (:args (build-case tid :coll [] :db db))]
                               (conj (pop a) (ph :bitset :uids (vec (take (inc (.nextInt rng 4))
                                                                           (shuffle ["u0" "u1" "u2" "u3" "u5"])))))))
                (build-case tid :scalar (rand-row rng nvars) :db db :opts opts)))))

(defn enumerate-scalar
  "The full scalar matrix: every 1-var template x every value kind on `db`."
  [db]
  (for [tid template-ids
        :let [t (get templates tid)]
        :when (= 1 (or (:vars t) 1))
        k kinds]
    (assoc (build-case tid :scalar [(value-of k)] :db (if (:src2? t) :plain db)) :kind k)))

(defn enumerate-forms
  "Each 1-var template x each value kind through the collection/tuple/relation
   forms, plus the empty and duplicate collections and a large collection."
  []
  (concat
   (for [tid template-ids
         :let [t (get templates tid)]
         :when (= 1 (or (:vars t) 1))
         k kinds
         form [:coll :tuple :rel]]
     (assoc (case form
              :coll (build-case tid :coll [(value-of k) (value-of k)])
              :tuple (build-case tid :tuple [(value-of k)])
              :rel (build-case tid :rel [[(value-of k)]]))
            :kind k))
   (for [tid template-ids
         :let [t (get templates tid)]
         :when (= 1 (or (:vars t) 1))
         [label vs] {:empty-coll []
                     :mixed [(ph :eid :uid "u1") :color/red [:uid "u2"] "alice" nil 1020]
                     :large (vec (concat (map #(ph :eid :uid %) ["u0" "u1" "u2" "u3"])
                                         (range 5000 5400)))}]
     (assoc (build-case tid :coll vs) :kind label))
   (for [tid template-ids
         :let [t (get templates tid)]
         :when (= 1 (or (:vars t) 1))]
     (assoc (build-case tid :rel []) :kind :empty-rel))))

;; ---------------------------------------------------------------------------
;; Driver.

(defn- clear-plan-cache! []
  (vreset! @#'q/plan-cache (datahike.lru/lru 1000)))

(defn run-cases
  "Run cases; returns the divergent ones. Also re-runs every case in a
   shuffled order with the result cache on (`:shuffled`)."
  [cases seed]
  (q/clear-query-cache!)
  (let [ran (mapv run-one cases)
        rng (java.util.Random. (long seed))
        order (let [l (java.util.ArrayList. ^java.util.Collection (range (count ran)))]
                (java.util.Collections/shuffle l rng) (vec l))
        shuffled (into {} (for [i order]
                            [i (run-case (nth ran i) {:planner? true :cache? true})]))]
    (vec (keep-indexed
          (fn [i c]
            (let [s (get shuffled i)
                  c (cond-> c
                      (not= s (get-in c [:results :ref]))
                      (-> (assoc-in [:results :shuffled] s)
                          (update :diverged conj :shuffled)))]
              (when (seq (:diverged c)) c)))
          ran))))

(defn summarize [divs]
  (frequencies (map (fn [c] [(:tid c) (:form c) (:db c) (:diverged c)]) divs)))

;; ---------------------------------------------------------------------------
;; Datomic oracle (recorded).

(def ^:private fixture-path "test/resources/in-binding-datomic-fixture.edn")

(defn export-datomic-cases!
  "Write the Datomic-able cases to `path` for the recording script."
  [cases path]
  (spit path (binding [*print-namespace-maps* false *print-length* nil *print-level* nil]
               (pr-str (vec (for [c cases :when (datomic-able? c)]
                              (select-keys c [:id :tid :form :db :kind :query :args :src2?])))))))

(defn translate
  "Entity ids → stable names, so datahike and Datomic answers compare:
   a person → [:E uid], an ident entity (enum or attribute) → its keyword."
  [e x]
  (walk/postwalk
   (fn [v]
     (if (instance? Long v)
       (if-let [u (get-in e [:eid->uid v])]
         [:E u]
         (if-let [i (get-in e [:eid->ident v])] i v))
       v))
   x))

(defn run-for-datomic-compare
  "The datahike answer to compare with Datomic: entity ids translated, then
   canonicalized. `planner?` picks the engine."
  [{:keys [query args db src2?]} planner?]
  (let [e (env db)
        dbv (db-for db)
        args' (vec (concat [dbv] (when src2? [(:db2 e)]) (materialize e args)))]
    (binding [q/*disable-planner* (not planner?) q/*query-result-cache?* false]
      (try (canon (translate e (apply d/q query args')))
           (catch Throwable t (error-tag t))))))

;; ---------------------------------------------------------------------------
;; Known divergence classes. Each found by this harness, each with a pinned
;; minimal repro in `pinned-repros`. A divergence is excused only when a class
;; matches the (case, config) pair — so a class excuses only its own failure
;; KIND: the error-parity classes cannot hide a silently wrong answer, and the
;; answer classes match only their own templates and value kinds.

(def ^:private raised? (fn [r] (= :raised (first r))))

(def ^:private crash-tags
  '#{java.lang.ClassCastException java.lang.NullPointerException
     java.lang.StackOverflowError java.lang.IndexOutOfBoundsException})

(def ^:private lookup-kinds
  #{:lookup :lookup0 :lookup-list :lookup-none :lookup-nonunique :lookup-unique-value :mixed})

(def ^:private non-long-number-kinds
  #{:bigdec :bigdec-scale :double :double-long :double-zero :double-negzero :ratio :bigint})

(def ^:private attr-templates #{:a :a-alone :multi-av :multi-ea :multi-eav})

(defn- case-kinds [c] (set (or (:kinds c) (some-> (:kind c) vector))))

(defn- loose-rows
  "A result read back with Clojure `=` semantics: 1 = 1N, 0.0 = -0.0, a list =
   a vector — exactly the equalities the result-cache key inherits."
  [r]
  (if (= :rows (first r))
    (frequencies (map #(edn/read-string {:readers *data-readers* :default tagged-literal} %) (second r)))
    r))

(def known-divergences
  [{:id :error-parity
    :why "The planner raises where the reference answers, or answers where it
          raises: a crash (ClassCastException/NPE in estimate, magic-set seed,
          temporal scan) on a value of the wrong type, or a stricter/laxer
          entity check (missing?, not-join, ref values). Repros R2 R8 R9 R10
          R11 R12 R13 R18 R19 R20."
    :match? (fn [c k] (let [r (get-in c [:results :ref]) x (get-in c [:results k])]
                        (not= (raised? r) (raised? x))))}
   {:id :both-raise-differently
    :why "Both raise, with a different error."
    :match? (fn [c k] (and (raised? (get-in c [:results :ref])) (raised? (get-in c [:results k]))))}
   {:id :fold-escape-hatch
    :why "*fold-scalar-ins* (opt-in): a folded value that is not an entity
          becomes a WILDCARD in e/tx position (all datoms), nil likewise, and the
          plan cache conflates `=` values (1020 / 1020N). F1-F4."
    :match? (fn [_ k] (= :fold k))}
   {:id :result-cache-key-equality
    :why "The result-cache key uses Clojure `=`: 1020/1020N, 0.0/-0.0 and a
          list/vector lookup ref share an entry, so the first-cached
          representation is returned for the other. R17."
    :match? (fn [c k] (and (#{:cached :shuffled} k)
                           (= (loose-rows (get-in c [:results :ref]))
                              (loose-rows (get-in c [:results k])))))}
   {:id :attr-var-one-row
    :why "An attribute-position var bound by a ONE-ROW tuple/collection/relation
          is absorbed as a per-call constant, but the scan ignores it: every
          attribute of the entity is returned. R1."
    :match? (fn [c _] (and (attr-templates (:tid c)) (not= :scalar (:form c))))}
   {:id :attr-var-scalar-non-keyword
    :why "A scalar attribute var is folded into the clause; a non-keyword value
          crashes the estimator, a resolvable one answers wrongly. R2."
    :match? (fn [c _] (attr-templates (:tid c)))}
   {:id :non-integral-number-as-entity
    :why "A BigDecimal/double in entity position is coerced to a long entity id:
          1.50M names entity 1. R3."
    :match? (fn [c _] (and (some non-long-number-kinds (case-kinds c))
                           (#{:e-ident :e-name :e-proj :e-ref :pull-e :missing :get-else-e
                              :get-else-e2 :rule-e :rule-rec-e :e-attr-var :e-enum} (:tid c))))}
   {:id :lookup-ref-resolved-off-pattern
    :why "A lookup-ref-shaped :in value is resolved to an entity id up front for
          the whole variable, so a function or predicate argument, an unbound-
          attribute value and a pull pattern see the eid instead of the vector
          (Datomic and the reference keep it). R5 R6."
    :match? (fn [c _] (and (some lookup-kinds (case-kinds c))
                           (#{:fn-id :fn-arg :fn-input :fn-join :ground :nested-q :pred-eq-ref
                              :pred-eq :pred-ne :pred-lt :v-any-attr :pull-in} (:tid c))))}
   {:id :src2-lookup-ref
    :why "A lookup ref for a var read only from $2 is skipped by up-front
          resolution and never resolved per source: matches nothing. R7."
    :match? (fn [c _] (and (:src2? c) (some lookup-kinds (case-kinds c))))}
   {:id :coll-value-equality
    :why "A multi-row collection joins by hash/equals (1.50M != 1.5M, 0.0 !=
          -0.0, as Datomic), a scalar or one-row input seeks by comparator
          (equal) — the same value matches differently by binding shape. R15 R16."
    :match? (fn [c _] (and (#{:v-bigdec :v-double :v-long :v-bigint} (:tid c))
                           (not= :scalar (:form c))))}
   {:id :fn-input-into-rule
    :why "A function-valued input is always folded; folded into a rule call's
          argument it stops constraining the rule body, so `(r ?e ?x)` with a fn
          for ?x matches every entity the rule reaches. R25."
    :match? (fn [c _] (and (some #{:fn-pos} (case-kinds c))
                           (#{:rule-v :rule-e :rule-rec-v :rule-rec-e} (:tid c))))}
   {:id :list-valued-input-in-call
    :why "A list-valued input substituted into a function call reads as a
          nested call form and is refused. R9."
    :match? (fn [c _] (and (some #{:tuple-list :lookup-list :mixed} (case-kinds c))
                           (#{:fn-join :ground :nested-q :fn-id :fn-arg :pred-eq :pred-ne :pred-lt} (:tid c))))}])

(defn classify
  "The known class excusing config `k` of case `c`, or nil."
  [c k]
  (some (fn [{:keys [id match?]}] (when (match? c k) id)) known-divergences))

(defn unexplained
  "The divergent configs of `c` that no known class explains."
  [c]
  (vec (remove #(classify c %) (:diverged c))))

;; ---------------------------------------------------------------------------
;; The CI test.

(def ^:private num-cases
  (or (some-> (System/getenv "DATAHIKE_IN_DIFF_CASES") parse-long) 1500))

(def ^:private seed 20261202)

(defn- describe [c]
  (binding [*print-namespace-maps* false]
    (str "configs " (unexplained c) " diverge from the reference engine\n"
         "  db:    " (:db c) "  form: " (:form c) "\n"
         "  query: " (pr-str (:query c)) "\n"
         "  args:  " (pr-str (:args c)) "\n"
         "  opts:  " (pr-str (:opts c)) "\n"
         (str/join "" (for [[k r] (:results c)] (str "  " k ": " (pr-str r) "\n"))))))

(deftest in-bindings-agree-across-engines-and-caches
  (let [rng (java.util.Random. (long seed))
        cases (vec (repeatedly num-cases #(gen-case rng)))
        divs (run-cases cases seed)]
    (doseq [c divs]
      (is (empty? (unexplained c)) (describe c)))))

;; ---------------------------------------------------------------------------
;; Pinned minimal repros, one or more per known class. Each must still
;; DIVERGE: a class whose repro starts to agree has been fixed, and its entry
;; must go, so the class is enforced again.

(def pinned-repros
  ;; [id class db query args & {:keys [seq fold]}]; `:seq` args run first with
  ;; the result cache on
  [[:R1-attr-var-coll :attr-var-one-row :plain
    '[:find ?v :in $ [?a ...] :where [?e ?a ?v] [?e :uid "u0"]] [[:name]]]
   [:R1b-attr-var-tuple :attr-var-one-row :plain
    '[:find ?v :in $ [?a ?w] :where [?e ?a ?v] [?e :uid "u0"]] [[:name "w"]]]
   [:R2-attr-var-long :attr-var-scalar-non-keyword :plain
    '[:find ?v :in $ ?a :where [?e ?a ?v] [?e :uid "u0"]] [1020]]
   [:R3-bigdec-as-eid :non-integral-number-as-entity :plain
    '[:find ?i :in $ ?x :where [?x :db/ident ?i]] [1.50M]]
   [:R5-lookup-in-fn-arg :lookup-ref-resolved-off-pattern :plain
    '[:find ?y :in $ ?x :where [(identity ?x) ?y]] [[:uid "u1"]]]
   [:R5b-lookup-in-pred :lookup-ref-resolved-off-pattern :plain
    '[:find ?e :in $ ?x :where [?e :friend ?f] [(= ?f ?x)]] [[:uid "u1"]]]
   [:R6-lookup-v-any-attr :lookup-ref-resolved-off-pattern :plain
    '[:find ?e ?a :in $ ?x :where [?e ?a ?x]] [[:uid "u1"]]]
   [:R7-src2-lookup :src2-lookup-ref :plain
    '[:find ?n :in $ $2 ?x :where [$2 ?x :name ?n]] [::db2 [:uid "u1"]]]
   [:R8-not-join-string :error-parity :plain
    '[:find ?e :in $ ?x :where [?e :uid _] (not-join [?e ?x] [?e :friend ?x])] ["alice"]]
   [:R9-list-scalar-fn :list-valued-input-in-call :plain
    '[:find ?e :in $ ?x :where [(identity ?x) ?y] [?e :name ?y]] ['(1001 2002)]]
   [:R10-missing-double :error-parity :plain
    '[:find ?n :in $ ?x :where [?x :name ?n] [(missing? $ ?x :nick)]] [0.0]]
   [:R11-rec-rule-string :error-parity :plain
    '[:find ?t :in $ % ?x :where (reach ?x ?t)] [::rules-rec "alice"]]
   [:R12-rec-rule-nil :error-parity :plain
    '[:find ?t :in $ % ?x :where (reach ?x ?t)] [::rules-rec nil]]
   [:R13-history-e-string :error-parity :history
    '[:find ?n :in $ ?x :where [?x :name ?n]] ["alice"]]
   [:R14-empty-rel-find-var :error-parity :plain
    '[:find ?n ?w :in $ [[?x ?w]] :where [?e :name ?n] [?x :name _]] [[]]]
   [:R15-bigdec-coll :coll-value-equality :plain
    '[:find ?e :in $ [?x ...] :where [?e :price ?x]] [[1.50M 1.50M]]]
   [:R16-negzero-coll :coll-value-equality :plain
    '[:find ?e :in $ [?x ...] :where [?e :ratio ?x]] [[0.0 0.0]]]
   [:R17-cache-bigint :result-cache-key-equality :plain
    '[:find ?y :in $ ?x :where [(identity ?x) ?y]] [1020N] :seq [[1020]]]
   [:R17b-cache-negzero :result-cache-key-equality :plain
    '[:find ?y :in $ ?x :where [(identity ?x) ?y]] [-0.0] :seq [[0.0]]]
   [:R17c-cache-list :result-cache-key-equality :plain
    '[:find ?x ?n :in $ ?x :where [?x :name ?n]] ['(:uid "u1")] :seq [[[:uid "u1"]]]]
   [:R18-fn-input-non-fn :error-parity :plain
    '[:find ?e :in $ ?f :where [?e :score ?s] [(?f ?s)]] [1020]]
   [:R19-attr-ref-string :error-parity :plain
    '[:find ?e :in $ ?a :where [?e ?a "alice"]] [:friend]]
   [:R20-since-e-ident :error-parity :since
    '[:find ?n :in $ ?x :where [?x :name ?n]] [:color/red]]
   [:R25-fn-input-rule-arg :fn-input-into-rule :plain
    '[:find ?e :in $ % ?x :where (r ?e ?x)] [::rules-plain (ph :fn :name "pos?")]]
   [:F1-fold-e-string :fold-escape-hatch :plain
    '[:find ?n :in $ ?x :where [?x :name ?n]] ["alice"] :fold true]
   [:F2-fold-e-nil :fold-escape-hatch :plain
    '[:find ?n :in $ ?x :where [?x :name ?n]] [nil] :fold true]
   [:F4-fold-tx-string :fold-escape-hatch :plain
    '[:find ?n :in $ ?x :where [?e :name ?n ?x]] ["alice"] :fold true]])

(defn run-repro
  "{:ref :planner :cached} for one pinned repro. With `:fold`, all three run
   with `*fold-scalar-ins*` (so :ref is the reference under the fold)."
  [[id _class db query args & {:keys [seq fold]}]]
  (let [e (env db)
        dbv (db-for db)
        mat (fn [as] (vec (concat [dbv]
                                  (map #(case % ::db2 (:db2 e) ::rules-rec rules-rec ::rules-plain rules-plain %)
                                       (materialize e as)))))
        run (fn [planner? cache? as]
              (binding [q/*disable-planner* (not planner?)
                        q/*query-result-cache?* cache?
                        q/*fold-scalar-ins* (boolean fold)
                        qe/*prepared-execution* (if fold false qe/*prepared-execution*)]
                (try (canon (apply d/q query (mat as))) (catch Throwable t (error-tag t)))))]
    (q/clear-query-cache!)
    (let [ref (run false false args)
          pl (run true false args)
          cached (do (doseq [a seq] (run true true a)) (run true true args))]
      {:id id :ref ref :planner pl :cached cached :agree? (= ref pl cached)})))

(deftest known-divergences-still-reproduce
  (let [listed (set (map :id known-divergences))]
    (doseq [[id class :as r] pinned-repros]
      (is (contains? listed class) (str id " names an unlisted class " class))
      (let [{:keys [agree?] :as res} (run-repro r)]
        (is (not agree?)
            (str "pinned repro " id " of class " class " now AGREES — the class
                  may be fixed: delete its entry from known-divergences and its
                  repros here. " (pr-str res)))))))

;; ---------------------------------------------------------------------------
;; Datomic (recorded): the fixture holds cases where Datomic returned an answer
;; and the reference engine returned the same one; the planner must too.

(defn- load-fixture []
  (let [r (io/file fixture-path)]
    (when (.exists r) (edn/read-string {:readers *data-readers*} (slurp r)))))

(deftest in-bindings-agree-with-datomic
  (let [fixture (load-fixture)]
    (is (seq fixture) "the recorded Datomic fixture is present")
    (doseq [{:keys [datomic] :as c} fixture
            :let [ref (run-for-datomic-compare c false)
                  pl (run-for-datomic-compare c true)]]
      (is (= datomic ref)
          (binding [*print-namespace-maps* false]
            (str "the reference engine no longer matches Datomic\n"
                 "  query: " (pr-str (:query c)) "  args: " (pr-str (:args c)) "\n"
                 "  datomic: " (pr-str datomic) "\n  ref: " (pr-str ref))))
      (when-not (classify (assoc c :results {:ref ref :planner pl}) :planner)
        (is (= datomic pl)
            (binding [*print-namespace-maps* false]
              (str "the planner and Datomic disagree\n"
                   "  query: " (pr-str (:query c)) "  args: " (pr-str (:args c)) "\n"
                   "  datomic: " (pr-str datomic) "\n  planner: " (pr-str pl))))))))

(deftest false-is-an-index-bound
  (testing "`[(= ?v false)]` pushed into an AVET slice bounds it — `false` is a
            value, not an absent bound (found by this harness: a ref attribute
            compared with an :in `false` returned every row)"
    (let [conn (new-conn {})]
      (d/transact conn [{:db/ident :ok :db/valueType :db.type/boolean
                         :db/cardinality :db.cardinality/one :db/index true}
                        {:db/ident :n :db/valueType :db.type/string
                         :db/cardinality :db.cardinality/one}
                        {:db/ident :r :db/valueType :db.type/ref
                         :db/cardinality :db.cardinality/one}])
      (d/transact conn [{:db/id -1 :n "a" :ok true} {:db/id -2 :n "b" :ok false :r -1}])
      (let [db (d/db conn)]
        (doseq [planner? [true false]]
          (binding [q/*disable-planner* (not planner?) q/*query-result-cache?* false]
            (is (= #{["b"]} (d/q '[:find ?n :where [?e :ok ?f] [(= ?f false)] [?e :n ?n]] db)))
            (is (= #{["b"]} (d/q '[:find ?n :in $ ?x :where [?e :ok ?f] [(= ?f ?x)] [?e :n ?n]] db false)))
            (is (= #{} (d/q '[:find ?e :in $ ?x :where [?e :r ?f] [(= ?f ?x)]] db false)))))))))
