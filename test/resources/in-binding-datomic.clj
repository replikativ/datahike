;; Records Datomic's answers for the :in-binding differential harness
;; (datahike.test.query-in-binding-differential-test). Not part of the build:
;;
;;   JAVA_TOOL_OPTIONS=-Xmx1g clojure -Sdeps '{:deps {com.datomic/peer {:mvn/version "1.0.7705"} org.clojure/clojure {:mvn/version "1.12.0"}}}' \
;;     -M test/resources/in-binding-datomic.clj CASES.edn OUT.edn
;;
;; CASES.edn comes from `export-datomic-cases!`. The data, the placeholder
;; resolution, the entity-id translation and the canonical form mirror the
;; harness; keep them in step.
(require '[datomic.api :as d] '[clojure.edn :as edn] '[clojure.walk :as walk])

(def schema
  [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :nick :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :uid :db/valueType :db.type/string :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :code :db/valueType :db.type/string :db/cardinality :db.cardinality/one :db/unique :db.unique/value}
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
   {:db/ident :pair :db/valueType :db.type/tuple :db/tupleType :db.type/long :db/cardinality :db.cardinality/one}
   {:db/ident :friend :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
   {:db/ident :likes :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
   {:db/ident :color :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}
   {:db/ident :blob :db/valueType :db.type/bytes :db/cardinality :db.cardinality/one}])

(def tx-batches
  [[{:db/ident :color/red} {:db/ident :color/blue} {:db/ident :color/green}]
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
   [{:db/id [:uid "u0"] :friend [:uid "u1"] :likes [[:uid "u1"] [:uid "u2"]] :color :color/red}
    {:db/id [:uid "u1"] :friend [:uid "u2"] :likes [[:uid "u3"]] :color :color/blue}
    {:db/id [:uid "u2"] :friend [:uid "u3"] :color :color/red}
    {:db/id [:uid "u4"] :friend [:uid "u3"]}]
   [[:db/retract [:uid "u1"] :score 1020]
    [:db/add [:uid "u1"] :score 1025]
    [:db/retract [:uid "u2"] :nick "cc"]
    {:uid "u5" :name "frank" :score 1050 :color :color/green :friend [:uid "u0"]}]])

(def db2-batches
  [[{:uid "u0" :name "alice-2" :score 1011}
    {:uid "u1" :name "bob"}
    {:uid "u7" :name "zed" :score 1077}]])

(defn conn! []
  (let [uri (str "datomic:mem://" (random-uuid))]
    (d/create-database uri)
    (d/connect uri)))

(def conn (conn!))
@(d/transact conn schema)
(def txs (mapv (fn [b] (let [r @(d/transact conn b)]
                         (d/t->tx (d/basis-t (:db-after r)))))
               tx-batches))
(def db (d/db conn))
(def conn2 (conn!))
@(d/transact conn2 (vec (remove #(= :blob (:db/ident %)) schema)))
(doseq [b db2-batches] @(d/transact conn2 b))
(def db2 (d/db conn2))

(def uids ["u0" "u1" "u2" "u3" "u4" "u5"])
(def eid-of (into {} (map (fn [u] [u (d/entid db [:uid u])])) uids))
(def eid->uid (into {} (map (fn [[u e]] [e u])) eid-of))
(def eid->ident (into {} (d/q '[:find ?e ?i :where [?e :db/ident ?i]] db)))
(def cut (nth txs 2))

(defn db-for [mode]
  (case mode
    :history (d/history db)
    :as-of (d/as-of db cut)
    :since (d/since db cut)
    db))

(defn materialize [x]
  (walk/prewalk
   (fn [v]
     (if (and (map? v) (contains? v :%ph))
       (case (:%ph v)
         :eid (eid-of (:uid v))
         :ident-eid (d/entid db (:ident v))
         :tx (nth txs (:n v))
         :fn @(resolve (symbol "clojure.core" (:name v))))
       v))
   x))

(defn translate [x]
  (walk/postwalk
   (fn [v]
     (if (instance? Long v)
       (if-let [u (eid->uid v)] [:E u] (if-let [i (eid->ident v)] i v))
       v))
   x))

(defn java->clj [x]
  (walk/prewalk
   (fn [v]
     (cond
       (and (instance? java.util.Set v) (not (set? v))) (into #{} v)
       (and (instance? java.util.List v) (not (vector? v)) (not (seq? v))) (vec v)
       (and (instance? java.util.Map v) (not (map? v))) (into {} v)
       :else v))
   x))

(defn canon [r]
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
        (or (set? r) (sequential? r)) [:rows (vec (sort (map (comp pr-str c) r)))]
        :else [:value (pr-str (c r))]))))

(defn run-case [{:keys [query args db src2?]}]
  (try
    (let [args' (vec (concat [(db-for db)] (when src2? [db2]) (materialize args)))
          f (future (canon (translate (java->clj (apply d/q query args')))))
          r (deref f 20000 ::timeout)]
      (if (= r ::timeout) (do (future-cancel f) [:timeout]) r))
    (catch Throwable t
      [:raised (let [d (ex-data t)]
                 (or (:db/error d) (:cognitect.anomalies/category d)
                     (symbol (.getName (class t)))))
       (let [m (str (.getMessage t))] (subs m 0 (min 160 (count m))))])))

(let [[in out] *command-line-args*
      cases (edn/read-string {:readers *data-readers*} (slurp in))
      answers (mapv (fn [c] {:id (:id c) :datomic (run-case c)}) cases)]
  (spit out (binding [*print-namespace-maps* false *print-length* nil]
              (pr-str answers)))
  (println "recorded" (count answers) "answers to" out)
  (shutdown-agents)
  (System/exit 0))
