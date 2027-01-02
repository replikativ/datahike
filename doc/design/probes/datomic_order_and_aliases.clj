;; Datomic 1.0.7705 probe, 2027-01-01: order of values, query constants, and
;; names of attributes after a rename.
;; Run: clojure -M:datomic -i doc/design/probes/datomic_order_and_aliases.clj
(require '[datomic.api :as d])
(def uri "datomic:mem://order-probe")
(d/delete-database uri) (d/create-database uri)
(def conn (d/connect uri))
(defn show* [label f]
  (println label "=>" (try (pr-str (f)) (catch Throwable t (str "THROWS " (.getMessage (or (.getCause t) t)))))))
(defmacro show [label & body] `(show* ~label (fn [] ~@body)))
(defn attr [n t & {:as m}] (merge {:db/ident n :db/valueType t :db/cardinality :db.cardinality/one :db/index true} m))
@(d/transact conn [(attr :o/long :db.type/long) (attr :o/double :db.type/double) (attr :o/float :db.type/float)
                   (attr :o/bigdec :db.type/bigdec) (attr :o/bigint :db.type/bigint)
                   (attr :o/string :db.type/string) (attr :o/uuid :db.type/uuid) (attr :o/kw :db.type/keyword)
                   (attr :o/inst :db.type/instant)
                   (attr :o/tup :db.type/tuple :db/tupleTypes [:db.type/long :db.type/long])
                   (attr :o/htup :db.type/tuple :db/tupleType :db.type/long)
                   (attr :o/decs :db.type/bigdec :db/cardinality :db.cardinality/many)])
@(d/transact conn (for [t [[1 nil] [1 2] [nil 1] [0 9] [nil nil]]] {:o/tup t}))
(show "tuple order, AVET" (mapv :v (d/datoms (d/db conn) :avet :o/tup)))
@(d/transact conn (for [t [[1 2] [1 2 3] [0 9 9 9] [5 1]]] {:o/htup t}))
(show "variable-length tuples, AVET" (mapv :v (d/datoms (d/db conn) :avet :o/htup)))
@(d/transact conn (for [s ["a" "b" "￿" (String. (Character/toChars 0x1F600)) ""]] {:o/string s}))
(show "string order (code points of first char)" (mapv #(if (seq (:v %)) (.codePointAt ^String (:v %) 0) :empty) (d/datoms (d/db conn) :avet :o/string)))
@(d/transact conn (for [u ["00000000-0000-0000-0000-000000000001" "80000000-0000-0000-0000-000000000000" "7fffffff-0000-0000-0000-000000000000" "00000000-0000-0000-8000-000000000000"]] {:o/uuid (java.util.UUID/fromString u)}))
(show "uuid order" (mapv (comp str :v) (d/datoms (d/db conn) :avet :o/uuid)))
(def rd @(d/transact conn [{:db/id "d" :o/decs [1.0M 1.00M 2M]}]))
(show "decimals 1.0M 1.00M 2M, stored" (mapv :v (d/datoms (d/db conn) :eavt (get-in rd [:tempids "d"]) :o/decs)))
@(d/transact conn [{:o/long 1} {:o/double 1.0} {:o/float (float 1.0)} {:o/bigdec 1.0M} {:o/bigint 1N} {:o/inst #inst "2020"}])
(doseq [a [:o/long :o/double :o/float :o/bigdec :o/bigint] c [1 1.0 (float 1.0) 1M 1.0M 1.00M 1N]]
  (show (str a " const " (pr-str c) " " (.getSimpleName (class c)) ", inline / input / predicate =")
        [(count (d/q {:find '[?e] :where [['?e a c]]} (d/db conn)))
         (count (d/q '[:find ?e :in $ ?a ?c :where [?e ?a ?c]] (d/db conn) a c))
         (count (d/q {:find '[?e] :in '[$ ?c] :where [['?e a '?v] '[(= ?v ?c)]]} (d/db conn) c))]))
@(d/transact conn [{:o/long 1} {:o/double 2.0}])
(show "join long with double attribute" (d/q '[:find (count ?e) . :with ?f :where [?e :o/long ?v] [?f :o/double ?v]] (d/db conn)))

;; names after a rename
@(d/transact conn [(attr :p/old :db.type/string) (attr :p/other :db.type/string)])
@(d/transact conn [{:p/old "x"}])
(def before (d/db conn))
(def aid (d/entid before :p/old))
@(d/transact conn [[:db/add :p/old :db/ident :p/new]])
(show "entid of old / new name" [(= aid (d/entid (d/db conn) :p/old)) (= aid (d/entid (d/db conn) :p/new))])
(show "ident of the id" (d/ident (d/db conn) aid))
(show "query by old name" (d/q '[:find ?v :where [_ :p/old ?v]] (d/db conn)))
(show "pull by old name" (d/pull (d/db conn) [:p/old :p/new] (ffirst (d/q '[:find ?e :where [?e :p/new]] (d/db conn)))))
(show "pull *" (d/pull (d/db conn) '[*] (ffirst (d/q '[:find ?e :where [?e :p/new]] (d/db conn)))))
(show "entity by both names" (let [e (d/entity (d/db conn) (ffirst (d/q '[:find ?e :where [?e :p/new]] (d/db conn))))] [(:p/old e) (:p/new e) (keys e)]))
(show "transact by old name" (count (:tx-data @(d/transact conn [{:p/old "y"}]))))
(show "as-of before: ident, old, new" (let [b (d/as-of (d/db conn) (d/basis-t before))] [(d/ident b aid) (d/entid b :p/old) (d/entid b :p/new)]))
(show "old db value" [(d/ident before aid) (d/entid before :p/old) (d/entid before :p/new)])
(show "query old name as value" (d/q '[:find ?e :where [?e :db/ident :p/old]] (d/db conn)))
(show "history of :db/ident" (sort-by second (d/q '[:find ?v ?tx ?op :in $ ?a :where [?a :db/ident ?v ?tx ?op]] (d/history (d/db conn)) aid)))
(show "rename to a name another attribute has" (count (:tx-data @(d/transact conn [[:db/add aid :db/ident :p/other]]))))
(show "a new attribute takes the old name" (count (:tx-data @(d/transact conn [(attr :p/old :db.type/long)]))))
(show "then: old name / new name are" [(= aid (d/entid (d/db conn) :p/old)) (= aid (d/entid (d/db conn) :p/new))])
(show "query by the reused name" (d/q '[:find ?v :where [_ :p/old ?v]] (d/db conn)))
(show "another entity takes the old name" (count (:tx-data @(d/transact conn [{:db/id "n" :db/ident :p/old}]))))
(show "retract the name" (count (:tx-data @(d/transact conn [[:db/retract aid :db/ident :p/new]]))))
(show "then entid, ident" [(= aid (d/entid (d/db conn) :p/new)) (d/ident (d/db conn) aid)])
(show "query by the retracted name" (d/q '[:find ?v :where [_ :p/new ?v]] (d/db conn)))
(show "rename back" (count (:tx-data @(d/transact conn [[:db/add aid :db/ident :p/back]]))))
(show "names now" (mapv #(= aid (d/entid (d/db conn) %)) [:p/old :p/new :p/back]))
;; data entities
(def re @(d/transact conn [{:db/id "c" :db/ident :color/red}]))
(def c (get-in re [:tempids "c"]))
@(d/transact conn [[:db/add c :db/ident :color/crimson]])
(show "data entity by its old name" [(= c (d/entid (d/db conn) :color/red)) (= c (d/entid (d/db conn) :color/crimson))])
(show "reuse of a data entity's old name" (let [r @(d/transact conn [{:db/id "z" :db/ident :color/red}])] [(= c (get-in r [:tempids "z"])) (= c (d/entid (d/db conn) :color/red))]))
;; composite tuples over a renamed component
@(d/transact conn [(attr :t/a :db.type/long) (attr :t/b :db.type/long)])
@(d/transact conn [{:db/ident :t/ab :db/valueType :db.type/tuple :db/tupleAttrs [:t/a :t/b] :db/cardinality :db.cardinality/one :db/index true}])
@(d/transact conn [[:db/add :t/a :db/ident :t/a2]])
(show "composite after a component's rename" (let [r @(d/transact conn [{:db/id "q" :t/a2 1 :t/b 2}])] (:t/ab (d/entity (:db-after r) (get-in r [:tempids "q"])))))
(show "tupleAttrs as pulled" (d/pull (d/db conn) [:db/tupleAttrs] :t/ab))
(shutdown-agents) (System/exit 0)

;; Answers, 2027-01-01:
;;
;; Tuples: element by element, a prefix first, nil FIRST:
;;   [nil nil] [nil 1] [0 9] [1 nil] [1 2]; [0 9 9 9] [1 2] [1 2 3] [5 1]
;; Strings by UTF-16 unit (U+1F600 before U+FFFF), uuids signed.
;; Decimals: 1.0M and 1.00M are one value, the first one stays.
;; Query constants are not converted: 1.0 finds nothing in a long attribute, nor
;;   1 in a double one, nor 1M in a bigdec one that holds 1.0M. Only 1 and 1N are
;;   the same. A predicate [(= ?v ?c)] also takes 1.0 for a float, and 1M for 1.0M.
;; A join of a long with a double attribute finds nothing.
;;
;; Names after :p/old was renamed to :p/new (entity 85):
;;   entid, queries, pull, d/entity and transact accept both names.
;;   ident, pull [*] and the keys of an entity give the new one.
;;   [?e :db/ident :p/old] finds nothing: the datom is retracted.
;;   d/as-of: names as they are now, in both directions. An older db value keeps
;;   its own names.
;;   A new attribute may take :p/old; the name then means the new one.
;;   Taking a name that another attribute has is refused.
;;   A tempid with :db/ident :p/old upserts whoever has the name now.
;;   Retracting :db/ident: ident and entid still answer, queries still work.
;;   Renaming back to an earlier name works; all names never reused stay.
;;   Entities that are no attributes follow the same rules.
;;   A composite tuple goes on after the rename of a component; :db/tupleAttrs
;;   still shows the old name.
