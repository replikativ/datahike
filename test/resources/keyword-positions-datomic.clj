;; Records Datomic's answers for datahike.test.query-keyword-positions-test.
;; Not part of the build:
;;
;;   JAVA_TOOL_OPTIONS=-Xmx1g clojure -Sdeps '{:deps {com.datomic/peer {:mvn/version "1.0.7705"} org.clojure/clojure {:mvn/version "1.12.0"}}}' \
;;     -M test/resources/keyword-positions-datomic.clj test/resources/keyword-positions-datomic-fixture.edn
;;
;; The cases are generated HERE (the fixture carries each query), so the test
;; and the recording cannot drift apart. Keep the schema and data in step with
;; the test's `schema` and `data`.
;;
;; A keyword reaches an entity, ref or attribute position from a SOURCE (an
;; attribute position, a :db/ident value, a stored keyword value, a function,
;; an enum ref, an input), in a CONTEXT (plain, swapped, or, or-join, not-join,
;; rule). Datomic resolves such a keyword to the entity whose :db/ident it is,
;; whatever its source. Answers are canonical: an entity id becomes its ident,
;; or [:e name]; Datomic answers an attribute variable with the attribute's id,
;; which becomes its ident, the keyword datahike answers under keyword
;; attributes.
(require '[datomic.api :as d] '[clojure.walk :as walk])

(def schema
  [{:db/ident :name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :kw :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one}
   {:db/ident :color :db/valueType :db.type/ref :db/cardinality :db.cardinality/one}])

(def enums [{:db/ident :color/red} {:db/ident :color/blue}])

;; :main has only keyword values that name entities; Datomic throws for a whole
;; query that meets one that does not, which :dangling records.
(def data
  {:main [{:name "alice" :kw :color/red :color :color/red}
          {:name "bob" :kw :color/blue :color :color/blue}]
   :dangling [{:name "alice" :kw :color/red :color :color/red}
              {:name "bob" :kw :not-an-ident :color :color/blue}]})

(def sources
  {:attr-pos   '[[?e :name "alice"] [?e ?k "alice"]]
   :ident-val  '[[?c :db/ident ?k] [?x :color ?c]]
   :stored-kw  '[[?e :kw ?k]]
   :ground     '[[(ground :color/red) ?k]]
   :kw-fn      '[[(keyword "color" "red") ?k]]
   :enum-ref   '[[?e :color ?k]]})

(def consumers
  {:e-pos    '[[?k :db/ident ?i]]
   :ref-v    '[[?x2 :color ?k] [?x2 :name ?i]]
   :attr-pos '[[?y ?k ?i]]})

(defn body [cons] (if (= 1 (count cons)) (first cons) (list* 'and cons)))

(defn matrix-case [s c x]
  (let [src (sources s) cons (consumers c)]
    (case x
      :plain {:query (vec (concat '[:find ?k ?i :where] src cons))}
      :swapped {:query (vec (concat '[:find ?k ?i :where] cons src))}
      :or-join {:query (vec (concat '[:find ?k ?i :where] src [(list 'or-join '[?k ?i] (body cons))]))}
      :or {:query (vec (concat '[:find ?k ?i :where] src [(list 'or (body cons) (body cons))]))}
      :not-join {:query (vec (concat '[:find ?k :where] src [(list* 'not-join '[?k] cons)]))}
      :rule {:query (vec (concat '[:find ?k ?i :in $ % :where] src ['(r ?k ?i)]))
             :args [[(into '[(r ?k ?i)] cons)]]}
      ;; the producer after the rule call
      :rule-swapped {:query (vec (concat '[:find ?k ?i :in $ % :where (r ?k ?i)] src))
                     :args [[(into '[(r ?k ?i)] cons)]]})))

(def input-forms
  {:scalar ['?k :color/red :name]
   :coll ['[?k ...] [:color/red :color/blue] [:name]]
   :tuple ['[?k ?z] [:color/red 1] [:name 1]]
   :rel ['[[?k ?z]] [[:color/red 1] [:color/blue 2]] [[:name 1]]]})

(defn cases []
  (concat
   (for [s (sort (keys sources)) c (sort (keys consumers))
         x [:plain :swapped :or-join :or :not-join :rule :rule-swapped]]
     (assoc (matrix-case s c x) :id [s c x] :db :main))
   (for [[f [binding ent attr]] (sort input-forms)
         [c cons arg] [[:e-pos (consumers :e-pos) ent]
                       [:ref-v (consumers :ref-v) ent]
                       [:attr-pos (consumers :attr-pos) attr]]]
     {:id [:input f c] :db :main
      :query (vec (concat '[:find ?k ?i :in $] [binding] [:where] cons))
      :args [arg]})
   [{:id [:probe :stored-kw-in-e] :db :main
     :query '[:find ?n ?i :where [?e :name "alice"] [?e :name ?n] [?e :kw ?k] [?k :db/ident ?i]]}
    {:id [:probe :stored-kw-to-ref] :db :main
     :query '[:find ?xn :where [?e :name "alice"] [?e :kw ?k] [?x :color ?k] [?x :name ?xn]]}
    {:id [:probe :attr-var-in-e] :db :main
     :query '[:find ?i :where [?e :name "alice"] [?e ?a "alice"] [?a :db/ident ?i]]}
    {:id [:probe :attr-var-swapped] :db :main
     :query '[:find ?n :where [?a :db/ident :name] [?e :name "alice"] [?e ?a ?n]]}
    {:id [:probe :find-attr-var] :db :main
     :query '[:find ?a :where [?e :name "alice"] [?e ?a "alice"]]}
    {:id [:probe :find-attr-var-swapped] :db :main
     :query '[:find ?a :where [?a :db/ident :name] [?e :name "alice"] [?e ?a "alice"]]}
    {:id [:probe :not-attr] :db :main
     :query '[:find ?n :where [?e :name ?n] [?e ?a ?n] (not [?a :db/ident :name])]}
    {:id [:probe :or-attr] :db :main
     :query '[:find ?x :where (or (and [?e :name "alice"] [?e ?a "alice"]) (and [?e :name "bob"] [?e ?a "bob"])) [?a :db/ident ?x]]}
    {:id [:probe :rule-attr] :db :main
     :query '[:find ?x :in $ % :where [?e :name "alice"] (attrs ?e ?a) [?a :db/ident ?x]]
     :args ['[[(attrs ?e ?a) [?e ?a _]]]]}
    ;; a keyword that names a real attribute, in attribute position
    {:id [:probe :ground-attr] :db :main
     :query '[:find ?v :where [(ground :name) ?a] [?e ?a ?v]]}
    {:id [:probe :ground-attr-coll] :db :main
     :query '[:find ?v :where [(ground [:name]) [?a ...]] [?e ?a ?v]]}
    {:id [:probe :ident-value-attr] :db :main
     :query '[:find ?v :where [?x :db/ident ?a] [(= ?a :name)] [?e ?a ?v]]}
    {:id [:probe :dangling-stored-kw] :db :dangling
     :query '[:find ?i :where [?e :name "bob"] [?e :kw ?k] [?k :db/ident ?i]]}
    {:id [:probe :dangling-input] :db :dangling
     :query '[:find ?i :in $ ?x :where [?x :db/ident ?i]] :args [:not-an-ident]}]))

(defn mk [k]
  (let [uri (str "datomic:mem://kw-positions-" (name k))]
    (d/create-database uri)
    (let [conn (d/connect uri)]
      @(d/transact conn schema)
      @(d/transact conn enums)
      @(d/transact conn (data k))
      (d/db conn))))

(defn canon [db r]
  (set (map (fn [row]
              (mapv (fn [x]
                      (if (and (integer? x) (pos? x))
                        (let [e (d/pull db [:db/ident :name] x)]
                          (or (:db/ident e) (when (:name e) [:e (:name e)]) x))
                        x))
                    (if (sequential? row) row [row])))
            r)))

(let [out (first *command-line-args*)
      dbs {:main (mk :main) :dangling (mk :dangling)}
      recorded (vec (for [{:keys [db query args] :as c} (cases)]
                      (assoc c :datomic
                             (try (canon (dbs db) (apply d/q query (dbs db) args))
                                  (catch Throwable t [:throws (.getName (class t))
                                                                       (let [m (str (.getMessage t))]
                                                                         (subs m (max 0 (- (count m) 100))))])))))]
  (spit out (with-out-str
              (println ";; Recorded by test/resources/keyword-positions-datomic.clj against Datomic 1.0.7705.")
              (println "[")
              (doseq [c recorded] (prn c))
              (println "]")))
  (println "recorded" (count recorded) "cases;"
           (count (filter #(and (vector? (:datomic %)) (= :throws (first (:datomic %)))) recorded)) "throw")
  (shutdown-agents)
  (System/exit 0))
