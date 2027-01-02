(ns datahike.test.query-fixpoint-test
  "Recursive rules checked against a naive evaluator on random programs, and
   the calls that must not read more than they need."
  (:require
   [clojure.walk :as walk]
   #?(:cljs [cljs.test    :as t :refer-macros [is deftest testing]]
      :clj  [clojure.test :as t :refer        [is deftest testing]])
   [datahike.api :as d]
   [datahike.db :as db]
   [datahike.query :as q]
   [datahike.query.execute :as execute]
   [datahike.query.fixpoint :as fixpoint]
   [datahike.query.fixpoint.kernel :as kernel]
   [datahike.query.fixpoint.program :as program]
   [datahike.query.resource :as resource]))

;; This is about the engine that the planner uses. On circular data the relational
;; engine does not finish many of these rules, so the tests keep the planner on
;; also where DATAHIKE_QUERY_PLANNER turns it off.
;; On a slow machine a full run may start and be done first, so the tests that count
;; rows leave it out. Those about it say when it starts.
(t/use-fixtures :each (fn [run] (binding [q/*disable-planner* false fixpoint/*full-after* [##Inf 0]] (run))))

(defn- id "The entity id for a small number." [n] (+ 17592186050000 n))

(defn- small
  "`x` with the small numbers again in place of their entity ids."
  [x]
  (walk/postwalk #(if (and (integer? %) (< 17592186050000 %)) (- % 17592186050000) %) x))

;; ------------------------------------------------------------ random programs

(defn- random
  "A function (r n) to a number below n, the same on every platform."
  [seed]
  (let [state (volatile! (+ 7 (* 131 seed)))]
    (fn [n]
      (let [x (mod (+ 12345 (* 16807 @state)) 2147483647)]
        (vreset! state x)
        (mod (quot x 64) n)))))

(defn- pick [r xs] (nth (vec xs) (r (count xs))))

(defn- mixed [r xs]
  (loop [xs (vec xs) out []]
    (if (empty? xs) out
        (let [i (r (count xs))] (recur (into (subvec xs 0 i) (subvec xs (inc i))) (conj out (nth xs i)))))))

(def ^:private vars '[?x ?y ?z ?w])
(def ^:private values (mapv id [1 2 3 4 5 6]))

(defn- clause-vars [clause]
  (cond (= 'or (first clause)) (clause-vars (second clause))
        (seq? (first clause)) (remove #{'...} (second clause))
        :else (filter symbol? (if (vector? clause) clause (rest clause)))))

(defn- program
  "Rules in layers. A rule may call its own layer, and may negate the ones below."
  [r]
  (let [n (inc (r 3))
        layers (vec (for [l (range n)]
                      (vec (for [i (range (inc (r 2)))] {:name (symbol (str "p" l i)) :arity (pick r [1 2 2 2 3])}))))
        term (fn [vs] (if (zero? (r 12)) (pick r values) (pick r vs)))
        attr (fn [] (pick r [:a :b]))
        call (fn [p vs] (list* (:name p) (vec (repeatedly (:arity p) #(term vs)))))
        rule (fn [l p first?]
               (let [head (vec (take (:arity p) (mixed r vars)))
                     below (vec (apply concat (subvec layers 0 l)))
                     body (vec (for [_ (range (inc (r 3))) :let [c (r 10)]]
                                 (cond (and (not first?) (< c 4)) (call (pick r (layers l)) vars)
                                       (and (seq below) (< c 6)) (call (pick r below) vars)
                                       :else [(term vars) (attr) (term vars)])))
                     bound (set (mapcat clause-vars body))
                     body (into body (for [v head :when (not (bound v))] [v (attr) (pick r vars)]))
                     bound (vec (distinct (mapcat clause-vars body)))
                     v (first bound)
                     extra (when (seq bound)
                             (case (r 10)
                               (0 1) [(list (pick r '[not= = <]) (pick r bound) (term bound))]
                               2 (list 'not [(term bound) (attr) (term bound)])
                               3 (list 'not (if (seq below) (call (pick r below) bound) [(term bound) (attr) (term bound)]))
                               4 (list 'not-join [v] [v (attr) '?q] ['?q (attr) (pick r [v '?r])])
                               nil))]
                 (into [(list* (:name p) head)] (mixed r (cond-> body extra (conj extra))))))]
    {:layers (mapv #(mapv :name %) layers)
     :preds (vec (apply concat layers))
     :rules (vec (for [l (range n), p (layers l), i (range (inc (r 3)))] (rule l p (zero? i))))}))

(defn- knotted-program
  "Rules without layers: any rule may call and negate any other, also in `or`,
   and use an attribute that is open or a function with several results."
  [r]
  (let [preds (vec (for [i (range (inc (r 3)))] {:name (symbol (str "q" i)) :arity (pick r [1 2 2 3])}))
        term (fn [vs] (if (zero? (r 12)) (pick r values) (pick r vs)))
        attr (fn [] (pick r [:a :b]))
        call (fn [vs] (let [p (pick r preds)] (list* (:name p) (vec (repeatedly (:arity p) #(term vs))))))
        rule (fn [p first?]
               (let [head (vec (take (:arity p) (mixed r vars)))
                     body (vec (for [_ (range (inc (r 3)))]
                                 (if (and (not first?) (< (r 10) 4))
                                   (call vars)
                                   [(term vars) (if (zero? (r 10)) (pick r '[?w ?z]) (attr)) (term vars)])))
                     bound (set (mapcat clause-vars body))
                     body (into body (for [v head :when (not (bound v))] [v (attr) (pick r vars)]))
                     bound (vec (distinct (mapcat clause-vars body)))
                     v (pick r (or (seq bound) (take 1 values))) w (pick r (or (seq bound) (take 1 values)))
                     extra (case (r 12)
                             (0 1 2) [(list 'not (call (or (seq bound) values)))]
                             3 [[(list 'vector v w) '[?n ?m]] '[(= ?n ?m)]]
                             4 [[(list 'list v w) '[?n ...]] [(list '= '?n v)]]
                             5 (when (symbol? v)
                                 [(list 'or [v (attr) v] (let [{:keys [name arity]} (first preds)] (list* name (repeat arity v))))])
                             nil)]
                 (into [(list* (:name p) head)] (mixed r (into body extra)))))]
    {:preds (mapv :name preds)
     :rules (vec (for [p preds, i (range (inc (r 3)))] (rule p (zero? i))))}))

;; ------------------------------------------------------------ naive evaluator

(defn- unify [env terms row]
  (reduce (fn [env [t x]]
            (cond (not (symbol? t)) (if (= t x) env (reduced nil))
                  (contains? env t) (if (= x (env t)) env (reduced nil))
                  :else (assoc env t x)))
          env (map vector terms row)))

(def ^:private functions {'not= not= '= = '< < '> > 'vector vector 'list list '+ + '- - 'inc inc 'dec dec 'identity identity})

(defn- negates-rule? [clause] (and (= 'not (first clause)) (seq? (second clause))))

(defn- matches
  "`negated` holds the rows that a negated rule call is checked against. The facts
   `:all` are for clauses with an open attribute."
  [facts rels negated envs clause]
  (let [holds? (fn [env clauses] (seq (reduce (partial matches facts rels negated) [env] clauses)))
        head (first clause)]
    (cond
      (negates-rule? clause) (remove (fn [env] (some #(unify env (rest (second clause)) %) (negated (first (second clause))))) envs)
      (= 'or head) (mapcat #(matches facts rels negated envs %) (rest clause))
      (= 'not head) (remove #(holds? % (rest clause)) envs)
      (= 'not-join head) (remove #(holds? (select-keys % (second clause)) (nnext clause)) envs)
      (seq? head)
      (let [out (second clause) one? (symbol? out) out (if one? [out] out)]
        (for [env envs
              :let [x (apply (functions (first head)) (map #(get env % %) (rest head)))]
              row (cond (nil? out) (when x [[]]) one? [[x]] (= '... (peek out)) (map vector x) :else [x])
              :let [e (unify env (vec (remove #{'...} out)) row)] :when e]
          e))
      :else (let [[terms rows] (if (vector? clause)
                                 [clause (if-let [pairs (get facts (second clause))]
                                           (for [[e v] pairs] [e (second clause) v])
                                           (:all facts))]
                                 [(rest clause) (rels head)])]
              (for [env envs, row rows :let [e (unify env terms row)] :when e] e)))))

(defn- closure
  "The rows of `rels` and all that `rules` derive from them."
  [facts rules rels negated]
  (let [order (fn [clause] (cond ('#{not not-join} (first clause)) 3
                                 (and (seq? (first clause)) (nil? (second clause))) 2
                                 (seq? (first clause)) 1
                                 :else 0))]
    (loop [rels rels]
      (let [more (reduce (fn [out [[p & head] & body]]
                           (update out p into (for [env (reduce #(distinct (matches facts rels (or negated rels) %1 %2)) [{}] (sort-by order body))]
                                                (mapv env head))))
                         rels rules)]
        (if (= more rels) rels (recur more))))))

(defn- all-answers [facts {:keys [layers rules]}]
  (reduce (fn [rels layer]
            (closure facts (filter #((set layer) (ffirst %)) rules) (merge (zipmap layer (repeat #{})) rels) nil))
          {} layers))

(defn- well-founded
  "What certainly holds and what may hold, where negation runs in circles."
  [facts {:keys [preds rules]}]
  (let [run #(closure facts rules (zipmap preds (repeat #{})) %)]
    (loop [possible (run (constantly nil))]
      (let [certain (run possible) again (run certain)]
        (if (= again possible) [certain possible] (recur again))))))

;; --------------------------------------------------------------------- checks

(def ^:private schema
  {:a {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
   :b {:db/cardinality :db.cardinality/many}})

(defn- facts [r]
  (let [pairs #(set (repeatedly (+ 4 (r 8)) (fn [] [(pick r values) (pick r values)])))]
    {:a (pairs) :b (pairs)}))

(defn- database [facts]
  (d/db-with (db/empty-db schema {:schema-flexibility :read})
             (for [[a rows] facts, [e v] rows] [:db/add e a v])))

(defn- call
  "A goal for one of the rules, and rows for some of its variables."
  [r {:keys [preds rules]}]
  (let [p (let [p (pick r preds)] (if (map? p) p {:name p :arity (count (rest (first (first (filter #(= p (ffirst %)) rules)))))}))
        args (vec (for [i (range (:arity p))]
                    (case (r 6) 0 (pick r values), 1 '?g0, (symbol (str "?g" i)))))
        vs (vec (distinct (filter symbol? args)))]
    {:goal (list* (:name p) args)
     :vars vs
     :seeds (when (and (seq vs) (zero? (r 2)))
              (vec (for [_ (range (inc (r 2)))]
                     (let [some-vars (vec (take (inc (r (count vs))) (mixed r vs)))]
                       [some-vars (vec (distinct (repeatedly (inc (r 3)) (fn [] (vec (repeatedly (count some-vars) #(pick r values)))))))]))))}))

(defn- expected [rels {:keys [goal vars seeds]}]
  (set (for [row (rels (first goal))
             :let [env (unify {} (rest goal) row)]
             :when (and env (every? (fn [[vs rows]] (some #{(mapv env vs)} rows)) seeds))]
         (mapv env vars))))

(defn- connected [edges]
  (let [next (reduce (fn [m [a b]] (update m a (fnil conj #{}) b)) {} edges)]
    (set (for [a (keys next)
               b (loop [seen #{} todo (next a)]
                   (if-let [b (first todo)]
                     (recur (conj seen b) (into (disj todo b) (remove seen) (next b)))
                     seen))]
           [a b]))))

(deftest large-relations
  ;; enough ids for sets of many words, sparse and full ones
  (doseq [[what n edges] [[:chain 90 (for [i (range 1 90)] [i (inc i)])]
                          [:random 150 (for [i (range 1 151) k [7919 104729]] [i (inc (mod (* k (+ i 7)) 150))])]
                          [:sparse 4500 (for [i (range 1 3000 9) j [i (+ i 1500)]] [j (inc (mod (* 31 j) 3000))])]]
          :let [edges (map (partial map id) edges)
                db (d/db-with (db/empty-db {:edge {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
                                            :kind {:db/cardinality :db.cardinality/many}})
                              (concat (for [i (range 1 (inc n))] {:db/id (id i) :kind (if (even? i) [:even :any] [:odd :any])})
                                      (for [[a b] edges] [:db/add a :edge b])))
                all (connected edges)
                kinds (fn [i] [(if (even? i) :even :odd) :any])
                with-kind (set (for [[a b] all k (kinds a)] [k a b]))]]
    (doseq [[shape goal rules want]
            [[:right '(r ?a ?b) '[[(r ?a ?b) [?a :edge ?b]] [(r ?a ?b) [?a :edge ?c] (r ?c ?b)]] all]
             [:left '(r ?a ?b) '[[(r ?a ?b) [?a :edge ?b]] [(r ?a ?b) (r ?a ?c) [?c :edge ?b]]] all]
             [:both '(r ?a ?b) '[[(r ?a ?b) [?a :edge ?b]] [(r ?a ?b) (r ?a ?c) (r ?c ?b)]] all]
             [:key-of-two '(r ?k ?a ?b) '[[(r ?k ?a ?b) [?a :kind ?k] [?a :edge ?b]]
                                          [(r ?k ?a ?b) [?a :kind ?k] [?a :edge ?c] (r :any ?c ?b)]] with-kind]
             [:key-of-two-twice '(r ?k ?a ?b) '[[(r ?k ?a ?b) [?a :kind ?k] [?a :edge ?b]]
                                                [(r ?k ?a ?b) (r ?k ?a ?c) (r :any ?c ?b)]] with-kind]
             [:part-of-the-key '(s ?a ?b) '[[(r ?k ?a ?b) [?a :kind ?k] [?a :edge ?b]]
                                            [(r ?k ?a ?b) (r ?k ?a ?c) (r ?j ?c ?b)]
                                            [(s ?a ?b) (r ?k ?a ?b)]] all]
             [:from-the-element '(s ?b) '[[(r ?a ?b) [?a :edge ?b]] [(r ?a ?b) (r ?a ?c) (r ?c ?b)]
                                          [(s ?b) [?b :kind :even] (r ?a ?b) (r ?b ?a)]]
              (set (for [[a b] all :when (and (even? b) (all [b a]))] [b]))]
             [:not '(s ?a ?b) '[[(r ?a ?b) [?a :edge ?b]] [(r ?a ?b) (r ?a ?c) (r ?c ?b)]
                                [(s ?a ?b) (r ?a ?b) (not (r ?b ?a))]]
              (set (remove (fn [[a b]] (all [b a])) all))]]
            dense [0 100 1000000]]
      (binding [fixpoint/*dense-from* dense]
        (let [got (mapv vec (fixpoint/solve db rules goal {:resolve-fn functions}))]
          (is (= [(count want) true] [(count got) (= want (set got))]) (pr-str what shape dense)))))))

(deftest random-programs
  (doseq [seed (range #?(:clj 700 :cljs 250))]
    (let [r (random seed) facts (facts r) program (program r) db (database facts)
          rels (all-answers facts program)]
      (dotimes [_ 2]
        (let [{:keys [goal seeds] :as call} (call r program) want (expected rels call)]
          ;; as sets per key from the start, or never, and with a full run beside
          (doseq [[dense after] [[0 [1e18 0]] [1000000 [1e18 0]] [(* 1000000 (mod seed 2)) [0 0]]]]
            (binding [fixpoint/*dense-from* dense fixpoint/*full-after* after]
              (let [got (fixpoint/solve db (:rules program) goal {:seeds seeds :resolve-fn functions})]
                (when-not (= want (set (map vec got)))
                  (is (= want (set (map vec got))) (pr-str {:seed seed :rules (:rules program) :call call :facts facts})))
                (when (seq (:vars call)) (is (= (count want) (count got))))))))))))

(deftest random-programs-with-negation-in-circles
  (let [seen (volatile! #{})]
    (doseq [seed (range #?(:clj 700 :cljs 250))]
      (let [r (random seed) facts (facts r) program (knotted-program r) db (database facts)
            facts (assoc facts :all (mapv (juxt :e :a :v) (d/datoms db :eavt)))
            [certain possible] (well-founded facts program)
            {:keys [goal seeds] :as call} (call r program)
            want (expected certain call)
            definite? (= want (expected possible call))
            got (try (some->> (fixpoint/solve db (:rules program) goal {:seeds seeds :resolve-fn functions}) (map vec) set)
                     (catch #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) e (:error (ex-data e))))
            outcome (cond (and definite? (= want got)) (if (= certain possible) :answered :answered-in-part)
                          (and (= :query/unstratified-negation got) (not= certain possible)) :undecided)]
        (vswap! seen conj outcome)
        (when-not outcome
          (is (= want got) (pr-str {:seed seed :rules (:rules program) :call call :facts facts})))))
    (is (= #{:answered :answered-in-part :undecided} @seen))))

;; ------------------------------------------------------------- aggregates

(defn- aggregated
  "The program with aggregates in the heads of some rules that call no rule of
   their own layer, as `{name [position f]}`."
  [r {:keys [layers rules preds]}]
  (let [calls-own? (fn [layer] (some (fn [[[p] & body]] (and ((set layer) p) (some #((set layer) %) (filter symbol? (flatten body))))) rules))]
    (into {} (for [layer layers :when (not (calls-own? layer)), p layer :when (pos? (r 3))]
               [p [(r (:arity (first (filter #(= p (:name %)) preds)))) (pick r '[min max count sum count-distinct])]]))))

(defn- with-aggregates [folds rules]
  (vec (for [[[p & head] & body] rules :let [[i f] (folds p)]]
         (into [(list* p (if f (update (vec head) i #(list f %)) head))] body))))

(defn- fold-rows [rels folds]
  (reduce-kv (fn [rels p [i f]]
               (let [f ({'min #(apply min %) 'max #(apply max %) 'sum #(reduce + %)} f count)]
                 (update rels p (fn [rows] (set (for [[k rows] (group-by #(assoc % i nil) rows)] (assoc k i (f (map #(nth % i) rows)))))))))
             rels folds))

(defn- check-calls
  "Calls of the program, each with the answers that `rels` has for it."
  [r db {:keys [rules] :as program} rels info]
  (dotimes [_ 3]
    (let [{:keys [goal seeds] :as call} (call r program) want (expected rels call)]
      (doseq [dense [0 1000000]]
        (binding [fixpoint/*dense-from* dense]
          (let [got (fixpoint/solve db rules goal {:seeds seeds :resolve-fn functions})]
            (when-not (= want (set (map vec got)))
              (is (= want (set (map vec got))) (pr-str (assoc info :rules rules :call call))))
            (when (seq (:vars call)) (is (= (count want) (count got))))))))))

(deftest random-programs-with-aggregates
  (doseq [seed (range #?(:clj 250 :cljs 80))]
    (let [r (random seed) facts (facts r) {:keys [layers rules] :as program} (program r)
          folds (aggregated r program)
          rels (reduce (fn [rels layer]
                         (-> (closure facts (filter #((set layer) (ffirst %)) rules) (merge (zipmap layer (repeat #{})) rels) nil)
                             (fold-rows (select-keys folds layer))))
                       {} layers)]
      (check-calls r (database facts) (update program :rules (partial with-aggregates folds)) rels {:seed seed :facts facts}))))

(defn- program-with-costs
  "Rules with a minimum, or a maximum, inside of their recursion. Costs only get
   worse along it, and stop at a limit, so a naive evaluation of the rules without
   the aggregate ends as well."
  [r]
  (let [f (pick r '[min max])
        [plus step worse limit] (if (= 'min f) ['+ 'inc '< (id 14)] ['- 'dec '> (id -14)])
        preds (vec (for [i (range (inc (r 2)))] {:name (symbol (str "m" i)) :arity (pick r [1 2 2 3]) :at (r 3)}))
        preds (mapv (fn [p] (update p :at min (dec (:arity p)))) preds)
        term (fn [] (if (zero? (r 12)) (pick r values) (pick r '[?x ?y ?z])))
        fact (fn [] [(term) (pick r [:a :b]) (term)])
        args (fn [{:keys [arity at]} groups cost] (vec (for [i (range arity)] (if (= i at) cost (groups i)))))
        rule (fn [p first?]
               (let [calls (if first? 0 (inc (r 2)))
                     body (vec (concat (for [i (range calls) :let [q (pick r preds)]] (list* (:name q) (args q (fn [_] (term)) (symbol (str "?c" i)))))
                                       (repeatedly (if first? (inc (r 2)) (r 3)) fact)))
                     head (mixed r '[?x ?y ?z])
                     cost (case (long calls)
                            0 [['?x (pick r [:a :b]) '?w] '[(identity ?w) ?c]]
                            1 (case (r 4)
                                0 [[(list 'identity '?c0) '?c]]
                                1 [[(list step '?c0) '?c]]
                                2 [['?y (pick r [:a :b]) '?w] [(list '- '?w (id 0)) '?v] [(list plus '?c0 '?v) '?c]]
                                3 [[(list step '?c0) '?d] [(list worse '?d (id 9))] [(list step '?d) '?c]])
                            2 (if (= 'min f) ['[(+ ?c0 ?c1) ?s] [(list '- '?s (id 0)) '?c]] '[[(- ?c0 3) ?c]]))
                     body (into body (if (= 0 calls) cost (conj cost [(list worse '?c limit)])))
                     body (if (and (= 2 calls) (= 'max f)) (vec (remove #(and (seq? %) (some #{'?c1} %)) body)) body)
                     bound (set (mapcat clause-vars (remove #(seq? (first %)) body)))]
                 (into [(list* (:name p) (args p head '?c))]
                       (into body (for [v (disj (set (args p head '?c)) '?c) :when (not (bound v))] [v :a (pick r '[?x ?y ?z])])))))]
    {:preds preds
     :folds (into {} (map (fn [p] [(:name p) [(:at p) f]])) preds)
     :rules (vec (for [p preds, i (range (+ 2 (r 2)))] (rule p (zero? i))))}))

(deftest random-minima-in-a-recursion
  (doseq [seed (range #?(:clj 150 :cljs 50))]
    (let [r (random seed) facts (facts r) {:keys [preds folds rules] :as program} (program-with-costs r)
          rels (fold-rows (closure facts rules (zipmap (map :name preds) (repeat #{})) nil) folds)]
      (check-calls r (database facts)
                   (update program :rules (fn [rules] (mapv (fn [[head & body]] (into [head] (mixed r body))) (with-aggregates folds rules))))
                   rels {:seed seed :facts facts}))))

(def ^:private roads
  (d/db-with (db/empty-db {:to {:db/valueType :db.type/ref}})
             (for [[a b w] [[1 2 7] [1 3 1] [3 2 2] [2 4 1] [4 1 1] [3 4 10]]] {:from (id a) :to (id b) :km w})))

(def ^:private distances
  '[[(road ?a ?b ?km) [?e :from ?a] [?e :to ?b] [?e :km ?km]]
    [(dist ?a ?b (min ?km)) (road ?a ?b ?km)]
    [(dist ?a ?b (min ?km)) (dist ?a ?x ?so-far) (road ?x ?b ?more) [(+ ?so-far ?more) ?km]]])

;; In a query, by both engines: rules that call others, and the rest of the query.
;; Found by such programs: a question with a value that is still being aggregated.
(deftest a-minimum-that-questions-compare
  (let [db (database {:a #{[17592186050001 17592186050002] [17592186050003 17592186050002] [17592186050004 17592186050001] [17592186050002 17592186050005] [17592186050005 17592186050005]} :b #{[17592186050002 17592186050003] [17592186050002 17592186050004] [17592186050005 17592186050001] [17592186050001 17592186050004] [17592186050006 17592186050002]}})
        rules '[[(m (min ?w) ?x) [?x :b ?w] [?w :a ?y]]
                [(p ?y ?x ?z) [?y :a ?x] (m ?z ?w) [?x :b ?w]]
                [(p ?w ?x ?y) [(< ?y ?y)] [?x :a ?z] (m ?z ?w) [?y :b ?w]]
                [(p ?w ?z ?y) [?y :a ?x] (p 17592186050006 ?x ?z) (m 17592186050002 ?w)]]
        all (set (map vec (fixpoint/solve db rules '(p ?a ?b ?c) {:resolve-fn functions})))]
    (doseq [seeds [[[17592186050005 17592186050005] [17592186050005 17592186050006] [17592186050004 17592186050004]] (for [c values, a values] [c a])]]
      (is (= (set (for [[a b c] all :when (and (= a b) (some #{[c a]} seeds))] [a c]))
             (set (map vec (fixpoint/solve db rules '(p ?a ?a ?c) {:seeds [['[?c ?a] seeds]] :resolve-fn functions}))))))))

(deftest random-queries-with-aggregates
  (doseq [seed (range 2000 #?(:clj 2080 :cljs 2030))]
    (let [r (random seed) facts (facts r) {:keys [layers rules] :as program} (program r)
          folds (aggregated r program)
          rels (reduce (fn [rels layer]
                         (-> (closure facts (filter #((set layer) (ffirst %)) rules) (merge (zipmap layer (repeat #{})) rels) nil)
                             (fold-rows (select-keys folds layer))))
                       {} layers)
          db (database facts) rules (with-aggregates folds rules)]
      (dotimes [_ 3]
        (let [{:keys [goal vars] :as call} (dissoc (call r program) :seeds) want (expected rels call)]
          (when (seq vars)
            (doseq [relational? [false true]]
              (binding [q/*disable-planner* relational? q/*query-result-cache?* false]
                (let [got (set (map vec (d/q {:query (vec (concat [:find] vars [:in '$ '% :where] [goal])) :args [db rules]})))]
                  (is (= want got) (pr-str {:seed seed :relational? relational? :rules rules :goal goal :facts facts})))))))))))

(deftest a-count-that-is-asked-for-by-counts
  (let [db (d/db-with (db/empty-db {:a {:db/cardinality :db.cardinality/many} :b {:db/cardinality :db.cardinality/many}})
                      [{:n 1 :a [1]} {:n 2 :a [1] :b [2]} {:n 3 :a [1 2]} {:n 4 :a [7] :b [8 9]}])
        solve (fn [rules goal] (set (map vec (fixpoint/solve db (into '[[(q ?w (count ?y)) [?e :n ?w] [?e :a ?y]] [(q ?w (count ?y)) [?e :n ?w] [?e :b ?y]]] rules) goal {}))))]
    (testing "of the same group"
      (is (= #{[1] [2]} (solve '[[(p ?y) [?e :n ?w] [?e :b 2] (q ?w ?y) (q ?w ?x)] [(p ?z) (q ?z ?z)]] '(p ?g))))
      (is (= 1 (count (solve '[[(p ?y) [?e :n ?w] [?e :b 2] (q ?w ?y) (q ?w ?x)] [(p ?z) (q ?z ?z)]] '(p 2))))))
    (testing "of another group"
      (is (= #{[2]} (solve '[[(p ?x ?n) (q ?x ?m) (q ?m ?n)]] '(p 3 ?n))))
      (is (= #{[1]} (solve '[[(p ?x ?n) (q ?x ?m) (q ?m ?n)]] '(p 1 ?n)))))))

(deftest aggregates-in-rule-heads
  ;; the relational engine leaves these rules to the same evaluation
  (doseq [relational? [false true]]
    (binding [q/*disable-planner* relational? q/*query-result-cache?* false]
      (testing "a minimum inside of the recursion"
        (doseq [[query args want]
                '[[[:find ?b ?km :in $ % :where (dist 17592186050001 ?b ?km)] [] #{[1 5] [2 3] [3 1] [4 4]}]
                  [[:find ?a ?km :in $ % ?b :where (dist ?a ?b ?km)] [17592186050002] #{[1 3] [2 5] [3 2] [4 4]}]
                  [[:find ?a ?b ?km :in $ % [?a ...] :where (dist ?a ?b ?km) [(< ?km 3)]] [[17592186050001 17592186050002]] #{[1 3 1] [2 4 1] [2 1 2]}]
                  [[:find ?a ?b :in $ % :where (dist ?a ?b 2)] [] #{[2 1] [3 2] [4 3]}]
                  [[:find ?a ?b :in $ % :where [?a :from] [?a :from ?x] (dist ?x ?b ?km) (not (dist ?x ?b 5)) [(< 4 ?km)]] [] #{}]]]
          (is (= want (small (apply d/q query roads distances args))) (pr-str query))))
      (testing "what a best row carries along"
        (is (= #{[1 5 4] [2 3 3] [3 1 1] [4 4 2]}
               (small (d/q '[:find ?b ?km ?before :in $ % :where (way 17592186050001 ?b ?t) [(identity ?t) [?km ?before]]] roads
                           (conj (vec (take 1 distances))
                                 '[(way ?a ?b (min ?t)) (road ?a ?b ?km) [(vector ?km ?a) ?t]]
                                 '[(way ?a ?b (min ?t)) (way ?a ?x ?s) [(identity ?s) [?so-far _]] (road ?x ?b ?more)
                                   [(+ ?so-far ?more) ?km] [(vector ?km ?x) ?t]]))))))
      (testing "a call from another rule, with rows of a collection, with statistics"
        (let [rules '[[(targets ?a (count ?b)) [?a :to ?b]] [(h ?a ?n) (targets ?a ?n)]]
              query '[:find ?a ?n :in $ % :where (h ?a ?n)]
              db (d/db-with (db/empty-db {:to {:db/cardinality :db.cardinality/many}}) [{:db/id 17592186050001 :to [17592186050002 17592186050003]} {:db/id 17592186050002 :to [17592186050004]}])]
          (is (= #{[1 2] [2 1]} (small (d/q query db rules))))
          (is (= #{[1 2] [2 1]} (d/q query [[1 :to 2] [1 :to 3] [2 :to 4]] rules)))
          (is (= #{[1 2] [2 1]} (small (:ret (d/q {:query query :args [db rules] :stats? true})))))))
      (testing "names of entities where entities are aggregated"
        (let [db (d/db-with (db/empty-db {:of {:db/valueType :db.type/ref}}) [{:db/id 17592186050001 :x 1} {:db/id 17592186050010 :db/ident :home :of 17592186050001} {:db/id 17592186050009 :of 17592186050001}])
              rules '[[(top ?x (max ?e)) [?e :of ?x]] [(g ?x) (top ?x :home)] [(g ?x) (g ?x) [?x :x 1]]]]
          (is (= #{[17592186050001]} (d/q '[:find ?x :in $ % :where (top ?x :home)] db rules)))
          (is (= #{[17592186050001]} (d/q '[:find ?x :in $ % :where (g ?x)] db rules)))
          (is (= #{} (d/q '[:find ?x :in $ % :where (top ?x [:db/ident :home]) (not [?x :x 1])] db rules)))))
      (testing "in a recursion that it does not depend on, also with declared inputs"
        (let [db (d/db-with (db/empty-db) (for [[c p] [[2 1] [3 1] [4 2] [5 2] [6 2] [7 3]]] {:db/id (id c) :parent p}))]
          (doseq [[head child] '[[(kids ?p (count ?c)) (child ?p ?c)] [(kids [?p] (count ?c)) (child ?p ?c)] [(kids ?p (count ?c)) (child [?p] ?c)]]]
            (is (= #{[1 2] [2 3] [3 1]}
                   (d/q '[:find ?a ?n :in $ % :where (h ?a ?n)] db
                        [[child '[?c :parent ?p]] [head '(child ?p ?c)]
                         '[(h ?a ?n) (kids 1 ?n) [(identity 1) ?a]] '[(h ?n ?m) (h ?a ?n) (kids ?n ?m)]]))
                (pr-str head child)))))
      (testing "with a constant for what a body computes"
        (let [rules '[[(decades ?d (count ?p)) [?p :age ?age] [(quot ?age 10) ?d]] [(thirties ?n) (decades 3 ?n)]
                      [(same ?a ?b (count ?p)) [?p :age ?age] [(quot ?age 10) ?a] [(quot ?age 10) ?b]]]
              people [[1 :age 31] [2 :age 35] [3 :age 42]]]
          (doseq [call '[(decades 3 ?n) (thirties ?n) (same 3 3 ?n)]]
            (is (= #{[2]} (d/q (conj '[:find ?n :in $ % :where] call) people rules)) (pr-str call)))
          (is (= #{} (d/q '[:find ?n :in $ % :where (same 3 4 ?n)] people rules)))))
      (testing "others over complete rows, also of another aggregate"
        (let [rules (into distances '[[(roads ?a (count ?b)) (road ?a ?b _)]
                                      [(length (sum ?km)) (road _ _ ?km)]
                                      [(far ?a (max ?km)) (dist ?a _ ?km)]
                                      [(ends ?a (distinct ?b)) (road ?a ?b _)] [(ends ?b (distinct ?a)) (road ?a ?b _)]
                                      [(widest (max ?km)) (far _ ?km)]])]
          (is (= #{[1 2] [2 1] [3 2] [4 1]} (small (d/q '[:find ?a ?n :in $ % :where (roads ?a ?n)] roads rules))))
          (is (= #{[17592186050001 2]} (d/q '[:find ?a ?n :in $ % ?n :where (roads ?a ?n) (not (roads ?a 1)) [(< ?a 17592186050003)]] roads rules 2)))
          (is (= #{[20]} (d/q '[:find ?n :in $ % :where (length ?n)] roads rules))
              "a rule has each row once, and two roads have 1 km")
          (is (= #{[17592186050001 #{17592186050002 17592186050003 17592186050004}]} (d/q '[:find ?a ?bs :in $ % ?a :where (ends ?a ?bs)] roads rules 17592186050001)))
          (is (= #{[5]} (d/q '[:find ?km :in $ % :where (widest ?km)] roads rules))))))))

(deftest aggregates-that-need-their-final-value
  (doseq [[error rules] '{:query/unstratified-aggregate
                          [[[(c ?x (count ?y)) (road ?x ?y _)] [(c ?x (count ?y)) (c ?y ?x)]]
                           ;; what is subtracted from gets better as the value gets worse
                           [[(c ?x (min ?y)) (road ?x _ ?y)] [(c ?x (min ?y)) (c ?z ?d) (road ?z ?x _) [(- 10 ?d) ?y]]]
                           [[(c ?x (min ?y)) (road ?x _ ?y)] [(c ?x (min ?y)) (c ?z ?d) (road ?z ?x _) [(- ?d) ?y]]]
                           [[(c ?x (min ?y)) (road ?x _ ?y)] [(c ?x (min ?y)) (c ?z ?d) (road ?z ?x _) [(* -1 ?d) ?y]]]
                           ;; a test that a better value may fail, or another kind of aggregate
                           [[(c ?x (min ?y)) (road ?x _ ?y)] [(c ?x (min ?y)) (c ?z ?y) (road ?z ?x _) [(< 3 ?y)]]]
                           [[(c ?x (min ?y)) (road ?x _ ?y)] [(c ?x (min ?y)) (m ?x ?y)] [(m ?x (max ?y)) (c ?z ?y) (road ?z ?x _)]]
                           ;; compared for equality
                           [[(c ?x (min ?y)) (road ?x _ ?y)] [(c ?x (min ?y)) (c ?z ?y) (road ?z ?x ?y)]]
                           [[(c ?x (min ?y)) (road ?x _ ?y)] [(c ?x (min ?y)) (c ?z 3) (road ?z ?x ?y)]]
                           ;; kept by a rule without the aggregate
                           [[(c ?x (min ?y)) (road ?x _ ?y)] [(c ?x (min ?y)) (h ?x ?y)] [(h ?x ?y) (c ?z ?y) (road ?z ?x _)]]
                           ;; the first element of a better vector, if one may be shorter,
                           ;; and all elements of any
                           [[(w ?x (min ?t)) (road ?x _ ?y) [(vector ?y) ?t]] [(w ?x (min ?t)) (c ?z ?y) (road ?z ?x _) [(vector ?y ?z) ?t]]
                            [(c ?x (min ?y)) (w ?x ?t) [(identity ?t) [?y]]]]
                           [[(w ?x (min ?t)) (road ?x _ ?y) [(vector ?y 0) ?t]] [(w ?x (min ?t)) (c ?z ?y) (road ?z ?x _) [(vector ?y ?z) ?t]]
                            [(c ?x (min ?y)) (w ?x ?t) [(identity ?t) [?y ...]]]]]
                          :query/unstratified-negation
                          [[[(c ?x (min ?y)) (road ?x _ ?y) (not (c ?y ?x))]]
                           [[(win ?x) (road ?x ?y _) (not (win ?y))] [(c ?x (count ?y)) (road ?x ?y _) (win ?x)]]]
                          :query/rules
                          [[[(c ?x (biggest ?y)) (road ?x _ ?y)]]
                           [[(c (min ?x) (max ?y)) (road ?x _ ?y)]]
                           [[(c [?x (min ?y)]) (road ?x _ ?y)]]
                           [[(c ?x (min 2 ?y)) (road ?x _ ?y)]]
                           [[(c ?x (min ?y)) (road ?x _ ?y)] [(c ?x (max ?y)) (road _ ?x ?y)]]
                           [[(c ?x (min ?y)) (road ?x _ ?y)] [(c ?x ?y) (road _ ?x ?y)]]]}
          rs rules]
    (is (= error (try (d/q '[:find ?x ?y :in $ % :where (c ?x ?y)] roads (into distances rs))
                      (catch #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) e (:error (ex-data e)))))
        (pr-str rs)))
  (testing "the same with vectors of one length"
    (is (= #{[1 1] [2 1] [3 1] [4 1]}
           (small (d/q '[:find ?x ?y :in $ % :where (c ?x ?y)] roads
                       (into distances '[[(w ?x (min ?t)) (road ?x _ ?y) [(vector ?y 0) ?t]] [(w ?x (min ?t)) (c ?z ?y) (road ?z ?x _) [(vector ?y ?z) ?t]]
                                         [(c ?x (min ?y)) (w ?x ?t) [(identity ?t) [?y _]]]]))))))
  (testing "beside rules that depend on their own negation"
    (let [db (d/db-with (db/empty-db) [[:db/add 17592186050001 :move 17592186050002] [:db/add 17592186050002 :move 17592186050003] [:db/add 17592186050003 :move 17592186050004]])]
      (is (= #{[17592186050001 1] [17592186050003 1]}
             (d/q '[:find ?a ?n :in $ % :where (both ?a ?n)] db
                  '[[(win ?a) [?a :move ?b] (not (win ?b))]
                    [(moves ?a (count ?b)) [?a :move ?b]]
                    [(both ?a ?n) (win ?a) (moves ?a ?n)]])))))
  (testing "what cannot be evaluated is named"
    (is (thrown-with-msg? #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) #"equal values that differ.*1.00M"
                          #?(:clj (d/q '[:find ?a ?n :in $ % :where (h ?a ?n)] (d/db-with (db/empty-db) [[:db/add 17592186050001 :v 1.0M] [:db/add 17592186050002 :v 1.00M]])
                                       '[[(h ?a (max ?b)) [?a :v ?b]]])
                             :cljs (throw (ex-info "equal values that differ, 1.00M" {})))))))

;; A better value replaces another one, so a rule reads each distance about once.
(deftest a-recursion-keeps-only-the-best
  (let [n 60
        db (d/db-with (db/empty-db {:to {:db/valueType :db.type/ref}})
                      (for [i (range 1 n) j [1 2 3] :when (<= (+ i j) n)] {:from (id i) :to (id (+ i j)) :km (* j j)}))]
    (binding [fixpoint/*trace* (atom nil) q/*query-result-cache?* false]
      (is (= (dec n) (d/q '[:find ?km . :in $ % ?b :where (dist 17592186050001 ?b ?km)] db distances (id n))))
      (is (every? (fn [[_ n]] (<= n 200)) (vals (:rows @fixpoint/*trace*))) (pr-str @fixpoint/*trace*)))))

;; ------------------------------------------------------------- through d/q

(defn- chains
  "`n` chains of `k` steps, as a rule of two patterns has to follow them."
  [n k]
  (d/db-with (db/empty-db {:uses {:db/cardinality :db.cardinality/many :db/index true}
                           :defines {:db/cardinality :db.cardinality/many :db/index true}})
             (for [c (range n) i (range k)] {:uses [(str c "/" i)] :defines [(str c "/" (inc i))]})))

(def ^:private forward
  '[[(reach ?v ?f) [?f :uses ?v]]
    [(reach ?v ?f) [?m :uses ?v] [?m :defines ?w] (reach ?w ?f)]])
(def ^:private backward
  '[[(reach ?v ?f) [?f :uses ?v]]
    [(reach ?v ?f) (reach ?v ?m) [?m :defines ?w] [?f :uses ?w]]])

(deftest a-call-reads-what-it-needs
  (let [db (chains 200 20)]
    (doseq [rules [forward backward]
            [query arg answers]
            [['[:find ?f :in $ % ?v :where (reach ?v ?f)] "3/5" 15]
             ['[:find ?f :in $ % ?d :where [?e :defines ?d] [?e :uses ?v] (reach ?v ?f)] "3/5" 16]
             ['[:find ?v ?f :in $ % [?v ...] :where (reach ?v ?f)] ["3/5" "4/5"] 30]
             ['[:find ?v :in $ % ?d :where [?f :defines ?d] (reach ?v ?f)] "3/5" 5]]]
      (binding [fixpoint/*trace* (atom nil) q/*query-result-cache?* false]
        (is (= answers (count (d/q query db rules arg))))
        (testing "by key, not by loading the attributes"
          (is (every? (comp false? first val) (:attributes @fixpoint/*trace*)) (pr-str query @fixpoint/*trace*)))))))

;; The recursion passes the known argument on, and reads through other rules that
;; cannot be put in their place. Their order in the text must not matter.
(deftest rules-within-a-recursion-are-asked-for-what-it-found
  (let [db (chains 200 20)
        helpers '[[(user ?f ?v) [?f :uses ?v]] [(user ?f ?v) [?f :mentions ?v]]
                  [(maker ?f ?v) [?f :defines ?v]] [(maker ?f ?v) [?f :declares ?v]]]]
    (doseq [step '[[(user ?f ?w) (maker ?m ?w) (reach ?v ?m)]
                   [(maker ?m ?w) (user ?f ?w) (reach ?v ?m)]
                   [(reach ?v ?m) (user ?f ?w) (maker ?m ?w)]]]
      (binding [fixpoint/*trace* (atom nil) q/*query-result-cache?* false]
        (is (= 15 (count (d/q '[:find ?f :in $ % ?v :where (reach ?v ?f)] db
                              (conj helpers '[(reach ?v ?f) (user ?f ?v)] (into '[(reach ?v ?f)] step))
                              "3/5"))))
        (is (every? (fn [[_ n]] (<= n 20)) (vals (:rows @fixpoint/*trace*))) (pr-str step @fixpoint/*trace*))
        (is (every? (fn [[all? n]] (or (not all?) (zero? n))) (vals (:attributes @fixpoint/*trace*)))
            (pr-str step @fixpoint/*trace*))))))

;; From one user of a name to the ref that it is at, or from the ref to all that
;; is there. The first step alone favours the ref.
(deftest joins-are-ordered-by-all-their-steps
  (let [atoms '[{:op :db :a :ref :args [?file ?ref]} {:op :db :a :forms :args [?file ?form]}
                {:op :db :a :uses :args [?form ?name]} {:op :test :f = :args [?file ?file]}]
        rows {[:ref '#{?ref}] 700, [:ref '#{?file ?ref}] 0.5, [:forms '#{?file}] 20, [:forms '#{?form}] 1
              [:forms '#{?file ?form}] 0.5, [:uses '#{?name}] 3000, [:uses '#{?form ?name}] 0.5}
        order (fn [rows]
                (map (some-fn :a :op)
                     (#'fixpoint/join-order atoms '#{?name ?ref}
                                            (fn [{:keys [op a args]} bound _]
                                              (if (= :test op)
                                                (when (every? bound args) -2)
                                                (rows [a (set (filter bound args))] 1000000))))))]
    (is (= [:uses :forms :test :ref] (order rows)))
    (is (= [:ref :test :forms :uses] (order (assoc rows [:uses '#{?name}] 300000))))))

;; What a rule body finds first is not always worth asking the other rules for.
(deftest demand-stays-below-what-it-saves
  (let [rows (fn [db rules goal n]
               (binding [fixpoint/*trace* (atom nil)]
                 (is (= n (count (fixpoint/solve db rules goal {}))))
                 (transduce (map second) + (vals (:rows @fixpoint/*trace*)))))
        many (fn [& attrs] (zipmap attrs (repeat {:db/cardinality :db.cardinality/many})))]
    (testing "pairs of a module are more than the calls"
      (let [db (d/db-with (db/empty-db (many :calls))
                          (for [i (range 1 301)]
                            (cond-> {:db/id (id i) :kind (if (even? i) :defn :defmacro) :module 1}
                              (pos? (mod i 10)) (assoc :calls (id (inc i))))))]
        (is (> 5000 (rows db '[[(in ?f ?m) [?f :kind :defn] [?f :module ?m]]
                               [(in ?f ?m) [?f :kind :defmacro] [?f :module ?m]]
                               [(reach ?f ?g) [?f :calls ?g]]
                               [(reach ?f ?g) [?f :calls ?h] (reach ?h ?g)]
                               [(same ?f ?g) (in ?f ?m) (in ?g ?m) (reach ?f ?g)]]
                          '(same ?x ?y) 1350)))))
    (testing "a recursion through another rule starts from what is known"
      (let [db (d/db-with (db/empty-db (many :edge :alias))
                          (concat (for [i (range 1 300)] {:db/id (id i) :edge (id (inc i))})
                                  [{:db/id 17592186050295 :kind :root} {:db/id 17592186050300 :alias 17592186050295}]))]
        (is (> 100 (rows db '[[(p ?x ?y) [?x :kind :root] (q ?x ?y)]
                              [(q ?x ?y) [?x :edge ?y]]
                              [(q ?x ?y) [?x :edge ?z] (q ?z ?y)]
                              [(q ?x ?y) [?x :alias ?z] (p ?z ?y)]]
                         '(p ?x ?y) 5)))))
    (testing "so does one that calls itself"
      (let [db (d/db-with (db/empty-db (many :edge :next))
                          (concat (for [i (range 1 300)] {:db/id (id i) :edge (id (inc i))})
                                  [{:db/id 17592186050295 :kind :root} {:db/id 17592186050300 :next 17592186050007}]))]
        (is (> 1000 (rows db '[[(reach ?x ?y) [?x :edge ?y]]
                               [(reach ?x ?y) [?x :edge ?z] (reach ?z ?y)]
                               [(p ?x ?y) [?x :next ?y]]
                               [(p ?x ?y) [?x :kind :root] (reach ?x ?z) (p ?z ?y)]]
                          '(p ?x ?y) 2)))))
    (testing "pairs that an asked rule asks for in turn"
      (let [db (d/db-with (db/empty-db (many :edge :calls))
                          (for [i (range 1 300)] (cond-> {:db/id (id i) :edge (id (inc i)) :kind (if (even? i) :defn :macro)} (pos? (mod i 10)) (assoc :calls (id (inc i))))))]
        (is (> 5000 (rows db '[[(reach ?x ?y) [?x :calls ?y]]
                               [(reach ?x ?y) [?x :calls ?z] (reach ?z ?y)]
                               [(p ?x ?y) [?y :kind :defn] (reach ?x ?y)]
                               [(p ?x ?y) [?y :kind :macro] (reach ?x ?y)]
                               [(s ?x ?y) [?x :edge ?y]]
                               [(s ?x ?y) (s ?x ?z) [?z :edge ?y]]
                               [(s ?x ?y) (s ?x ?z) (p ?z ?y)]]
                          '(s 17592186050001 ?y) 299)))))
    (testing "a circle through a negation"
      (let [db (d/db-with (db/empty-db (many :edge :a :b))
                          (concat (for [i (range 1 300)] {:db/id (id i) :edge (id (inc i)) :a (id (inc i))})
                                  [{:db/id 17592186050003 :kind :x} {:db/id 17592186050290 :kind :root}]))]
        (is (> 1000 (rows db '[[(reach ?x ?y) [?x :edge ?y]]
                               [(reach ?x ?y) [?x :edge ?z] (reach ?z ?y)]
                               [(p ?x ?y) [?x :a ?y]]
                               [(p ?x ?y) [?x :b ?y]]
                               [(q ?y) [?z :kind :x] (p ?z ?y)]
                               [(s ?y) [?r :kind :root] (reach ?r ?y)]
                               [(s ?y) (s ?z) (p ?z ?y) (not (q ?y))]]
                          '(s ?y) 10)))))))

;; Values that demand computes need not end where the rows do.
(def ^:private heap
  "What is at a place, where objects have fields, as in a points-to analysis."
  '[[(at ?n ?o) [?n :new ?o]]
    [(at ?n ?o) [?n :assign ?m] (at ?m ?o)]
    [(at ?n ?v) [?n :base ?b] [?n :field ?f] (at ?b ?o) (has ?o ?f ?v)]
    [(has ?o ?f ?v) [?s :to ?b] [?s :name ?f] [?s :value ?n] (at ?b ?o) (at ?n ?v)]])

(deftest questions-cost-no-more-than-all-answers
  (testing "of more than two ways to ask, one that another one answers is left out"
    (let [ways (fn [rules goal]
                 (let [{:keys [adorned]} (program/rewrite (group-by ffirst rules) {:op :rule :name (first goal) :args (mapv program/term (rest goal))})]
                   (into (sorted-set) (map (fn [[p known]] (symbol (str p "/" (apply str (map #(if % "b" "f") known)))))) (vals adorned))))
          other '[[(same ?m ?n) (at ?m ?o) (at ?n ?o) [?n :kind ?k]] [(same ?m ?n) (same ?m ?x) [?x :next ?n]]]]
      (is (= '#{at/bf at/bb has/bbf has/bbb} (ways heap '(at 1 2))))
      (is (= '#{at/bf at/fb has/bbf has/ffb} (into #{} (remove #(re-find #"^same" (str %))) (ways (into other heap) '(same 1 ?n)))))))
  (testing "a full run that is done first answers, or the questions do"
    (let [db (d/db-with (db/empty-db) (for [i (range 1 2001)] (cond-> {:db/id (id i) :new (+ 5000 i)} (not= 7 i) (assoc :assign (id (inc (mod i 2000)))))))
          asked? (fn [goal want]
                   (binding [fixpoint/*trace* (atom nil) fixpoint/*full-after* [0 0]]
                     (let [first? (fn [o] (if (= 5007 o) true (throw (ex-info "not asked for" {}))))]
                       (is (= want (count (fixpoint/solve db (conj heap '[(first-at ?n ?o) (at ?n ?o) [(first? ?o)]]) goal {:resolve-fn {'first? first?}})))))
                     (boolean (some #(re-find #"^ask-" (str %)) (keys (:rows @fixpoint/*trace*))))))]
      (is (asked? '(at 17592186050007 ?o) 1) "one row, and all others are far away")
      (is (asked? '(first-at 17592186050007 ?o) 1) "a full run that fails is of no use"))))

(deftest a-full-run-does-not-get-in-the-way
  ;; Two entities up and down a chain. The full run also pairs all of one kind,
  ;; a single step of n * n rows.
  (let [depth 300 n 6000
        db (d/db-with (db/empty-db) (concat (for [i (range 1 depth)] {:db/id (id i) :up (id (inc i)) :down (id (inc i))}) [{:db/id (id depth) :flat 7}]
                                            (for [i (range n)] {:db/id (id (+ 100000 i)) :kind "k"})))
        rules '[[(sg ?x ?y) [?x :flat ?f] [?y :flat ?f]]
                [(sg ?x ?y) [?x :up ?u] (sg ?u ?v) [?y :down ?v]]
                [(sg ?x ?y) [?x :kind ?k] [?y :kind ?k]]]]
    (doseq [after [[0 0] [1e6 0]]]
      (binding [fixpoint/*full-after* after fixpoint/*trace* (atom nil)]
        (is (= [[17592186050001]] (map vec (fixpoint/solve db rules '(sg 17592186050001 ?y) {}))))
        (is (some #(re-find #"^ask-" (str %)) (keys (:rows @fixpoint/*trace*))) "the questions are done first")
        (testing "nor does its size count"
          (binding [resource/*max-intermediate-slots* 200000]
            (is (= [[17592186050001]] (map vec (fixpoint/solve db rules '(sg 17592186050001 ?y) {})))))
          (binding [resource/*max-intermediate-slots* 500]
            (is (thrown? #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) (fixpoint/solve db rules '(sg 17592186050001 ?y) {})))))
        (testing "and both are stopped"
          (let [left (atom 20)]
            (is (thrown-with-msg? #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) #"enough"
                                  (fixpoint/solve db rules '(sg 17592186050001 ?y) {:stop #(when (neg? (swap! left dec)) (throw (ex-info "enough" {})))})))))))))

(deftest a-constant-that-many-facts-have-does-not-begin-a-rule
  ;; To go through all that are flagged for each new row would take n * n steps.
  ;; The run asks whether to stop every 65,536 steps, and a few times a round.
  (let [n 3000
        steps (atom 0)
        rules '[[(walk ?x) [?x :start _]]
                [(walk ?y) (walk ?x) [?y :flag true] [?x :step ?y]]]]
    (doseq [cardinality [:db.cardinality/one :db.cardinality/many]
            :let [db (d/db-with (db/empty-db {:step {:db/cardinality cardinality}})
                                (for [i (range 1 (inc n))] {:db/id (id i) :start i :flag true :step (id (inc (mod i n)))}))]]
      (reset! steps 0)
      (is (= n (count (fixpoint/solve db rules '(walk ?x) {:stop (fn [] (swap! steps inc))}))))
      (is (> 60 @steps) (str cardinality)))))

(deftest a-rule-is-not-split-into-parts-without-a-connection
  ;; `?f` is only connected to the rest by the recursive call. All pairs of flags and
  ;; links would be 1,200,000 rows.
  (let [n 1200
        db (d/db-with (db/empty-db) (concat (for [i (range 1 (inc n))] {:db/id (id i) :flag true :over (id (inc i))})
                                            [{:db/id (id (+ n 1)) :key 17592186050007 :value :x}]))
        rules '[[(has ?o ?f ?v) [?o :key ?f] [?o :value ?v]]
                [(has ?o ?f ?v) [?f :flag true] [?o :over ?m] (not [?o :without ?f]) (has ?m ?f ?v)]]]
    (binding [resource/*max-intermediate-slots* 200000]
      (is (= (inc n) (count (fixpoint/solve db rules '(has ?o ?f ?v) {})))))))

(deftest a-split-derives-parts-before-what-calls-them
  ;; three groups of two records, which makes nine parts: more than a small map keeps in order
  (let [n 25 labels 20
        link (fn [from to] (for [i (range 1 n)] {from i to (inc i)}))
        db (d/db-with (db/empty-db {:label {:db/cardinality :db.cardinality/many}})
                      (concat [{:db/id 17592186050001 :a0 1 :b0 1 :c0 1 :label (vec (range labels))}]
                              (link :afrom :ato) (link :xfrom :xto) (link :bfrom :bto) (link :yfrom :yto) (link :cfrom :cto) (link :zfrom :zto)))
        rules '[[(p ?a ?b ?c ?h) [?s :a0 ?a] [?s :b0 ?b] [?s :c0 ?c] [?s :label ?h]]
                [(p ?a ?b ?c ?h) (p ?a2 ?b2 ?c2 ?h)
                 [?e1 :afrom ?a2] [?e1 :ato ?a1] [?e2 :xfrom ?a1] [?e2 :xto ?a]
                 [?e3 :bfrom ?b2] [?e3 :bto ?b1] [?e4 :yfrom ?b1] [?e4 :yto ?b]
                 [?e5 :cfrom ?c2] [?e5 :cto ?c1] [?e6 :zfrom ?c1] [?e6 :zto ?c]]]
        want (set (for [i (range 1 (inc n) 2) h (range labels)] [i i i h]))]
    (binding [fixpoint/*trace* (atom nil)]
      (is (= want (set (map vec (fixpoint/solve db rules '(p ?a ?b ?c ?h) {})))))
      ;; On Node the sizes of facts that were not read are not known, which puts it off.
      #?(:clj (is (pos? (:split @fixpoint/*trace*)))))))

(deftest a-split-rule-without-the-rule-it-negates
  (let [db (d/db-with (db/empty-db {:g {:db/cardinality :db.cardinality/many}})
                      (for [i (range 1 60)] (cond-> {:db/id (id i) :e (id (inc i)) :g [i (+ i 100)]} (#{1 59} i) (assoc :f true))))
        want (set (for [x (range 1 60) h (range (inc x) 61)] [(id x) (id h)]))]
    (doseq [negated '[(dead ?x ?c) (dead 1 2)]]
      (is (= want (set (map vec (fixpoint/solve db ['[(dead ?x ?z) (dead ?x ?z)]
                                                    '[(p ?x ?h) [?x :e ?h]]
                                                    ['(p ?x ?h) '[?x :e ?y] '[?x :g ?u] '[?c :f true] (list 'not negated) '(p ?y ?h)]]
                                                '(p ?x ?h) {}))))))))

(deftest a-question-about-everything-is-not-asked-for-long
  ;; Seeds for all nodes: the run that asks nothing has less to do.
  (let [n 1500
        db (d/db-with (db/empty-db) (for [i (range 1 (inc n))] {:db/id (id i) :next (id (if (zero? (mod i 30)) (- i 29) (inc i)))}))
        rules '[[(reach ?x ?y) [?x :next ?y]] [(reach ?x ?y) [?x :next ?z] (reach ?z ?y)]]
        rows (mapv (comp vector id) (range 1 (inc n)))
        want (set (map vec (fixpoint/solve db rules '(reach ?x ?y) {})))]
    (doseq [after [[0 0] [1e6 0] [##Inf 0]]]
      (binding [fixpoint/*full-after* after]
        (is (= want (set (map vec (fixpoint/solve db rules '(reach ?x ?y) {:seeds [['[?x] rows]]})))))))))

(defn- next-number [v] (if (number? v) (inc v) (throw (ex-info "not a number" {:value v}))))

(deftest a-function-gets-only-what-the-rules-let-through
  (let [db (d/db-with (db/empty-db)
                      (concat (for [i (range 1 60)] {:db/id (id i) :kind "number" :value i :next (id (inc i))})
                              (for [i (range 60 63)] {:db/id (id i) :kind "text" :value "x"})))
        reach '[[(reach ?x ?y) [?x :next ?y]] [(reach ?x ?y) [?x :next ?z] (reach ?z ?y)]]
        solve (fn [rules call]
                (binding [fixpoint/*trace* (atom nil)]
                  [(count (fixpoint/solve db (into reach rules) call {:resolve-fn {'f next-number 'fs (fn [v] (map next-number [v v])) 'odd? odd?}}))
                   (:as-written? @fixpoint/*trace*)]))]
    (testing "clauses before the function"
      (is (= [58 false] (solve '[[(p ?x ?y) (reach 17592186050001 ?x) [?x :kind "number"] [?x :value ?v] [(f ?v) ?y]]] '(p ?x ?y))))
      (is (= 59 (first (solve '[[(p ?x ?y) [?x :next ?n] (reach ?x ?z) [?x :value ?v] [(f ?v) ?y]]] '(p ?x ?y))))))
    (testing "what the rule is asked for"
      (doseq [f '[[(f ?v) ?y] [(fs ?v) [?y ...]]]]
        (is (= 10 (first (solve [['(p ?x ?y) '[?x :value ?v] f] '[(p ?x ?y) [?x :next ?z] [?z :kind "number"] (p ?z ?y)]] '(p 17592186050050 ?y)))))
        (is (= [59 true] (solve [['(p ?x ?y) '[?x :value ?v] f] '[(p ?x ?y) [?x :none ?z] (p ?z ?y)] '[(q ?x ?y) [?x :next _] (p ?x ?y)]] '(q ?x ?y))))))
    (testing "a test that ends the recursion is not held back"
      (doseq [body '[[[(dec ?n) ?m] (p ?m ?q) [(f ?q) ?r] [(> ?n 0)]]
                     [[(dec ?n) ?m] [(f ?q) ?r] [(> ?n 0)] (p ?m ?q)]
                     [[(dec ?n) ?m] (p ?m ?q) [(f ?q) ?r] [(t/positive? ?n)]]
                     [[(dec ?n) ?m] [(f ?q) ?r] [(t/positive? ?n)] (p ?m ?q)]]]
        (let [steps (atom 0)]
          (is (thrown-with-msg? #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) #"not a number"
                                (fixpoint/solve db [(into '[(p ?n ?r)] body) '[(p ?n ?r) [(= ?n 0)] [(identity "x") ?r]]] '(p 5 ?r)
                                                {:resolve-fn {'f next-number 'dec dec '> > '= = 'identity identity 't/positive? pos?}
                                                 :stop #(when (< 5000 (swap! steps inc)) (throw (ex-info "does not end" {})))}))))))
    (testing "where no clause helps, the function's own exception comes out"
      (is (= {:value "x"} (try (solve '[[(p ?x ?y) [?x :value ?v] [(f ?v) ?y]] [(p ?x ?y) [?x :next ?z] (p ?z ?y)]] '(p ?x ?y))
                               (catch #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) e (ex-data e))))))))

(deftest a-range-is-read-from-the-index
  (let [n 5000
        db (d/db-with (db/empty-db [{:db/ident :ts :db/valueType :db.type/double :db/cardinality :db.cardinality/one :db/index true}
                                    {:db/ident :plain :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
                                    {:db/ident :next :db/valueType :db.type/long :db/cardinality :db.cardinality/one}]
                                   {:keep-history? true :schema-flexibility :write})
                      (for [i (range 1 (inc n))] {:db/id (id i) :ts (if (even? i) (double i) (+ i 0.5)) :plain i :next (inc i)}))
        read (fn [db clauses]
               (binding [fixpoint/*trace* (atom nil)]
                 (let [rows (fixpoint/solve db [(into '[(p ?x)] clauses) '[(p ?y) (p ?x) [?x :none ?y]]] '(p ?x)
                                            {:resolve-fn {'< < '<= <= '> > '>= >= 'neg? neg?}})]
                   [(count rows) (reduce + (for [[a [_ size]] (:attributes @fixpoint/*trace*) :when (not= :none a)] size))])))]
    (doseq [[clauses want] '{[[?x :ts ?t] [(< ?t 20)]] 19
                             [[?x :ts ?t] [(> 20 ?t)]] 19
                             [[?x :ts ?t] [(<= ?t 20)]] 20
                             [[?x :ts ?t] [(< 4990.5 ?t)]] 10
                             [[?x :ts ?t] [(> ?t 10)] [(<= ?t 20)]] 10
                             [[?x :ts ?t] [(> ?t 20)] [(< ?t 10)]] 0
                             [[?x :ts ?t] [(< 10 ?t 20)]] 9
                             [[?x :ts ?t] [(>= 20 ?t 10)]] 11
                             [[?x :ts ?t] [(= ?t 20.0)]] 1
                             [[(< ?t 20)] [?x :ts ?t]] 19}]
      (doseq [db [db (d/history db) (d/filter db (fn [_ d] (pos? (:e d))))]]
        (let [[rows facts] (read db clauses)]
          (is (= want rows) (pr-str clauses))
          (is (> 200 facts) (pr-str clauses)))))
    (testing "an attribute without an index, and one with two uses"
      (is (= 19 (first (read db '[[?x :plain ?t] [(< ?t 20)]]))))
      (is (= 19 (first (read db '[[?x :ts ?t] [(< ?t 20)] [?y :ts ?t] [(>= ?t 0)]])))))
    (testing "an index of values of several types is not in the order of <"
      (let [db (d/db-with (db/empty-db {:t {:db/index true}}) [{:db/id 17592186050001 :t "a"} {:db/id 17592186050002 :t 0.1} {:db/id 17592186050003 :t 0} {:db/id 17592186050004 :t 1}])]
        (is (= #{[17592186050002] [17592186050003]} (d/q '[:find ?x :in $ % :where (p ?x)] db '[[(p ?x) [?x :t ?v] [(< ?v 1)]] [(p ?x) [?x :none ?y] (p ?y)]])))))))

(deftest arguments-that-are-equal-but-differ
  #?(:clj
     (let [db (d/db-with (db/empty-db) (for [i (range 1 5)] {:at i :next (inc i) :price (if (= 3 i) 1.00M 1.0M)}))
           reach '[[(reach ?x ?y) [?e :at ?x] [?e :next ?y]] [(reach ?x ?y) [?e :at ?x] [?e :next ?z] (reach ?z ?y)]]]
       (is (= #{["2.0"] ["2.00"]}
              (d/q '[:find ?q :in $ % [?p ...] :where (shown ?p ?q)] db
                   (conj reach '[(shown ?p ?q) (reach 1 ?y) (reach ?y 5) [(str ?p) ?q]]) [2.0M 2.00M])))
       (testing "a count is an Integer, and equal to a Long"
         (is (= #{[3 4]}
                (d/q '[:find ?x ?n :in $ % [?x ...] :where (last-of ?x ?n)] db
                     (conj reach '[(last-of ?x (min ?y)) (reach ?x ?y)]) [3 (int 3)]))))
       (testing "values that the engine does not take leave only the calls inside of the rule to it"
         (is (= #{["1.0"] ["1.00"]}
                (d/q '[:find ?q :in $ % :where (price 1 ?q)] db
                     (conj reach '[(price ?x ?q) (reach ?x ?y) (reach ?y ?z) [?e :at ?z] [?e :price ?p] [(str ?p) ?q]]))))))
     :cljs (is true)))

(deftest collections-that-are-equal-but-differ
  #?(:clj
     (let [db (d/db-with (db/empty-db) (for [i (range 1 5)] {:db/id (id i) :next (id (inc i))}))
           rules '[[(reach ?x ?y) [?x :next ?y]] [(reach ?x ?y) [?x :next ?z] (reach ?z ?y)]
                   [(shown ?v ?r) (reach 17592186050001 ?y) (reach ?y 17592186050005) [(pr-str ?v) ?r]]]]
       (doseq [vs [[[1 2] '(1 2)] [(array-map :a 1 :b 2) (array-map :b 2 :a 1)] [[1 [2.0M]] [1 [2.00M]]]]]
         (is (= (set (map (comp vector pr-str) vs)) (d/q '[:find ?r :in $ % [?v ...] :where (shown ?v ?r)] db rules vs)))))
     :cljs (is true)))

(deftest a-call-with-a-constant-is-a-goal-of-its-own
  ;; a circle with a way into it, and values beside it
  (let [n 400
        db (d/db-with (db/empty-db {:to {:db/cardinality :db.cardinality/many}}) (conj (for [i (range 1 (inc n))] {:db/id (id i) :to (id (inc (mod i n))) :size i}) {:db/id 17592186051000 :to 17592186050001}))
        path '[[(path ?x ?y) [?x :to ?y]] [(path ?x ?y) [?x :to ?z] (path ?z ?y)]]
        run (fn [rule call]
              (binding [fixpoint/*trace* (atom nil)]
                [(count (fixpoint/solve db (conj path rule) call {:resolve-fn {'< <}}))
                 (reduce + (map second (vals (:rows @fixpoint/*trace*))))]))]
    (doseq [[rule call want] '[[[(two ?x ?y) (path ?x ?y) (path ?y ?x)] (two 17592186050001 ?y) 400]
                               [[(two ?x ?y) (path ?x ?y) (path ?y ?x)] (two 17592186051000 ?y) 0]
                               [[(two ?x ?y) (path 17592186051000 ?y) (path ?x 17592186050001) (not (path 17592186051000 ?x))] (two ?x ?y) 400]
                               [[(small ?x ?y) [?x :size ?s] [(< ?s 3)] (path ?x 17592186051000) (path ?x ?y)] (small ?x ?y) 0]]]
      (let [[found derived] (run rule call)]
        (is (= want found) (pr-str rule))
        ;; all pairs are 160,000
        (is (> 8000 derived) (pr-str rule))))
    (testing "which needs another argument from the rule"
      (is (= #{[17592186050001 17592186050003] [17592186050002 17592186050003]}
             (set (map vec (fixpoint/solve db '[[(up ?x ?k ?y) [?x :to ?y] [(< ?k 3)]] [(up ?x ?k ?y) [?x :to ?z] [(< ?k 3)] (up ?z ?k ?y)]
                                                [(r ?k ?y) [?k :size ?s] (up 17592186050001 ?s ?y) [?y :size 3]]]
                                           '(r ?k ?y) {:resolve-fn {'< <}}))))))))

(deftest a-scan-costs-what-it-finds
  (let [n 20000
        db (d/db-with (db/empty-db) (for [i (range 1 (inc n))] (cond-> {:db/id (id i) :key i} (< (- n 3) i) (assoc :flag i))))
        steps (atom 0)
        rows (fixpoint/solve db '[[(r ?x ?k) [?x :key ?k]] [(r ?x ?k) (r _ ?k) [?x :flag _]]] '(r ?x ?k) {:stop #(swap! steps inc)})]
    (is (= (- (* 4 n) 3) (count rows)))
    ;; 3 entities have the flag, among 20,000 others; one call takes thousands of steps
    (is (> 200 @steps))))

(deftest a-recursion-that-a-rule-calls-twice
  (let [db (d/db-with (db/empty-db {:parent {:db/cardinality :db.cardinality/many}}) (for [i (range 2 40)] {:db/id (id i) :parent [(id (quot i 2))]}))
        rules '[[(anc ?x ?y) [?x :parent ?y]] [(anc ?x ?y) [?x :parent ?z] (anc ?z ?y)]
                [(related ?x ?y) (anc ?x ?z) (anc ?y ?z) [(not= ?x ?y)]]
                [(either ?x ?y) (related ?x ?y)] [(either ?x ?y) (anc ?x ?y)]
                [(leaf ?x) [?x :parent] (not [_ :parent ?x])]
                [(top ?x ?y) (leaf ?x) (anc ?x ?y)]]]
    (doseq [[goal want] '[[(related 17592186050004 ?y) 37] [(either 17592186050004 ?y) 38] [(top ?y 17592186050001) 20]]]
      (let [runs (atom 0) trace (doto (atom nil) (add-watch ::runs (fn [& _] (swap! runs inc))))]
        (binding [fixpoint/*trace* trace q/*query-result-cache?* false]
          (is (= want (count (d/q (conj '[:find ?y :in $ % :where] goal) db rules))) (pr-str goal)))
        (is (= 1 @runs) (pr-str goal))))))

(deftest a-parameter-that-comes-twice
  (let [db (d/db-with (db/empty-db {:edge {:db/cardinality :db.cardinality/many}}) (concat (for [i (range 1 500)] {:db/id (id i) :edge [(id (inc i))]}) [{:db/id 17592186050500 :kind :node} {:db/id 17592186050003 :kind :node}]))
        rules '[[(reach ?a ?a) [?a :kind :node]] [(reach ?a ?b) (reach ?a ?x) [?x :edge ?b]]
                [(self ?a ?a ?a) [?a :edge _]] [(self ?a ?b ?b) (self ?b ?a ?a) [?a :kind :node]]]
        solve (fn [goal] (small (set (map vec (fixpoint/solve db rules goal {})))))]
    (is (= #{[3] [4]} (into #{} (filter (comp #(< % 5) first)) (solve '(reach 17592186050003 ?b)))))
    (is (= #{[3]} (solve '(reach ?a 17592186050003)) (solve '(reach ?a 17592186050040))))
    (is (= #{[]} (solve '(reach 17592186050003 17592186050003)) (solve '(self 17592186050004 17592186050004 17592186050004))))
    (is (= #{} (solve '(self 17592186050004 17592186050005 17592186050005)) (solve '(self 17592186050004 17592186050004 17592186050005))))
    (is (= #{[4 4]} (solve '(self 17592186050004 ?a ?b)) (solve '(self ?a 17592186050004 ?b)) (solve '(self ?a ?b 17592186050004))))
    (testing "either one tells the other"
      (binding [fixpoint/*trace* (atom nil)]
        (solve '(self ?a ?b 17592186050004))
        (is (= [[:edge false]] (filter (comp #{:edge} first) (update-vals (:attributes @fixpoint/*trace*) first))) "not read completely")))))

(deftest demand-that-counts-is-not-followed
  (let [db (d/db-with (db/empty-db {}) [{:db/id 17592186050001 :kind :a :start 1} {:db/id 17592186050002 :kind :b :start 2}
                                        {:db/id 17592186050003 :v 1} {:db/id 17592186050004 :w 2} {:db/id 17592186050005 :last 3}])
        solve (fn [rules] (small (set (map vec (fixpoint/solve db rules '(t ?x) {:resolve-fn {'inc inc}})))))]
    (is (= #{[3] [4]}
           (solve
            '[[(h ?n) [?c :kind :a] [?c :start ?n]] [(h ?n) [?c :kind :b] [?c :start ?n]]
              [(g ?x ?n) [?x :v ?n]] [(g ?x ?n) [?x :w ?n]]
              [(s ?x ?n) [?x :last ?n]]
              [(s ?x ?n) [(inc ?n) ?m] (s ?z ?m) (g ?x ?n)]
              [(t ?x) (h ?n) (s ?x ?n)]])))
    (is (= #{[1] [3]}
           (solve
            '[[(g ?x ?n) [?x :v ?n]] [(g ?x ?n) [?x :w ?n]]
              [(s ?x ?n) [?x :last ?n]]
              [(s ?x ?n) [(inc ?n) ?m] (s ?z ?m) (g ?x ?n)]
              [(t ?x) [?x :kind :a]]
              [(t ?x) (t ?y) [?y :start ?n] (s ?x ?n)]])))
    (testing "also when another rule computes them"
      (is (= #{[1] [3]}
             (solve
              '[[(g ?x ?n) [?x :v ?n]] [(g ?x ?n) [?x :w ?n]]
                [(next ?n ?m) [(inc ?n) ?m]] [(next ?n ?m) [(inc ?n) ?k] [(inc ?k) ?m]]
                [(s ?x ?n) [?x :last ?n]]
                [(s ?x ?n) (next ?n ?m) (s ?z ?m) (g ?x ?n)]
                [(t ?x) [?x :kind :a]]
                [(t ?x) (t ?y) [?y :start ?n] (s ?x ?n)]]))))))

;; The last atom fills a whole set, and must wait for its key instead of being
;; read completely for each row.
(deftest a-list-that-fills-a-set-waits-for-its-key
  (let [atoms '[{:op :db :a :to :args [?z ?w]} {:op :db :a :uses :args [?w ?y]}]
        order (#'fixpoint/join-order atoms '#{?x ?z}
                                     (fn [{:keys [a args]} bound last?]
                                       (cond (every? (complement bound) args) 100000
                                             (and (= :uses a) (not last?)) nil
                                             :else 1)))]
    (is (= [:to :uses] (map :a order)))))

(deftest a-rule-that-counts-its-steps-ends
  (let [db (d/db-with (db/empty-db {:edge {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}})
                      (for [[a b] [[1 2] [2 3] [3 4] [4 5] [2 1]]] [:db/add (id a) :edge (id b)]))
        rules '[[(hop ?a ?b ?n) [?a :edge ?b] [(ground 1) ?n]]
                [(hop ?a ?b ?n) (hop ?a ?m ?k) [(< ?k 5)] [?m :edge ?b] [(inc ?k) ?n]]]]
    (is (= #{[1 2] [2 1] [3 2] [4 3] [5 4]}
           (small (set (d/q '[:find ?b (min ?n) :in $ % :where (hop 17592186050001 ?b ?n)] db rules)))))))

(deftest a-rule-that-calls-itself-with-its-own-arguments
  (let [db (d/db-with (db/empty-db) [[:db/add 17592186050001 :edge 17592186050002] [:db/add 17592186050002 :edge 17592186050001]])
        rules '[[(before ?a ?b) [(< ?a ?b)] [?a :edge ?b]]
                [(before ?a ?b) [_ :edge ?x] (before ?a ?b)]]]
    (is (= #{[17592186050001 17592186050002]} (d/q '[:find ?a ?b :in $ % [[?a ?b] ...] :where (before ?a ?b)] db rules [[17592186050001 17592186050002] [17592186050002 17592186050001]])))
    (is (= #{} (d/q '[:find ?a ?b :in $ % [[?a ?b] ...] :where (before ?a ?b)] db (subvec rules 1) [[17592186050001 17592186050002]])))))

(deftest rules-that-recurse-inside-other-clauses
  (let [db (fn [edges] (d/db-with (db/empty-db {:edge {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}})
                                  (for [[a b] edges] [:db/add (id a) :edge (id b)])))
        win '[[(win ?a) [?a :edge ?b] (not (win ?b))]]
        query '[:find [?a ...] :in $ % :where (win ?a)]]
    (testing "or"
      (is (= #{17592186050001 17592186050002 17592186050003}
             (set (d/q '[:find [?b ...] :in $ % :where (reach 17592186050001 ?b)] (db [[1 2] [2 3] [3 1]])
                       '[[(reach ?a ?b) (or [?a :edge ?b] (and [?a :edge ?c] (reach ?c ?b)))]])))))
    (testing "not"
      (is (= #{17592186050001 17592186050003} (set (d/q query (db [[1 2] [2 3] [3 4]]) win))))
      (is (= #{17592186050002} (set (d/q query (db [[1 2] [2 1] [2 3]]) win))) "a circle that the other facts decide")
      (is (thrown-with-msg? #?(:clj Exception :cljs js/Error) #"depends on its own negation"
                            (d/q query (db [[1 2] [2 1]]) win)))
      (is (thrown-with-msg? #?(:clj Exception :cljs js/Error) #"depends on its own negation"
                            (d/q '[:find ?a :in $ % :where (either ?a)] (db [[1 2] [2 1]])
                                 (into win '[[(either ?a) [?a :edge _] (win ?a)] [(either ?a) [?a :edge _] (not (win ?a))]])))
          "a rule outside of the circle"))))

(deftest every-kind-of-clause-in-a-recursive-rule
  (let [edge {:edge {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}}
        db (d/db-with (db/empty-db edge) [{:db/id 17592186050001 :name "a" :edge [17592186050002]} {:db/id 17592186050002 :name "b" :kind :k :edge [17592186050003]} {:db/id 17592186050003 :name "c"}])
        other (d/db-with (db/empty-db edge) [[:db/add 17592186050002 :edge 17592186050007]])
        tx (:max-tx db)
        ask (fn [find rules & in]
              (small (set (apply d/q {:find find :in '[$ % $2] :where [(list* 'r (id 1) find)]} db rules (or in [other])))))]
    (doseq [[why find rules answers]
            [["an open attribute" '[?y]
              '[[(r ?x ?y) [?x ?a ?y]] [(r ?x ?y) (r ?x ?z) [?z :edge _] [?z ?a ?y]]]
              #{["a"] [2] ["b"] [:k] [3]}]
             ["a transaction" '[?y ?t]
              '[[(r ?x ?y ?t) [?x :edge ?y ?t]] [(r ?x ?y ?t) (r ?x ?z _) [?z :edge ?y ?t]]]
              #{[2 tx] [3 tx]}]
             ["a tuple of results" '[?y ?n]
              '[[(r ?x ?y ?n) [?x :edge ?y] [(vector 1 ?y) [?n _]]]
                [(r ?x ?y ?n) (r ?x ?z ?m) [?z :edge ?y] [(vector ?z ?m) [_ ?k]] [(inc ?k) ?n]]]
              #{[2 1] [3 2]}]
             ["a collection of results" '[?y]
              '[[(r ?x ?y) [?x :edge ?y]] [(r ?x ?y) (r ?x ?z) [(< ?z 17592186050009)] [(list ?z 17592186050100) [?y ...]]]]
              #{[2] [100]}]
             ["functions of the database" '[?y ?n]
              '[[(r ?x ?y ?n) [?x :edge ?y] [(get-else $ ?y :kind :none) ?n]]
                [(r ?x ?y ?n) (r ?x ?z _) [(missing? $ ?z :nothing)] [?z :edge ?y] [(get-else $ ?y :kind :none) ?n]]]
              #{[2 :k] [3 :none]}]
             ["another source" '[?y]
              '[[(r ?x ?y) [$ ?x :edge ?y]] [(r ?x ?y) (r ?x ?z) [$2 ?z :edge ?y]]]
              #{[2] [7]}]]]
      (binding [fixpoint/*trace* (atom nil)]
        (is (= (small answers) (ask find rules)) why)
        (is (nil? (:declined @fixpoint/*trace*)) why)))))

;; Rules that end in the relational engine on circular data only because the
;; planner evaluates them.

(def ^:private people
  (d/db-with (db/empty-db {:to {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many}
                           :kind {:db/valueType :db.type/ref}
                           :name {:db/unique :db.unique/identity}
                           :db/ident {:db/unique :db.unique/identity}})
             [{:db/id 17592186050006 :db/ident :na :name "a" :to [17592186050007] :kind 17592186050010 :score 1 :rank 1}
              {:db/id 17592186050007 :name "b" :to [17592186050008]}
              {:db/id 17592186050008 :name "c" :to [17592186050009 17592186050006] :score 3}
              {:db/id 17592186050009 :name "d"}
              {:db/id 17592186050010 :db/ident :k/a}]))

(def ^:private onward '[[(r ?x ?y) (r ?x ?z) [?z :to ?y]]])

(defn- pairs [db rules & in]
  (binding [q/*query-result-cache?* false]
    (small (d/q {:query (into '[:find ?x ?y :in $ %] (concat (take (count in) '[$2 ?f]) '[:where (r ?x ?y)]))
                 :args (list* db rules in)}))))

(deftest names-of-entities-in-rule-calls
  (let [reach '[[(reach ?x ?y) [?x :to ?y]] [(reach ?x ?y) [?x :to ?z] (reach ?z ?y)]]
        ask (fn [body] (small (set (map first (d/q '[:find ?y :in $ % :where (p ?y)] people
                                                   (into reach [(into '[(p ?y)] body) '[(p ?y) (p ?z) [?z :to ?y]]]))))))]
    (is (= #{6 7 8 9} (ask '[(reach :na ?y)]) (ask '[(reach [:name "b"] ?y)])))
    (is (= #{} (ask '[[_ :to ?y] (not (reach :na ?y))])))
    (testing "the rule compares the argument, too"
      (let [later '[[(later ?x ?y) [?x :to ?y] [(< ?x ?y)]] [(later ?x ?y) (later ?x ?z) [?z :to ?y] [(< ?x ?y)]]
                    [(p ?y) (later :na ?y)] [(p ?y) (p ?z) [?z :to ?y]]]]
        (doseq [[call want] '[[(p ?y) #{[6] [7] [8] [9]}] [(later :na ?y) #{[7] [8] [9]}] [(later ?y [:name "c"]) #{[6] [7]}]
                              [(later :na [:name "d"]) #{[]}] [(later [:name "d"] :na) #{}]]]
          (is (= want (small (set (map vec (fixpoint/solve people later call {:resolve-fn functions}))))) (pr-str call))))))
  (is (= #{[6 6] [6 7] [6 8] [6 9]}
         (pairs people (into onward '[[(r ?x ?y) [?x :to ?y] (s ?x :k/a)] [(s ?x ?k) [?x :kind ?k]]])))))

(deftest clauses-of-circular-rules
  (let [all (set (for [x [6 7 8] y [6 7 8 9]] [x y]))
        from (fn [& xs] (set (filter (comp (set xs) first) all)))
        with (fn [& body] (into onward [(into '[(r ?x ?y) [?x :to ?y]] body)]))]
    (testing "an attribute that the schema does not have"
      (is (= all (pairs people (conj (with) '[(r ?x ?y) [?x :nowhere ?y]])))))
    (testing "negations that use the same name for a variable of their own"
      (is (= (from 7) (pairs people (with '(not [?x :score ?q]) '(not [?x :rank ?q]))))))
    (testing "a negation in a negation"
      (is (= (from 7) (pairs people (with '(not [?x :score ?q] (not [?q :to _])))))))
    (testing "a clause of a source"
      (is (= (from 7 8) (pairs people (with '($ not [?x :score 1])))))
      (is (= (from 6) (pairs people (into (with '($2 s ?x)) '[[(s ?x) [?x :ok _]] [(s ?x) (s ?y) [?y :next ?x]]])
                             (d/db-with (db/empty-db) [{:db/id 17592186050006 :ok true}]))))
      (is (= (from 7 8) (pairs people (with '[$2 ?x _ ?n]) [[17592186050007 :a 5] [17592186050008 :b 6]])))
      (is (= (from 7) (pairs people (with '[$2 ?x :a ?n]) [[17592186050007 :a 5] [17592186050008 :b 6]]))))
    (testing "a rule without arguments"
      (is (= all (pairs people (conj (with '(z)) '[(z) [_ :score 3]]))))
      (is (= #{} (pairs people (conj (with '(z)) '[(z) [_ :score 4]]))))
      (is (= all (pairs people (conj (with '(not (z))) '[(z) [_ :score 4]])))))
    (testing "collections in arguments are data, and bindings can be nested"
      (is (= all (pairs people (with '[(vector ?x [?y 5]) [_ [_ ?n]]] '[(count #{?x 7}) ?m] '[(< ?m ?n)])))))
    (testing "many alternatives"
      (is (= all (pairs people (apply with (repeat 12 '(or [?x :name "a"] [?x :name "b"] [?x :name "c"])))))))
    (testing "a wrong number of arguments"
      (is (thrown-with-msg? #?(:clj Exception :cljs js/Error) #"Wrong number of rule arguments"
                            (pairs people (with '(r ?y))))))
    (testing "a predicate that is a value"
      (is (= (from 6 8) (small (d/q '[:find ?x ?y :in $ % ?f :where (r ?f ?x ?y)] people
                                    '[[(r ?f ?x ?y) [?x :to ?y] [(?f ?x)]]
                                      [(r ?f ?x ?y) (r ?f ?x ?z) [?z :to ?y]]]
                                    even?)))))))

;; 1 → 2 → 3 → 4 → 1
(def ^:private circle
  (d/db-with (db/empty-db {:to {:db/valueType :db.type/ref} :n {:db/cardinality :db.cardinality/many}
                           :db/ident {:db/unique :db.unique/identity}})
             [{:db/id 17592186050001 :db/ident :e1 :nm "a" :to 17592186050002 :n [1 2] :m 1} {:db/id 17592186050002 :db/ident :e2 :nm "b" :to 17592186050003 :n 2}
              {:db/id 17592186050003 :nm "c" :to 17592186050004 :n 3 :m 3} {:db/id 17592186050004 :nm "d" :m 2 :to 17592186050001}]))

(deftest variables-of-nested-clauses
  (let [all (set (for [x [1 2 3 4] y [1 2 3 4]] [x y]))
        starts (fn [& body] (pairs circle [(into '[(r ?x ?y) [?x :to ?y]] body) '[(r ?x ?y) (r ?z ?y) [?z :never ?x]]]))
        many '[(or [?x :nm "a"] [?x :nm "b"]) (or [?x :nm "a"] [?x :nm "b"]) (or [?x :nm "a"] [?x :nm "b"]) (or [?x :nm "a"] [?x :nm "b"])]
        numbers '(or [?x :n ?q] [?x :m ?q])]
    (testing "a variable that only a negation shares with an `or`"
      (doseq [no '[(not [?y :n ?q]) (not-join [?y ?q] [?y :n ?q])
                   (or (and [?y :nm _] (not [?y :n ?q])) [?y :nm "zz"])]
              ors [[numbers] (cons numbers many) [(concat numbers (repeat 16 '[?x :never ?q]))]]]
        (is (= (if (next ors) #{[1 2] [2 3]} #{[1 2] [2 3] [3 4]}) (apply starts no ors)) (pr-str no ors))))
    (testing "a name that a join hides, and nil for any value"
      (let [from (fn [xs & body] (is (= (set (filter (comp xs first) all)) (pairs circle [(into '[(r ?x ?y) [?x :to ?y]] body) '[(r ?x ?y) (r ?x ?z) [?z :to ?y]]])) (pr-str body)))]
        (from #{1 2 3 4} '(or-join [?y] [?y :m 7] (and [?y :nm _] (not [?x :to ?y] [?x :m 7]) (not [?x :to ?y] [?x :m 8]))))
        (from #{1 2 3 4} '(not-join [?y] [?y :n 9] (not [?x :m 1] [?x :n 1])))
        (from #{3} '(not-join [?y] [?y :n _] (not [?x :m 7] [?x :n 1])))
        (from #{1 3 4} '[?x :m nil])))
    (testing "a constant takes the last variable of a negation"
      (is (= #{[17592186050001] [17592186050002] [17592186050003] [17592186050004]}
             (d/q '[:find ?y :in $ % :where (r ?y)] circle
                  '[[(p ?x ?y) [?x :to ?y] (not [?x :n 7])] [(r ?y) (p :e1 ?y)] [(r ?y) (r ?z) [?z :to ?y]]])))
      (doseq [[n want] [[7 all] [3 #{}]]]
        (is (= want (pairs circle [(list '(r ?x ?y) (list 'u '?x n '?y)) '[(r ?x ?y) (r ?x ?z) [?z :to ?y]]
                                   '[(u ?x ?p ?y) [?x :to ?y] (not (s ?u ?p))]
                                   '[(s ?x ?p) [?x :n ?p]] '[(s ?x ?p) [?x :to ?z] (s ?z ?p)]])))))
    (testing "alternatives inside of `and` do not multiply"
      (is (= all (pairs circle [(into '[(r ?x ?y) [?x :to ?y]] (repeat 9 (cons 'and (repeat 4 '(or [?x :nm "a"] [?x :nm _])))))
                                '[(r ?x ?y) (r ?x ?z) [?z :to ?y]]]))))
    (testing "a branch that is a vector of clauses"
      (is (= all (pairs circle '[[(r ?x ?y) (or-join [?x ?y] [?x :to ?y] [[?z :to ?y] (r ?x ?z)])]])))
      (is (= #{[1 2] [3 4]} (into #{} (filter (fn [[x y]] (= y (inc x))))
                                  (pairs circle '[[(r ?x ?y) [?x :to ?y] (or [[$2 ?x :n 1] (not [?x :m 7])] [?x :m 3])]
                                                  [(r ?x ?y) (r ?x ?z) [?z :never ?y]]] circle)))))
    #?(:clj (testing "a source that is a Java collection"
              (doseq [rows [(java.util.ArrayList. [[17592186050001 1] [17592186050002 2]]) (to-array [[17592186050001 1] [17592186050002 2]])]]
                (is (= (set (for [x [1 2] y [1 2 3 4]] [x y]))
                       (pairs circle '[[(r ?x ?y) [?x :to ?y] [$2 ?x _]] [(r ?x ?y) (r ?x ?z) [?z :to ?y]]] rows))))))
    (testing "text is no collection"
      (is (thrown-with-msg? #?(:clj Exception :cljs js/Error) #"Cannot bind value"
                            (starts '[(str "ab") [?a ...]]))))))

(deftest what-a-source-does-not-look-up
  (testing "a collection of rows of which all columns are known"
    (let [db (d/db-with (db/empty-db) (for [i [1 2 3]] {:db/id (id i) :to (id (inc i))}))
          rows [[17592186050002 :ok 17592186050001] [17592186050003 :ok 17592186050009] [17592186050002 :ok 17592186050002]]
          along '[(r ?x ?y) [?x :to ?z] (r ?z ?y)]]
      (is (= #{[1 2]} (pairs db ['[(r ?x ?y) [?x :to ?y] [$2 ?y :ok ?x]] along] rows)))
      (is (= #{[2 3] [3 4] [1 3] [2 4] [1 4]} (pairs db ['[(r ?x ?y) [?x :to ?y] (not [$2 ?y :ok ?x])] along] rows)))))
  (testing "numbers that no entity has"
    (let [db (d/db-with (db/empty-db {:to {:db/valueType :db.type/ref :db/cardinality :db.cardinality/many} :v {:db/cardinality :db.cardinality/many}})
                        (concat (for [v [-3 0 17592186050002]] [:db/add 17592186050001 :v v]) [[:db/add 17592186050002 :to 17592186050001]] (for [i (range 3000)] [:db/add (id (+ 10 i)) :to (id (+ 11 i))])))]
      (doseq [clause '[[?z :to ?y] [?y :to ?z] [?z _ ?y]]]
        (is (= (if (= '?y (first clause)) #{} #{17592186050001})
               (set (map first (fixpoint/solve db {'r [(list '(r ?x ?y) '[?x :v ?z] clause) '((r ?x ?y) [?x :never ?z] (r ?z ?y))]} '(r 17592186050001 ?y) {}))))
            (pr-str clause))))))

(deftest attributes-with-ordinary-names
  (doseq [attr [:attribute :any :entity]]
    (let [db (d/db-with (db/empty-db {attr {:db/valueType :db.type/ref} :to {:db/valueType :db.type/ref} :db/ident {:db/unique :db.unique/identity}})
                        [{:db/id 17592186050009 :db/ident :na} {:db/id 17592186050006 :to 17592186050007} {:db/id 17592186050007 :to 17592186050008} {:db/id 17592186050008 attr 17592186050009}])]
      (is (= #{[17592186050006] [17592186050007] [17592186050008]}
             (d/q '[:find ?y :in $ % :where (r ?y)] db
                  [['(p ?y ?k) ['?y attr '?k]] '[(p ?y ?k) [?y :to ?z] (p ?z ?k)] '[(r ?y) (p ?y :na)] '[(r ?y) [?y :to ?z] (r ?z)]]))
          attr)))
  (let [db (d/db-with (db/empty-db {:to {:db/valueType :db.type/ref} :db/ident {:db/unique :db.unique/identity}})
                      [{:db/id 17592186050009 :db/ident :na} {:db/id 17592186050006 :to 17592186050007} {:db/id 17592186050007 :entity :na}])]
    (is (= #{[17592186050006] [17592186050007]}
           (d/q '[:find ?y :in $ % :where (p ?y :na)] db '[[(p ?y ?k) [?y :entity ?k]] [(p ?y ?k) [?y :to ?z] (p ?z ?k)]])))))

(deftest a-predicate-does-not-hold-where-it-does-not-apply
  (let [db (d/db-with (db/empty-db) [{:db/id 17592186050001 :v 4 :to 17592186050002} {:db/id 17592186050002 :v 3 :to 17592186050003} {:db/id 17592186050003 :v :none :to 17592186050001}])]
    (is (= (set (for [x [1 2 3] y [3 4]] [x y]))
           (pairs db '[[(r ?x ?y) [?x :v ?y] [(> ?y 1)]] [(r ?x ?y) [?x :to ?z] (r ?z ?y)]])))))

(deftest values-that-are-equal
  (let [db (d/db-with (db/empty-db {:v {:db/index true}})
                      (concat (for [i (range 100)] [:db/add (id (+ 1000 i)) :v i]) [[:db/add 17592186051007 :to 17592186050001]]))
        find-value (fn [v] (d/q '[:find [?x ...] :in $ % ?y :where (r ?x ?y)] db
                                '[[(r ?x ?y) [?x :v ?y]] [(r ?x ?y) (r ?z ?y) [?z :to ?x]]] v))]
    (is (= #{17592186051007 17592186050001} (set (find-value 7))))
    (is (empty? (find-value nil)) "nil is not in the database, and does not mean every value")
    #?(:clj (is (= #{17592186051007 17592186050001} (set (find-value 7N)))))
    #?(:clj (is (empty? (find-value 7.0)) "7.0 sorts like 7 but is not equal")))
  (let [follow (fn [edges]
                 (pairs (d/db-with (db/empty-db) (map-indexed (fn [i [a b]] {:db/id (id (inc i)) :from a :to b}) edges))
                        '[[(r ?x ?y) [?e :from ?x] [?e :to ?y]] [(r ?x ?y) (r ?x ?z) [?e :from ?z] [?e :to ?y]]]))]
    #?(:clj (is (= #{[1.0M 2.0M] [1.0M 3M] [2.0M 3M]} (follow [[1.0M 2.0M] [2.00M 3M]]))))
    (is (= 2 (count (follow [[1.5 ##NaN] [##NaN 2.5]]))) "NaN joins nothing")))

#?(:clj
   (deftest a-run-can-be-stopped-inside-of-a-join
     (let [db (d/db-with (db/empty-db {:to {:db/valueType :db.type/ref}})
                         (for [i (range 1 3001)] {:db/id (id i) :to (id (inc (mod (* 7 i) 3000))) :w (id i)}))
           started (System/nanoTime)]
       (is (thrown-with-msg? Exception #"timed out"
                             (d/q {:query '[:find ?x ?y :in $ % :where (r ?x ?y)]
                                   :args [db '[[(r ?x ?y) [?x :to ?z] [?y :to ?q] [?c :w ?k] [(= ?z ?q ?k ?c)]]
                                               [(r ?x ?y) (r ?y ?x)]]]
                                   :timeout 100})))
       (is (< (/ (- (System/nanoTime) started) 1e9) 20)))))

(deftest how-many-rows-have-a-key
  ;; A join is ordered by these numbers. A guess from the size alone made a program
  ;; join 180,000 rows with 2,000 each, where one lookup finds what is needed.
  (let [d (kernel/dict) regs (kernel/int-row [0 1 2])
        rows (fn [n keys] (let [r (kernel/relation [d d d])]
                            (dotimes [i n] (kernel/add! r (kernel/int-row [(inc i) (inc (mod i 7)) (inc (mod i keys))]) regs))
                            (kernel/advance! r)
                            r))
        near? (fn [x y] (< (* 0.95 y) x (* 1.05 y)))]
    (is (near? (kernel/fanout (rows 600 600) [2]) 1.0))
    (is (near? (kernel/fanout (rows 600 6) [2]) 100.0))
    (is (near? (kernel/fanout (rows 60000 20000) [2]) 3.0))
    (is (near? (kernel/fanout (rows 600 6) [1 2]) (/ 600.0 42)))
    (is (<= 1.0 (kernel/fanout (kernel/relation [d d d]) [2])))))

#?(:clj (def ^:dynamic *least* Long/MAX_VALUE))
#?(:clj (defn enough? [x] (<= *least* x)))

#?(:clj
   (deftest several-threads
     (let [n 6000
           db (d/db-with (db/empty-db {:to {:db/valueType :db.type/ref} :next {:db/valueType :db.type/ref}})
                         (for [i (range 1 (inc n))]
                           (cond-> {:db/id (id i) :to (id (inc (mod (* 7 i) n))) :next (id (inc (mod (* 13 i) n)))} (< i 11) (assoc :small (id i)))))
           rules '[[(r ?x ?y) [?x :to ?y]] [(r ?x ?y) (r ?x ?z) [_ :small ?u] [(not= ?u ?x)] [?u :next ?y]]]
           want (pairs db rules)]
       (dotimes [_ 5]
         (is (= want (binding [fixpoint/*threads* 4] (pairs db rules)))))
       (testing "functions in rules see the caller's bindings"
         (binding [fixpoint/*threads* 4 *least* (id 5990)]
           (is (= 11 (count (pairs db '[[(r ?x ?y) [?x :to ?y] [(datahike.test.query-fixpoint-test/enough? ?x)]]
                                        [(r ?x ?y) (r ?x ?z) [?z :never ?y]]]))))))
       (testing "a limit counts the rows that threads have found"
         (binding [fixpoint/*threads* 4 resource/*max-intermediate-slots* 200000]
           (is (thrown? clojure.lang.ExceptionInfo
                        (pairs db '[[(r ?x ?y) [?x :to ?z] [?y :next ?u]] [(r ?x ?y) (r ?x ?z) [?z :never ?y]]])))))
       (testing "an exception reaches the caller as it was"
         (is (thrown? ArithmeticException
                      (binding [fixpoint/*threads* 4]
                        (pairs db '[[(r ?x ?y) [?x :to ?y]] [(r ?x ?y) (r ?x ?z) [(- ?z 17592186050077) ?a] [(quot 1 ?a) ?b] [?z :next ?y]]]))))))))
