(ns ^:no-doc datahike.query.fixpoint.program
  "Rules and a call, rewritten to a program that derives only what the call
   needs. Known arguments move into the rules, and a rule whose arguments change
   along the recursion gets a relation of the argument values that were asked
   for (magic sets).

   Anything outside the supported language raises an error that `declined`
   recognises."
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [datahike.query.analyze :as analyze]
            [datahike.query.cancel :as cancel]
            [datahike.query.rule-graph :as graph]))

(defn decline [why & data]
  (throw (ex-info why {::decline why :data data})))

(defn declined
  "Why the rules are outside the supported language, or nil for another error."
  [e]
  (::decline (ex-data e)))

(def variable? analyze/free-var?)

;; ------------------------------------------------------------------ language
;;
;; An atom is one of
;;   {:op :db   :attr a    :args [e v]}      a pattern
;;   {:op :db   :attr [a n src] :args [...]} any other pattern: of source `src`,
;;                                           with a transaction, or with an open
;;                                           attribute (a is nil); n arguments.
;;                                           [a 2 src {:from x :to y}] needs only
;;                                           the values from x to y
;;   {:op :rule :name p    :args [...]}      a rule call
;;   {:op :not  :atom <db or rule atom>}     unbound variables are existential
;;   {:op :test :f sym     :args [...]}
;;   {:op :fn   :f sym     :args [...] :outs [...] :rows}
;;                                           :rows is nil when the result itself
;;                                           is bound, else what makes tuples of it
;;                                           f is ::apply if the first argument is
;;                                           the function, ::yes answers true, and
;;                                           ::same its argument
;;                                           With :fold it is the aggregate of the
;;                                           rule, whose head has the variable in
;;                                           :outs instead of the one in :args
;; An argument is a variable or `(->C value)`.

(defrecord C [value])

(defn constant? [x] (instance? C x))

(defrecord Source [name])

(defn- source? [x] (and (symbol? x) (= \$ (first (name x)))))

(defn- blank [] (gensym "?_"))

(defn term [x]
  (cond (= '_ x) (blank)
        (variable? x) x
        (source? x) (->C (->Source x))
        (analyze/quote-form? x) (->C (second x))
        (and (coll? x) (some variable? (tree-seq coll? seq x))) (decline "variable inside a value" x)
        (symbol? x) (decline "symbol argument" x)
        :else (->C x)))

(defn- operand
  "An argument of a function. Only a variable of its own is replaced by a value,
   anything inside a collection is data."
  [x]
  (cond (analyze/nested-expr-arg? x) (decline "nested expression" x)
        (coll? x) (->C (if (analyze/quote-form? x) (second x) x))
        :else (term x)))

(defn vars-of [atom]
  (case (:op atom)
    :not (vars-of (:atom atom))
    :fn (into (filterv variable? (:args atom)) (filter variable?) (:outs atom))
    (filterv variable? (:args atom))))

(defn- same-value?
  "Is the atom `[(identity ?a) ?b]`?"
  [{:keys [op f args outs rows]}]
  (and (= :fn op) (#{'identity ::same} f) (nil? rows) (= 1 (count args)) (variable? (args 0)) (variable? (outs 0))))

(defn- fold-of
  "The aggregate among the atoms of a body."
  [body]
  (first (filter :fold body)))

(defn- without-fold [body] (filterv (complement :fold) body))

(defn- folded
  "The position in the head that a branch aggregates, or nil."
  [{:keys [head body]}]
  (when-let [{[out] :outs} (fold-of body)]
    (first (keep-indexed (fn [i t] (when (= t out) i)) head))))

(defn- subst [m atom]
  (let [f #(get m % %)]
    (case (:op atom)
      :not (update atom :atom (partial subst m))
      :fn (-> atom (update :args (partial mapv f)) (update :outs (partial mapv f)))
      (update atom :args (partial mapv f)))))

;; Parsing a clause needs to know
;;   :rules    all rules by name
;;   :src      the source that patterns read, nil for the one of the call
;;   :outside  variables that clauses around it may bind
;;   :used     variables that clauses around it use at all, a negation too
;;   :call!    (src name) to the name under which that rule is parsed
;;   :helper!  (branches) to the name of a rule made for them

(declare parse-body)

(defn- parse-pattern [{:keys [src]} clause]
  (let [own (when (source? (first clause)) (first clause))
        src (or own src)
        clause (if own (vec (rest clause)) clause)
        [e a v & more] (into (vec clause) (repeat (- 3 (count clause)) '_))
        open? (or (= '_ a) (variable? a))
        ;; nil matches anything, like in the other engines
        [e v] (map #(if (nil? %) '_ %) [e v])
        more (vec (reverse (drop-while #{'_} (reverse more))))
        args (into (if open? [e a v] [e v]) more)]
    (when (nil? a) (decline "pattern without an attribute" clause))
    (when (< 5 (count clause)) (decline "pattern" clause))
    {:op :db :args (mapv term args)
     :attr (if (or open? src (seq more)) [(when-not open? a) (count args) src] a)}))

(defn- elements [form x]
  (when-not (and (seqable? x) (not (string? x)))
    (throw (ex-info (str "Cannot bind value " (pr-str x) " to " form) {:error :query/binding :value x :binding form})))
  x)

(defn- binding-rows
  "The rows of variables that binding `form` makes of a value."
  [form]
  (cond
    (not (vector? form)) (fn [x] [[x]])
    (or (and (= 2 (count form)) (= '... (peek form)))
        (and (= 1 (count form)) (vector? (first form))))
    (let [rows (binding-rows (first form))] (fn [xs] (mapcat rows (elements form xs))))
    :else (let [parts (mapv binding-rows form)]
            (fn [xs]
              (let [xs (vec (take (count parts) (elements form xs)))]
                (when (< (count xs) (count parts))
                  (throw (ex-info "Not enough elements in a collection to bind a tuple"
                                  {:error :query/binding :value xs :binding form})))
                (reduce (fn [rows [part x]] (for [row rows, more (part x)] (into row more)))
                        [[]] (map vector parts xs)))))))

(defn- parse-binding
  "What a function clause binds, and how its result is a list of such tuples."
  [form]
  (let [flat? (fn [xs] (and (vector? xs) (seq xs) (every? #(or (= '_ %) (variable? %)) xs)))]
    (cond (flat? [form]) {:outs [(term form)]}
          (flat? form) {:outs (mapv term form) :tuple? true :rows (fn [x] (when (some? x) [(elements form x)]))}
          (not (vector? form)) (decline "binding" form)
          (and (= 1 (count form)) (flat? (first form))) {:outs (mapv term (first form)) :rows (fn [x] (map (partial elements (first form)) (elements form x)))}
          :else {:outs (into [] (comp (remove coll?) (remove #{'...}) (map term)) (tree-seq coll? seq form))
                 :rows (let [rows (binding-rows form)] (fn [x] (when (some? x) (rows x))))})))

(defn- rule-args
  "Every relation has a column, so a rule without arguments gets one that is true."
  [args]
  (if (seq args) args [(->C true)]))

(defn- with-column [{:keys [head body] :as b}]
  (if (seq head)
    b
    (let [v (blank)] (assoc b :head [v] :body (conj body {:op :fn :f ::yes :args [] :outs [v]})))))

(defn- mentions
  "Variables of a clause that the clauses next to it can see. Those of a
   negation are not bound there, so they are left out unless `negated?`."
  [negated? clause]
  (let [body (if (source? (first clause)) (rest clause) clause)
        all (fn [clauses] (into #{} (mapcat (partial mentions negated?)) clauses))]
    (case (first body)
      not (when negated? (all (rest body)))
      not-join (when negated? (analyze/extract-vars (second body)))
      or-join (analyze/extract-vars (second body))
      (and or) (all (rest body))
      (if (analyze/branch-group? (vec body))
        (all body)
        (analyze/extract-vars (seq body))))))

(defn- within
  "The environment inside of a clause that shares only the variables `vs`."
  [env vs]
  (assoc env :outside vs :used vs))

(defn- parse-not [{:keys [outside helper!] :as env} head clause]
  (let [join (when (= 'not-join head) (set (second clause)))
        shared (or join outside)
        alts (parse-body (within env shared) (if join (nnext clause) (rest clause)))
        [[{:keys [op] :as a} & more] & others] alts]
    (if (and (nil? others) (nil? more) (#{:db :rule} op))
      ;; a variable that only the negation has is its own, even if another one uses the name
      {:op :not :atom (subst (into {} (map (fn [v] [v (blank)])) (remove shared (vars-of a))) a)}
      (let [vs (filterv shared (distinct (mapcat vars-of (apply concat alts))))]
        {:op :not :atom {:op :rule :args (rule-args vs)
                         :name (helper! "not-" (mapv (fn [atoms] {:head vs :body atoms}) alts))}}))))

(defn- alternatives
  "`:vars` of the metadata are those that the clauses next to it use, so that a
   rule can take the place of the alternatives."
  [{:keys [used]} alts]
  (with-meta alts {:vars (vec (distinct (filter used (mapcat vars-of (apply concat alts)))))}))

(defn- parse-or
  "Alternatives, each a vector of atoms. `join` are the variables of an `or-join`."
  [env branches join]
  (let [inside (if join (within env join) env)
        branch (fn [b]
                 (let [body (cond (and (seq? b) (= 'and (first b))) (rest b)
                                  (analyze/branch-group? b) b
                                  :else [b])]
                   (for [atoms (parse-body inside body)]
                     (let [local (when join (remove join (mapcat vars-of atoms)))
                           m (zipmap local (map (fn [v] (gensym (str (name v) "_"))) local))]
                       (mapv (partial subst m) atoms)))))]
    (alternatives env (into [] (mapcat branch) branches))))

(defn- parse-clause
  "One clause to alternatives, each a vector of atoms."
  [{:keys [rules src call!] :as env} clause]
  (let [head (first clause)]
    (cond
      (and (source? head) (or (contains? rules (second clause)) ('#{and or or-join not not-join} (second clause))))
      (recur (assoc env :src head) (rest clause))

      (and (sequential? head) (symbol? (first head)))
      (let [[f & args] head
            ;; a function that is a value itself
            [f args] (if (variable? f) [::apply (cons f args)] [f args])
            call {:f f :args (mapv operand args)}]
        (case (count clause)
          1 [[(assoc call :op :test)]]
          2 [[(merge call {:op :fn} (parse-binding (second clause)))]]
          (decline "clause" clause)))

      (= 'and head) (parse-body env (rest clause))
      (= 'or head) (parse-or env (rest clause) nil)
      (= 'or-join head) (parse-or env (nnext clause) (set (flatten (second clause))))
      ('#{not not-join} head) [[(parse-not env head clause)]]
      (contains? rules head) [[{:op :rule :name (call! src head (count (rest clause))) :args (rule-args (mapv term (rest clause)))}]]
      (or (vector? clause) (source? head)) [[(parse-pattern env clause)]]
      :else (decline "clause" clause))))

(def ^:private max-branches
  "Branches that the `or` clauses of one rule body may multiply to." 16)

(defn- parse-body
  "The combinations of the alternatives of all clauses. Where there are many,
   an `or` gets a rule of its own instead."
  [{:keys [helper!] :as env} clauses]
  (cancel/check!)
  (let [bound (mapv (partial mentions false) clauses)
        used (mapv (partial mentions true) clauses)
        around (fn [i vs known] (transduce (keep-indexed (fn [j vs] (when (not= i j) vs))) into known vs))
        env-of (fn [i] (-> env (update :outside (partial around i bound)) (update :used (partial around i used))))
        parsed (vec (map-indexed (fn [i c] (parse-clause (env-of i) c)) clauses))
        many? (< max-branches (reduce * 1 (map count parsed)))
        one (fn [alts]
              (let [{:keys [vars]} (meta alts)]
                (if (and many? vars (< 1 (count alts)))
                  [[{:op :rule :args (rule-args vars)
                     :name (helper! "or-" (mapv (fn [atoms] {:head vars :body atoms}) alts))}]]
                  alts)))]
    (alternatives env (reduce (fn [done alts] (vec (for [a done, b alts] (into a b)))) [[]] (map one parsed)))))

(defn- parse
  "{name [{:head [vars] :body [atoms]}]} for the rules that `root` leads to, with
   distinct variables in every head. `:given` are those that the rule declares as
   inputs. A rule that is called for another source is a rule of its own."
  [rules [root width]]
  (let [names (volatile! {}) todo (volatile! []) out (volatile! {})
        call! (fn [src p width]
                (doseq [[head] (rules p) :when (not= width (count (analyze/rule-params head)))]
                  (throw (ex-info (str "Wrong number of rule arguments for " p) {:error :query/rules :rule p :arity width})))
                (or (@names [src p])
                    (let [n (if src (gensym (str p src "-")) p)]
                      (vswap! names assoc [src p] n)
                      (vswap! todo conj [n src p])
                      n)))
        env {:rules rules :call! call!
             :helper! (fn [prefix bs] (let [n (gensym prefix)] (vswap! out assoc n (mapv with-column bs)) n))}
        branches (fn [src [head & body]]
                   (let [params (vec (analyze/rule-params head))
                         [at f] (analyze/rule-aggregate head)
                         ps (if f (assoc params at (blank)) params)
                         fold (when f {:op :fn :fold true :f f :args [(params at)] :outs [(ps at)]})
                         _ (when-not (every? variable? ps) (decline "rule head" head))
                         ;; a parameter that comes twice is another one with the same value
                         [ps same] (reduce (fn [[ps same] v]
                                             (if (some #{v} ps)
                                               (let [w (blank)] [(conj ps w) (conj same {:op :fn :f ::same :args [v] :outs [w]})])
                                               [(conj ps v) same]))
                                           [[] []] ps)]
                     (for [atoms (parse-body (assoc (within env (into (set ps) params)) :src src) body)]
                       (with-column {:head ps :body (cond-> (into atoms same) f (conj fold)) :given (analyze/required-rule-params head)}))))]
    (call! nil root width)
    (while (seq @todo)
      (let [[n src p] (peek @todo)]
        (vswap! todo pop)
        (let [bs (into [] (mapcat (partial branches src)) (rules p))] (vswap! out assoc n bs))))
    @out))

;; ----------------------------------------------------------------- rewriting

(defn- fresh [{:keys [head body given]}]
  (let [m (into {} (map (fn [v] [v (gensym (str (first (re-find #"^\?[^_]*" (name v))) "_"))]))
                (into (set (filter variable? head)) (mapcat vars-of) body))]
    {:head (mapv #(get m % %) head) :body (mapv (partial subst m) body) :given (map m given)}))

(defn- calls
  "Rule atoms of a body, negated ones too."
  [body]
  (keep #(case (:op %)
           :rule %
           :not (when (= :rule (:op (:atom %))) (:atom %))
           nil)
        body))

(defn- map-atoms [f rules]
  (update-vals rules (partial mapv (fn [b] (update b :body (partial mapv f))))))

(defn- inline
  "Replace calls of rules that have a single, non-recursive branch by their body."
  [prog]
  (let [one? (fn [p]
               (let [[{:keys [body given]} & more] (prog p)]
                 (and body (nil? more) (empty? given) (empty? (calls body)) (not (fold-of body)) (<= (count body) 6))))
        ;; an output of the body cannot become a constant
        computed? (fn [m a] (and (= :fn (:op a)) (not-every? #(variable? (get m % %)) (:outs a))))
        open (fn [a]
               (if (and (= :rule (:op a)) (one? (:name a)))
                 (let [{:keys [head body]} (fresh (first (prog (:name a))))
                       m (zipmap head (:args a))]
                   (if (some (partial computed? m) body) [a] (map (partial subst m) body)))
                 [a]))]
    (update-vals prog (partial mapv (fn [b] (update b :body #(into [] (mapcat open) %)))))))

(defn- without-tautologies
  "A branch that calls its own rule with the arguments of its head adds nothing."
  [prog]
  (into {} (map (fn [[p bs]]
                  [p (filterv (fn [{:keys [head body]}]
                                (not-any? #(and (= p (:name %)) (= head (:args %))) body))
                              bs)]))
        prog))

(defn- specialise
  "Move a constant argument into the rules where every recursive call passes it
   on unchanged: `(reach \"a\" ?y)` with `(reach ?x ?y) (reach ?x ?m) …`."
  [prog]
  (let [made (volatile! {})
        out (volatile! {})
        self? (fn [p a] (= p (:name a)))]
    (letfn [(kept [p]
              ;; positions that every self-call passes on as they are. What is
              ;; aggregated is only known in the end.
              (let [bs (prog p)]
                (filterv (fn [i] (every? (fn [{:keys [head body]}]
                                           (every? #(= (nth head i) (nth (:args %) i)) (filter (partial self? p) (calls body))))
                                         bs))
                         (remove #{(folded (first bs))} (range (count (:head (first bs))))))))
            (call [a]
              (let [p (:name a)
                    ks (filterv #(constant? (nth (:args a) %)) (kept p))
                    ;; a relation keeps at least one column
                    ks (if (= (count ks) (count (:args a))) (pop ks) ks)]
                (if (empty? ks)
                  (do (visit p) a)
                  (let [k [p (mapv #(vector % (:value (nth (:args a) %))) ks)]
                        n (or (get @made k)
                              (let [n (vary-meta (gensym (str (name p) "-")) assoc ::constant true)]
                                (vswap! made assoc k n)
                                (vswap! out assoc n [])
                                (let [bs (mapv (fn [b]
                                                 (let [{:keys [head body given]} (fresh b)
                                                       known (map #(vector (nth head %) (nth (:args a) %)) ks)
                                                       ;; what the body computes is compared instead
                                                       computed (into #{} (comp (filter #(= :fn (:op %))) (mapcat :outs)) body)
                                                       m (into {} (remove (comp computed first)) known)]
                                                   {:head (drop-at ks head) :given (remove m given)
                                                    :body (into (mapv (fn [x]
                                                                        (let [x (subst m x)]
                                                                          (if (= p (:name x)) (assoc x :name n :args (drop-at ks (:args x)))
                                                                              (atom* x)))) body)
                                                                (for [[v c] known :when (computed v)] {:op :test :f '= :args [v c]}))}))
                                               (prog p))]
                                  (vswap! out assoc n bs))
                                n))]
                    (assoc a :name n :args (drop-at ks (:args a)))))))
            (drop-at [ks xs] (into [] (keep-indexed (fn [i x] (when-not (some #{i} ks) x))) xs))
            (atom* [x] (case (:op x) :rule (call x) :not (update x :atom atom*) x))
            (visit [p]
              (when-not (contains? @out p)
                (vswap! out assoc p [])
                ;; visits other rules, so it has to come before the swap
                (let [done (map-atoms atom* {p (prog p)})] (vswap! out into done))))]
      (fn [goal] (let [g (call goal)] [@out g])))))

(defn- starting-with
  "A goal for the variables `out` that joins `atoms` with a call."
  [prog out atoms call]
  (let [out (vec (distinct out)) n (gensym "call-")]
    [(assoc prog n [(with-column {:head out :body (conj atoms call)})])
     {:op :rule :name n :args (rule-args out)}]))

(defn- names-to-entities
  "An ident or a lookup ref where an entity belongs becomes a variable with the
   pattern that finds the entity: `(r ?x :red)` is `[?c :db/ident :red] (r ?x ?c)`.
   A rule argument belongs to every place that the rule uses it in. This comes
   before anything that moves constants: a predicate wants the entity as well."
  [prog goal entity?]
  (let [name? (fn [t] (and (constant? t) (or (keyword? (:value t)) (sequential? (:value t)))))
        inner (fn [a] (if (= :not (:op a)) (:atom a) a))
        named? (fn [a] (some name? (:args (inner a))))
        places (fn [uses a i]
                 (case (:op a)
                   :db (let [attr (:attr a) [a _ src] (if (vector? attr) attr [attr])]
                         #{[src (if (nil? a) ([::entity ::attribute ::any ::entity ::any] i) ([::entity a ::entity ::any] i))]})
                   :rule (uses [(:name a) i])
                   nil))]
    (if-not (or (named? goal) (some #(some named? (:body %)) (mapcat val prog)))
      [prog goal]
      (let [uses (loop [uses {}]
                   (let [more (reduce (fn [m [k places]] (update m k (fnil into #{}) places))
                                      uses (for [[p bs] prog, {:keys [head body]} bs, a (map inner body)
                                                 [i t] (map-indexed vector (:args a))
                                                 [j h] (map-indexed vector head)
                                                 ;; min and max answer one of the values
                                                 :let [{:keys [f outs args]} (fold-of body) h (if (and ('#{min max} f) (= [h] outs)) (first args) h)]
                                                 :when (= t h)]
                                             [[p j] (places uses a i)]))]
                     (if (= more uses) uses (recur more))))
            made (volatile! {})
            ;; the atom with variables, and the patterns that find them
            find-names (fn [a]
                         (let [found (volatile! [])]
                           [(assoc a :args
                                   (vec (map-indexed
                                         (fn [i {:keys [value] :as t}]
                                           (let [as (when (name? t) (into #{} (map (fn [[src place]] (when (entity? src place value) [src]))) (places uses a i)))]
                                             (cond (empty? (remove nil? as)) t
                                                   (< 1 (count as)) (decline "a name used as an entity and as a value" value)
                                                   :else (let [v (blank) [[src]] (seq as)
                                                               [attr x] (if (keyword? value) [:db/ident value] value)]
                                                           (vswap! found conj {:op :db :attr (if src [attr 2 src] attr) :args [v (->C x)]})
                                                           v))))
                                         (:args a))))
                            @found]))
            body (fn [atoms]
                   (into [] (mapcat (fn [a]
                                      (let [[x found] (when (named? a) (find-names (inner a)))]
                                        (cond (empty? found) [a]
                                              (= :not (:op a)) (let [n (gensym "not-") vs (vec (distinct (filter variable? (:args (inner a)))))]
                                                                 (vswap! made assoc n [(with-column {:head vs :body (conj found x)})])
                                                                 [{:op :not :atom {:op :rule :name n :args (rule-args vs)}}])
                                              :else (conj found x)))))
                         atoms))
            prog (update-vals prog (partial mapv #(update % :body body)))
            prog (into prog @made)
            [call found] (find-names goal)]
        (if (empty? found) [prog goal] (starting-with prog (filter variable? (:args goal)) found call))))))

(defn- answerable
  "Give a negation that no single lookup can answer a rule that hides the
   variables only it has: `(not (r ?x ?_ ?_))` asks for `(not-r ?x)`."
  [prog]
  (let [made (volatile! {})
        body (fn [head atoms]
               (mapv (fn [{:keys [atom] :as a}]
                       (let [elsewhere (into (set head) (comp (remove #(identical? a %)) (mapcat vars-of)) atoms)
                             own (remove #(or (constant? %) (elsewhere %)) (:args atom))]
                         (if (or (not= :not (:op a)) (empty? own) (and (nil? (next own)) (= 2 (count (:args atom)))))
                           a
                           (let [n (gensym "not-") vs (filterv elsewhere (distinct (:args atom)))]
                             (vswap! made assoc n [(with-column {:head vs :body [atom]})])
                             {:op :not :atom {:op :rule :name n :args (rule-args vs)}}))))
                     atoms))
        prog (update-vals prog (partial mapv #(update % :body (partial body (:head %)))))]
    (into prog @made)))

(defn- range-of [{:keys [op attr]}] (when (and (= :db op) (vector? attr)) (get attr 3)))

(defn- with-ranges
  "Where a body compares the value of an attribute with a constant, its pattern says
   so in `:attr`, as `{:from x :to y}`, and only that part of an index is read. The
   comparison stays: the range may hold a bit more."
  [prog]
  (let [limit? (fn [t] (and (constant? t) (or (number? (:value t)) (string? (:value t)))))
        bound (fn [t {:keys [op f args]}]
                (when (and (= :test op) (some #{t} args))
                  (let [[before after] (split-with #(not= t %) args)
                        lower (last (filter limit? before)) higher (first (filter limit? after))
                        [from to] (case f (< <=) [lower higher] (> >=) [higher lower] = (repeat 2 (or lower higher)) nil)]
                    (cond-> nil from (assoc :from (:value from)) to (assoc :to (:value to))))))
        body (fn [atoms]
               (mapv (fn [{:keys [op attr args] :as a}]
                       (let [[at n src] (if (vector? attr) attr [attr 2])
                             range (when (and (= :db op) (some? at) (= 2 n) (variable? (args 1)))
                                     (reduce (fn [m r] (merge r m)) nil (keep (partial bound (args 1)) atoms)))]
                         (if (seq range) (assoc a :attr [at 2 src range]) a)))
                     atoms))]
    (update-vals prog (partial mapv #(update % :body body)))))

(defn- needs
  "Positions of the head that a body cannot bind on its own. Without
   `passed?` only those that something computes with."
  [{:keys [head body given]} required passed?]
  (let [head? (set (filter variable? head))
        often (frequencies (concat head (mapcat vars-of body)))
        inputs (fn [a] (case (:op a)
                         :test (vars-of a)
                         :fn (filter variable? (:args a))
                         :not (filter #(< 1 (often %)) (vars-of a))
                         :rule (filter variable? (map #(nth (:args a) %) (required (:name a))))
                         nil))
        given (loop [todo body, bound (set given), given (set given)]
                (let [{ready true stuck false} (group-by #(every? bound (inputs %)) todo)
                      missing (when (empty? ready) (into #{} (comp (mapcat inputs) (filter head?) (remove bound)) stuck))
                      ;; what another atom would bind only has to be given in a cycle
                      made (into #{} (mapcat #(remove (set (inputs %)) (vars-of %))) stuck)
                      more (or (seq (remove made missing)) (take 1 missing))]
                  (cond (seq ready) (recur stuck (into bound (mapcat vars-of) ready) given)
                        (seq more) (recur stuck (into bound more) (into given more))
                        :else (cond-> given passed? (into (remove bound) head?)))))]
    (keep-indexed (fn [i v] (when (given v) i)) head)))

(defn- required
  "For each rule the positions that a call has to supply: a rule may compute
   with an argument, or pass it on, without ever finding values for it."
  [prog passed?]
  (loop [known {}]
    (let [now (into {} (map (fn [[p bs]] [p (into (known p #{}) (mapcat #(needs % known passed?)) bs)])) prog)]
      (if (= now known) known (recur now)))))

(defn- bound-in [atom bound] (mapv #(or (not (variable? %)) (contains? bound %)) (:args atom)))

(defn- asked-with
  "Which arguments of a call can be asked for: those known, but not the one that
   the rule aggregates. That one is compared afterwards."
  [prog {:keys [name]} known]
  (if-let [i (folded (first (prog name)))] (assoc known i false) known))

;; Usually a function is called as soon as its arguments are known, and rules may be
;; computed for more than was asked. So a function can get a value that another
;; atom of the body rules out, and fail. Then `solve` evaluates the program again
;; `:as-written?`: only for what is asked, and with functions called last.

(defn- may-fail?
  "Comparisons and other predicates of Clojure do not hold for a value of another type."
  [{:keys [op f] :as a}]
  (case op
    :fn (not (same-value? a))
    :test (or (= ::apply f) (and (symbol? f) (some? (namespace f)) (not (str/starts-with? (namespace f) "clojure."))))
    false))

(defn guarded?
  "Does `a` have to wait, because it calls a function, for one of the atoms `todo`
   that are written before it? Not for those that need what it finds, and not for
   calls that are `own?` and those that need what these find: a recursion may end
   only because of `a`."
  [a todo bound own?]
  (when (may-fail? a)
    (let [others (remove #(or (identical? a %) (own? %)) todo)
          before (remove own? (take-while #(not (identical? a %)) todo))]
      (when (seq before)
        (let [free (fn [bound a] (remove bound (vars-of a)))
              needing (loop [vs (set (free bound a))]
                        (let [more (into vs (comp (map (partial free bound)) (filter (partial some vs)) cat) others)]
                          (if (= more vs) vs (recur more))))
              needs (fn [{:keys [op args] :as a}] (case op :fn (filter variable? args) (:test :not) (vars-of a) nil))
              ;; what can be known without `own?`
              known (loop [known (set bound)]
                      (let [more (into known (comp (filter #(every? known (needs %))) (mapcat vars-of)) others)]
                        (if (= more known) known (recur more))))
              waits-for? (fn [b] (and (not-any? needing (free bound b)) (or (= :not (:op b)) (every? known (needs b)))))]
          (some waits-for? before))))))

(defn- sideways
  "Order a body so that bindings flow from what is known. The order decides
   which arguments a rule call receives, not how the joins are run. The atoms that
   are `first?` come first."
  [body bound supply first? {:keys [as-written? own?]}]
  (loop [todo (vec body), bound bound, done []]
    (if (empty? todo)
      done
      (let [;; two names for one value: the known one tells the other
            todo (mapv (fn [{:keys [args outs] :as a}]
                         (if (and (same-value? a) (bound (outs 0)) (not (bound (args 0)))) (assoc a :args outs :outs args) a))
                       todo)
            ready? (fn [a] (case (:op a)
                             :rule (every? #(let [x (nth (:args a) %)] (or (constant? x) (bound x))) (supply (:name a)))
                             :test (every? bound (vars-of a))
                             :fn (every? bound (filter variable? (:args a)))
                             :not (every? #(or (bound %) (= 1 (get (frequencies (mapcat vars-of body)) %))) (vars-of a))
                             true))
            score (fn [a]
                    (let [n (count (filter true? (bound-in a bound))) all (= n (count (:args a)))]
                      (case (:op a)
                        :seed -2
                        (:test :fn :not) -1
                        :db (cond all 0 (pos? n) 1 (range-of a) 2.5 :else 4)
                        :rule (cond (first? a) -3 all 0 (::constant (meta (:name a))) 1.5
                                    (pos? n) 2 as-written? 5 :else 3))))
            ok (filterv ready? todo)
            _ (when (empty? ok) (decline "unbound argument" (mapv vars-of todo)))
            a (apply min-key score (rseq (or (when as-written? (not-empty (filterv #(not (guarded? % todo bound own?)) ok))) ok)))]
        (recur (filterv #(not (identical? a %)) todo) (into bound (vars-of a)) (conj done a))))))

(defn- from-itself
  "The body of rule `p` in the order of `sideways`. If nothing is known, all rows
   of `p` are derived anyway, so calling it costs nothing: it comes first where
   that spares the body to call another rule for everything."
  [p body known supply opts]
  (let [itself? #(and (= :rule (:op %)) (= p (:name %)))
        everything (fn [order]
                     (count (second (reduce (fn [[bound found] a]
                                              [(into bound (vars-of a))
                                               (cond-> found (and (= :rule (:op a)) (not (itself? a)) (not-any? true? (bound-in a bound))) (conj a))])
                                            [(set known) []] order))))
        order (sideways body (set known) supply (constantly false) opts)]
    (if (or (seq known) (not-any? itself? body) (zero? (everything order)))
      order
      (let [other (sideways body #{} supply itself? opts)]
        (if (< (everything other) (everything order)) other order)))))

(defn- ask-of
  "The relation of argument values that rule `p` was asked for."
  [p]
  (symbol (str "ask-" p)))

(defn- pick
  "The arguments that `ad` marks as known (or as unknown, for `want` false)."
  ([ad args] (pick true ad args))
  ([want ad args] (into [] (keep-indexed (fn [i x] (when (= want (nth ad i)) x))) args)))

(defn components [rules]
  (let [as-rules (into {} (map (fn [[n bs]] [n [(into [(list n)] (map (comp list :name)) (mapcat (comp calls :body) bs))]])) rules)]
    (graph/components as-rules (keys rules))))

(defn- magic
  "Rewrite for a goal: `{:rules {name branches} :facts {name rows} :goal atom}`.
   `full-preds` are not asked for anything, and `weaker` tells for a rule and what is
   known of its arguments which of these to ask with."
  [prog goal {:keys [negated-full? full?] :as opts} full-preds weaker]
  (let [supply (required prog true)
        ;; An aggregate that is computed in full needs only what it and the rules it
        ;; calls compute with, and not the inputs that they declare.
        supply (if (some #(folded (first (prog %))) full-preds)
                 (required (update-vals prog (partial mapv #(dissoc % :given))) true)
                 supply)
        ;; not driven by what is known, except for what has to be
        undriven (fn [{:keys [name args]}] (mapv #(contains? (supply name) %) (range (count args))))
        ;; the calls of the recursion that `p` is part of
        scc-of (when (:as-written? opts) (into {} (for [scc (components prog), p scc] [p scc])))
        own (fn [p] (fn [a] (and (= :rule (:op a)) (contains? (scc-of p) (:name a)))))
        out (volatile! {}) seen (volatile! {})
        nm (fn [p ad] (or (get @seen [p ad])
                          (let [n (gensym (str (name p) "/" (apply str (map #(if % "b" "f") ad)) "-"))]
                            (vswap! seen assoc [p ad] n) nil)))
        add! (fn [p b] (vswap! out update p (fnil conj []) b))]
    (letfn [(adorn [p ad]
              (cancel/check!)
              (if-let [n (nm p ad)]
                n
                (let [n (get @seen [p ad]) any? (some true? ad)]
                  (vswap! out update n (fnil identity []))
                  (when any? (vswap! out update (ask-of n) (fnil identity [])))
                  (doseq [{:keys [head body]} (prog p)]
                    (let [known (pick ad head)
                          start (when any? [{:op :rule :name (ask-of n) :args known}])]
                      (loop [todo (from-itself p body known supply (assoc opts :own? (own p))), bound (set known), done (vec start)]
                        (if-let [a (first todo)]
                          (let [inner (if (= :not (:op a)) (:atom a) a)]
                            (if (= :rule (:op inner))
                              (let [full? (or full? (contains? full-preds (:name inner)) (and negated-full? (= :not (:op a))))
                                    ad' (if full? (undriven inner) (weaker (:name inner) (asked-with prog inner (bound-in inner bound))))
                                    n' (adorn (:name inner) ad')
                                    args' (pick ad' (:args inner))
                                    ;; the same question as that of an earlier atom
                                    asked? (some (fn [a] (let [a (if (= :not (:op a)) (:atom a) a)] (and (= n' (:name a)) (= args' (pick ad' (:args a)))))) done)]
                                (when (and (some true? ad') (not asked?) (not (and (= n n') (= args' known))))
                                  (add! (ask-of n') {:head args' :body (without-fold done)}))
                                (recur (rest todo) (if (= :not (:op a)) bound (into bound (vars-of a)))
                                       (conj done (if (= :not (:op a)) (assoc a :atom (assoc inner :name n')) (assoc a :name n')))))
                              (recur (rest todo) (if (= :not (:op a)) bound (into bound (vars-of a))) (conj done a))))
                          (do (when-not (every? bound (filter variable? head)) (decline "rule argument never bound" head))
                              ;; a recursive call with the same known arguments
                              ;; holds rows for arguments that were asked for only
                              (add! n {:head head
                                       :body (if (some #(and (= n (:name %)) (= known (pick ad (:args %)))) done)
                                               (vec (remove #(= (ask-of n) (:name %)) done))
                                               done)}))))))
                  n)))]
      (let [ad (if (or full? (contains? full-preds (:name goal))) (undriven goal) (weaker (:name goal) (asked-with prog goal (mapv constant? (:args goal)))))
            _ (when-not (every? ad (supply (:name goal))) (decline "rule argument never bound" goal))
            n (adorn (:name goal) ad)]
        {:rules @out :goal (assoc goal :name n) :ask (ask-of n)
         :adorned (into {} (map (fn [[[p ad] n]] [n [p ad]])) @seen)
         :facts (if (some true? ad) {(ask-of n) [(mapv :value (pick ad (:args goal)))]} {})}))))

(defn- passes-through?
  "Is the branch either a base case, or one recursive call that takes the unknown
   arguments of the head and finds nothing else for them?"
  [known recursive {:keys [head body]}]
  (or (empty? recursive)
      (let [c (first recursive)
            free (remove (set known) head)
            elsewhere (into (set known) (mapcat vars-of) (remove #(= c %) body))]
        (and (= 1 (count recursive))
             (some #(= c %) body)
             (= free (remove elsewhere (:args c)))
             (= (count free) (count (remove elsewhere free)))))))

(defn- linear
  "Where the recursion only changes the known arguments and passes the unknown
   ones through, `p(b,f) :- step(b,b'), p(b',f)`, every value asked for leads to
   answers of the call that asked first. So collect the values, each with the
   arguments of that first call, and read the base branches once per value, not
   once per pair of values. A goal with constants needs no such origin."
  [{:keys [rules goal adorned] :as prog}]
  (let [entry (:body (first (rules (:name goal))))
        call (when (= :seed (:op (first entry))) (first (filter #(= :rule (:op %)) entry)))
        target (or call goal)
        scc (first (filter #(contains? % (:name target)) (components rules)))
        preds (filter adorned scc)
        scc? (set preds)
        recursive (fn [b] (filter #(scc? (:name %)) (calls (:body b))))
        known (fn [p b] (:args (first (filter #(= (ask-of p) (:name %)) (:body b)))))
        ad-of (fn [p] (second (adorned p)))]
    (if-not (and (seq preds)
                 (every? #(contains? rules (ask-of %)) preds)
                 (some #(some (comp seq recursive) (rules %)) preds)
                 (every? (fn [p] (every? #(passes-through? (known p %) (recursive %) %) (rules p))) preds)
                 (if call (every? variable? (:args call)) (some variable? (:args goal))))
      prog
      (let [ans (gensym "ans-")
            ad (ad-of (:name target))
            ;; the arguments that the caller knew, carried along with every value
            origin (when call (mapv (fn [v] (gensym (str v "_o"))) (pick ad (:args call))))
            from (into {} (map (fn [p] [(ask-of p) (if call (gensym "ask-from-") (ask-of p))])) preds)
            tag (fn [a]
                  (if-let [n (and call (from (:name a)))]
                    (assoc a :name n :args (into origin (:args a)))
                    a))
            with-origin (partial into (vec origin))
            ;; every condition of a rule has to hold for the values it leads to
            steps (for [p preds, b (rules p), c (recursive b)]
                    [(from (ask-of (:name c)))
                     {:head (with-origin (pick (ad-of (:name c)) (:args c)))
                      :body (mapv tag (remove #(= c %) (:body b)))}])
            ;; the call asks for its own arguments
            starts (when call
                     (for [[a n] from, {:keys [head body]} (rules a) :when (= :seed (:op (first body)))]
                       [n {:head (into head head) :body body}]))
            asked (reduce (fn [m [n b]] (update m n conj b)) (zipmap (vals from) (repeat [])) (concat starts steps))
            bases (vec (for [p preds, b (rules p) :when (empty? (recursive b))]
                         {:head (with-origin (remove (set (known p b)) (:head b)))
                          :body (mapv tag (:body b))}))
            rules (-> (apply dissoc rules preds) (into asked) (assoc ans bases))]
        (if call
          (let [answers (assoc call :name ans :args (into (pick ad (:args call)) (pick false ad (:args call))))]
            (assoc prog :rules (update-in rules [(:name goal) 0 :body] (partial mapv #(if (= call %) answers %)))))
          (assoc prog :rules rules
                 :goal (assoc goal :name ans :args (filterv variable? (:args goal)))))))))

(defn- fixed
  "The arguments that rules are asked with which come straight from the goal, as
   `[ask position]`. They have few values, whatever the rules find."
  [{:keys [rules adorned]}]
  (loop [fixed (set (for [[n [_ ad]] adorned, i (range (count (filter true? ad)))] [(ask-of n) i]))]
    (let [given (fn [{:keys [op name args]}]
                  (case op
                    :seed args
                    :rule (keep-indexed (fn [i t] (when (fixed [name i]) t)) args)
                    nil))
          found (fn [i {:keys [head body]}]
                  (let [t (nth head i)] (and (variable? t) (not-any? #{t} (mapcat given body)))))
          less (into #{} (remove (fn [[a i]] (some (partial found i) (rules a)))) fixed)]
      (if (= less fixed) fixed (recur less)))))

(defn- without-end
  "The questions with an argument that functions compute and that no fact limits, so
   that every answer may lead to another question."
  [{:keys [rules]} asks]
  (let [computed? (fn [known i {:keys [head body]}]
                    (let [t (nth head i)]
                      (and (variable? t)
                           (every? (fn [{:keys [op name args]}]
                                     (case op
                                       (:db :seed) (not-any? #{t} args)
                                       :rule (every? (fn [[j x]] (or (not= t x) (known [name j]))) (map-indexed vector args))
                                       true))
                                   body))))
        known (loop [known #{}]
                (let [more (into known (for [[p bs] rules, b bs, i (range (count (:head b))) :when (computed? known i b)] [p i]))]
                  (if (= more known) known (recur more))))]
    (into #{} (comp (map first) (filter asks)) known)))

(defn- pointless
  "Rules asked for values that no known value leads to. Following such demand
   derives nearly everything, once per way of asking.

   With `follow?`, what a recursion has found is worth asking for as well if it
   started from known values. But it can be a lot, so only one column of it: pairs
   can be more than the rows of the rule. And not where demand computes further
   values to ask for, which need not end. Both also hold for what is asked for in
   turn. `prog` has the rules as written.

   `as-written?` follows all demand that ends."
  [prog {:keys [rules adorned] :as asking} {:keys [follow? as-written?]}]
  (let [asks (into {} (keep (fn [[n [p ad]]] (when (some true? ad) [(ask-of n) p]))) adorned)
        known? (fn [a] (or (= :seed (:op a)) (range-of a) (some #(constant? %) (:args (if (= :not (:op a)) (:atom a) a)))))
        ;; the rules with a branch where nothing is known; one without a body
        ;; has only constants. `found?` tells whether
        ;; rows of another rule are.
        widen (fn [wide candidates found?]
                (loop [wide wide]
                  (let [known? (fn [n a] (or (known? a) (and (= :rule (:op a)) (not (wide (:name a))) (found? n (:name a)))))
                        more (into wide (for [n candidates, {:keys [body]} (rules n) :when (and (seq body) (not-any? (partial known? n) body))] n))]
                    (if (= more wide) wide (recur more)))))
        asked? (fn [_ q] (contains? asks q))
        wide (widen #{} (keys asks) asked?)
        scc-of (into {} (for [scc (components prog), p scc] [p scc]))
        called (update-vals prog #(into #{} (comp (mapcat (comp calls :body)) (map :name)) %))
        reached (fn [next from] (loop [seen #{} todo (set from)]
                                  (if (empty? todo) seen (let [seen (into seen todo)] (recur seen (into #{} (comp (mapcat next) (remove seen)) todo))))))
        computes? (fn [p] (and (some (scc-of p) (called p))
                               (some #(and (= :fn (:op %)) (not (:fold %)) (not (same-value? %))) (mapcat :body (mapcat prog (reached called [p]))))))
        wide (cond
               (empty? wide) wide
               as-written? (into #{} (filter (without-end asking asks)) wide)
               (not follow?) wide
               :else
               (let [fixed (fixed asking)
                     open (fn [ask] (count (remove #(fixed [ask %]) (range (count (:head (first (rules ask))))))))
                     ;; what is asked for because of another question
                     leads-to (reduce (fn [m [a q]] (update m q (fnil conj #{}) a)) {}
                                      (for [a (keys asks), {:keys [body]} (rules a), {q :name} body :when (asks q)] [a q]))
                     ;; the recursions that call a rule
                     around (reduce-kv (fn [m p qs] (reduce #(update %1 %2 (fnil into #{}) (scc-of p)) m qs)) {} called)
                     ;; a rule may start from the rows of any other, a question only
                     ;; from those of the recursion that asks
                     found? (fn [n q]
                              (or (asked? n q) (not (asks n)) (contains? (around (asks n)) (first (adorned q)))))]
                 (widen (into #{} (filter (fn [a] (some #(or (computes? (asks %)) (< 1 (open %))) (reached leads-to [a])))) wide) (keys rules) found?)))]
    (into (into #{} (keep asks) wide) (keep (fn [[_ [p ad]]] (when (not-any? true? ad) p))) adorned)))

(defn- asked-by-itself
  "Rules with an aggregate that needs all rows at once, and that are asked for
   what comes from their own values. They are computed in full."
  [{:keys [rules adorned]}]
  (when (some #(some (comp fold-of :body) %) (vals rules))
    (for [scc (components rules), p scc
          :let [f (:f (fold-of (:body (first (rules p)))))]
          :when (and f (not ('#{min max} f)) (scc (ask-of p)))]
      (first (adorned p)))))

(defn- weaker-ways
  "Rules that are asked in two ways where one knows only a part of what the other
   does. The answers to the first have those to the second, so ask only the first
   way: `{[rule known] known}`. Of several, the one that knows the leading arguments:
   what a thing has are mostly fewer rows than what has a value. That can also find
   more than is needed, so a rule may be asked in two ways as they are."
  [{:keys [adorned]}]
  (let [part? (fn [a b] (and (not= a b) (some true? a) (every? true? (map #(or (not %1) %2) a b))))
        ways (update-vals (group-by first (vals adorned)) (partial map second))]
    (into {} (for [[p ads] ways :when (< 2 (count (filter #(some true? %) ads))), ad ads :let [w (last (sort (filter #(part? % ad) ads)))] :when w] [[p ad] w]))))

(defn- follow-demand
  "`magic`, but without the questions that are not worth asking. Nothing is asked of
   the rules `apart`."
  [prog goal {:keys [as-written? apart] :as opts}]
  (loop [full (set apart) weaker {}]
    (let [p (magic prog goal opts full (fn [p ad] (if-let [w (weaker [p ad])] (recur p w) ad)))
          more (-> full (into (pointless prog p opts)) (into (asked-by-itself p)))
          weak (if as-written? weaker (into (weaker-ways p) weaker))]
      (if (and (= more full) (= weak weaker)) p (recur more weak)))))

(defn- stratified? [{:keys [rules]}]
  (every? (fn [scc]
            (not-any? #(and (= :not (:op %)) (scc (:name (:atom %))))
                      (mapcat :body (mapcat rules scc))))
          (components rules)))

;; An aggregate needs all of its rows, so what it reads has to be complete before.
;; Only min and max may also take part in a recursion: a round can replace a value
;; by a better one. What a rule has made of the value before must then be worse as
;; well, and not better or just something else. So the value may only go through
;; functions that keep the order, be compared so that a better one passes as well,
;; and end in an aggregate of the same kind. Vectors compare by their lengths first:
;; the first element of a better one is only known to be better too if all have the
;; same length.

(def ^:private keeps-order
  "For functions, which arguments the result grows with, given all of them."
  (let [all (constantly true)
        numbers (fn [ok?] (fn [args i] (every? #(and (constant? %) (number? (:value %)) (ok? (:value %))) (concat (take i args) (drop (inc i) args)))))]
    {'+ all 'inc all 'dec all 'identity all 'vector all 'long all 'double all
     '- (fn [args i] (and (zero? i) (next args)))
     '* (numbers #(<= 0 %))
     '/ (fn [args i] (and (zero? i) (next args) ((numbers pos?) args i)))
     'quot (fn [args i] (and (zero? i) ((numbers pos?) args i)))}))

(defn- lengths
  "How long the vectors are that rules of a recursion aggregate, for those where all
   have one length: `{rule length}`. `position` tells which argument that is."
  [rules position ps]
  (let [of (fn of [known body t seen]
             (if (constant? t)
               #{(when (vector? (:value t)) (count (:value t)))}
               (let [found (for [{:keys [op f args outs rows name] :as a} body
                                 :let [lengths (cond (and (= :fn op) (= [t] outs) (nil? rows))
                                                     (case f vector #{(count args)}, identity (when-not (seen t) (of known body (first args) (conj seen t))), nil)
                                                     (and (= :rule op) (contains? known name) (= t (nth args (position name)))) (known name))]
                                 :when lengths]
                             lengths)]
                 (or (first found) #{nil}))))
        all (loop [known (zipmap ps (repeat #{}))]
              (let [more (into {} (for [p ps]
                                    [p (into #{} (mapcat (fn [{:keys [body]}] (of known body (first (:args (fold-of body))) #{}))) (rules p))]))]
                (if (= more known) known (recur more))))]
    (into {} (for [[p found] all :when (and (= 1 (count found)) (first found))] [p (first found)]))))

(defn- unsettled
  "What a branch does with an aggregate of its own recursion that needs the final
   value, or nil. `kind` is `min` or `max` for a rule of the recursion."
  [kind-of position length {:keys [head body]}]
  (let [recursive (filter #(and (= :rule (:op %)) (kind-of (:name %))) body)
        ;; values that may still change, and how
        moving (into {} (keep (fn [a] (let [t (nth (:args a) (position (:name a)))] (when (variable? t) [t (kind-of (:name a))])))) recursive)
        ;; vectors of a known length
        even (into #{} (keep (fn [a] (when (length (:name a)) (nth (:args a) (position (:name a)))))) recursive)
        moving (loop [moving moving]
                 (let [more (reduce (fn [m {:keys [op f args outs rows tuple? fold]}]
                                      (let [kinds (into #{} (keep m) args)]
                                        (if (or (not= :fn op) fold (empty? kinds) (contains? m (first outs)))
                                          m
                                          (let [ok? (and (nil? (next kinds)) (not= ::lost (first kinds)) (contains? keeps-order f)
                                                         (every? (fn [[i t]] (or (nil? (m t)) ((keeps-order f) args i))) (map-indexed vector args)))]
                                            ;; the first element of a tuple decides its order
                                            (into (assoc m (first outs) (if (and ok? (or (nil? rows) (and tuple? (= 'identity f) (even (first args))))) (first kinds) ::lost))
                                                  (map #(vector % ::lost)) (rest outs))))))
                                    moving body)]
                   (if (= more moving) moving (recur more))))
        source? (fn [a v] (and (= :rule (:op a)) (kind-of (:name a)) (= v (nth (:args a) (position (:name a)))) (= 1 (count (filter #{v} (:args a))))))
        better? (fn [kind {:keys [f args]} v]
                  (let [[x y & more] args other (if (= v x) y x)]
                    (and (nil? more) (some? y) (not (moving other))
                         (contains? (if (= (= kind 'min) (= v x)) '#{< <=} '#{> >=}) f))))
        fine? (fn [kind v {:keys [op f fold] :as a}]
                (cond (source? a v) true
                      fold (= f kind)
                      (= :fn op) true
                      (= :test op) (better? kind a v)
                      :else false))]
    (or (first (for [a recursive :when (constant? (nth (:args a) (position (:name a))))] [:compared]))
        (first (for [[v kind] moving
                     :let [uses (filter #(some #{v} (:args (if (= :not (:op %)) (:atom %) %))) body)
                           from (+ (count (filter #(source? % v) uses)) (count (filter #(some #{v} (:outs %)) body)))
                           other (first (remove (partial fine? kind v) uses))]
                     :when (or other (< 1 from) (some #{v} head))]
                 [:used (:f other)])))))

(defn- needs-complete
  "Why the aggregates cannot be evaluated in the order of the components, or nil.
   Asking for too much does no harm, so min and max may be asked for what comes
   from their own values. The others are computed once, after all the asking."
  [{:keys [rules adorned]}]
  (let [ask? (into #{} (map ask-of) (keys adorned))]
    (when (some #(some (comp fold-of :body) %) (vals rules))
      (first (for [scc (components rules)
                   :let [folds (into {} (keep (fn [p] (when-let [f (fold-of (:body (first (rules p))))] [p (:f f)]))) scc)
                         position (memoize (fn [p] (folded (first (rules p)))))
                         length (lengths rules position (keys folds))]
                   :when (seq folds)
                   p scc :when (not (ask? p))
                   {:keys [body] :as b} (rules p)
                   :let [inside (filter #(scc (:name %)) (calls body))
                         own (remove #(ask? (:name %)) inside)
                         why (or (when-let [f (and (seq inside) (not ('#{min max nil} (folds p))) (folds p))] [:incomplete f])
                                 (when-let [a (first (filter #(and (folds (:name %)) (not ('#{min max} (folds (:name %))))) own))] [:incomplete (folds (:name a))])
                                 (unsettled #(when (scc %) (folds %)) position length b))]
                   :when why]
               [p why])))))

(defn- in-stages
  "The program without the aggregates in its bodies: `:best` has the rules that
   keep only the best row of a group, `:folds` those whose rows are made at once
   from the rows of another rule."
  [{:keys [rules] :as prog}]
  (let [folding (into {} (keep (fn [[p bs]] (when-let [f (fold-of (:body (first bs)))] [p {:f (:f f) :at (folded (first bs))}]))) rules)
        plain (fn [{:keys [head body]}]
                (let [{[in] :args [out] :outs} (fold-of body)] {:head (mapv #(if (= out %) in %) head) :body (without-fold body)}))
        best? (fn [p] ('#{min max} (:f (folding p))))
        rows-of (into {} (comp (remove best?) (map (fn [p] [p (gensym (str p "-rows-"))]))) (keys folding))]
    (if (empty? folding)
      prog
      (assoc prog
             :best (select-keys folding (filter best? (keys folding)))
             :folds (into {} (map (fn [[p n]] [p (assoc (folding p) :rows n)])) rows-of)
             :rules (into {} (mapcat (fn [[p bs]]
                                       (cond (best? p) [[p (mapv plain bs)]]
                                             (rows-of p) (let [head (mapv (fn [_] (blank)) (:head (first bs)))]
                                                           [[(rows-of p) (mapv plain bs)]
                                                            [p [{:head head :body [{:op :rule :name (rows-of p) :args (assoc head (:at (folding p)) (blank))}]}]]])
                                             :else [[p bs]])))
                          rules)))))

(defn- undecided
  "The rules that depend on their own negation, and those that use them."
  [{:keys [rules]}]
  (let [scc-of (into {} (for [scc (components rules), p scc] [p scc]))
        negates-itself? (fn [p] (some #(and (= :not (:op %)) ((scc-of p) (:name (:atom %)))) (mapcat :body (rules p))))]
    (loop [found (into #{} (comp (filter negates-itself?) (mapcat scc-of)) (keys rules))]
      (let [more (into found (filter (fn [p] (some #(found (:name %)) (mapcat (comp calls :body) (rules p)))))
                       (keys rules))]
        (if (= more found) found (recur more))))))

(defn- alternate
  "Rules that depend on their own negation: read what they negate from a fact
   relation. `:open` maps its name to the rule, and the evaluation fills it. The
   same goes for rules that use such a rule: when they negate it, they need what
   it can at most have, and otherwise what it has for certain."
  [{:keys [rules] :as prog}]
  (let [undecided (undecided prog)
        before (fn [q] (symbol (str "before-" q)))
        open? (fn [a] (and (= :not (:op a)) (undecided (:name (:atom a)))))]
    (assoc prog
           :rules (map-atoms #(if (open? %) (update-in % [:atom :name] before) %) rules)
           :open (into {} (comp (mapcat val) (mapcat :body) (filter open?) (map (comp :name :atom)) (map (juxt before identity)))
                       rules))))

(defn- part
  "A call of a new rule for `atoms`, which goes to `out`, after those it calls."
  [out atoms vs]
  (let [n (gensym "part-")]
    (vswap! out conj [n [{:head (vec vs) :body (vec atoms)}]])
    {:op :rule :name n :args (vec vs)}))

(defn- records
  "Patterns that share an entity nothing else mentions are one record, like a
   call argument with its call, position and variable."
  [out branch]
  (let [others (fn [{:keys [head body]} atoms]
                 (into (set (filter variable? head)) (mapcat vars-of) (remove (set atoms) body)))]
    (reduce (fn [b [e atoms]]
              (let [vs (vec (remove #{e} (distinct (mapcat vars-of atoms))))]
                (if (and (variable? e) (< 1 (count atoms)) (<= 1 (count vs) 4)
                         (not-any? #(some constant? (:args %)) atoms)
                         (not ((others b atoms) e)))
                  (update b :body #(conj (filterv (complement (set atoms)) %) (part out atoms vs)))
                  b)))
            branch
            (group-by (comp first :args) (filter #(= :db (:op %)) (:body branch))))))

(defn- connected
  "Groups of `atoms` that share variables. A test or a negation connects nothing: it
   belongs to the group that has all variables of it which `bound?` holds for, and is a
   group of its own if there is none."
  [atoms bound?]
  (let [guard? (fn [a] (#{:test :not} (:op a)))
        joined (reduce (fn [groups a]
                         (let [vs (set (vars-of a)) near? (fn [g] (some vs (:vars g)))]
                           (conj (filterv (complement near?) groups)
                                 (reduce (fn [x g] {:atoms (into (:atoms g) (:atoms x)) :vars (into (:vars x) (:vars g))})
                                         {:atoms [a] :vars vs} (filter near? groups)))))
                       [] (remove guard? atoms))]
    (map (fn [g] (filterv (set (:atoms g)) atoms))
         (reduce (fn [groups a]
                   (let [vs (filter bound? (vars-of a)) i (first (keep-indexed (fn [i g] (when (and (seq vs) (every? (:vars g) vs)) i)) groups))]
                     (if i (update-in groups [i :atoms] conj a) (conj groups {:atoms [a] :vars #{}}))))
                 joined (filter guard? atoms)))))

(defn- carried
  "Where a rule passes a variable on from one atom, what the other atoms
   contribute is only which key it goes to: `(p ?y ?h) :- …, (p ?x ?h)` needs the
   pairs of ?x and ?y once, not in every round. Atoms that nothing connects get no
   relation together, which would have all pairs of what each of them matches."
  [out scc {:keys [head body] :as b}]
  (let [variables (partial filter variable?)
        once? (fn [t xs] (= 1 (count (filter #{t} xs))))
        binds (fn [a]
                (case (:op a)
                  :fn (variables (:outs a))
                  (:db :rule :seed) (vars-of a)
                  nil))
        without (fn [a t]
                  (let [others (filterv #(not (identical? a %)) body)
                        ;; a function binds something once it has its arguments
                        have (loop [have (into #{} (comp (remove #(= :fn (:op %))) (mapcat binds)) others)]
                               (let [more (into have (comp (filter #(and (= :fn (:op %)) (every? have (variables (:args %))))) (mapcat binds)) others)]
                                 (if (= more have) have (recur more))))
                        bound? (into have (variables (:args a)))
                        groups (connected others bound?)
                        found (filter #(< 1 (count %)) groups)
                        alone (into [] (comp (remove #(< 1 (count %))) cat) groups)
                        made (volatile! [])
                        ;; what the group is asked for: all that is mentioned outside of it
                        asked (fn [group]
                                (let [mine (into #{} (mapcat binds) group)
                                      outside (into (set (variables head)) (mapcat vars-of) (remove (set group) body))]
                                  (filterv #(and (mine %) (outside %)) (distinct (concat (variables head) (mapcat vars-of body))))))]
                    (when (and (seq found)
                               (every? #(<= 1 (count (asked %)) 3) found)
                               (some (set (:args a)) (mapcat asked found))
                               (every? #(or (= t %) (have %)) (variables head))
                               ;; a test or negation must find its variables bound inside the part
                               (every? #(or (have %) (not (some #{%} (:args a))))
                                       (mapcat vars-of (filter #(#{:test :not :fn} (:op %)) others))))
                      [(assoc b :body (-> [a] (into alone) (into (map (fn [g] (part made g (asked g)))) found))) @made])))]
    (if-let [[b' parts] (first (for [a body :when (and (= :rule (:op a)) (scc (:name a)))
                                     t (distinct (:args a))
                                     :when (and (variable? t) (once? t head) (once? t (mapcat vars-of body)))
                                     :let [x (without a t)] :when x]
                                 x))]
      (do (vswap! out into parts) b')
      b)))

(defn- split
  "Another way to run a recursive rule, for when it has a lot to do: the part of
   a body that does not change with the rest gets a relation of its own. Such a
   part is derived in full, so `evaluate` changes over only when a rule has read
   about as much as that costs."
  [{:keys [rules] :as prog}]
  (let [recursive? (fn [scc b] (some #(and (= :rule (:op %)) (scc (:name %))) (:body b)))]
    (assoc prog :splits
           (into {} (for [scc (components rules), p scc
                          [n b] (map-indexed vector (rules p))
                          :when (recursive? scc b)
                          :let [out (volatile! [])
                                b' (carried out scc (records out b))]
                          :when (seq @out)]
                      [[p n] {:body (:body b') :parts @out}])))))

(defn- needed
  "Only the rules that the goal can reach."
  [{:keys [rules goal] :as prog}]
  (loop [seen #{} todo #{(:name goal)}]
    (if (empty? todo)
      (assoc prog :rules (select-keys rules seen))
      (let [seen (into seen todo)]
        (recur seen (into #{} (comp (mapcat rules) (mapcat (comp calls :body)) (map :name) (remove seen)) todo))))))

(defn- seeded
  "A goal that starts from rows the caller already has: `seeds` is a list of
   [vars rows], and only answers that join with all of them are wanted."
  [prog goal seeds]
  (let [atoms (mapv (fn [[vs _]] {:op :seed :name (gensym "seed-") :args (vec vs)}) seeds)]
    (conj (starting-with prog (filter variable? (:args goal)) atoms goal) (zipmap (map :name atoms) (map second seeds)))))

(defn required-arguments
  "Positions that a call of rule `name` has to supply, because the rule computes
   with them, and those that it only passes on."
  [rules name]
  (try (let [prog (parse rules [name (count (analyze/rule-params (ffirst (rules name))))]) needed ((required prog false) name)]
         {:needed needed :passed (set/difference ((required prog true) name) needed)})
       (catch #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) e (when-not (declined e) (throw e)))))

(defn- set-apart
  "A call of a recursion with a constant, as `(reach 1 ?y)` in the body of another rule,
   is a goal of its own: what is known does not depend on where it is called. So
   `linear` can apply to it. Answers the program, where such calls name new rules, and
   the names of these."
  [prog]
  (let [scc-of (into {} (for [scc (components prog), p scc] [p scc]))
        recursive? (memoize (fn [p] (boolean (some #((scc-of p) (:name %)) (mapcat (comp calls :body) (prog p))))))
        made (volatile! {}) out (volatile! {})
        apart (fn [{:keys [name args]}]
                (let [args (mapv #(if (constant? %) % (gensym "?_")) args)
                      goal {:op :rule :name name :args args}
                      asked (follow-demand prog goal {:follow? true})
                      {:keys [goal rules facts] :as values} (linear asked)]
                  (when-not (identical? asked values)
                    (vswap! out into (reduce-kv (fn [m n rows] (if (contains? m n) (update m n into (map (fn [row] {:head (mapv ->C row) :body []})) rows) m))
                                                (update-vals (:rules (needed values)) vec) facts))
                    (vary-meta (:name goal) assoc ::constant true))))
        call (fn call [p {:keys [op name args] :as a}]
               (if (and (= :rule op) (some constant? args) (some variable? args) (recursive? name) (not ((scc-of name) p)))
                 (let [k [name (mapv #(when (constant? %) %) args)]
                       n (if (contains? @made k)
                           (@made k)
                           ;; it may need another argument from where it is called
                           (let [n (try (apart a) (catch #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) e (when-not (declined e) (throw e))))]
                             (vswap! made assoc k n)
                             n))]
                   (if n (assoc a :name n :args (filterv variable? args)) a))
                 (if (= :not op) (update a :atom (partial call p)) a)))
        prog (into {} (map (fn [[p bs]] [p (mapv (fn [b] (update b :body (partial mapv (partial call p)))) bs)])) prog)]
    [(into prog @out) (keys @out)]))

(defn rewrite
  "`entity?` says if a literal at a place names an entity: `(entity? src place value)`
   with ::entity, ::attribute, ::any, or the attribute whose value it is. `:full` of
   the result is a delay of another program, or nil, that asks for nothing: it is the
   better one if the questions lead nearly everywhere. With `as-written?`, functions
   are called with as little as possible that the rules rule out."
  [rules goal & [{:keys [seeds entity? as-written?] :or {entity? (constantly false)}}]]
  (let [prog (parse rules [(:name goal) (count (:args goal))])
        goal (update goal :args rule-args)
        [prog goal] (names-to-entities prog goal entity?)
        [prog goal] ((specialise (without-tautologies (inline prog))) goal)
        prog (with-ranges (answerable prog))
        [prog apart] (if as-written? [prog nil] (set-apart prog))
        [prog goal facts] (if (seq seeds) (seeded prog goal seeds) [prog goal nil])
        with-facts #(update % :facts merge facts)
        split (if as-written? #(assoc % :splits {}) split)
        fits? (fn [p] (and (stratified? p) (nil? (needs-complete p))))
        ;; what is asked for can make a rule depend on its own negation, or an
        ;; aggregate on itself
        driven (some (fn [opts] (let [p (follow-demand prog goal (assoc opts :as-written? as-written? :apart apart))] (when (fits? p) p)))
                     [{:follow? true} {} {:negated-full? true} {:full? true}])
        full (delay (with-facts (follow-demand prog goal {:full? true :apart apart})))]
    (if driven
      (let [driven (with-facts driven) values (if as-written? driven (linear driven))
            {:keys [rules] :as result} (split (in-stages (needed values)))
            asks? (some #(contains? rules (ask-of %)) (keys (:adorned driven)))]
        ;; Collecting values reads no fact more often than a full run would. Other
        ;; questions can cost more than all answers.
        (cond-> result
          (and asks? (not as-written?) (identical? driven values)) (assoc :full (delay (when (fits? @full) (split (in-stages (needed @full))))))))
      (let [full (needed @full)
            fail! (fn [error why p f]
                    ;; the rule as the user knows it, if it is one
                    (let [p (str (or (first (get-in full [:adorned p])) p))
                          rule (some #(when (or (= p (str %)) (str/starts-with? p (str % "-"))) %) (reverse (sort-by (comp count str) (keys rules))))]
                      (throw (ex-info (str why (when rule (str ": " rule (when f (str ", " f)))))
                                      (cond-> {:error error} rule (assoc :rule rule))))))]
        (when-let [[p [_ f]] (needs-complete full)]
          ;; nothing is asked for here unless a rule cannot do without
          (if-let [q (first (filter #(and (contains? (:rules full) (ask-of %)) (fold-of (:body (first ((:rules full) %))))) (keys (:adorned full))))]
            (fail! :query/unstratified-aggregate "A rule needs a value for one of its arguments before it can aggregate, and gets it from a recursion that uses the result" q nil)
            (fail! :query/unstratified-aggregate "A rule uses an aggregate in the recursion that computes it, in a way that needs its final value" p f)))
        (when-let [p (first (filter #(fold-of (:body (first ((:rules full) %)))) (undecided full)))]
          (fail! :query/unstratified-negation "An aggregate over rows that depend on their own negation is not supported" p nil))
        (split (alternate (in-stages full)))))))
