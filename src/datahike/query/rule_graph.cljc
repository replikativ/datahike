(ns ^:no-doc datahike.query.rule-graph
  (:require [datahike.query.analyze :as analyze]
            [datahike.query.cancel :as cancel]))

(defn- called-rules
  "The rules that `form` calls at any depth."
  [rules form]
  (into #{} (comp (filter sequential?) (map first) (filter #(contains? rules %)))
        (tree-seq sequential? seq form)))

(defn reaches?
  "Can evaluating `form` call a rule of `group`?"
  [rules group form]
  (loop [todo (called-rules rules form), seen #{}]
    (if-let [r (first todo)]
      (or (contains? group r)
          (let [seen (conj seen r)]
            (recur (into (disj todo r) (remove seen) (called-rules rules (rules r))) seen)))
      false)))

(defn- calls
  "The names of the rules that a rule calls, one for each call, also inside `or` and `not`."
  [rules rule tick]
  (let [found (volatile! [])]
    (loop [todo (into () (mapcat rest) (rules rule))]
      (tick)
      (when-let [clause (peek todo)]
        (let [todo (pop todo) head (when (sequential? clause) (first clause))]
          (cond (contains? rules head) (do (vswap! found conj head) (recur todo))
                ('#{and or or-join not not-join} head) (recur (into todo (rest clause)))
                ;; `($src or …)` and `($src rule …)`
                (and (symbol? head) (= \$ (first (name head)))) (recur (conj todo (rest clause)))
                ;; a branch that is a vector of clauses
                (and (vector? clause) (analyze/branch-group? clause)) (recur (into todo clause))
                :else (recur todo)))))
    @found))

(defn- dependencies [rules rule tick] (set (calls rules rule tick)))

(defn- postorder [neighbors roots seen tick]
  (loop [stack (mapv #(vector % false) roots), seen seen, order []]
    (if-let [[v exit?] (peek stack)]
      (let [stack (pop stack)]
        (tick)
        (cond
          exit? (recur stack seen (conj order v))
          (contains? seen v) (recur stack seen order)
          :else (recur (into (conj stack [v true]) (map #(vector % false)) (neighbors v))
                       (conj seen v) order)))
      [seen order])))

(defn components
  "Strongly connected rule groups reachable from roots, dependencies first.
   Kosaraju's two depth-first passes both use an explicit stack."
  [rules roots]
  (let [tick (cancel/ticker)
        callers (volatile! {})
        callees (fn [v]
                  (let [deps (dependencies rules v tick)]
                    (doseq [w deps] (vswap! callers update w (fnil conj []) v))
                    deps))
        [_ order] (postorder callees roots #{} tick)]
    (loop [roots (rseq order), seen #{}, groups ()]
      (if-let [v (first roots)]
        (if (contains? seen v)
          (recur (next roots) seen groups)
          (let [[seen group] (postorder @callers [v] seen tick)]
            (recur (next roots) seen (conj groups (set group)))))
        groups))))

(defn recursive-group?
  "Does the group have to be evaluated on its own? A rule that aggregates needs
   all rows of its body, so it cannot be put in place of a call either."
  [rules group]
  (let [r (first group)]
    (or (> (count group) 1) (analyze/aggregates? (rules r)) (contains? (dependencies rules r (cancel/ticker)) r))))

(defn repeating
  "The rules that are not recursive but call the same recursion more than once,
   also through other rules. In place of a call, their clauses would evaluate it
   each time. `groups` are all `components`, dependencies first."
  [rules groups]
  (let [tick (cancel/ticker)
        ;; {rule {first rule of a recursion: calls, 2 for many}}
        reached (reduce (fn [reached group]
                          (if (recursive-group? rules group)
                            (into reached (map (fn [r] [r {(first group) 1}])) group)
                            (let [r (first group)]
                              (assoc reached r (transduce (map reached) (completing (partial merge-with #(min 2 (+ %1 %2)))) {} (calls rules r tick))))))
                        {} groups)]
    (into #{} (keep (fn [[r counts]] (when (some #{2} (vals counts)) r))) reached)))

(defn with-aggregates
  "The rules that have an aggregate, and the recursive ones that use such a rule."
  [rules]
  (let [aggregates (into #{} (keep (fn [[r branches]] (when (analyze/aggregates? branches) r))) rules)]
    (if (empty? aggregates)
      #{}
      (into aggregates
            (comp (filter #(recursive-group? rules %))
                  (filter (fn [group] (some #(reaches? rules aggregates (mapcat rest (rules %))) group)))
                  cat)
            (components rules (keys rules))))))

(defn- branch-body [branch]
  (cond
    (analyze/branch-group? branch) branch
    (and (seq? branch) (= 'and (first branch))) (rest branch)
    :else [branch]))

(defn- alternatives
  "The clause lists that `clause`, a conjunction or disjunction, stands for.
   Variables local to an `or-join` get a name that `suffix` makes unique."
  [[head & args] suffix]
  (case head
    and     [args]
    or      (map branch-body args)
    or-join (let [declared (into {} (map (juxt identity identity))
                                 (filter analyze/free-var? (flatten (first args))))]
              (map #(branch-body (analyze/rename-rule-vars % declared suffix)) (rest args)))))

(defn- lift-branch
  "The branches that `branch` of `rule` stands for, without recursion inside a
   conjunction or disjunction."
  [rules rule branch]
  (let [nested? (fn [clause]
                  (and (seq? clause)
                       (contains? '#{and or or-join} (first clause))
                       (reaches? rules #{rule} clause)))
        tick (cancel/ticker)]
    (loop [todo (list branch), done [], n 0]
      (tick)
      (if-let [[head & body :as branch] (first todo)]
        (let [[before [clause & after]] (split-with (complement nested?) body)]
          (if clause
            (recur (into (rest todo)
                         (map #(concat [head] before % after))
                         (reverse (alternatives clause (str "or" n))))
                   done (inc n))
            (recur (rest todo) (conj done branch) n)))
        done))))

(defn lift-nested-recursion
  "Rewrite each rule that calls itself, directly or through others, from inside
   an `and`, `or` or `or-join`: every alternative becomes a branch of the rule.
   Recursion is recognized, and ended on cyclic data, only between the clauses
   of a branch. A call inside a `not` stays where it is."
  [rules]
  (reduce-kv (fn [result rule branches]
               (if (some #(some (fn [clause]
                                  (and (seq? clause) (contains? '#{and or or-join} (first clause))))
                                (rest %))
                         branches)
                 (assoc result rule (into [] (mapcat #(lift-branch rules rule %)) branches))
                 result))
             rules rules))

(defn relational-rules
  "The rules of `context` as the relational engine evaluates them, see
   `lift-nested-recursion`. They are worked out when they are first needed."
  [context]
  (force (or (:relational-rules context) (:rules context))))
