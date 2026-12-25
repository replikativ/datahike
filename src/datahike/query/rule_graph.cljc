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

(defn- dependencies [rules rule]
  (into #{} (comp (mapcat rest) (map first) (filter #(contains? rules %))) (rules rule)))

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
                  (let [deps (dependencies rules v)]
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

(defn recursive-group? [rules group]
  (let [r (first group)]
    (or (> (count group) 1) (contains? (dependencies rules r) r))))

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
                       (reaches? rules #{rule} clause)))]
    (loop [todo (list branch), done [], n 0]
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
