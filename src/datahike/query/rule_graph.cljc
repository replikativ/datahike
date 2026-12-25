(ns ^:no-doc datahike.query.rule-graph
  (:require [datahike.query.analyze :as analyze]
            [datahike.query.cancel :as cancel]))

(defn- dependencies
  "The rules that a rule calls, also inside `or` and `not`."
  [rules rule]
  (let [seen (volatile! #{})]
    (loop [todo (into () (mapcat rest) (rules rule))]
      (when-let [clause (peek todo)]
        (let [todo (pop todo) head (when (sequential? clause) (first clause))]
          (cond (contains? rules head) (do (vswap! seen conj head) (recur todo))
                ('#{and or or-join not not-join} head) (recur (into todo (rest clause)))
                ;; `($src or …)` and `($src rule …)`
                (and (symbol? head) (= \$ (first (name head)))) (recur (conj todo (rest clause)))
                ;; a branch that is a vector of clauses
                (and (vector? clause) (analyze/branch-group? clause)) (recur (into todo clause))
                :else (recur todo)))))
    @seen))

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
