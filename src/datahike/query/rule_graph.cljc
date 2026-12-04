(ns ^:no-doc datahike.query.rule-graph
  (:require [datahike.query.cancel :as cancel]))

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
