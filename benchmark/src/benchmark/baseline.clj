(ns benchmark.baseline
  "Study script (not for merge): the pure copy-on-write baseline with the cheap
   levers on — compression, root fusion — and real group commits (K transactions
   per commit, each with its own tx boundary)."
  (:require [benchmark.commit-anatomy :as m]
            [datahike.api :as d]
            [konserve.core :as k])
  (:import [java.util Random UUID]))

(defn store-cfg [label compressor]
  (cond-> {:backend :file :path (str m/root "/" label) :id (UUID/randomUUID)}
    compressor (assoc :config {:compressor {:type compressor}})))

(defn live-bytes [h]
  (reduce + (for [[_ s] (m/tree-shape h)] (+ (:leaf-bytes s) (:branch-bytes s)))))

(defn single-commits
  "n blocking single-update transactions; bytes and objects per commit."
  [h n n-entities seed]
  (let [log (atom []) r (Random. seed) conn (:conn h)]
    (m/hook! h log)
    (let [per (vec (for [_ (range n)]
                     (do (reset! log [])
                         (d/transact conn [(m/update-datom r n-entities)])
                         (m/classify h @log))))]
      (m/summarize per))))

(defn burst-commits
  "bursts × k async single-update transactions, each burst awaited as a whole, so the
   writer's commit loop groups them. Returns bytes per transaction and the real
   transactions-per-commit ratio (commits counted by writes of the branch head)."
  [h bursts k n-entities seed]
  (let [log (atom []) r (Random. seed) conn (:conn h)]
    (m/hook! h log)
    (reset! log [])
    (dotimes [_ bursts]
      (let [ps (mapv (fn [_] (d/transact! conn {:tx-data [(m/update-datom r n-entities)]})) (range k))]
        (run! deref ps)))
    (let [ws @log
          commits (count (filter #(= :db %) ws))
          cls (m/classify h ws)
          bytes (reduce + (map :bytes cls))
          txs (* bursts k)]
      {:k k :txs txs :commits commits :tx-per-commit (double (/ txs (max 1 commits)))
       :kb-per-tx (/ bytes 1024.0 txs) :objs-per-tx (double (/ (count cls) txs))})))

(defn run-config [label {:keys [compressor fuse?]}]
  (let [h (m/make label (cond-> {:store (store-cfg label compressor)}
                          fuse? (assoc :fuse-index-roots? true)))]
    (try
      (m/seed! h 40000 2000)
      (let [live (live-bytes h)
            s (single-commits h 100 40000 101)
            by (reduce (fn [a [[kk _] v]] (update a kk (fnil + 0.0) (:kb v))) {} (:by s))
            bursts (vec (for [[b k] [[20 10] [5 100] [2 1000]]]
                          (burst-commits h b k 40000 (+ 200 k))))]
        {:label label :live-mb (/ live 1048576.0)
         :kb-per-commit (:kb-per-commit s) :objs-per-commit (:objs-per-commit s) :by by
         :bursts bursts})
      (finally
        (d/release (:conn h))
        (m/del-tree! (clojure.java.io/file (:path h)))))))
