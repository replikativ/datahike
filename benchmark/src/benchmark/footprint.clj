(ns benchmark.footprint
  "Storage footprint, measured the same way on every change: what a fixed
  workload writes, keeps and leaves behind on the :file backend, per
  configuration. Bytes and objects are nearly deterministic (the workload is
  seeded; node addresses are random but fixed-size), so they are gated against
  a committed baseline; timings and heap are recorded only.

    clj -M:bench -m benchmark.footprint                   ; print the results
    clj -M:bench -m benchmark.footprint --assert          ; fail on regression
    clj -M:bench -m benchmark.footprint --write-baseline  ; accept the results

  The baseline is benchmark/footprint-baseline.edn. A change that makes the
  footprint smaller passes and is reported; rewrite the baseline in the same PR
  so the gain is kept. FOOTPRINT_TOLERANCE (default 0.02) is the allowed growth
  of a gated metric. FOOTPRINT_DIR is where the stores go (default: a fresh
  directory under java.io.tmpdir)."
  (:require [clojure.core.async :as async]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.pprint :refer [pprint]]
            [clojure.string :as str]
            [datahike.api :as d]
            [datahike.gc :as gc]
            [datahike.store-keys :as keys]
            [konserve.core :as k]
            [konserve.impl.defaults :as kd])
  (:import [java.io File]
           [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.util Date Random UUID]))

;; ---------------------------------------------------------------------------
;; workload: seeded, so every run writes the same data

(def workload
  {:seed-entities 20000 ; written in batches of :batch
   :batch 1000
   :commits 300         ; then this many small commits
   :insert-ratio 0.5    ; a commit inserts 1-2 entities, or updates 1-10 datoms
   :seed 42})

(def ^:private attrs-per-entity 5)

(def ^:private schema
  [{:db/ident :e/id :db/valueType :db.type/long :db/cardinality :db.cardinality/one
    :db/unique :db.unique/identity}
   {:db/ident :e/name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
   {:db/ident :e/n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
   {:db/ident :e/score :db/valueType :db.type/double :db/cardinality :db.cardinality/one}
   {:db/ident :e/tag :db/valueType :db.type/keyword :db/cardinality :db.cardinality/one
    :db/index true}])

(def ^:private tags [:alpha :beta :gamma :delta :epsilon :zeta :eta :theta])

(defn- rand-name [^Random r]
  (let [sb (StringBuilder.)]
    (dotimes [_ 16] (.append sb (char (+ 97 (.nextInt r 26)))))
    (.toString sb)))

(defn- entity [^Random r id]
  {:e/id id :e/name (rand-name r) :e/n (long (.nextInt r 1000000))
   :e/score (.nextDouble r) :e/tag (nth tags (.nextInt r (count tags)))})

(defn- update-datom [^Random r n]
  (let [id (long (.nextInt r (int n)))]
    (case (.nextInt r 3)
      0 [:db/add [:e/id id] :e/n (long (.nextInt r 1000000))]
      1 [:db/add [:e/id id] :e/score (.nextDouble r)]
      2 [:db/add [:e/id id] :e/tag (nth tags (.nextInt r (count tags)))])))

;; ---------------------------------------------------------------------------
;; configurations

(def scenarios
  "What is measured: the default a new database gets, and the settings whose
  footprint we care about next to it."
  [[:default {}]
   [:uncompressed {:store {:config {:encoding {:compressor {:type :none}}}}}]
   [:no-history {:keep-history? false}]])

(defn- db-config [^String path overrides]
  (-> {:schema-flexibility :write
       :keep-history? true
       :writer {:backend :self :writer-ownership :exclusive}}
      (merge (dissoc overrides :store))
      (assoc :store (merge {:backend :file :path path :id (UUID/randomUUID)}
                           (:store overrides)))))

;; ---------------------------------------------------------------------------
;; measuring

(defn- key-file ^File [^String path k] (io/file path (kd/key->store-key k)))

(defn- count-writes!
  "Count every object written to `store` and its size on disk, into `counters`."
  [store ^String path counters]
  (let [stat! (fn [k] (swap! counters #(-> % (update :objects inc)
                                           (update :bytes + (.length (key-file path k))))))]
    (k/add-write-hook! store ::footprint
                       (fn [{:keys [api-op key kvs]}]
                         (case api-op
                           :multi-assoc (doseq [kk (if (map? kvs) (keys kvs) (map first kvs))]
                                          (stat! kk))
                           (:assoc :assoc-in :update-in :update :bassoc) (stat! key)
                           nil)))))

(defn- dir-bytes [^String path]
  (transduce (comp (filter #(.isFile ^File %)) (map #(.length ^File %)))
             + 0 (file-seq (io/file path))))

(def ^:private far-future (Date. (long 4.0e12)))

(defn- live
  "Objects and bytes the head needs: the collector's own reachability walk from
  the head, with no older commit kept."
  [conn ^String path]
  (let [db @conn
        res (@#'gc/reachable-in-branch (:store db) (keys/branch (get-in db [:config :branch])) far-future
                                       (:config db) (@#'gc/new-walk-state) {:sync? true :require-head? true})
        ks (conj (into (:reachable res) (:store-refs res)) keys/branches)]
    {:objects (count ks)
     :bytes (transduce (map #(.length (key-file path %))) + 0 ks)}))

(defn- heap-mb []
  (dotimes [_ 3] (System/gc))
  (let [rt (Runtime/getRuntime)]
    (Math/round (/ (- (.totalMemory rt) (.freeMemory rt)) 1048576.0))))

(defn- <!!! [ch]
  (let [v (async/<!! ch)]
    (when (instance? Throwable v) (throw v))
    v))

(defn- ratio [a b] (if (pos? b) (/ (Math/round (* 1000.0 (/ (double a) b))) 1000.0) 0.0))

(defn run-scenario
  "Measure one configuration on a fresh store under `root`."
  [root [label overrides]]
  (let [{:keys [seed-entities batch commits insert-ratio seed]} workload
        path (str root "/" (name label))
        cfg (db-config path overrides)
        r (Random. seed)
        counters (atom {:objects 0 :bytes 0})]
    (d/create-database cfg)
    (let [conn (d/connect cfg)
          _ (count-writes! (:store @conn) path counters)
          _ (d/transact conn schema)
          _ (doseq [start (range 0 seed-entities batch)]
              (d/transact conn (mapv #(entity r %) (range start (min seed-entities (+ start batch))))))
          seeded @counters
          _ (reset! counters {:objects 0 :bytes 0})
          t0 (System/nanoTime)
          n (loop [i 0 n seed-entities]
              (if (= i commits)
                n
                (if (< (.nextDouble r) insert-ratio)
                  (let [k (inc (.nextInt r 2))]
                    (d/transact conn (mapv #(entity r (+ n %)) (range k)))
                    (recur (inc i) (+ n k)))
                  (do (d/transact conn (vec (repeatedly (inc (.nextInt r 10)) #(update-datom r n))))
                      (recur (inc i) n)))))
          commit-ms (/ (- (System/nanoTime) t0) 1e6 commits)
          written @counters
          datoms (* attrs-per-entity n)
          head (live conn path)
          store-bytes (dir-bytes path)
          heap (heap-mb)
          _ (<!!! (gc/gc-storage! @conn (Date.) {:min-age-ms 0}))
          collected (dir-bytes path)]
      (d/release conn)
      (d/delete-database cfg)
      {:seed/bytes (:bytes seeded)
       :seed/objects (:objects seeded)
       :commit/bytes (quot (:bytes written) commits)
       :commit/objects (ratio (:objects written) commits)
       :live/bytes (:bytes head)
       :live/objects (:objects head)
       :live/bytes-per-datom (ratio (:bytes head) datoms)
       :store/bytes store-bytes
       :store/amplification (ratio store-bytes (:bytes head))
       :gc-head-only/bytes collected
       :commit/ms (/ (Math/round (* 100.0 commit-ms)) 100.0)
       :heap/mb heap})))

;; ---------------------------------------------------------------------------
;; the gate

(def gated
  "Metrics that fail the gate when they grow beyond the tolerance."
  [:seed/bytes :seed/objects :commit/bytes :commit/objects :live/bytes
   :store/bytes :gc-head-only/bytes])

(def baseline-file "benchmark/footprint-baseline.edn")

(defn compare-to-baseline
  "[regressions improvements] of `results` against `baseline`, each a seq of
  [scenario metric baseline-value value]."
  [baseline results tolerance]
  (let [rows (for [[s ms] results, m gated
                   :let [b (get-in baseline [s m]) v (get ms m)]
                   :when (and b v (pos? b))]
               [s m b v (/ (double (- v b)) b)])]
    [(filter #(> (peek %) tolerance) rows)
     (filter #(< (peek %) (- tolerance)) rows)]))

(defn- fmt-row [[s m b v d]]
  (format "  %-13s %-20s %12d -> %12d  (%+.1f%%)" (name s) (str m) (long b) (long v) (* 100 d)))

(defn -main [& args]
  (let [args (set args)
        tolerance (Double/parseDouble (or (System/getenv "FOOTPRINT_TOLERANCE") "0.02"))
        root (or (System/getenv "FOOTPRINT_DIR")
                 (str (Files/createTempDirectory "datahike-footprint" (make-array FileAttribute 0))))
        results (into (sorted-map) (map (juxt first #(run-scenario root %))) scenarios)]
    (println (str "Footprint, " (:seed-entities workload) " entities then "
                  (:commits workload) " commits, :file backend:"))
    (pprint results)
    (cond
      (args "--write-baseline")
      (do (spit baseline-file (with-out-str (pprint results)))
          (println "wrote" baseline-file))

      (args "--assert")
      (let [baseline (edn/read-string (slurp baseline-file))
            [worse better] (compare-to-baseline baseline results tolerance)]
        (when (seq better)
          (println (format "\nSmaller than the baseline by more than %.0f%%; keep the gain with --write-baseline:"
                           (* 100 tolerance)))
          (run! (comp println fmt-row) better))
        (if (seq worse)
          (do (println (format "\nFootprint grew by more than %.0f%%:" (* 100 tolerance)))
              (run! (comp println fmt-row) worse)
              (println "\nIf the growth is intended, rewrite the baseline with --write-baseline in the same change.")
              (shutdown-agents)
              (System/exit 1))
          (println (str "\nFootprint within " (Math/round (* 100 tolerance)) "% of " baseline-file)))))
    (shutdown-agents)
    (System/exit 0)))
