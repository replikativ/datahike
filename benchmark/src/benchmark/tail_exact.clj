(ns benchmark.tail-exact
  "Study script (not for merge). Phase 1 of the commit-tail prototype.

   Runs real commits with diff-buf at an effectively unbounded budget, so that a
   non-structural commit writes only the index roots, each holding the COMPLETE
   buffered state. For every commit it computes an exact, positional patch from the
   previous root form to the new one, serializes the patch through the store's own
   serializer and compressor, and checks that folding the patches reproduces the
   stored root form exactly. No comparator is involved: the fold is a structural
   patch, so it is correct iff diff-buf's own root is."
  (:require [benchmark.commit-anatomy :as m]
            [datahike.api :as d]
            [datahike.datom :as dd]
            [konserve.core :as k]
            [konserve.impl.defaults :as kd]
            [clojure.java.io :as io])
  (:import [org.replikativ.persistent_sorted_set Branch PersistentSortedSet]
           [datahike.datom Datom]
           [java.util Random UUID]))

;; ---- canonical root form: datoms as full tuples (Datom equality ignores tx/added) ----

(defn tuple [^Datom x] [::d (.-e x) (.-a x) (.-v x) (dd/datom-tx x) (dd/datom-added x)])
(defn untuple [x] (if (and (vector? x) (= ::d (first x)))
                    (let [[_ e a v tx added] x] (dd/datom e a v tx added))
                    x))

(defn canon [x]
  (cond (instance? Datom x) (tuple x)
        (map? x) (persistent! (reduce-kv (fn [a kk v] (assoc! a kk (canon v))) (transient {}) x))
        (sequential? x) (mapv canon x)
        (and (some? x) (.isArray (class x))) (mapv canon x)
        :else x))

(defn decanon [x]
  (cond (and (vector? x) (= ::d (first x))) (untuple x)
        (map? x) (persistent! (reduce-kv (fn [a kk v] (assoc! a kk (decanon v))) (transient {}) x))
        (vector? x) (mapv decanon x)
        :else x))

(defn root-form [^Branch b]
  (canon {:level (.level b)
          :keys (vec (.keys b))
          :addresses (vec (.addresses b))
          :slots (or (.slotsForStorage b) {})}))

;; ---- exact structural patch ----

(defn vec-patch [ov nv]
  (let [os (set ov) ns (set nv)
        del (vec (keep-indexed (fn [i x] (when-not (ns x) i)) ov))
        ins (vec (keep-indexed (fn [i x] (when-not (os x) [i x])) nv))]
    {:del del :ins ins}))

(defn vec-apply [ov {:keys [del ins]}]
  (let [ds (set del)
        kept (vec (keep-indexed (fn [i x] (when-not (ds i) x)) ov))]
    (loop [out [] kept (seq kept) ins (seq ins) i 0]
      (cond
        (and ins (= i (ffirst ins))) (recur (conj out (second (first ins))) kept (next ins) (inc i))
        kept (recur (conj out (first kept)) (next kept) ins (inc i))
        :else out))))

(declare patch)
(defn map-patch [o n]
  (let [ch (reduce-kv (fn [a kk nv]
                        (let [ov (get o kk ::none)]
                          (cond (= ov nv) a
                                (= ov ::none) (assoc a kk {:r nv})
                                :else (assoc a kk (patch ov nv)))))
                      {} n)
        gone (vec (remove #(contains? n %) (keys o)))]
    (cond-> {:m ch} (seq gone) (assoc :gone gone))))

(defn patch [o n]
  (cond
    (and (map? o) (map? n)) (map-patch o n)
    (and (vector? o) (vector? n) (not= ::d (first o)) (not= ::d (first n)))
    (let [p (vec-patch o n)]
      (if (and (= (vec-apply o p) n)
               (< (+ (count (:del p)) (count (:ins p))) (count n)))
        {:v p}
        {:r n}))
    :else {:r n}))

(defn apply-patch [o p]
  (cond
    (contains? p :r) (:r p)
    (contains? p :v) (vec-apply o (:v p))
    :else (let [o (apply dissoc o (:gone p))]
            (reduce-kv (fn [a kk sp] (assoc a kk (apply-patch (get a kk) sp))) o (:m p)))))

;; ---- harness ----

(defn make [label diff-buf]
  (m/make label {:store {:backend :file :path (str m/root "/" label) :id (UUID/randomUUID)
                         :config {:encoding {:compressor {:type :zstd}}}}
                 :index-config {:diff-buf-size diff-buf}}))

(def root-keys {:eavt :eavt-key :aevt :aevt-key :avet :avet-key
                :temporal-eavt :temporal-eavt-key :temporal-aevt :temporal-aevt-key
                :temporal-avet :temporal-avet-key})

(defn root-forms
  "{index {:addr root-address :form canonical-form}} read back from the store (cold form)."
  [store]
  (let [rec (k/get store :db nil {:sync? true})]
    (into {} (for [[ik rk] root-keys
                   :let [pss (get rec rk)]
                   :when (instance? PersistentSortedSet pss)
                   :let [a (._address ^PersistentSortedSet pss)
                         n (when a (k/get store a nil {:sync? true}))]
                   :when (instance? Branch n)]
               [ik {:addr a :form (root-form n)}]))))

(defn ser-bytes [{:keys [conn path]} v]
  (let [store (:store @conn)]
    (k/assoc store :tail/scratch v {:sync? true})
    (.length (io/file path (kd/key->store-key :tail/scratch)))))

(defn run
  "txs: seq of tx-data. Returns per-commit rows; throws if a fold does not reproduce the root."
  [h txs]
  (let [conn (:conn h) store (:store @conn) log (atom [])
        _ (m/hook! h log)
        empty-ser (ser-bytes h {})
        flen (fn [kk] (.length (io/file (:path h) (kd/key->store-key kk))))
        prev (volatile! (root-forms store))]
    (vec
     (map-indexed
      (fn [i tx]
        (reset! log [])
        (d/transact conn tx)
        (let [ws (vec (distinct (remove #(= :tail/scratch %) @log)))
              cur (root-forms store)
              root-addrs (set (map :addr (vals cur)))
              roots-written (filter root-addrs ws)
              others (remove root-addrs ws)
              patches (into {} (for [[ik {:keys [addr form]}] cur
                                     :let [o (get @prev ik)]
                                     :when (not= (:addr o) addr)]
                                 [ik (if o (patch (:form o) form) {:r form})]))
              _ (doseq [[ik p] patches
                        :let [o (get @prev ik)
                              folded (apply-patch (:form o) p)]]
                  (when (not= folded (:form (get cur ik)))
                    (throw (ex-info "fold mismatch" {:commit i :index ik}))))
              delta-bytes (- (ser-bytes h (decanon patches)) empty-ser)
              other-nodes (remove #(or (keyword? %) (= :db %)) others)
              recs (filter #(or (keyword? %)) others)
              entries (reduce + 0 (for [[_ {:keys [form]}] cur]
                                    (count (filter #(and (vector? %) (= ::d (first %)))
                                                   (tree-seq coll? seq (:slots form))))))]
          (vreset! prev cur)
          {:i i
           :root-bytes (reduce + 0 (map flen roots-written))
           :delta delta-bytes
           :nodes (count other-nodes)
           :node-bytes (reduce + 0 (map flen other-nodes))
           :rec-bytes (reduce + 0 (map flen recs))
           :buffered entries}))
      txs))))

(defn windows [rs w]
  (for [part (partition-all w rs)]
    (let [n (count part) avg (fn [kk] (long (/ (reduce + (map kk part)) n)))]
      {:from (:i (first part)) :actual-roots (avg :root-bytes) :delta (avg :delta)
       :nodes (double (/ (reduce + (map :nodes part)) n)) :node-bytes (avg :node-bytes)
       :recs (avg :rec-bytes) :buffered (:buffered (last part))
       :structural (count (filter #(> (:nodes %) 1) part))})))

(defn updates [n n-entities seed]
  (let [r (Random. seed)] (vec (repeatedly n #(vector (m/update-datom r n-entities))))))

(defn inserts [n start seed]
  (let [r (Random. seed)] (mapv #(vector (m/new-entity r (+ start %))) (range n))))
