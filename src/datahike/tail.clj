(ns datahike.tail
  "PROTOTYPE — commit tail. Not for merge.

   With root fusion and diff-buf at a large budget, a non-structural commit changes
   nothing in the store except the index roots, and root fusion already inlines those
   in the db record. This namespace replaces the inlined roots by a reference to a
   CHECKPOINT commit record (which holds complete roots) plus the exact patches that
   lead from the checkpoint's roots to this commit's roots.

   The patch is positional and structural over the root's stored form (`node->blob`),
   with datoms compared as full [e a v tx added] tuples. It involves no comparator and
   no knowledge of the tree: folding reproduces the root diff-buf would have stored.

   Records are slim. The COMMIT record carries only its own delta, the sealed segments
   before it, and a `:prev` link to the previous commit of the current unsealed run. The
   HEAD (db) record carries the sealed segments and the unsealed deltas inline, so
   opening the head needs no chain walk. A SEGMENT is an immutable object holding a
   sealed run of deltas.

   Flushing is steered through persistent-sorted-set's `Branch/STORE_BUDGETS`
   {root, below}. Between checkpoints only the root buffers ({MAX, 0}): a structural
   commit writes its path with every buffered sibling flushed. A checkpoint flushes
   down to `checkpoint-budgets`; [0 0] leaves no buffer anywhere, larger budgets keep
   the smallest diffs buffered (in the root and in the branches it writes).

   Limits of the prototype: JVM only; GC does not understand tail records or segments;
   sealing is by commit count, not bytes; segment reads are sequential."
  (:require [konserve.core :as k]
            [datahike.datom :as dd]
            [org.replikativ.persistent-sorted-set.impl.nodes :as nodes])
  (:import [datahike.datom Datom]
           [org.replikativ.persistent_sorted_set ANode Branch]))

(def checkpoint-every
  "nil = tail off. n = flush the trees and write complete roots at least every n commits."
  (atom nil))

(def checkpoint-entries
  "nil, or: checkpoint once the tail holds at least this many buffered datom changes
   (counted over all indices), whatever the commit count."
  (atom nil))

(def checkpoint-budgets
  "[root below]: how many buffered entries a checkpoint may keep in the root and in
   each branch it writes. [0 0] flushes everything."
  (atom [0 0]))

(def seal-every
  "Seal the head record's inline deltas into a segment once there are this many."
  (atom 8))

(def root-keys [:eavt-root :aevt-root :avet-root
                :temporal-eavt-root :temporal-aevt-root :temporal-avet-root])

;; ---- canonical blob: datoms as tuples ----

(defn- canon [x]
  (cond (instance? Datom x) [::d (.-e ^Datom x) (.-a ^Datom x) (.-v ^Datom x)
                             (dd/datom-tx x) (dd/datom-added x)]
        (map? x) (persistent! (reduce-kv (fn [a kk v] (assoc! a kk (canon v))) (transient {}) x))
        (sequential? x) (mapv canon x)
        (instance? java.util.List x) (mapv canon x)
        (and (some? x) (.isArray (class x))) (mapv canon x)
        :else x))

(defn- datom-tuple? [x] (and (vector? x) (= ::d (nth x 0 nil))))

(defn- decanon [x]
  (cond (datom-tuple? x) (let [[_ e a v tx added] x] (dd/datom e a v tx added))
        (map? x) (persistent! (reduce-kv (fn [a kk v] (assoc! a kk (decanon v))) (transient {}) x))
        (vector? x) (mapv decanon x)
        :else x))

;; ---- exact structural patch ----

(defn- vec-patch [ov nv]
  (let [os (set ov) ns (set nv)]
    {:del (vec (keep-indexed (fn [i x] (when-not (ns x) i)) ov))
     :ins (vec (keep-indexed (fn [i x] (when-not (os x) [i x])) nv))}))

(defn- vec-apply [ov {:keys [del ins]}]
  (let [ds (set del)
        kept (keep-indexed (fn [i x] (when-not (ds i) x)) ov)]
    (loop [out (transient []) kept (seq kept) ins (seq ins) i 0]
      (cond
        (and ins (= i (nth (first ins) 0))) (recur (conj! out (nth (first ins) 1)) kept (next ins) (inc i))
        kept (recur (conj! out (first kept)) (next kept) ins (inc i))
        :else (persistent! out)))))

(declare patch)

(defn- map-patch [o n]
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
    (and (vector? o) (vector? n) (not (datom-tuple? o)) (not (datom-tuple? n)))
    (let [p (vec-patch o n)]
      (if (and (< (+ (count (:del p)) (count (:ins p))) (count n))
               (= (vec-apply o p) n))
        {:v p}
        {:r n}))
    :else {:r n}))

(defn apply-patch [o p]
  (cond
    (contains? p :r) (:r p)
    (contains? p :v) (vec-apply o (:v p))
    :else (let [o (apply dissoc o (:gone p))]
            (reduce-kv (fn [a kk sp] (assoc a kk (apply-patch (get a kk) sp))) o (:m p)))))

;; ---- writer state ----

(defonce ^:private state
  ;; {[store-id branch] {:head cid :base cid :n commits-since-base
  ;;                     :segments [addr ..] :inline [delta ..] :blobs {root-key blob}
  ;;                     :plan :root|:flush}}
  (atom {}))

(defn- root-blobs [record]
  (into {} (for [rk root-keys
                 :let [n (get record rk)]
                 :when (instance? ANode n)]
             [rk (assoc (canon (nodes/node->blob n)) ::branch? (instance? Branch n))])))

(defn reset-state! [] (reset! state {}))

(defn with-store-mode
  "Runs `f` (the index flush) under the store mode this commit needs, and remembers the
   decision for `encode`. A commit continues the tail only if it extends the commit
   this writer encoded last; anything else — first commit, restart, a failed commit —
   is a checkpoint."
  [store-id branch parents f]
  (if-let [n @checkpoint-every]
    (let [skey [store-id branch]
          st (get @state skey)
          continues? (and st
                          (contains? (set parents) (:head st))
                          (< (:n st) (dec n))
                          (or (nil? @checkpoint-entries)
                              (< (:entries st 0) @checkpoint-entries)))
          plan (if continues? :root :flush)]
      (swap! state assoc-in [skey :plan] plan)
      (.set Branch/STORE_BUDGETS
            (if continues?
              (int-array [Integer/MAX_VALUE 0])
              (int-array @checkpoint-budgets)))
      (try (f) (finally (.remove Branch/STORE_BUDGETS))))
    (f)))

(defn encode
  "Called by commit! with the record about to be written under `cid`. Returns
   {:commit-record .. :head-record .. :extra-kvs [[k v] ..]}; the extra kvs (a sealed
   segment) must be written before either record."
  [store-id branch cid record]
  (if @checkpoint-every
    (let [blobs (root-blobs record)
          skey [store-id branch]
          st (get @state skey)
          tail? (and (= :root (:plan st))
                     (seq blobs)
                     (= (set (keys blobs)) (set (keys (:blobs st)))))]
      (if-not tail?
        (do (swap! state assoc skey {:head cid :base cid :n 0 :entries 0 :segments [] :inline []
                                     :blobs blobs})
            {:commit-record record :head-record record :extra-kvs []})
        (let [delta (decanon (into {} (for [[rk b] blobs
                                            :let [o (get (:blobs st) rk)]
                                            :when (not= o b)]
                                        [rk (patch o b)])))
              inline (conj (:inline st) delta)
              seal? (>= (count inline) @seal-every)
              seg-addr (when seal? (java.util.UUID/randomUUID))
              segments' (cond-> (:segments st) seal? (conj seg-addr))
              inline' (if seal? [] inline)
              bare (apply dissoc record root-keys)]
          (swap! state assoc skey (assoc st :head cid :n (inc (:n st))
                                         :entries (+ (:entries st 0)
                                                     (count (filter #(instance? Datom %)
                                                                    (tree-seq coll? seq delta))))
                                         :segments segments' :inline inline' :blobs blobs))
          {:commit-record (assoc bare :tail {:base (:base st)
                                             :segments (:segments st)
                                             :prev (when (seq (:inline st)) (:head st))
                                             :delta delta})
           :head-record (assoc bare :tail {:base (:base st)
                                           :segments segments'
                                           :inline inline'})
           :extra-kvs (if seal? [[seg-addr {:tail/segment inline}]] [])})))
    {:commit-record record :head-record record :extra-kvs []}))

(defn- get! [store kk what]
  (or (k/get store kk nil {:sync? true})
      (throw (ex-info (str "Commit tail: " what " is missing.") {:key kk}))))

(defn- tail-deltas
  "All deltas from the checkpoint to this record, oldest first."
  [store {:keys [segments inline prev delta] :as tail}]
  (let [sealed (mapcat #(:tail/segment (get! store % "segment")) segments)]
    (if (contains? tail :inline)
      (concat sealed inline)
      (concat sealed
              (loop [acc (list delta) prev prev]
                (if prev
                  (let [t (:tail (get! store prev "previous commit record"))]
                    (recur (conj acc (:delta t)) (:prev t)))
                  acc))))))

(defn decode
  "Called by stored->db. Turns a tail record back into one with complete roots."
  [store record]
  (if-let [tail (:tail record)]
    (let [base-rec (get! store (:base tail) "checkpoint record")
          bf (or (:datahike/branching-factor store) 512)
          ctx (nodes/reader-context {:default-bf bf})
          blobs (reduce (fn [bs delta]
                          (reduce-kv (fn [bs rk p] (assoc bs rk (apply-patch (get bs rk) p)))
                                     bs (canon delta)))
                        (root-blobs base-rec)
                        (tail-deltas store tail))
          roots (into {} (for [[rk b] blobs]
                           [rk (let [blob (decanon (dissoc b ::branch?))]
                                 (if (::branch? b)
                                   (nodes/blob->branch ctx blob)
                                   (nodes/blob->leaf ctx blob)))]))]
      (-> record (dissoc :tail) (merge roots)))
    record))


(defn deps
  "Store keys a tail record depends on besides tree nodes: its checkpoint record, its
   segments, and the commit records on its :prev chain. nil for a non-tail record."
  [store record]
  (when-let [{:keys [base segments prev]} (:tail record)]
    (into (into #{base} segments)
          (loop [acc [] prev prev]
            (if prev
              (recur (conj acc prev) (:prev (:tail (get! store prev "previous commit record"))))
              acc)))))
