(ns benchmark.tail-compact
  "PROTOTYPE (not for merge): how small can a commit's delta be, and can the root
   patch be rebuilt from less than the literal patch?"
  (:require [benchmark.commit-anatomy :as m]
            [benchmark.tail-replay :as tr]
            [datahike.api :as d]
            [datahike.datom :as dd]
            [datahike.tail :as tail]
            [konserve.core :as k]
            [konserve.impl.defaults :as kd]
            [clojure.java.io :as io])
  (:import [java.util Random UUID]
           [datahike.datom Datom]))

(defonce st (atom nil))

(defn setup! [n-entities every]
  (reset! tail/checkpoint-every nil) (tail/reset-state!)
  (let [ht (tr/make-tail "compact")]
    (m/seed! ht n-entities 2000)
    (reset! tail/checkpoint-budgets [0 0]) (reset! tail/checkpoint-every every)
    (reset! st {:ht ht :r (Random. 5) :n n-entities})
    :ok))

(defn stored-bytes
  "Bytes `v` takes when written through the store's own serializer and compressor."
  [v]
  (let [{:keys [ht]} @st store (:store @(:conn ht)) kk (UUID/randomUUID)]
    (k/assoc store kk v {:sync? true})
    (let [f (io/file (:path ht) (kd/key->store-key kk)) n (.length f)]
      (k/dissoc store kk {:sync? true})
      n)))

(defn step!
  "One commit. Returns {:cid :tx-data :delta :kind}."
  [tx]
  (let [{:keys [ht]} @st conn (:conn ht) store (:store @conn)
        ra (d/transact conn tx)
        cid (get-in ra [:db-after :meta :datahike/commit-id])
        rec (k/get store cid nil {:sync? true})]
    {:cid cid :tx-data (vec (:tx-data ra)) :delta (get-in rec [:tail :delta])
     :kind (if (:tail rec) :tail :checkpoint)}))

(defn upd! [] (let [{:keys [r n]} @st] (step! [(m/update-datom r n)])))

;; ---- 1. pooled encoding: every distinct datom once, the patch refers to it by number ----

(def canon @#'tail/canon)
(def decanon @#'tail/decanon)
(defn- dt? [x] (and (vector? x) (= :datahike.tail/d (nth x 0 nil))))

(defn pool-encode
  "delta -> {:pool [datom-tuple ..] :p patch-with-[:# i]}. Exact and generic."
  [delta]
  (let [pool (volatile! {}) order (volatile! [])
        ref! (fn [t] (or (get @pool t)
                         (let [i (count @order)] (vswap! pool assoc t i) (vswap! order conj t) i)))
        walk (fn walk [x]
               (cond (dt? x) [:# (ref! x)]
                     (map? x) (persistent! (reduce-kv (fn [a kk v] (assoc! a kk (walk v))) (transient {}) x))
                     (vector? x) (mapv walk x)
                     :else x))
        p (walk (canon delta))]
    {:pool (mapv (fn [[_ e a v tx added]] [e a v tx added]) @order) :p p}))

(defn pool-decode [{:keys [pool p]}]
  (let [ds (mapv (fn [[e a v tx added]] [:datahike.tail/d e a v tx added]) pool)
        walk (fn walk [x]
               (cond (and (vector? x) (= :# (nth x 0 nil)) (= 2 (count x))) (nth ds (nth x 1))
                     (map? x) (persistent! (reduce-kv (fn [a kk v] (assoc! a kk (walk v))) (transient {}) x))
                     (vector? x) (mapv walk x)
                     :else x))]
    (decanon (walk p))))

;; ---- 2. estimate: a slot's max-key is stored only when this commit changed it ----
;; A leaf's max key changes only when a datom of this transaction becomes (or stops
;; being) the maximum, so an unchanged max-key is never one of the pool's tx datoms.
;; A reader cannot rebuild the literal root from this without a PSS change (a slot with
;; "max-key unchanged"), so this is a size estimate, not a verified encoding.

(defn strip-unchanged-max [{:keys [pool p]} tx-data]
  (let [txs (set (map (fn [^Datom x] [(.-e x) (.-a x) (.-v x) (dd/datom-tx x) (dd/datom-added x)]) tx-data))
        used (volatile! #{})
        walk (fn walk [x]
               (cond (map? x) (persistent!
                               (reduce-kv (fn [a kk v]
                                            (if (and (= kk :max-key) (vector? v) (= :# (nth v 0 nil))
                                                     (not (txs (nth pool (nth v 1)))))
                                              a
                                              (assoc! a kk (walk v))))
                                          (transient {}) x))
                     (and (vector? x) (= :# (nth x 0 nil)) (= 2 (count x))) (do (vswap! used conj (nth x 1)) x)
                     (vector? x) (mapv walk x)
                     :else x))
        p' (walk p)]
    {:pool (vec (keep-indexed (fn [i t] (when (@used i) [i t])) pool)) :p p'}))

;; ---- 3. floor: the transaction's own datoms plus the tx of each value it replaced ----

(defn logical [delta tx-data]
  (let [absent (->> (tree-seq coll? seq (canon delta))
                    (filter #(and (map? %) (contains? % :absent)))
                    (mapcat :absent) (filter dt?) distinct)]
    {:tx (mapv (fn [^Datom x] [(.-e x) (.-a x) (.-v x) (dd/datom-added x)]) tx-data)
     :t (dd/datom-tx (first tx-data))
     :old (mapv (fn [[_ e a v tx]] tx) absent)}))

(defn measure-one [{:keys [delta tx-data] :as c} i]
  (let [pe (pool-encode delta)]
    {:i i
     :exact? (= (canon (pool-decode pe)) (canon delta))
     :literal (stored-bytes delta)
     :pooled (stored-bytes pe)
     :pooled-nomax (stored-bytes (strip-unchanged-max pe tx-data))
     :logical (stored-bytes (logical delta tx-data))
     :datoms (count (filter dt? (tree-seq coll? seq (canon delta))))
     :distinct (count (:pool pe))}))

(defn run! [n]
  (vec (keep-indexed (fn [i c] (when (= :tail (:kind c)) (measure-one c i)))
                     (repeatedly n upd!))))

(defn summary [rows]
  (let [avg (fn [kk] (/ (Math/round (* 10.0 (/ (reduce + (map kk rows)) (double (count rows))))) 10.0))]
    {:commits (count rows) :all-exact? (every? :exact? rows)
     :literal (avg :literal) :pooled (avg :pooled) :pooled-nomax (avg :pooled-nomax)
     :logical (avg :logical) :datoms (avg :datoms) :distinct (avg :distinct)}))

;; ---- 4. routed logical delta: a reader rebuilds the root's buffer from the datoms ----
;;
;; Stored per commit: POOL = each datom once (the transaction's datoms, the datoms it
;; replaced, and separator keys that a slot needs), and per index a list of
;;   leaf edits  [path count max-key-ref adds dels]   (refs into the pool)
;;   inner slots [path count max-key-ref]
;; `expand` applies that to the previous root (canonical blob) with the index's own
;; comparator. `compact-index` keeps the literal patch for an index whenever `expand`
;; does not reproduce the real root exactly, so the encoding is exact by construction.

(def cmps {:eavt-root dd/cmp-datoms-eavt-quick :aevt-root dd/cmp-datoms-aevt-quick
           :avet-root dd/cmp-datoms-avet-quick
           :temporal-eavt-root dd/cmp-temporal-datoms-eavt-quick
           :temporal-aevt-root dd/cmp-temporal-datoms-aevt-quick
           :temporal-avet-root dd/cmp-temporal-datoms-avet-quick})

(defn- leaf-diff? [d] (and (map? d) (contains? d :present)))
(defn- slot-path [path] (vec (interleave (cons :slots (repeat :diff)) path)))

(defn- slot-seq
  "[[path slot] ..] for every slot in a root blob, parents before children."
  [blob]
  (letfn [(go [path slots]
            (mapcat (fn [[i s]]
                      (let [p (conj path i)]
                        (cons [p s] (when-not (leaf-diff? (:diff s)) (go p (:diff s))))))
                    (sort-by key slots)))]
    (go [] (:slots blob))))

(defn- sorted-datoms [cmp ts]
  (mapv canon (sort cmp (map decanon ts))))

(defn expand
  "prev root blob + one index entry -> new root blob."
  [prev [sc inners leaves] pool cmp]
  (let [at (fn [i] (when i (nth pool i)))
        set-slot (fn [b path cnt mk]
                   (let [sp (slot-path path) old (get-in b sp)]
                     (assoc-in b sp (-> (or old {:measure nil :diff {}})
                                        (assoc :count cnt)
                                        (cond-> (or mk (nil? old)) (assoc :max-key (at mk)))))))
        b (reduce (fn [b [path cnt mk]] (set-slot b path cnt mk)) prev inners)
        b (reduce (fn [b [path cnt mk adds dels]]
                    (let [sp (slot-path path)
                          b (if (get-in b sp) b (assoc-in b sp {:measure nil :diff {:present [] :absent []}}))
                          b (set-slot b path cnt mk)
                          {:keys [present absent]} (:diff (get-in b sp))
                          [present absent] (reduce (fn [[p a] x]
                                                     (if (some #{x} p) [(vec (remove #{x} p)) a] [p (conj a x)]))
                                                   [present absent] (map at dels))
                          [present absent] (reduce (fn [[p a] x]
                                                     (if (some #{x} a) [p (vec (remove #{x} a))] [(conj p x) a]))
                                                   [present absent] (map at adds))]
                      (assoc-in b (conj sp :diff) {:present (sorted-datoms cmp present)
                                                   :absent (sorted-datoms cmp absent)})))
                  b leaves)
        b (assoc b :subtree-count sc)]
    ;; a root-level slot's max key is also the root's separator for that child
    (reduce (fn [b [i s]] (if (and (:max-key s) (< i (count (:keys b))))
                            (assoc-in b [:keys i] (:max-key s)) b))
            b (:slots b))))

(defn compact-index
  "Returns [entry pool'] or nil when the change is not expressible (then: literal patch)."
  [prev new pool-ref! cmp pool-vec]
  (let [slots (slot-seq new)
        ents (for [[path s] slots
                   :let [o (get-in prev (slot-path path))
                         mk (when (or (nil? o) (not= (:max-key o) (:max-key s))) (:max-key s))]]
               (if (leaf-diff? (:diff s))
                 (let [op (set (get-in o [:diff :present])) oa (set (get-in o [:diff :absent]))
                       np (set (get-in s [:diff :present])) na (set (get-in s [:diff :absent]))
                       adds (concat (remove op np) (remove na oa))
                       dels (concat (remove np op) (remove oa na))]
                   (when (or (nil? o) mk (seq adds) (seq dels) (not= (:count o) (:count s)))
                     [:leaf path (:count s) mk adds dels]))
                 (when (or (nil? o) mk (not= (:count o) (:count s)))
                   [:inner path (:count s) mk])))
        ents (remove nil? ents)
        r (fn [t] (when t (pool-ref! t)))
        entry [(:subtree-count new)
               (vec (for [[k path cnt mk] ents :when (= k :inner)] [path cnt (r mk)]))
               (vec (for [[k path cnt mk adds dels] ents :when (= k :leaf)]
                      [path cnt (r mk) (mapv r adds) (mapv r dels)]))]]
    (when (= new (expand prev entry (pool-vec) cmp)) entry)))

(defn compact-commit
  "prev/new: {root-key canonical-blob}. -> {:c [pool {rk entry}] :lit {rk patch} :fallbacks n}"
  [prev new]
  (let [pool (volatile! {}) order (volatile! [])
        ref! (fn [t] (or (get @pool t)
                         (let [i (count @order)] (vswap! pool assoc t i) (vswap! order conj t) i)))
        res (for [[rk nb] new :let [pb (get prev rk)] :when (not= pb nb)]
              (if-let [e (try (compact-index pb nb ref! (cmps rk) #(deref order))
                              (catch Throwable _ nil))]
                [rk :c e]
                [rk :lit (tail/patch pb nb)]))]
    (doall res)
    {:c [(mapv (fn [[_ e a v tx added]] [e a v tx added]) @order)
         (into {} (for [[rk k e] res :when (= k :c)] [rk e]))]
     :lit (decanon (into {} (for [[rk k e] res :when (= k :lit)] [rk e])))
     :fallbacks (count (filter #(= :lit (second %)) res))
     :pool-tuples @order}))

(defn rebuild
  "The reader's side: previous blobs + stored compact commit -> new blobs."
  [prev {:keys [c lit]}]
  (let [[pool idx] c
        pool (mapv (fn [[e a v tx added]] [:datahike.tail/d e a v tx added]) pool)
        b (reduce-kv (fn [b rk e] (assoc b rk (expand (get b rk) e pool (cmps rk)))) prev idx)]
    (reduce-kv (fn [b rk p] (assoc b rk (tail/apply-patch (get b rk) p))) b (canon lit))))

(defn head-blobs [] (:blobs (first (vals @@#'tail/state))))

(defn strip-max
  "Estimate only: drop separator keys that are not datoms of this commit."
  [{:keys [c] :as cc} tx-data]
  (let [[pool idx] c
        txs (set (map (fn [^Datom x] [(.-e x) (.-a x) (.-v x) (dd/datom-tx x) (dd/datom-added x)]) tx-data))
        keep? (fn [i] (or (nil? i) (txs (nth pool i))))
        idx' (into {} (for [[rk [sc inners leaves]] idx]
                        [rk [sc (mapv (fn [[p c mk]] [p c (when (keep? mk) mk)]) inners)
                             (mapv (fn [[p c mk a d]] [p c (when (keep? mk) mk) a d]) leaves)]]))
        used (set (filter some? (mapcat (fn [[_ [_ inners leaves]]]
                                          (concat (map #(nth % 2) inners)
                                                  (mapcat (fn [[_ _ mk a d]] (concat [mk] a d)) leaves)))
                                        idx')))]
    (assoc cc :c [(vec (keep-indexed (fn [i t] (when (used i) [i t])) pool)) idx'])))

(defn run2!
  "n commits of (tx-fn). Verifies, for every non-checkpoint commit, that the reader's
   rebuild equals the real root blobs."
  [n tx-fn]
  (loop [i 0 prev (head-blobs) rows []]
    (if (= i n)
      rows
      (let [c (step! (tx-fn))
            new (head-blobs)]
        (if (not= :tail (:kind c))
          (recur (inc i) new rows)
          (let [cc (compact-commit prev new)
                stored (select-keys cc [:c :lit])
                ok? (= new (rebuild prev stored))]
            (recur (inc i) new
                   (conj rows {:ok? ok? :fallbacks (:fallbacks cc)
                               :literal (stored-bytes (:delta c))
                               :compact (stored-bytes stored)
                               :compact-nomax (stored-bytes (select-keys (strip-max cc (:tx-data c)) [:c :lit]))
                               :logical (stored-bytes (logical (:delta c) (:tx-data c)))
                               :pool (count (:pool-tuples cc))
                               :txd (count (:tx-data c))}))))))))

(defn summary2 [rows]
  (let [avg (fn [kk] (/ (Math/round (* 10.0 (/ (reduce + (map kk rows)) (double (max 1 (count rows)))))) 10.0))
        ov (stored-bytes {})]
    {:commits (count rows) :all-rebuilt? (every? :ok? rows)
     :commits-with-fallback (count (filter #(pos? (:fallbacks %)) rows))
     :envelope ov
     :literal (- (avg :literal) ov) :compact (- (avg :compact) ov)
     :compact-nomax (- (avg :compact-nomax) ov) :logical (- (avg :logical) ov)
     :pool (avg :pool) :tx-datoms (avg :txd)}))

(defn wl-update [] (let [{:keys [r n]} @st] [(m/update-datom r n)]))
(defn wl-skew [] (let [{:keys [r]} @st] [(m/update-datom r 300)]))
(defonce next-id (atom 10000000))
(defn wl-insert [] (let [{:keys [r]} @st] [(m/new-entity r (swap! next-id inc))]))
(defn wl-five [] (let [{:keys [r n]} @st] (vec (repeatedly 5 #(m/update-datom r n)))))
