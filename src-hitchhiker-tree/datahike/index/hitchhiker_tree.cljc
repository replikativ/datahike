(ns ^:no-doc datahike.index.hitchhiker-tree
  (:require [datahike.index.hitchhiker-tree.upsert :as ups]
            [datahike.index.hitchhiker-tree.insert :as ins]
            [datahike.index.utils :as diu]
            [hitchhiker.tree.bootstrap.konserve :as hk]
            [hitchhiker.tree.utils.async :as async]
            [hitchhiker.tree.messaging :as hmsg]
            [hitchhiker.tree.key-compare :as kc]
            [hitchhiker.tree :as tree]
            [datahike.array :refer [compare-arrays]]
            [datahike.datom :as dd]
            [datahike.constants :refer [e0 tx0 emax txmax]]
            [clojure.spec.alpha :as s]
            [datahike.index.audit :as audit :refer [IAuditable]]
            [datahike.index.interface :as di :refer [IIndex]])
  #?(:clj (:import [clojure.lang AMapEntry]
                   [hitchhiker.tree DataNode IndexNode]
                   [datahike.datom Datom])))

(def ^:const default-index-b-factor 17)
(def ^:const default-index-data-node-size 300)
(def ^:const default-index-log-size (- 300 17))

(extend-protocol kc/IKeyCompare
  clojure.lang.PersistentVector
  (-compare [key1 key2]
    (if-not (= (class key2) clojure.lang.PersistentVector)
      (if (nil? key2)
        +1    ;; Case for tuples. E.g. (compare [100 200] nil)
        -1)   ;; HACK for nil
      (let [[a b c d] key1
            [e f g h] key2]
        (dd/combine-cmp
         (kc/-compare a e)
         (kc/-compare b f)
         (kc/-compare c g)
         (kc/-compare d h)))))
  nil
  (-compare [key1 key2]
    (if (nil? key2)
      0 -1)))

(extend-protocol kc/IKeyCompare
  (Class/forName "[B")
  (-compare [key1 key2]
    (compare-arrays key1 key2)))

(defn- index-type->datom-fn [index-type]
  (case index-type
    :aevt (fn [a e v tx] (dd/datom e a v tx true))
    :avet (fn [a v e tx] (dd/datom e a v tx true))
    (fn [e a v tx] (dd/datom e a v tx true))))

(defn- slice-keys [tree lower upper index-type]
  (let [within-upper? (diu/prefix-scan kc/-compare upper)
        to-datom (index-type->datom-fn index-type)
        xf (comp (take-while (fn [^AMapEntry kv] (within-upper? (.key kv))))
                 (map (fn [^AMapEntry kv]
                        (let [[a b c d] (.key kv)]
                          (to-datom a b c d)))))]
    (seq (sequence xf (hmsg/lookup-fwd-iter tree lower)))))

(defn slice [tree from to index-type]
  (slice-keys tree (diu/datom-to-vec from index-type true)
              (diu/datom-to-vec to index-type false) index-type))

(defn- lookup-prefix [tree ^Datom key index-type]
  (let [prefix (case index-type
                 :eavt [(.-e key) (.-a key)]
                 :aevt [(.-a key) (.-e key)]
                 :avet [(.-a key) (.-v key)])]
    (first (slice-keys tree prefix prefix index-type))))

(defn datom-seq [tree index-type]
  (slice tree (dd/datom e0 nil nil tx0) (dd/datom emax nil nil txmax) index-type))

(defn datom-count [tree index-type]
  (count (datom-seq tree index-type)))

(defn all-datoms [tree index-type]
  (map
   #(apply
     (index-type->datom-fn index-type)
     (first %))
   (hmsg/lookup-fwd-iter tree [])))

(defn- datom->node [^Datom datom index-type]
  (case index-type
    :aevt [(.-a datom) (.-e datom) (.-v datom) (.-tx datom)]
    :avet [(.-a datom) (.-v datom) (.-e datom) (.-tx datom)]
    :eavt [(.-e datom) (.-a datom) (.-v datom) (.-tx datom)]
    (throw (IllegalArgumentException. (str "Unknown index-type: " index-type)))))

(defn- index-type->indices [index-type]
  (case index-type
    :eavt [0 1]
    :aevt [0 1]
    :avet [0 2]
    (throw (UnsupportedOperationException. "Unknown index type: " index-type))))

(defn insert [tree ^Datom datom index-type op-count]
  (let [datom-as-vec (datom->node datom index-type)]
    (async/<?? (hmsg/enqueue tree [(ins/new-InsertOp datom-as-vec op-count)]))))

(defn temporal-insert [tree ^Datom datom index-type op-count]
  (let [datom-as-vec (datom->node datom index-type)]
    (async/<?? (hmsg/enqueue tree [(ins/new-temporal-InsertOp datom-as-vec op-count)]))))

(defn upsert [tree ^Datom datom index-type op-count]
  (let [datom-as-vec (datom->node datom index-type)]
    (async/<?? (hmsg/enqueue tree [(ups/new-UpsertOp datom-as-vec op-count (index-type->indices index-type))]))))

(defn temporal-upsert [tree ^Datom datom index-type op-count]
  (let [datom-as-vec (datom->node datom index-type)]
    (async/<?? (hmsg/enqueue tree [(ups/new-temporal-UpsertOp datom-as-vec op-count (index-type->indices index-type))]))))

(defn remove-datom [tree ^Datom datom index-type op-count]
  (async/<?? (hmsg/delete tree (datom->node datom index-type) op-count)))

(defn flush-tree [tree backend]
  (:tree (async/<?? (tree/flush-tree-without-root tree backend))))

(defn mark [_tree]
  (throw (ex-info "Mark phase not implemented for hitchhiker-tree."
                  {:type :gc-not-implemented})))

(extend-type DataNode
  IIndex
  (-all [eavt-tree]
    (all-datoms eavt-tree :eavt))
  (-seq [eavt-tree]
    (datom-seq eavt-tree :eavt))
  (-count [eavt-tree]
    (datom-count eavt-tree :eavt))
  (-insert [tree datom index-type op-count]
    (insert tree datom index-type op-count))
  (-temporal-insert [tree datom index-type op-count]
    (temporal-insert tree datom index-type op-count))
  (-upsert [tree datom index-type op-count _old-datom]
    (upsert tree datom index-type op-count))
  (-temporal-upsert [tree datom index-type op-count _old-datom]
    (temporal-upsert tree datom index-type op-count))
  (-remove [tree datom index-type op-count]
    (remove-datom tree datom index-type op-count))
  (-lookup-prefix [tree key index-type]
    (lookup-prefix tree key index-type))
  (-slice [tree from to index-type]
    (slice tree from to index-type))
  ;; No subtree counts in a hitchhiker tree: a range count is a walk. Callers
  ;; ask `-has-subtree-counts?` first and take their own scan when it is false.
  (-has-subtree-counts? [_] false)
  (-count-slice [tree from to cmp]
    (count (filter (fn [d] (and (or (nil? from) (<= (cmp from d) 0))
                                (or (nil? to) (<= (cmp d to) 0))))
                   (di/-seq tree))))
  (-rslice [tree from to index-type]
    ;; hitchhiker-tree has no reverse iterator: realize the BOUNDED
    ;; range [to .. from] forward and reverse it. Correct semantics
    ;; (from = upper bound, descending), non-lazy — the pss index has
    ;; the lazy fast path.
    (-> (slice tree to from index-type) vec rseq))
  (-flush [tree backend]
    (flush-tree tree backend))
  (-transient [tree]
    (identity tree))
  (-persistent! [tree]
    (identity tree))
  (-mark [tree]
    (mark tree))
  (-warm! [_tree opts]
    ;; EXPERIMENTAL, and a deliberate NO-OP here. The breadth-first warm needs a
    ;; node's child ADDRESSES to be readable before those children are fetched;
    ;; the hitchhiker-tree's async node resolution gives no such one-level-ahead
    ;; view, so there is nothing to prefetch in waves. Answering with the empty
    ;; report (rather than omitting the method) is what lets `d/warm-db` be
    ;; called unconditionally against any index type.
    (di/warm-result (di/zero-warm-report opts) opts)))

(extend-type IndexNode
  IIndex
  (-all [eavt-tree]
    (all-datoms eavt-tree :eavt))
  (-seq [eavt-tree]
    (datom-seq eavt-tree :eavt))
  (-count [eavt-tree]
    (datom-count eavt-tree :eavt))
  (-insert [tree datom index-type op-count]
    (insert tree datom index-type op-count))
  (-temporal-insert [index datom index-type op-count]
    (temporal-insert index datom index-type op-count))
  (-upsert [tree datom index-type op-count _old-datom]
    (upsert tree datom index-type op-count))
  (-temporal-upsert [tree datom index-type op-count _old-datom]
    (temporal-upsert tree datom index-type op-count))
  (-remove [tree datom index-type op-count]
    (remove-datom tree datom index-type op-count))
  (-lookup-prefix [tree key index-type]
    (lookup-prefix tree key index-type))
  (-slice [tree from to index-type]
    (slice tree from to index-type))
  ;; No subtree counts in a hitchhiker tree: a range count is a walk. Callers
  ;; ask `-has-subtree-counts?` first and take their own scan when it is false.
  (-has-subtree-counts? [_] false)
  (-count-slice [tree from to cmp]
    (count (filter (fn [d] (and (or (nil? from) (<= (cmp from d) 0))
                                (or (nil? to) (<= (cmp d to) 0))))
                   (di/-seq tree))))
  (-rslice [tree from to index-type]
    ;; hitchhiker-tree has no reverse iterator: realize the BOUNDED
    ;; range [to .. from] forward and reverse it. Correct semantics
    ;; (from = upper bound, descending), non-lazy — the pss index has
    ;; the lazy fast path.
    (-> (slice tree to from index-type) vec rseq))
  (-flush [tree backend]
    (flush-tree tree backend))
  (-transient [tree]
    (identity tree))
  (-persistent! [tree]
    (identity tree))
  (-mark [tree]
    (mark tree))
  (-warm! [_tree opts]
    ;; EXPERIMENTAL, and a deliberate NO-OP here. The breadth-first warm needs a
    ;; node's child ADDRESSES to be readable before those children are fetched;
    ;; the hitchhiker-tree's async node resolution gives no such one-level-ahead
    ;; view, so there is nothing to prefetch in waves. Answering with the empty
    ;; report (rather than omitting the method) is what lets `d/warm-db` be
    ;; called unconditionally against any index type.
    (di/warm-result (di/zero-warm-report opts) opts)))

;; HHT does not currently expose a content-addressed merkle root. Audit
;; falls back to advisory mode when this index is in use.
(let [unsupported (fn [_]
                    (throw (ex-info "merkle-root not implemented for hitchhiker-tree"
                                    {:type :audit/merkle-root-unsupported
                                     :index :datahike.index/hitchhiker-tree})))]
  (extend DataNode  IAuditable {:-merkle-root unsupported :-recompute-merkle-root unsupported})
  (extend IndexNode IAuditable {:-merkle-root unsupported :-recompute-merkle-root unsupported}))

(defn empty-tree [b-factor data-node-size log-size]
  (async/<?? (tree/b-tree (tree/->Config b-factor data-node-size log-size))))

(defmethod di/avet-pair-comparator :datahike.index/hitchhiker-tree [_]
  kc/-compare)

(defmethod di/empty-index :datahike.index/hitchhiker-tree
  [_index-name _store _index-type {:keys [index-b-factor index-data-node-size index-log-size]}]
  (empty-tree index-b-factor index-data-node-size index-log-size))

(defmethod di/init-index :datahike.index/hitchhiker-tree
  [_index-name _store datoms index-type op-count {:keys [index-b-factor index-data-node-size index-log-size]}]
  (async/<??
   (async/reduce<
    (fn [tree [idx datom]]
      (insert tree datom index-type (+ idx op-count)))
    (empty-tree index-b-factor index-data-node-size index-log-size)
    (map-indexed (fn [idx datom] [idx datom]) (seq datoms)))))

(defmethod di/add-konserve-handlers :datahike.index/hitchhiker-tree [_config store]
  (ups/add-upsert-handler
   (ins/add-insert-handler
    (hk/add-hitchhiker-tree-handlers
     store))))

(defmethod di/konserve-backend :datahike.index/hitchhiker-tree [_index-name store]
  (hk/->KonserveBackend store true))

(s/def ::index-b-factor long)
(s/def ::index-log-size long)
(s/def ::index-data-node-size long)

(defmethod di/default-index-config :datahike.index/hitchhiker-tree [_index-name]
  {:index-b-factor       default-index-b-factor
   :index-log-size       default-index-log-size
   :index-data-node-size default-index-data-node-size})
