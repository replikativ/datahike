(ns ^:no-doc datahike.index.persistent-set
  (:require [clojure.string]
            [konserve.utils :as ku]
            [org.replikativ.persistent-sorted-set :as psset]
            #?(:cljs [org.replikativ.persistent-sorted-set.btset :as btset :refer [BTSet]])
            #?(:cljs [org.replikativ.persistent-sorted-set.branch :as branch :refer [Branch]])
            #?(:cljs [org.replikativ.persistent-sorted-set.leaf :refer [Leaf]])
            #?(:cljs [org.replikativ.persistent-sorted-set.impl.storage :refer [IStorage]])
            [is.simm.partial-cps.async :as pa #?@(:cljs [:refer-macros [async async+sync]]
                                                  :clj [:refer [async+sync]])]
            #?(:cljs [clojure.core.async :as async])
            [org.replikativ.persistent-sorted-set.arrays :as arrays]
            #?@(:clj  [[clojure.core.cache :as cache]
                       [clojure.core.cache.wrapped :as wrapped]]
                :cljs [[cljs.cache :as cache]
                       [cljs.cache.wrapped :as wrapped]])
            [datahike.datom :as dd :refer [index-type->cmp-quick]]
            [boring.core :as boring]
            [org.replikativ.persistent-sorted-set.impl.nodes :as pss-nodes]
            [datahike.cbor.elements :as elements]
            [datahike.cbor.nodes :as cbor-nodes]
            [datahike.commit-delta :as delta]
            [datahike.constants :refer [tx0 txmax]]
            [datahike.index.audit :as audit :refer [IAuditable]]
            [datahike.index.interface :as di :refer [IIndex]]
            [datahike.index.persistent-set.warm :as warm]
            [datahike.tools :as dt]
            [datahike.value :as value]
            [konserve.core :as k]
            [konserve.serializers :refer [boring-serializer]]
            [hasch.core :refer [uuid squuid]]
            [replikativ.logging :as log])
  #?(:cljs (:require-macros [datahike.index.persistent-set :refer [generate-slice-comparator-constructor]]))
  #?(:clj (:import [datahike.datom Datom]
                   [org.replikativ.persistent_sorted_set PersistentSortedSet IStorage Leaf Branch ANode Settings]
                   [java.util List])))

(def index-type->kwseq
  {:eavt [:e :a :v :tx :added]
   :aevt [:a :e :v :tx :added]
   :avet [:a :v :e :tx :added]})

(defn slice-from-to-tree
  "This function generates code for deciding which datom elements that need to be compared based on which elements in the slice bounds are nil, as well as the index. Once all datom elements have been considered, `leaf-fn` is called with a vector containing the keywords of the actual elements to compare."
  [from-sym to-sym index-spec acc leaf-fn]
  (if (empty? index-spec)

    ;; When there is nothing left to compare,
    ;; return the correct comparator.
    (leaf-fn acc)

    (let [[findex & index-spec] index-spec]
      `(if (and (nil? (~findex ~from-sym))
                (nil? (~findex ~to-sym)))

         ;; Whenever both slice bounds are nil, there is nothing more to compare
         ;; and we know what comparator to return.
         ~(leaf-fn acc)

         ;; Otherwise, if at least one slie bound is non-nil, we need a comparator for
         ;; the remaining datom elements.
         ~(slice-from-to-tree from-sym to-sym index-spec (conj acc findex) leaf-fn)))))

(defn cmp-for-kwseq-sub
  "This function generates the actual body of the comparator"
  [datom0 datom1 kwseq]
  (let [result (gensym)]
    (if (empty? kwseq)
      0
      (let [[k & kwseq] kwseq]
        `(let [;; Compare the datoms at the element with key `k`
               ~result ~(dd/cmp-val-expr k datom0 datom1)]
           (cond
             ;; If it is nil, typically return 0
             (nil? ~result) 0

             ;; If it is zero, we need to proceed with the next datom element to compare.
             (zero? ~result) ~(cmp-for-kwseq-sub datom0 datom1 kwseq)

             ;; If it is non-zero, it means that this is the result of the comparison.
             :else ~result))))))

(defn cmp-for-kwseq
  "Given a sequence of keywords for datom elements to compare, generate the code for a function that performs the comparison."
  [kwseq]
  (let [datom0 (dd/type-hint-datom (gensym))
        datom1 (dd/type-hint-datom (gensym))]
    `(fn [~datom0 ~datom1] ~(cmp-for-kwseq-sub datom0 datom1 kwseq))))

(defmacro generate-slice-comparator-constructor []
  (let [index-sym (gensym)
        from-sym (gensym)
        to-sym (gensym)

        ;; List keyword sequences referring to datom elements for
        ;; all combinations of indexes and leftmost slices of the
        ;; corresponding datom elements.
        all-kwseqs (set (for [[_ kwseq] index-type->kwseq
                              limit (range 6)]
                          (vec (take limit kwseq))))
        kwseq-sym-map (zipmap all-kwseqs (repeatedly gensym))]
    `(let [;; Pre-build comparators for every sequence
           ;; of keywords referring to datom elements.
           ;; A comparator is a function taking two datoms
           ;; as arguments.
           ~@(mapcat (fn [[kwseq sym]]
                       [sym (cmp-for-kwseq kwseq)])
                     kwseq-sym-map)]

;; This is the function generated by this macro
       ;; and it is called by the `-slice` method.
       (fn [~index-sym ~from-sym ~to-sym]

         ;; First branch based on which index to use ...
         (case ~index-sym
           ~@(mapcat
              (fn [[index-key index-spec]]
                [index-key

                 ;; ... then branch based on what elements
                 ;; are non-nil in the slice bound datoms ...
                 (slice-from-to-tree
                  from-sym to-sym
                  index-spec
                  []

                  (fn [acc]
                    {:post [(symbol? %)]}

                    ;; ... and eventually return a precomputed comparator
                    ;; that will be used by `psset/slice`. The generated
                    ;; code is the symbol that is bound to a comparator.
                    (get kwseq-sym-map acc)))])
              index-type->kwseq))))))

(def slice-comparator-constructor (generate-slice-comparator-constructor))

(defn diff-index
  "Datoms added and removed between two versions of ONE index that share
   structure, as `{:added [...] :removed [...]}`.

   Delegates to `psset/diff`, which reads only the nodes that changed rather
   than walking either tree: two versions share every node they have in common,
   so a subtree whose address appears on both sides cannot contain a difference.
   Measured in persistent-sorted-set at 3-4 node reads for a two-element delta
   whether the set holds a thousand elements or a hundred thousand.

   Two platform differences are absorbed here rather than by every caller. The
   JVM set carries its own storage and the call is synchronous, while the cljs
   set takes storage and `:sync?` explicitly. And persistent-sorted-set's
   ClojureScript arm speaks partial-cps while datahike's async path speaks
   core.async, so an async cljs result is adapted to a CHANNEL — the same seam
   `datahike.writing/as-awaitable` crosses in the other direction.

   Returns a value under `:sync? true` (always, on the JVM), a channel under
   `:sync? false` on cljs."
  [a b {:keys [sync?] :or {sync? #?(:clj true :cljs false)} :as opts}]
  #?(:clj  (psset/diff a b)
     :cljs (let [res (psset/diff a b (.-storage ^BTSet b) (assoc opts :sync? sync?))]
             (if sync?
               res
               ;; errors travel as VALUES on the channel, which is what `<?-`
               ;; expects and what konserve does everywhere else
               (let [ch (async/promise-chan)]
                 (res (fn [v] (async/put! ch v))
                      (fn [e] (async/put! ch (if (instance? js/Error e)
                                               e
                                               (ex-info "diff failed" {:error e})))))
                 ch)))))

(defn walk-index-delta
  "Restore the new-side persistent nodes that are not structurally shared by
   `old` and `new`.

   The callback is intentionally internal and observational: Datahike uses the
   walk for its storage read-through side effect, not to retain datoms or node
   addresses. On ClojureScript, operation options reach CachedStorage and then
   konserve; `:await-read-through? true` therefore means completion implies the
   whole visited frontier is synchronously available in every frontend tier.

   Returns nil on the JVM and in synchronous ClojureScript, or a channel when
   ClojureScript is called with `:sync? false`."
  [old new {:keys [sync?] :or {sync? #?(:clj true :cljs false)} :as opts}]
  #?(:clj
     (psset/walk-delta old new (fn [_] nil))
     :cljs
     (let [res (psset/walk-delta old new (.-storage ^BTSet new)
                                 (fn [_] nil) (assoc opts :sync? sync?))]
       (if sync?
         res
         (let [ch (async/promise-chan)]
           (res (fn [v]
                  ;; core.async reserves nil to mean a closed channel. The PSS
                  ;; walk deliberately yields nil on success, so close instead
                  ;; of attempting an illegal nil put.
                  (if (nil? v)
                    (async/close! ch)
                    (async/put! ch v)))
                (fn [e] (async/put! ch (if (instance? js/Error e)
                                         e
                                         (ex-info "index delta walk failed"
                                                  {:error e})))))
           ch)))))

#?(:cljs (def ^:private sync-opts {:sync? true}))

(defn remove-datom
  #?(:cljs ([pset datom index-type] (remove-datom pset datom index-type sync-opts)))
  ([pset ^Datom datom index-type #?@(:cljs [opts])]
   (psset/disj pset datom (index-type->cmp-quick index-type false) #?@(:cljs [opts]))))

(defn erase-datom
  #?(:cljs ([pset datom index-type] (erase-datom pset datom index-type sync-opts)))
  ([pset ^Datom datom index-type #?@(:cljs [opts])]
   (psset/erase pset datom (index-type->cmp-quick index-type false) #?@(:cljs [opts]))))

(defn insert
  #?(:cljs ([pset datom index-type] (insert pset datom index-type sync-opts)))
  ([pset ^Datom datom index-type #?@(:cljs [opts])]
   ;; A repeated EAV must keep the original tx.
   (async+sync
    #?(:clj true :cljs (not (false? (:sync? opts))))
    (if #?(:clj (.lookup ^PersistentSortedSet pset datom (dd/index-type->cmp-prefix index-type))
           :cljs (pa/await (psset/lookup pset datom (dd/index-type->cmp-prefix index-type) opts)))
      pset
      (pa/await (psset/conj pset datom (index-type->cmp-quick index-type) #?@(:cljs [opts])))))))

(defn temporal-insert
  #?(:cljs ([pset datom index-type] (temporal-insert pset datom index-type sync-opts)))
  ([pset ^Datom datom index-type #?@(:cljs [opts])]
   (psset/conj pset datom (index-type->cmp-quick index-type false) #?@(:cljs [opts]))))

(defn upsert
  #?(:cljs ([pset datom index-type old-datom] (upsert pset datom index-type old-datom sync-opts)))
  ([pset ^Datom datom index-type old-datom #?@(:cljs [opts])]
   ;; Changing the value moves an AVET key. Only EA-ordered indexes can
   ;; replace it in place, and only for a cardinality-one assertion.
   (async+sync
    #?(:clj true :cljs (not (false? (:sync? opts))))
    (if (and old-datom (not= index-type :avet))
      #?(:clj (.replace ^PersistentSortedSet pset old-datom datom (dd/index-type->cmp-replace index-type))
         :cljs (pa/await (psset/replace pset old-datom datom (dd/index-type->cmp-replace index-type) opts)))
      (let [cmp (index-type->cmp-quick index-type)
            pset (if old-datom (pa/await (psset/disj pset old-datom cmp #?@(:cljs [opts]))) pset)]
        (pa/await (psset/conj pset datom cmp #?@(:cljs [opts]))))))))

(defn temporal-upsert
  "Close the period of `old-datom`, which `datom` replaces in the current index:
   its assertion with its own transaction, and its retraction by `datom`'s if the
   value changes. Nothing if both are of one transaction: the old one was never in
   the database then. The history index does not get `datom` itself, see
   `datahike.db.utils/distinct-datoms`."
  #?(:cljs ([pset datom index-type old-datom] (temporal-upsert pset datom index-type old-datom sync-opts)))
  ([pset ^Datom datom index-type ^Datom old-datom #?@(:cljs [opts])]
   (async+sync
    #?(:clj true :cljs (not (false? (:sync? opts))))
    (if (or (nil? old-datom) (= (dd/datom-tx old-datom) (dd/datom-tx datom)))
      pset
      (let [closed (pa/await (temporal-insert pset old-datom index-type #?@(:cljs [opts])))]
        ;; The same value again, in another valid-time window, is an assertion of
        ;; its own that retracts nothing.
        (if (zero? (value/compare-values (.-v old-datom) (.-v datom)))
          closed
          (pa/await (temporal-insert closed
                                     (dd/datom (.-e old-datom) (.-a old-datom) (.-v old-datom)
                                               (dd/datom-tx datom) false)
                                     index-type #?@(:cljs [opts])))))))))

(declare durable-store)

(defn- address-of [pset]
  #?(:clj (.-_address ^PersistentSortedSet pset) :cljs (.-address ^BTSet pset)))

(defn- pending-of [pset]
  (:pending-writes #?(:clj (.-_storage ^PersistentSortedSet pset) :cljs (.-storage ^BTSet pset))))

(defn- held-root [pset]
  (let [root #?(:clj (.-_root ^PersistentSortedSet pset) :cljs (.-root ^BTSet pset))]
    (when #?(:clj (instance? ANode root) :cljs (some? root))
      root)))

(defn- stored-child-addresses
  "The child addresses a STORED node names: its durable anchors. Never its
   resident children, which under :diff-buf-size are the writer's newer
   in-memory versions (#1112). Throws on anything that is not a settled node."
  [node address]
  (cond
    (instance? Branch node)
    (let [children #?(:clj (vec (.addresses ^Branch node)) :cljs (vec (.-addresses ^Branch node)))]
      (when-not (and (seq children) (every? some? children))
        (throw (ex-info "Stored branch names an unsettled child; refusing to mark."
                        {:type :datahike/gc-invalid-node-edges :address address})))
      {:level #?(:clj (.level ^Branch node) :cljs (.-level ^Branch node)) :children children})
    (instance? Leaf node) {:level 0 :children []}
    :else (throw (ex-info "Node not found in storage; refusing to mark."
                          {:type :node-not-found :address address}))))

(defn- durable-walk
  "Mark by reading each branch from the konserve store, bypassing the
   connection's node cache, and following the addresses it was stored with.
   A cold read of the root projects buffered slots from exactly these anchors,
   so this is the set a cold read needs. Leaves are named, not read."
  [store root-address root]
  (loop [pending [[root-address root]] acc (transient #{})]
    (if-let [[address node] (peek pending)]
      (let [pending (pop pending)]
        (if (contains? acc address)
          (recur pending acc)
          (let [node (or node (k/get store address nil {:sync? true}))
                {:keys [level children]} (stored-child-addresses node address)
                acc (conj! acc address)]
            (if (= 1 level)
              (recur pending (reduce conj! acc children))
              (recur (into pending (map #(vector % nil)) children) acc)))))
      (persistent! acc))))

(defn mark [pset]
  ;; The flushed root address is `_address` on the JVM PersistentSortedSet but
  ;; `address` on the cljs BTSet (see -merkle-root below) — reading the bare
  ;; JVM field on cljs always saw nil and wrongly threw here, so GC never ran
  ;; on ClojureScript.
  (let [address #?(:clj (.-_address ^PersistentSortedSet pset) :cljs (.-address pset))
        storage #?(:clj (.-_storage ^PersistentSortedSet pset) :cljs (.-storage pset))]
    (when-not address
      (throw (ex-info "Index needs to be properly flushed before marking."
                      {:type :flush-before-marking})))
    (if-let [store (durable-store storage)]
      (durable-walk store address (held-root pset))
      (let [addresses (atom #{})]
        (psset/walk-addresses pset (fn [address] (swap! addresses conj address)))
        @addresses))))

(defn- prefix-comparator [index-type]
  (case index-type
    :eavt dd/cmp-datoms-eavt-replace
    :aevt dd/cmp-datoms-aevt-replace
    :avet dd/cmp-datoms-av-only))

(defn- queued
  "The node the queue of writes has for the root that `pset` stored just now. With
   :crypto-hash? the storage queues a salted copy, see `CachedStorage`: only that one
   belongs to the address."
  [pset kvs]
  (let [address (address-of pset)]
    ;; from the end, where a flush leaves its root
    (or (some (fn [[a node]] (when (= a address) node)) (rseq kvs))
        (throw (ex-info "The root of a flushed index is not in the queue of writes."
                        {:type :datahike/flushed-root-missing :address address})))))

(defn- hold-root!
  "Takes the root that `pset` stored just now out of the queue of writes, and has `pset`
   hold it."
  [pset]
  (let [address    (address-of pset)
        [before _] (swap-vals! (pending-of pset)
                               (fn [kvs]
                                 (if (= address (first (peek kvs)))
                                   (pop kvs)
                                   (into [] (remove #(= address (first %))) kvs))))]
    (di/-seed-root! pset (queued pset before))))

(defn- stored!
  "`pset`, whose root was queued just now. On the JVM it does not hold its root any more, on
   ClojureScript it does, and that has to be the one that is stored."
  [pset]
  #?(:clj pset
     :cljs (di/-seed-root! pset (queued pset @(pending-of pset)))))

(defn- flush-index
  "See `di/-flush`."
  [pset {:keys [hold-root? root-buffer branch-buffer durable-roots] :as opts}]
  (let [sync? (not (false? (:sync? opts)))
        root-buffer (or root-buffer 0)
        store-opts {:root-buffer root-buffer :branch-buffer (or branch-buffer 0) #?@(:cljs [:sync? sync?])}]
    (async+sync
     sync?
     (cond
       hold-root?
       (do (when (nil? (address-of pset))
             #?(:clj  (psset/store pset store-opts)
                :cljs (pa/await (psset/store pset store-opts)))
             (hold-root! pset))
           pset)

       (nil? (address-of pset))
       (do #?(:clj  (psset/store pset store-opts)
              :cljs (pa/await (psset/store pset store-opts)))
           (stored! pset))

       :else
       (let [stored? (or (contains? durable-roots (address-of pset)) (nil? (held-root pset)))]
         (if (and stored? (pos? root-buffer))
           pset
           ;; Its root is held and has to be stored. Or it is stored, but may have changes in
           ;; it that are not in its nodes yet, and none may stay.
           (let [settled #?(:clj  (psset/unbuffer pset)
                            :cljs (pa/await (psset/unbuffer pset {:sync? sync?})))]
             (cond
               (not (identical? settled pset))
               (do #?(:clj  (psset/store settled store-opts)
                      :cljs (pa/await (psset/store settled store-opts)))
                   (stored! settled))

               stored?
               pset

               :else
               (do (swap! (pending-of pset) conj [(address-of pset) (held-root pset)])
                   pset)))))))))

;; BTSet implements both arities on its prototype. ^not-native lets CLJS
;; call the options arity directly without a second protocol dispatch.

(extend-type #?(:clj PersistentSortedSet :cljs BTSet)
  IIndex
  (-slice
    #?(:cljs ([pset from to index-type] (di/-slice ^not-native pset from to index-type sync-opts)))
    ([^PersistentSortedSet pset from to index-type #?@(:cljs [opts])]
     (psset/slice pset from to (slice-comparator-constructor index-type from to) #?@(:cljs [opts]))))
  (-rslice
    #?(:cljs ([pset from to index-type] (di/-rslice ^not-native pset from to index-type sync-opts)))
    ([^PersistentSortedSet pset from to index-type #?@(:cljs [opts])]
     ;; Reverse bounds start at the upper end. The comparator handles
     ;; nil components of both bounds symmetrically.
     (psset/rslice pset from to (slice-comparator-constructor index-type from to) #?@(:cljs [opts]))))
  (-lookup-prefix
    #?(:cljs ([pset key index-type] (di/-lookup-prefix ^not-native pset key index-type sync-opts)))
    ([^PersistentSortedSet pset key index-type #?@(:cljs [opts])]
     (let [cmp (prefix-comparator index-type)]
       #?(:clj  (.lookup pset key cmp)
          :cljs (psset/lookup pset key cmp opts)))))
  #?(:cljs
     (-lookup-ge
      ([pset key] (di/-lookup-ge ^not-native pset key sync-opts))
      ([pset key opts] (btset/lookup-ge pset key nil opts))))
  (-count-slice
    #?(:cljs ([pset from to cmp] (di/-count-slice ^not-native pset from to cmp sync-opts)))
    ([^PersistentSortedSet pset from to cmp #?@(:cljs [opts])]
     (psset/count-slice pset from to cmp #?@(:cljs [opts]))))
  (-has-subtree-counts? [^PersistentSortedSet pset]
    #?(:clj  (psset/has-subtree-counts? pset)
       :cljs true))
  (-all [pset]
    (identity pset))
  (-seq [^PersistentSortedSet pset]
    (seq pset))
  (-count [^PersistentSortedSet pset]
    (count pset))
  (-insert
    #?(:cljs ([pset datom index-type n]
              (di/-insert ^not-native pset datom index-type n sync-opts)))
    ([pset datom index-type _op-count #?@(:cljs [opts])]
     (insert pset datom index-type #?@(:cljs [opts]))))
  (-temporal-insert
    #?(:cljs ([pset datom index-type n]
              (di/-temporal-insert ^not-native pset datom index-type n sync-opts)))
    ([pset datom index-type _op-count #?@(:cljs [opts])]
     (temporal-insert pset datom index-type #?@(:cljs [opts]))))
  (-upsert
    #?(:cljs ([pset datom index-type n old-datom]
              (di/-upsert ^not-native pset datom index-type n old-datom sync-opts)))
    ([pset datom index-type _op-count old-datom #?@(:cljs [opts])]
     (upsert pset datom index-type old-datom #?@(:cljs [opts]))))
  (-temporal-upsert
    #?(:cljs ([pset datom index-type n old-datom]
              (di/-temporal-upsert ^not-native pset datom index-type n old-datom sync-opts)))
    ([pset datom index-type _op-count old-datom #?@(:cljs [opts])]
     (temporal-upsert pset datom index-type old-datom #?@(:cljs [opts]))))
  (-remove
    #?(:cljs ([pset datom index-type n]
              (di/-remove ^not-native pset datom index-type n sync-opts)))
    ([pset datom index-type _op-count #?@(:cljs [opts])]
     (remove-datom pset datom index-type #?@(:cljs [opts]))))
  (-erase
    #?(:cljs ([pset datom index-type n]
              (di/-erase ^not-native pset datom index-type n sync-opts)))
    ([pset datom index-type _op-count #?@(:cljs [opts])]
     (erase-datom pset datom index-type #?@(:cljs [opts]))))
  (-flush
    ([pset _] (flush-index pset nil))
    ([pset _ opts] (flush-index pset opts)))
  (-transient [^PersistentSortedSet pset]
    (transient pset))
  (-persistent! [^PersistentSortedSet pset]
    (persistent! pset))
  (-mark [^PersistentSortedSet pset]
    (mark pset))
  (-warm! [^PersistentSortedSet pset opts]
    ;; EXPERIMENTAL. Breadth-first, budget-bounded prefetch — see
    ;; datahike.index.persistent-set.warm for why this exists at all. A range is
    ;; searched as `-slice` searches it: in the order of the tree, the nil of a
    ;; component that is left out is a value, and `:to` would end the range early.
    (warm/warm! pset (if-let [index-type (:index-type opts)]
                       (assoc opts :cmp (slice-comparator-constructor index-type (:from opts) (:to opts)))
                       opts)))
  (-root-node [^PersistentSortedSet pset]
    ;; The two arms are not equivalent: `.root` on the JVM restores a root that is not in
    ;; memory, the field on ClojureScript is nil then. Not restored there, because a
    ;; synchronous read can raise :storage/sync-read-unavailable.
    #?(:clj  (.root pset)
       :cljs (.-root pset)))
  (-held-root [pset]
    (when (address-of pset) (held-root pset)))
  (-seed-root! [^PersistentSortedSet pset root-node]
    ;; root() returns it without a read; deeper children stay lazy via the set's storage.
    #?(:clj  (set! (.-_root pset) root-node)
       :cljs (set! (.-root pset) root-node))
    pset))

(defn- canon
  "Normalize a value for content hashing: Datoms become [e a v tx added] vectors,
   recursively through maps and sequences. Keeps the hash input plain data so a
   live node (slot diffs hold Datom objects in a sorted map) and its deserialized
   twin (plain maps/vectors) hash identically."
  [x]
  (cond
    (dd/datom? x)   (vec (seq x))
    (map? x)        (persistent!
                     (reduce-kv (fn [m k v] (assoc! m (canon k) (canon v)))
                                (transient {}) x))
    (sequential? x) (mapv canon x)
    :else x))

(defn- salted-address
  "The address of `node` in a :crypto-hash? store: a hash over the salt the node carries and
   everything a reader takes from its blob, the separator keys and element counts of a branch
   included. An address names a node's content, its children by address, so the root address
   covers the tree.

   The salt is random, so no two writes share an address and none returns: commit records and
   the collectors treat these addresses like any other. The same content in another store, or
   written twice, has another address.

   `:ref-type` is left out, it belongs to the process that reads. So are the measures, which
   a node may fill in later and which datom indexes do not have."
  [node]
  (uuid [(pss-nodes/salt node)
         (canon (dissoc (pss-nodes/node->blob node) :salt :ref-type :measure :child-measures))]))

(declare walk-pss-node!)

(defn- node-class-name [node]
  #?(:clj  (some-> node class .getName)
     :cljs (cond (instance? Branch node) "Branch"
                 (instance? Leaf node)   "Leaf"
                 :else (str (type node)))))

(defn- walk-pss-address!
  "Read the node at `address` directly from konserve, recompute its
   content-addressed UUID, and confirm it matches `address`. Recurses
   into Branch children, accumulating any anomalies into the
   `errors` atom (instead of throwing).

   Each error has shape:
     {:type :audit/merkle-mismatch | :audit/node-missing | :audit/unknown-node-class
      :address <expected-address>
      :recomputed <uuid?>           ;; only for :merkle-mismatch
      :node-class <class-name?>}

   `verified` holds addresses already proven good in this pass; the
   walker prunes their subtrees. Within a single tree this is a
   no-op (B-tree nodes have one parent) but it keeps the function
   composable across multiple calls sharing the same atom.

   Reads go through `k/get store` directly, bypassing the live
   `CachedStorage` LRU; otherwise a hot in-memory copy could mask a
   tampered on-disk blob."
  [store address verified errors]
  (when-not (contains? @verified address)
    (let [node (k/get store address nil {:sync? true})]
      (if (nil? node)
        (swap! errors conj {:type :audit/node-missing :address address})
        (walk-pss-node! store node address verified errors)))))

(defn- walk-pss-node!
  "Like walk-pss-address! but for a node already in hand, such as a root that
   a commit record holds as a change (`datahike.commit-delta`). Recomputes the node's address (`salted-address`), confirms
   it equals `address`, and recurses into its children (which ARE separate
   objects) via walk-pss-address!."
  [store node address verified errors]
  (when-not (contains? @verified address)
    (let [recomputed (when (or (instance? Branch node) (instance? Leaf node))
                       (salted-address node))]
      (cond
        (nil? recomputed)
        (swap! errors conj {:type :audit/unknown-node-class
                            :address address
                            :node-class (node-class-name node)})

        (not= address recomputed)
        (swap! errors conj {:type :audit/merkle-mismatch
                            :address address
                            :expected address
                            :recomputed recomputed
                            :node-class (node-class-name node)})

        :else
        (do
          (when (instance? Branch node)
            (doseq [child-addr #?(:clj (.addresses ^Branch node) :cljs (.-addresses node))]
              (walk-pss-address! store child-addr verified errors)))
          (swap! verified conj address))))))

(extend-type #?(:clj PersistentSortedSet :cljs BTSet)
  IAuditable
  (-merkle-root [pset]
    ;; Under :crypto-hash? the root address covers the whole tree, see
    ;; `salted-address`. Set by psset/store during -flush.
    ;; Returns nil when unflushed; never throws.
    #?(:clj (.-_address ^PersistentSortedSet pset) :cljs (.-address pset)))
  (-recompute-merkle-root [pset]
    ;; Walk the tree from konserve, deserialize each node, and confirm
    ;; its bytes hash back to its address. Konserve does NOT verify
    ;; content on read, so without this walk a tampered .ksv file would
    ;; round-trip undetected — only the in-memory address would still
    ;; look correct. Returns a result map; never throws on mismatch.
    ;; Cross-platform: the walk and `salted-address` are shared, so hashes match
    ;; cross-host.
    (let [address #?(:clj (.-_address ^PersistentSortedSet pset) :cljs (.-address pset))
          storage #?(:clj (.-_storage ^PersistentSortedSet pset) :cljs (.-storage pset))
          store   (some-> storage :store)]
      (cond
        (nil? address)
        {:status :unsupported :reason :unflushed}
        (nil? store)
        {:status :unsupported :reason :no-store}
        :else
        (let [verified  (atom #{})
              errors    (atom [])
              ;; A root that a commit record holds as a change has no object of
              ;; its own: a direct store read returns nil. Verify the one seeded
              ;; from the record instead (its hash detects a record that was
              ;; tampered with), then recurse children (separate objects) as
              ;; usual.
              root-node (or (k/get store address nil {:sync? true})
                            #?(:clj (.root ^PersistentSortedSet pset) :cljs (.-root pset)))]
          (if (nil? root-node)
            (swap! errors conj {:type :audit/node-missing :address address})
            (walk-pss-node! store root-node address verified errors))
          (if (seq @errors)
            {:status :mismatch :root nil :errors @errors}
            {:status :ok :root address}))))))

(defn- freelist-pop!
  "Atomically pop an address from the freelist. Returns nil if empty."
  [freelist-atom]
  (loop []
    (let [current @freelist-atom]
      (if (empty? current)
        nil
        (let [addr (peek current)
              new-list (pop current)]
          (if (compare-and-set! freelist-atom current new-list)
            addr
            (recur)))))))

#?(:cljs
   (defn ^:no-doc chan->async-expr
     "Adapt a konserve async-op channel to a partial-cps async expression.
      konserve delivers errors as values on the channel (js/Error instances)."
     [ch]
     (fn [resolve reject]
       (async/take! ch (fn [v]
                         ;; A callback can resume a catch/recur and return
                         ;; a thunk. core.async ignores callback results.
                         (pa/invoke-continuation (if (instance? js/Error v) reject resolve) v))))))

(defrecord CachedStorage [store config cache stats pending-writes freed-addresses freed-set freelist cost-center-fn]
  IStorage
  (store [_ node #?(:cljs opts)]
    (@cost-center-fn :store)
    (swap! stats update :writes inc)
    (let [crypto-hash? (:crypto-hash? config)
          ;; The salt stays with the stored node: one read back is written again by a
          ;; replica or made from a commit record, and has to keep the address it has.
          node (if crypto-hash? (pss-nodes/with-salt node (random-uuid)) node)
          ;; An address that covers the content cannot be reused for another node.
          reused (when-not crypto-hash? (freelist-pop! freelist))
          address (cond
                    crypto-hash? (salted-address node)
                    reused       reused
                    :else        (squuid)) ; sequential, for index locality
          _ (log/trace :datahike/index-write {:address address :reused (boolean reused) :crypto-hash crypto-hash?})]
      ;; Evict old cached value when reusing an address
      (when reused
        (wrapped/evict cache address))
      (swap! pending-writes conj [address node])
      (wrapped/miss cache address node)
      ;; The write itself is synchronous either way — it buffers onto
      ;; `pending-writes`, so no IO happens here. But a caller running under
      ;; `:sync? false` AWAITS what this returns, and awaiting a raw address is a type error, not a
      ;; no-op. `restore` just below already honours the flag the same way; this
      ;; did not, which is why a ClojureScript streaming build failed with
      ;; "fexpr.call is not a function" the moment it stored its first node.
      #?(:clj address
         :cljs (if (false? (:sync? opts)) (async address) address))))
  (accessed [_ address]
    (@cost-center-fn :accessed)
    (log/trace :datahike/index-access {:address address})
    (swap! stats update :accessed inc)
    (wrapped/hit cache address)
    nil)
  (restore [_ address #?(:cljs opts)]
    ;; A single range seek can await several pages before returning its
    ;; first chunk. Recheck the caller's deadline between those reads.
    #?(:cljs (when-let [check! (:check! opts)] (check!)))
    (@cost-center-fn :restore)
    (log/trace :datahike/index-read {:address address})
    (if-let [cached (wrapped/lookup cache address)]
      ;; Cache hit: the async arm wraps the realized node in an immediately-
      ;; resolving async expression — partial-cps trampolines it on the calling
      ;; stack, so all-warm async computations complete SYNCHRONOUSLY (the
      ;; property the cljs sync-q-over-async-engine contract rests on).
      #?(:clj cached
         :cljs (if (false? (:sync? opts))
                 (async cached)
                 cached))
      (letfn [(admit! [node]
                (when (nil? node)
                  (log/raise "Node not found in storage." {:type :node-not-found
                                                           :address address
                                                           :store store}))
                ;; A record of an unknown name comes back as such, not as an error.
                (when-not #?(:clj  (instance? ANode node)
                             :cljs (or (instance? Leaf node) (instance? Branch node)))
                  (log/raise "What is stored here is not an index node."
                             {:type :datahike.cbor/invalid-node :address address}))
                (swap! stats update :reads inc)
                (wrapped/miss cache address node)
                node)]
        #?(:clj (admit! (k/get store address nil {:sync? true}))
           :cljs
           (if (false? (:sync? opts))
             ;; Async arm, cache miss. Sync-capability is a property of EACH
             ;; READ, not of the store: a tiered store serves its warm memory
             ;; frontend synchronously and only a frontend MISS needs the
             ;; async backend (browser deployments sync their working set up
             ;; front — CI proved a store-level classification wrong). So try
             ;; the synchronous read first — a hit stays on the partial-cps
             ;; trampoline — and fall back to the channel-adapted async read
             ;; only when the store throws, where real IO dominates the hop.
             (let [sync-result (try
                                 {:node (k/get store address nil (assoc opts :sync? true))}
                                 (catch :default _ nil))]
               (if sync-result
                 (async (admit! (:node sync-result)))
                 (async
                  (admit! (pa/await (chan->async-expr
                                     (k/get store address nil (assoc opts :sync? false))))))))
             ;; Sync arm: a read the store cannot serve synchronously (async-
             ;; only backend, or a tiered frontend miss) is the honest runtime
             ;; boundary of the synchronous API — surface it as an actionable
             ;; error instead of konserve's internal assertion.
             (try
               (admit! (k/get store address nil (assoc opts :sync? true)))
               (catch :default e
                 (if (#{:node-not-found :datahike.cbor/invalid-node :datahike.cbor/invalid-value} (:type (ex-data e)))
                   (throw e)
                   (throw (ex-info "This read requires asynchronous store access; the synchronous API cannot serve it. Use the async query API, or ensure the data is synced into a synchronous tier (memory frontend) first."
                                   {:error :storage/sync-read-unavailable
                                    :address address
                                    :cause-message #?(:cljs (.-message e) :clj (ex-message e))}))))))))))
  (markFreed [_ address]
    ;; AT MOST ONCE per address. `markFreed` is a multiset of "superseded by the
    ;; version being produced" events, not a set of facts: two versions derived from
    ;; one stored parent both legitimately supersede its nodes, so both report them.
    ;; That is ordinary structural sharing, not a race — measured on plain
    ;; `(conj base x)` / `(conj base y)`: 6 calls for 3 addresses, every one doubled.
    ;;
    ;; `freed-addresses` is a VECTOR and feeds `online-gc/recycle-freed-addresses!`,
    ;; which pushes onto a freelist that `freelist-pop!` draws from. A duplicate there
    ;; means the SAME address is handed to two different nodes — the second store
    ;; overwrites the first and any parent still pointing at it reads the wrong node.
    ;; Verified: recycling [A A B] popped B, A, A.
    ;;
    ;; `freed-set` already exists as the membership index; it just was not consulted.
    ;; The check-then-swap is not atomic, but marking happens on the write path, which
    ;; is single-writer per store by datahike's own contract — and `recycle` de-dupes
    ;; again as a backstop.
    (when (and address (not (contains? @freed-set address)))
      ;; Monotonic stamp (konserve's write clock) — compared against
      ;; online-GC's grace cutoff, which reads the same source.
      (let [now (ku/now)]
        (log/trace :datahike/index-freed {:address address})
        (swap! freed-set conj address)
        (swap! freed-addresses conj [address now]))))
  (isFreed [_ address]
    (contains? @freed-set address))
  (freedInfo [_ address]
    (when (contains? @freed-set address)
      "Address has been marked as freed")))

(defn- durable-store
  "The konserve store a CachedStorage persists to, nil for any other IStorage."
  [storage]
  (when (instance? CachedStorage storage) (:store storage)))

(def init-stats {:writes   0
                 :reads    0
                 :accessed 0})

(defn create-storage [store config]
  (CachedStorage. store config
                  ;; PASSED IN, not acquired here. A cache is owned by the
                  ;; connection registry, which is what gives it a lifetime; a
                  ;; storage that reached into a global for one could not be
                  ;; released, isolated, or rolled back. Paths with no connection
                  ;; behind them -- `create-database`, `database-exists?` -- pass
                  ;; nothing and get a private cache, which is correct: nothing
                  ;; will ever release them.
                  (or (get store di/node-cache-key)
                      (di/make-node-cache (:store-cache-size config)))
                  (atom init-stats)
                  (atom [])
                  (atom [])  ;; freed-addresses: vector of [address timestamp] pairs
                  (atom #{}) ;; freed-set: HashSet for O(1) isFreed lookups
                  (atom [])  ;; freelist: vector of reusable addresses (used as stack via peek/pop)
                  (atom (fn [_] nil))))

(def ^:const DEFAULT_BRANCHING_FACTOR 512)

;; Up to this size every step writes clearly less (design note of the 0.9 format, 6.2).
(def ^:const DEFAULT_DIFF_BUF_SIZE 128)

;; The root meta carries `:index-type` (for the comparator) and `:pss/storage-id` (so a wire reader
;; resolves this store's storage from the registry in pss `impl.nodes`). In-store reads ignore
;; `:pss/storage-id` (lexical resolver); it's there to make new roots wire-ready.
(defn- root-meta [store index-type]
  (cond-> {:index-type index-type}
    (:datahike/store-id store) (assoc pss-nodes/storage-id-key (:datahike/store-id store))))

(defmethod di/empty-index :datahike.index/persistent-set [_index-name store index-type _]
  (let [^PersistentSortedSet pset (psset/sorted-set* {:comparator (index-type->cmp-quick index-type false)
                                                      :storage (:storage store)
                                                      :branching-factor (:datahike/branching-factor store DEFAULT_BRANCHING_FACTOR)
                                                      :diff-buf-size (:datahike/diff-buf-size store 0)})]
    (with-meta pset (root-meta store index-type))))

(defmethod di/init-index :datahike.index/persistent-set [_index-name store datoms index-type _ {:keys [indexed]}]
  (let [arr (if (= index-type :avet)
              (->> datoms
                   (filter #(contains? indexed (.-a ^Datom %)))
                   to-array)
              (cond-> datoms
                (not (arrays/array? datoms))
                (arrays/into-array)))
        _ (arrays/asort arr (index-type->cmp-quick index-type false))
        ;; Wire the PSS storage at CONSTRUCTION on cljs (as empty-index's sorted-set*
        ;; does): the cljs PersistentSortedSet keeps storage on `.-storage`, set via
        ;; the :storage opt — the JVM-style post-hoc `(set! (.-_storage pset) …)` below
        ;; doesn't reach it, so without this a POPULATED index (a new database holds the
        ;; datoms of the system entities) fails to flush ("BTSet/store requires
        ;; IStorage"). JVM path is unchanged.
        ^PersistentSortedSet pset (psset/from-sorted-array (index-type->cmp-quick index-type false)
                                                           arr
                                                           (arrays/alength arr)
                                                           #?(:clj  {:branching-factor (:datahike/branching-factor store DEFAULT_BRANCHING_FACTOR)
                                                                     :diff-buf-size (:datahike/diff-buf-size store 0)}
                                                              :cljs {:branching-factor (:datahike/branching-factor store DEFAULT_BRANCHING_FACTOR)
                                                                     :diff-buf-size (:datahike/diff-buf-size store 0)
                                                                     :storage (:storage store)}))]
    #?(:clj (set! (.-_storage pset) (:storage store)))
    (with-meta pset (root-meta store index-type))))

;; Streaming bulk index build. `:sync?` picks the arm; the result is a set under
;; `true` and a continuation otherwise.
;;
;; `:flush-fn` is SUPPLIED BY THE CALLER and this namespace never builds one.
;; That is not tidiness. `IStorage/store` only buffers onto `pending-writes`, so
;; something must drain it or the caller's buffer grows to the whole index — but
;; draining means writing nodes that nothing references yet, and
;; `datahike.gc-guard` states the rule for that: the ENTIRE values-then-pointer
;; sequence must hold the guard, or a concurrent mark sees unreferenced nodes,
;; sweeps them, and the eventual commit publishes a root pointing at deleted
;; addresses.
;;
;; That sequence spans this build AND the commit that follows it, so nothing here
;; can hold the guard for the right span — only the caller can. An earlier
;; version drained from inside this namespace, unguarded, which is exactly the
;; blind spot `gc_guard.cljc` was written to close.
;;
;; `datahike.writing/bulk-flush-fn` is the supported way to obtain one: it lives
;; next to `write-pending-kvs!` and the guard, which is where durability policy
;; belongs.
(defmethod di/init-index-sorted :datahike.index/persistent-set
  [_index-name store sorted-datoms index-type _
   {:keys [indexed sync? flush-fn] :or {sync? #?(:clj true :cljs false)}}]
  (let [xs (if (= index-type :avet)
             (filter #(contains? indexed (.-a ^Datom %)) sorted-datoms)
             sorted-datoms)
        opts {:branching-factor (:datahike/branching-factor store DEFAULT_BRANCHING_FACTOR)
              :diff-buf-size (:datahike/diff-buf-size store 0)
              :storage (:storage store)
              :flush-fn flush-fn
              :sync? sync?}
        cmp (index-type->cmp-quick index-type false)]
    #?(:clj
       (let [^PersistentSortedSet pset (psset/from-sorted-seq cmp xs opts)]
         ;; JVM constructs without storage and attaches it afterwards; the cljs
         ;; set keeps storage on `.-storage`, set from the `:storage` opt above,
         ;; which this `set!` would not reach.
         (set! (.-_storage pset) (:storage store))
         (with-meta pset (root-meta store index-type)))
       :cljs
       ;; Under `:sync? false` the builder returns a partial-cps expression, so
       ;; the metadata has to be attached inside the continuation. The caller
       ;; gets a set or an expression according to the `:sync?` it asked for —
       ;; the same contract every other storage-touching entry point here has.
       (if sync?
         (with-meta (psset/from-sorted-seq cmp xs opts) (root-meta store index-type))
         (fn [resolve reject]
           ((psset/from-sorted-seq cmp xs opts)
            (fn [pset] (resolve (with-meta pset (root-meta store index-type))))
            reject))))))

(defmethod di/add-konserve-handlers :datahike.index/persistent-set [config store]
  (let [store-id (or (get-in config [:store :id]) (:id config))  ; the konserve store's UUID
        bf       (get-in config [:index-config :branching-factor] DEFAULT_BRANCHING_FACTOR)
        ;; diff-buf write-buffering. Like bf this is a
        ;; create-time-fixed per-store setting consumed when fresh sets are built
        ;; (empty-index/init-index); restore needs nothing — node and root blobs
        ;; self-describe their :diff-buf-size via the canonical handlers.
        dbs      (get-in config [:index-config :diff-buf-size] DEFAULT_DIFF_BUF_SIZE)]
    (if-let [storage-atom (:storage-atom store)]
      ;; Pre-configured (e.g. LMDB) store — handlers already attached; just create the storage.
      (let [storage (or (:storage store) (create-storage store config))]
        (reset! storage-atom storage)
        (assoc store :storage storage :datahike/store-id store-id
               :datahike/branching-factor bf :datahike/diff-buf-size dbs
               delta/states-key (delta/new-states)))

      ;; Values are CBOR; `datahike.cbor.nodes` holds the form of a node. The
      ;; circular storage↔store reference is broken by
      ;; a write-once cell LOCAL to this connection's serializer (set just below,
      ;; after the store is built), not by the global registry: each connection (e.g.
      ;; a branch) has its own CachedStorage over its own konserve connection, and a
      ;; map from store id to storage would conflate siblings and go stale when one of
      ;; them is released. The global registry is for a peer on the wire. An atom is
      ;; the cljc write-once cell (cljs has no promise).
      (let [storage-cell (atom nil)
            floats   (atom {})
            registry (cbor-nodes/install
                      (boring/tag-registry)
                      {:resolve-storage (fn [_] @storage-cell)
                       :resolve-cmp     (fn [m] (index-type->cmp-quick (:index-type m) false))
                       :floats          floats
                       :default-bf      bf})
            _       (when-not (contains? #{nil :BoringSerializer} (:default-serializer store))
                      (throw (ex-info "The store does not write CBOR; its backend ignores [:config :encoding :serializer]."
                                      {:type :datahike.store/unsupported-serializer
                                       :serializer (:default-serializer store)})))
            store   (k/assoc-serializers store {:BoringSerializer (boring-serializer registry {:index 0 :incl-metadata? false})})
            storage (or (:storage store) (create-storage store config))]
        (reset! storage-cell storage)
        (assoc store :storage storage :datahike/store-id store-id
               :datahike/branching-factor bf :datahike/diff-buf-size dbs
               elements/floats-key floats
               delta/states-key (delta/new-states))))))

(defmethod di/root-count-known? :datahike.index/persistent-set [_index-name pset]
  #?(:clj  (if (instance? PersistentSortedSet pset)
             (>= (.-_count ^PersistentSortedSet pset) 0)
             true)
     :cljs (if (instance? BTSet pset)
             (let [c (.-cnt pset)] (and (some? c) (>= c 0)))
             true)))

#?(:clj
   (defmethod di/count-census :datahike.index/persistent-set [_index-name pset]
     (when (instance? PersistentSortedSet pset)
       (psset/count-census pset))))

#?(:clj
   (defmethod di/recount :datahike.index/persistent-set [_index-name pset]
     (if (instance? PersistentSortedSet pset)
       ;; `recount` keeps the set's meta (:index-type) and storage.
       (psset/recount pset)
       pset)))

(defmethod di/with-storage :datahike.index/persistent-set [_index-name pset storage]
  ;; A PSS root carries its IStorage in the `_storage` field — connection-
  ;; scoped context, not value state: the canonical write handler strips it
  ;; and the read handler re-binds it on deserialize. Identity-preserving
  ;; stores (a tiered memory frontend) return live roots WITHOUT
  ;; deserializing, so binding must not rely on serialization. Produce a
  ;; shallow copy bound to `storage` (nil ⇒ detached), sharing the node
  ;; tree; the comparator is rebuilt from :index-type meta exactly as the
  ;; read handler does, so the copy equals what a deserialize would yield.
  #?(:clj
     (if (instance? PersistentSortedSet pset)
       (let [^PersistentSortedSet p pset
             m (meta p)
             cmp (index-type->cmp-quick (:index-type m) false)]
         ;; A detached copy may carry an UNKNOWN cached count (-1) after a
         ;; restore+mutate; that's fine — since PSS 0.4.132 the root write
         ;; handler serializes the cached value as-is (no storage-dependent
         ;; recompute) and readers resolve it lazily with their own storage.
         ;; Guarded by store_test/test-detached-root-count-after-reopen.
         (PersistentSortedSet. m cmp (.-_address p) storage (.-_root p)
                               (.-_count p) (.-_settings p) (.-_version p)))
       pset)
     :cljs
     (if (instance? BTSet pset)
       (BTSet. (.-root pset) (.-cnt pset) (.-comparator pset) (.-meta pset)
               nil storage (.-address pset) (.-settings pset))
       pset)))

(defmethod di/stored-index :datahike.index/persistent-set [_index-name store index-type address count]
  (pss-nodes/blob->root
   (pss-nodes/reader-context
    {:resolve-storage (constantly (:storage store))
     :resolve-cmp     (fn [m] (index-type->cmp-quick (:index-type m) false))
     :default-bf      DEFAULT_BRANCHING_FACTOR})
   {:meta             (root-meta store index-type)
    :address          address
    :count            count
    :branching-factor (:datahike/branching-factor store)
    :diff-buf-size    (:datahike/diff-buf-size store)}))

(defmethod di/konserve-backend :datahike.index/persistent-set [_index-name store]
  store)

(defmethod di/fixed-index-config :datahike.index/persistent-set [_index-name index-config]
  ;; the fallbacks `add-konserve-handlers` applies, made explicit
  (merge {:branching-factor DEFAULT_BRANCHING_FACTOR
          :diff-buf-size DEFAULT_DIFF_BUF_SIZE}
         index-config))

(defmethod di/default-index-config :datahike.index/persistent-set [_index-name]
  ;; branching-factor and diff-buf-size are NOT defaulted into the stored config — they're read with
  ;; fallbacks (DEFAULT_BRANCHING_FACTOR / DEFAULT_DIFF_BUF_SIZE) in add-konserve-handlers, so an unset config stays {}
  ;; (and a user may still override via :index-config {:branching-factor n :diff-buf-size n} at
  ;; create time; both are create-time-fixed and adopted from the stored config at connect).
  {})
