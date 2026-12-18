(ns ^:no-doc datahike.index.persistent-set
  (:require #?@(:jolt [[org.replikativ.persistent-sorted-set.impl.node :as node]
                       [org.replikativ.persistent-sorted-set.leaf :as leaf]])
            #?(:jolt [org.replikativ.persistent-sorted-set.impl.storage :refer [IStorage]])
            #?(:jolt [fress.api :as fress])
            [clojure.string]
            [konserve.utils :as ku]
            [org.replikativ.persistent-sorted-set :as psset]
            #?(:cljs [org.replikativ.persistent-sorted-set.btset :as btset :refer [BTSet]])
            #?(:cljs [org.replikativ.persistent-sorted-set.branch :as branch :refer [Branch]])
            #?(:cljs [org.replikativ.persistent-sorted-set.leaf :refer [Leaf]])
            #?(:cljs [org.replikativ.persistent-sorted-set.impl.storage :refer [IStorage]])
            #?(:cljs [is.simm.partial-cps.async :as pa :refer-macros [async]])
            #?(:cljs [clojure.core.async :as async])
            [org.replikativ.persistent-sorted-set.arrays :as arrays]
            #?@(:clj  [[clojure.core.cache :as cache]
                       [clojure.core.cache.wrapped :as wrapped]]
                :cljs [[cljs.cache :as cache]
                       [cljs.cache.wrapped :as wrapped]])
            [datahike.datom :as dd :refer [index-type->cmp-quick]]
            [org.replikativ.persistent-sorted-set.fressian :as pss-fress]
            [datahike.constants :refer [tx0 txmax]]
            [datahike.index.audit :as audit :refer [IAuditable]]
            [datahike.index.interface :as di :refer [IIndex]]
            [datahike.index.persistent-set.warm :as warm]
            [datahike.tools :as dt]
            [konserve.core :as k]
            [konserve.serializers :refer [fressian-serializer boring-serializer]]
            [org.replikativ.persistent-sorted-set.cbor :as pss-cbor]
            [datahike.cbor.elements :as elements]
            #?(:cljs [fress.api :as fress])
            [hasch.core :refer [uuid squuid]]
            [replikativ.logging :as log])
  #?(:cljs (:require-macros [datahike.index.persistent-set :refer [generate-slice-comparator-constructor]]))
  #?(:clj (:import [datahike.datom Datom]
                   [org.fressian.handlers WriteHandler ReadHandler]
                   [org.replikativ.persistent_sorted_set PersistentSortedSet #?@(:jolt [] :clj [IStorage]) Leaf Branch ANode Settings]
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

(defn remove-datom [pset ^Datom datom index-type]
  (psset/disj pset datom (index-type->cmp-quick index-type false)))

(defn insert [pset ^Datom datom index-type]
  ;; Use lookup with prefix comparator - O(log n) with zero allocations
  ;; Prefix comparator checks only (e,a,v) to find if ANY datom exists with same triple
  (if #?(:jolt (psset/lookup pset datom (dd/index-type->cmp-prefix index-type))
         :clj (.lookup ^PersistentSortedSet pset datom (dd/index-type->cmp-prefix index-type))
         :cljs (psset/lookup pset datom (dd/index-type->cmp-prefix index-type)))
    pset
    (psset/conj pset datom (index-type->cmp-quick index-type))))

(defn temporal-insert [pset ^Datom datom index-type]
  (psset/conj pset datom (index-type->cmp-quick index-type false)))

(defn upsert [pset ^Datom datom index-type old-datom]
  (if old-datom
    (if (= index-type :avet)
      (-> pset
          (psset/disj old-datom (index-type->cmp-quick index-type))
          (psset/conj datom (index-type->cmp-quick index-type)))
      (psset/replace pset old-datom datom (dd/index-type->cmp-replace index-type)))
    (psset/conj pset datom (index-type->cmp-quick index-type))))

(defn temporal-upsert [pset ^Datom datom index-type {old-val :v}]
  (let [{:keys [e a v tx added]} datom]
    (if added
      (if (some? old-val)
        (if (= v old-val)
          pset
          (-> pset
              (psset/conj (dd/datom e a old-val tx false)
                          (index-type->cmp-quick index-type false))
              (psset/conj datom
                          (index-type->cmp-quick index-type false))))
        (psset/conj pset datom (index-type->cmp-quick index-type false)))
      (if (some? old-val)
        (psset/conj pset
                    (dd/datom e a old-val tx false)
                    (index-type->cmp-quick index-type false))
        pset))))

(declare durable-store)

(defn- stored-child-addresses
  "The child addresses a STORED node names: its durable anchors. Never its
   resident children, which under :diff-buf-size are the writer's newer
   in-memory versions (#1112). Throws on anything that is not a settled node."
  [node address]
  (cond
    (instance? #?(:jolt org.replikativ.persistent_sorted_set.branch.Branch :default Branch) node)
    (let [children #?(:jolt (vec (.-addresses node)) :clj (vec (.addresses ^Branch node)) :cljs (vec (.-addresses ^Branch node)))]
      (when-not (and (seq children) (every? some? children))
        (throw (ex-info "Stored branch names an unsettled child; refusing to mark."
                        {:type :datahike/gc-invalid-node-edges :address address})))
      {:level #?(:jolt (.-level node) :clj (.level ^Branch node) :cljs (.-level ^Branch node)) :children children})
    (instance? #?(:jolt org.replikativ.persistent_sorted_set.leaf.Leaf :default Leaf) node) {:level 0 :children []}
    :else (throw (ex-info "Node not found in storage; refusing to mark."
                          {:type :node-not-found :address address}))))

(defn- durable-walk
  "Mark by reading each branch from the konserve store, bypassing the
   connection's node cache, and following the addresses it was stored with.
   A cold read of the root projects buffered slots from exactly these anchors,
   so this is the set a cold read needs. Leaves are named, not read."
  [store root-address inline-root]
  (loop [pending [[root-address inline-root]] acc (transient #{})]
    (if-let [[address node] (peek pending)]
      (let [pending (pop pending)]
        (if (contains? acc address)
          (recur pending acc)
          (let [node (if (fn? node)
                       ;; The root: stored under its address, or fused inline
                       ;; into the commit record (then only the seeded copy has it).
                       (or (k/get store address nil {:sync? true}) (node))
                       (k/get store address nil {:sync? true}))
                {:keys [level children]} (stored-child-addresses node address)
                acc (conj! acc address)]
            (if (= 1 level)
              (recur pending (reduce conj! acc children))
              (recur (into pending (map #(vector % nil)) children) acc)))))
      (persistent! acc))))

(defn mark [pset]
  ;; The flushed root address and the storage are fields whose names differ per
  ;; runtime; reading the bare JVM field on cljs always saw nil and wrongly
  ;; threw here, so GC never ran on ClojureScript. PSS's accessors name them.
  (let [address (psset/root-address pset)
        storage (psset/storage pset)]
    (when-not address
      (throw (ex-info "Index needs to be properly flushed before marking."
                      {:type :flush-before-marking})))
    (if-let [store (durable-store storage)]
      (durable-walk store address #?(:jolt #(.-root pset) :clj #(.root ^PersistentSortedSet pset) :cljs #(.-root pset)))
      (let [addresses (atom #{})]
        (psset/walk-addresses pset (fn [address] (swap! addresses conj address)))
        @addresses))))

(defn- prefix-comparator [index-type]
  (case index-type
    :eavt dd/cmp-datoms-eavt-replace
    :aevt dd/cmp-datoms-aevt-replace
    :avet dd/cmp-datoms-av-only))

;; BTSet implements both arities on its prototype. ^not-native lets CLJS
;; call the options arity directly without a second protocol dispatch.
#?(:cljs (def ^:private sync-read {:sync? true}))

#?(:jolt nil :default (extend-type #?(:clj PersistentSortedSet :cljs BTSet)
                        IIndex
                        (-slice
                          #?(:cljs ([pset from to index-type] (di/-slice ^not-native pset from to index-type sync-read)))
                          ([^PersistentSortedSet pset from to index-type #?@(:cljs [opts])]
                           (psset/slice pset from to (slice-comparator-constructor index-type from to) #?@(:cljs [opts]))))
                        (-rslice
                          #?(:cljs ([pset from to index-type] (di/-rslice ^not-native pset from to index-type sync-read)))
                          ([^PersistentSortedSet pset from to index-type #?@(:cljs [opts])]
     ;; Reverse bounds start at the upper end. The comparator handles
     ;; nil components of both bounds symmetrically.
                           (psset/rslice pset from to (slice-comparator-constructor index-type from to) #?@(:cljs [opts]))))
                        (-lookup-prefix
                          #?(:cljs ([pset key index-type] (di/-lookup-prefix ^not-native pset key index-type sync-read)))
                          ([^PersistentSortedSet pset key index-type #?@(:cljs [opts])]
                           (let [cmp (prefix-comparator index-type)]
                             #?(:clj  (.lookup pset key cmp)
                                :cljs (psset/lookup pset key cmp opts)))))
                        #?(:cljs
                           (-lookup-ge
                            ([pset key] (di/-lookup-ge ^not-native pset key sync-read))
                            ([pset key opts] (btset/lookup-ge pset key nil opts))))
                        (-count-slice
                          #?(:cljs ([pset from to cmp] (di/-count-slice ^not-native pset from to cmp sync-read)))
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
                        (-insert [^PersistentSortedSet pset datom index-type _op-count]
                          (insert pset datom index-type))
                        (-temporal-insert [^PersistentSortedSet pset datom index-type _op-count]
                          (temporal-insert pset datom index-type))
                        (-upsert [^PersistentSortedSet pset datom index-type _op-count old-datom]
                          (upsert pset datom index-type old-datom))
                        (-temporal-upsert [^PersistentSortedSet pset datom index-type _op-count old-val]
                          (temporal-upsert pset datom index-type old-val))
                        (-remove [^PersistentSortedSet pset datom index-type _op-count]
                          (remove-datom pset datom index-type))
                        (-flush [^PersistentSortedSet pset _]
                          (psset/store pset)
                          pset)
                        (-transient [^PersistentSortedSet pset]
                          (transient pset))
                        (-persistent! [^PersistentSortedSet pset]
                          (persistent! pset))
                        (-mark [^PersistentSortedSet pset]
                          (mark pset))
                        (-warm! [^PersistentSortedSet pset opts]
    ;; EXPERIMENTAL. Breadth-first, budget-bounded prefetch — see
    ;; datahike.index.persistent-set.warm for why this exists at all, and for
    ;; the ClojureScript arm, which is a marked TODO rather than a rewrite.
                          (warm/warm! pset opts))
                        (-root-node [^PersistentSortedSet pset]
    ;; In-memory top node; populated after -flush set the root/address.
    ;;
    ;; The two arms are NOT equivalent, and the difference is now reachable.
    ;; `.root` on the JVM is the method, which lazily restores from the stored
    ;; address; `.-root` on ClojureScript is the raw field, which is nil for an
    ;; ADDRESS-ROOTED set — exactly what `init-index-sorted` produces, since a
    ;; streaming build stores each node as it fills and keeps only the root
    ;; address.
    ;;
    ;; The consequence is bounded: the only caller is root fusion
    ;; (`writing/db->stored`), and the restore side is presence-based
    ;; (`cond-> ... root (-seed-root! root)`), so a nil here costs one storage
    ;; read for the root and nothing else. Deliberately NOT "fixed" by
    ;; restoring here: on ClojureScript a sync restore can raise
    ;; :storage/sync-read-unavailable, which would turn a graceful loss of an
    ;; optimisation into a failed commit.
                          #?(:clj  (.root pset)
                             :cljs (.-root pset)))
                        (-seed-root! [^PersistentSortedSet pset root-node]
    ;; Install an inlined (fused) root so root() returns it without a
    ;; storage round-trip; deeper children stay lazy via the set's storage.
                          #?(:clj  (set! (.-_root pset) root-node)
                             :cljs (set! (.-root pset) root-node))
                          pset)))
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

(defn- branch-content-uuid
  "Content-addressed UUID of a Branch. Baseline (no diff-buf slots): hash of the
   child-address vector — UNCHANGED from pre-diff-buf stores. With buffered slots,
   the durable representation is (anchors + per-child diffs), so the slots must
   fold into the hash: two logically different trees can share identical anchor
   addresses and differ only in their diffs, and a tampered slot diff would
   otherwise be invisible to the merkle audit. Slot data is canonicalized via
   `canon` so live and restored nodes hash identically. Representation-dependent
   by design: the same logical content hashes differently under different
   :diff-buf-size settings (which are create-time-fixed per store)."
  [^Branch node]
  (let [addrs #?(:clj (vec (.addresses ^Branch node))
                 :cljs (vec (.-addresses node)))
        slots #?(:clj (.slotsForStorage ^Branch node)
                 :cljs (branch/slots-for-storage node))]
    (if (seq slots)
      (uuid [addrs (canon slots)])
      (uuid addrs))))

(defn- leaf-content-uuid
  "Content-addressed UUID of a Leaf: hash of its datoms in vector form."
  [node]
  (uuid (mapv (comp vec seq) #?(:clj (.keys ^Leaf node) :cljs (.-keys node)))))

(defn- gen-address [#?(:clj ^ANode node :cljs node) crypto-hash?]
  (if crypto-hash?
    (if (instance? Branch node)
      (branch-content-uuid node)
      (leaf-content-uuid node))
    (squuid)))  ;; Sequential UUID for better index locality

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
  "Like walk-pss-address! but for a node already in hand — used for a FUSED
   root, which is inlined in the db-record and therefore not a separate
   konserve object. Recomputes the node's content UUID (same projections as
   gen-address: a Branch folds its diff-buf slots, so a tampered buffered
   diff is detected like any other content), confirms it equals `address`,
   and recurses into its children (which ARE separate objects) via
   walk-pss-address!."
  [store node address verified errors]
  (when-not (contains? @verified address)
    (let [recomputed (cond
                       (instance? Branch node)
                       (branch-content-uuid node)
                       (instance? Leaf node)
                       (leaf-content-uuid node))]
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

#?(:jolt nil :default (extend-type #?(:clj PersistentSortedSet :cljs BTSet)
                        IAuditable
                        (-merkle-root [pset]
    ;; gen-address (above) makes every node UUID a recursive content
    ;; hash of its datoms under :crypto-hash?, so the root address
    ;; captures the whole tree. Set by psset/store during -flush.
    ;; Returns nil when unflushed; never throws.
                          #?(:clj (.-_address ^PersistentSortedSet pset) :cljs (.-address pset)))
                        (-recompute-merkle-root [pset]
    ;; Walk the tree from konserve, deserialize each node, and confirm
    ;; its bytes hash back to its address. Konserve does NOT verify
    ;; content on read, so without this walk a tampered .ksv file would
    ;; round-trip undetected — only the in-memory address would still
    ;; look correct. Returns a result map; never throws on mismatch.
    ;; Cross-platform: the walk/recompute (branch-content-uuid + canon +
    ;; uuid) is shared, so hashes match cross-host.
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
              ;; Fused root (root fusion): inlined in the db-record, not a
              ;; separate konserve object — a direct store read returns nil.
              ;; Verify the seeded in-memory root instead (recomputing its
              ;; content hash still detects db-record tampering of the root
              ;; on a cold connection), then recurse children (separate
              ;; objects) as usual.
                                    root-node (or (k/get store address nil {:sync? true})
                                                  #?(:clj (.root ^PersistentSortedSet pset) :cljs (.-root pset)))]
                                (if (nil? root-node)
                                  (swap! errors conj {:type :audit/node-missing :address address})
                                  (walk-pss-node! store root-node address verified errors))
                                (if (seq @errors)
                                  {:status :mismatch :root nil :errors @errors}
                                  {:status :ok :root address})))))))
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
   (defn- chan->async-expr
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
  (store [_ node #?(:jolt opts :cljs opts)]
    (@cost-center-fn :store)
    (swap! stats update :writes inc)
    (let [;; Only reuse addresses when not using crypto-hash (content-addressed storage
          ;; requires the address to match the content)
          reused (when-not (:crypto-hash? config)
                   (freelist-pop! freelist))
          address (or reused (gen-address node (:crypto-hash? config)))
          _ (log/trace :datahike/index-write {:address address :reused (boolean reused) :crypto-hash (:crypto-hash? config)})]
      ;; Evict old cached value when reusing an address
      (when reused
        (wrapped/evict cache address))
      ;; UN-FREE. An address we are publishing is LIVE, whatever an earlier
      ;; supersession said about it. PSS reports a free at MUTATION time — the old
      ;; root address goes to markFreed inside `cons`/`disjoin`, before store has
      ;; decided anything — and `IStorage.markFreed` is explicit that this is "a HINT,
      ;; not a reachability claim", leaving it to us to establish that no live version
      ;; needs an address before acting on it. We did not.
      ;;
      ;; Under `:crypto-hash?` an address is a pure function of content, so any commit
      ;; that ends with content it started with republishes the very address it just
      ;; superseded. Measured on a file store, bf 8, one `{:a 12345}` transacted and
      ;; then retractEntity'd: freed-set 14, reachable 39, OVERLAP 6 — six live nodes
      ;; marked freed, where the seed phase had overlap 0.
      ;;
      ;; That is not benign here. `freelist-pop!` above is already gated off for
      ;; crypto-hash, but online-gc's OTHER branch is `delete-freed-addresses!`
      ;; (online_gc.cljc:199/:219 select it precisely when crypto-hash? is on), so
      ;; those six blobs are deleted once the grace period expires — while the current
      ;; db still points at them.
      ;;
      ;; Not a concern with the default squuid addressing, where every write gets a
      ;; fresh address and a freed one is dead forever.
      ;;
      ;; This closes free-then-write, which is the order PSS actually produces. The
      ;; reverse (write, then free the same address later in one commit) would need a
      ;; per-commit written-set to catch; the one site that could produce it —
      ;; Branch.store freeing a flushed child's anchor — cannot, because a child with a
      ;; non-empty diff has different content from its anchor and so a different
      ;; address.
      (when (contains? @freed-set address)
        (log/trace :datahike/index-unfreed {:address address})
        (swap! freed-set disj address)
        (swap! freed-addresses (fn [pairs] (filterv #(not= address (first %)) pairs))))
      (swap! pending-writes conj [address node])
      (wrapped/miss cache address node)
      ;; The write itself is synchronous either way — it buffers onto
      ;; `pending-writes` and the address is derived from the node's content, so
      ;; no IO happens here. But a caller running under `:sync? false` AWAITS
      ;; what this returns, and awaiting a raw address is a type error, not a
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
  (restore [_ address #?(:jolt opts :cljs opts)]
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
                 (if (= :node-not-found (:type (ex-data e)))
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

;; The root meta carries `:index-type` (for the comparator) and `:pss/storage-id` (so a wire reader
;; resolves this store's storage from pss-fress/storage-registry). In-store reads ignore
;; `:pss/storage-id` (lexical resolver); it's there to make new roots wire-ready.
(defn- root-meta [store index-type]
  (cond-> {:index-type index-type}
    (:datahike/store-id store) (assoc pss-fress/storage-id-key (:datahike/store-id store))))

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
        ;; doesn't reach it, so without this a POPULATED index (attribute-refs ref-
        ;; datoms) fails to flush ("BTSet/store requires IStorage"), breaking
        ;; attribute-refs DB creation on cljs. JVM path is unchanged.
        ^PersistentSortedSet pset (psset/from-sorted-array (index-type->cmp-quick index-type false)
                                                           arr
                                                           (arrays/alength arr)
                                                           {:branching-factor (:datahike/branching-factor store DEFAULT_BRANCHING_FACTOR)
                                                            :diff-buf-size (:datahike/diff-buf-size store 0)
                                                            :storage (:storage store)})]
    #?(:jolt nil :clj (set! (.-_storage pset) (:storage store)))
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
    #?(:jolt (with-meta (psset/from-sorted-seq cmp xs opts) (root-meta store index-type))
       :clj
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

;; Datom — datahike's domain ELEMENT type, nested inside node :keys. Its handler recurses through
;; the canonical node codec. (vector form `[e a v tx added]`, read back via datom-from-reader.)
(def ^:private datom-read-handler
  {"datahike.datom.Datom"
   #?(:jolt (fn [rdr _ _] (dd/datom-from-reader (fress/read-object rdr)))
      :clj  (reify ReadHandler (read [_ rdr _ _] (dd/datom-from-reader (.readObject rdr))))
      :cljs (fn [rdr _ _] (dd/datom-from-reader (fress/read-object rdr))))})
(def ^:private datom-write-handler
  #?(:jolt {datahike.datom.Datom (fn [w d] (fress/write-tag w "datahike.datom.Datom" 1) (fress/write-object w (vec (seq d))))}
     :clj  {datahike.datom.Datom {"datahike.datom.Datom"
                                  (reify WriteHandler (write [_ w d] (.writeTag w "datahike.datom.Datom" 1)
                                                        (.writeObject w (vec (seq ^Datom d)))))}}
     :cljs {datahike.datom.Datom (fn [w d] (fress/write-tag w "datahike.datom.Datom" 1)
                                   (fress/write-object w (vec (seq d))))}))

(defmethod di/add-konserve-handlers :datahike.index/persistent-set [config store]
  (let [store-id (or (get-in config [:store :id]) (:id config))  ; the konserve store's UUID
        bf       (get-in config [:index-config :branching-factor] DEFAULT_BRANCHING_FACTOR)
        ;; diff-buf write-buffering (EXPERIMENTAL, default off). Like bf this is a
        ;; create-time-fixed per-store setting consumed when fresh sets are built
        ;; (empty-index/init-index); restore needs nothing — node and root blobs
        ;; self-describe their :diff-buf-size via the canonical handlers.
        dbs      (get-in config [:index-config :diff-buf-size] 0)]
    (if-let [storage-atom (:storage-atom store)]
      ;; Pre-configured (e.g. LMDB) store — handlers already attached; just create the storage.
      (let [storage (or (:storage store) (create-storage store config))]
        (reset! storage-atom storage)
        (assoc store :storage storage :datahike/store-id store-id
               :datahike/branching-factor bf :datahike/diff-buf-size dbs))

      ;; Standard fressian store — attach the CANONICAL PSS serializer with LEXICAL in-store
      ;; resolvers. The circular storage↔store reference is broken by a write-once cell LOCAL to THIS
      ;; connection's serializer (set just below, after the store is built) — NOT the global registry:
      ;; each connection (e.g. a branch) has its OWN CachedStorage over its own konserve connection,
      ;; so a per-connection cell is the correct, lifecycle-free resolver (a global store-id→storage
      ;; map would conflate sibling connections + go stale on one's release). An atom is the cljc
      ;; write-once cell (cljs has no promise). comparator = per-index via :index-type; no measure; bf
      ;; self-describes from the blob. (The global pss-fress/storage-registry is for the WIRE peer.)
      (let [storage-cell (atom nil)
            node-rh (pss-fress/read-handlers {:default-bf bf})
            root-rh (pss-fress/root-read-handler
                     {:resolve-storage (fn [_] @storage-cell)
                      :resolve-cmp     (fn [m] (index-type->cmp-quick (:index-type m) false))
                      :default-bf      bf})
            read-handlers*  (merge node-rh
                                   {pss-fress/set-tag root-rh}
                                   datom-read-handler
                                   ;; BACKWARDS COMPAT: legacy datahike.index.* tags → the canonical
                                   ;; handlers. Old {:keys}/{:level :keys :addresses :subtree-count}/
                                   ;; {:meta :address :count} are subsets; a missing :branching-factor
                                   ;; falls back to default-bf. New writes use the pss/ tags.
                                   {"datahike.index.PersistentSortedSet"        root-rh
                                    "datahike.index.PersistentSortedSet.Leaf"   (get node-rh pss-fress/leaf-tag)
                                    "datahike.index.PersistentSortedSet.Branch" (get node-rh pss-fress/branch-tag)})
            write-handlers* (merge pss-fress/write-handlers pss-fress/root-write-handlers datom-write-handler)
            store   (k/assoc-serializers store {:BoringSerializer (boring-serializer
                                                                   (elements/install-element-handlers
                                                                    (pss-cbor/registry {:default-bf bf
                                                                                        :resolve-storage (fn [_] @storage-cell)
                                                                                        :resolve-cmp (fn [m] (index-type->cmp-quick (:index-type m) false))})))
                                                :FressianSerializer (fressian-serializer read-handlers* write-handlers*)})
            storage (or (:storage store) (create-storage store config))]
        (reset! storage-cell storage)
        (assoc store :storage storage :datahike/store-id store-id
               :datahike/branching-factor bf :datahike/diff-buf-size dbs)))))

(defmethod di/root-count-known? :datahike.index/persistent-set [_index-name pset]
  #?(:clj  (if (instance? PersistentSortedSet pset)
             (>= (.-_count ^PersistentSortedSet pset) 0)
             true)
     :cljs (if (instance? BTSet pset)
             (let [c (.-cnt pset)] (and (some? c) (>= c 0)))
             true)))

#?(:jolt nil :clj
   (defmethod di/count-census :datahike.index/persistent-set [_index-name pset]
     (when (instance? PersistentSortedSet pset)
       (psset/count-census pset))))

#?(:jolt nil :clj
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

(defmethod di/konserve-backend :datahike.index/persistent-set [_index-name store]
  store)

(defmethod di/default-index-config :datahike.index/persistent-set [_index-name]
  ;; branching-factor and diff-buf-size are NOT defaulted into the stored config — they're read with
  ;; fallbacks (DEFAULT_BRANCHING_FACTOR / 0) in add-konserve-handlers, so an unset config stays {}
  ;; (and a user may still override via :index-config {:branching-factor n :diff-buf-size n} at
  ;; create time; both are create-time-fixed and adopted from the stored config at connect).
  {})

#?(:jolt (do
           (extend-type org.replikativ.persistent_sorted_set.BTSet
             IIndex
             (-insert [s d order _] (insert s d order))
             (-temporal-insert [s d order _] (temporal-insert s d order))
             (-upsert [s d order _ old] (upsert s d order old))
             (-temporal-upsert [s d order _ old] (temporal-upsert s d order old))
             (-remove [s d order _] (remove-datom s d order))
             (-flush [s _] (psset/store s) s)
             (-root-node [s] (.-root s))
             (-transient [s] s)
             (-persistent! [s] s)
             (-all [s] (seq s))
             (-seq [s] (seq s))
             (-count-slice [s lo hi cmp] (count (psset/slice s lo hi cmp)))
             (-count [s] (count s))
             (-has-subtree-counts? [s] (when-let [r (.-root s)] (not (neg? (node/subtree-count r)))))
             (-lookup-prefix [s k order] (psset/lookup s k (prefix-comparator order)))
             (-rslice [s hi lo order] (psset/rslice s hi lo (slice-comparator-constructor order hi lo)))
             (-slice [s lo hi order] (psset/slice s lo hi (slice-comparator-constructor order lo hi)))
             (-seed-root! [s n] (set! (.-root s) n) s)
             (-mark [s] (mark s))
             (-warm! [s opts] (warm/warm! s opts)))
           (defmethod di/empty-index :datahike.index/persistent-set [_ store order _]
             (let [settings (node/node-settings {:branching-factor (get store :datahike/branching-factor 512)})]
               (psset/sorted-set* (assoc settings :comparator (index-type->cmp-quick order false)
                                         :meta {:index-type order :pss/storage-id (:datahike/store-id store)}
                                         :storage (:storage store)))))
           (defmethod di/with-storage :datahike.index/persistent-set [_ s storage]
             (when s (psset/->BTSet (.-root s) (.-comparator s) (.-settings s) (meta s) storage (.-address s) (.-cnt s))))))

#?(:jolt (extend-type org.replikativ.persistent_sorted_set.BTSet IAuditable (-merkle-root [s] (.-address s))))
