(ns ^:no-doc datahike.commit-delta
  "The primary indexes in commit records.

   A record names an index by the address of its root and the number of its elements:

       {:indexes {:eavt [address count] …} …}

   Everything else about it is in the store header. `with-indexes` gives the record with the
   indexes themselves, under `:eavt-key` and so on.

   Between two checkpoints a commit writes no index root. Its record holds how each root
   differs from the one of the commit before it, under `:delta`:

       {:base  {:eavt-root address …}   the roots of the checkpoint, stored as nodes
        :gap   [commit-id …]            the commits since the checkpoint, up to its parent
        :roots {:eavt-root patch …}}    this commit's change, for each root it changed

   A reader fetches the base roots and the records of the gap together, and applies their
   patches in order and this record's last. In a database without commit records the head
   holds the whole difference to the checkpoint: no `:gap`, but the number of `:commits`.

   A checkpoint is a commit without `:delta`: its roots are nodes in the store under the
   addresses its indexes name. Between checkpoints an index names an address nothing is
   stored under. It identifies the root, and with `:crypto-hash?` it is its hash.

   A patch describes the root's blob (`impl.nodes/node->blob`) by position. It knows no
   order of datoms and no tree, so what it rebuilds is the root that was stored, not one
   with the same content:

       [0 value]            this value instead
       [1 removed added]    a vector without the elements at the positions `removed` of the
                            old one, and with `added` = [position element …] of the new one
       [2 {key patch} gone] a map with these keys changed, and those in `gone` removed

   The buffered changes of a branch, `:slots`, are kept by child position. When children
   were added or removed, those of the old root are first moved to where their child is in
   the new one."
  (:require #?(:clj  [clojure.core.async :as async]
               :cljs [clojure.core.async :as async :refer [go <!]])
            [datahike.datom #?@(:cljs [:refer [Datom]])]
            [datahike.index.interface :as di]
            #?@(:clj  [[clojure.core.cache.wrapped :as wrapped]]
                :cljs [[cljs.cache.wrapped :as wrapped]])
            [konserve.core :as k]
            [konserve.utils :refer [#?(:clj async+sync) *default-sync-translation*]
             #?@(:cljs [:refer-macros [async+sync]])]
            [org.replikativ.persistent-sorted-set.impl.nodes :as nodes]
            [replikativ.logging :as log]
            [superv.async #?(:clj :refer :cljs :refer-macros) [go-try- <?-]])
  #?(:clj (:import [datahike.datom Datom]
                   [java.util IdentityHashMap])))

(def index->root
  "Where a record names an index, and where it or its resolved form has the root."
  {:eavt-key :eavt-root, :aevt-key :aevt-root, :avet-key :avet-root
   :temporal-eavt-key :temporal-eavt-root
   :temporal-aevt-key :temporal-aevt-root
   :temporal-avet-key :temporal-avet-root})

;; ---------------------------------------------------------------------------
;; Indexes

(def ^:private layout
  "What a record calls an index, the key of the index itself, and the order of its elements."
  [[:eavt :eavt-key :eavt]
   [:aevt :aevt-key :aevt]
   [:avet :avet-key :avet]
   [:temporal-eavt :temporal-eavt-key :eavt]
   [:temporal-aevt :temporal-aevt-key :aevt]
   [:temporal-avet :temporal-avet-key :avet]])

(def ^:private index-keys (mapv second layout))

(defn without-indexes
  "`record` as it is stored, see the namespace: of its flushed indexes only what names them."
  [record]
  (let [named (into {} (keep (fn [[index index-key _]]
                               (when-let [tree (get record index-key)]
                                 (let [{:keys [address count]} (nodes/root->blob tree)]
                                   [index [address count]]))))
                    layout)
        other (not-empty (reduce dissoc (:merkle-roots record) index-keys))]
    (cond-> (assoc (reduce dissoc record (cons :merkle-roots index-keys)) :indexes named)
      other (assoc :merkle-roots other))))

(defn merkle-roots
  "The roots that the id of an audited commit covers: the addresses of its primary indexes,
   and what `:secondary` has for the others."
  [{:keys [indexes merkle-roots]}]
  (reduce (fn [roots [index index-key _]]
            (if-let [[address] (get indexes index)] (assoc roots index-key address) roots))
          merkle-roots
          layout))

(defn with-indexes
  "`record` with its indexes, bound to the storage of `store`. A record that has them already
   is returned as it is."
  [store record]
  (if-let [named (:indexes record)]
    (reduce (fn [record [index index-key order]]
              (if-let [[address count] (get named index)]
                (assoc record index-key
                       (di/stored-index :datahike.index/persistent-set store order address count))
                record))
            (-> record (dissoc :indexes) (assoc :merkle-roots (merkle-roots record)))
            layout)
    record))

(defn history?
  "Whether `record` has the indexes of a database with history."
  [record]
  (some? (or (:temporal-eavt-key record) (get-in record [:indexes :temporal-eavt]))))

;; ---------------------------------------------------------------------------
;; Patches

(defn- root->blob
  "The blob of a root with vectors for its sequences. `:ref-type` belongs to the process."
  [node]
  (reduce-kv (fn [blob k v]
               (cond-> blob
                 (and (some? v) (not (map? v)) (contains? #{:keys :addresses :child-measures} k))
                 (assoc k (vec v))))
             (dissoc (nodes/node->blob node) :ref-type)
             (nodes/node->blob node)))

(defn- blob->root [ctx blob]
  (if (:addresses blob) (nodes/blob->branch ctx blob) (nodes/blob->leaf ctx blob)))

(defn- same?
  "Whether the value stands without a patch. Datoms are compared by identity: a root shares
   those it did not change with the one before it, and their `=` leaves out the transaction."
  [a b]
  (or (identical? a b)
      (and (or (number? a) (uuid? a) (boolean? a) (keyword? a))
           (= a b)
           #?(:clj (identical? (class a) (class b)) :cljs true))))

(defn- lacks
  "A predicate: is this very object missing from `xs`?"
  [xs]
  #?(:clj  (let [m (IdentityHashMap.)]
             (doseq [x xs] (.put m x x))
             (fn [x] (not (.containsKey m x))))
     :cljs (let [s (js/Set. (to-array xs))]
             (fn [x] (not (.has s x))))))

(defn- vector-patch [old new]
  (let [new?    (lacks old)
        gone?   (lacks new)
        removed (into [] (keep-indexed (fn [i x] (when (gone? x) i))) old)
        added   (into [] (comp (map-indexed vector) (filter (fn [[_ x]] (new? x))) cat) new)
        kept    (remove gone? old)
        stays   (remove new? new)]
    (if (and (< (+ (count removed) (quot (count added) 2)) (count new))
             (= (- (count old) (count removed)) (- (count new) (quot (count added) 2)))
             (every? true? (map identical? kept stays)))
      [1 removed added]
      [0 new])))

(defn- unchanged?
  "Whether `patch` would find nothing. Most of what a root holds is like that from one commit
   to the next, and seeing it this way is much faster than making an empty patch of it."
  [old new]
  (cond
    (same? old new)
    true
    (and (map? old) (map? new))
    (and (= (count old) (count new))
         (reduce-kv (fn [_ k v] (or (unchanged? (get old k ::none) v) (reduced false))) true new))
    (and (vector? old) (vector? new))
    (let [n (count old)]
      (and (= n (count new))
           (loop [i 0]
             (or (= i n)
                 (and (unchanged? (nth old i) (nth new i)) (recur (inc i)))))))
    :else
    false))

(defn- patch [old new]
  (cond
    (and (map? old) (map? new))
    (let [changed (reduce-kv (fn [m k v]
                               (let [o (get old k ::none)]
                                 (cond (unchanged? o v) m
                                       (identical? ::none o) (assoc m k [0 v])
                                       :else (let [p (patch o v)]
                                               (if (contains? #{[2 {}] [1 [] []]} p) m (assoc m k p))))))
                             {} new)
          gone (into [] (remove #(contains? new %)) (keys old))]
      (cond-> [2 changed] (seq gone) (conj gone)))

    (and (vector? old) (vector? new))
    (vector-patch old new)

    :else [0 new]))

(defn- apply-patch [old [op a b :as p]]
  (case (int op)
    0 a
    1 (let [removed (set a)
            kept    (into [] (keep-indexed (fn [i x] (when-not (removed i) x))) old)
            size    (+ (count kept) (quot (count b) 2))]
        (loop [i 0, from-kept 0, from-added 0, out (transient [])]
          (cond
            (= i size) (persistent! out)
            (and (< from-added (count b)) (= i (nth b from-added)))
            (recur (inc i) from-kept (+ 2 from-added) (conj! out (nth b (inc from-added))))
            :else
            (recur (inc i) (inc from-kept) from-added (conj! out (nth kept from-kept))))))
    2 (reduce-kv (fn [m k p] (assoc m k (apply-patch (get m k) p)))
                 (reduce dissoc old b)
                 a)
    (log/raise "A commit record holds a change of an unknown kind."
               {:type :datahike/invalid-commit-delta :patch p})))

(defn- move-slots
  "`blob` with its slots at the positions their children have in `addresses`."
  [blob addresses]
  (if (or (nil? (:slots blob)) (= (:addresses blob) addresses))
    blob
    (let [position (into {} (map-indexed (fn [i a] [a i])) addresses)
          old      (:addresses blob)]
      (assoc blob :slots (reduce-kv (fn [m i slot]
                                      (if-let [j (get position (nth old i))] (assoc m j slot) m))
                                    {} (:slots blob))))))

(defn- root-patch [old new]
  (if (and old (= (:level old) (:level new)))
    (patch (cond-> old (:addresses new) (move-slots (:addresses new))) new)
    [0 new]))

(defn- apply-root-patch [old p]
  (let [moved (when (= 2 (nth p 0)) (get-in p [1 :addresses]))]
    (apply-patch (cond-> old moved (move-slots (apply-patch (:addresses old) moved))) p)))

(defn- weight
  "About how many bytes `patch` is before compression."
  [x]
  (cond (instance? Datom x) (+ 32 (weight #?(:clj (.-v ^Datom x) :cljs (.-v x))))
        (string? x)         (count x)
        #?@(:clj [(bytes? x) (alength ^bytes x)])
        (map? x)            (reduce-kv (fn [n k v] (+ n 4 (weight v))) 0 x)
        (vector? x)         (reduce (fn [n v] (+ n 1 (weight v))) 0 x)
        (uuid? x)           16
        (coll? x)           (reduce (fn [n v] (+ n 1 (weight v))) 0 x)
        :else               4))

;; ---------------------------------------------------------------------------
;; What a writer knows of a branch head
;;
;;   :cid        the commit
;;   :max-tx, :op-count  of its database
;;   :base       the addresses of its checkpoint's roots
;;   :addresses  the addresses its own indexes name
;;   :gap        for the next commit: the commits since the checkpoint, itself included
;;   :commits    their number
;;   :weight     about how many bytes a reader of the next commit loads for them
;;   :blobs      the roots the next change is described against, as far as they are known;
;;               one that is missing is still the base root
;;
;; The store of a connection keeps the states of the heads it has seen last. A commit whose
;; parents are not among them is a checkpoint.

(def states-key
  "Where the store of a connection has its states, an atom with `[commit-id state]` pairs."
  :datahike/commit-states)

(def ^:private ^:const max-states
  "Heads whose state is kept: the branches a connection's store writes at the same time."
  32)

(defn new-states [] (atom []))

(defn remember!
  "Keeps `state` for a commit on top of the one it belongs to, instead of that of `parents`."
  [store {:keys [cid] :as state} parents]
  (when-let [states (get store states-key)]
    (when cid
      (let [old? (conj (set parents) cid)]
        (swap! states (fn [kept]
                        (let [kept (into [] (remove (comp old? first)) kept)
                              kept (cond-> kept (<= max-states (count kept)) (subvec 1))]
                          (conj kept [cid state])))))))
  nil)

(defn known-state
  "The state of one of the commits `parents`, the latest one if there are several."
  [store parents]
  (let [parent? (set parents)]
    (some (fn [[cid state]] (when (parent? cid) state))
          (some-> (get store states-key) deref rseq))))

(def ^:private state-key ::state)

(def max-commits
  "Commits between two checkpoints: the records a cold reader fetches in its second round trip."
  50)

(def max-weight
  "Bytes of changes, about and uncompressed, between two checkpoints: what a cold reader has
   to apply, and what the writer keeps buffered."
  262144)

(def root-buffer
  "The most changes one root holds. Only a commit that retracts very much gets there, the
   limits above come first; it then writes the nodes with the most changes."
  8192)

(defn checkpoint-buffer
  "The most changes the root of one index holds after a checkpoint. Without any, a checkpoint
   writes every node that the commits since the last one changed, often for one datom each.
   With `:crypto-hash?` every commit hashes the whole root, changes included."
  [config]
  (if (:crypto-hash? config) 256 2048))

(def ^:private datom-weight
  "What one datom adds to the changes of a commit, about: it is in up to three indexes."
  150)

(defn root-addresses
  "`{:eavt-root address …}`: the roots that a record's indexes name."
  [record]
  (let [roots (merkle-roots record)]
    (into {} (keep (fn [[index-key root-key]]
                     (when-let [a (get roots index-key)] [root-key a])))
          index->root)))

(defn state
  "What a writer needs to put the next commit on top of `record`, which `resolve-roots`
   returned. Nil for one that has roots and does not say where they come from: a database
   as a peer sent it."
  [record]
  (or (get (meta record) state-key)
      (when (not-any? record (vals index->root))
        (let [addresses (root-addresses record)]
          {:cid (get-in record [:meta :datahike/commit-id])
           :max-tx (:max-tx record) :op-count (:op-count record)
           :base addresses :addresses addresses
           :gap [] :commits 0 :weight 0 :blobs {}}))))

(defn erases?
  "Whether the commit of `db` on top of the one with `state` has to write all changes into
   their nodes, because what they replaced must not stay in the store: for a purge, and
   without history for whatever was retracted."
  [{:keys [max-tx]} db]
  (or (nil? max-tx)
      (not (get-in db [:config :keep-history?] true))
      (< max-tx (:datahike/purged-tx db 0))))

(defn delta?
  "Whether the commit of `db` can hold its change against `state`, that of its parent, or has
   to be a checkpoint. A purge always is one: what it erases may be in the records of the gap,
   which stay as long as a commit names them."
  [{:keys [cid max-tx op-count commits weight base]} db]
  (boolean
   (and cid
        (seq base)
        (< (inc commits) max-commits)
        (< (+ weight (* datom-weight (max 0 (- (:op-count db 0) (or op-count 0))))) max-weight)
        (<= (:datahike/purged-tx db 0) max-tx))))

;; ---------------------------------------------------------------------------
;; Reading

(defn deliverable
  "`e`, or an exception about it when it is something that `go-try-` does not catch. Without
   that the channel would close empty, which reads as a result of nil."
  [e]
  (if (instance? #?(:clj Exception :cljs js/Error) e)
    e
    (ex-info "Fatal error." {:type :datahike/fatal-error} e)))

(defn dependencies
  "The keys of the store that `record` needs beside the nodes its roots name: the roots of
   its checkpoint and the commit records of its gap."
  [{:keys [delta]}]
  (into (set (vals (:base delta))) (:gap delta)))

(defn- read-all
  "The values under `ks`, in order, all requested at once where the store allows it."
  [store ks opts]
  (let [found! (fn [k v]
                 (cond
                   (nil? v) (log/raise "A commit needs an object that is not in the store."
                                       {:type :datahike/commit-dependency-missing :key k})
                   (instance? #?(:clj Throwable :cljs js/Error) v) (throw (deliverable v))
                   :else v))]
    (async+sync (:sync? opts) *default-sync-translation*
                (go-try-
                 (if (or #?(:cljs (:sync? opts)) (nil? (next ks)))
                   (loop [out [], ks (seq ks)]
                     (if ks
                       (recur (conj out (found! (first ks) (<?- (k/get store (first ks) nil opts)))) (next ks))
                       out))
                   ;; On threads of their own, because a caller that blocks can sit on one of
                   ;; the pool the reads would need.
                   (let [reads (mapv (fn [k]
                                       #?(:clj  (async/thread
                                                  (try (k/get store k nil (assoc opts :sync? true))
                                                       (catch Throwable e e)))
                                          :cljs (k/get store k nil opts)))
                                     ks)]
                     (loop [out [], ks (seq ks), reads reads]
                       (if ks
                         (recur (conj out (found! (first ks) #?(:clj  (if (:sync? opts)
                                                                        (async/<!! (first reads))
                                                                        (async/<! (first reads)))
                                                                :cljs (async/<! (first reads)))))
                                (next ks) (subvec reads 1))
                         out))))))))

(defn- resident
  "The node under `address` if the store's node cache has it, whose datoms are then the ones
   the indexes use."
  [store address]
  (some-> store :storage :cache (wrapped/lookup address)))

(defn- root-blobs
  "The blobs of the checkpoint roots `ks`, as far as there are any."
  [store base ks opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (let [warm (into {} (keep (fn [k] (when-let [a (get base k)] [k (resident store a)]))) ks)
                     cold (into [] (keep (fn [[k node]] (when (nil? node) k))) warm)
                     read (<?- (read-all store (mapv base cold) opts))]
                 (into {} (map (fn [[k node]] [k (root->blob node)]))
                       (into warm (map vector cold read)))))))

(defn- roots->nodes [store blobs]
  (let [ctx (nodes/reader-context {:default-bf (:datahike/branching-factor store)})]
    (reduce-kv (fn [m root-key blob] (assoc m root-key (blob->root ctx blob))) {} blobs)))

(defn- apply-roots [blobs patches]
  (reduce-kv (fn [m k p]
               (assoc m k (try (apply-root-patch (get m k) p)
                               (catch #?(:clj Exception :cljs :default) e
                                 (log/raise "A commit record holds a change that does not fit the commit before it."
                                            {:type :datahike/invalid-commit-delta :root k :error e})))))
             blobs patches))

(defn resolve-roots
  "`record` with its indexes (`with-indexes`), and with the roots that changed since its
   checkpoint, under `:eavt-root` and so on, when it is one that holds only their change. Any
   other record has all of them in the store. Everything that reads the indexes of a commit
   record goes through here first.

   The result has the `state` for a commit on top of it in its metadata.

   `:seen` in `opts`, an atom, lets a reader of many commits keep what it worked out for one
   checkpoint: it holds the roots of the last one it was used for."
  [store {:keys [delta] :as record} {:keys [sync? seen] :as opts}]
  (async+sync sync? *default-sync-translation*
              (go-try-
               (try
                 (if (or (nil? delta) (get (meta record) state-key))
                   (with-indexes store record)
                   (let [opts  (dissoc opts :seen)
                         {:keys [base gap roots]} delta
                         gap   (vec gap)
                         kept  (when seen (let [s @seen] (when (= base (:base s)) (:states s))))
                         known (fn [cid]
                                 (or (get kept cid)
                                     (let [s (known-state store [cid])] (when (= base (:base s)) s))))
                       ;; the longest part of the gap that is worked out already
                         [start from] (or (some (fn [n] (when-let [s (known (nth gap (dec n)))] [n s]))
                                                (range (count gap) 0 -1))
                                          [0 {:blobs {} :weight 0}])
                         todo  (subvec gap start)
                       ;; Without any of it all roots of the checkpoint are read with the rest of
                       ;; the gap: which of them it needs would take another round trip to know.
                         early (if (zero? start) (filterv #(nil? (resident store (get base %))) (keys base)) [])
                         found (<?- (read-all store (into (mapv base early) todo) opts))
                         records (subvec found (count early))
                         early (zipmap early (map root->blob (subvec found 0 (count early))))
                         patches (mapv (fn [cid record]
                                         (if (= base (get-in record [:delta :base]))
                                           (get-in record [:delta :roots])
                                           (log/raise "A commit record builds on one of another checkpoint."
                                                      {:type :datahike/invalid-commit-delta :commit cid})))
                                       todo records)
                         needed  (into #{} (comp (mapcat keys) (remove (:blobs from)) (remove early)) (conj patches roots))
                         touched (into #{} (mapcat keys) (conj patches roots))
                         base-blobs (merge (select-keys early touched)
                                           (<?- (root-blobs store base needed opts))
                                           (:blobs from))
                         steps  (vec (reductions apply-roots base-blobs patches))
                         blobs  (apply-roots (peek steps) roots)
                         cid    (get-in record [:meta :datahike/commit-id])
                         graph? (some? (:gap delta))
                         states (reductions (fn [s [blobs patches]]
                                              {:base base :blobs blobs :weight (+ (:weight s) (weight patches))})
                                            from
                                            (map vector (conj (subvec steps 1) blobs) (conj patches roots)))]
                     (when seen
                       (swap! seen (fn [s]
                                     {:base base
                                      :states (into (if (= base (:base s)) (:states s) {})
                                                    (map vector (conj todo cid) (rest states)))})))
                     (-> (merge (with-indexes store record) (roots->nodes store blobs))
                         (vary-meta assoc state-key
                                    {:cid       cid
                                     :max-tx    (:max-tx record)
                                     :op-count  (:op-count record)
                                     :base      base
                                     :addresses (root-addresses record)
                                     :gap       (when graph? (conj gap cid))
                                     :commits   (if graph? (inc (count gap)) (:commits delta))
                                     :weight    (:weight (last states))
                                   ;; what the next change is described against
                                     :blobs     (if graph? blobs base-blobs)}))))
                 (catch #?(:clj Throwable :cljs :default) e
                   (throw (deliverable e)))))))

;; ---------------------------------------------------------------------------
;; Writing

(defn checkpoint-state
  "The state after the checkpoint `cid`, whose `record` names the stored `roots`."
  [record roots cid]
  (assoc (state (vary-meta record dissoc state-key))
         :cid cid
         :blobs (into {} (map (fn [[k node]] [k (root->blob node)])) roots)))

(defn describe
  "The commit `cid` as a change against `state`. `record` names its indexes, `roots` are
   their roots. Yields `{:record … :state …}`: the record to store, and the state after it."
  [store {:keys [base gap commits blobs] :as state} record roots cid
   {:keys [sync? commit-graph?] :as opts}]
  (async+sync sync? *default-sync-translation*
              (go-try-
               (let [addresses (root-addresses record)
                     ;; Without commit records the head holds everything since the checkpoint.
                     against   (if commit-graph? (:addresses state) base)
                     changed   (into [] (keep (fn [[k a]] (when (not= a (get against k)) k))) addresses)
                     blobs     (merge (<?- (root-blobs store base (remove #(contains? blobs %) changed)
                                                       (dissoc opts :commit-graph?)))
                                      blobs)
                     new-blobs (into {} (map (fn [k] [k (root->blob (get roots k))])) changed)
                     patches   (into {} (map (fn [[k blob]] [k (root-patch (get blobs k) blob)])) new-blobs)
                     size      (weight patches)]
                 {:record (assoc record :delta (cond-> {:base base :roots patches}
                                                 commit-graph?       (assoc :gap gap)
                                                 (not commit-graph?) (assoc :commits (inc commits))))
                  :state  {:cid cid
                           :max-tx (:max-tx record) :op-count (:op-count record)
                           :base base :addresses addresses
                           :gap (when commit-graph? (conj gap cid))
                           :commits (inc commits)
                           :weight (if commit-graph? (+ (:weight state) size) size)
                           :blobs (if commit-graph? (merge blobs new-blobs) blobs)}}))))
