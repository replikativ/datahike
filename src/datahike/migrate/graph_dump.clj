(ns ^:no-doc datahike.migrate.graph-dump
  "The commit-graph dump: every retained commit of a 0.8 store as its
   difference to one exported parent, read from what each commit STORES.

   Implements section 3.3a of the 0.9 format design (doc/design/0.9-format.md
   on the design branch) with its eight review changes. Nothing is inferred
   from transactions: a commit's entry is the difference between its own
   stored trees and its base's, computed by `psset/diff`, which reads only the
   nodes that differ. Two digests per commit check each other (see
   `export-graph-dump`).

   JVM only. The public entry points are `datahike.migrate/export-graph-dump`
   and `datahike.migrate/verify-graph-dump`; doc/migration.md describes the
   format."
  (:require [clojure.core.async :as async]
            [clojure.edn :as edn]
            [datahike.constants :as c]
            [datahike.datom :as dd]
            [datahike.gc :as gc]
            [datahike.gc-roots :as roots]
            [datahike.index.interface :as di]
            [datahike.index.persistent-set :as pset]
            [datahike.index.secondary :as sec]
            [datahike.migrate.cbor :as mcbor]
            [datahike.migrate.compress :as mz]
            [datahike.migrate.digest :as dig]
            [datahike.migrate.fs :as fs]
            [datahike.migrate.manifest :as mman]
            [datahike.store :as ds]
            [datahike.tools :as dt]
            [datahike.writing :as dwriting]
            [hasch.core :as hasch]
            [konserve.core :as k]
            [replikativ.logging :as log])
  (:import [datahike.datom Datom]
           [java.util Arrays HashMap LinkedHashMap UUID]
           [java.nio ByteBuffer]
           [org.replikativ.persistent_sorted_set ANode Branch IStorage Leaf PersistentSortedSet]))

(set! *warn-on-reflection* true)

(def format-version
  "`:datahike.migrate/format-version` of a graph dump. Version 1 is the
   snapshot dump; 2 was the replay design of #1281, never released. A reader
   that knows only version 1 refuses this one as newer than it understands."
  3)

(def dump-kind
  "`:datahike.migrate/dump-kind` of a graph dump's manifest."
  :graph-dump)

(def ^:private root-note
  "The note on the GC roots an export holds; another export leaves them out
   of the pins it exports."
  "export-graph-dump: the captured graph")

(defn- fail! [msg data]
  (throw (ex-info (str "export-graph-dump: " msg) data)))

;; ---------------------------------------------------------------------------
;; The compact commit index
;;
;; Ids and parents only, in primitive arrays. A commit is an int: its position
;; in discovery order. The uuid lookup is open addressing over that int.

(definterface ICommitIndex
  (^long size [])
  (^long intern [^java.util.UUID id])
  (^long lookup [^java.util.UUID id])
  (^java.util.UUID uuid [^long i])
  (^void setRead [^long i ^long maxtx ^ints parents ^long nparents])
  (^void setMissing [^long i])
  (^boolean missing [^long i])
  (^long maxTx [^long i])
  (^ints parentsOf [^long i])
  (^void trim [])
  (^long bytes []))

(defn- mix ^long [^long msb ^long lsb]
  (let [h (bit-xor msb (unchecked-multiply lsb -7046029254386353131))]
    (bit-xor h (unsigned-bit-shift-right h 31))))

(deftype CommitIndex [^:unsynchronized-mutable ^longs msbs
                      ^:unsynchronized-mutable ^longs lsbs
                      ^:unsynchronized-mutable ^longs maxtxs
                      ^:unsynchronized-mutable ^ints poff
                      ^:unsynchronized-mutable ^ints plist
                      ^:unsynchronized-mutable ^bytes flags
                      ^:unsynchronized-mutable ^ints table
                      ^:unsynchronized-mutable ^long n
                      ^:unsynchronized-mutable ^long np]
  ICommitIndex
  (size [_] n)
  (lookup [_ id]
    (let [m (.getMostSignificantBits ^UUID id)
          l (.getLeastSignificantBits ^UUID id)
          mask (dec (alength table))]
      (loop [s (bit-and (mix m l) mask)]
        (let [v (aget table s)]
          (cond (zero? v) -1
                (and (== m (aget msbs (dec v))) (== l (aget lsbs (dec v)))) (dec v)
                :else (recur (bit-and (inc s) mask)))))))
  (intern [this id]
    (let [found (.lookup this id)]
      (if (>= found 0)
        found
        (let [i n]
          (when (>= i (alength msbs))
            (let [cap (* 2 (alength msbs))]
              (set! msbs (Arrays/copyOf msbs (int cap)))
              (set! lsbs (Arrays/copyOf lsbs (int cap)))
              (set! maxtxs (Arrays/copyOf maxtxs (int cap)))
              (set! poff (Arrays/copyOf poff (int (inc cap))))
              (set! flags (Arrays/copyOf flags (int cap)))))
          (aset msbs i (.getMostSignificantBits ^UUID id))
          (aset lsbs i (.getLeastSignificantBits ^UUID id))
          (set! n (inc i))
          ;; load factor at most one half
          (when (> (* 2 n) (alength table))
            (let [t (int-array (* 2 (alength table)))
                  mask (dec (alength t))]
              (dotimes [j i]
                (loop [s (bit-and (mix (aget msbs j) (aget lsbs j)) mask)]
                  (if (zero? (aget t s))
                    (aset t s (int (inc j)))
                    (recur (bit-and (inc s) mask)))))
              (set! table t)))
          (let [mask (dec (alength table))]
            (loop [s (bit-and (mix (aget msbs i) (aget lsbs i)) mask)]
              (if (zero? (aget table s))
                (aset table s (int (inc i)))
                (recur (bit-and (inc s) mask)))))
          i))))
  (uuid [_ i] (UUID. (aget msbs i) (aget lsbs i)))
  (setRead [_ i maxtx parents nparents]
    ;; commits are read in index order, so the parent lists append
    (when (> (+ np nparents) (alength plist))
      (set! plist (Arrays/copyOf plist (int (max (* 2 (alength plist)) (+ np nparents))))))
    (System/arraycopy parents 0 plist np nparents)
    (set! np (+ np nparents))
    (aset poff (inc i) (int np))
    (aset maxtxs i maxtx))
  (setMissing [_ i]
    (aset flags i (byte 1))
    (aset poff (inc i) (int np)))
  (missing [_ i] (== 1 (aget flags i)))
  (maxTx [_ i] (aget maxtxs i))
  (parentsOf [_ i] (Arrays/copyOfRange plist (aget poff i) (aget poff (inc i))))
  (trim [_]
    ;; after the order is known: exact lengths, and no lookup table or
    ;; max-tx (`lookup` and `maxTx` are not available afterwards)
    (set! msbs (Arrays/copyOf msbs (int n)))
    (set! lsbs (Arrays/copyOf lsbs (int n)))
    (set! poff (Arrays/copyOf poff (int (inc n))))
    (set! plist (Arrays/copyOf plist (int np)))
    (set! flags (Arrays/copyOf flags (int n)))
    (set! maxtxs (long-array 0))
    (set! table (int-array 0)))
  (bytes [_]
    ;; what the index holds, at its current capacity
    (+ (* 8 (alength msbs)) (* 8 (alength lsbs)) (* 8 (alength maxtxs))
       (* 4 (alength poff)) (* 4 (alength plist)) (alength flags) (* 4 (alength table)))))

(defn- commit-index ^CommitIndex []
  (CommitIndex. (long-array 64) (long-array 64) (long-array 64) (int-array 65)
                (int-array 64) (byte-array 64) (int-array 128) 0 0))

(defn- id-order
  "Commit id order: the unsigned order of the 128 bits, which is the
   lexicographic order of the canonical string."
  ^long [^UUID a ^UUID b]
  (let [c (Long/compareUnsigned (.getMostSignificantBits a) (.getMostSignificantBits b))]
    (if (zero? c)
      (Long/compareUnsigned (.getLeastSignificantBits a) (.getLeastSignificantBits b))
      c)))

;; ---------------------------------------------------------------------------
;; Digests

(defn datom-tuple
  "A datom as the dump stores it: `[e a v tx added]`, the attribute as stored
   (an id under `:attribute-refs?`), the value as stored (the content hash for
   a `:db.secondary/only` attribute)."
  [^Datom d]
  [(.-e d) (.-a d) (.-v d) (dd/datom-tx d) (dd/datom-added d)])

(defn- tuple-bytes ^bytes [t] (mcbor/encode-record t))

(defn add-tuple
  "Fold one five-tuple into an additive accumulator."
  [acc t]
  (dig/add-record acc (tuple-bytes t)))

(defn- add-datom [acc d] (add-tuple acc (datom-tuple d)))

(defn scan-digest
  "The accumulator of every datom of `set`, by a full scan. Nil for nil."
  [set]
  (when set
    (reduce add-datom (dig/accumulator) set)))

(defn- acc= [a b]
  (and (= (long (:count a)) (long (:count b)))
       (== (long (:xor a)) (long (:xor b)))
       (== (long (:sum a)) (long (:sum b)))))

(defn- node-cache
  "A bounded LRU: node address -> accumulator of the node's subtree."
  ^LinkedHashMap [capacity]
  (proxy [LinkedHashMap] [(int 1024) (float 0.75) true]
    (removeEldestEntry [_]
      (> (.size ^LinkedHashMap this) (long capacity)))))

(defn- subtree-digest
  "The accumulator of the subtree at `node`, memoized in `cache` under `k`:
   the node's address, or the node itself when the tree was never stored (a
   `:memory` store does not flush its indexes, and an unstored node is
   immutable and shared by identity). `k` is nil when the content is not
   named by the node alone: a child its parent holds a buffered diff for
   (diff-buf), read through the parent's projection and not memoized.
   `stored!` is called with the address of every child read that the cache
   did not hold: it confirms the node is in the store itself, since the
   storage's own node cache can serve a node the store no longer has."
  [^IStorage storage ^ANode node k ^LinkedHashMap cache stored!]
  (or (when k (.get cache k))
      (let [acc (if (instance? Leaf node)
                  (reduce add-datom (dig/accumulator) (.keys ^Leaf node))
                  (let [^Branch b node
                        ^objects pair (.addressesAndSlots b)
                        ^objects addrs (aget pair 0)
                        ^objects slots (aget pair 1)
                        len (.len b)]
                    (loop [i 0 acc (dig/accumulator)]
                      (if (< i len)
                        (let [caddr (when addrs (aget addrs i))
                              clean? (or (nil? slots) (nil? (aget slots i)))
                              hit (when (and clean? caddr) (.get cache caddr))
                              sub (or hit
                                      (do (when caddr (stored! caddr))
                                          (let [child (.child b storage (int i))]
                                            (subtree-digest storage child
                                                            (when clean? (or caddr child))
                                                            cache stored!))))]
                          (recur (inc i) (dig/combine acc sub)))
                        acc))))]
        (when k (.put cache k acc))
        acc)))

(defn ^:dynamic node-digest
  "The accumulator of every datom of a stored persistent sorted set, computed
   from its nodes: the combination of per-node digests memoized by node
   address, so the cost is proportional to the nodes not seen before. An
   address names immutable content for as long as a retained commit names
   it, and the export holds roots on everything it reads. `stored!` (see
   `subtree-digest`) checks each address not seen before against the store."
  ([set cache] (node-digest set cache (fn [_] nil)))
  ([^PersistentSortedSet set ^LinkedHashMap cache stored!]
   (when set
     (let [root (.root set)
           addr (.-_address set)]
       (when (and addr (nil? (.get cache addr))) (stored! addr))
       (subtree-digest (.-_storage set) root (or addr root) cache stored!)))))

(defn- stored-check
  "A `stored!` for `node-digest` over konserve `store`: a node the store does
   not hold fails the export."
  [store cid]
  (fn [addr]
    (when-not (k/exists? store addr {:sync? true})
      (throw (ex-info (str "export-graph-dump: node " addr " of commit " cid
                           " is not in the store (a collection with a cutoff?).")
                      {:error :export/graph-node-missing :commit cid :address addr})))))

(defn ^:dynamic diff-sets
  "Datoms added to and removed from `a` to give `b`, two stored versions of
   one index. `psset/diff`: reads only the nodes that differ."
  [a b]
  (pset/diff-index a b {}))

(defn ^:dynamic canonical-diff
  "The difference by a scan of both sides, compared by the encoded five
   fields: for trees whose nodes cannot be compared (written by a different
   persistent-sorted-set version, design 3.3a review item 7). Holds one side
   in memory."
  [a b]
  (let [key-of (fn [d] (ByteBuffer/wrap (tuple-bytes (datom-tuple d))))
        side (fn [s] (let [m (HashMap.)] (run! #(.put m (key-of %) %) s) m))
        ^HashMap ma (side a)
        added (persistent! (reduce (fn [out d]
                                     (let [kk (key-of d)]
                                       (if (.containsKey ma kk)
                                         (do (.remove ma kk) out)
                                         (conj! out d))))
                                   (transient []) b))]
    {:added added :removed (vec (.values ma))}))

(defn schema-hash
  "The hash of a stored schema map, as the state digest carries it."
  [schema]
  (str (hasch/uuid schema)))

(defn state-digest
  "The state digest of an entry: finalized accumulators plus the schema
   hash and the counters."
  [eavt-acc teavt-acc schema-h max-tx max-eid]
  {:eavt (dig/finalize eavt-acc)
   :temporal-eavt (some-> teavt-acc dig/finalize)
   :schema-hash schema-h
   :max-tx max-tx
   :max-eid max-eid})

;; ---------------------------------------------------------------------------
;; Reading the store

(defn record-sets
  "The current and temporal EAVT of stored record `rec`, attached to
   `store`'s storage as `datahike.writing/stored->db` attaches them (with a
   fused root seeded), without restoring anything else."
  [rec store]
  (let [index (get-in rec [:config :index])
        attach (fn [k root]
                 (when k
                   (cond-> (di/with-storage index k (:storage store))
                     root (di/-seed-root! root))))]
    {:eavt (attach (:eavt-key rec) (:eavt-root rec))
     :temporal-eavt (attach (:temporal-eavt-key rec) (:temporal-eavt-root rec))}))

(defn stored-schema
  "The schema map a record stores: under its `:schema-meta-key`, or inline
   in a record that predates that."
  [store rec]
  (if-let [sk (:schema-meta-key rec)]
    (let [sm (k/get store sk nil {:sync? true})]
      (when-not sm
        (fail! (str "the schema of commit " (get-in rec [:meta :datahike/commit-id])
                    " is missing from the store (a collection with a cutoff?).")
               {:error :export/graph-record-missing :key sk}))
      (:schema sm))
    (:schema rec)))

(defn- schema-key
  "What identifies a record's schema: its content-addressed key, or the
   inline schema itself."
  [rec]
  (or (:schema-meta-key rec) [:inline (:schema rec)]))

(defn- read-record
  "The stored record of commit `cid`: its commit record, or one of the
   `fallbacks` (a head or a pin record that names it, for a store without
   commit records). Nil when none."
  [store fallbacks cid]
  (or (k/get store cid nil {:sync? true})
      (get fallbacks cid)))

(defn- read-branches
  "The store's branch registry, or a refusal: a store that holds a database
   names at least one branch, so reading back none means the read failed (as
   `datahike.gc` reasons before it collects), and an export from it would be
   empty and look complete."
  [store who error]
  (let [bs (k/get store :branches nil {:sync? true})]
    (if (and (coll? bs) (seq bs))
      bs
      (throw (ex-info (str who ": the store names no branches (" (pr-str bs) "); "
                           "refusing, as a dump of nothing would look complete.")
                      {:error error :branches bs})))))

(defn- capture-heads
  "`{branch [commit-id record]}` for every branch."
  [store]
  (into (sorted-map)
        (for [b (sort (read-branches store "export-graph-dump" :export/graph-branches-unreadable))]
          (let [rec (k/get store b nil {:sync? true})
                cid (get-in rec [:meta :datahike/commit-id])]
            (when-not (uuid? cid)
              (fail! (str "branch " b " has no head commit in the store.")
                     {:error :export/branch-without-head :branch b}))
            [b [cid rec]]))))

(defn- capture-pins
  "The live durable roots that name a commit: `[{:id :kind :commit} ..]`
   with their records, by id. A `:checkpoint` names partial state and is left
   out, and so are the roots an export holds."
  [store]
  (vec (sort-by (comp str :id)
                (for [[id entry] (roots/live-roots store {:sync? true})
                      :when (and (contains? #{:pin :ref} (:kind entry))
                                 (uuid? (:commit-id entry))
                                 (not= root-note (:note entry)))]
                  {:id id :kind (:kind entry) :commit (:commit-id entry)
                   :record (k/get store (roots/record-key id) nil {:sync? true})}))))

;; ---------------------------------------------------------------------------
;; GC protection (from the replay exporter of #1281)

(def ^:private renewal-stop-wait-ms 5000)

(defn- stop-renewal!
  "Stop a root's renewal loop and wait for it to end. True when it ended
   within the wait: only then may the root be released, or the last renewal
   can find it gone."
  [{:keys [stop]}]
  (if-let [done (when stop (stop))]
    (let [[_ port] (async/alts!! [done (async/timeout renewal-stop-wait-ms)])]
      (= port done))
    true))

(defn- release-root!
  "Release a root whose renewal has ended; never masks the real result. A
   root whose renewal did not end is left to expire by its lease."
  [db {:keys [id] :as protection} stopped?]
  (if stopped?
    (try (roots/release! db id {:sync? true})
         (catch Throwable e
           (log/warn :datahike/gc-root-release-failed {:id id :error (.getMessage e)})))
    (log/warn :datahike/gc-root-release-skipped
              {:id id :reason :renewal-still-running
               :note "left to expire by its lease"})))

(defn- hold-root!
  "A renewed `:ref` root on `record`: `{:id :stop :lost}`. Fails closed: a
   root that cannot be registered fails the export, and one registered whose
   renewal cannot start is released before the failure propagates."
  [db record cid]
  (let [id (try (roots/root! db {:kind :ref :record record :note root-note} {:sync? true})
                (catch Throwable e
                  (throw (ex-info (str "export-graph-dump: no GC root could be held on commit "
                                       cid ": " (.getMessage e) ". Nothing was exported.")
                                  {:error :export/graph-root-failed :commit cid} e))))
        lost (atom nil)]
    (try
      {:id id :lost lost
       :stop (roots/start-renewal! db id {:on-lost #(reset! lost %)})}
      (catch Throwable e
        (release-root! db {:id id} true)
        (throw (ex-info (str "export-graph-dump: the GC root on commit " cid
                             " could not be renewed: " (.getMessage e) ". Nothing was exported.")
                        {:error :export/graph-root-failed :commit cid} e))))))

;; ---------------------------------------------------------------------------
;; The walk

(def ^:private report-cap
  "A report keeps at most this many examples of a kind; its count holds all."
  1000)

(defn- note!
  "Count one report item of kind `k` and keep it as an example while fewer
   than `report-cap` are kept: bounded however many there are."
  [report k item]
  (vswap! report update k
          (fn [{:keys [count sample] :or {count 0 sample []}}]
            {:count (inc (long count))
             :sample (if (< (clojure.core/count sample) (long report-cap)) (conj sample item) sample)})))

(defn- check-record-config!
  "Refuse a record whose history, attribute-refs or index settings differ
   from the connection's: the export reads every record with the
   connection's, and a record with temporal trees under a no-history
   connection would silently lose them."
  [cid rec expected]
  (let [rc (:config rec)
        found {:keep-history? (boolean (get rc :keep-history? (:keep-history? expected)))
               :attribute-refs? (boolean (get rc :attribute-refs? (:attribute-refs? expected)))
               :index (get rc :index (:index expected))}
        temporal? (some? (:temporal-eavt-key rec))]
    (when-not (and (= found expected)
                   (= temporal? (boolean (:keep-history? expected))))
      (fail! (str "commit " cid " was written with "
                  (pr-str (assoc found :temporal-trees? temporal?))
                  ", the connection with " (pr-str expected) ". A dump carries one setting "
                  "for the whole store; export each such branch with `export-db` instead.")
             {:error :export/graph-mixed-config :commit cid :found found
              :temporal-trees? temporal? :expected expected}))))

(defn- walk!
  "Read every commit record reachable from `root-cids` once, into `idx`.
   `follow?` false (a store without commit records) takes the roots alone.
   Counts the edges it could not follow into `report`, and checks each
   record's settings against `expected`."
  [store ^CommitIndex idx fallbacks root-cids follow? expected report]
  (doseq [c root-cids] (.intern idx c))
  (loop [i 0]
    (when (< i (.size idx))
      (let [cid (.uuid idx i)
            rec (read-record store fallbacks cid)]
        (if (nil? rec)
          (.setMissing idx i)
          (let [_ (check-record-config! cid rec expected)
                raw (get-in rec [:meta :datahike/parents])
                raw (sort-by str (if (coll? raw) raw (when raw [raw])))
                ids (if follow? (distinct (filter uuid? raw)) [])
                ps (int-array (map #(.intern idx %) ids))]
            (doseq [p raw]
              (cond
                (not follow?) (note! report :cut-edges {:commit cid :parent p :reason :no-commit-graph})
                (keyword? p) (note! report :cut-edges {:commit cid :parent p :reason :keyword})
                (uuid? p) nil
                :else (note! report :cut-edges {:commit cid :parent p :reason :invalid})))
            (.setRead idx i (long (or (:max-tx rec) 0)) ps (alength ps))))
        (recur (inc i)))))
  (dotimes [i (.size idx)]
    (when-not (.missing idx i)
      (doseq [p (.parentsOf idx i)]
        (when (.missing idx p)
          (note! report :cut-edges {:commit (.uuid idx i) :parent (.uuid idx p) :reason :missing}))))))

(defn- exported-parents
  "The parents of `i` that are exported: present in the store."
  ^ints [^CommitIndex idx i]
  (int-array (remove #(.missing idx (long %)) (.parentsOf idx i))))

(defn- topo-order
  "Parents before children; among ready commits the smallest `max-tx`,
   then the smallest id. `{:order int[] :children int[]}`; a cycle fails the
   export before anything is written."
  [^CommitIndex idx]
  (let [n (.size idx)
        indeg (int-array n)
        children (int-array n)
        ;; reverse adjacency as CSR, built in two passes
        coff (int-array (inc n))]
    (dotimes [i n]
      (when-not (.missing idx i)
        (let [ps (exported-parents idx i)]
          (aset indeg i (alength ps))
          (doseq [p ps]
            (aset children p (inc (aget children p)))))))
    (dotimes [i n] (aset coff (inc i) (+ (aget coff i) (aget children i))))
    (let [clist (int-array (aget coff n))
          fill (Arrays/copyOf coff (int n))]
      (dotimes [i n]
        (when-not (.missing idx i)
          (doseq [p (exported-parents idx i)]
            (aset clist (aget fill p) (int i))
            (aset fill p (inc (aget fill p))))))
      (let [cmp (fn [a b]
                  (let [a (long a) b (long b)
                        c (Long/compare (.maxTx idx a) (.maxTx idx b))]
                    (if (zero? c) (id-order (.uuid idx a) (.uuid idx b)) c)))
            ready (java.util.PriorityQueue. 16 ^java.util.Comparator (comparator #(neg? (long (cmp %1 %2)))))
            exported (count (remove #(.missing idx (long %)) (range n)))
            order (int-array exported)]
        (dotimes [i n]
          (when (and (not (.missing idx i)) (zero? (aget indeg i)))
            (.add ready (int i))))
        (loop [k 0]
          (if-let [i (.poll ready)]
            (let [i (long i)]
              (aset order k (int i))
              (loop [j (aget coff i)]
                (when (< j (aget coff (inc i)))
                  (let [ch (aget clist j)]
                    (aset indeg ch (dec (aget indeg ch)))
                    (when (zero? (aget indeg ch)) (.add ready (int ch))))
                  (recur (inc j))))
              (recur (inc k)))
            (when (< k exported)
              (let [stuck (vec (sort-by str (for [i (range n)
                                                  :when (and (not (.missing idx i)) (pos? (aget indeg i)))]
                                              (.uuid idx i))))]
                (fail! (str "the commit graph has a cycle through " (count stuck) " commit(s), "
                            (pr-str (vec (take 5 stuck))) ". Commit ids are content hashes, so a "
                            "cycle means records were written by hand; the export cannot order them.")
                       {:error :export/graph-cycle :commits stuck})))))
        {:order order :children children}))))

;; ---------------------------------------------------------------------------
;; Chunk files

(defn- chunk-name [n]
  (let [s (str n)]
    (str "entries-" (apply str (repeat (max 0 (- 6 (count s))) "0")) s ".cbor"
         (mz/extension mz/default-codec))))

(def chunk-re #"entries-\d{6,}\.cbor(\.gz)?")

(defn- chunk-writer
  "A writer of items to numbered chunk files under `dir`: each chunk closes
   once its raw bytes reach `chunk-bytes`. Compressed in blocks, hashed over
   the raw bytes as they pass."
  [dir codec chunk-bytes]
  (let [st (volatile! nil)
        chunks (volatile! [])
        flush-block! (fn []
                       (let [{:keys [sink block]} @st]
                         (when (seq block)
                           (fs/write! sink (mz/compress-bytes codec (mcbor/concat-records block)))
                           (vswap! st assoc :block [] :block-bytes 0))))
        close! (fn []
                 (when-let [{:keys [sink tmp final fname md n raw]} @st]
                   (flush-block!)
                   (fs/close-sink! sink)
                   (when-not (fs/rename! tmp final)
                     (fail! (str "could not move a finished chunk into place: " tmp)
                            {:error :export/rename-failed :from tmp :to final}))
                   (fs/restrict-perms! final false)
                   (vswap! chunks conj {:file fname :count n :bytes (fs/file-size final)
                                        :raw-bytes raw :sha256 (dig/sha256-finalize md)})
                   (vreset! st nil)))
        open! (fn []
                (let [fname (let [nm (chunk-name (inc (count @chunks)))]
                              (if (= codec mz/default-codec) nm
                                  (str "entries-" (subs nm 8 14) ".cbor" (mz/extension codec))))
                      tmp (fs/join dir (str fname ".tmp"))]
                  (vreset! st {:sink (fs/open-sink tmp) :tmp tmp :final (fs/join dir fname)
                               :fname fname :md (dig/sha256-accumulator) :n 0 :raw 0
                               :block [] :block-bytes 0})))]
    {:write! (fn [item]
               (when-not @st (open!))
               (let [^bytes bs (mcbor/encode-record item)
                     len (alength bs)]
                 (dig/sha256-update! (:md @st) bs)
                 (vswap! st (fn [s] (-> s
                                        (update :block conj bs)
                                        (update :block-bytes + len)
                                        (update :n inc)
                                        (update :raw + len))))
                 (when (>= (long (:block-bytes @st)) (long mz/default-block-size))
                   (flush-block!))
                 (when (>= (long (:raw @st)) (long chunk-bytes))
                   (close!))))
     :finish! (fn [] (close!) @chunks)
     :abort! (fn []
               (when-let [{:keys [sink tmp]} @st]
                 (try (fs/close-sink! sink) (catch Throwable _ nil))
                 (try (fs/delete! tmp) (catch Throwable _ nil))
                 (vreset! st nil)))}))

;; ---------------------------------------------------------------------------
;; Secondary-only values

(defn- secondary-only-attrs
  "The stored attribute values (idents, and ids under attribute refs) of the
   `:db.secondary/only` attributes in `schema`."
  [schema ident-ref-map]
  (into #{}
        (mapcat (fn [[k v]]
                  (when (and (keyword? k) (map? v) (:db.secondary/only v))
                    (cond-> [k] (get ident-ref-map k) (conj (get ident-ref-map k))))))
        schema))

;; What a read that cannot recover a value throws: the value is reported as
;; not exported. Any other exception fails the export.
(def ^:private secondary-loss-errors
  #{:export/secondary-only-unresolvable :export/secondary-only-unreadable})

(def ^:private secondary-batch-bytes
  "A `:secondary-only` item closes once its values reach about this size."
  (* 4 1024 1024))

(defn- value-bytes ^long [v]
  (cond (string? v) (* 2 (count v))
        (bytes? v) (alength ^bytes v)
        :else 64))

(defn- current? [^PersistentSortedSet eavt ^Datom d]
  (boolean (seq (di/-slice eavt (dd/datom (.-e d) (.-a d) (.-v d) c/tx0)
                           (dd/datom (.-e d) (.-a d) (.-v d) c/txmax) :eavt))))

(defn- write-secondary-only!
  "Stream the `:db.secondary/only` values of the current datoms `datoms` as
   `:secondary-only` items of at most `secondary-part-size` values (or about
   `secondary-batch-bytes`), read one at a time from the commit's own
   secondary generation through `manifest/secondary-only-reader` and checked
   against the hash the datom holds. A value that cannot be recovered is a
   `:secondary-only-lost` item and a report entry, never a value."
  [{:keys [write! report secondary-part-size]} db-delay cid datoms]
  (let [reader (try {:read (mman/secondary-only-reader @db-delay)}
                    (catch Throwable e
                      (if (secondary-loss-errors (:error (ex-data e)))
                        {:lost (:error (ex-data e))}
                        (fail! (str "the secondary indexes of commit " cid " cannot be read: "
                                    (.getMessage e))
                               {:error :export/graph-secondary-read-failed :commit cid}))))
        values (volatile! [])
        vbytes (volatile! 0)
        lost (volatile! [])
        flush-values! (fn []
                        (when (seq @values)
                          (write! {:t :secondary-only :id cid :values @values})
                          (vreset! values [])
                          (vreset! vbytes 0)))
        flush-lost! (fn []
                      (when (seq @lost)
                        (write! {:t :secondary-only-lost :id cid :items @lost})
                        (vreset! lost [])))
        lose! (fn [e a h reason]
                (note! report :secondary-only-unexported
                       {:commit cid :attribute a :entity e :hash h :reason reason})
                (vswap! lost conj [e a h reason])
                (when (>= (count @lost) (long secondary-part-size)) (flush-lost!)))]
    (doseq [^Datom d datoms]
      (let [a (mman/a-ident @db-delay (.-a d))
            e (.-e d)
            h (.-v d)
            r (if-let [rd (:read reader)]
                (try {:value (rd a e h)}
                     (catch Throwable ex
                       (let [ed (ex-data ex)]
                         (if (secondary-loss-errors (:error ed))
                           {:lost (or (:reason ed) (:error ed))}
                           (fail! (str "the value of " a " for entity " e " in commit " cid
                                       " cannot be read: " (.getMessage ex))
                                  {:error :export/graph-secondary-read-failed :commit cid
                                   :attribute a :entity e})))))
                {:lost (:lost reader)})
            v (:value r)]
        (cond
          (:lost r) (lose! e a h (:lost r))
          (nil? v) (lose! e a h :not-held)
          (not= h (sec/secondary-only-hash v)) (lose! e a h :hash-mismatch)
          :else (do (vswap! values conj [h v])
                    (vswap! vbytes + (value-bytes v))
                    (when (or (>= (count @values) (long secondary-part-size))
                              (>= (long @vbytes) (long secondary-batch-bytes)))
                      (flush-values!))))))
    (flush-values!)
    (flush-lost!)))

(defn- write-superseded!
  "Report the historical assertions `datoms` of `:db.secondary/only`
   attributes that are not current in `eavt`: a full state cannot carry their
   values (the secondary keeps current values only)."
  [{:keys [write! report secondary-part-size]} db-delay cid eavt datoms]
  (doseq [part (partition-all secondary-part-size (remove #(current? eavt %) datoms))]
    (write! {:t :secondary-only-lost :id cid
             :items (mapv (fn [^Datom d]
                            (let [a (mman/a-ident @db-delay (.-a d))]
                              (note! report :secondary-only-unexported
                                     {:commit cid :attribute a :entity (.-e d)
                                      :hash (.-v d) :reason :superseded})
                              [(.-e d) a (.-v d) :superseded]))
                          part)})))

(defn- close-secondaries!
  "Close the secondary index instances restored for one commit."
  [db-delay]
  (when (realized? db-delay)
    (when-let [db (try @db-delay (catch Throwable _ nil))]
      (doseq [[_ idx] (:secondary-indices db)]
        (when (instance? java.io.Closeable idx)
          (try (.close ^java.io.Closeable idx)
               (catch Throwable e
                 (log/warn :datahike/secondary-index-close-failed {:error (.getMessage e)}))))))))

;; ---------------------------------------------------------------------------
;; Export

(defn- diff-size [{:keys [eavt temporal-eavt]}]
  (+ (count (:added eavt)) (count (:removed eavt))
     (count (:added temporal-eavt)) (count (:removed temporal-eavt))))

(defn- comparable-trees?
  "Positive evidence that `psset/diff` may compare the two records' nodes:
   both name the persistent-sorted-set version that wrote them, and it is the
   same. Anything else takes the canonical scan (design 3.3a review item 7)."
  [base-rec rec]
  (let [va (get-in base-rec [:meta :persistent.set/version])
        vb (get-in rec [:meta :persistent.set/version])]
    (and (some? va) (some? vb) (= va vb))))

(defn- commit-diff
  "The differences of `sets` against `base-sets`: by `psset/diff`, or by a
   canonical scan when `canonical?`."
  [base-sets sets history? canonical?]
  (let [f (if canonical? canonical-diff diff-sets)]
    {:canonical? canonical?
     :eavt (f (:eavt base-sets) (:eavt sets))
     :temporal-eavt (when history? (f (:temporal-eavt base-sets) (:temporal-eavt sets)))}))

(defn- choose-base
  "The difference base of a commit with exported parents `ps` (ints):
   1. the one parent whose record names the branch the commit's record names;
   2. otherwise the parent with the smallest difference, counting datoms
      added and removed in both indexes;
   3. ties by commit id order.
   Returns `{:base i :rule kw :diff d}` with the difference to the base when
   rule 2 computed it. Rule 2 holds only the best difference so far and the
   one being computed."
  [{:keys [^CommitIndex idx store fallbacks history?]} rec sets ps]
  (if (= 1 (alength ^ints ps))
    {:base (aget ^ints ps 0) :rule :only}
    (let [branch (get-in rec [:config :branch])
          recs (into {} (map (fn [p] [p (read-record store fallbacks (.uuid idx p))])) ps)
          on-branch (filter #(= branch (get-in (get recs %) [:config :branch])) ps)]
      (if (= 1 (count on-branch))
        {:base (first on-branch) :rule :branch}
        (let [better? (fn [a b]
                        (let [c (compare (:size a) (:size b))]
                          (or (neg? c)
                              (and (zero? c)
                                   (neg? (id-order (.uuid idx (:base a)) (.uuid idx (:base b))))))))
              best (reduce (fn [best p]
                             (let [prec (get recs p)
                                   d (commit-diff (record-sets prec store) sets history?
                                                  (not (comparable-trees? prec rec)))
                                   cand {:base p :diff d :size (diff-size d)}]
                               (if (or (nil? best) (better? cand best)) cand best)))
                           nil
                           (if (seq on-branch) on-branch (seq ps)))]
          (assoc (select-keys best [:base :diff]) :rule :size))))))

(defn- subtract-tuple [acc t]
  (dig/subtract acc (dig/add-record (dig/accumulator) (tuple-bytes t))))

(defn- fold-datoms [f acc datoms]
  (reduce (fn [acc d] (f acc (datom-tuple d))) acc datoms))

(defn- running-digests
  "The base's accumulators (empty for a full state) plus what `d` adds,
   minus what it removes."
  [base-state d history?]
  (let [run (fn [k]
              (as-> (or (get base-state k) (dig/accumulator)) acc
                (fold-datoms add-tuple acc (get-in d [k :added]))
                (fold-datoms subtract-tuple acc (get-in d [k :removed]))))]
    {:eavt (run :eavt)
     :temporal-eavt (when history? (run :temporal-eavt))}))

(defn- digests= [a b history?]
  (and (acc= (:eavt a) (:eavt b))
       (or (not history?) (acc= (:temporal-eavt a) (:temporal-eavt b)))))

(defn- write-datoms!
  "Write `datoms` (a reducible of Datoms) as `:datoms` items of at most
   `part-size`. Returns the count."
  [write! id index op datoms part-size]
  (let [flush! (fn [buf] (when (seq buf)
                           (write! {:t :datoms :id id :index index :op op :datoms buf})))
        [n buf] (reduce (fn [[n buf] d]
                          (let [buf (conj buf (datom-tuple d))
                                n (inc (long n))]
                            (if (>= (count buf) (long part-size))
                              (do (flush! buf) [n []])
                              [n buf])))
                        [0 []] datoms)]
    (flush! buf)
    n))

(defn- unreadable! [cid what ^Throwable e]
  (if (:error (ex-data e))
    (throw e)
    (fail! (str what " of commit " cid " cannot be read: " (.getMessage e))
           {:error :export/graph-node-missing :commit cid})))

(defn- the-difference
  "Commit `cid`'s difference to its base (or its full state) and its running
   digests, checked against `nodes`, the digests of its own trees. A
   `psset/diff` whose digests do not match is retried by the canonical scan
   before the commit fails (design 3.3a review item 7)."
  [{:keys [^CommitIndex idx store history? report]} cid rec sets base base-rec base-state diff nodes]
  (let [compute (fn [canonical?]
                  (try (commit-diff (record-sets base-rec store) sets history? canonical?)
                       (catch Throwable e (unreadable! cid "the difference" e))))
        d (cond (nil? base) {:eavt {:added (:eavt sets) :removed []}
                             :temporal-eavt (when history? {:added (:temporal-eavt sets) :removed []})}
                diff diff
                :else (compute (not (comparable-trees? base-rec rec))))
        run (running-digests base-state d history?)]
    (if (digests= run nodes history?)
      [d run]
      (let [d2 (when (and base (not (:canonical? d)))
                 (vswap! report update :canonical-retries (fnil inc 0))
                 (compute true))
            run2 (when d2 (running-digests base-state d2 history?))
            shown (or run2 run)]
        (if (and d2 (digests= run2 nodes history?))
          [d2 run2]
          (fail! (str "commit " cid ": the digest the differences give does not match the "
                      "digest of the commit's own trees"
                      (when d2 ", also by the canonical scan") ". Nothing was written as a dump.")
                 {:error :export/graph-digest-mismatch :commit cid
                  :base (when base (.uuid idx base))
                  :running {:eavt (dig/finalize (:eavt shown))
                            :temporal-eavt (some-> (:temporal-eavt shown) dig/finalize)}
                  :nodes {:eavt (dig/finalize (:eavt nodes))
                          :temporal-eavt (some-> (:temporal-eavt nodes) dig/finalize)}}))))))

(defn- emit-commit!
  "Write commit `i`'s entry and return its state for its children. Every
   check runs before the entry's first item is written."
  [{:keys [^CommitIndex idx store fallbacks history? write! part-size ^HashMap states
           ^LinkedHashMap cache children verify-at report] :as ctx} i]
  (let [cid (.uuid idx i)
        rec (or (read-record store fallbacks cid)
                (fail! (str "commit " cid " vanished while the export ran "
                            "(a collection with a cutoff?). Export again.")
                       {:error :export/graph-commit-vanished :commit cid}))
        sets (try (record-sets rec store)
                  (catch Throwable e (unreadable! cid "the trees" e)))
        ps (exported-parents idx i)
        {:keys [base rule diff]} (when (pos? (alength ps)) (choose-base ctx rec sets ps))
        base-state (when base (.get states (int base)))
        base-rec (when base (read-record store fallbacks (.uuid idx base)))
        _ (when (and base (or (nil? base-state) (nil? base-rec)))
            (fail! (str "the base " (.uuid idx base) " of commit " cid " is gone.")
                   {:error :export/graph-commit-vanished :commit (.uuid idx base)}))
        ;; review item 5: the independent digest from the commit's own nodes,
        ;; each node not seen before confirmed in the store itself
        stored! (stored-check store cid)
        nodes (try {:eavt (node-digest (:eavt sets) cache stored!)
                    :temporal-eavt (when history? (node-digest (:temporal-eavt sets) cache stored!))}
                   (catch Throwable e (unreadable! cid "a node" e)))
        [d run] (the-difference ctx cid rec sets base base-rec base-state diff nodes)
        _ (when (:canonical? d) (vswap! report update :canonical-diffs (fnil inc 0)))
        _ (when-not base (vswap! report update :full-states (fnil inc 0)))
        ;; step 4 of 3.3a: a full scan at every head and pin (and every Nth)
        _ (when (verify-at i)
            (vswap! report update :full-scans (fnil inc 0))
            (when-not (digests= run {:eavt (scan-digest (:eavt sets))
                                     :temporal-eavt (when history? (scan-digest (:temporal-eavt sets)))}
                                history?)
              (fail! (str "commit " cid ": a full scan does not match the running digest.")
                     {:error :export/graph-digest-mismatch :commit cid :check :scan})))
        skey (schema-key rec)
        schema-changed? (or (nil? base) (not= skey (:schema-key base-state)))
        schema (when schema-changed? (stored-schema store rec))
        ident-ref-map (when schema-changed?
                        (when-let [sk (:schema-meta-key rec)]
                          (:ident-ref-map (k/get store sk nil {:sync? true}))))
        sh (if schema-changed? (schema-hash schema) (:schema-hash base-state))
        sec-attrs (if schema-changed?
                    (secondary-only-attrs schema ident-ref-map)
                    (:sec-attrs base-state))
        nchildren (aget ^ints children i)
        db-delay (delay (dwriting/stored->db-read-only rec store))]
    (try
      (write! (cond-> {:t :commit :id cid
                       :base (when base (.uuid idx base))
                       :base-rule rule
                       :parents (vec (sort-by str (map #(.uuid idx %) (remove #(= base %) ps))))
                       :branch (get-in rec [:config :branch])
                       :max-tx (:max-tx rec) :max-eid (:max-eid rec)
                       :meta (:meta rec)
                       :children nchildren
                       :full? (nil? base)}
                schema-changed? (assoc :schema schema)
                (seq ident-ref-map) (assoc :ident-ref-map ident-ref-map)))
      (let [w (fn [index op k] (write-datoms! write! cid index op (get-in d [index k]) part-size))
            counts {:eavt+ (w :eavt :add :added) :eavt- (w :eavt :remove :removed)
                    :temporal-eavt+ (if history? (w :temporal-eavt :add :added) 0)
                    :temporal-eavt- (if history? (w :temporal-eavt :remove :removed) 0)}
            sec-of (fn [datoms] (filter #(contains? sec-attrs (.-a ^Datom %)) datoms))]
        ;; review item 1: the current secondary-only values, keyed by hash
        (when (seq sec-attrs)
          (write-secondary-only! ctx db-delay cid (sec-of (get-in d [:eavt :added])))
          (when history?
            (write-superseded! ctx db-delay cid (:eavt sets)
                               (filter #(dd/datom-added %) (sec-of (get-in d [:temporal-eavt :added]))))))
        (write! {:t :end :id cid :counts counts
                 :digest (state-digest (:eavt run) (:temporal-eavt run) sh (:max-tx rec) (:max-eid rec))}))
      (finally (close-secondaries! db-delay)))
    {:eavt (:eavt run) :temporal-eavt (:temporal-eavt run) :schema-key skey :schema-hash sh
     :sec-attrs sec-attrs
     :left nchildren}))

(defn- release-parents!
  "Drop the state of every exported parent of `i` whose children are all
   written."
  [^CommitIndex idx ^HashMap states i]
  (doseq [p (exported-parents idx i)]
    (when-let [s (.get states (int p))]
      (let [left (dec (long (:left s)))]
        (if (pos? left)
          (.put states (int p) (assoc s :left left))
          (.remove states (int p)))))))

(defn- unprintable-names
  "The keywords and symbols in `x` that do not read back as themselves from
   their EDN print as the manifest file carries it."
  [x]
  (into (sorted-set-by #(compare (pr-str %1) (pr-str %2)))
        (filter (fn [k] (and (or (keyword? k) (symbol? k))
                             (not= k (try (edn/read-string
                                           (String. (.getBytes ^String (pr-str k) "UTF-8") "UTF-8"))
                                          (catch Exception _ ::unreadable))))))
        (tree-seq coll? seq x)))

(defn- assert-printable-names!
  "Refuse names (branch names, pin ids) the manifest's EDN would not carry
   back unchanged, before anything is written."
  [x what error]
  (when-let [bad (seq (unprintable-names x))]
    (fail! (str "the " what "(s) " (pr-str (vec bad)) " do not read back as themselves "
                "from EDN (the manifest's format), so they would be restored under another "
                "name. Rename them before exporting.")
           {:error error :names (vec bad)})))

(defn- manifest-text
  "The manifest as EDN, printed without the caller's printer limits, and read
   back and compared before anything is published."
  [manifest]
  (let [text (binding [*print-length* nil *print-level* nil *print-meta* false
                       *print-namespace-maps* false *print-dup* false *print-readably* true]
               (pr-str manifest))
        back (try (mman/read-manifest-map text) (catch Exception _ ::unreadable))]
    (when-not (= manifest back)
      (fail! (str "the manifest does not read back as it was written"
                  (when-let [bad (seq (unprintable-names manifest))]
                    (str " (" (pr-str (vec (take 10 bad))) ")"))
                  ". Nothing was published.")
             {:error :export/graph-manifest-unreadable
              :names (vec (take 10 (unprintable-names manifest)))}))
    text))

(defn- source-config [cfg]
  (ds/config->stored cfg))

(def ^:private default-opts
  {:pins? true :part-size 10000 :secondary-part-size 100 :chunk-bytes (* 32 1024 1024)
   :node-cache-size 200000 :verify-every nil :progress-fn nil})

(defn- check-opts!
  "Refuse options that cannot work, before anything is acquired."
  [opts who error]
  (let [bad (fn [k why]
              (throw (ex-info (str who ": option " k " " why ", not " (pr-str (get opts k)) ".")
                              {:error error :option k :value (get opts k)})))]
    (doseq [k [:part-size :secondary-part-size :chunk-bytes :node-cache-size]
            :when (contains? opts k)]
      (when-not (pos-int? (get opts k)) (bad k "must be a positive integer")))
    (when-not (or (nil? (:verify-every opts)) (pos-int? (:verify-every opts)))
      (bad :verify-every "must be nil or a positive integer"))
    (when-not (or (nil? (:progress-fn opts)) (ifn? (:progress-fn opts)))
      (bad :progress-fn "must be nil or a function"))))

(defn- cutoff-guard!
  "Fail when a collection with a cutoff is running on the store, or one
   started since `before` (in this process)."
  [store-id before]
  (let [now (gc/cutoff-collections store-id)]
    (when (or (pos? (long (:active now)))
              (and before (not= (:generation before) (:generation now))))
      (fail! (str "a collection with a cutoff " (if before "ran" "is running")
                  " in this process" (when before " while the export ran")
                  "; the commits it drops may be missing. Export "
                  (if before "again." "when it has finished."))
             {:error :export/graph-cutoff-collection :before before :now now}))
    now))

(defn- publish-check!
  "Every root the export holds: its renewal has ended, it was not lost while
   renewed, and the registry still holds it now. Run right before the
   manifest is published."
  [db protections]
  (doseq [p protections]
    (when-not (stop-renewal! p)
      (fail! (str "the renewal of GC root " (:id p) " did not end within "
                  renewal-stop-wait-ms " ms. Nothing was published.")
             {:error :export/graph-root-renewal-running :id (:id p)}))
    (when-let [e (some-> (:lost p) deref)]
      (throw (ex-info "export-graph-dump: the GC root protecting the export was lost while it ran; its data may have been swept. Export again."
                      {:type :gc/root-lost :error :export/graph-root-lost :id (:id p)} e)))
    (try (roots/assert-live! db (:id p) nil {:sync? true})
         (catch Throwable e
           (throw (ex-info "export-graph-dump: the GC root protecting the export is gone; its data may have been swept. Export again."
                           {:type :gc/root-lost :error :export/graph-root-lost :id (:id p)} e))))))

(defn export
  "See `datahike.migrate/export-graph-dump`."
  [conn target opts]
  (let [opts (merge default-opts opts)
        _ (check-opts! opts "export-graph-dump" :export/graph-invalid-option)
        db @conn
        store (:store db)
        cfg (:config db)
        _ (when-not (= :datahike.index/persistent-set (:index cfg))
            (fail! (str "the graph dump reads persistent-sorted-set indexes; this database uses "
                        (:index cfg) ". Export each branch with `export-db` instead.")
                   {:error :export/graph-unsupported-index :index (:index cfg)}))
        dir (str target)
        follow? (get cfg :commit-graph? true)
        history? (boolean (:keep-history? cfg))
        expected {:keep-history? history?
                  :attribute-refs? (boolean (:attribute-refs? cfg))
                  :index (:index cfg)}
        progress (or (:progress-fn opts) (constantly nil))
        store-id (ds/canonical-store-id store (:store cfg))
        cutoffs-before (cutoff-guard! store-id nil)]
    (when (seq (fs/list-names dir))
      (fail! (str dir " is not empty.") {:error :export/target-not-empty :dir dir}))
    (fs/mkdirs! dir)
    (fs/restrict-perms! dir true)
    (let [heads (capture-heads store)
          _ (assert-printable-names! (keys heads) "branch name" :export/graph-unprintable-branch)
          pins (if (:pins? opts) (capture-pins store) [])
          _ (assert-printable-names! (map :id pins) "pin id" :export/graph-unprintable-pin)
          root-cids (vec (distinct (concat (map (comp first val) heads) (map :commit pins))))
          ;; a head or pin record stands in for a commit record the store
          ;; does not keep (`:commit-graph? false`, a pin of a collected commit)
          fallbacks (merge (into {} (keep (fn [{:keys [commit record]}]
                                            (when (map? record) [commit record])))
                                 pins)
                           (into {} (map (fn [[_ [cid rec]]] [cid rec])) heads))
          protections (atom [])
          report (volatile! {})
          w (chunk-writer dir mz/default-codec (:chunk-bytes opts))
          res
          (try
            ;; 3.3a step 1: hold roots on the captured heads and pins, all of
            ;; them registered and renewed before the walk reads anything
            (doseq [c root-cids]
              (when-let [rec (read-record store fallbacks c)]
                (swap! protections conj (hold-root! db rec c))))
            (let [idx (commit-index)
                  _ (walk! store idx fallbacks root-cids follow? expected report)
                  _ (doseq [[b [cid _]] heads]
                      (when (.missing idx (.lookup idx cid))
                        (fail! (str "the head " cid " of branch " b " vanished while the export "
                                    "ran (a collection with a cutoff?). Export again.")
                               {:error :export/graph-commit-vanished :commit cid :branch b})))
                  skipped (vec (for [p pins :when (.missing idx (.lookup idx (:commit p)))]
                                 (-> p (dissoc :record) (assoc :reason :commit-not-found))))
                  pins (vec (for [p pins :when (not (.missing idx (.lookup idx (:commit p))))]
                              (dissoc p :record)))
                  {:keys [^ints order ^ints children]} (topo-order idx)
                  walk-bytes (+ (.bytes idx) (* 4 (alength order)) (* 4 (alength children)))
                  check-idx (into #{} (map #(.lookup idx %)) (concat (map (comp first val) heads)
                                                                     (map :commit pins)))
                  _ (.trim idx)
                  index-bytes (+ (.bytes idx) (* 4 (alength order)) (* 4 (alength children)))
                  every (:verify-every opts)
                  states (HashMap.)
                  cache (node-cache (:node-cache-size opts))
                  ctx {:idx idx :store store :fallbacks fallbacks :history? history?
                       :write! (:write! w) :part-size (:part-size opts)
                       :secondary-part-size (:secondary-part-size opts) :states states
                       :cache cache :children children :report report
                       :verify-at (constantly false)}
                  n (alength order)
                  max-open (volatile! 0)
                  roots-out (volatile! [])]
              (dotimes [k n]
                (let [i (aget order k)
                      ctx (assoc ctx :verify-at (fn [i] (or (contains? check-idx i)
                                                            (and every (zero? (mod (inc k) (long every)))))))
                      st (emit-commit! ctx i)]
                  (when (zero? (alength (exported-parents idx i)))
                    (vswap! roots-out conj (.uuid idx i)))
                  (release-parents! idx states i)
                  (when (pos? (long (:left st))) (.put states (int i) st))
                  (vswap! max-open max (.size states))
                  (progress {:phase :commit :done (inc k) :total n :open (.size states)
                             :node-cache (.size cache) :index-bytes index-bytes})))
              ;; every captured commit is still there, the heads have not
              ;; moved, and no collection with a cutoff ran (review item 6)
              (dotimes [k n]
                (let [cid (.uuid idx (aget order k))]
                  (when-not (or (k/exists? store cid {:sync? true}) (contains? fallbacks cid))
                    (fail! (str "commit " cid " vanished while the export ran (a collection "
                                "with a cutoff?). Export again.")
                           {:error :export/graph-commit-vanished :commit cid}))))
              (let [now (capture-heads store)]
                (when-not (= (update-vals heads first) (update-vals now first))
                  (fail! "a branch moved while the export ran. Export again."
                         {:error :export/graph-head-moved
                          :captured (update-vals heads first) :found (update-vals now first)})))
              (cutoff-guard! store-id cutoffs-before)
              (let [chunks ((:finish! w))
                    r @report
                    manifest (array-map
                              mman/manifest-key format-version
                              :datahike.migrate/dump-kind dump-kind
                              :datahike/meta (dt/meta-data)
                              :source-config (source-config cfg)
                              :source-store-id (get-in cfg [:store :id])
                              :history? history?
                              :commit-graph? (boolean follow?)
                              :heads (into (sorted-map) (update-vals heads first))
                              :pins pins
                              :roots (vec (sort-by str @roots-out))
                              :counts {:commits n
                                       :items (reduce + (map :count chunks))
                                       :full-states (get r :full-states 0)}
                              :compression mz/default-codec
                              :chunks chunks
                              :report {:cut-edges (get-in r [:cut-edges :sample] [])
                                       :cut-edge-count (get-in r [:cut-edges :count] 0)
                                       :skipped-pins skipped
                                       :secondary-only-unexported (get-in r [:secondary-only-unexported :sample] [])
                                       :secondary-only-unexported-count (get-in r [:secondary-only-unexported :count] 0)
                                       :canonical-diffs (get r :canonical-diffs 0)
                                       :canonical-retries (get r :canonical-retries 0)
                                       :full-scans (get r :full-scans 0)})
                    text (manifest-text manifest)
                    tmp (fs/join dir "manifest.edn.tmp")
                    final (fs/join dir "manifest.edn")]
                ;; review item 6: the roots held until here, checked right
                ;; before the manifest makes the dump visible
                (publish-check! db @protections)
                (fs/spit-text! tmp text)
                (when-not (fs/rename! tmp final)
                  (fs/delete! tmp)
                  (fail! (str "could not move the manifest into place: " tmp)
                         {:error :export/rename-failed :from tmp :to final}))
                (fs/restrict-perms! final false)
                (progress {:phase :done :commits n})
                (vary-meta manifest assoc ::stats {:index-bytes index-bytes
                                                   :walk-bytes walk-bytes
                                                   :bytes-per-commit (when (pos? n) (double (/ index-bytes n)))
                                                   :max-open @max-open
                                                   :node-cache (.size cache)})))
            (catch Throwable e
              ((:abort! w))
              e))]
      (doseq [p @protections] (release-root! db p (stop-renewal! p)))
      (if (instance? Throwable res) (throw res) res))))

;; ---------------------------------------------------------------------------
;; Reading a dump

(defn read-manifest
  "The manifest of the graph dump at directory `dir`, checked to be one."
  [dir]
  (let [mf (fs/join (str dir) "manifest.edn")
        m (try (mman/read-manifest-map (fs/slurp-text mf))
               (catch Exception e
                 (throw (ex-info (str "Not a graph dump: " dir " has no readable manifest.edn.")
                                 {:error :verify/not-a-graph-dump :source (str dir)} e))))]
    (when-not (and (= format-version (get m mman/manifest-key))
                   (= dump-kind (get m :datahike.migrate/dump-kind)))
      (throw (ex-info (str "Not a graph dump: " dir " has format version "
                           (pr-str (get m mman/manifest-key)) " and kind "
                           (pr-str (get m :datahike.migrate/dump-kind)) ".")
                      {:error :verify/not-a-graph-dump :source (str dir)})))
    m))

(defn reduce-items
  "Reduce `rf` over the items of the dump at `dir`, chunk by chunk, checking
   each chunk's name, SHA-256 and item count against the manifest first.
   A chunk that fails throws `:verify/corrupt-chunk`."
  [dir manifest rf init]
  (let [codec (:compression manifest)]
    (mz/check-supported! codec)
    (reduce (fn [acc {:keys [file count sha256]}]
              (when-not (and (string? file) (re-matches chunk-re file))
                (throw (ex-info (str "Illegal chunk name in the manifest: " (pr-str file))
                                {:error :verify/corrupt-chunk :file file})))
              (let [p (fs/join (str dir) file)
                    raw (let [bs (fs/read-bytes p)]
                          (if (= :none codec) bs (mz/decompress-bytes codec bs {:file file})))
                    sha (dig/sha256-hex raw)
                    _ (when-not (= sha sha256)
                        (throw (ex-info (str "Chunk " file " does not match its SHA-256 in the manifest.")
                                        {:error :verify/corrupt-chunk :file file
                                         :expected sha256 :found sha})))
                    items (vec (mcbor/decode-records-from raw))]
                (when-not (and (int? count) (= count (clojure.core/count items)))
                  (throw (ex-info (str "Chunk " file " holds " (clojure.core/count items)
                                       " items; the manifest says " count ".")
                                  {:error :verify/corrupt-chunk :file file})))
                (reduce rf acc items)))
            init
            (:chunks manifest))))

;; ---------------------------------------------------------------------------
;; Verifying a dump against its source

(defn- extract-store [x]
  (cond
    (nil? x) nil
    (instance? clojure.lang.IDeref x) (:store @x)
    (and (map? x) (contains? x :store) (contains? x :config)) (:store x)
    :else x))

(defn- source-view
  "What the verifier reads from the source once: its branch heads, and the
   head and pin records that stand in for commit records the store does not
   keep."
  [store manifest]
  (let [heads (into (sorted-map)
                    (for [b (read-branches store "verify-graph-dump" :verify/source-branches-unreadable)]
                      [b (k/get store b nil {:sync? true})]))
        pin-recs (keep (fn [{:keys [id commit]}]
                         (let [r (k/get store (roots/record-key id) nil {:sync? true})]
                           (when (= commit (get-in r [:meta :datahike/commit-id])) r)))
                       (:pins manifest))]
    {:heads (update-vals heads #(get-in % [:meta :datahike/commit-id]))
     :fallbacks (into {} (keep (fn [r] (when-let [c (get-in r [:meta :datahike/commit-id])] [c r])))
                      (concat pin-recs (vals heads)))}))

(defn- source-record [store {:keys [fallbacks]} cid]
  (let [r (k/get store cid nil {:sync? true})]
    (if (= cid (get-in r [:meta :datahike/commit-id])) r (get fallbacks cid))))

(defn- head-differences
  "Source heads the dump lacks, and dump heads whose commit differs from the
   source's."
  [dump-heads source-heads]
  {:missing (vec (for [[b c] source-heads :when (not (contains? dump-heads b))]
                   {:branch b :source c}))
   :differs (vec (for [[b c] dump-heads :when (not= c (get source-heads b))]
                   {:branch b :dump c :source (get source-heads b)}))})

(defn- field-differences
  "The fields of entry `header` that differ from the source record `rec`:
   identity, parents (base and others, as a set; a parent the source no
   longer holds may be absent), branch, metadata and counters."
  [store view header rec commit-graph?]
  (let [dump-ps (set (remove nil? (cons (:base header) (:parents header))))
        raw (get-in rec [:meta :datahike/parents])
        src-ps (if commit-graph? (set (filter uuid? (if (coll? raw) raw (when raw [raw])))) #{})
        required (into #{} (filter #(or (contains? dump-ps %) (source-record store view %))) src-ps)]
    (cond-> []
      (not= (:id header) (get-in rec [:meta :datahike/commit-id])) (conj :id)
      (not (and (every? src-ps dump-ps) (every? dump-ps required))) (conj :parents)
      (not= (:branch header) (get-in rec [:config :branch])) (conj :branch)
      (not= (:meta header) (:meta rec)) (conj :meta)
      (not= (:max-tx header) (:max-tx rec)) (conj :max-tx)
      (not= (:max-eid header) (:max-eid rec)) (conj :max-eid))))

(def ^:private known-index #{:eavt :temporal-eavt})
(def ^:private known-op {:add :added :remove :removed})

(defn verify
  "See `datahike.migrate/verify-graph-dump`."
  [conn-or-store dir opts]
  (check-opts! opts "verify-graph-dump" :verify/invalid-option)
  (let [store (extract-store conn-or-store)
        every (long (or (:verify-every opts) 1000))
        manifest (read-manifest dir)
        history? (boolean (:history? manifest))
        commit-graph? (get manifest :commit-graph? true)
        view (when store (source-view store manifest))
        heads-diff (when view (head-differences (:heads manifest) (:heads view)))
        tips (into #{} (concat (vals (:heads manifest)) (map :commit (:pins manifest))
                               (:roots manifest)))
        open (HashMap.)
        seen (commit-index)
        st (volatile! {:entries 0 :compared 0 :checked 0 :unavailable 0 :mismatch nil
                       :open-max 0 :items 0 :full 0 :tips-seen #{}})
        mismatch! (fn [m] (when-not (:mismatch @st) (vswap! st assoc :mismatch m)))
        cur (volatile! nil)
        start! (fn [{:keys [id base parents full? schema children] :as h}]
                 (when @cur (mismatch! {:entry id :reason :entry-not-closed :previous (:id (:header @cur))}))
                 (let [bstate (when base (.get open base))
                       ps (vec parents)]
                   (cond
                     (not (uuid? id))
                     (mismatch! {:entry id :reason :invalid-id})
                     (>= (.lookup seen id) 0)
                     (mismatch! {:entry id :reason :duplicate-entry})
                     (and full? (or base (seq ps)))
                     (mismatch! {:entry id :reason :full-with-parents})
                     (and (not full?) (nil? base))
                     (mismatch! {:entry id :reason :no-base})
                     (or (not= (count ps) (count (distinct ps))) (some #{base} ps))
                     (mismatch! {:entry id :reason :duplicate-parent})
                     (and base (nil? bstate))
                     (mismatch! {:entry id :reason :base-not-open :base base})
                     (some #(nil? (.get open %)) ps)
                     (mismatch! {:entry id :reason :parent-not-open
                                 :parents (vec (remove #(.get open %) ps))})
                     (not (and (int? children) (>= (long children) 0)))
                     (mismatch! {:entry id :reason :invalid-children}))
                   (when (uuid? id) (.intern seen id))
                   (vreset! cur {:header h
                                 :eavt (if full? (dig/accumulator) (or (:eavt bstate) (dig/accumulator)))
                                 :temporal-eavt (when history?
                                                  (if full? (dig/accumulator)
                                                      (or (:temporal-eavt bstate) (dig/accumulator))))
                                 :schema-hash (if schema (schema-hash schema) (:schema-hash bstate))
                                 :sec-attrs (if schema
                                              (secondary-only-attrs schema (:ident-ref-map h))
                                              (:sec-attrs bstate))
                                 :counts {:eavt+ 0 :eavt- 0 :temporal-eavt+ 0 :temporal-eavt- 0}
                                 :required #{} :provided #{} :lost #{}})))
        in-entry? (fn [id what]
                    (or (= id (get-in @cur [:header :id]))
                        (do (mismatch! {:entry id :reason :part-outside-its-entry :item what}) false)))
        part! (fn [{:keys [id index op datoms]}]
                (when (in-entry? id :datoms)
                  (cond
                    (not (and (known-index index) (or history? (= :eavt index))))
                    (mismatch! {:entry id :reason :unknown-index :index index})
                    (not (known-op op))
                    (mismatch! {:entry id :reason :unknown-op :op op})
                    (and (= :remove op) (get-in @cur [:header :full?]))
                    (mismatch! {:entry id :reason :removal-in-full-state})
                    :else
                    (let [sec-attrs (:sec-attrs @cur)
                          ck (keyword (str (name index) (if (= :add op) "+" "-")))]
                      (vswap! cur (fn [c]
                                    (-> c
                                        (update index (fn [acc] (reduce (if (= op :remove) subtract-tuple add-tuple)
                                                                        (or acc (dig/accumulator)) datoms)))
                                        (update-in [:counts ck] + (count datoms))
                                        (cond-> (and (= :eavt index) (= :add op) (seq sec-attrs))
                                          (update :required into
                                                  (keep (fn [[_ a v]] (when (contains? sec-attrs a) v)))
                                                  datoms)))))))))
        values! (fn [{:keys [id values]}]
                  (when (in-entry? id :secondary-only)
                    (doseq [[h v] values]
                      (when-not (= h (sec/secondary-only-hash v))
                        (mismatch! {:entry id :reason :secondary-only-hash :hash h})))
                    (vswap! cur update :provided into (map first) values)))
        lost! (fn [{:keys [id items]}]
                (when (in-entry? id :secondary-only-lost)
                  (vswap! cur update :lost into (map #(nth % 2)) items)))
        finish! (fn [{:keys [id digest counts]}]
                  (let [{:keys [header required provided lost] :as c} @cur
                        k (long (:entries @st))]
                    (vreset! cur nil)
                    (vswap! st update :entries inc)
                    (if (not= id (:id header))
                      (mismatch! {:entry id :reason :end-without-entry})
                      (let [folded (state-digest (:eavt c) (when history? (:temporal-eavt c))
                                                 (:schema-hash c) (:max-tx header) (:max-eid header))]
                        (when (:full? header) (vswap! st update :full inc))
                        (when-not (= folded digest)
                          (mismatch! {:entry id :reason :fold :stated digest :folded folded}))
                        (when-not (= counts (:counts c))
                          (mismatch! {:entry id :reason :entry-counts :stated counts :found (:counts c)}))
                        (when-let [absent (seq (remove #(or (contains? provided %) (contains? lost %)) required))]
                          (mismatch! {:entry id :reason :secondary-only-missing
                                      :hashes (vec (take 10 absent))}))
                        (when-let [extra (seq (remove required provided))]
                          (mismatch! {:entry id :reason :secondary-only-unrequired
                                      :hashes (vec (take 10 extra))}))
                        (when (contains? tips id) (vswap! st update :tips-seen conj id))
                        ;; the independent checks: the source commit's own record and trees
                        (when store
                          (if-let [rec (source-record store view id)]
                            (do
                              (vswap! st update :compared inc)
                              (when-let [fields (seq (field-differences store view header rec commit-graph?))]
                                (mismatch! {:entry id :reason :source-fields :fields (vec fields)}))
                              (when (or (zero? (mod k every)) (contains? tips id))
                                (let [sets (record-sets rec store)
                                      scanned (state-digest (scan-digest (:eavt sets))
                                                            (when history? (scan-digest (:temporal-eavt sets)))
                                                            (schema-hash (stored-schema store rec))
                                                            (:max-tx rec) (:max-eid rec))]
                                  (vswap! st update :checked inc)
                                  (when-not (= scanned digest)
                                    (mismatch! {:entry id :reason :source :stated digest :source scanned})))))
                            (vswap! st update :unavailable inc)))
                        (doseq [p (cons (:base header) (:parents header)) :when p]
                          (when-let [s (.get open p)]
                            (let [left (dec (long (:left s)))]
                              (if (pos? left) (.put open p (assoc s :left left)) (.remove open p)))))
                        (when (pos? (long (:children header)))
                          (.put open id {:eavt (:eavt c) :temporal-eavt (:temporal-eavt c)
                                         :schema-hash (:schema-hash c) :sec-attrs (:sec-attrs c)
                                         :left (:children header)}))
                        (vswap! st update :open-max max (.size open))))))]
    (try
      (reduce-items dir manifest
                    (fn [_ item]
                      (vswap! st update :items inc)
                      (case (:t item)
                        :commit (start! item)
                        :datoms (part! item)
                        :secondary-only (values! item)
                        :secondary-only-lost (lost! item)
                        :end (finish! item)
                        (mismatch! {:reason :unknown-item :item (:t item)}))
                      nil)
                    nil)
      (when @cur (mismatch! {:entry (get-in @cur [:header :id]) :reason :entry-not-closed}))
      (let [{:keys [entries items full]} @st
            stated (:counts manifest)]
        (when-not (= {:commits entries :items items :full-states full}
                     (select-keys stated [:commits :items :full-states]))
          (mismatch! {:reason :manifest-counts :stated stated
                      :found {:commits entries :items items :full-states full}})))
      (when-let [absent (seq (remove (:tips-seen @st) tips))]
        (mismatch! {:reason :missing-entries :commits (vec (sort-by str absent))}))
      (when (pos? (.size open))
        (mismatch! {:reason :children-not-written :commits (vec (sort-by str (keys open)))}))
      (catch clojure.lang.ExceptionInfo e
        (if (= :verify/corrupt-chunk (:error (ex-data e)))
          (mismatch! (assoc (ex-data e) :reason :chunk :message (.getMessage e)))
          (throw e))))
    (let [{:keys [entries compared checked unavailable mismatch open-max]} @st
          heads-same? (and (empty? (:missing heads-diff)) (empty? (:differs heads-diff)))
          comparison (cond (nil? store) :none
                           (and (pos? (long compared)) (zero? (long unavailable))) :complete
                           :else :incomplete)]
      {:ok? (boolean
             (and (nil? mismatch)
                  (or (nil? store)
                      (and (pos? (long compared))
                           (or (= :complete comparison) (:allow-unavailable? opts))
                           (or heads-same? (:allow-head-changes? opts))))))
       :source-comparison comparison
       :entries entries
       :compared compared
       :checked checked
       :unavailable unavailable
       :heads heads-diff
       :max-open open-max
       :first-mismatch mismatch})))
