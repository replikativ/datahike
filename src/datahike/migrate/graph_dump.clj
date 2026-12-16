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
  (:require [clojure.edn :as edn]
            [datahike.constants :as c]
            [datahike.datom :as dd]
            [datahike.gc :as gc]
            [datahike.gc-roots :as roots]
            [datahike.index.interface :as di]
            [datahike.index.persistent-set :as pset]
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
   (diff-buf), read through the parent's projection and not memoized."
  [^IStorage storage ^ANode node k ^LinkedHashMap cache]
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
                                      (let [child (.child b storage (int i))]
                                        (subtree-digest storage child
                                                        (when clean? (or caddr child)) cache)))]
                          (recur (inc i) (dig/combine acc sub)))
                        acc))))]
        (when k (.put cache k acc))
        acc)))

(defn ^:dynamic node-digest
  "The accumulator of every datom of a stored persistent sorted set, computed
   from its nodes: the combination of per-node digests memoized by node
   address, so the cost is proportional to the nodes not seen before. An
   address names immutable content for as long as a retained commit names
   it, and the export holds roots on everything it reads."
  [^PersistentSortedSet set ^LinkedHashMap cache]
  (when set
    (let [root (.root set)]
      (subtree-digest (.-_storage set) root (or (.-_address set) root) cache))))

(defn ^:dynamic diff-sets
  "Datoms added to and removed from `a` to give `b`, two stored versions of
   one index. `psset/diff`: reads only the nodes that differ."
  [a b]
  (pset/diff-index a b {}))

(defn- canonical-diff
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

(defn- capture-heads
  "`{branch [commit-id record]}` for every branch."
  [store]
  (into (sorted-map)
        (for [b (sort (k/get store :branches nil {:sync? true}))]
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

(defn- quiet-release-root!
  "Release a root after its renewal loop has ended, never masking the real
   result."
  [db root-id stop-renewal!]
  (when-let [done (when stop-renewal! (stop-renewal!))]
    (clojure.core.async/alts!! [done (clojure.core.async/timeout renewal-stop-wait-ms)]))
  (when root-id
    (try (roots/release! db root-id {:sync? true})
         (catch Throwable e
           (log/warn :datahike/gc-root-release-failed {:id root-id :error (.getMessage e)})))))

(defn- quiet-root!
  "A renewed `:ref` root on `record`. `[id stop-renewal! lost-atom]`, or
   `[nil nil nil]` with a warning when the store cannot take one."
  [db record]
  (try
    (let [id (roots/root! db {:kind :ref :record record :note root-note} {:sync? true})
          lost (atom nil)]
      [id (roots/start-renewal! db id {:on-lost #(reset! lost %)}) lost])
    (catch Throwable e
      (log/warn :datahike/gc-root-declare-failed {:note root-note :error (.getMessage e)})
      [nil nil nil])))

;; ---------------------------------------------------------------------------
;; The walk

(defn- walk!
  "Read every commit record reachable from `root-cids` once, into `idx`.
   `follow?` false (a store without commit records) takes the roots alone.
   Returns the report entries for the edges it could not follow."
  [store ^CommitIndex idx fallbacks root-cids follow?]
  (doseq [c root-cids] (.intern idx c))
  (loop [i 0 cut (transient [])]
    (if (< i (.size idx))
      (let [cid (.uuid idx i)
            rec (read-record store fallbacks cid)]
        (if (nil? rec)
          (do (.setMissing idx i) (recur (inc i) cut))
          (let [raw (get-in rec [:meta :datahike/parents])
                raw (sort-by str (if (coll? raw) raw (when raw [raw])))
                ids (if follow? (filter uuid? raw) [])
                ps (int-array (map #(.intern idx %) ids))
                cut (reduce (fn [cut p]
                              (cond
                                (not follow?) (conj! cut {:commit cid :parent p :reason :no-commit-graph})
                                (keyword? p) (conj! cut {:commit cid :parent p :reason :keyword})
                                (uuid? p) cut
                                :else (conj! cut {:commit cid :parent p :reason :invalid})))
                            cut raw)]
            (.setRead idx i (long (or (:max-tx rec) 0)) ps (alength ps))
            (recur (inc i) cut))))
      (let [cut (persistent! cut)
            missing (for [i (range (.size idx))
                          :when (not (.missing idx i))
                          p (.parentsOf idx i)
                          :when (.missing idx p)]
                      {:commit (.uuid idx i) :parent (.uuid idx p) :reason :missing})]
        (into cut missing)))))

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

(defn- secondary-only-values
  "`{:values [[hash value] ..] :unexported [..]}` for the current datoms
   `datoms` of `:db.secondary/only` attributes, read from the commit's own
   secondary generation (as `export-db` reads them, through
   `manifest/secondary-only-reader`, which checks each value against its
   hash). What cannot be read is reported, not exported."
  [db-delay cid datoms]
  (let [reader (try {:read (mman/secondary-only-reader @db-delay)}
                    (catch Throwable e {:error (or (:error (ex-data e)) :export/secondary-only-unreadable)
                                        :message (.getMessage e)}))]
    (reduce (fn [out ^Datom d]
              (let [a (mman/a-ident @db-delay (.-a d))
                    h (.-v d)
                    v (when-let [rd (:read reader)]
                        (try (rd a (.-e d) h) (catch Throwable e (ex-data e))))]
                (if (and (some? v) (not (and (map? v) (:error v))))
                  (update out :values conj [h v])
                  (update out :unexported conj {:commit cid :attribute a :entity (.-e d) :hash h
                                                :reason (or (:reason v) (:error v) (:error reader)
                                                            :not-held)}))))
            {:values [] :unexported []}
            datoms)))

;; ---------------------------------------------------------------------------
;; Export

(defn- diff-size [{:keys [eavt temporal-eavt]}]
  (+ (count (:added eavt)) (count (:removed eavt))
     (count (:added temporal-eavt)) (count (:removed temporal-eavt))))

(defn- commit-diff
  "The differences of `sets` against `base-sets`, by `psset/diff`, or by a
   canonical scan when the two records were written by different
   persistent-sorted-set versions."
  [base-rec base-sets rec sets history?]
  (let [canonical? (not= (get-in base-rec [:meta :persistent.set/version])
                         (get-in rec [:meta :persistent.set/version]))
        f (if canonical? canonical-diff diff-sets)]
    {:canonical? canonical?
     :eavt (f (:eavt base-sets) (:eavt sets))
     :temporal-eavt (when history? (f (:temporal-eavt base-sets) (:temporal-eavt sets)))}))

(defn- choose-base
  "The difference base of a commit with exported parents `ps` (ints):
   1. the one parent whose record names the branch the commit's record names
      (the previous head of the branch it was written on);
   2. otherwise the parent with the smallest difference, counting datoms
      added and removed in both indexes;
   3. ties by commit id order.
   Returns `{:base i :rule kw :diff d}` with the difference to the base when
   rule 2 computed it."
  [{:keys [^CommitIndex idx store fallbacks history?]} rec sets ps]
  (if (= 1 (alength ^ints ps))
    {:base (aget ^ints ps 0) :rule :only}
    (let [branch (get-in rec [:config :branch])
          recs (into {} (map (fn [p] [p (read-record store fallbacks (.uuid idx p))])) ps)
          on-branch (filter #(= branch (get-in (get recs %) [:config :branch])) ps)]
      (if (= 1 (count on-branch))
        {:base (first on-branch) :rule :branch}
        (let [cands (if (seq on-branch) on-branch (seq ps))
              scored (for [p cands]
                       (let [prec (get recs p)
                             d (commit-diff prec (record-sets prec store) rec sets history?)]
                         {:base p :diff d :size (diff-size d)}))
              best (first (sort (fn [a b]
                                  (let [c (compare (:size a) (:size b))]
                                    (if (zero? c)
                                      (id-order (.uuid idx (:base a)) (.uuid idx (:base b)))
                                      c)))
                                scored))]
          (assoc (select-keys best [:base :diff]) :rule :size))))))

(defn- write-datoms!
  "Write `datoms` (a reducible of Datoms) as `:datoms` items of at most
   `part-size`, folding each into `acc` with `f` (`add-tuple` or a
   subtraction). Returns the new accumulator and the count."
  [write! id index op datoms part-size f acc]
  (let [flush! (fn [buf] (when (seq buf)
                           (write! {:t :datoms :id id :index index :op op :datoms buf})))
        [acc n buf] (reduce (fn [[acc n buf] d]
                              (let [t (datom-tuple d)
                                    buf (conj buf t)
                                    acc (f acc t)]
                                (if (>= (count buf) part-size)
                                  (do (flush! buf) [acc (inc n) []])
                                  [acc (inc n) buf])))
                            [acc 0 []] datoms)]
    (flush! buf)
    [acc n]))

(defn- subtract-tuple [acc t]
  (dig/subtract acc (dig/add-record (dig/accumulator) (tuple-bytes t))))

(defn- current? [^PersistentSortedSet eavt ^Datom d]
  (boolean (seq (di/-slice eavt (dd/datom (.-e d) (.-a d) (.-v d) c/tx0)
                           (dd/datom (.-e d) (.-a d) (.-v d) c/txmax) :eavt))))

(defn- emit-commit!
  "Write commit `i`'s entry and return its state for its children."
  [{:keys [^CommitIndex idx store fallbacks history? write! part-size ^HashMap states
           ^LinkedHashMap cache children verify-at report] :as ctx} i]
  (let [cid (.uuid idx i)
        rec (or (read-record store fallbacks cid)
                (fail! (str "commit " cid " vanished while the export ran "
                            "(a collection with a cutoff?). Export again.")
                       {:error :export/graph-commit-vanished :commit cid}))
        sets (try (record-sets rec store)
                  (catch Throwable e
                    (fail! (str "the trees of commit " cid " cannot be read: " (.getMessage e))
                           {:error :export/graph-node-missing :commit cid})))
        ps (exported-parents idx i)
        {:keys [base rule diff]} (when (pos? (alength ps)) (choose-base ctx rec sets ps))
        base-state (when base (.get states (int base)))
        base-rec (when base (read-record store fallbacks (.uuid idx base)))
        _ (when (and base (or (nil? base-state) (nil? base-rec)))
            (fail! (str "the base " (.uuid idx base) " of commit " cid " is gone.")
                   {:error :export/graph-commit-vanished :commit (.uuid idx base)}))
        skey (schema-key rec)
        schema-changed? (or (nil? base) (not= skey (:schema-key base-state)))
        schema (when schema-changed? (stored-schema store rec))
        sh (if schema-changed? (schema-hash schema) (:schema-hash base-state))
        others (vec (sort-by str (map #(.uuid idx %) (remove #(= base %) ps))))
        nchildren (aget ^ints children i)
        header (cond-> {:t :commit :id cid
                        :base (when base (.uuid idx base))
                        :base-rule rule
                        :parents others
                        :branch (get-in rec [:config :branch])
                        :max-tx (:max-tx rec) :max-eid (:max-eid rec)
                        :meta (:meta rec)
                        :children nchildren
                        :full? (nil? base)}
                 schema-changed? (assoc :schema schema))
        _ (write! header)
        sec-attrs (if schema-changed?
                    (secondary-only-attrs schema (when-let [sk (:schema-meta-key rec)]
                                                   (:ident-ref-map (k/get store sk nil {:sync? true}))))
                    (:sec-attrs base-state))
        db-delay (delay (dwriting/stored->db-read-only rec store))
        sec? (seq sec-attrs)
        sec-of (fn [datoms] (filter #(contains? sec-attrs (.-a ^Datom %)) datoms))
        [eacc tacc counts sec-cur sec-hist]
        (if base
          (let [d (try (or diff (commit-diff base-rec (record-sets base-rec store) rec sets history?))
                       (catch Throwable e
                         (fail! (str "the difference of commit " cid " to " (.uuid idx base)
                                     " cannot be read: " (.getMessage e))
                                {:error :export/graph-node-missing :commit cid})))
                _ (when (:canonical? d)
                    (vswap! report update :canonical-diffs (fnil inc 0)))
                [e1 na] (write-datoms! write! cid :eavt :add (get-in d [:eavt :added]) part-size add-tuple (:eavt base-state))
                [e2 nr] (write-datoms! write! cid :eavt :remove (get-in d [:eavt :removed]) part-size subtract-tuple e1)
                [t1 ta] (if history?
                          (write-datoms! write! cid :temporal-eavt :add (get-in d [:temporal-eavt :added]) part-size add-tuple (:temporal-eavt base-state))
                          [nil 0])
                [t2 tr] (if history?
                          (write-datoms! write! cid :temporal-eavt :remove (get-in d [:temporal-eavt :removed]) part-size subtract-tuple t1)
                          [nil 0])]
            [e2 t2 {:eavt+ na :eavt- nr :temporal-eavt+ ta :temporal-eavt- tr}
             (when sec? (sec-of (get-in d [:eavt :added])))
             (when (and sec? history?) (filter #(dd/datom-added %) (sec-of (get-in d [:temporal-eavt :added]))))])
          (let [[e1 na] (write-datoms! write! cid :eavt :add (:eavt sets) part-size add-tuple (dig/accumulator))
                [t1 ta] (if history?
                          (write-datoms! write! cid :temporal-eavt :add (:temporal-eavt sets) part-size add-tuple (dig/accumulator))
                          [nil 0])]
            (vswap! report update :full-states (fnil inc 0))
            [e1 t1 {:eavt+ na :eavt- 0 :temporal-eavt+ ta :temporal-eavt- 0}
             (when sec? (sec-of (:eavt sets)))
             (when (and sec? history?) (filter #(dd/datom-added %) (sec-of (:temporal-eavt sets))))]))
        ;; review item 1: the current secondary-only values, keyed by hash
        _ (when (seq sec-cur)
            (let [{:keys [values unexported]} (secondary-only-values db-delay cid sec-cur)]
              (doseq [part (partition-all part-size values)]
                (write! {:t :secondary-only :id cid :values (vec part)}))
              (when (seq unexported)
                (vswap! report update :secondary-only-unexported into unexported))))
        _ (when (seq sec-hist)
            (let [gone (remove #(current? (:eavt sets) %) sec-hist)]
              (when (seq gone)
                (vswap! report update :secondary-only-unexported into
                        (map (fn [^Datom d] {:commit cid :attribute (mman/a-ident @db-delay (.-a d))
                                             :entity (.-e d) :hash (.-v d) :reason :superseded})
                             gone)))))
        ;; review item 5: the independent digest from the nodes
        node-e (try (node-digest (:eavt sets) cache)
                    (catch Throwable e
                      (fail! (str "a node of commit " cid " cannot be read: " (.getMessage e))
                             {:error :export/graph-node-missing :commit cid})))
        node-t (when history? (node-digest (:temporal-eavt sets) cache))
        _ (when-not (and (acc= eacc node-e) (or (not history?) (acc= tacc node-t)))
            (fail! (str "commit " cid ": the digest the differences give does not match the "
                        "digest of the commit's own trees. Nothing was written as a dump.")
                   {:error :export/graph-digest-mismatch :commit cid
                    :base (when base (.uuid idx base))
                    :running {:eavt (dig/finalize eacc) :temporal-eavt (some-> tacc dig/finalize)}
                    :nodes {:eavt (dig/finalize node-e) :temporal-eavt (some-> node-t dig/finalize)}}))
        ;; step 4 of 3.3a: a full scan at every head and pin (and every Nth)
        _ (when (verify-at i)
            (vswap! report update :full-scans (fnil inc 0))
            (let [se (scan-digest (:eavt sets))
                  st (when history? (scan-digest (:temporal-eavt sets)))]
              (when-not (and (acc= eacc se) (or (not history?) (acc= tacc st)))
                (fail! (str "commit " cid ": a full scan does not match the running digest.")
                       {:error :export/graph-digest-mismatch :commit cid :check :scan}))))]
    (write! {:t :end :id cid :counts counts
             :digest (state-digest eacc tacc sh (:max-tx rec) (:max-eid rec))})
    {:eavt eacc :temporal-eavt tacc :schema-key skey :schema-hash sh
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
  "Refuse a branch name the manifest's EDN would not carry back unchanged."
  [x]
  (when-let [bad (seq (unprintable-names x))]
    (fail! (str "the branch name(s) " (pr-str (vec bad)) " do not read back as themselves "
                "from EDN (the manifest's format), so they would be restored under another "
                "name. Rename the branch before exporting.")
           {:error :export/graph-unprintable-branch :branches (vec bad)})))

(defn- source-config [cfg]
  (ds/config->stored cfg))

(def ^:private report-cap
  "Report lists hold at most this many items; the counts hold all."
  1000)

(defn- capped [xs] (vec (take report-cap xs)))

(defn export
  "See `datahike.migrate/export-graph-dump`."
  [conn target opts]
  (let [db @conn
        store (:store db)
        cfg (:config db)
        _ (when-not (= :datahike.index/persistent-set (:index cfg))
            (fail! (str "the graph dump reads persistent-sorted-set indexes; this database uses "
                        (:index cfg) ". Export each branch with `export-db` instead.")
                   {:error :export/graph-unsupported-index :index (:index cfg)}))
        opts (merge {:pins? true :part-size 10000 :chunk-bytes (* 32 1024 1024)
                     :node-cache-size 200000 :verify-every nil :progress-fn nil}
                    opts)
        dir (str target)
        follow? (get cfg :commit-graph? true)
        history? (boolean (:keep-history? cfg))
        progress (or (:progress-fn opts) (constantly nil))
        store-id (ds/canonical-store-id store (:store cfg))
        cutoffs-before (gc/cutoff-collections store-id)]
    (when (seq (fs/list-names dir))
      (fail! (str dir " is not empty.") {:error :export/target-not-empty :dir dir}))
    (fs/mkdirs! dir)
    (fs/restrict-perms! dir true)
    (let [heads (capture-heads store)
          _ (assert-printable-names! (keys heads))
          pins (if (:pins? opts) (capture-pins store) [])
          root-cids (vec (distinct (concat (map (comp first val) heads) (map :commit pins))))
          ;; a head or pin record stands in for a commit record the store
          ;; does not keep (`:commit-graph? false`, a pin of a collected commit)
          fallbacks (merge (into {} (keep (fn [{:keys [commit record]}]
                                            (when (map? record) [commit record])))
                                 pins)
                           (into {} (map (fn [[_ [cid rec]]] [cid rec])) heads))
          protections (atom [])
          w (chunk-writer dir mz/default-codec (:chunk-bytes opts))
          res
          (try
            ;; 3.3a step 1: hold roots on the captured heads and pins
            (doseq [c root-cids]
              (when-let [rec (read-record store fallbacks c)]
                (swap! protections conj (quiet-root! db rec))))
            (let [idx (commit-index)
                  cut (walk! store idx fallbacks root-cids follow?)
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
                  report (volatile! {:secondary-only-unexported []})
                  states (HashMap.)
                  cache (node-cache (:node-cache-size opts))
                  ctx {:idx idx :store store :fallbacks fallbacks :history? history?
                       :write! (:write! w) :part-size (:part-size opts) :states states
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
              (when-not (= cutoffs-before (gc/cutoff-collections store-id))
                (fail! (str "a collection with a cutoff ran in this process while the export ran; "
                            "the commits it dropped may be missing. Export again.")
                       {:error :export/graph-cutoff-collection}))
              (doseq [[_ _ lost] @protections]
                (when-let [e (some-> lost deref)]
                  (throw (ex-info "export-graph-dump: the GC root protecting the export was lost while it ran; its data may have been swept. Export again."
                                  {:type :gc/root-lost :error :export/graph-root-lost} e))))
              (let [chunks ((:finish! w))
                    r @report
                    sec (:secondary-only-unexported r)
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
                              :report {:cut-edges (capped (sort-by (comp str :commit) cut))
                                       :cut-edge-count (count cut)
                                       :skipped-pins skipped
                                       :secondary-only-unexported (capped sec)
                                       :secondary-only-unexported-count (count sec)
                                       :canonical-diffs (get r :canonical-diffs 0)
                                       :full-scans (get r :full-scans 0)})
                    tmp (fs/join dir "manifest.edn.tmp")]
                (assert-printable-names! (select-keys manifest [:heads]))
                (fs/spit-text! tmp (pr-str manifest))
                (fs/rename! tmp (fs/join dir "manifest.edn"))
                (fs/restrict-perms! (fs/join dir "manifest.edn") false)
                (progress {:phase :done :commits n})
                (vary-meta manifest assoc ::stats {:index-bytes index-bytes
                                                   :walk-bytes walk-bytes
                                                   :bytes-per-commit (when (pos? n) (double (/ index-bytes n)))
                                                   :max-open @max-open
                                                   :node-cache (.size cache)})))
            (catch Throwable e
              ((:abort! w))
              e))]
      (doseq [[id stop _] @protections] (quiet-release-root! db id stop))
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
                (when-not (= (long count) (clojure.core/count items))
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
    (instance? clojure.lang.IDeref x) (:store @x)
    (and (map? x) (contains? x :store) (contains? x :config)) (:store x)
    :else x))

(defn- source-sets
  "The stored record of `cid` in the source and its sets, or nil."
  [store manifest cid]
  (let [rec (or (k/get store cid nil {:sync? true})
                ;; a store without commit records: the head, if it still is
                (some (fn [[b h]]
                        (when (= h cid)
                          (let [r (k/get store b nil {:sync? true})]
                            (when (= cid (get-in r [:meta :datahike/commit-id])) r))))
                      (:heads manifest))
                (some (fn [{:keys [id commit]}]
                        (when (= commit cid)
                          (k/get store (roots/record-key id) nil {:sync? true})))
                      (:pins manifest)))]
    (when rec [rec (record-sets rec store)])))

(defn verify
  "See `datahike.migrate/verify-graph-dump`."
  [conn-or-store dir opts]
  (let [store (extract-store conn-or-store)
        every (long (or (:verify-every opts) 1000))
        manifest (read-manifest dir)
        history? (:history? manifest)
        tips (into #{} (concat (vals (:heads manifest)) (map :commit (:pins manifest))
                               (:roots manifest)))
        open (HashMap.)
        st (volatile! {:entries 0 :checked 0 :unavailable 0 :mismatch nil :open-max 0
                       :tips-seen #{}})
        mismatch! (fn [m] (when-not (:mismatch @st) (vswap! st assoc :mismatch m)))
        cur (volatile! nil)
        start! (fn [{:keys [id base parents full? schema children] :as h}]
                 (when @cur (mismatch! {:entry id :reason :entry-not-closed :previous (:id (:header @cur))}))
                 (let [bstate (when base (.get open base))]
                   (cond
                     (and (not full?) (nil? base))
                     (mismatch! {:entry id :reason :no-base})
                     (and base (nil? bstate))
                     (mismatch! {:entry id :reason :base-not-open :base base})
                     (some #(nil? (.get open %)) parents)
                     (mismatch! {:entry id :reason :parent-not-open
                                 :parents (vec (remove #(.get open %) parents))}))
                   (vreset! cur {:header h
                                 :eavt (if full? (dig/accumulator) (or (:eavt bstate) (dig/accumulator)))
                                 :temporal-eavt (when history?
                                                  (if full? (dig/accumulator)
                                                      (or (:temporal-eavt bstate) (dig/accumulator))))
                                 :schema-hash (if schema (schema-hash schema) (:schema-hash bstate))
                                 :children children})))
        part! (fn [{:keys [id index op datoms]}]
                (if (not= id (get-in @cur [:header :id]))
                  (mismatch! {:entry id :reason :part-outside-its-entry})
                  (vswap! cur update index
                          (fn [acc] (reduce (if (= op :remove) subtract-tuple add-tuple)
                                            (or acc (dig/accumulator)) datoms)))))
        finish! (fn [{:keys [id digest]}]
                  (let [{:keys [header] :as c} @cur
                        k (long (:entries @st))]
                    (vreset! cur nil)
                    (vswap! st update :entries inc)
                    (if (not= id (:id header))
                      (mismatch! {:entry id :reason :end-without-entry})
                      (let [folded (state-digest (:eavt c) (when history? (:temporal-eavt c))
                                                 (:schema-hash c) (:max-tx header) (:max-eid header))]
                        (when-not (= folded digest)
                          (mismatch! {:entry id :reason :fold :stated digest :folded folded}))
                        (when (contains? tips id) (vswap! st update :tips-seen conj id))
                        ;; the independent check: the source commit's own trees
                        (when (or (zero? (mod k every)) (contains? tips id))
                          (if-let [[rec sets] (source-sets store manifest id)]
                            (let [scanned (state-digest (scan-digest (:eavt sets))
                                                        (when history? (scan-digest (:temporal-eavt sets)))
                                                        (schema-hash (stored-schema store rec))
                                                        (:max-tx rec) (:max-eid rec))]
                              (vswap! st update :checked inc)
                              (when-not (= scanned digest)
                                (mismatch! {:entry id :reason :source :stated digest :source scanned})))
                            (vswap! st update :unavailable inc)))
                        (doseq [p (cons (:base header) (:parents header)) :when p]
                          (when-let [s (.get open p)]
                            (let [left (dec (long (:left s)))]
                              (if (pos? left) (.put open p (assoc s :left left)) (.remove open p)))))
                        (when (pos? (long (:children header)))
                          (.put open id {:eavt (:eavt c) :temporal-eavt (:temporal-eavt c)
                                         :schema-hash (:schema-hash c) :left (:children header)}))
                        (vswap! st update :open-max max (.size open))))))]
    (try
      (reduce-items dir manifest
                    (fn [_ item]
                      (case (:t item)
                        :commit (start! item)
                        :datoms (part! item)
                        :secondary-only nil
                        :end (finish! item)
                        (mismatch! {:reason :unknown-item :item (:t item)}))
                      nil)
                    nil)
      (when @cur (mismatch! {:entry (get-in @cur [:header :id]) :reason :entry-not-closed}))
      (when-not (= (:entries @st) (get-in manifest [:counts :commits]))
        (mismatch! {:reason :entry-count :stated (get-in manifest [:counts :commits])
                    :found (:entries @st)}))
      (when-let [absent (seq (remove (:tips-seen @st) tips))]
        (mismatch! {:reason :missing-entries :commits (vec (sort-by str absent))}))
      (when (pos? (.size open))
        (mismatch! {:reason :children-not-written :commits (vec (sort-by str (keys open)))}))
      (catch clojure.lang.ExceptionInfo e
        (if (= :verify/corrupt-chunk (:error (ex-data e)))
          (mismatch! (assoc (ex-data e) :reason :chunk :message (.getMessage e)))
          (throw e))))
    (let [{:keys [entries checked unavailable mismatch open-max]} @st]
      {:ok? (nil? mismatch)
       :entries entries
       :checked checked
       :unavailable unavailable
       :max-open open-max
       :first-mismatch mismatch})))
