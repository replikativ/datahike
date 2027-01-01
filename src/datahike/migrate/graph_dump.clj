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
            [datahike.commit-delta :as delta]
            [datahike.constants :as c]
            [datahike.datom :as dd]
            [datahike.db.utils :as du]
            [datahike.gc :as gc]
            [datahike.gc-roots :as roots]
            [datahike.index.interface :as di]
            [datahike.index.persistent-set :as pset]
            [datahike.index.secondary :as sec]
            [datahike.migrate.cbor :as mcbor]
            [datahike.store-header :as sh]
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
   `subtree-digest`) checks each address not seen before against the store,
   except the root's when the record embeds it (`embedded-root?`)."
  ([set cache] (node-digest set cache (fn [_] nil) false))
  ([^PersistentSortedSet set ^LinkedHashMap cache stored! embedded-root?]
   (when set
     (let [root (.root set)
           addr (.-_address set)]
       ;; the root of a commit between two checkpoints is worked out from its
       ;; record and has no key of its own; its children are checked as usual
       (when (and addr (not embedded-root?) (nil? (.get cache addr))) (stored! addr))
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
  "The hash of a commit's effective schema metadata (`record-schema-meta`),
   as the state digest carries it: the stored schema map and, under
   attribute refs, the ident-ref-map, which says which stored attribute ids
   the schema's idents are."
  [{:keys [schema ident-ref-map]}]
  (str (hasch/uuid {:schema schema :ident-ref-map (not-empty ident-ref-map)})))

(defn state-digest
  "The state digest of an entry: finalized accumulators plus the schema
   hash and the counters of `record`, a commit or its header in the dump. A
   dump of 0.8 has `:max-eid`, one of this version `:max-t`."
  [eavt-acc teavt-acc schema-h record]
  (merge {:eavt (dig/finalize eavt-acc)
          :temporal-eavt (some-> teavt-acc dig/finalize)
          :schema-hash schema-h}
         (select-keys record [:max-tx :max-eid :max-t])))

;; ---------------------------------------------------------------------------
;; Reading the store

(defn record-sets
  "The current and temporal EAVT of the stored record `rec`, attached to
   `store`'s storage as `datahike.writing/stored->db` attaches them, without
   restoring anything else. The `:seen` of `opts` saves reads when records of
   one history are read one after the other, see `delta/resolve-roots`.
   `:held` says which of the two have a root without a key in the store."
  ([rec store] (record-sets rec store nil))
  ([rec store {:keys [seen]}]
   (let [rec (delta/resolve-roots store (sh/with-header-settings store rec) {:sync? true :seen seen})
         index (get-in rec [:config :index])
         attach (fn [k root]
                  (when k
                    (cond-> (di/with-storage index k (:storage store))
                      root (di/-seed-root! root))))]
     {:eavt (attach (:eavt-key rec) (:eavt-root rec))
      :temporal-eavt (attach (:temporal-eavt-key rec) (:temporal-eavt-root rec))
      :held (into #{} (keep (fn [[k root]] (when (get rec root) k)))
                  {:eavt :eavt-root, :temporal-eavt :temporal-eavt-root})})))

(defn record-schema-meta
  "A record's effective schema metadata, `{:schema :ident-ref-map}`, read as
   `datahike.writing/stored->db` reads it: from its `:schema-meta-key`, each
   part falling back to the record's inline value (a record that predates
   the out-of-lining). Fails when the record names a key the store does not
   hold. The exporter and the verifier both read it here."
  [store rec]
  (let [sm (when-let [sk (:schema-meta-key rec)]
             (or (k/get store sk nil {:sync? true})
                 (fail! (str "the schema of commit " (get-in rec [:meta :datahike/commit-id])
                             " is missing from the store (a collection with a cutoff?).")
                        {:error :export/graph-record-missing :key sk})))]
    {:schema (or (:schema sm) (:schema rec))
     :ident-ref-map (or (:ident-ref-map sm) (:ident-ref-map rec))}))

(defn store-ref-attrs
  "The idents of the `:db.type/store-ref` attributes of `schema`, as a set."
  [schema]
  (into #{}
        (keep (fn [[k v]]
                (when (and (map? v) (= :db.type/store-ref (:db/valueType v)))
                  (let [i (or (:db/ident v) k)]
                    (when (du/ident-name? i) i)))))
        schema))

(defn- schema-key
  "What identifies a record's effective schema metadata: its
   content-addressed key, or the inline schema, with any inline
   ident-ref-map."
  [rec]
  [(:schema-meta-key rec) (when-not (:schema-meta-key rec) (:schema rec)) (:ident-ref-map rec)])

(defn- read-record
  "The stored record of commit `cid`: its commit record, or one of the
   `fallbacks` (a head or a pin record that names it, for a store without
   commit records). Nil when none. A record under `cid` that names another
   commit fails the export: its trees are not `cid`'s."
  [store fallbacks cid]
  (if-let [r (k/get store cid nil {:sync? true})]
    (let [named (when (map? r) (get-in r [:meta :datahike/commit-id]))]
      (if (= cid named)
        r
        (fail! (str "the store holds under commit " cid " a record that names "
                    (if (map? r) (pr-str named) (str "no commit (" (type r) ")"))
                    ". The store is damaged; nothing was exported.")
               {:error :export/graph-record-mismatch :commit cid :found named})))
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
        temporal? (delta/history? rec)]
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
  [store ^CommitIndex idx fallbacks root-cids follow? expected report on-record]
  (doseq [c root-cids] (.intern idx c))
  (loop [i 0]
    (when (< i (.size idx))
      (let [cid (.uuid idx i)
            rec (read-record store fallbacks cid)]
        (if (nil? rec)
          (.setMissing idx i)
          (let [_ (check-record-config! cid rec expected)
                _ (on-record cid rec)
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

(defn- store-ref-scanner
  "A walk hook that reads every exported commit's schema (once per distinct
   schema) for `:db.type/store-ref` attributes. The dump carries a store-ref
   datom's content id, never the object stored under it, so with `policy`
   `:fail` the first such schema fails the export; with `:external` the
   attributes are collected into `found` for the manifest to declare."
  [store policy found]
  (let [seen (volatile! {})]
    (fn [cid rec]
      (let [k (schema-key rec)
            idents (if (contains? @seen k)
                     (get @seen k)
                     (let [sm (record-schema-meta store rec)
                           i (vec (sort-by str (store-ref-attrs (:schema sm))))]
                       (vswap! seen assoc k i)
                       i))]
        (when (seq idents)
          (when (= :fail policy)
            (fail! (str "the schema of commit " cid " has the :db.type/store-ref attribute "
                        (first idents) ". A graph dump carries the content ids such datoms hold, "
                        "not the objects stored under them, so a restore would name objects that "
                        "are not there. Export with :store-refs :external and move the objects "
                        "separately (datahike.gc/reachable-store-refs lists them; export-db "
                        "carries in-store objects for one branch).")
                   {:error :export/graph-store-ref-unsupported :commit cid
                    :attribute (first idents) :attributes (vec idents)}))
          (vswap! found into idents))))))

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

(def loss-reasons
  "Why a `:db.secondary/only` value is not in a dump: the secondary does not
   hold it (`:not-held`), cannot say which of an entity's values it is
   (`:not-addressable`), returns another value (`:hash-mismatch`), is not
   available for the attribute (`:unreadable`, only with
   `:on-unreadable-secondary :report`), or the value is a historical one a
   full state cannot carry (`:superseded`)."
  #{:not-held :not-addressable :hash-mismatch :unreadable :superseded})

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

(defn- attribute-reader
  "`{:read f}` for `:db.secondary/only` attribute `ident` of `db`, found for
   that attribute alone, so one unavailable adapter does not hide another's
   values; `{:unavailable ex}` when no secondary that can serve it is loaded.
   `(f a e hash)` reads by the attribute AS STORED (an id under attribute
   refs, which is how the secondary keys it) and answers the value, or
   `::not-held` / `::not-addressable`, as `manifest/secondary-only-reader`
   decides them."
  [db ident]
  (let [idx-idents (get-in db [:rschema :db.secondary/index ident])
        idx (some (fn [i] (get (:secondary-indices db) i)) idx-idents)]
    (if (and idx (satisfies? sec/ISecondaryScannable idx))
      {:read (fn [a e h]
               (let [v (sec/-sec-value idx a e)]
                 (cond
                   (and (some? v) (= h (sec/secondary-only-hash v))) v
                   (sec/hash-addressable? idx) (or (sec/-sec-value-by-hash idx a e h) ::not-held)
                   :else ::not-addressable)))}
      {:unavailable (ex-info (str "no loaded secondary index that can list its values serves " ident)
                             {:error :export/secondary-only-unreadable :attribute ident
                              :index-idents (vec idx-idents)})})))

(defn- write-secondary-only!
  "Stream the `:db.secondary/only` values of the current datoms `datoms` as
   `:secondary-only` items of at most `secondary-part-size` values (or about
   `secondary-batch-bytes`), read one at a time from the commit's own
   secondary generation and checked against the hash the datom holds. A value
   that cannot be recovered is a `:secondary-only-lost` item `[e a hash
   reason]` (`a` as stored) and a report entry, never a value. An attribute
   whose secondary is not available fails the export, or with
   `:on-unreadable-secondary :report` makes its values lost."
  [{:keys [write! report secondary-part-size on-unreadable-secondary]} db-delay cid datoms]
  (let [readers (volatile! {})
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
        lose! (fn [e a ident h reason]
                (note! report :secondary-only-unexported
                       {:commit cid :attribute ident :entity e :hash h :reason reason})
                (vswap! lost conj [e a h reason])
                (when (>= (count @lost) (long secondary-part-size)) (flush-lost!)))
        db-of (fn []
                (try @db-delay
                     (catch Throwable e
                       (fail! (str "commit " cid " cannot be opened to read its secondary indexes: "
                                   (.getMessage e))
                              {:error :export/graph-secondary-read-failed :commit cid}))))]
    (doseq [^Datom d datoms]
      (let [db (db-of)
            a (.-a d)
            ident (mman/a-ident db a)
            e (.-e d)
            h (.-v d)
            reader (or (get @readers ident)
                       (let [r (attribute-reader db ident)]
                         (when (and (:unavailable r) (not= :report on-unreadable-secondary))
                           (fail! (str "no secondary index that holds the values of " ident
                                       " is available in commit " cid ": "
                                       (.getMessage ^Throwable (:unavailable r))
                                       ". Restore it, or export with :on-unreadable-secondary "
                                       ":report to record its values as lost.")
                                  {:error :export/graph-secondary-unavailable :commit cid
                                   :attribute ident}))
                         (vswap! readers assoc ident r)
                         r))
            r (if-let [rd (:read reader)]
                (let [v (try (rd a e h)
                             (catch Throwable ex
                               (fail! (str "the value of " ident " for entity " e " in commit " cid
                                           " cannot be read: " (.getMessage ex))
                                      {:error :export/graph-secondary-read-failed :commit cid
                                       :attribute ident :entity e})))]
                  (case v
                    ::not-held {:lost :not-held}
                    ::not-addressable {:lost :not-addressable}
                    {:value v}))
                {:lost :unreadable})
            v (:value r)]
        (cond
          (:lost r) (lose! e a ident h (:lost r))
          (nil? v) (lose! e a ident h :not-held)
          (not= h (sec/secondary-only-hash v)) (lose! e a ident h :hash-mismatch)
          :else (do (vswap! values conj [h v])
                    (vswap! vbytes + (value-bytes v))
                    (when (or (>= (count @values) (long secondary-part-size))
                              (>= (long @vbytes) (long secondary-batch-bytes)))
                      (flush-values!))))))
    (flush-values!)
    (flush-lost!)))

(defn- write-superseded!
  "Report the historical assertions `datoms` of `:db.secondary/only`
   attributes whose values this entry cannot carry: the secondary keeps current
   values only, and they are not current in `eavt`. One among `removed`, the
   datoms that are no longer current since the entry this one builds on, was
   exported there. `ident-of` names a stored attribute for the report."
  [{:keys [write! report secondary-part-size]} ident-of cid eavt removed datoms]
  (doseq [:let [eavt-of (fn [^Datom d] [(.-e d) (.-a d) (.-v d) (dd/datom-tx d)])
                exported (into #{} (map eavt-of) removed)]
          part (partition-all secondary-part-size
                              (remove #(or (current? eavt %) (contains? exported (eavt-of %))) datoms))]
    (write! {:t :secondary-only-lost :id cid
             :items (mapv (fn [^Datom d]
                            (note! report :secondary-only-unexported
                                   {:commit cid :attribute (ident-of (.-a d)) :entity (.-e d)
                                    :hash (.-v d) :reason :superseded})
                            [(.-e d) (.-a d) (.-v d) :superseded])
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
  "Evidence that `psset/diff` may compare the two records' nodes: both name
   the persistent-sorted-set version that wrote them, and it is the same.
   Anything else takes the canonical scan (design 3.3a review item 7). The
   marker is inherited by later commits, so it is evidence, not proof: the
   node digest checks every difference, and a mismatch retries canonically."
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

(defn- fast-failed
  "A fast difference that threw: the commit is retried canonically."
  [^Throwable e]
  (ex-info (str "export-graph-dump: a tree difference failed: " (.getMessage e))
           {::fast-failed true} e))

(defn- guarded-diff
  "`commit-diff`, with a throwing fast difference marked for the canonical
   retry."
  [base-sets sets history? canonical?]
  (if canonical?
    (commit-diff base-sets sets history? true)
    (try (commit-diff base-sets sets history? false)
         (catch Throwable e (throw (fast-failed e))))))

(defn- choose-base
  "The difference base of a commit with exported parents `ps` (ints):
   1. the one parent whose record names the branch the commit's record names;
   2. otherwise the parent with the smallest difference, counting datoms
      added and removed in both indexes;
   3. ties by commit id order.
   Returns `{:base i :rule kw :diff d}` with the difference to the base when
   rule 2 computed it. Rule 2 holds only the best difference so far and the
   one being computed; `canonical?` scores every candidate canonically."
  [{:keys [^CommitIndex idx store fallbacks history?] :as ctx} rec sets ps canonical?]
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
                                   d (guarded-diff (record-sets prec store ctx) sets history?
                                                   (or canonical? (not (comparable-trees? prec rec))))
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

(defn- attempt
  "Commit `cid`'s difference to `choice`'s base (or its full state) and its
   running digests: `{:d :run :match?}`, `:match?` when they equal `nodes`,
   the digests of the commit's own trees. A fast difference that throws is a
   mismatch, so that it is retried canonically."
  [{:keys [store history? ^HashMap states ^CommitIndex idx fallbacks] :as ctx} cid rec sets
   {:keys [base diff]} nodes canonical?]
  (let [base-state (when base (.get states (int base)))
        base-rec (when base (read-record store fallbacks (.uuid idx base)))
        _ (when (and base (or (nil? base-state) (nil? base-rec)))
            (fail! (str "the base " (.uuid idx base) " of commit " cid " is gone.")
                   {:error :export/graph-commit-vanished :commit (.uuid idx base)}))
        d (cond (nil? base) {:eavt {:added (:eavt sets) :removed []}
                             :temporal-eavt (when history? {:added (:temporal-eavt sets) :removed []})}
                diff diff
                :else (try (guarded-diff (record-sets base-rec store ctx) sets history?
                                         (or canonical? (not (comparable-trees? base-rec rec))))
                           (catch Throwable e
                             (if (::fast-failed (ex-data e))
                               ::threw
                               (unreadable! cid "the difference" e)))))]
    (if (= ::threw d)
      {:match? false :canonical? false}
      (let [run (running-digests base-state d history?)]
        {:d d :run run :canonical? (boolean (:canonical? d))
         :match? (digests= run nodes history?)}))))

(defn- the-difference
  "Commit `cid`'s base, difference and running digests, checked against
   `nodes` before anything of it is written. A fast difference that does not
   match, or throws, is retried canonically (design 3.3a review item 7); when
   rule 2 chose the base, the choice itself is made again with canonical
   differences, so the recorded base is the one the rule names. With
   `:on-canonical-retry :fail` a retry fails the export instead."
  [{:keys [^CommitIndex idx report on-canonical-retry] :as ctx} cid rec sets ps nodes]
  (let [choose (fn [canonical?]
                 (when (pos? (alength ^ints ps))
                   (try (choose-base ctx rec sets ps canonical?)
                        (catch Throwable e
                          (if (::fast-failed (ex-data e)) ::threw (unreadable! cid "a parent" e))))))
        mismatch! (fn [choice r]
                    (fail! (str "commit " cid ": the digest the differences give does not match the "
                                "digest of the commit's own trees"
                                (when (:canonical? r) " (by the canonical scan)")
                                ". Nothing was written as a dump.")
                           {:error :export/graph-digest-mismatch :commit cid
                            :base (some->> (:base choice) (.uuid idx))
                            :running (when-let [run (:run r)]
                                       {:eavt (dig/finalize (:eavt run))
                                        :temporal-eavt (some-> (:temporal-eavt run) dig/finalize)})
                            :nodes {:eavt (dig/finalize (:eavt nodes))
                                    :temporal-eavt (some-> (:temporal-eavt nodes) dig/finalize)}}))
        c1 (choose false)
        r1 (if (= ::threw c1) {:match? false} (attempt ctx cid rec sets c1 nodes false))]
    (cond
      (:match? r1) [c1 r1]
      (or (nil? c1) (:canonical? r1)) (mismatch! c1 r1)
      :else
      (do (vswap! report update :canonical-retries (fnil inc 0))
          (when (= :fail on-canonical-retry)
            (fail! (str "commit " cid ": the tree difference needed the canonical retry, and "
                        ":on-canonical-retry is :fail.")
                   {:error :export/graph-canonical-retry :commit cid}))
          (let [c2 (if (or (= ::threw c1) (= :size (:rule c1))) (choose true) (dissoc c1 :diff))
                r2 (attempt ctx cid rec sets c2 nodes true)]
            (if (:match? r2) [c2 r2] (mismatch! c2 r2)))))))

(defn- emit-commit!
  "Write commit `i`'s entry and return its state for its children. Every
   check runs before the entry's first item is written."
  [{:keys [^CommitIndex idx store fallbacks history? write! part-size ^HashMap states
           ^LinkedHashMap cache children verify-at report check-node-existence?] :as ctx} i]
  (let [cid (.uuid idx i)
        rec (or (read-record store fallbacks cid)
                (fail! (str "commit " cid " vanished while the export ran "
                            "(a collection with a cutoff?). Export again.")
                       {:error :export/graph-commit-vanished :commit cid}))
        sets (try (record-sets rec store ctx)
                  (catch Throwable e (unreadable! cid "the trees" e)))
        ps (exported-parents idx i)
        ;; review item 5: the independent digest from the commit's own nodes,
        ;; each node not seen before confirmed in the store itself
        stored! (if check-node-existence? (stored-check store cid) (fn [_] nil))
        nodes (try {:eavt (node-digest (:eavt sets) cache stored! (contains? (:held sets) :eavt))
                    :temporal-eavt (when history?
                                     (node-digest (:temporal-eavt sets) cache stored!
                                                  (contains? (:held sets) :temporal-eavt)))}
                   (catch Throwable e (unreadable! cid "a node" e)))
        [{:keys [base rule]} {:keys [d run]}] (the-difference ctx cid rec sets ps nodes)
        base-state (when base (.get states (int base)))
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
        smeta (if schema-changed? (record-schema-meta store rec) (:schema-meta base-state))
        sh (if schema-changed? (schema-hash smeta) (:schema-hash base-state))
        sec-attrs (if schema-changed?
                    (secondary-only-attrs (:schema smeta) (:ident-ref-map smeta))
                    (:sec-attrs base-state))
        ident-of (let [rev (into {} (map (fn [[k v]] [v k])) (:ident-ref-map smeta))]
                   (fn [a] (get rev a a)))
        nchildren (aget ^ints children i)
        db-delay (delay (dwriting/stored->db-read-only rec store))]
    (try
      (write! (cond-> {:t :commit :id cid
                       :base (when base (.uuid idx base))
                       :base-rule rule
                       :parents (vec (sort-by str (map #(.uuid idx %) (remove #(= base %) ps))))
                       :branch (get-in rec [:config :branch])
                       :max-tx (:max-tx rec) :max-t (:max-t rec)
                       :meta (:meta rec)
                       :children nchildren
                       :full? (nil? base)}
                schema-changed? (assoc :schema (:schema smeta))
                (and schema-changed? (seq (:ident-ref-map smeta))) (assoc :ident-ref-map (:ident-ref-map smeta))))
      (let [w (fn [index op k] (write-datoms! write! cid index op (get-in d [index k]) part-size))
            counts {:eavt+ (w :eavt :add :added) :eavt- (w :eavt :remove :removed)
                    :temporal-eavt+ (if history? (w :temporal-eavt :add :added) 0)
                    :temporal-eavt- (if history? (w :temporal-eavt :remove :removed) 0)}
            sec-of (fn [datoms] (filter #(contains? sec-attrs (.-a ^Datom %)) datoms))]
        ;; review item 1: the current secondary-only values, keyed by hash
        (when (seq sec-attrs)
          (write-secondary-only! ctx db-delay cid (sec-of (get-in d [:eavt :added])))
          (when history?
            (write-superseded! ctx ident-of cid (:eavt sets) (sec-of (get-in d [:eavt :removed]))
                               (filter #(dd/datom-added %) (sec-of (get-in d [:temporal-eavt :added]))))))
        (write! {:t :end :id cid :counts counts
                 :digest (state-digest (:eavt run) (:temporal-eavt run) sh rec)}))
      (finally (close-secondaries! db-delay)))
    {:eavt (:eavt run) :temporal-eavt (:temporal-eavt run) :schema-key skey :schema-hash sh
     :schema-meta smeta :sec-attrs sec-attrs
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
   :node-cache-size 200000 :verify-every nil :progress-fn nil
   :on-unreadable-secondary :fail :on-canonical-retry :report :check-node-existence? true
   :store-refs :fail})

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
      (bad :progress-fn "must be nil or a function"))
    (doseq [[k allowed] {:on-unreadable-secondary #{:fail :report}
                         :on-canonical-retry #{:fail :report}
                         :store-refs #{:fail :external}}
            :when (contains? opts k)]
      (when-not (allowed (get opts k)) (bad k (str "must be one of " (pr-str (sort allowed))))))
    (doseq [k [:pins? :check-node-existence? :allow-head-changes? :allow-pin-changes?
               :allow-unavailable?]
            :when (contains? opts k)]
      (when-not (boolean? (get opts k)) (bad k "must be true or false")))))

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

(defn- lost-root! [id why & [cause]]
  (throw (ex-info (str "export-graph-dump: the GC root " id " protecting the export " why
                       "; its data may have been swept. Export again.")
                  {:type :gc/root-lost :error :export/graph-root-lost :id id} cause)))

(defn- roots-check!
  "Every root the export holds is still a live root: renewal stopped and
   joined for all of them first, then each one not lost while renewed,
   registered, not expired, and renewed within its own lease."
  [db protections]
  (let [stopped (mapv stop-renewal! protections)]
    (doseq [[p ok?] (map vector protections stopped) :when (not ok?)]
      (fail! (str "the renewal of GC root " (:id p) " did not end within "
                  renewal-stop-wait-ms " ms. Nothing was published.")
             {:error :export/graph-root-renewal-running :id (:id p)})))
  (let [registry (roots/roots (:store db) {:sync? true})]
    (doseq [{:keys [id lost]} protections]
      (when-let [e (some-> lost deref)] (lost-root! id "was lost while it ran" e))
      (let [entry (get registry id)]
        (cond
          (nil? entry) (lost-root! id "is gone")
          (roots/expired? entry) (lost-root! id "has expired")
          :else (try (roots/assert-live! db id (or (:ttl-ms entry) roots/DEFAULT_TTL_MS) {:sync? true})
                     (catch Throwable e (lost-root! id "was not renewed within its lease" e))))))))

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
          store-ref-idents (volatile! #{})
          w (chunk-writer dir mz/default-codec (:chunk-bytes opts))
          tmp (fs/join dir "manifest.edn.tmp")
          final (fs/join dir "manifest.edn")
          res
          (try
            ;; 3.3a step 1: hold roots on the captured heads and pins, all of
            ;; them registered and renewed before the walk reads anything
            (doseq [c root-cids]
              (when-let [rec (read-record store fallbacks c)]
                (swap! protections conj (hold-root! db rec c))))
            (let [idx (commit-index)
                  _ (walk! store idx fallbacks root-cids follow? expected report
                           (store-ref-scanner store (:store-refs opts) store-ref-idents))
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
                  ctx (merge (select-keys opts [:part-size :secondary-part-size :on-unreadable-secondary
                                                :on-canonical-retry :check-node-existence?])
                             {:idx idx :store store :seen (atom nil) :fallbacks fallbacks :history? history?
                              :write! (:write! w) :states states
                              :cache cache :children children :report report
                              :verify-at (constantly false)})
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
              ;; every captured commit is still there (review item 6)
              (dotimes [k n]
                (let [cid (.uuid idx (aget order k))]
                  (when-not (or (k/exists? store cid {:sync? true}) (contains? fallbacks cid))
                    (fail! (str "commit " cid " vanished while the export ran (a collection "
                                "with a cutoff?). Export again.")
                           {:error :export/graph-commit-vanished :commit cid}))))
              ;; publication, in this order: the last chunk finished; the
              ;; manifest built, printed, read back and written to its temp
              ;; file; every renewal stopped and joined, every root live; the
              ;; heads and the cutoff collections checked; then the rename,
              ;; with nothing slow between the last checks and it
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
                              :pins? (boolean (:pins? opts))
                              :heads (into (sorted-map) (update-vals heads first))
                              :pins pins
                              :roots (vec (sort-by str @roots-out))
                              ;; declared only with :store-refs :external
                              :store-refs (when (seq @store-ref-idents)
                                            {:policy :external
                                             :attributes (vec (sort-by str @store-ref-idents))})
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
                                       :full-scans (get r :full-scans 0)})]
                (fs/spit-text! tmp (manifest-text manifest))
                (roots-check! db @protections)
                (let [now (capture-heads store)]
                  (when-not (= (update-vals heads first) (update-vals now first))
                    (fail! "a branch moved while the export ran. Export again."
                           {:error :export/graph-head-moved
                            :captured (update-vals heads first) :found (update-vals now first)})))
                (cutoff-guard! store-id cutoffs-before)
                (when-not (fs/rename! tmp final)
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
              (try (fs/delete! tmp) (catch Throwable _ nil))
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

(defn- dump-config
  "The settings a dump declares that decide how it is read."
  [manifest]
  {:history? (boolean (:history? manifest))
   :commit-graph? (boolean (get manifest :commit-graph? true))
   :attribute-refs? (boolean (get-in manifest [:source-config :attribute-refs?]))
   :index (get-in manifest [:source-config :index])})

(defn- record-config [rec]
  (let [c (:config rec)]
    {:history? (boolean (:keep-history? c))
     :commit-graph? (boolean (get c :commit-graph? true))
     :attribute-refs? (boolean (:attribute-refs? c))
     :index (:index c)}))

(defn- record-incompatibility
  "How source record `rec` departs from the settings the dump is read
   with, as the exporter's `check-record-config!` judges it (a setting the
   record does not carry is the store's): nil when it does not."
  [rec settings]
  (let [c (:config rec)
        found {:history? (boolean (get c :keep-history? (:history? settings)))
               :commit-graph? (boolean (get c :commit-graph? (:commit-graph? settings)))
               :attribute-refs? (boolean (get c :attribute-refs? (:attribute-refs? settings)))
               :index (get c :index (:index settings))
               :temporal-trees? (delta/history? rec)}
        wanted (assoc settings :temporal-trees? (boolean (:history? settings)))]
    (when-not (= found wanted)
      {:found found :expected wanted})))

(defn- source-view
  "What the verifier reads from the source itself, once: its branch heads,
   the settings their records carry, its live pins, and the head and pin
   records that stand in for commit records the store does not keep."
  [store]
  (let [heads (into (sorted-map)
                    (for [b (read-branches store "verify-graph-dump" :verify/source-branches-unreadable)]
                      [b (sh/check-head! store (k/get store b nil {:sync? true}))]))
        pins (capture-pins store)
        configs (into #{} (map record-config) (vals heads))]
    {:heads (update-vals heads #(get-in % [:meta :datahike/commit-id]))
     :config (when (= 1 (count configs)) (first configs))
     :configs configs
     :pins (into {} (map (juxt :id (juxt :kind :commit))) pins)
     :fallbacks (into {} (keep (fn [r] (when-let [c (get-in r [:meta :datahike/commit-id])] [c r])))
                      (concat (keep :record pins) (vals heads)))}))

(defn- source-lookup
  "`[:ok record]`, `[:absent]` when the store holds no key for `cid` (and no
   head or pin record names it), or `[:malformed found]` when the key holds
   something that is not that commit's record."
  [store {:keys [fallbacks]} cid]
  (let [r (k/get store cid nil {:sync? true})]
    (cond
      (and (map? r) (= cid (get-in r [:meta :datahike/commit-id]))) [:ok r]
      (some? r) [:malformed (if (map? r) (get-in r [:meta :datahike/commit-id]) (type r))]
      (contains? fallbacks cid) [:ok (get fallbacks cid)]
      :else [:absent])))

(defn- map-differences
  "Keys of `source` the dump lacks, and keys of `dump` whose value differs
   from the source's."
  [k dump source]
  {:missing (vec (sort-by (comp str k) (for [[x c] source :when (not (contains? dump x))] {k x :source c})))
   :differs (vec (sort-by (comp str k) (for [[x c] dump :when (not= c (get source x))]
                                         {k x :dump c :source (get source x)})))})

(defn- raw-parents [header]
  (let [raw (get-in header [:meta :datahike/parents])]
    (if (coll? raw) raw (when (some? raw) [raw]))))

(defn- cuts-of
  "The edges the exporter cut for entry `header`, as its walk counts them:
   every parent in a store without a commit graph, else every keyword or
   invalid parent and every commit parent not exported."
  [header commit-graph?]
  (let [raw (raw-parents header)
        exported (set (remove nil? (cons (:base header) (:parents header))))]
    (if-not commit-graph?
      (mapv (fn [p] [p :no-commit-graph]) raw)
      (into (vec (keep (fn [p] (cond (keyword? p) [p :keyword]
                                     (uuid? p) nil
                                     :else [p :invalid]))
                       raw))
            (comp (filter uuid?) (distinct) (remove exported) (map (fn [p] [p :missing])))
            raw))))

(defn- field-differences
  "The fields of entry `header` that differ from the source record `rec`:
   identity, parents (base and others, as a set), branch, metadata, counters
   and the effective schema metadata (by its hash). A source parent the dump
   lacks must be absent from the source; one present there is a finding."
  [store view header rec schema-h source-schema-hash commit-graph?]
  (let [dump-ps (set (remove nil? (cons (:base header) (:parents header))))
        raw (get-in rec [:meta :datahike/parents])
        src-ps (if commit-graph? (set (filter uuid? (if (coll? raw) raw (when raw [raw])))) #{})
        lacked (remove dump-ps src-ps)]
    (cond-> []
      (not= (:id header) (get-in rec [:meta :datahike/commit-id])) (conj :id)
      (not (every? src-ps dump-ps)) (conj :parents)
      (some #(not= :absent (first (source-lookup store view %))) lacked) (conj :cut-present)
      (not= (:branch header) (get-in rec [:config :branch])) (conj :branch)
      (not= (:meta header) (:meta rec)) (conj :meta)
      (not= (:max-tx header) (:max-tx rec)) (conj :max-tx)
      (not= (:max-t header) (:max-t rec)) (conj :max-t)
      (not= schema-h (source-schema-hash rec)) (conj :schema))))

(def ^:private known-index #{:eavt :temporal-eavt})
(def ^:private known-op {:add :added :remove :removed})

(defn- stored-attribute?
  "What a stored datom's attribute can be: an ident Datahike accepts
   (`datahike.db.utils/ident-name?`, a keyword or a string), or an attribute
   id under attribute refs."
  [a]
  (or (du/ident-name? a) (int? a)))

(defn- tuple-ok? [index t]
  (and (vector? t) (= 5 (count t))
       (let [[e a v tx added] t]
         (and (int? e) (stored-attribute? a) (some? v) (int? tx) (boolean? added)
              (or (= :temporal-eavt index) (true? added))))))

(defn- loss-ok? [item]
  (and (vector? item) (= 4 (count item))
       (let [[e a h reason] item]
         (and (int? e) (stored-attribute? a) (string? h) (contains? loss-reasons reason)))))

(defn verify
  "See `datahike.migrate/verify-graph-dump`."
  [conn-or-store dir opts]
  (check-opts! opts "verify-graph-dump" :verify/invalid-option)
  (let [;; the source's store header, before any of its heads is read
        store (some-> (extract-store conn-or-store) (sh/checked-store! {:sync? true}))
        every (long (or (:verify-every opts) 1000))
        manifest (read-manifest dir)
        view (when store (source-view store))
        ;; with a source, the source's own settings decide how the dump is
        ;; read; a dump that declares others is a finding
        declared (dump-config manifest)
        settings (or (:config view) declared)
        config-diff (when view
                      (when-not (= declared (:config view))
                        {:dump declared :source (or (:config view) (:configs view))}))
        history? (:history? settings)
        commit-graph? (:commit-graph? settings)
        heads-diff (when view (map-differences :branch (:heads manifest) (:heads view)))
        pins? (get manifest :pins? true)
        dump-pins (into {} (map (juxt :id (juxt :kind :commit)))
                        (concat (:pins manifest) (get-in manifest [:report :skipped-pins])))
        pins-diff (when (and view pins?) (map-differences :pin dump-pins (:pins view)))
        rep (:report manifest)
        cut-sample (group-by :commit (:cut-edges rep))
        cut-confirmed (volatile! 0)
        tips (into #{} (concat (vals (:heads manifest)) (map :commit (:pins manifest))
                               (:roots manifest)))
        schema-hashes (volatile! {})
        source-schema-hash (fn [rec]
                             (let [k (schema-key rec)]
                               (or (get @schema-hashes k)
                                   (let [h (schema-hash (record-schema-meta store rec))]
                                     (vswap! schema-hashes assoc k h)
                                     h))))
        open (HashMap.)
        seen (commit-index)
        st (volatile! {:entries 0 :compared 0 :checked 0 :unavailable 0 :mismatch nil
                       :open-max 0 :items 0 :full #{} :tips-seen #{} :cuts 0 :losses 0
                       :sref-idents #{}})
        mismatch! (fn [m] (when-not (:mismatch @st) (vswap! st assoc :mismatch m)))
        cur (volatile! nil)
        start! (fn [{:keys [id base parents full? schema children] :as h}]
                 (when @cur (mismatch! {:entry id :reason :entry-not-closed :previous (:id (:header @cur))}))
                 (let [bstate (when base (.get open base))
                       ps (vec parents)
                       exported (set (remove nil? (cons base ps)))
                       raw-ids (set (filter uuid? (raw-parents h)))]
                   (cond
                     (not (uuid? id))
                     (mismatch! {:entry id :reason :invalid-id})
                     (not= id (get-in h [:meta :datahike/commit-id]))
                     (mismatch! {:entry id :reason :id-not-in-meta
                                 :meta-id (get-in h [:meta :datahike/commit-id])})
                     (>= (.lookup seen id) 0)
                     (mismatch! {:entry id :reason :duplicate-entry})
                     (and full? (or base (seq ps)))
                     (mismatch! {:entry id :reason :full-with-parents})
                     (and (not full?) (nil? base))
                     (mismatch! {:entry id :reason :no-base})
                     (or (not= (count ps) (count (distinct ps))) (some #{base} ps))
                     (mismatch! {:entry id :reason :duplicate-parent})
                     (not (every? raw-ids exported))
                     (mismatch! {:entry id :reason :parent-not-in-meta})
                     (and (not commit-graph?) (seq exported))
                     (mismatch! {:entry id :reason :parents-without-commit-graph})
                     (and base (nil? bstate))
                     (mismatch! {:entry id :reason :base-not-open :base base})
                     (some #(nil? (.get open %)) ps)
                     (mismatch! {:entry id :reason :parent-not-open
                                 :parents (vec (remove #(.get open %) ps))})
                     (not (and (int? children) (>= (long children) 0)))
                     (mismatch! {:entry id :reason :invalid-children}))
                   (when (uuid? id) (.intern seen id))
                   (let [cuts (cuts-of h commit-graph?)
                         sampled (get cut-sample id)]
                     (vswap! st update :cuts + (count cuts))
                     (doseq [{:keys [parent reason] :as s} sampled]
                       (if (some #{[parent reason]} cuts)
                         (vswap! cut-confirmed inc)
                         (mismatch! {:entry id :reason :cut-edge-not-in-entry :cut s}))))
                   (let [smeta (when schema {:schema schema :ident-ref-map (:ident-ref-map h)})]
                     (when smeta
                       (vswap! st update :sref-idents into
                               (store-ref-attrs schema)))
                     (vreset! cur {:header h
                                   :eavt (if full? (dig/accumulator) (or (:eavt bstate) (dig/accumulator)))
                                   :temporal-eavt (when history?
                                                    (if full? (dig/accumulator)
                                                        (or (:temporal-eavt bstate) (dig/accumulator))))
                                   :schema-hash (if smeta (schema-hash smeta) (:schema-hash bstate))
                                   :sec-attrs (if smeta
                                                (secondary-only-attrs schema (:ident-ref-map h))
                                                (:sec-attrs bstate))
                                   :counts {:eavt+ 0 :eavt- 0 :temporal-eavt+ 0 :temporal-eavt- 0}
                                   :seen {}
                                   :required #{} :historical #{} :exported #{}
                                   :provided #{} :lost #{} :superseded {}}))))
        in-entry? (fn [id what]
                    (or (= id (get-in @cur [:header :id]))
                        (do (mismatch! {:entry id :reason :part-outside-its-entry :item what}) false)))
        part! (fn [{:keys [id index op datoms]}]
                (when (in-entry? id :datoms)
                  (let [full? (get-in @cur [:header :full?])]
                    (cond
                      (not (and (known-index index) (or history? (= :eavt index))))
                      (mismatch! {:entry id :reason :unknown-index :index index})
                      (not (known-op op))
                      (mismatch! {:entry id :reason :unknown-op :op op})
                      (and (= :remove op) full?)
                      (mismatch! {:entry id :reason :removal-in-full-state})
                      (not (sequential? datoms))
                      (mismatch! {:entry id :reason :invalid-datoms})
                      (some #(not (tuple-ok? index %)) datoms)
                      (mismatch! {:entry id :reason :invalid-tuple
                                  :tuple (first (remove #(tuple-ok? index %) datoms))})
                      :else
                      (let [sec-attrs (:sec-attrs @cur)
                            ck (keyword (str (name index) (if (= :add op) "+" "-")))
                            other (if (= :add op) :remove :add)
                            ;; a non-full entry's difference: no tuple both
                            ;; added to and removed from one index
                            ;; compared encoded, as `canonical-diff` compares
                            ;; them: equal arrays decode to distinct objects
                            encoded (when-not full?
                                      (mapv #(java.nio.ByteBuffer/wrap (tuple-bytes %)) datoms))
                            clash (when-not full?
                                    (let [^java.util.Set o (get-in @cur [:seen [index other]])]
                                      (when o (some (fn [[t b]] (when (.contains o b) t))
                                                    (map vector datoms encoded)))))
                            sec (fn [pred] (keep (fn [[e a v tx added]]
                                                   (when (and (contains? sec-attrs a) (pred added)) [e a v tx]))
                                                 datoms))]
                        (when clash
                          (mismatch! {:entry id :reason :added-and-removed :index index :tuple clash}))
                        (vswap! cur (fn [c]
                                      (cond-> (-> c
                                                  (update index (fn [acc] (reduce (if (= op :remove) subtract-tuple add-tuple)
                                                                                  (or acc (dig/accumulator)) datoms)))
                                                  (update-in [:counts ck] + (count datoms)))
                                        (not full?)
                                        (update-in [:seen [index op]]
                                                   (fn [^java.util.Set s]
                                                     (let [s (or s (java.util.HashSet.))]
                                                       (.addAll ^java.util.Set s ^java.util.Collection encoded)
                                                       s)))
                                        (and (= :eavt index) (= :add op) (seq sec-attrs))
                                        (update :required into (map pop) (sec (constantly true)))
                                        ;; every entry's: a difference can assert
                                        ;; a value it also supersedes (two
                                        ;; transactions batched into one commit)
                                        (and (= :temporal-eavt index) (= :add op) (seq sec-attrs))
                                        (update :historical into (sec true?))
                                        ;; current in the entry this one builds
                                        ;; on, which has the value
                                        (and (= :eavt index) (= :remove op) (seq sec-attrs))
                                        (update :exported into (sec (constantly true)))))))))))
        values! (fn [{:keys [id values]}]
                  (when (in-entry? id :secondary-only)
                    (doseq [[h v] values]
                      (when-not (and (string? h) (= h (sec/secondary-only-hash v)))
                        (mismatch! {:entry id :reason :secondary-only-hash :hash h})))
                    (vswap! cur update :provided into (map first) values)))
        lost! (fn [{:keys [id items]}]
                (when (in-entry? id :secondary-only-lost)
                  (doseq [item items]
                    (if-not (loss-ok? item)
                      (mismatch! {:entry id :reason :invalid-loss :item item})
                      (let [[e a h reason] item
                            eah [e a h]
                            superseded? (= :superseded reason)]
                        ;; the superseded ones are compared when the entry ends
                        (when-not (or superseded? (contains? (:required @cur) eah))
                          (mismatch! {:entry id :reason :secondary-only-loss-unmatched :item item}))
                        (vswap! st update :losses inc)
                        (if superseded?
                          (vswap! cur update-in [:superseded eah] (fnil inc 0))
                          (vswap! cur update :lost conj eah)))))))
        finish! (fn [{:keys [id digest counts]}]
                  (let [{:keys [header required provided lost superseded historical exported] :as c} @cur
                        k (long (:entries @st))]
                    (vreset! cur nil)
                    (vswap! st update :entries inc)
                    (if (not= id (:id header))
                      (mismatch! {:entry id :reason :end-without-entry})
                      (let [folded (state-digest (:eavt c) (when history? (:temporal-eavt c))
                                                 (:schema-hash c) header)]
                        (when (:full? header) (vswap! st update :full conj id))
                        (when-not (= folded digest)
                          (mismatch! {:entry id :reason :fold :stated digest :folded folded}))
                        (when-not (= counts (:counts c))
                          (mismatch! {:entry id :reason :entry-counts :stated counts :found (:counts c)}))
                        ;; the past values neither this entry nor the one it
                        ;; builds on can carry, and no others
                        (let [due (frequencies (into [] (comp (remove exported) (map pop) (remove required)) historical))]
                          (when-not (= due superseded)
                            (mismatch! {:entry id :reason :secondary-only-loss-unmatched
                                        :unreported (vec (take 10 (remove (set superseded) due)))
                                        :unfounded (vec (take 10 (remove (set due) superseded)))})))
                        (when-let [absent (seq (remove (fn [[_ _ h :as eah]]
                                                         (or (contains? provided h) (contains? lost eah)))
                                                       required))]
                          (mismatch! {:entry id :reason :secondary-only-missing
                                      :datoms (vec (take 10 absent))}))
                        (when-let [extra (seq (remove (into #{} (map peek) required) provided))]
                          (mismatch! {:entry id :reason :secondary-only-unrequired
                                      :hashes (vec (take 10 extra))}))
                        (when (contains? tips id) (vswap! st update :tips-seen conj id))
                        ;; the independent checks: the source commit's own record and trees
                        (when store
                          (let [[status rec] (source-lookup store view id)]
                            (case status
                              :absent (vswap! st update :unavailable inc)
                              :malformed (mismatch! {:entry id :reason :source-record-malformed :found rec})
                              :ok
                              (do
                                (vswap! st update :compared inc)
                                (when-let [bad (record-incompatibility rec settings)]
                                  (mismatch! (assoc bad :entry id :reason :source-record-config)))
                                (when-let [fields (seq (field-differences store view header rec (:schema-hash c)
                                                                          source-schema-hash commit-graph?))]
                                  (mismatch! {:entry id :reason :source-fields :fields (vec fields)}))
                                (when (or (zero? (mod k every)) (contains? tips id))
                                  (let [sets (record-sets rec store)
                                        scanned (state-digest (scan-digest (:eavt sets))
                                                              (when history? (scan-digest (:temporal-eavt sets)))
                                                              (source-schema-hash rec)
                                                              rec)]
                                    (vswap! st update :checked inc)
                                    (when-not (= scanned digest)
                                      (mismatch! {:entry id :reason :source :stated digest :source scanned}))))))))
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
      (let [{:keys [entries items full cuts losses]} @st
            stated (:counts manifest)
            capped (fn [n] (min (long n) (long report-cap)))]
        (when-not (= {:commits entries :items items :full-states (count full)}
                     (select-keys stated [:commits :items :full-states]))
          (mismatch! {:reason :manifest-counts :stated stated
                      :found {:commits entries :items items :full-states (count full)}}))
        (when-not (= full (set (:roots manifest)))
          (mismatch! {:reason :roots :stated (:roots manifest) :found (vec (sort-by str full))}))
        (when-not (and (= cuts (:cut-edge-count rep))
                       (= (count (:cut-edges rep)) (capped cuts) @cut-confirmed))
          (mismatch! {:reason :cut-edge-count :stated (:cut-edge-count rep) :found cuts
                      :sampled (count (:cut-edges rep)) :confirmed @cut-confirmed}))
        (when-not (and (= losses (:secondary-only-unexported-count rep))
                       (= (count (:secondary-only-unexported rep)) (capped losses)))
          (mismatch! {:reason :secondary-only-loss-count :stated (:secondary-only-unexported-count rep)
                      :found losses})))
      (let [{:keys [sref-idents]} @st
            implied (when (seq sref-idents)
                      {:policy :external :attributes (vec (sort-by str sref-idents))})]
        (when-not (= implied (:store-refs manifest))
          (mismatch! {:reason :store-refs :stated (:store-refs manifest) :found implied})))
      (when-let [absent (seq (remove (:tips-seen @st) tips))]
        (mismatch! {:reason :missing-entries :commits (vec (sort-by str absent))}))
      (when (pos? (.size open))
        (mismatch! {:reason :children-not-written :commits (vec (sort-by str (keys open)))}))
      (when store
        (doseq [{:keys [id commit] :as p} (get-in manifest [:report :skipped-pins])]
          (when-not (= :absent (first (source-lookup store view commit)))
            (mismatch! {:reason :skipped-pin-present :pin id :commit commit :skipped p}))))
      (catch clojure.lang.ExceptionInfo e
        (if (= :verify/corrupt-chunk (:error (ex-data e)))
          (mismatch! (assoc (ex-data e) :reason :chunk :message (.getMessage e)))
          (throw e))))
    (let [{:keys [entries compared checked unavailable mismatch open-max]} @st
          same? (fn [d] (and (empty? (:missing d)) (empty? (:differs d))))
          comparison (cond (nil? store) :none
                           (and (pos? (long compared)) (zero? (long unavailable))) :complete
                           :else :incomplete)]
      {:ok? (boolean
             (and (nil? mismatch)
                  (or (nil? store)
                      (and (nil? config-diff)
                           (pos? (long compared))
                           (or (= :complete comparison) (:allow-unavailable? opts))
                           (or (same? heads-diff) (:allow-head-changes? opts))
                           (or (nil? pins-diff) (same? pins-diff) (:allow-pin-changes? opts))))))
       :source-comparison comparison
       :entries entries
       :compared compared
       :checked checked
       :unavailable unavailable
       :config config-diff
       :heads heads-diff
       :pins (if pins? pins-diff :not-exported)
       ;; the objects a :store-refs :external dump names and does not carry
       :store-refs (:store-refs manifest)
       :max-open open-max
       :first-mismatch mismatch})))
