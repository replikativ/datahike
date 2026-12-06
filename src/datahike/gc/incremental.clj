(ns datahike.gc.incremental
  "Shadow incremental collector: step 1 of the implementation order in
   doc/design/gc-incremental-contract.md (section 12).

   READ-ONLY. It takes coherent revision captures, computes what each retained
   root reaches, and proposes candidate batches, but it deletes nothing. Its
   output is meant to be compared with a full durable walk, on a test store or
   alongside the existing collector, before any writer change lands.

   What makes it incremental: index nodes are immutable under their address,
   so the collector keeps the node graph it has read (`address -> children`)
   across rounds and reads only nodes it has not seen. Commit records,
   secondary generations and store-ref sets are cached by their immutable key
   in the same way. A round therefore costs storage reads in proportion to what
   changed since the previous round; its CPU work is a traversal of the cached
   graph from the retained roots.

   Retention follows the existing walker: a branch keeps its head and the
   commits reached through parents while each visited commit is inside the
   branch's window, which keeps each immediate parent of an in-window commit.
   The window is per branch: `{:default cutoff, :branches {b cutoff}}`, where a
   cutoff is a `java.util.Date` or `:forever` (opt-in full history, e.g. for
   audit). Registry entries are retained while PRESENT (contract section 4).

   JVM only for now, with synchronous Konserve calls."
  (:require [clojure.set :as set]
            [datahike.gc]
            [datahike.gc-roots :as roots]
            [datahike.index.audit :as audit]
            [datahike.index.interface :as di]
            [datahike.index.persistent-set :as pss]
            [datahike.index.secondary :as sec]
            [konserve.core :as k])
  (:import [java.util Date]))

(def ^:private sync-opts {:sync? true})

;; ---------------------------------------------------------------------------
;; Capture

(defn- revisioned? [store]
  (some? (k/conditional-write-domain store)))

(defn- read-with-revision
  "[value token]. The token is the store's revision where it has one, else the
   value itself (a capture by values, which the contract does not accept for
   deletion; the shadow collector reports it)."
  [store key]
  (if (revisioned? store)
    (let [[v r] (k/get store key nil (assoc sync-opts :with-revision? true))]
      [v [:rev r]])
    (let [v (k/get store key nil sync-opts)]
      [v [:val v]])))

(defn- token [store key]
  (if (revisioned? store)
    [:rev (k/revision store key sync-opts)]
    [:val (k/get store key nil sync-opts)]))

(defn capture
  "One coherent capture of the root sources: `:branches`, each branch head, the
   root registry and each registered root's record. First pass reads values
   with tokens; the second rereads every token. Retries up to `attempts` times;
   returns nil when no attempt was coherent.

   Result: `{:branches #{..} :heads {branch record} :roots {id entry}
   :records {record-key record} :mode :revisions|:values}`."
  ([store] (capture store 3))
  ([store attempts]
   (loop [attempt 0]
     (when (< attempt attempts)
       (let [[branches bt] (read-with-revision store :branches)
             heads (into {} (for [b branches] [b (read-with-revision store b)]))
             [registry rt] (read-with-revision store roots/registry-key)
             records (into {} (for [id (keys registry)
                                    :let [rk (roots/record-key id)]]
                                [rk (read-with-revision store rk)]))
             first-pass (merge {:branches bt roots/registry-key rt}
                               (update-vals heads second)
                               (update-vals records second))
             coherent? (every? (fn [[key t]] (= t (token store key))) first-pass)]
         ;; Incomplete input is a refusal, never an empty root set: an
         ;; unreadable branch list or head would make every page a candidate.
         (when-not (and (coll? branches) (seq branches))
           (throw (ex-info "Store names no branches; refusing to capture."
                           {:type :gc-branches-unreadable :branches branches})))
         (doseq [[b [record]] heads :when (nil? record)]
           (throw (ex-info "Branch head unreadable; refusing to capture."
                           {:type :gc-branch-head-unreadable :branch b})))
         (doseq [[rk [record]] records :when (nil? record)]
           (throw (ex-info "Registered root record unreadable; refusing to capture."
                           {:type :gc-root-record-unreadable :key rk})))
         (if coherent?
           {:branches (set branches)
            :heads (update-vals heads first)
            :roots (or registry {})
            :records (update-vals records first)
            :mode (if (revisioned? store) :revisions :values)}
           (recur (inc attempt))))))))

;; ---------------------------------------------------------------------------
;; Records and their direct contents

(defn- record-date ^Date [record]
  (let [{:keys [datahike/created-at datahike/updated-at]} (:meta record)]
    (or updated-at created-at)))

(defn- in-window?
  "Is this record inside a window ending at `cutoff`? `:forever` keeps all.
   A record without dates (a synthetic checkpoint) is outside, as in the
   existing walker; it has no parents to follow anyway."
  [record cutoff]
  (cond (= :forever cutoff) true
        (nil? cutoff) false
        :else (if-let [d (record-date record)]
                (> (.getTime d) (.getTime ^Date cutoff))
                false)))

(defn- parent-record
  "A parent's record. A commit id names an immutable record, read once and
   cached. Any other key is mutable: a parent stored as a branch keyword (bug
   10 of the contract, `force-branch!`) follows that branch, as the durable
   walker does; it resolves from the capture, never from a later read. One the
   capture does not hold is refused."
  [state store cap pid]
  (cond
    (uuid? pid) (or (get-in @state [:records pid])
                    (let [r (k/get store pid nil sync-opts)]
                      (when r (swap! state assoc-in [:records pid] r))
                      r))
    (contains? (:heads cap) pid) (get-in cap [:heads pid])
    ;; a mutable key outside the capture cannot be read coherently with it
    :else (throw (ex-info "A parent names a mutable key the capture does not hold; refusing."
                          {:type :gc-mutable-parent-outside-capture :parent pid}))))

(defn ancestry
  "`{key record}` for the records a seed retains: the seed itself, then parents
   followed from every in-window record. Missing parent records end that line
   (already collected, or `:commit-graph? false`)."
  [state store cap seed-key seed-record cutoff]
  (loop [todo [[seed-key seed-record]] seen {}]
    (if-let [[[key record] & more] (seq todo)]
      (cond
        (contains? seen key) (recur more seen)
        (nil? record) (recur more seen)
        :else (recur (concat more
                             (when (in-window? record cutoff)
                               (for [p (get-in record [:meta :datahike/parents])]
                                 [p (parent-record state store cap p)])))
                     (assoc seen key record)))
      seen)))

(def ^:private index-families
  [[:eavt-key :eavt-root false] [:aevt-key :aevt-root false] [:avet-key :avet-root false]
   [:temporal-eavt-key :temporal-eavt-root true] [:temporal-aevt-key :temporal-aevt-root true]
   [:temporal-avet-key :temporal-avet-root true]])

(defn- bind [config store idx root]
  (cond-> (di/with-storage (:index config) idx (:storage store))
    root (di/-seed-root! root)))

(def ^:private gc-store-refs @#'datahike.gc/store-refs)

(defn- schema-meta [state store key]
  (when key
    (if-let [sm (get-in @state [:schema-meta key])]
      sm
      (let [sm (k/get store key nil sync-opts)]
        (when (nil? sm)
          (throw (ex-info "Schema metadata missing; cannot decide which attributes hold store-refs."
                          {:type :schema-meta-missing :key key})))
        (swap! state assoc-in [:schema-meta key] sm)
        sm))))

(defn- contents-key
  "Everything `contents` depends on, as immutable identities: each index's
   root address, the literal keys, the schema (by its key, or inline) and the
   secondary key maps. Never the commit id: a checkpoint copied from a commit
   keeps its id while adding keys or trees. Never the record map itself:
   hashing it would hash its index sets."
  [config record]
  (let [{:keys [schema-meta-key secondary-index-keys]} record]
    [(:keep-history? config) (:attribute-refs? config)
     (mapv (fn [[k r _]] [(some-> (get record k) audit/-merkle-root) (get record r)]) index-families)
     (set (:datahike.gc/keys record))
     (or schema-meta-key (:schema record))
     secondary-index-keys]))

(defn- contents
  "What one record reaches directly, cached by the record's identity:
   `{:index-roots #{addr} :keys #{class-II keys} :secondary #{keys}
     :external #{roots}}`. Index node graphs are added to the state's node
   cache as a side effect, reading only unseen nodes.

   Store-ref values are scanned only with `store-refs?`. They name class II
   blobs, which no incremental round deletes (contract section 2), and the
   scan slices AEVT leaves, which the node cache does not cover, so it would
   cost reads in proportion to the store-ref datoms on every new commit.
   Reconciliation and the comparison with the durable walker scan them."
  [state store config key record store-refs?]
  (let [cache-key [store-refs? (contents-key config record)]]
    (or (get-in @state [:contents cache-key])
        (let [{:keys [schema-meta-key secondary-index-keys]} record
              sm (schema-meta state store schema-meta-key)
              schema (or (:schema sm) (:schema record))
              ;; as the durable walker: a schema key without a schema would
              ;; silently drop every store-ref
              _ (when (and schema-meta-key (nil? schema))
                  (throw (ex-info "Schema metadata has no schema; cannot decide which attributes hold store-refs."
                                  {:type :schema-meta-missing :key schema-meta-key})))
              bound (into {}
                          (for [[k r temporal?] index-families
                                :let [idx (get record k)]
                                :when (and idx (or (not temporal?) (:keep-history? config)))]
                            [k (bind config store idx (get record r))]))
              index-roots (into #{}
                                (for [[_ idx] bound]
                                  (let [{:keys [root nodes]}
                                        (pss/durable-graph idx #(contains? (:nodes @state) %))]
                                    (swap! state update :nodes merge nodes)
                                    root)))
              refs (if (and store-refs? schema (:aevt-key bound))
                     (gc-store-refs config schema (:ident-ref-map sm)
                                    (:aevt-key bound) (:temporal-aevt-key bound))
                     #{})
              sec-keys (reduce-kv (fn [acc _ key-map]
                                    (set/union acc
                                               (or (get-in @state [:secondary key-map])
                                                   (let [m (sec/mark-from-key-map key-map store)]
                                                     (swap! state assoc-in [:secondary key-map] m)
                                                     m))))
                                  #{} (or secondary-index-keys {}))
              external (into #{} (keep (fn [[_ km]] (sec/external-root-from-key-map km)))
                             secondary-index-keys)
              c {:index-roots index-roots
                 :keys (cond-> (set/union refs (set (:datahike.gc/keys record)))
                         schema-meta-key (conj schema-meta-key))
                 :secondary sec-keys
                 :external external}]
          (swap! state assoc-in [:contents cache-key] c)
          c))))

(defn- node-closure
  "Every address reachable from `roots` through the cached node graph. Leaves
   are named by their parents and are not graph keys."
  [nodes roots]
  (loop [todo (vec roots) seen (transient #{})]
    (if-let [a (peek todo)]
      (let [todo (pop todo)]
        (if (contains? seen a)
          (recur todo seen)
          (recur (into todo (get nodes a)) (conj! seen a))))
      (persistent! seen))))

;; ---------------------------------------------------------------------------
;; Rounds

(def mutable-keys
  "Class III: never collected by any sweep."
  #{:branches roots/registry-key})

(defn- cutoff-for [retention branch]
  (get-in retention [:branches branch] (:default retention)))

(defn live
  "Everything the capture retains: `{:records {key record} :nodes #{addr}
   :other #{key} :external #{root}}`. `:nodes` are index node addresses (class
   I once the store gate is on); `:other` are commit records, schema metadata,
   store-refs (with `:store-refs?`), literal keys, secondary pages and the
   mutable keys."
  ([state store config cap retention] (live state store config cap retention {}))
  ([state store config cap retention {:keys [store-refs?]}]
  (let [seeds (concat (for [b (:branches cap)] [b (get-in cap [:heads b]) (cutoff-for retention b)])
                      ;; registry entries: present = retained; a ref keeps its
                      ;; parents under the default window, pins and
                      ;; checkpoints carry none
                      (for [[rk rec] (:records cap)] [rk rec (:default retention)]))
        records (apply merge {} (for [[k r c] seeds] (ancestry state store cap k r c)))
        cs (for [[k r] records] (contents state store config k r store-refs?))
        index-roots (into #{} (mapcat :index-roots) cs)]
    {:records records
     :nodes (node-closure (:nodes @state) index-roots)
     :other (-> (set (keys records))
                ;; a head record's own commit is stored under its id as well
                (into (keep #(get-in % [:meta :datahike/commit-id])) (vals records))
                (into (mapcat :keys) cs)
                (into (mapcat :secondary) cs)
                (into mutable-keys)
                (into (keys (:records cap))))
     :external (into #{} (mapcat :external) cs)})))

(defn new-state
  "Collector state, kept across rounds. Persisting it is a later step; a fresh
   state simply reads every node once."
  []
  (atom {:nodes {} :records {} :contents {} :secondary {} :schema-meta {}
         :prev-nodes #{} :pending #{}}))

(defn round!
  "One shadow round. Captures, computes the live set, and proposes candidates:
   node addresses that were live in an earlier round (or pending) and are not
   live now. Deletes nothing. Returns `{:capture mode :live .. :candidates #{}}`
   or `{:capture nil}` when no coherent capture was obtained. `opts`:
   `:store-refs?` also scans store-ref values (see `contents`)."
  ([state store config retention] (round! state store config retention {}))
  ([state store config retention opts]
  (when-not (= :datahike.index/persistent-set (:index config))
    (throw (ex-info "The shadow collector reads persistent-set indices only."
                    {:type :gc-index-unsupported :index (:index config)})))
  (if-let [cap (capture store)]
    (let [lv (live state store config cap retention opts)]
      (if (= :values (:mode cap))
        ;; A capture by values admits ABA (contract section 4): report the
        ;; live set, propose nothing, and keep the pending set as it was.
        {:capture :values :live lv :candidates nil}
        (let [candidates (set/difference (set/union (:prev-nodes @state) (:pending @state))
                                         (:nodes lv) (:other lv))]
          (swap! state assoc :prev-nodes (:nodes lv) :pending candidates)
          {:capture :revisions :live lv :candidates candidates})))
    {:capture nil})))

(defn reconcile
  "The periodic reconciliation: every key in the store that the given live set
   does not retain. A full listing; rare, and for comparison in shadow mode."
  [store lv]
  (let [all (into #{} (map :key) (k/keys store sync-opts))]
    (set/difference all (:nodes lv) (:other lv))))
