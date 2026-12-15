(ns benchmark.commit-index
  "PROTOTYPE (not for merge): the commit-graph index of design note 7.9, simulated.

   Commits are small records in a konserve file store (zstd). The by-position set and
   the merge-edge set are persistent-sorted-sets whose nodes go through an IStorage
   into the same store, so node writes and bytes are real. The lines map is one blob,
   rewritten only when it changes.

   Rules added to the design as written (see `doc` at the bottom of the report):
   - merge edges live in a third sorted set, keyed by the merge's position:
     [child-line child-seq parent-line parent-seq], one row per non-first parent of a
     merge (or of a reset with several declared parents). Unioned like rows.
   - the lines map stores, per line, the highest sequence number the view holds
     (`:t`). A view's own line's top is its commit's seq and is not trusted from the
     blob, so ordinary checkpoints do not rewrite the blob."
  (:require [konserve.core :as k]
            [konserve.store :as ks]
            [konserve.impl.defaults :as kd]
            [org.replikativ.persistent-sorted-set :as pss]
            [org.replikativ.persistent-sorted-set.impl.nodes :as nodes]
            [clojure.java.io :as io])
  (:import [java.util Random UUID LinkedHashMap Map$Entry Comparator]
           [java.io File]
           [org.replikativ.persistent_sorted_set IStorage PersistentSortedSet]))

(set! *warn-on-reflection* true)

(def root "/home/christian-weilbach/Development/datahike/.claude/worktrees/mem-study/.internal/stores/commit-index")

(defn del-tree! [^File f]
  (when (.exists f) (doseq [c (reverse (file-seq f))] (.delete ^File c))))

;; ---------------------------------------------------------------- comparators

(defn- cmp-long ^long [a b] (Long/compare (long a) (long b)))

(def ^Comparator cmp-pos
  "Rows [line seq ...] by line, then seq."
  (reify Comparator
    (compare [_ a b]
      (let [c (compare (nth a 0) (nth b 0))]
        (if (zero? c) (cmp-long (nth a 1) (nth b 1)) c)))))

(defn cmp-key
  "Rows by line, then the value at index `i` (3 max-tx, 4 txInstant), then seq. Agrees
   with `cmp-pos` on the rows of one line because both values do not decrease along it."
  ^Comparator [i]
  (reify Comparator
    (compare [_ a b]
      (let [c (compare (nth a 0) (nth b 0))]
        (if-not (zero? c) c
                (let [c (cmp-long (nth a i) (nth b i))]
                  (if-not (zero? c) c (cmp-long (nth a 1) (nth b 1)))))))))

(def ^Comparator cmp-edge
  "Edges [child-line child-seq parent-line parent-seq]."
  (reify Comparator
    (compare [_ a b]
      (let [c (compare (nth a 0) (nth b 0))]
        (if-not (zero? c) c
                (let [c (cmp-long (nth a 1) (nth b 1))]
                  (if-not (zero? c) c
                          (let [c (compare (nth a 2) (nth b 2))]
                            (if-not (zero? c) c (cmp-long (nth a 3) (nth b 3)))))))))))

(def ^UUID uuid-min (UUID. Long/MIN_VALUE Long/MIN_VALUE))
(def ^UUID uuid-max (UUID. Long/MAX_VALUE Long/MAX_VALUE))

;; ---------------------------------------------------------------- store + IStorage

(defn- lru [^long cap]
  (proxy [LinkedHashMap] [16 0.75 true]
    (removeEldestEntry [^Map$Entry _] (> (.size ^LinkedHashMap this) cap))))

(defn flen ^long [path kk] (.length (io/file path (kd/key->store-key kk))))

(defn make-storage
  "IStorage writing each node synchronously as its PSS blob under a fresh UUID.
   `stats` counts :node-writes :node-bytes :node-reads (cache misses)."
  [store path stats cache-cap]
  (let [cache (lru cache-cap)
        ctx (nodes/reader-context {:default-bf 512})]
    {:cache cache
     :storage
     (reify IStorage
       (restore [_ addr]
         (or (locking cache (.get ^LinkedHashMap cache addr))
             (let [blob (k/get store addr nil {:sync? true})
                   _ (when (nil? blob) (throw (ex-info "node missing" {:addr addr})))
                   n (if (contains? blob :level) (nodes/blob->branch ctx blob) (nodes/blob->leaf ctx blob))]
               (swap! stats update :node-reads (fnil inc 0))
               (locking cache (.put ^LinkedHashMap cache addr n))
               n)))
       (store [_ node]
         (let [addr (UUID/randomUUID)]
           (k/assoc store addr (nodes/node->blob node) {:sync? true})
           (swap! stats #(-> % (update :node-writes (fnil inc 0))
                             (update :node-bytes (fnil + 0) (flen path addr))))
           (locking cache (.put ^LinkedHashMap cache addr node))
           addr)))}))

(defn open-store [label]
  (let [path (str root "/" label)]
    (del-tree! (io/file path))
    (.mkdirs (io/file root))
    (let [store (ks/create-store {:backend :file :path path :id (UUID/randomUUID)
                                  :config {:encoding {:compressor {:type :zstd}} :sync-blob? false}}
                                 {:sync? true})]
      {:store store :path path})))

;; ---------------------------------------------------------------- simulation state
;; st: {:store :path :storage :cache :stats :bf :K
;;      :recs {cid rec}            in-memory copy of every record (the writer's and the oracle's)
;;      :heads {branch cid}        nil cid = branch exists but has no commit of its own yet
;;      :fresh #{branch}           next commit on it starts a new line
;;      :inc {branch n} :clock n :rnd Random}

(defn row-of [rec] [(:line rec) (:seq rec) (:id rec) (:max-tx rec) (:inst rec)])

(defn new-sim [label {:keys [bf K cache-cap seed] :or {bf 512 K 50 cache-cap 4000 seed 1}}]
  (let [{:keys [store path]} (open-store label)
        stats (atom {})
        {:keys [storage cache]} (make-storage store path stats cache-cap)]
    (atom {:store store :path path :storage storage :cache cache :stats stats :bf bf :K K
           :recs {} :heads {} :fresh #{} :inc {} :clock 1000000 :rnd (Random. seed)
           :log []})))

(defn- empty-set [st cmp]
  (pss/sorted-set* {:comparator cmp :storage (:storage st) :branching-factor (:bf st)}))

(defn- restore-set [st cmp addr]
  (when addr (pss/restore-by cmp addr (:storage st) {:branching-factor (:bf st)})))

(defn- store-set! [st s] (when s (pss/store s (:storage st))))

(defn- put-rec! [st rec]
  (k/assoc (:store st) (:id rec) rec {:sync? true})
  (flen (:path st) (:id rec)))

;; ---------------------------------------------------------------- views

(defn eff-lines
  "Lines map of a view with its own line's top set to the view's seq."
  [lines line sq]
  (assoc-in lines [line :t] sq))

(defn view-from
  "A view from parts: record `rec`, its lines map, the records of its gap (in order)."
  [st rec lines gap-recs]
  (let [rr (:roots rec)]
    {:cid (:id rec) :line (:line rec) :seq (:seq rec)
     :rows (restore-set st cmp-pos (:rows rr))
     :edges (restore-set st cmp-edge (:edges rr))
     :lines (eff-lines lines (:line rec) (:seq rec))
     ;; a checkpoint's own row is in its set; a delta commit's gap and own row are not
     :gap-rows (into (sorted-map) (map (fn [r] [(:seq r) (row-of r)]))
                     (if (:ckpt? rec) [] (conj (vec gap-recs) rec)))}))

(defn writer-view
  "The writer's view of a commit it holds in memory (records cached, nodes through storage)."
  [st cid]
  (let [recs (:recs st) rec (recs cid)]
    (view-from st rec (::lines rec) (map recs (:gap rec)))))

(defn top [v line] (get-in v [:lines line :t] -1))

(defn row-at [v line sq]
  (when (<= 0 sq (top v line))
    (or (when (= line (:line v)) (get (:gap-rows v) sq))
        (when-let [s (:rows v)] (pss/lookup s [line sq])))))

(defn line-rows
  "Rows of `line` with lo <= seq <= hi in the view, ascending."
  [v line lo hi]
  (let [hi (min hi (top v line))]
    (when (<= lo hi)
      (let [from-set (when-let [s (:rows v)] (pss/slice s [line lo] [line hi]))
            from-gap (when (= line (:line v)) (vals (subseq (:gap-rows v) >= lo <= hi)))]
        (concat from-set from-gap)))))

(defn line-edges [v line lo hi]
  (when-let [s (:edges v)]
    (when (<= lo hi) (pss/slice s [line lo uuid-min Long/MIN_VALUE] [line hi uuid-max Long/MAX_VALUE]))))

;; ---------------------------------------------------------------- writer

(defn- gap-of
  "The gap a child of `prec` inherits."
  [prec] (if (:ckpt? prec) [] (conj (:gap prec) (:id prec))))

(defn- put-lines! [st lines]
  (let [kk (UUID/randomUUID)]
    (k/assoc (:store st) kk lines {:sync? true})
    (swap! (:stats st) #(-> % (update :lines-writes (fnil inc 0))
                            (update :lines-bytes (fnil + 0) (flen (:path st) kk))))
    kk))

(defn- materialize
  "Rows, edges and lines of the union of `first-v` and `others` (views). Returns
   {:rows set :edges set :lines map :inserted n}. Rows a line both hold must agree;
   the longer run wins."
  [st first-v others]
  (let [base-rows (or (:rows first-v) (empty-set st cmp-pos))
        ;; the first view's gap rows (and its own row) go into the set
        t-rows (reduce conj! (transient base-rows) (vals (:gap-rows first-v)))
        lines0 (:lines first-v)
        [t-rows t-edges lines n]
        (reduce
         (fn [[t-rows t-edges lines n] ov]
           (reduce-kv
            (fn [[t-rows t-edges lines n] line desc]
              (let [mine (get-in lines [line :t] -1) theirs (:t desc)]
                (if (> theirs mine)
                  (do
                    (when (>= mine 0)          ;; prefix agreement check
                      (let [a (row-at first-v line mine) b (row-at ov line mine)]
                        (when (and a b (not= (nth a 2) (nth b 2)))
                          (throw (ex-info "two rows at one position" {:pos [line mine] :a a :b b})))))
                    (let [rs (line-rows ov line (inc mine) theirs)
                          es (line-edges ov line (inc mine) theirs)]
                      [(reduce conj! t-rows rs)
                       (reduce conj! (or t-edges (transient (or (:edges first-v) (empty-set st cmp-edge)))) es)
                       (assoc lines line (merge (get lines line) desc))
                       (+ n (count rs))]))
                  [t-rows t-edges (update lines line #(or % desc)) n])))
            [t-rows t-edges lines n] (:lines ov)))
         [t-rows nil lines0 0] others)]
    {:rows t-rows :edges (or t-edges (some-> (:edges first-v) transient)) :lines lines :inserted n}))

(defn- write-commit!
  "Writes one commit on `branch`. opts: :parents (first = previous head or line parent),
   :new-line? :max-tx :ckpt? (forced). Returns the record."
  [st* branch {:keys [parents new-line? max-tx force-ckpt? source]}]
  (let [st @st*
        recs (:recs st)
        r ^Random (:rnd st)
        p1 (some-> (first parents) recs)
        inst (+ (:clock st) (.nextInt r 3))
        line (if new-line? (UUID/randomUUID) (:line p1))
        sq (if new-line? 0 (inc (:seq p1)))
        max-tx (or max-tx (+ (if p1 (:max-tx p1) 0) 1 (.nextInt r 3)))
        gap (if (or new-line? (nil? p1)) [] (gap-of p1))
        ckpt? (or force-ckpt? new-line? (> (count parents) 1) (nil? p1)
                  (>= (inc (count gap)) (:K st)))
        cid (UUID/randomUUID)
        rec {:id cid :parents (vec parents) :branch branch :line line :seq sq
             :gen (inc (reduce max 0 (map #(:gen (recs %) 0) parents)))
             :max-tx max-tx :inst inst :ckpt? ckpt? :gap (if ckpt? [] gap)}
        stats (:stats st)
        before @stats
        t0 (System/nanoTime)
        [roots lines inserted]
        (if-not ckpt?
          [(:roots p1) (::lines p1) 0]
          (let [pviews (mapv #(writer-view st %) parents)
                fv (first pviews)
                ;; a commit starting a line: its first parent's view, own line not yet in it
                {:keys [rows edges lines inserted]}
                (if fv
                  (materialize st fv (rest pviews))
                  {:rows (transient (empty-set st cmp-pos)) :edges nil :lines {} :inserted 0})
                rows (persistent! (conj! rows (row-of rec)))
                new-edges (for [p (rest parents) :let [pr (recs p)]]
                            [line sq (:line pr) (:seq pr)])
                edges (when (or edges (seq new-edges))
                        (persistent! (reduce conj! (or edges (transient (empty-set st cmp-edge))) new-edges)))
                lines (cond-> lines
                        new-line? (assoc line {:b branch :i (get-in st [:inc branch] 0)
                                               :p (when p1 [(:line p1) (:seq p1)])})
                        true (assoc-in [line :t] sq))
                old-lines (::lines p1)
                ;; the blob is rewritten only if something other than our own top changed
                same? (and p1 (not new-line?)
                           (= (eff-lines old-lines line sq) lines))
                lkey (if same? (:lines (:roots p1)) (put-lines! st lines))]
            [{:rows (store-set! st rows) :edges (store-set! st edges) :lines lkey}
             (if same? old-lines lines) inserted]))
        t1 (System/nanoTime)
        rec (assoc rec :roots roots)
        rec-bytes (put-rec! st rec)
        after @stats]
    (swap! st* (fn [s] (-> s
                           (assoc-in [:recs cid] (assoc rec ::lines lines))
                           (assoc-in [:heads branch] cid)
                           (update :fresh disj branch)
                           (assoc :clock inst)
                           (update :log conj {:cid cid :ckpt? ckpt? :merge? (> (count parents) 1)
                                              :rec-bytes rec-bytes :inserted inserted
                                              :ms (/ (- t1 t0) 1e6)
                                              :node-writes (- (:node-writes after 0) (:node-writes before 0))
                                              :node-bytes (- (:node-bytes after 0) (:node-bytes before 0))
                                              :lines-bytes (- (:lines-bytes after 0) (:lines-bytes before 0))}))))
    rec))

(defn commit! [st* branch]
  (let [st @st* head (get-in st [:heads branch])]
    (assert (contains? (:heads st) branch) (str "no branch " branch))
    (write-commit! st* branch {:parents (if head [head] []) :new-line? (contains? (:fresh st) branch)})))

(defn fork!
  "Create `branch` at commit `from` (any commit). The next commit on it starts a line."
  [st* branch from]
  (swap! st* (fn [s] (-> s (assoc-in [:heads branch] from) (update :fresh conj branch)
                         (update-in [:inc branch] (fnil inc -1))))))

(defn delete-branch! [st* branch] (swap! st* #(-> % (update :heads dissoc branch) (update :fresh disj branch))))

(defn merge!
  "Merge the heads (or commits) `others` into `branch`."
  [st* branch others]
  (let [st @st* head (get-in st [:heads branch])]
    (write-commit! st* branch {:parents (into [head] others) :new-line? (contains? (:fresh st) branch)})))

(defn reset-branch!
  "force-branch!: `branch` gets the value of commit `value`, with declared `parents`."
  [st* branch value parents]
  (let [st @st*]
    (write-commit! st* branch {:parents (vec parents) :new-line? true
                               :max-tx (:max-tx ((:recs st) value)) :source value})))

;; ---------------------------------------------------------------- cold reader

(defn open-view
  "Open the view of `cid` from the store. Returns [view round-trips]: the record, then
   its gap records and lines blob in one parallel batch. Index nodes are read lazily."
  [st cid]
  (let [store (:store st)
        rec (k/get store cid nil {:sync? true})
        ;; one parallel batch: the gap's records and the lines blob
        [lines & gap] (doall (pmap #(k/get store % nil {:sync? true})
                                   (cons (:lines (:roots rec)) (:gap rec))))]
    [(view-from st rec lines gap) 2]))

(defn clear-cache! [st] (locking (:cache st) (.clear ^LinkedHashMap (:cache st))))

;; ---------------------------------------------------------------- queries on views

(defn as-of
  "Last commit on the first-parent lineage of view `v` whose value at row index `i`
   (3 max-tx, 4 txInstant) is <= T. Returns the row or nil."
  [v i T]
  (let [cmp (cmp-key i)]
    (loop [line (:line v) bound (:seq v)]
      (let [g (when (= line (:line v))
                (some (fn [[_ row]] (when (<= (long (nth row i)) T) row))
                      (rsubseq (:gap-rows v) <= bound)))]
        (or g
            (let [hit (when-let [s (:rows v)]
                        (let [hi (-> [line Long/MAX_VALUE nil nil nil] (assoc i T))
                              lo (-> [line Long/MIN_VALUE nil nil nil] (assoc i Long/MIN_VALUE))]
                          (first (pss/rslice s hi lo cmp))))]
              (cond
                (and hit (<= (long (nth hit 1)) bound)) hit
                hit (row-at v line bound)
                :else (when-let [[pl ps] (get-in v [:lines line :p])]
                        (recur pl ps)))))))))

(defn commit-log
  "Rows on the first-parent chain from position a to position b (both inclusive,
   oldest first), or nil if a is not a first-parent ancestor of b in view `v`."
  [v [al as] [bl bs]]
  (loop [line bl hi bs acc ()]
    (if (= line al)
      (when (<= as hi) (apply concat (line-rows v line as hi) acc))
      (when-let [[pl ps] (get-in v [:lines line :p])]
        (recur pl ps (cons (line-rows v line 0 hi) acc))))))

(def ^:dynamic *no-edges*
  "true: merge base from rows and the lines map only, as the design is written."
  false)

(defn- closure-bounds
  "Per-line highest seq of the ancestry of position [l s] (inclusive), from the lines map
   and the merge edges of view `v`."
  [v l s]
  (loop [b {l s} work [[l -1 s]]]
    (if-let [[line lo hi] (peek work)]
      (let [work (pop work)
            ups (concat (when-let [p (get-in v [:lines line :p])] (when (= lo -1) [p]))
                        (when-not *no-edges*
                          (map (fn [e] [(nth e 2) (nth e 3)]) (line-edges v line (inc lo) hi))))
            [b work] (reduce (fn [[b work] [pl ps]]
                               (let [cur (get b pl -1)]
                                 (if (> ps cur) [(assoc b pl ps) (conj work [pl cur ps])] [b work])))
                             [b work] ups)]
        (recur b work))
      b)))

(defn merge-base
  "Best common ancestors of views v1 and v2, as a set of commit ids."
  [v1 v2]
  (let [common (into {} (keep (fn [[line d]] (let [t2 (top v2 line)]
                                               (when (>= t2 0) [line (min (:t d) t2)]))))
                     (:lines v1))
        cands (vec common)
        cl (into {} (map (fn [[yl ys :as y]] [y (closure-bounds v1 yl ys)])) cands)
        dominated? (fn [[xl xs :as x]]
                     (some (fn [y] (and (not= y x) (>= (get (cl y) xl -1) xs))) cands))]
    (set (for [c cands :when (not (dominated? c))] (nth (row-at v1 (first c) (second c)) 2)))))

(defn contains-commit? [v [line sq cid]]
  (= cid (some-> (row-at v line sq) (nth 2))))

;; ---------------------------------------------------------------- brute force (parent walk)

(defn anc [recs cid]
  (loop [seen (transient #{}) todo [cid]]
    (if-let [c (peek todo)]
      (if (contains? seen c) (recur seen (pop todo))
          (recur (conj! seen c) (into (pop todo) (:parents (recs c)))))
      (persistent! seen))))

(defn bf-as-of [recs head i T]
  (let [kk (if (= i 3) :max-tx :inst)]
    (loop [c head] (when c (let [r (recs c)] (if (<= (long (kk r)) T) c (recur (first (:parents r)))))))))

(defn bf-log [recs a b]
  (loop [c b acc ()] (cond (nil? c) nil (= c a) (cons c acc) :else (recur (first (:parents (recs c))) (cons c acc)))))

(defn bf-merge-base [recs h1 h2]
  (let [common (clojure.set/intersection (anc recs h1) (anc recs h2))
        dom (into #{} (mapcat #(:parents (recs %))) common)]
    (set (remove dom common))))

;; ---------------------------------------------------------------- random histories + check

(defn view-cids
  "Every commit id the view holds."
  [v]
  (into #{} (mapcat (fn [[line d]] (map #(nth % 2) (line-rows v line 0 (:t d))))) (:lines v)))

(defn random-history!
  "n operations on a fresh sim: commits, forks from any commit (delta commits included),
   merges (repeated, between branches that share lines), deletes + re-creation of a
   name, resets. Returns the sim atom."
  [label n {:keys [K bf seed] :or {K 4 bf 8 seed 1}}]
  (let [s (new-sim label {:K K :bf bf :seed seed}) r (Random. (+ 100 seed))
        names [:main :a :b :c :d]]
    (fork! s :main nil)
    (dotimes [_ 3] (commit! s :main))
    (dotimes [_ n]
      (let [st @s heads (:heads st) live (vec (keys heads))
            all (vec (keys (:recs st)))
            pick #(nth % (.nextInt r (count %)))
            x (.nextInt r 100)]
        (cond
          (< x 55) (commit! s (pick live))
          (< x 67) (let [b (pick names)]
                     (when-not (contains? heads b) (fork! s b (pick all))))
          (< x 85) (let [a (pick live) b (pick live)]
                     (when (and (not= a b) (get heads b))
                       (merge! s a [(get heads b)])))
          (< x 88) (let [a (pick live) b (pick live) c (pick live)]   ;; octopus
                     (when (and (not= a b) (not= a c) (not= b c) (get heads b) (get heads c))
                       (merge! s a [(get heads b) (get heads c)])))
          (< x 92) (let [b (pick live)] (when (not= b :main) (delete-branch! s b)))
          (< x 96) (let [b (pick live) h (get heads b)]
                     (when h (reset-branch! s b (pick all) (if (zero? (.nextInt r 2)) [h] [h (pick all)]))))
          :else (let [a (pick live) c (pick all)]                       ;; merge an arbitrary old commit
                  (when (get heads a) (merge! s a [c]))))))
    s))

(defn check!
  "Compare every query against the parent walk. Returns {:checked {...} :fails [...]}."
  [s {:keys [cold? n-q seed] :or {n-q 200 seed 7}}]
  (let [st @s recs (:recs st) r (Random. seed)
        all (vec (keys recs))
        pick #(nth % (.nextInt r (count %)))
        view (fn [cid] (if cold? (first (open-view st cid)) (writer-view st cid)))
        fails (atom []) cnt (atom {})
        chk (fn [kind ok? info] (swap! cnt update kind (fnil inc 0)) (when-not ok? (swap! fails conj (assoc info :kind kind))))]
    (when cold? (clear-cache! st))
    ;; 1. every view is exactly the ancestry
    (doseq [c all]
      (let [v (view c)] (chk :view (= (view-cids v) (anc recs c)) {:cid c})))
    (dotimes [_ n-q]
      (let [h (pick all) v (view h) hr (recs h)
            ;; as-of on both keys
            _ (doseq [i [3 4]]
                (let [kk (if (= i 3) :max-tx :inst)
                      T (+ -3 (.nextInt r (+ 6 (long (kk hr)))))
                      want (bf-as-of recs h i T) got (some-> (as-of v i T) (nth 2))]
                  (chk :as-of (= want got) {:h h :i i :T T :want want :got got})))
            ;; commit log between a first-parent ancestor and a random point after it
            fp (loop [c h acc []] (if c (recur (first (:parents (recs c))) (conj acc c)) acc))
            b (nth fp (.nextInt r (count fp)))
            a (nth fp (+ (.indexOf ^java.util.List fp b) (.nextInt r (- (count fp) (.indexOf ^java.util.List fp b)))))
            pos (fn [c] [(:line (recs c)) (:seq (recs c))])
            got (some->> (commit-log v (pos a) (pos b)) (map #(nth % 2)))
            _ (chk :log (= (bf-log recs a b) got) {:h h :a a :b b})
            ;; a non-ancestor gives nil
            z (pick all)
            _ (when-not (contains? (set fp) z)
                (chk :log-neg (nil? (commit-log v (pos z) (pos h))) {:h h :z z}))
            ;; merge base with a random commit
            h2 (pick all)
            want (bf-merge-base recs h h2) got (merge-base v (view h2))
            _ (chk :merge-base (= want got) {:h h :h2 h2 :want want :got got})
            ;; contains
            c (pick all) cr (recs c)
            _ (chk :contains (= (contains? (anc recs h) c) (contains-commit? v [(:line cr) (:seq cr) c])) {:h h :c c})]))
    {:checked @cnt :fails @fails :commits (count all)}))

(defn minimal-merge-edge-case
  "M0 M1 on main; F forks at M0 (F0); F1 = merge(F0, M1); M2 = merge(M1, F1).
   The merge base of main (M2) and F (F1) is F1."
  []
  (let [s (new-sim "min-edge" {:K 50 :bf 8})]
    (fork! s :main nil)
    (let [m0 (:id (commit! s :main)) m1 (:id (commit! s :main))]
      (fork! s :f m0)
      (commit! s :f)
      (let [f1 (:id (merge! s :f [m1])) m2 (:id (merge! s :main [f1]))
            st @s v1 (writer-view st m2) v2 (writer-view st f1)]
        {:want (bf-merge-base (:recs st) m2 f1) :f1 f1 :m1 m1
         :with-edges (merge-base v1 v2)
         :rows-only (binding [*no-edges* true] (merge-base v1 v2))}))))

(defn minimal-reset-tx-case
  "M0 M1 M2 on main; reset main to M0's value with parent M2 (R), then one commit (R1).
   max-tx 2 names M1 on the old line and R1 on the new one."
  []
  (let [s (new-sim "min-reset" {:K 50 :bf 8})]
    (fork! s :main nil)
    (let [m0 (commit! s :main) m1 (commit! s :main) m2 (commit! s :main)
          r (reset-branch! s :main (:id m0) [(:id m2)]) r1 (commit! s :main)
          st @s v (writer-view st (:id r1))]
      {:max-tx (mapv :max-tx [m0 m1 m2 r r1])
       :as-of-tx-of-m1 (get {(:id m0) :m0 (:id m1) :m1 (:id m2) :m2 (:id r) :r (:id r1) :r1}
                            (some-> (as-of v 3 (:max-tx m1)) (nth 2)))
       :walk-agrees (= (bf-as-of (:recs st) (:id r1) 3 (:max-tx m1)) (some-> (as-of v 3 (:max-tx m1)) (nth 2)))})))

;; ---------------------------------------------------------------- histories for measurement

(defn hist-single [label n opts]
  (let [s (new-sim label opts)]
    (fork! s :main nil)
    (dotimes [_ n] (commit! s :main))
    s))

(defn hist-branches
  "10k main commits; 100 branches forked at random points of main, 100 commits each;
   with merge? each branch is merged back into main's head after its commits."
  [label merge? {:keys [n-main n-br per-br] :or {n-main 10000 n-br 100 per-br 100} :as opts}]
  (let [s (new-sim label opts) r (Random. 11)]
    (fork! s :main nil)
    (let [main (vec (for [_ (range n-main)] (:id (commit! s :main))))]
      (doseq [i (range n-br)]
        (let [b (keyword (str "b" i))]
          (fork! s b (nth main (.nextInt r (count main))))
          (dotimes [_ per-br] (commit! s b))
          (when merge? (merge! s :main [(get-in @s [:heads b])])))))
    s))

(defn hist-pingpong
  "Two long-lived branches; each commit goes to a random one; every `every` commits
   one is merged into the other, alternating direction."
  [label n {:keys [every] :or {every 50} :as opts}]
  (let [s (new-sim label opts) r (Random. 13)]
    (fork! s :a nil)
    (commit! s :a)
    (fork! s :b (get-in @s [:heads :a]))
    (dotimes [i n]
      (commit! s (if (zero? (.nextInt r 2)) :a :b))
      (when (zero? (mod (inc i) every))
        (let [[into from] (if (even? (quot i every)) [:a :b] [:b :a])]
          (merge! s into [(get-in @s [:heads from])]))))
    s))

(defn record-overhead
  "Bytes the index fields (position, the three index roots) add to a stored record,
   over a sample of records: [avg-with avg-without]."
  [st n]
  (let [r (Random. 3) recs (vec (vals (:recs st))) store (:store st)
        sample (repeatedly n #(nth recs (.nextInt r (count recs))))
        sz (fn [v] (let [kk (UUID/randomUUID)]
                     (k/assoc store kk v {:sync? true})
                     (let [b (flen (:path st) kk)] (k/dissoc store kk {:sync? true}) b)))
        clean #(dissoc % ::lines)
        with (map #(sz (clean %)) sample)
        without (map #(sz (dissoc (clean %) :line :seq :roots :gen)) sample)
        with (map #(sz (dissoc (clean %) :gen)) sample)]
    [(double (/ (reduce + with) n)) (double (/ (reduce + without) n))]))

(defn summary [s]
  (let [st @s log (:log st) n (count log)
        cks (filter :ckpt? log) merges (filter :merge? log) plain-cks (remove :merge? cks)
        avg (fn [xs f] (if (seq xs) (/ (double (reduce + (map f xs))) (count xs)) 0.0))
        idx-bytes (fn [e] (+ (:node-bytes e) (:lines-bytes e)))
        [rw rwo] (record-overhead st 300)]
    {:commits n :checkpoints (count cks) :merges (count merges)
     :K (:K st) :bf (:bf st)
     :rec-bytes-avg (avg log :rec-bytes)
     :rec-index-fields-bytes (- rw rwo)
     :node-bytes-per-ckpt (avg cks idx-bytes)
     :node-writes-per-ckpt (avg cks :node-writes)
     :node-bytes-per-plain-ckpt (avg plain-cks idx-bytes)
     :node-writes-per-plain-ckpt (avg plain-cks :node-writes)
     :index-bytes-per-commit (+ (/ (double (reduce + (map idx-bytes log))) n) (- rw rwo))
     :merge {:n (count merges) :inserted (avg merges :inserted) :node-writes (avg merges :node-writes)
             :bytes (avg merges idx-bytes) :ms (avg merges :ms)
             :ms-max (reduce max 0 (map :ms merges))}
     :ckpt-ms (avg plain-cks :ms)}))

(defn drop-sim! [s] (del-tree! (io/file (:path @s))))

;; ---------------------------------------------------------------- cold reads

(defn- node-reads [st] (:node-reads @(:stats st) 0))
(defn- ms-since [t0] (/ (- (System/nanoTime) t0) 1e6))

(defn cold-as-of
  "As-of txInstant T on `head`'s lineage, cold: through the index and by a parent walk.
   Round trips: record, then gap records + lines blob as one batch, then each node read."
  [st head T]
  (clear-cache! st)
  (let [store (:store st)
        n0 (node-reads st) t0 (System/nanoTime)
        [v rt] (open-view st head)
        row (as-of v 4 T)
        t-idx (ms-since t0) nr (- (node-reads st) n0)
        t1 (System/nanoTime)
        [hit reads] (loop [c head n 0]
                      (if-not c [nil n]
                              (let [rec (k/get store c nil {:sync? true})]
                                (if (<= (long (:inst rec)) T) [c (inc n)] (recur (first (:parents rec)) (inc n))))))
        t-walk (ms-since t1)]
    (assert (= hit (some-> row (nth 2))) "as-of mismatch")
    {:idx-rt (+ rt nr) :idx-node-reads nr :idx-gap (count (:gap-rows v)) :idx-ms t-idx :walk-rt reads :walk-ms t-walk}))

(defn cold-log
  "Commit log from a to b (a first-parent ancestor of b): index vs walk."
  [st a b]
  (clear-cache! st)
  (let [store (:store st)
        n0 (node-reads st) t0 (System/nanoTime)
        [v rt] (open-view st b)
        ar (k/get store a nil {:sync? true})          ;; in the same batch as b's gap
        ids (mapv #(nth % 2) (commit-log v [(:line ar) (:seq ar)] [(:line v) (:seq v)]))
        t-idx (ms-since t0) nr (- (node-reads st) n0)
        t1 (System/nanoTime)
        walk (loop [c b acc ()] (let [rec (k/get store c nil {:sync? true}) acc (cons c acc)]
                                  (if (= c a) (vec acc) (recur (first (:parents rec)) acc))))
        t-walk (ms-since t1)]
    (assert (= ids walk) "log mismatch")
    {:n (count ids) :idx-rt (+ rt nr) :idx-node-reads nr :idx-ms t-idx :walk-rt (count walk) :walk-ms t-walk}))

(defn cold-merge-base
  "Merge base of two commits: index (both views opened in one batch) vs a generation-
   ordered paint walk, counted until the first commit reached from both sides (a lower
   bound on what the walk reads)."
  [st h1 h2]
  (clear-cache! st)
  (let [store (:store st)
        n0 (node-reads st) t0 (System/nanoTime)
        [v1 _] (open-view st h1) [v2 _] (open-view st h2)
        mb (merge-base v1 v2)
        t-idx (ms-since t0) nr (- (node-reads st) n0)
        t1 (System/nanoTime)
        rd (fn [c] (k/get store c nil {:sync? true}))
        [first-common reads]
        (loop [q (sorted-set-by #(compare [(:gen %2) (str (:id %2))] [(:gen %1) (str (:id %1))]) (rd h1) (rd h2))
               paint {h1 #{1} h2 (conj (if (= h1 h2) #{1} #{}) 2)} n 2]
          (let [top (first q) q (disj q top) p (paint (:id top))]
            (if (= p #{1 2}) [(:id top) n]
                (let [[q paint n] (reduce (fn [[q paint n] pc]
                                            (let [old (paint pc)]
                                              (if old [q (update paint pc into p) n]
                                                  [(conj q (rd pc)) (assoc paint pc p) (inc n)])))
                                          [q paint n] (:parents top))]
                  (recur q paint n)))))
        t-walk (ms-since t1)]
    (assert (contains? mb first-common) "merge-base mismatch")
    {:idx-rt (+ 2 nr) :idx-node-reads nr :idx-ms t-idx :walk-rt reads :walk-ms t-walk}))

;; ---------------------------------------------------------------- driver

(defn- med [xs] (let [v (vec (sort xs))] (when (seq v) (nth v (quot (count v) 2)))))
(defn- medians [rs] (into {} (for [kk (keys (first rs))] [kk (med (map kk rs))])))

(defn first-parent-chain [recs h]
  (loop [c h acc []] (if c (recur (first (:parents (recs c))) (conj acc c)) acc)))

(defn cold-suite
  "Median cold costs on `head`: as-of at random points, logs of 100 and 1000 commits."
  [s head nq]
  (let [st @s recs (:recs st) r (Random. 21)
        fp (first-parent-chain recs head)
        n (count fp)
        asof (vec (for [_ (range nq)]
                    (let [c (nth fp (.nextInt r n))] (cold-as-of st head (:inst (recs c))))))
        logs (fn [len] (vec (for [_ (range (max 3 (quot nq 2)))
                                  :let [i (.nextInt r (- n len))]]
                              (cold-log st (nth fp (+ i len -1)) (nth fp i)))))]
    {:as-of (medians asof) :log100 (medians (logs 100)) :log1000 (when (> n 2000) (medians (logs 1000)))}))

(defn merge-sweep
  "Main of n-main commits; a branch forked at its head, n commits on it, main advances 10,
   merge the branch into main. Per n: the merge's log entry."
  [ns opts]
  (vec (for [n ns]
         (let [s (new-sim (str "sweep-" n) opts)]
           (fork! s :main nil)
           (dotimes [_ 2000] (commit! s :main))
           (fork! s :br (get-in @s [:heads :main]))
           (dotimes [_ n] (commit! s :br))
           (dotimes [_ 10] (commit! s :main))
           (merge! s :main [(get-in @s [:heads :br])])
           (let [e (last (:log @s))] (drop-sim! s)
                (assoc (select-keys e [:inserted :node-writes :node-bytes :lines-bytes :ms]) :lacks n))))))

(defn run-all! [out]
  (let [w (fn [x] (spit out (str (pr-str x) "\n") :append true))]
    (doseq [K [10 50 200 1000]]
      (doseq [[nm mk] [["single-10k" #(hist-single "m" 10000 %)]
                       ["single-100k" #(hist-single "m" 100000 %)]
                       ["branches" #(hist-branches "m" false %)]
                       ["branches-merged" #(hist-branches "m" true %)]
                       ["pingpong-10k" #(hist-pingpong "m" 10000 %)]]]
        (let [t0 (System/nanoTime) s (mk {:K K :bf 512}) secs (/ (- (System/nanoTime) t0) 1e9)
              sm (assoc (summary s) :hist nm :build-secs secs)
              cold (case nm
                     "single-100k" (cold-suite s (get-in @s [:heads :main]) 15)
                     "branches" (let [st @s r (Random. 5) hs (vec (vals (:heads st)))
                                      pick #(nth hs (.nextInt r (count hs)))]
                                  {:branch-as-of (cold-suite s (get-in st [:heads :b17]) 9)
                                   :merge-base (medians (for [_ (range 9)] (cold-merge-base st (pick) (pick))))})
                     "pingpong-10k" (let [st @s]
                                      {:merge-base (medians [(cold-merge-base st (get-in st [:heads :a]) (get-in st [:heads :b]))])
                                       :as-of (cold-suite s (get-in st [:heads :a]) 9)})
                     nil)]
          (w (cond-> sm cold (assoc :cold cold)))
          (drop-sim! s))))
    (w {:merge-sweep (merge-sweep [10 100 1000 10000] {:K 50 :bf 512})})
    (doseq [bf [64 128]]
      (let [s (hist-single "m" 10000 {:K 50 :bf bf})] (w (assoc (summary s) :hist "single-10k")) (drop-sim! s)))
    (w :done)))

;; ---------------------------------------------------------------- 0.8 comparison
;; A 0.8 database (plain copy-on-write store, zstd, :keep-history? true), 200k datoms,
;; then n one-datom transactions. Cold (fresh connection): d/as-of T + one entity's
;; datoms, against opening the commit at T (dv/commit-as-db) + the same datoms.

(defn compare-08 [n-txs n-q]
  (let [m-make (requiring-resolve 'benchmark.commit-anatomy/make)
        seed! (requiring-resolve 'benchmark.commit-anatomy/seed!)
        upd (requiring-resolve 'benchmark.commit-anatomy/update-datom)
        store-cfg (requiring-resolve 'benchmark.tail-replay/store-cfg)
        transact (requiring-resolve 'datahike.api/transact)
        connect (requiring-resolve 'datahike.api/connect)
        release (requiring-resolve 'datahike.api/release)
        as-of (requiring-resolve 'datahike.api/as-of)
        datoms (requiring-resolve 'datahike.api/datoms)
        commit-as-db (requiring-resolve 'datahike.versioning/commit-as-db)
        h (m-make "ci-08" {:store (store-cfg "ci-08")})
        r (Random. 5)
        _ (seed! h 40000 2000)
        txs (vec (for [_ (range n-txs)]
                   (let [ra (transact (:conn h) [(upd r 40000)])
                         d (first (remove #(= :db/txInstant (:a %)) (:tx-data ra)))
                         inst (some #(when (= :db/txInstant (:a %)) (:v %)) (:tx-data ra))]
                     {:cid (get-in ra [:db-after :meta :datahike/commit-id]) :e (:e d) :inst inst})))
        _ (release (:conn h))
        reads (fn [db] (:reads @(:stats (._storage ^PersistentSortedSet (:eavt db)))))
        ms (fn [t0] (/ (- (System/nanoTime) t0) 1e6))
        one (fn [{:keys [cid e inst]}]
              (let [conn (connect (:cfg h)) db @conn r0 (reads db)
                    t0 (System/nanoTime)
                    a (vec (datoms (as-of db inst) :eavt e))
                    t-asof (ms t0) r-asof (- (reads db) r0)]
                (release conn)
                (let [conn (connect (:cfg h)) db @conn r0 (reads db)
                      t0 (System/nanoTime)
                      cdb (commit-as-db (:store db) cid)
                      b (vec (datoms cdb :eavt e))
                      t-c (ms t0) r-c (- (reads cdb) r0)]
                  (release conn)
                  (assert (= (map (juxt :e :a :v) a) (map (juxt :e :a :v) b)) "different answers")
                  {:asof-08-reads r-asof :asof-08-ms t-asof :commit-reads r-c :commit-ms t-c})))
        _ (dotimes [_ 3] (one (nth txs (.nextInt r n-txs))))
        runs (vec (for [_ (range n-q)] (one (nth txs (.nextInt r n-txs)))))]
    (del-tree! (io/file (:path h)))
    (assoc (medians runs) :n-txs n-txs :store-dir (:path h))))
