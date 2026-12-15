(ns ^:no-doc datahike.migrate.graph
  "The pure half of the commit-graph export: what the graph IS, given the
   commit records the exporter read, and how it divides into lines. No IO;
   `datahike.migrate` reads the store and runs the consistency checks, this
   namespace only decides.

   See doc/migration.md, \"Exporting branches\", and the 0.9 format design
   note, section 3.3, which this implements.

   ## Vocabulary

     commit   `{:id uuid :parents-raw [..] :max-tx n}`, as read from the store.
              0.8 stores parents as a SET: the order a dump records is decided
              by the exporter, never read.
     edge     a parent that names a commit the export holds. A keyword parent
              (`force-branch!` stores what it is given) names no fixed commit
              and is DROPPED; a parent whose record is gone is MISSING; an edge
              that closes a cycle is CUT. All three are reported.
     line     a run of commits in which each has one child and continues the
              one before it. Lines end at fork points, at the parents of a
              merge, at roots (heads, pins) and wherever the point-read
              continuity check fails. A merge, and a commit with no parents,
              always starts a line.")

(def format-version
  "The dump format version a graph dump's top-level manifest carries under
   `:datahike.migrate/format-version`. A snapshot dump is version 1; a reader
   that knows only version 1 refuses a graph dump as newer than it
   understands, which is the failure wanted. Each line of a graph dump is a
   version-1 snapshot dump of its own."
  2)

(def kind
  "`:datahike.migrate/dump-kind` of a graph dump's top-level manifest."
  :commit-graph)

(defn- order-key [commits id]
  [(long (or (:max-tx (get commits id)) 0)) (str id)])

(defn- by-order [commits]
  (fn [a b] (compare (order-key commits a) (order-key commits b))))

(defn resolve-edges
  "Split each commit's raw parents into edges, dropped keywords and missing
   commits. Returns `{:parents {id [parent-id ..]} :dropped [..] :missing [..]}`,
   edges in a stable order (by `max-tx`, then id)."
  [commits]
  (reduce
   (fn [acc id]
     (let [raw (:parents-raw (get commits id))
           kws (filter keyword? raw)
           ids (remove keyword? raw)
           present (filter #(contains? commits %) ids)
           absent (remove #(contains? commits %) ids)]
       (-> acc
           (assoc-in [:parents id] (vec (sort (by-order commits) present)))
           (update :dropped into (map (fn [k] {:commit id :parent k}) (sort kws)))
           (update :missing into (map (fn [p] {:commit id :parent p}) (sort-by str absent))))))
   {:parents {} :dropped [] :missing []}
   (sort (by-order commits) (keys commits))))

(defn topo-order
  "Parents before children, ties broken by `max-tx` then id, so the order is a
   function of the graph alone. A cycle cannot arise from content-addressed
   commit ids, but a damaged store is not obliged to respect that: when no
   commit is ready, the smallest remaining one has its edges to remaining
   parents CUT. Returns `{:order [id ..] :parents {..} :cycles [..]}` with the
   cut edges removed from `:parents`."
  [commits parents]
  (let [cmp (by-order commits)
        children (reduce (fn [m [c ps]] (reduce #(update %1 %2 (fnil conj []) c) m ps))
                         {} parents)]
    (loop [pending (into {} (map (fn [[c ps]] [c (count ps)])) parents)
           ready (into (sorted-set-by cmp) (keep (fn [[c n]] (when (zero? (long n)) c))) pending)
           order []
           parents parents
           cycles []]
      (cond
        (seq ready)
        (let [c (first ready)
              [pending ready] (reduce (fn [[p r] ch]
                                        ;; an edge a cycle cut no longer counts
                                        (if (and (contains? p ch)
                                                 (some #{c} (get parents ch)))
                                          (let [n (dec (long (get p ch)))]
                                            [(assoc p ch n) (if (zero? n) (conj r ch) r)])
                                          [p r]))
                                      [(dissoc pending c) (disj ready c)]
                                      (get children c))]
          (recur pending ready (conj order c) parents cycles))

        (seq pending)
        (let [c (first (sort cmp (keys pending)))
              emitted (set order)
              cut (remove emitted (get parents c))]
          ;; The cut parents stay pending: each loses the child edge it had,
          ;; which is what the count of the CHILD tracks, so only c changes.
          (recur (assoc pending c 0)
                 (conj ready c)
                 order
                 (assoc parents c (vec (filter emitted (get parents c))))
                 (into cycles (map (fn [p] {:commit c :parent p}) cut))))

        :else {:order order :parents parents :cycles cycles}))))

(defn children-of
  "`{id [child-id ..]}` from `{id [parent-id ..]}`."
  [parents]
  (reduce (fn [m [c ps]] (reduce #(update %1 %2 (fnil conj []) c) m ps)) {} parents))

(defn- structural-end?
  "Whether `p` ends its line for a reason the graph alone shows: it is a
   root, the creation commit, a fork point or a merge, or its child is a
   merge. A merge is thus a line of its own: its first parent is chosen by the
   check against the merge's own snapshot, never against a later commit's,
   where a purge could rule the real first parent out and leave an ancestor
   standing."
  [p parents children roots]
  (or (contains? roots p)
      (empty? (get parents p))
      (> (count (get parents p)) 1)
      (not= 1 (count (get children p)))
      (not= 1 (count (get parents (first (get children p)))))))

(defn continuity-pairs
  "The `[parent child]` pairs that would continue one line unless the
   point-read continuity check says otherwise: the only pairs it is run on."
  [order parents children roots]
  (vec (for [p order
             :when (not (structural-end? p parents children roots))]
         [p (first (get children p))])))

(defn form-lines
  "Lines in topological order of their first commit: a vector of vectors of
   commit ids. `broken` is the set of `[parent child]` pairs that failed the
   point-read continuity check."
  [order parents children roots broken]
  (let [ends? (fn [p] (or (structural-end? p parents children roots)
                          (contains? broken [p (first (get children p))])))]
    (loop [cs (seq order), lines [], line-of {}]
      (if-let [c (first cs)]
        (let [ps (get parents c)
              p (when (= 1 (count ps)) (first ps))]
          (if (and p (not (ends? p)))
            (let [i (get line-of p)]
              (recur (next cs) (update lines i conj c) (assoc line-of c i)))
            (recur (next cs) (conj lines [c]) (assoc line-of c (count lines)))))
        lines))))

(defn choose-first-parent
  "Among the candidates that passed the consistency check, the first parent:
   the one with the larger `max-tx`. Returns `{:first id}`, or
   `{:ambiguous [id ..]}` when several share the largest, or nil when none
   passed."
  [commits passing]
  (when (seq passing)
    (let [top (long (apply max (map #(:max-tx (get commits %)) passing)))
          at-top (sort-by str (filter #(= top (long (:max-tx (get commits %)))) passing))]
      (if (= 1 (count at-top))
        {:first (first at-top)}
        {:ambiguous (vec at-top)}))))

(defn ordered-parents
  "A commit's parents as the dump records them: `first` first, the others by
   `max-tx` descending, then id. With no first parent (a reset) all of them in
   that order."
  [commits parents first]
  (let [others (sort-by (fn [p] [(- (long (:max-tx (get commits p)))) (str p)])
                        (remove #(= first %) parents))]
    (vec (if first (cons first others) others))))

(defn commit-ranges
  "`[[low high] ..]` per commit of a segment replayed from a start at
   `start-max-tx`: commit i adds the transactions `low < t <= high`."
  [commits ids start-max-tx]
  (loop [ids (seq ids), low (long start-max-tx), out []]
    (if-let [c (first ids)]
      (let [high (long (:max-tx (get commits c)))]
        (recur (next ids) high (conj out [low high])))
      out)))

(defn commit-index-for-t
  "The index of the commit in `highs` (each commit's `max-tx`, ascending) that
   added transaction `t`: the first whose `max-tx` is at least `t`."
  [highs t]
  (loop [lo 0, hi (dec (count highs))]
    (if (< lo hi)
      (let [mid (quot (+ lo hi) 2)]
        (if (>= (long (nth highs mid)) (long t))
          (recur lo mid)
          (recur (inc mid) hi)))
      lo)))

(defn temp-branch
  "The working branch the replay uses for a chain no source branch names. The
   import passes a `nonce` that makes it its own (see `assign-branches`)."
  ([i] (keyword "datahike.import" (str "line-" i)))
  ([i nonce] (keyword "datahike.import" (str "line-" i "-" nonce))))

(defn assign-branches
  "Which branch each line of a graph dump is replayed on.

   A branch's chain is the lines met walking back from its head along first
   parents (a line's `:start`), until a line already assigned, a reset or a
   root. `:db` goes first, so its chain reaches its root and it is replayed on
   the target's own `:db`; then the other heads by name, then the pins by id,
   then every line still unassigned, last line first, on a temporary branch.
   Within a chain the lines keep the dump's order, which is topological.

   `temp-of` names the temporary branch of a line (`temp-branch` by default).

   Returns `{:assign {line branch} :temp [branch ..]}`."
  ([manifest] (assign-branches manifest temp-branch))
  ([{:keys [heads roots lines]} temp-of]
   (let [end-of (into {} (map (fn [l] [(peek (:commits l)) (:line l)])) lines)
         by-line (into {} (map (fn [l] [(:line l) l])) lines)
         walk (fn [assign root w]
                (loop [assign assign, l (get end-of root)]
                  (if (and l (not (contains? assign l)))
                    (let [line (get by-line l)]
                      (recur (assoc assign l w)
                             (when (= :replay (:kind line)) (get end-of (:start line)))))
                    assign)))
         named (concat (when (contains? heads :db) [[:db (get heads :db)]])
                       (sort-by (comp str key) (dissoc heads :db)))
         assign (reduce (fn [a [b cid]] (walk a cid b)) {} named)
         [assign temp] (reduce (fn [[a temp] {:keys [commit]}]
                                 (if (contains? a (get end-of commit))
                                   [a temp]
                                   (let [w (temp-of (get end-of commit))]
                                     [(walk a commit w) (conj temp w)])))
                               [assign []]
                               (sort-by (comp str :id) roots))
         [assign temp] (reduce (fn [[a temp] l]
                                 (if (contains? a (:line l))
                                   [a temp]
                                   (let [w (temp-of (:line l))]
                                     [(walk a (peek (:commits l)) w) (conj temp w)])))
                               [assign temp]
                               (reverse lines))]
     {:assign assign :temp temp})))
