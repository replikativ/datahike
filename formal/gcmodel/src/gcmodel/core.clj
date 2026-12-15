(ns gcmodel.core
  "Executable model of the incremental GC contract
  (doc/design/gc-incremental-contract.md).

  A world of immutable objects, mutable keys with revisions, writers, root
  operations, collectors and the owner of an external store, at the
  granularity of single storage operations. `explore` enumerates every
  interleaving up to a clock bound and checks after every step that

  - no object reachable from a retained root is deleted or has a delete
    pending (the batch invariant I(B)), and
  - no commit loses ancestry its parent promised.

  Each contract rule has a switch in `:rules`, so a counterexample found with a
  rule off and absent with it on shows what the rule prevents. `explore` also
  reports which actors managed to publish, so a scenario can require that the
  full rules still let legitimate operations through.")

;; ---------------------------------------------------------------------------
;; World

(defn- fresh-rev [w] [(update w :next-rev inc) (:next-rev w)])
(defn- fresh-id [w] [(update w :next-id inc) (keyword (str "o" (:next-id w)))])

(defn- rule [w k] (get-in w [:rules k]))
(defn- param [w k] (get-in w [:params k]))

(defn- lclock
  "Actor `aid`'s clock: the global clock plus its offset. An offset is a number
  or `:behind` / `:ahead` (minus or plus the skew bound `S`). Collectors run at
  offset 0 in every scenario, so `S` bounds each actor's difference from the
  collectors' clock, as the contract's assumption does; two writers may
  differ by 2S, which no rule depends on. Every stamp an
  actor writes and every age it judges is on its own clock; `:checked-at`,
  which bounds delivery, is on the global clock."
  [w aid]
  (let [o (get-in w [:actors aid :off] 0)]
    (+ (:clock w) (case o :behind (- (param w :S)) :ahead (param w :S) o))))

(defn- put-obj
  "Write an immutable object, stamped with the writer's clock (as Konserve
  stamps a write with the writing process's clock). `parents` maps each parent
  commit to the mode its edge is walked in. Only external objects carry a write
  revision (the owner compares it with capture instants); minting one for
  every object would only multiply equivalent states."
  [w id {:keys [refs parents ext commit by]}]
  (let [[w r] (if ext (fresh-rev w) [w nil])]
    (assoc-in w [:objs id] (cond-> {:born (if by (lclock w by) (:clock w))
                                    :refs (set refs) :parents (or parents {})}
                             ext (assoc :ext true :wrev r)
                             commit (assoc :commit true)))))

(defn- later
  "The later of two cutoffs; nil is no cutoff."
  [a b] (cond (nil? a) b (nil? b) a :else (max a b)))

(defn- edge-mode [v] (if (vector? v) (first v) v))
(defn- edge-floor [v] (when (vector? v) (second v)))

(declare reach-visits)

(defn reach
  "Ids reachable from `seeds`, each [id mode] or [id mode cutoff] (the
  seed's own window; `h` otherwise, nil: no cutoff). Children and pointers
  are followed in snapshot mode. Parent edges are followed only from an
  ancestry-mode visit to a commit born at or after the visit's cutoff: a
  commit inside the window keeps each immediate parent. A parent edge is
  `mode` or `[mode floor]`; walking it raises the cutoff to its floor, so a
  window never widens through an edge (contract section 1a). Ids of deleted
  objects are included, so a caller can see that something reachable is
  gone.

  0.9 commit records (design note 7.3) add two edge kinds: `:delta`, the
  nodes the record's own delta names, followed on every visit, and `:gap`,
  the records of the commits since its checkpoint, each visited in `:delta`
  mode (the record and the nodes its delta names, not its own descriptor:
  note 8.2). `opts` `{:gap-window true}` instead follows gap edges only where
  parent edges are followed (the alternative reading of 8.2)."
  ([objs seeds] (reach objs seeds nil))
  ([objs seeds h] (reach objs seeds h nil))
  ([objs seeds h opts] (into #{} (map first) (reach-visits objs seeds h opts))))

(defn reach-visits
  "The visits of `reach`: each [id mode cutoff]."
  ([objs seeds h] (reach-visits objs seeds h nil))
  ([objs seeds h {:keys [gap-window]}]
   (loop [todo (mapv (fn [[x m c :as s]] [x m (if (= 3 (count s)) c h)]) seeds) seen #{}]
     (if-let [[[x m c :as s] & more] (seq todo)]
       (if (seen s)
         (recur (vec more) seen)
         (let [o (get objs x)
               full? (not= m :delta)
               expand? (and (= m :ancestry)
                            (or (nil? c) (nil? (:born o)) (>= (:born o) c)))]
           (recur (cond-> (vec more)
                    full? (into (for [r (:refs o)] [r :snapshot nil]))
                    (:delta o) (into (for [r (:delta o)] [r :snapshot nil]))
                    (and (:gap o) full? (or (not gap-window) expand?))
                    (into (for [g (:gap o)] [g :delta nil]))
                    expand? (into (for [[p v] (:parents o)
                                        :let [pm (edge-mode v)]]
                                    [p pm (when (= pm :ancestry) (later c (edge-floor v)))])))
                  (conj seen s))))
       seen))))

(defn- root-retained?
  "A registry entry retains its targets. With leases by presence (the contract)
  only reaping the entry ends retention; otherwise an expired entry stops
  retaining at once and a renewal makes it retain again."
  [w {:keys [expires]}]
  (or (rule w :lease-by-presence) (nil? expires) (> expires (:clock w))))

(defn- hwm [w] (get-in w [:hwm :val]))

(defn- cutoff-of
  "The durable retention cutoff of branch `b`: its own mark when it has a
  window (`:windows` parameter, a span or `:forever`), the default mark
  otherwise."
  [w b]
  (if (contains? (param w :windows) b)
    (get-in w [:hwm :by b] -100)
    (hwm w)))

(defn- head-cutoff
  "The cutoff a head is walked under: its branch's, raised to the floor the
  head was introduced with."
  [w b]
  (later (cutoff-of w b) (get-in w [:heads b :floor])))

;; 0.9 heads (design note 7.2): a head is a copy of its branch's latest commit
;; record, `:desc`, plus branch fields: `:commit` (nil with commit records
;; off), `:retired` {id {:kind :tree|:record :at stamp}} (8.2) and `:off`.
;; A walk visits it as the virtual object [:head b]; it never exists in
;; `:objs` and is never deleted (class III).

(defn- v09? [h] (contains? h :desc))

(defn- head-obj
  "The virtual object of a 0.9 head. With `own?` (`:head-names-record`) it
  also names its own commit record, which the copy does not need to open."
  [{:keys [desc commit]} own?]
  (cond-> desc (and own? commit) (update :refs conj commit)))

(defn- view
  "`objs` plus the virtual object of every 0.9 head in `heads` {b head}."
  [objs heads own?]
  (reduce-kv (fn [o b h] (if (:desc h) (assoc o [:head b] (head-obj h own?)) o)) objs heads))

(defn retained-seeds [w]
  (concat
   (for [b (get-in w [:branches :val])
         :let [{:keys [commit mode desc]} (get-in w [:heads b])]
         :when (or commit desc)]
     [(if desc [:head b] commit) mode (head-cutoff w b)])
   (for [[_ e] (get-in w [:roots :val])
         :when (root-retained? w e)
         t (:targets e)]
     [t (:mode e) (later (hwm w) (:floor e))])))

(defn live
  "Retained now, under the durable retention cutoff. The oracle's replay
  closure: a head does not need its own record, and a gap record is needed
  whatever the window (design note 7.3, 9)."
  [w] (reach (view (:objs w) (:heads w) false) (retained-seeds w) (hwm w)))

(defn- reader-lost
  "Property (b): a reader that read a head at `at` can fetch everything it
  needs to open it while the guarantee `:G` lasts."
  [w]
  (some (fn [[rid {:keys [at need]}]]
          (when (<= (- (:clock w) at) (param w :G))
            (some (fn [id] (when-not (contains? (:objs w) id) [:reader-lost rid id])) need)))
        (:readers w)))

(defn violation
  "What is wrong in `w`, or nil: a reachable object that is deleted or has a
  delete pending, a commit that dropped its parent's ancestry, a deleted
  commit record written again, or a reader inside its guarantee that cannot
  finish opening its head."
  [w]
  (or (:semantic w)
      (let [lv (live w)]
        (or (some (fn [id] (when-not (or (vector? id) (contains? (:objs w) id)) [:deleted id])) lv)
            (some (fn [id] (when (lv id) [:pending id])) (:inflight w))))
      (reader-lost w)))

;; ---------------------------------------------------------------------------
;; Actors. Each step is one storage operation; `step` returns the new world or
;; nil when the actor cannot take that step now (it waits).

(defn- done [w aid] (update w :actors dissoc aid))
(defn- published [w aid] (update w :published conj aid))
(defn- goto [w aid pc & {:as locals}]
  (-> w (assoc-in [:actors aid :pc] pc)
      (update-in [:actors aid :locals] merge locals)))

(defn- stronger [a b] (if (or (= a :ancestry) (= b :ancestry)) :ancestry :snapshot))
(defn- weaker [a b] (if (and (= a :ancestry) (= b :ancestry)) :ancestry :snapshot))

(defn- join-edge
  "Two edges to the same parent: the stronger mode; between equal modes the
  earlier floor, which retains more."
  [a b]
  (let [ma (edge-mode a) mb (edge-mode b)]
    (cond (not= ma mb) (if (= ma :ancestry) a b)
          (and (nil? (edge-floor a)) (nil? (edge-floor b))) ma
          :else [ma (if (or (nil? (edge-floor a)) (nil? (edge-floor b)))
                      nil
                      (min (edge-floor a) (edge-floor b)))])))

(defn- edge [mode floor] (if floor [mode floor] mode))

(defn- join-parents
  "Two edges to the same parent combine to the stronger mode. Without
  `:parent-join` the later edge overwrites the earlier."
  [w a b]
  (if (rule w :parent-join) (merge-with join-edge a b) (merge a b)))

;; The control record: intents {aid stamp}, an arm with its stamp, and a
;; revision. A stamp is on its writer's clock; actor `judge` treats it as
;; expired after W + D + S on its own clock (W + D without `:skew-margin`).
(defn- expired? [w judge stamp]
  (> (- (lclock w judge) stamp)
     (+ (param w :W) (param w :D) (if (rule w :skew-margin) (param w :S) 0))))

(defn- arm-free?
  "Is the control record unarmed for `aid`: no arm, or (with `:arm-takeover`)
  an arm that expired, as a crashed or paused collector's does."
  [w aid]
  (let [{:keys [armed armed-at]} (:control w)]
    (or (nil? armed)
        (and (rule w :arm-takeover) (expired? w aid armed-at)))))

(defn- register-intent
  "Root operations take an intent on the control record, which fails while a
  collector is armed (the operation retries later). An expired arm is taken
  over: the intent's write clears it."
  [w aid next-pc]
  (when (arm-free? w aid)
    (let [[w r] (fresh-rev w)]
      (-> w (assoc-in [:control :intents aid] (lclock w aid))
          (assoc-in [:control :armed] nil)
          (assoc-in [:control :armed-at] nil)
          (assoc-in [:control :rev] r)
          (goto aid next-pc :t-intent (lclock w aid))))))

(defn- clear-intent [w aid]
  (if (contains? (get-in w [:control :intents]) aid)
    (let [[w r] (fresh-rev w)]
      (-> w (update-in [:control :intents] dissoc aid)
          (assoc-in [:control :rev] r)
          (done aid)))
    (done w aid)))

(defn- finish [w aid root-op?] (if root-op? (clear-intent w aid) (done w aid)))

(defn- window-ok?
  "The window check before a publication, on the actor's own clock. A root
  operation's window starts at its intent with `:window-from-intent`,
  otherwise at its first staged write."
  [w aid {:keys [t-intent t0]}]
  (or (not (rule w :window))
      (<= (- (lclock w aid) (if (and t-intent (rule w :window-from-intent)) t-intent t0))
          (param w :W))))

(defn- head-source
  "The head of branch `b` if it is registered, as [commit mode], in one read.
  Used by forks and registry entries; the writer's merge models the read in
  separate steps."
  [w b]
  (when (contains? (get-in w [:branches :val]) b)
    (let [{:keys [commit mode]} (get-in w [:heads b])]
      (when commit [commit mode (head-cutoff w b)]))))

(defn- rec-desc
  "A head's copy of commit record `o`, nil when the record is gone."
  [o] (when o (select-keys o [:refs :roots :meta :delta :gap :parents :born :cp])))

(defn- floor-if [w f] (when (rule w :edge-floor) f))

(defn- earliest
  "The earliest of some cutoffs; nil (no cutoff) is earliest."
  [cs] (if (some nil? cs) nil (apply min cs)))

(defn- covered
  "The edge-introduction check for a bare commit id given as a parent: the
  walk from the retained roots must visit `x` in ancestry mode. Returns
  `[:ok floor]`, the effective cutoff of that visit (the earliest, when
  several roots witness it), or nil when not covered. The new edge carries
  that floor, so it reaches exactly what the witnessing visit reaches.
  Without `:target-cutoff` the floor is the default mark instead; without
  `:same-mode`, any visit of `x` suffices."
  [w x]
  (let [visits (reach-visits (view (:objs w) (:heads w) (rule w :head-names-record))
                             (retained-seeds w) (hwm w) {:gap-window (false? (rule w :gap-replay))})
        anc (for [[y m c] visits :when (and (= y x) (= m :ancestry))] c)]
    (cond
      (not (rule w :same-mode)) (when (some #(= x (first %)) visits) [:ok (hwm w)])
      (empty? anc) nil
      (rule w :target-cutoff) [:ok (earliest anc)]
      :else [:ok (hwm w)])))

(defmulti step (fn [w aid] (get-in w [:actors aid :type])))

;; A commit on `:branch`. `:extra` names commits by bare id as additional
;; parents; `:merge-from` names a branch whose head becomes a parent (a handle).
(defmethod step :writer [w aid]
  (let [{:keys [pc locals branch extra merge-from]} (get-in w [:actors aid])
        root-op? (and (or (seq extra) merge-from) (rule w :root-ops))]
    (case pc
      :start (if root-op? (register-intent w aid :read-head) (goto w aid :read-head))
      :read-head (let [{:keys [commit rev mode floor]} (get-in w [:heads branch])
                       ;; the base edge keeps the floor its head was introduced with
                       mode (edge mode (when (rule w :floor-on-base) floor))]
                   (cond (nil? commit) (finish w aid root-op?)
                         merge-from (goto w aid :src-head :base commit :rev rev :mode mode)
                         (seq extra) (goto w aid :validate :base commit :rev rev :mode mode)
                         :else (goto w aid :write-node :base commit :rev rev :mode mode)))
      ;; A handle is read in three storage reads: the head (with its revision),
      ;; the branch list, and with `:coherent-source` the head's revision again.
      :src-head (let [{:keys [commit rev mode floor]} (get-in w [:heads merge-from])]
                  (if commit
                    (goto w aid :src-list :src [commit mode] :src-rev rev :src-floor floor)
                    (finish w aid root-op?)))
      :src-list (cond (not (contains? (get-in w [:branches :val]) merge-from)) (finish w aid root-op?)
                      (rule w :coherent-source) (goto w aid :src-recheck)
                      :else (goto w aid :src-ok))
      :src-recheck (if (= (:src-rev locals) (get-in w [:heads merge-from :rev]))
                     (goto w aid :src-ok)
                     (finish w aid root-op?))
      :src-ok (let [[c m] (:src locals)
                    m (if (rule w :typed-parents) m :ancestry)]
                ;; The floor comes from the same read as the commit (a later
                ;; head may have moved it onto an edge). The source's mark is
                ;; stable under the intent: marks advance only while armed.
                (goto w aid :write-node
                      :merged {c (edge m (floor-if w (if (rule w :bound-floor)
                                                       (later (cutoff-of w merge-from) (:src-floor locals))
                                                       (head-cutoff w merge-from))))}))
      ;; Under an intent no capture can run, so a source retained now is
      ;; covered by every earlier capture (the edge-introduction invariant).
      :validate (let [cs (map #(covered w %) extra)]
                  (if (every? some? cs)
                    (goto w aid :write-node
                          :merged (zipmap extra (for [[_ f] cs] (edge :ancestry (floor-if w f)))))
                    (finish w aid root-op?)))
      :write-node (let [[w n] (fresh-id w)]
                    (-> w (put-obj n {:by aid}) (goto aid :write-commit :node n :t0 (lclock w aid))))
      :write-commit (let [[w k] (fresh-id w)
                          {:keys [base mode merged node]} locals
                          parents (join-parents w {base mode} merged)
                          w (put-obj w k {:refs [node] :parents parents :commit true :by aid})
                          ;; the new head promises everything the parent did
                          lost (remove (reach (:objs w) [[k :ancestry nil]])
                                       (reach (:objs w) [[base (edge-mode mode) (edge-floor mode)]]))]
                      (goto w aid :check :commit k :lost (first lost)
                            :base nil :mode nil :merged nil :node nil :src nil :src-rev nil :src-floor nil))
      :check (if (window-ok? w aid locals)
               (goto w aid :cas :checked-at (:clock w) :t0 nil :t-intent nil)
               (finish w aid root-op?))
      :cas (if (= (:rev locals) (get-in w [:heads branch :rev]))
             (let [[w r] (fresh-rev w)
                   w (cond-> (-> w (assoc-in [:heads branch] {:commit (:commit locals) :rev r :mode :ancestry})
                                 (published aid))
                       (:lost locals) (assoc :semantic [:ancestry-lost (:lost locals)]))]
               (finish w aid root-op?))
             (finish w aid root-op?)))))

;; Fork `:source` ([:root id] or [:branch b]) to a new branch `:dest`. The new
;; head carries the source's mode: a branch forked from a pin is snapshot-only
;; at its first commit. The head write precedes registration (as in the code);
;; the registration is the publication.
(defmethod step :forker [w aid]
  (let [{:keys [pc locals source dest]} (get-in w [:actors aid])
        root-op? (rule w :root-ops)]
    (case pc
      :start (if root-op? (register-intent w aid :read-source) (goto w aid :read-source :t0 (lclock w aid)))
      :read-source (let [[kind id] source
                         [c m f] (case kind
                                   :root (when-let [e (get-in w [:roots :val id])]
                                           (when (root-retained? w e)
                                             [(first (:targets e)) (:mode e) (later (hwm w) (:floor e))]))
                                   :branch (head-source w id)
                                   ;; a bare commit id: its ancestry closure must
                                   ;; be retained under the durable cutoff
                                   :commit (when-let [[_ f] (covered w id)] [id :ancestry f]))
                         ;; 0.9: the new head is a copy of the source's commit
                         ;; record (the source head's copy for a branch). A
                         ;; branch without records has none (7.4 handoff: not
                         ;; modelled, so refused).
                         desc (when (and c (rule w :v09))
                                (if (= kind :branch)
                                  (get-in w [:heads id :desc])
                                  (rec-desc (get-in w [:objs c]))))]
                     (if (and c (or (not (rule w :v09)) desc))
                       (goto w aid :check :commit c :mode m :floor (floor-if w f) :desc desc
                             :t0 (or (:t0 locals) (lclock w aid)))
                       (finish w aid root-op?)))
      :check (if (window-ok? w aid locals)
               (goto w aid :write-head :checked-at (:clock w) :t0 nil :t-intent nil)
               (finish w aid root-op?))
      :write-head (let [[w r] (fresh-rev w)]
                    (-> w (assoc-in [:heads dest] (cond-> {:commit (:commit locals) :rev r
                                                           :mode (:mode locals)}
                                                    (:floor locals) (assoc :floor (:floor locals))
                                                    (:desc locals) (assoc :desc (:desc locals) :retired {})))
                        (goto aid :register)))
      :register (let [[w r] (fresh-rev w)
                      w (-> w (update-in [:branches :val] conj dest)
                            (assoc-in [:branches :rev] r)
                            (published aid))]
                  (finish w aid root-op?)))))

;; Register a registry entry `:dest` (a pin, ref or checkpoint). `:source` is
;; [:root id], [:branch b] or [:keys ids]; `:mode` is the requested traversal
;; mode; `:fresh` pages are written first and listed too (a build's staging).
(defmethod step :rooter [w aid]
  (let [{:keys [pc locals source mode dest fresh expires]} (get-in w [:actors aid])
        root-op? (rule w :root-ops)
        mode (or mode :snapshot)]
    (case pc
      :start (if root-op? (register-intent w aid :write-pages) (goto w aid :write-pages))
      :write-pages (let [[w ids] (reduce (fn [[w ids] _]
                                           (let [[w id] (fresh-id w)]
                                             [(put-obj w id {:by aid}) (conj ids id)]))
                                         [w #{}] (range (or fresh 0)))]
                     (goto w aid :read-source :own ids :t0 (lclock w aid)))
      :read-source (let [[kind x] source
                         monotone (fn [m] (if (rule w :mode-monotone) (weaker mode m) mode))
                         own (:own locals)
                         found (case kind
                                 :root (when-let [e (get-in w [:roots :val x])]
                                         (when (root-retained? w e)
                                           [(:targets e) (monotone (:mode e)) (later (hwm w) (:floor e))]))
                                 :branch (when-let [[c m f] (head-source w x)]
                                           [#{c} (monotone m) f])
                                 ;; Literal keys: each must be covered now in
                                 ;; snapshot mode or staged by this operation.
                                 ;; Without `:key-proof`, existence suffices.
                                 :keys (let [lv (live w)
                                             ok? (if (rule w :key-proof)
                                                   #(or (own %) (every? lv (reach (:objs w) [[% :snapshot]] (hwm w))))
                                                   #(contains? (:objs w) %))]
                                         (when (every? ok? x) [(set x) :snapshot]))
                                 nil (when (seq own) [#{} :snapshot]))]
                     (if-let [[targets m f] found]
                       (goto w aid :check :targets (into targets own) :m m :floor (floor-if w f))
                       (finish w aid root-op?)))
      :check (if (window-ok? w aid locals)
               (goto w aid :register :checked-at (:clock w) :t0 nil :t-intent nil :own nil)
               (finish w aid root-op?))
      :register (let [[w r] (fresh-rev w)
                      w (-> w (assoc-in [:roots :val dest]
                                        (cond-> {:targets (:targets locals) :mode (:m locals)}
                                          expires (assoc :expires expires)
                                          (:floor locals) (assoc :floor (:floor locals))))
                            (assoc-in [:roots :rev] r)
                            (published aid))]
                  (finish w aid root-op?)))))

;; Withdrawals take an intent only with `:withdrawals-take-intent`.
(defn- withdrawal-intent? [w] (and (rule w :root-ops) (rule w :withdrawals-take-intent)))

(defmethod step :releaser [w aid]
  (let [{:keys [pc root]} (get-in w [:actors aid])
        root-op? (withdrawal-intent? w)]
    (case pc
      :start (if root-op? (register-intent w aid :release) (goto w aid :release))
      :release (let [[w r] (fresh-rev w)
                     w (-> w (update-in [:roots :val] dissoc root)
                           (assoc-in [:roots :rev] r))]
                 (finish w aid root-op?)))))

(defn- drop-readers
  "The reader guarantee ends when the branch is deleted (contract 1a)."
  [w b]
  (if (:readers w)
    (update w :readers #(into {} (remove (fn [[_ r]] (= b (:branch r)))) %))
    w))

(defmethod step :deleter [w aid]
  (let [{:keys [pc branch]} (get-in w [:actors aid])
        root-op? (withdrawal-intent? w)]
    (case pc
      :start (if root-op? (register-intent w aid :tombstone) (goto w aid :tombstone))
      :tombstone (if (rule w :delete-writes-head)
                   (let [[w r] (fresh-rev w)]
                     (-> w (assoc-in [:heads branch] {:commit nil :rev r})
                         (drop-readers branch)
                         (goto aid :unregister)))
                   (goto w aid :unregister))
      :unregister (let [[w r] (fresh-rev w)
                        w (-> w (update-in [:branches :val] disj branch)
                              (drop-readers branch)
                              (assoc-in [:branches :rev] r))]
                    (finish w aid root-op?)))))

;; Renew a lease: read the registry, then a revision-conditional write.
(defmethod step :renewer [w aid]
  (let [{:keys [pc locals root until]} (get-in w [:actors aid])]
    (case pc
      :start (if (get-in w [:roots :val root])
               (goto w aid :cas :rev (get-in w [:roots :rev]))
               (done w aid))
      :cas (if (= (:rev locals) (get-in w [:roots :rev]))
             (let [[w r] (fresh-rev w)]
               (-> w (assoc-in [:roots :val root :expires] until)
                   (assoc-in [:roots :rev] r) (published aid) (done aid)))
             (done w aid)))))

;; A commit that publishes a new external generation (Proximum-style): its
;; pages live in a store whose owner collects them from Datahike's reports.
;; With `:ext-hold`, a durable hold is taken before the first write and kept
;; until a report captured after the publication has been published.
(defmethod step :ext-writer [w aid]
  (let [{:keys [pc locals branch]} (get-in w [:actors aid])
        hold? (rule w :ext-hold)]
    (case pc
      :start (let [{:keys [commit rev mode floor]} (get-in w [:heads branch])
                   [w g] (fresh-id w)]
               (when commit
                 (goto w aid (if hold? :hold :seal) :base commit :rev rev
                       :mode (edge mode (when (rule w :floor-on-base) floor)) :gen g)))
      :hold (let [[w r] (fresh-rev w)]
              (-> w (update-in [:holds :val] conj (:gen locals))
                  (assoc-in [:holds :rev] r) (goto aid :seal)))
      :seal (-> w (put-obj (:gen locals) {:ext true :by aid})
                (goto aid :write-commit :t0 (lclock w aid)))
      :write-commit (let [[w k] (fresh-id w)]
                      (-> w (put-obj k {:refs [(:gen locals)] :commit true :by aid
                                        :parents {(:base locals) (:mode locals)}})
                          (goto aid :check :commit k)))
      :check (if (window-ok? w aid locals)
               (goto w aid :cas :checked-at (:clock w))
               (goto w aid :unhold))
      :cas (if (= (:rev locals) (get-in w [:heads branch :rev]))
             (let [[w r] (fresh-rev w)]
               (-> w (assoc-in [:heads branch] {:commit (:commit locals) :rev r :mode :ancestry})
                   (published aid)
                   (goto aid (if hold? :await-report :done) :published-rev r :checked-at nil)))
             (goto w aid :unhold :checked-at nil))
      ;; Wait for a report whose capture started after the publication.
      :await-report (when (some-> (get-in w [:report :val :start-rev]) (> (:published-rev locals)))
                      (goto w aid :unhold))
      :unhold (if hold?
                (let [[w r] (fresh-rev w)]
                  (-> w (update-in [:holds :val] disj (:gen locals))
                      (assoc-in [:holds :rev] r) (done aid)))
                (done w aid))
      :done (done w aid))))

;; ---------------------------------------------------------------------------
;; 0.9 commits (design note 7.3-7.9). A commit record is an object with
;; `:commit true`, `:refs` (its checkpoint roots and its schema and writer
;; records, `:meta`), `:delta` (the nodes its own delta names), `:gap` (the
;; records of the commits since its checkpoint, excluding itself) and
;; `:parents`. A checkpoint record has `:cp true`, fresh roots, no delta and an
;; empty gap. Commit keys are fresh per attempt (7.1), so with
;; `:records-fresh` a collector may delete them.

(defn- put-rec
  "Write object `o` under `id`, stamped on `aid`'s clock. Writing a commit
  key a collector deleted breaks property (c) (7.1: a deleted key is never
  written again)."
  [w id o aid]
  (cond-> (assoc-in w [:objs id] (assoc o :born (lclock w aid)))
    (contains? (:dead-records w) id) (assoc :semantic [:record-rewritten id])))

(defn- head-deps
  "What a head names directly, {id kind}: `:record` for its gap records (and
  with `own?` its own record), `:tree` for its roots, schema and writer
  records and the nodes its delta names."
  [{:keys [desc commit]} own?]
  (merge (zipmap (:refs desc) (repeat :tree))
         (zipmap (:delta desc) (repeat :tree))
         (zipmap (:gap desc) (repeat :record))
         (when (and own? commit) {commit :record})))

(defn- retire
  "The retired list of a head that replaces `old` by `new` (8.2): the entries
  of `old` the writer does not yet judge expired (retirement time plus the
  reader window `:RW`, on its own clock), plus everything `old` named that
  `new` does not, stamped `now`. The stamp is taken when the attempt is
  built, before its first write (the earliest a writer may take it), so the
  head lands up to W + D after it. Old roots are retired as typed root
  closures: the collector walks them."
  [w now old new]
  (if-not (rule w :retired-list)
    {}
    (let [own? (rule w :head-names-record)
          ;; named by `new`, directly or as the delta of a record it names
          named (let [d (head-deps new own?)]
                  (into (set (keys d))
                        (mapcat #(get-in w [:objs % :delta]))
                        (for [[id k] d :when (= k :record)] id)))
          ;; With `:retired-drop-margin` a writer drops an entry only S
          ;; later than the collector would: the stamp may come from another
          ;; writer whose clock differs from this one's by up to 2S.
          life (+ (param w :RW) (if (rule w :retired-drop-margin) (param w :S) 0))
          keep (into {} (remove (fn [[id {:keys [at]}]] (or (named id) (> (- now at) life))))
                     (:retired old))]
      (reduce-kv (fn [m id kind] (if (or (named id) (m id)) m (assoc m id {:kind kind :at now})))
                 keep (head-deps old own?)))))

(defn- next-desc
  "The descriptor of the commit a writer builds on head `base`."
  [base {:keys [node roots meta]} checkpoint]
  (let [{:keys [desc commit off mode]} base
        refs (into (set roots) (vals meta))
        common {:refs refs :roots roots :meta meta}]
    (cond
      checkpoint (assoc common :delta #{} :gap [] :cp true :parents (if commit {commit mode} {}))
      ;; commit records off (7.7): the head carries every delta since its
      ;; checkpoint, and no lineage
      off (assoc common :delta (conj (:delta desc) node) :gap [] :parents {})
      ;; a delta commit: the gap runs from the checkpoint to its parent,
      ;; inclusive (empty when the parent is the checkpoint)
      :else (assoc common :delta #{node} :gap (if (:cp desc) [] (conj (:gap desc) commit))
                   :parents {commit mode}))))

;; A 0.9 group commit on `:branch` (7.6): stage the nodes, write the commit
;; record (unless the branch keeps no records), check the window, then write
;; the head by compare-and-set. `:checkpoint` writes full trees: per tree (the
;; data tree, and the commit-graph index of 7.9 when the head has an index
;; root) a fresh leaf and a fresh root over the old root's children (7.8).
;; `:schema` writes a new schema record. `:ambiguous` loses the head write's
;; acknowledgement: the request stays in flight and may still land, and the
;; writer recovers as 7.6 says (walk first parents for its commit, else fence
;; the target revision and retry under a new operation id, else report
;; indeterminate). `:resend` sends the record's bytes once more, as a retry
;; after a lost acknowledgement of the record write does.
(defmethod step :writer09 [w aid]
  (let [{:keys [pc locals branch checkpoint schema ambiguous resend]} (get-in w [:actors aid])]
    (case pc
      :start (goto w aid :read-head)
      :read-head (let [h (get-in w [:heads branch])]
                   (cond (not (:desc h)) (done w aid)
                         (and (:retry locals) (not (:restage locals))) (goto w aid :write-record :base h)
                         :else (goto w aid :write-nodes :base h)))
      :write-nodes
      (let [{:keys [base]} locals
            {:keys [roots meta]} (:desc base)
            [w n] (fresh-id w)
            w (put-rec w n {:refs #{}} aid)
            [w roots'] (if checkpoint
                         (reduce (fn [[w acc] [i r]]
                                   (let [[w leaf] (if (zero? i) [w n] (fresh-id w))
                                         w (if (zero? i) w (put-rec w leaf {:refs #{}} aid))
                                         [w r'] (fresh-id w)]
                                     [(put-rec w r' {:refs (conj (get-in w [:objs r :refs] #{}) leaf)} aid)
                                      (conj acc r')]))
                                 [w #{}] (map-indexed vector (sort roots)))
                         [w roots])
            [w meta'] (if schema
                        (let [[w s'] (fresh-id w)]
                          [(put-rec w s' {:refs #{}} aid) (assoc meta :schema s')])
                        [w meta])
            w (goto w aid :write-record :node n :roots roots' :meta meta' :t0 (lclock w aid))]
        (if (:off base)
          (goto w aid :check :desc (assoc (next-desc base (get-in w [:actors aid :locals]) checkpoint)
                                          :born (lclock w aid)))
          w))
      :write-record (let [[w k] (fresh-id w)
                          d (next-desc (:base locals) locals checkpoint)
                          w (put-rec w k (assoc d :commit true) aid)
                          d (assoc d :born (get-in w [:objs k :born]))]
                      (goto w aid (if (and resend (not (:resent locals))) :resend-check :check)
                            :commit k :desc d))
      ;; With `:resend-window-check` a resend is a publication step: it
      ;; passes the window check first and lands within D.
      :resend-check (if (rule w :resend-window-check)
                      (if (window-ok? w aid locals)
                        (goto w aid :resend :checked-at (:clock w))
                        (done w aid))
                      (goto w aid :resend))
      :resend (-> w (put-rec (:commit locals) (assoc (:desc locals) :commit true) aid)
                  (goto aid :check :resent true :checked-at nil))
      :check (if (window-ok? w aid locals)
               (goto w aid :cas :checked-at (:clock w))
               (done w aid))
      :cas (let [{:keys [base commit desc]} locals
                 new (cond-> {:commit commit :desc desc :mode :ancestry}
                       (:off base) (assoc :off true))
                 new (assoc new :retired (retire w (:t0 locals) base new))
                 target (:rev base)]
             (cond
               (and ambiguous (not (:retry locals)))
               (-> w (assoc-in [:cas-inflight aid] {:branch branch :target target :head new
                                                    :checked-at (:checked-at locals)})
                   (goto aid :recover :checked-at nil))
               (= target (get-in w [:heads branch :rev]))
               (let [[w r] (fresh-rev w)]
                 (-> w (assoc-in [:heads branch] (assoc new :rev r)) (published aid) (done aid)))
               :else (done w aid)))
      ;; 7.6: read the head and walk first parents back to the attempt's base.
      :recover (let [{:keys [base commit]} locals
                     found (loop [c (get-in w [:heads branch :commit]) i 0]
                             (cond (= c commit) :found
                                   (or (nil? c) (= c (:commit base)) (> i 20)) :absent
                                   :else (if-let [o (get-in w [:objs c])]
                                           (recur (ffirst (:parents o)) (inc i))
                                           :unknown)))]
                 (if (= found :found)
                   (-> w (published aid) (done aid))
                   (goto w aid :fence)))
      ;; Absence proves nothing: fence the attempt out by a compare-and-set on
      ;; the revision it targeted, then retry under a new operation id. An
      ;; attempt older than the window is abandoned and its objects staged
      ;; again (7.3); a younger one's retry reuses the staged nodes, and its
      ;; window counts from their first write with
      ;; `:retry-window-from-first-write`, else from the retry.
      :fence (if (= (:rev (:base locals)) (get-in w [:heads branch :rev]))
               (let [[w r] (fresh-rev w)
                     w (assoc-in w [:heads branch :rev] r)]
                 (if (window-ok? w aid locals)
                   (goto w aid :read-head :retry true :commit nil :desc nil :base nil
                         :t0 (if (rule w :retry-window-from-first-write)
                               (:t0 locals)
                               (lclock w aid)))
                   (goto w aid :read-head :retry true :restage true :commit nil :desc nil :base nil
                         :node nil :roots nil :meta nil)))
               ;; the head moved: indeterminate, nothing is replayed
               (done w aid)))))

;; A reader opens the head of `:branch`: one read of the head, then the
;; second round trip (section 9) at any later point. Property (b) is checked
;; on the ghost `:readers` entry while its guarantee `:G` lasts.
(defmethod step :reader [w aid]
  (let [{:keys [branch]} (get-in w [:actors aid])
        h (get-in w [:heads branch])]
    (if (and (contains? (get-in w [:branches :val]) branch) (:desc h))
      (-> w (assoc-in [:readers aid]
                      {:branch branch :at (:clock w)
                       :need (disj (reach (view (:objs w) {branch h} false)
                                          [[[:head branch] :snapshot nil]])
                                   [:head branch])})
          (done aid))
      (done w aid))))

;; The external store's owner: reads holds, then the latest report, then
;; deletes the external objects neither retains.
(defmethod step :owner [w aid]
  (let [{:keys [pc locals]} (get-in w [:actors aid])]
    (case pc
      :start (goto w aid :read-report :holds (get-in w [:holds :val]) :mark (:next-rev w))
      :read-report (when-let [rep (get-in w [:report :val])]
                     (goto w aid :select :report rep))
      :select (let [{:keys [holds mark report]} locals
                    keep? (fn [[id {:keys [wrev]}]]
                            (or (contains? (:set report) id)
                                (if (rule w :ext-hold)
                                  (or (holds id) (>= wrev mark))
                                  ;; v5: everything sealed after the capture instant
                                  (>= wrev (:start-rev report)))))
                    batch (->> (:objs w) (filter (comp :ext val)) (remove keep?) (map key) set)]
                (-> w (update :inflight into batch) (done aid))))))

;; ---------------------------------------------------------------------------
;; The collector. Every capture read is its own step: the branch list, each
;; head it names, the registry; then, unless `:capture :single`, every token
;; again, one per step.

(defn- read-key [w k]
  (case (first k)
    :branches [(get-in w [:branches :val]) (get-in w [:branches :rev])]
    :head (let [{:keys [commit rev mode floor] :as h} (get-in w [:heads (second k)])]
            ;; a 0.9 head is read whole: its copy and its retired list
            [(if (:desc h) (dissoc h :rev) [commit mode floor]) rev])
    :roots [(into {} (filter (fn [[_ e]] (root-retained? w e))) (get-in w [:roots :val]))
            (get-in w [:roots :rev])]
    :control [(dissoc (:control w) :rev) (get-in w [:control :rev])]))

(defn- captured-heads
  "The 0.9 heads of a capture, {b head}."
  [cap]
  (into {} (for [[[kind b] [v]] cap :when (and (= kind :head) (map? v))] [b v])))

(defn- captured-seeds
  "Seeds of a capture, each with its cutoff: `cut` gives a branch's cutoff
  for the round, `h` the default one. A 0.9 head seeds its virtual object
  and, with `:retired-list`, every retired entry whose retirement time plus
  the reader window `rw` has not passed at `t0` (8.2): a retired root as a
  typed closure, a retired record with the nodes its delta names."
  ([cap cut h] (captured-seeds cap cut h nil nil))
  ([cap cut h t0 rw]
  (concat (for [[[kind b] [v]] cap :when (= kind :head)
                s (if (map? v)
                    (when (:desc v)
                      (cons [[:head b] (:mode v) (later (cut b) (:floor v))]
                            (when rw
                              (for [[id {:keys [kind at]}] (:retired v)
                                    :when (<= (- t0 at) rw)]
                                [id (if (= kind :record) :delta :snapshot) nil]))))
                    (let [[c m f] v] (when c [[c m (later (cut b) f)]])))]
            s)
          (for [[_ e] (first (get cap [:roots])) t (:targets e)]
            [t (:mode e) (later h (:floor e))]))))

(defn- arm
  "Arm by CAS when no live intent is registered; expired intents are dropped,
  and an expired arm is taken over. The arm's revision is kept: the capture
  must see exactly it."
  [w aid]
  (let [intents (get-in w [:control :intents])]
    (when (and (arm-free? w aid)
               (every? #(expired? w aid %) (vals intents)))
      (let [[w r] (fresh-rev w)]
        (-> w (assoc-in [:control :armed] aid)
            (assoc-in [:control :armed-at] (lclock w aid))
            (assoc-in [:control :intents] {})
            (assoc-in [:control :rev] r)
            (goto aid :start :arm-rev r))))))

(defn- disarm
  "Release the arm by CAS on its revision: a collector whose arm was taken
  over leaves the control record alone."
  [w aid]
  (if (= (get-in w [:control :rev]) (get-in w [:actors aid :locals :arm-rev]))
    (let [[w r] (fresh-rev w)]
      (-> w (assoc-in [:control :armed] nil) (assoc-in [:control :armed-at] nil)
          (assoc-in [:control :rev] r)))
    w))

(defn- begin-pass [w aid attempt]
  (goto w aid (if (and (rule w :root-ops) (rule w :capture-control)) :read-control :read-branches)
        :attempt attempt :cap {} :pass-start (:next-rev w)))

(defmethod step :collector [w aid]
  (let [{:keys [pc locals]} (get-in w [:actors aid])
        root-op? (rule w :root-ops)
        mode (rule w :capture)
        reap? (some :expires (vals (get-in w [:roots :val])))
        ;; With a `:retention` parameter the round advances the durable
        ;; retention cutoff to T0 - retention: with `:hwm-before-capture` while
        ;; armed before its capture, otherwise after its capture.
        retention (param w :retention)
        windows (param w :windows)
        advancing? (or retention (some number? (vals windows)))
        early? (and advancing? (rule w :hwm-before-capture))
        after-reap (fn [w] (if early? (goto w aid :advance) (begin-pass w aid 0)))
        start (fn [w]
                ;; The contract keeps a stamp strictly after T0 - R; the
                ;; model keeps born >= h, so h is one tick later.
                (let [h (when retention (inc (- (lclock w aid) retention)))
                      hs (into {} (for [[b r] windows :when (number? r)] [b (inc (- (lclock w aid) r))]))
                      w (goto w aid :start :cutoff (lclock w aid) :h h :hs hs)]
                  (if reap? (goto w aid :reap) (after-reap w))))
        advance (fn [w]
                  (let [[w r] (fresh-rev w)]
                    (assoc w :hwm {:val (if (:h locals) (max (hwm w) (:h locals)) (hwm w))
                                   :by (merge-with max (get-in w [:hwm :by]) (:hs locals))
                                   :rev r})))]
    (case pc
      :start (if root-op?
               (some-> (arm w aid) start)
               (start w))
      ;; Reap expired entries (a write that changes the registry's revision).
      :reap (let [dead (keep (fn [[id e]] (when (some-> (:expires e) (<= (lclock w aid))) id))
                             (get-in w [:roots :val]))
                  w (if (seq dead)
                      (let [[w r] (fresh-rev w)]
                        (-> w (update-in [:roots :val] #(apply dissoc % dead))
                            (assoc-in [:roots :rev] r)))
                      w)]
              (after-reap w))
      ;; The marks advance by CAS under the arm: a collector whose arm was
      ;; taken over abandons the round instead.
      :advance (if (and root-op? (rule w :capture-control)
                        (not= (get-in w [:control :rev]) (:arm-rev locals)))
                 (done w aid)
                 (-> w advance (begin-pass aid 0)))
      ;; With `:capture-control` the capture reads the control record first and
      ;; must find its own arm; the reread then fails on any takeover.
      :read-control (let [[{:keys [armed]} :as v] (read-key w [:control])]
                      (if (= armed aid)
                        (goto w aid :read-branches :cap {[:control] v})
                        (done w aid)))
      :read-branches (let [[bs :as v] (read-key w [:branches])]
                       (goto w aid :read-head
                             :cap (assoc (:cap locals) [:branches] v)
                             :todo (vec (sort (map #(vector :head %) bs)))))
      :read-head (if-let [[k & more] (seq (:todo locals))]
                   (goto w aid :read-head
                         :cap (assoc (:cap locals) k (read-key w k)) :todo (vec more))
                   (goto w aid :read-registry))
      :read-registry (let [cap (assoc (:cap locals) [:roots] (read-key w [:roots]))]
                       (if (= mode :single)
                         (goto w aid :captured :cap cap)
                         (goto w aid :reread :cap cap :todo (vec (sort (keys cap))))))
      :reread (if-let [[k & more] (seq (:todo locals))]
                (let [part (case mode :values first :revisions second)]
                  (if (= (part (read-key w k)) (part (get (:cap locals) k)))
                    (goto w aid :reread :todo (vec more))
                    (cond
                      ;; the arm changed hands: abandon the round
                      (= k [:control]) (done w aid)
                      (< (:attempt locals) 2) (begin-pass w aid (inc (:attempt locals)))
                      root-op? (-> w (disarm aid) (done aid))
                      :else (done w aid))))
                (goto w aid :captured))
      ;; With `:arm-spans :capture`, the arm is released as soon as the capture
      ;; is coherent; deletes are computed and issued unarmed.
      :captured (if (and root-op? (= :capture (rule w :arm-spans)))
                  (-> w (disarm aid) (goto aid :select :armed false))
                  (goto w aid :select :armed root-op?))
      :select (let [h (or (:h locals) (hwm w))
                    cut (fn [b] (if (contains? windows b)
                                  (or (get-in locals [:hs b]) (cutoff-of w b))
                                  h))
                    cap (:cap locals)
                    lv (reach (view (:objs w) (captured-heads cap) (rule w :head-names-record))
                              (captured-seeds cap cut h (:cutoff locals)
                                              (when (rule w :retired-list) (param w :RW)))
                              h {:gap-window (false? (rule w :gap-replay))})
                    F (param w :F)
                    ;; the sweep cutoff is taken before the capture (T0 - F);
                    ;; with :frozen-cutoff off it is taken at selection time
                    t0 (if (rule w :frozen-cutoff) (:cutoff locals) (lclock w aid))
                    old? (fn [[_ {:keys [born]}]] (>= (- t0 born) F))
                    ;; commit records are class II, never in a batch, unless
                    ;; their keys are fresh (0.9, `:records-fresh`)
                    batch (->> (:objs w)
                               (remove (fn [[id o]] (or (lv id) (:ext o)
                                                        (and (:commit o) (not (rule w :records-fresh))))))
                               (filter (if (rule w :floor) old? (constantly true)))
                               (map key) set)]
                ;; The capture is dead from here on. Dropping dead locals is a
                ;; sound reduction: states differing only in them merge.
                (goto w aid (if (and advancing? (not early?)) :advance-late :issue)
                      :cap nil :todo nil :attempt nil
                      :batch batch
                      :ext-live (set (filter #(get-in w [:objs % :ext]) lv))))
      :advance-late (-> w advance (goto aid :issue))
      ;; Deletes are issued now and land at any later point.
      :issue (goto (update w :inflight into (:batch locals)) aid
                   (if (some (comp :ext val) (:objs w)) :report :disarm)
                   :batch nil :cutoff nil :h nil :hs nil)
      ;; Publish the external generations the capture retained. With
      ;; `:report-epoch`, only over an older report (a CAS on the epoch).
      :report (let [cur (get-in w [:report :val :start-rev])]
                (if (and (rule w :report-epoch) cur (>= cur (:pass-start locals)))
                  (goto w aid :disarm)
                  (let [[w r] (fresh-rev w)]
                    (-> w (assoc :report {:val {:set (:ext-live locals)
                                                :start-rev (:pass-start locals)}
                                          :rev r})
                        (goto aid :disarm)))))
      :disarm (if (:armed locals) (-> w (disarm aid) (done aid)) (done w aid)))))

;; ---------------------------------------------------------------------------
;; Exploration

(defn- in-flight-ok?
  "The timing assumption: a publication that passed its window check lands
  within D ticks."
  [w]
  (let [D (param w :D)
        ok? (fn [c] (or (nil? c) (< (- (:clock w) c) D)))]
    (and (every? (fn [[_ a]] (ok? (get-in a [:locals :checked-at]))) (:actors w))
         (every? (fn [[_ c]] (ok? (:checked-at c))) (:cas-inflight w)))))

(defn- cas-successors
  "A head write whose acknowledgement was lost (7.6) lands if its target
  revision is still current, or is lost; a stale one fails."
  [w]
  (for [[aid {:keys [branch target head]}] (:cas-inflight w)
        :let [w' (update w :cas-inflight dissoc aid)]
        x (if (= target (get-in w [:heads branch :rev]))
            [[[:cas-land aid] (let [[w' r] (fresh-rev w')]
                                (-> w' (assoc-in [:heads branch] (assoc head :rev r))
                                    (published aid)))]
             [[:cas-lost aid] w']]
            [[[:cas-fail aid] w']])]
    x))

(defn- tick
  "Advance the clock; a reader whose guarantee has passed is dropped."
  [w]
  (let [w (update w :clock inc)]
    (if (:readers w)
      (update w :readers #(into {} (remove (fn [[_ {:keys [at]}]] (> (- (:clock w) at) (param w :G)))) %))
      w)))

(defn- land
  "A delete lands. A commit record's key is remembered for property (c)."
  [w d]
  (cond-> (-> w (update :inflight disj d) (update :objs dissoc d))
    (get-in w [:objs d :commit]) (update :dead-records (fnil conj #{}) d)))

(defn successors [w]
  (concat
   (for [aid (keys (:actors w))
         :let [w' (step w aid)] :when w']
     [[:step aid (get-in w [:actors aid :pc])] w'])
   (for [d (:inflight w)]
     [[:land d] (land w d)])
   (cas-successors w)
   (when (and (< (:clock w) (param w :max-clock))
              (or (not (rule w :window)) (in-flight-ok? w)))
     [[[:tick] (tick w)]])))

(def ^:dynamic *fp* "Fingerprinted visited set, as GCMODEL_FP=1." false)

(defn- fingerprint
  "64 bits from two structural hashes, Clojure's hasheq and Java's hashCode.
  Both are independent of insertion order and cached on persistent
  collections. Distinct states can share a fingerprint, which would prune an
  unvisited state; the risk is small but not negligible in the way a
  cryptographic fingerprint's is, since the two hashes are not independent."
  ^long [w]
  (bit-or (bit-shift-left (long (hash w)) 32)
          (bit-and (long (.hashCode ^Object w)) 0xffffffff)))

(defn explore
  "Depth-first search over all interleavings. Returns {:violation v :trace
  steps} for the first violation, else {:states n :published actors}: the
  actors that published in some interleaving. With the environment variable
  GCMODEL_FP=1 the visited set keeps 64-bit fingerprints instead of states
  (as TLC does), which cuts memory by an order of magnitude at a negligible
  risk of pruning an unvisited state. `goal`, a predicate on states, is a
  weak liveness check: the result says whether some reachable state
  satisfies it."
  ([w0] (explore w0 nil))
  ([w0 {:keys [goal]}]
   (let [fp? (or *fp* (= "1" (System/getenv "GCMODEL_FP")))
         seen (java.util.HashSet.)
         key-of (if fp? fingerprint identity)
         pub (volatile! #{})
         reached (volatile! nil)]
     (letfn [(go [w trace]
               (let [v (violation w)]
                 (cond
                   v {:violation v :trace (reverse trace)}
                   (not (.add seen (key-of w))) nil
                   :else (do (vswap! pub into (:published w))
                             (when (and goal (nil? @reached) (goal w))
                               (vreset! reached (reverse trace)))
                             (some (fn [[label w']] (go w' (cons label trace)))
                                   (successors w))))))]
       (or (go w0 ())
           (cond-> {:states (.size seen) :published @pub}
             goal (assoc :goal (some? @reached))))))))

;; ---------------------------------------------------------------------------
;; Building worlds

(defn replay
  "Apply a trace of successor labels to `w0`. Returns the violation it ends
  in, or nil when the trace does not apply or ends safe."
  [w0 trace]
  (loop [w w0 [l & more :as tr] (seq trace)]
    (if-let [v (violation w)]
      (when (empty? tr) v)
      (when l
        (when-let [w' (some (fn [[l' w']] (when (= l l') w')) (successors w))]
          (recur w' more))))))

(defn shrink
  "Greedily drop runs of steps, longest first, from a violating trace while
  it still ends in a violation (any): a shorter counterexample than
  depth-first search finds, not necessarily the shortest."
  [w0 trace]
  (reduce (fn [tr k]
            (loop [tr tr i 0]
              (if (> (+ i k) (count tr))
                tr
                (let [cand (into (subvec tr 0 i) (subvec tr (+ i k)))]
                  (if (replay w0 cand) (recur cand i) (recur tr (inc i)))))))
          (vec trace) (range (min 24 (count trace)) 0 -1)))

(def full-rules
  "The contract."
  {:root-ops true :capture :revisions :floor true :window true
   :delete-writes-head true :frozen-cutoff true
   ;; v6
   :same-mode true :typed-parents true :mode-monotone true :key-proof true
   :lease-by-presence true :ext-hold true
   :withdrawals-take-intent false :arm-spans :capture
   ;; v7
   :report-epoch true :coherent-source true :window-from-intent true
   :parent-join true
   ;; v8
   :hwm-before-capture true
   ;; v10
   :capture-control true :arm-takeover true :skew-margin true
   ;; v11
   :edge-floor true :bound-floor true :floor-on-base true :target-cutoff true})

(defn world
  "`objs`: {id refs} or {id {:refs .. :parents {id mode}}}, all old.
  `heads`: {branch commit} or {branch [commit mode]}, registered unless listed
  in `stale` (a withdrawn name whose head bytes remain). `pins`: {pin commit}
  (snapshot registry entries); `roots`: {id {:targets .. :mode .. :expires ..}}.
  `actors`: {aid {:type ...}}."
  [{:keys [objs heads stale pins roots actors rules params control marks]}]
  (let [params (merge {:F 3 :W 1 :D 1 :S 0 :max-clock 6} params)
        ;; commits: heads, pin and root targets, parents, objects with parents
        commit-ids (into #{}
                         (concat (map #(if (vector? %) (first %) %) (vals heads))
                                 (vals pins)
                                 (mapcat :targets (vals roots))
                                 (mapcat (fn [[id spec]]
                                           (when (map? spec)
                                             (cond-> (keys (:parents spec))
                                               (seq (:parents spec)) (conj id))))
                                         objs)))
        w {:clock 0 :next-id 0 :next-rev 1000
           :rules (merge full-rules rules)
           :params params
           :objs (into {} (for [[id spec] objs
                                :let [{:keys [refs parents ext born]} (if (map? spec) spec {:refs spec})]]
                            [id (cond-> {:born (or born (- (:F params)))
                                         :refs (set refs) :parents (or parents {})}
                                  ext (assoc :ext true :wrev 0)
                                  (commit-ids id) (assoc :commit true))]))
           :heads {} :branches {:val #{} :rev 0}
           :roots {:val (merge (update-vals (or pins {}) (fn [c] {:targets #{c} :mode :snapshot}))
                               roots)
                   :rev 0}
           :holds {:val #{} :rev 0}
           :hwm {:val -100 :by (or marks {}) :rev 0}
           :control (merge {:intents {} :armed nil :armed-at nil} control {:rev 0})
           :inflight #{}
           :published #{}
           :actors (into {} (for [[aid a] actors] [aid (merge {:pc :start :locals {}} a)]))}]
    (reduce (fn [w [b spec]]
              (let [[c m f] (if (vector? spec) spec [spec :ancestry])
                    [w r] (fresh-rev w)]
                (cond-> (assoc-in w [:heads b] (cond-> {:commit c :rev r :mode m} f (assoc :floor f)))
                  (not (contains? (set stale) b)) (update-in [:branches :val] conj b))))
            w heads)))

(def rules09
  "The 0.9 commit layout (design note 7.1-7.9, 8.1-8.2). `:v09`,
  `:records-fresh`, `:gap-replay` and `:retired-list` are the note as
  written. The others are rules this model adds, each with a scenario in
  `gcmodel.run` that loses data or breaks a property without it:
  `:head-names-record`, `:resend-window-check`,
  `:retry-window-from-first-write`, `:retired-drop-margin`."
  {:v09 true :records-fresh true :gap-replay true :retired-list true
   :head-names-record true :resend-window-check true
   :retry-window-from-first-write true :retired-drop-margin true})

(defn world09
  "A 0.9 world. `objs` as in `world`, and 0.9 records as maps with `:roots`
  (a set), `:meta` ({:schema s :writer wr}), `:delta` (a set), `:gap` (a
  vector), `:parents`, `:cp` and `:born`. `heads` {b commit}, {b [commit
  mode]} or, for a branch with commit records off, {b {:off true :roots ..
  :meta .. :delta ..}}. Params: `:RW`, the reader window of retired entries
  (default 3), and `:G`, the reader guarantee checked by property (b)
  (default RW - (W + D + S))."
  [{:keys [objs heads] :as spec}]
  (let [rec? (fn [v] (and (map? v) (or (contains? v :gap) (:cp v) (contains? v :delta))))
        plain (into {} (for [[id v] objs]
                         [id (if (rec? v)
                               {:refs (into (set (:roots v)) (vals (:meta v)))
                                :parents (or (:parents v) {}) :born (:born v)}
                               v)]))
        off (into {} (filter (comp :off val)) heads)
        w (world (-> spec
                     (assoc :objs plain :heads (apply dissoc heads (keys off)))
                     (update :rules #(merge rules09 %))))
        w (reduce (fn [w [id v]]
                    (if (rec? v)
                      (update-in w [:objs id] merge
                                 (cond-> {:commit true :roots (set (:roots v)) :meta (:meta v)
                                          :delta (set (:delta v)) :gap (vec (:gap v))}
                                   (:cp v) (assoc :cp true)))
                      w))
                  w objs)
        w (reduce (fn [w b]
                    (let [c (get-in w [:heads b :commit])]
                      (update-in w [:heads b] assoc :desc (rec-desc (get-in w [:objs c])) :retired {})))
                  w (keys (:heads w)))
        w (reduce (fn [w [b {:keys [roots meta delta]}]]
                    (let [[w r] (fresh-rev w)]
                      (-> w (assoc-in [:heads b]
                                      {:commit nil :rev r :mode :ancestry :off true :retired {}
                                       :desc {:refs (into (set roots) (vals meta)) :roots (set roots)
                                              :meta meta :delta (set delta) :gap [] :parents {}
                                              :born (- (param w :F))}})
                          (update-in [:branches :val] conj b))))
                  w off)
        {:keys [W D S RW G]} (:params w)
        RW (or RW 3)]
    (-> w (assoc-in [:params :RW] RW)
        (assoc-in [:params :G] (or G (- RW (+ W D S)))))))
