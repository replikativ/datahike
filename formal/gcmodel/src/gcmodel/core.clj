(ns gcmodel.core
  "Executable model of the incremental GC contract
  (doc/design/gc-incremental-contract.md).

  A world of immutable objects, mutable keys with revisions, writers, root
  operations, a collector and the owner of an external store, at the
  granularity of single storage operations. `explore` enumerates every
  interleaving up to a clock bound and checks, after every step, that nothing
  reachable from a retained root has been deleted. Each contract rule has a
  switch in `:rules`, so a counterexample found with a rule off and absent with
  it on shows what the rule prevents.")

;; ---------------------------------------------------------------------------
;; World

(defn- fresh-rev [w] [(update w :next-rev inc) (:next-rev w)])
(defn- fresh-id [w] [(update w :next-id inc) (keyword (str "o" (:next-id w)))])

(defn- put-obj
  "Write an immutable object. `parents` maps each parent commit to the mode its
  edge is walked in. An external object's write revision orders it
  against capture instants."
  [w id {:keys [refs parents ext]}]
  ;; Only external objects carry a write revision (the owner compares it with
  ;; capture instants); minting one for every object would only multiply
  ;; equivalent states.
  (let [[w r] (if ext (fresh-rev w) [w nil])]
    (assoc-in w [:objs id] (cond-> {:born (:clock w)
                                    :refs (set refs) :parents (or parents {})}
                             ext (assoc :ext true :wrev r)))))

(defn- rule [w k] (get-in w [:rules k]))

(defn reach
  "Ids reachable from `seeds`, each [id mode]. Children and pointers are
  followed in snapshot mode. Parent edges are followed only from an
  ancestry-mode visit, each in the mode its edge carries. Ids of deleted
  objects are included, so a caller can see that something reachable is gone."
  [objs seeds]
  (loop [todo (vec seeds) seen #{}]
    (if-let [[[x m :as s] & more] (seq todo)]
      (if (seen s)
        (recur (vec more) seen)
        (let [o (get objs x)]
          (recur (-> (vec more)
                     (into (for [r (:refs o)] [r :snapshot]))
                     (into (when (= m :ancestry) (:parents o))))
                 (conj seen s))))
      (into #{} (map first) seen))))

(defn- root-retained?
  "A registry entry retains its targets. With leases by presence (the v6 rule)
  only reaping the entry ends retention; otherwise an expired entry stops
  retaining at once and a renewal makes it retain again."
  [w {:keys [expires]}]
  (or (rule w :lease-by-presence) (nil? expires) (> expires (:clock w))))

(defn retained-seeds [w]
  (concat
   (for [b (get-in w [:branches :val])
         :let [{:keys [commit mode]} (get-in w [:heads b])]
         :when commit]
     [commit mode])
   (for [[_ e] (get-in w [:roots :val])
         :when (root-retained? w e)
         t (:targets e)]
     [t (:mode e)])))

(defn live [w] (reach (:objs w) (retained-seeds w)))

(defn violation
  "A reachable object that no longer exists, or nil."
  [w]
  (first (remove #(contains? (:objs w) %) (live w))))

;; ---------------------------------------------------------------------------
;; Actors. Each step is one storage operation; `step` returns the new world or
;; nil when the actor cannot take that step now (it waits).

(defn- done [w aid] (update w :actors dissoc aid))
(defn- goto [w aid pc & {:as locals}]
  (-> w (assoc-in [:actors aid :pc] pc)
      (update-in [:actors aid :locals] merge locals)))

(defn- min-mode [a b] (if (and (= a :ancestry) (= b :ancestry)) :ancestry :snapshot))

(defn- register-intent
  "Root operations take an intent on the control record, which fails while the
  collector is armed (the operation retries later)."
  [w aid next-pc]
  (when-not (get-in w [:control :armed])
    (let [[w r] (fresh-rev w)]
      (-> w (update-in [:control :intents] conj aid)
          (assoc-in [:control :rev] r)
          (goto aid next-pc)))))

(defn- clear-intent [w aid]
  (let [[w r] (fresh-rev w)]
    (-> w (update-in [:control :intents] disj aid)
        (assoc-in [:control :rev] r)
        (done aid))))

(defn- finish [w aid root-op?] (if root-op? (clear-intent w aid) (done w aid)))

(defn- head-source
  "The head of branch `b` if it is registered, as [commit mode]. Modelled as one
  read: the implementation reads the head with its revision and rereads the
  branch list."
  [w b]
  (when (contains? (get-in w [:branches :val]) b)
    (let [{:keys [commit mode]} (get-in w [:heads b])]
      (when commit [commit mode]))))

(defn- covered?
  "The edge-introduction check for a bare commit id given as a parent: every
  object the new edge reaches, walked in the mode it will be walked in, is
  retained now. With `:same-mode` off, only the target itself is checked."
  [w x]
  (let [lv (live w)]
    (if (rule w :same-mode)
      (every? lv (reach (:objs w) [[x :ancestry]]))
      (contains? lv x))))

(defmulti step (fn [w aid] (get-in w [:actors aid :type])))

;; A commit on `:branch`. `:extra` names commits by bare id as additional
;; parents; `:merge-from` names a branch whose head becomes a parent (a handle).
(defmethod step :writer [w aid]
  (let [{:keys [pc locals branch extra merge-from]} (get-in w [:actors aid])
        root-op? (and (or (seq extra) merge-from) (rule w :root-ops))]
    (case pc
      :start (if root-op? (register-intent w aid :read-head) (goto w aid :read-head))
      :read-head (let [{:keys [commit rev mode]} (get-in w [:heads branch])]
                   (cond (nil? commit) (finish w aid root-op?)
                         merge-from (goto w aid :read-source :base commit :rev rev :mode mode)
                         (seq extra) (goto w aid :validate :base commit :rev rev :mode mode)
                         :else (goto w aid :write-node :base commit :rev rev :mode mode)))
      :read-source (if-let [[c m] (head-source w merge-from)]
                     (goto w aid :write-node
                           :merged {c (if (rule w :typed-parents) m :ancestry)})
                     (finish w aid root-op?))
      ;; Under an intent no capture can run, so a source retained now is
      ;; covered by every earlier capture (the edge-introduction invariant).
      :validate (if (every? #(covered? w %) extra)
                  (goto w aid :write-node :merged (zipmap extra (repeat :ancestry)))
                  (finish w aid root-op?))
      :write-node (let [[w n] (fresh-id w)]
                    (-> w (put-obj n {}) (goto aid :write-commit :node n :t0 (:clock w))))
      :write-commit (let [[w k] (fresh-id w)]
                      (-> w (put-obj k {:refs [(:node locals)]
                                        :parents (merge {(:base locals) (:mode locals)}
                                                        (:merged locals))})
                          (goto aid :check :commit k)))
      :check (if (and (rule w :window)
                      (> (- (:clock w) (:t0 locals)) (get-in w [:params :W])))
               (finish w aid root-op?)
               (goto w aid :cas :checked-at (:clock w)))
      :cas (if (= (:rev locals) (get-in w [:heads branch :rev]))
             (let [[w r] (fresh-rev w)
                   w (assoc-in w [:heads branch] {:commit (:commit locals) :rev r :mode :ancestry})]
               (finish w aid root-op?))
             (finish w aid root-op?)))))

;; Fork `:source` ([:root id] or [:branch b]) to a new branch `:dest`. The new
;; head carries the source's mode: a branch forked from a pin is snapshot-only
;; at its first commit.
(defmethod step :forker [w aid]
  (let [{:keys [pc locals source dest]} (get-in w [:actors aid])
        root-op? (rule w :root-ops)]
    (case pc
      :start (if root-op? (register-intent w aid :read-source) (goto w aid :read-source))
      :read-source (let [[kind id] source
                         [c m] (case kind
                                 :root (when-let [e (get-in w [:roots :val id])]
                                         (when (root-retained? w e)
                                           [(first (:targets e)) (:mode e)]))
                                 :branch (head-source w id))]
                     (if c
                       (goto w aid :write-head :commit c :mode m)
                       (finish w aid root-op?)))
      :write-head (let [[w r] (fresh-rev w)]
                    (-> w (assoc-in [:heads dest] {:commit (:commit locals) :rev r
                                                   :mode (:mode locals)})
                        (goto aid :register)))
      :register (let [[w r] (fresh-rev w)
                      w (-> w (update-in [:branches :val] conj dest)
                            (assoc-in [:branches :rev] r))]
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
      :write-pages (if (pos? (or fresh 0))
                     (let [[w ids] (reduce (fn [[w ids] _]
                                             (let [[w id] (fresh-id w)]
                                               [(put-obj w id {}) (conj ids id)]))
                                           [w #{}] (range fresh))]
                       (goto w aid :read-source :own ids))
                     (goto w aid :read-source :own #{}))
      :read-source (let [[kind x] source
                         monotone (fn [m] (if (rule w :mode-monotone) (min-mode mode m) mode))
                         own (:own locals)
                         found (case kind
                                 :root (when-let [e (get-in w [:roots :val x])]
                                         (when (root-retained? w e)
                                           [(:targets e) (monotone (:mode e))]))
                                 :branch (when-let [[c m] (head-source w x)]
                                           [#{c} (monotone m)])
                                 ;; Literal keys: each must be covered now in
                                 ;; snapshot mode or staged by this operation.
                                 ;; Without `:key-proof`, existence suffices.
                                 :keys (let [lv (live w)
                                             ok? (if (rule w :key-proof)
                                                   #(or (own %) (every? lv (reach (:objs w) [[% :snapshot]])))
                                                   #(contains? (:objs w) %))]
                                         (when (every? ok? x) [(set x) :snapshot]))
                                 nil (when (seq own) [#{} :snapshot]))]
                     (if-let [[targets m] found]
                       (goto w aid :register :targets (into targets own) :m m)
                       (finish w aid root-op?)))
      :register (let [[w r] (fresh-rev w)
                      w (-> w (assoc-in [:roots :val dest]
                                        (cond-> {:targets (:targets locals) :mode (:m locals)}
                                          expires (assoc :expires expires)))
                            (assoc-in [:roots :rev] r))]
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

(defmethod step :deleter [w aid]
  (let [{:keys [pc branch]} (get-in w [:actors aid])
        root-op? (withdrawal-intent? w)]
    (case pc
      :start (if root-op? (register-intent w aid :tombstone) (goto w aid :tombstone))
      :tombstone (if (rule w :delete-writes-head)
                   (let [[w r] (fresh-rev w)]
                     (-> w (assoc-in [:heads branch] {:commit nil :rev r})
                         (goto aid :unregister)))
                   (goto w aid :unregister))
      :unregister (let [[w r] (fresh-rev w)
                        w (-> w (update-in [:branches :val] disj branch)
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
                   (assoc-in [:roots :rev] r) (done aid)))
             (done w aid)))))

;; A commit that publishes a new external generation (Proximum-style): its
;; pages live in a store whose owner collects them from Datahike's reports.
;; With `:ext-hold`, a durable hold is taken before the first write and kept
;; until a report captured after the publication has been published.
(defmethod step :ext-writer [w aid]
  (let [{:keys [pc locals branch]} (get-in w [:actors aid])
        hold? (rule w :ext-hold)]
    (case pc
      :start (let [{:keys [commit rev mode]} (get-in w [:heads branch])
                   [w g] (fresh-id w)]
               (when commit
                 (goto w aid (if hold? :hold :seal) :base commit :rev rev :mode mode :gen g)))
      :hold (let [[w r] (fresh-rev w)]
              (-> w (update-in [:holds :val] conj (:gen locals))
                  (assoc-in [:holds :rev] r) (goto aid :seal)))
      :seal (-> w (put-obj (:gen locals) {:ext true})
                (goto aid :write-commit :t0 (:clock w)))
      :write-commit (let [[w k] (fresh-id w)]
                      (-> w (put-obj k {:refs [(:gen locals)]
                                        :parents {(:base locals) (:mode locals)}})
                          (goto aid :check :commit k)))
      :check (if (and (rule w :window)
                      (> (- (:clock w) (:t0 locals)) (get-in w [:params :W])))
               (goto w aid :unhold)
               (goto w aid :cas :checked-at (:clock w)))
      :cas (if (= (:rev locals) (get-in w [:heads branch :rev]))
             (let [[w r] (fresh-rev w)]
               (-> w (assoc-in [:heads branch] {:commit (:commit locals) :rev r :mode :ancestry})
                   (goto aid (if hold? :await-report :done) :published r)))
             (goto w aid :unhold))
      ;; Wait for a report whose capture started after the publication.
      :await-report (when (some-> (get-in w [:report :val :start-rev]) (> (:published locals)))
                      (goto w aid :unhold))
      :unhold (if hold?
                (let [[w r] (fresh-rev w)]
                  (-> w (update-in [:holds :val] disj (:gen locals))
                      (assoc-in [:holds :rev] r) (done aid)))
                (done w aid))
      :done (done w aid))))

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

;; The collector. Capture reads are separate steps: the branch list (with the
;; heads it names), then the root registry; then, depending on `:capture`, a
;; second pass.
(defn- read-roots [w]
  (let [bs (get-in w [:branches :val])]
    {:branches [bs (get-in w [:branches :rev])]
     :heads (into {} (for [b bs]
                       (let [{:keys [commit rev mode]} (get-in w [:heads b])]
                         [b [[commit mode] rev]])))
     :roots [(into {} (filter (fn [[_ e]] (root-retained? w e)))
                   (get-in w [:roots :val]))
             (get-in w [:roots :rev])]}))

(defn- captured-seeds [cap]
  (concat (keep (fn [[_ [[c m] _]]] (when c [c m])) (:heads cap))
          (for [[_ e] (first (:roots cap)) t (:targets e)] [t (:mode e)])))

(defn- same-capture? [mode a b]
  (let [part (case mode :values first :revisions second)]
    (and (= (part (:branches a)) (part (:branches b)))
         (= (update-vals (:heads a) part) (update-vals (:heads b) part))
         (= (part (:roots a)) (part (:roots b))))))

(defn- arm [w aid]
  (let [[w r] (fresh-rev w)]
    (-> w (assoc-in [:control :armed] aid) (assoc-in [:control :rev] r))))

(defn- disarm [w]
  (let [[w r] (fresh-rev w)]
    (-> w (assoc-in [:control :armed] nil) (assoc-in [:control :rev] r))))

(defmethod step :collector [w aid]
  (let [{:keys [pc locals]} (get-in w [:actors aid])
        root-op? (rule w :root-ops)
        mode (rule w :capture)
        reap? (some :expires (vals (get-in w [:roots :val])))]
    (case pc
      :start (if root-op?
               (when (and (empty? (get-in w [:control :intents]))
                          (not (get-in w [:control :armed])))
                 (-> w (arm aid)
                     (goto aid (if reap? :reap :read-branches) :attempt 0 :cutoff (:clock w))))
               (goto w aid (if reap? :reap :read-branches) :attempt 0 :cutoff (:clock w)))
      ;; Reap expired entries (a write that changes the registry's revision).
      :reap (let [dead (keep (fn [[id e]] (when (some-> (:expires e) (<= (:clock w))) id))
                             (get-in w [:roots :val]))]
              (if (seq dead)
                (let [[w r] (fresh-rev w)]
                  (-> w (update-in [:roots :val] #(apply dissoc % dead))
                      (assoc-in [:roots :rev] r) (goto aid :read-branches)))
                (goto w aid :read-branches)))
      :read-branches (goto w aid :read-registry
                           :pass (dissoc (read-roots w) :roots) :pass-start (:next-rev w))
      :read-registry (let [pass (assoc (:pass locals) :roots (:roots (read-roots w)))]
                       (if (= mode :single)
                         (goto w aid :captured :cap pass)
                         (goto w aid :reread :cap pass)))
      :reread (let [again (read-roots w)
                    again (assoc again :heads (select-keys (:heads again) (keys (:heads (:cap locals)))))]
                (cond (same-capture? mode (:cap locals) again) (goto w aid :captured)
                      (< (:attempt locals) 2) (goto w aid :read-branches :attempt (inc (:attempt locals)))
                      :else (if root-op? (-> w disarm (done aid)) (done w aid))))
      ;; With `:arm-spans :capture`, the arm is released as soon as the capture
      ;; is coherent; deletes are computed and issued unarmed.
      :captured (if (and root-op? (= :capture (rule w :arm-spans)))
                  (-> w disarm (goto aid :select :armed false))
                  (goto w aid :select :armed root-op?))
      :select (let [lv (reach (:objs w) (captured-seeds (:cap locals)))
                    F (get-in w [:params :F])
                    ;; the sweep cutoff is taken before the capture (T0 - F);
                    ;; with :frozen-cutoff off it is taken at selection time
                    t0 (if (rule w :frozen-cutoff) (:cutoff locals) (:clock w))
                    old? (fn [[_ {:keys [born]}]] (>= (- t0 born) F))
                    batch (->> (:objs w)
                               (remove (fn [[id o]] (or (lv id) (:ext o))))
                               (filter (if (rule w :floor) old? (constantly true)))
                               (map key) set)]
                (goto w aid :issue :batch batch
                      :ext-live (set (filter #(get-in w [:objs % :ext]) lv))))
      ;; Deletes are issued now and land at any later point.
      :issue (goto (update w :inflight into (:batch locals)) aid
                   (if (some (comp :ext val) (:objs w)) :report :disarm))
      ;; Publish the external generations the capture retained.
      :report (let [[w r] (fresh-rev w)]
                (-> w (assoc :report {:val {:set (:ext-live locals)
                                            :start-rev (:pass-start locals)}
                                      :rev r})
                    (goto aid :disarm)))
      :disarm (if (:armed locals) (-> w disarm (done aid)) (done w aid)))))

;; ---------------------------------------------------------------------------
;; Exploration

(defn- in-flight-ok?
  "The timing assumption: a publication that passed its window check lands
  within D ticks."
  [w]
  (let [D (get-in w [:params :D])]
    (every? (fn [[_ a]]
              (or (not= :cas (:pc a))
                  (nil? (get-in a [:locals :checked-at]))
                  (< (- (:clock w) (get-in a [:locals :checked-at])) D)))
            (:actors w))))

(defn successors [w]
  (concat
   (for [aid (keys (:actors w))
         :let [w' (step w aid)] :when w']
     [[:step aid (get-in w [:actors aid :pc])] w'])
   (for [d (:inflight w)]
     [[:land d] (-> w (update :inflight disj d) (update :objs dissoc d))])
   (when (and (< (:clock w) (get-in w [:params :max-clock]))
              (or (not (rule w :window)) (in-flight-ok? w)))
     [[[:tick] (update w :clock inc)]])))

(defn explore
  "Depth-first search over all interleavings. Returns {:violation id :trace
  steps} for the first reachable deleted object, else {:states n}."
  [w0]
  (let [seen (volatile! #{})]
    (letfn [(go [w trace]
              (cond
                (violation w) {:violation (violation w) :trace (reverse trace)}
                (@seen w) nil
                :else (do (vswap! seen conj w)
                          (some (fn [[label w']] (go w' (cons label trace)))
                                (successors w)))))]
      (or (go w0 ()) {:states (count @seen)}))))

;; ---------------------------------------------------------------------------
;; Building worlds

(def full-rules
  "The v6 contract."
  {:root-ops true :capture :revisions :floor true :window true
   :delete-writes-head true :frozen-cutoff true
   ;; v6
   :same-mode true :typed-parents true :mode-monotone true :key-proof true
   :lease-by-presence true :ext-hold true
   :withdrawals-take-intent false :arm-spans :capture})

(defn world
  "`objs`: {id refs} or {id {:refs .. :parents {id mode}}}, all old.
  `heads`: {branch commit} or {branch [commit mode]}. `pins`: {pin commit}
  (snapshot registry entries); `roots`: {id {:targets .. :mode .. :expires ..}}.
  `actors`: {aid {:type ...}}."
  [{:keys [objs heads pins roots actors rules params]}]
  (let [params (merge {:F 3 :W 1 :D 1 :max-clock 6} params)
        w {:clock 0 :next-id 0 :next-rev 1000
           :rules (merge full-rules rules)
           :params params
           :objs (into {} (for [[id spec] objs
                                :let [{:keys [refs parents ext]} (if (map? spec) spec {:refs spec})]]
                            [id (cond-> {:born (- (:F params))
                                         :refs (set refs) :parents (or parents {})}
                                  ext (assoc :ext true :wrev 0))]))
           :heads {} :branches {:val #{} :rev 0}
           :roots {:val (merge (update-vals (or pins {}) (fn [c] {:targets #{c} :mode :snapshot}))
                               roots)
                   :rev 0}
           :holds {:val #{} :rev 0}
           :control {:intents #{} :armed nil :rev 0}
           :inflight #{}
           :actors (into {} (for [[aid a] actors] [aid (merge {:pc :start :locals {}} a)]))}]
    (reduce (fn [w [b spec]]
              (let [[c m] (if (vector? spec) spec [spec :ancestry])
                    [w r] (fresh-rev w)]
                (-> w (assoc-in [:heads b] {:commit c :rev r :mode m})
                    (update-in [:branches :val] conj b))))
            w heads)))
