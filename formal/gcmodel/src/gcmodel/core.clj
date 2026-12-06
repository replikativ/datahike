(ns gcmodel.core
  "Executable model of the incremental GC contract
  (doc/design/gc-incremental-contract.md).

  A world of immutable objects, mutable keys with revisions, writers, root
  operations and a collector, at the granularity of single storage operations.
  `explore` enumerates every interleaving up to a clock bound and checks, after
  every step, that nothing reachable from a retained root has been deleted.
  Each contract rule has a switch in `:rules`, so a counterexample found with a
  rule off and absent with it on shows what the rule prevents.")

;; ---------------------------------------------------------------------------
;; World

(defn- fresh-rev [w] [(update w :next-rev inc) (:next-rev w)])
(defn- fresh-id [w] [(update w :next-id inc) (keyword (str "o" (:next-id w)))])

(defn- put-obj [w id refs]
  (assoc-in w [:objs id] {:born (:clock w) :refs (set refs)}))

(defn- closure
  "Object ids reachable from `roots` through refs. Ids of deleted objects are
  included, so a caller can see that something reachable is gone."
  [objs roots]
  (loop [todo (vec (remove nil? roots)) seen #{}]
    (if-let [[x & more] (seq todo)]
      (if (seen x)
        (recur (vec more) seen)
        (recur (into (vec more) (get-in objs [x :refs])) (conj seen x)))
      seen)))

(defn retained-roots
  "Commits named by registered branch heads and live pins."
  [w]
  (concat (keep #(get-in w [:heads % :commit]) (get-in w [:branches :val]))
          (vals (get-in w [:pins :val]))))

(defn violation
  "A reachable object that no longer exists, or nil."
  [w]
  (first (remove #(contains? (:objs w) %)
                 (closure (:objs w) (retained-roots w)))))

;; ---------------------------------------------------------------------------
;; Actors. Each step is one storage operation; `step` returns the new world or
;; nil when the actor cannot take that step now (it waits).

(defn- done [w aid] (update w :actors dissoc aid))
(defn- goto [w aid pc & {:as locals}]
  (-> w (assoc-in [:actors aid :pc] pc)
      (update-in [:actors aid :locals] merge locals)))
(defn- rule [w k] (get-in w [:rules k]))

(defn- register-intent
  "Root operations take an intent on the control record, which fails while a
  delete batch is armed (the operation retries later)."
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

(defmulti step (fn [w aid] (get-in w [:actors aid :type])))

;; An ordinary or root-operation commit on `:branch`. `:extra` names commits
;; the new commit references explicitly (a merge parent or a commit pointer).
(defmethod step :writer [w aid]
  (let [{:keys [pc locals branch extra]} (get-in w [:actors aid])
        root-op? (and (seq extra) (rule w :root-ops))]
    (case pc
      :start (if root-op? (register-intent w aid :read-head) (goto w aid :read-head))
      :read-head (let [{:keys [commit rev]} (get-in w [:heads branch])]
                   (if commit
                     (goto w aid (if root-op? :validate :write-node) :base commit :rev rev)
                     (if root-op? (clear-intent w aid) (done w aid))))
      ;; Under an intent no delete can run, so a source retained now stays so.
      :validate (if (every? (closure (:objs w) (retained-roots w)) extra)
                  (goto w aid :write-node)
                  (clear-intent w aid))
      :write-node (let [[w n] (fresh-id w)]
                    (-> w (put-obj n []) (goto aid :write-commit :node n :t0 (:clock w))))
      :write-commit (let [[w k] (fresh-id w)]
                      (-> w (put-obj k (concat [(:node locals) (:base locals)] extra))
                          (goto aid :check :commit k)))
      :check (if (and (rule w :window)
                      (> (- (:clock w) (:t0 locals)) (get-in w [:params :W])))
               (if root-op? (clear-intent w aid) (done w aid))
               (goto w aid :cas :checked-at (:clock w)))
      :cas (if (= (:rev locals) (get-in w [:heads branch :rev]))
             (let [[w r] (fresh-rev w)
                   w (assoc-in w [:heads branch] {:commit (:commit locals) :rev r})]
               (if root-op? (clear-intent w aid) (done w aid)))
             (if root-op? (clear-intent w aid) (done w aid))))))

;; Fork `:source` ([:pin p] or [:branch b]) to a new branch `:dest`.
(defmethod step :forker [w aid]
  (let [{:keys [pc locals source dest]} (get-in w [:actors aid])
        root-op? (rule w :root-ops)]
    (case pc
      :start (if root-op? (register-intent w aid :read-source) (goto w aid :read-source))
      :read-source (let [[kind id] source
                         c (case kind
                             :pin (get-in w [:pins :val id])
                             :branch (when (contains? (get-in w [:branches :val]) id)
                                       (get-in w [:heads id :commit])))]
                     (cond c (goto w aid :write-head :commit c)
                           root-op? (clear-intent w aid)
                           :else (done w aid)))
      :write-head (let [[w r] (fresh-rev w)]
                    (-> w (assoc-in [:heads dest] {:commit (:commit locals) :rev r})
                        (goto aid :register)))
      :register (let [[w r] (fresh-rev w)
                      w (-> w (update-in [:branches :val] conj dest)
                            (assoc-in [:branches :rev] r))]
                  (if root-op? (clear-intent w aid) (done w aid))))))

(defmethod step :releaser [w aid]
  (let [{:keys [pc pin]} (get-in w [:actors aid])
        root-op? (rule w :root-ops)]
    (case pc
      :start (if root-op? (register-intent w aid :release) (goto w aid :release))
      :release (let [[w r] (fresh-rev w)
                     w (-> w (update-in [:pins :val] dissoc pin)
                           (assoc-in [:pins :rev] r))]
                 (if root-op? (clear-intent w aid) (done w aid))))))

;; Fork from a pin: create a pin (root op) on the head of `:branch`.
(defmethod step :pinner [w aid]
  (let [{:keys [pc locals branch pin]} (get-in w [:actors aid])
        root-op? (rule w :root-ops)]
    (case pc
      :start (if root-op? (register-intent w aid :read) (goto w aid :read))
      :read (if-let [c (when (contains? (get-in w [:branches :val]) branch)
                         (get-in w [:heads branch :commit]))]
              (goto w aid :pin :commit c)
              (if root-op? (clear-intent w aid) (done w aid)))
      :pin (let [[w r] (fresh-rev w)
                 w (-> w (assoc-in [:pins :val pin] (:commit locals))
                       (assoc-in [:pins :rev] r))]
             (if root-op? (clear-intent w aid) (done w aid))))))

(defmethod step :deleter [w aid]
  (let [{:keys [pc branch]} (get-in w [:actors aid])
        root-op? (rule w :root-ops)]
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
                    (if root-op? (clear-intent w aid) (done w aid))))))

;; The collector. Capture reads are separate steps: the branch list, each head
;; it names, the pin registry; then, depending on `:capture`, a second pass.
(defn- read-roots
  "One capture pass, as a list of [key value revision] observations taken in
  order. Returns the world with the observations recorded step by step is
  modelled by the caller; here we take the pass atomically per key."
  [w]
  (let [bs (get-in w [:branches :val])]
    {:branches [(get-in w [:branches :val]) (get-in w [:branches :rev])]
     :heads (into {} (for [b bs] [b [(get-in w [:heads b :commit]) (get-in w [:heads b :rev])]]))
     :pins [(get-in w [:pins :val]) (get-in w [:pins :rev])]}))

(defn- captured-roots [cap]
  (concat (keep (fn [[_ [c _]]] c) (:heads cap))
          (vals (first (:pins cap)))))

(defn- same-capture? [mode a b]
  (case mode
    :values (and (= (first (:branches a)) (first (:branches b)))
                 (= (update-vals (:heads a) first) (update-vals (:heads b) first))
                 (= (first (:pins a)) (first (:pins b))))
    :revisions (and (= (second (:branches a)) (second (:branches b)))
                    (= (update-vals (:heads a) second) (update-vals (:heads b) second))
                    (= (second (:pins a)) (second (:pins b))))))

(defmethod step :collector [w aid]
  (let [{:keys [pc locals]} (get-in w [:actors aid])
        root-op? (rule w :root-ops)
        mode (rule w :capture)]
    (case pc
      :start (if root-op?
               (when (and (empty? (get-in w [:control :intents]))
                          (not (get-in w [:control :armed])))
                 (let [[w r] (fresh-rev w)]
                   (-> w (assoc-in [:control :armed] aid)
                       (assoc-in [:control :rev] r)
                       (goto aid :read-branches :attempt 0 :cutoff (:clock w)))))
               (goto w aid :read-branches :attempt 0 :cutoff (:clock w)))
      ;; The first pass is split into two storage reads: the branch list (with
      ;; the heads it names), then the pin registry. Anything can happen between.
      :read-branches (goto w aid :read-pins
                           :pass (dissoc (read-roots w) :pins))
      :read-pins (let [pass (assoc (:pass locals) :pins (:pins (read-roots w)))]
                   (if (= mode :single)
                     (goto w aid :select :cap pass)
                     (goto w aid :reread :cap pass)))
      :reread (let [again (read-roots w)
                    ;; reread the same keys the first pass saw
                    again (assoc again :heads (select-keys (:heads again) (keys (:heads (:cap locals)))))]
                (cond (same-capture? mode (:cap locals) again) (goto w aid :select)
                      (< (:attempt locals) 2) (goto w aid :read-branches :attempt (inc (:attempt locals)))
                      :else (goto w aid :disarm)))
      :select (let [live (closure (:objs w) (captured-roots (:cap locals)))
                    F (get-in w [:params :F])
                    ;; the sweep cutoff is taken before the capture (T0 - F);
                    ;; with :frozen-cutoff off it is taken at selection time
                    t0 (if (rule w :frozen-cutoff) (:cutoff locals) (:clock w))
                    old? (fn [[_ {:keys [born]}]] (>= (- t0 born) F))
                    batch (->> (:objs w)
                               (remove (fn [[id _]] (live id)))
                               (filter (if (rule w :floor) old? (constantly true)))
                               (map key) set)]
                (goto w aid :issue :batch batch))
      ;; Deletes are issued now and land at any later point.
      :issue (-> w (update :inflight into (:batch locals)) (goto aid :disarm))
      :disarm (if root-op?
                (let [[w r] (fresh-rev w)]
                  (-> w (assoc-in [:control :armed] nil)
                      (assoc-in [:control :rev] r) (done aid)))
                (done w aid)))))

;; ---------------------------------------------------------------------------
;; Exploration

(defn- writers-in-flight-ok?
  "The timing assumption: a writer that passed its window check lands its CAS
  within D ticks."
  [w]
  (let [D (get-in w [:params :D])]
    (every? (fn [[_ a]]
              (or (not= :writer (:type a)) (not= :cas (:pc a))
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
              (or (not (rule w :window)) (writers-in-flight-ok? w)))
     [[[:tick] (update w :clock inc)]])))

(defn explore
  "Depth-first search over all interleavings. Returns {:violation trace} for
  the first reachable deleted object, else {:states n}."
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
  {:root-ops true :capture :revisions :floor true :window true
   :delete-writes-head true :frozen-cutoff true})

(defn world
  "`objs`: {id refs} existing at time 0 (old). `heads`: {branch commit}.
  `pins`: {pin commit}. `actors`: {aid {:type ...}}."
  [{:keys [objs heads pins actors rules params]}]
  (let [w {:clock 0 :next-id 0 :next-rev 1000
           :rules (merge full-rules rules)
           :params (merge {:F 3 :W 1 :D 1 :max-clock 6} params)
           :objs (into {} (for [[id refs] objs] [id {:born 0 :refs (set refs)}]))
           :heads {} :branches {:val #{} :rev 0} :pins {:val {} :rev 0}
           :control {:intents #{} :armed nil :rev 0}
           :inflight #{}
           :actors (into {} (for [[aid a] actors] [aid (merge {:pc :start :locals {}} a)]))}
        w (reduce (fn [w [b c]]
                    (let [[w r] (fresh-rev w)]
                      (-> w (assoc-in [:heads b] {:commit c :rev r})
                          (update-in [:branches :val] conj b))))
                  w heads)]
    (-> w (assoc-in [:pins :val] (or pins {}))
        ;; old objects: born long before the clock starts
        (update :objs update-vals #(assoc % :born (- (get-in w [:params :F])))))))
