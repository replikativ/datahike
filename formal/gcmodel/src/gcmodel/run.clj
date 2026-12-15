(ns gcmodel.run
  "Scenarios from the contract reviews. Each runs with the full rules, which
  must be safe and must let the actors in `:must-publish` publish in some
  interleaving, and with the rule it motivates switched off, which must find a
  violation. `:alone` lists switches that are also run one at a time, for
  information: a scenario weakened by two switches at once does not show that
  either alone is needed."
  (:require [gcmodel.core :as m]))

;; G <- C1 <- C, dated: under a cutoff of -2, C keeps C1 but not G's page g.
(def ^:private audit-history
  {:g {:born -10} :G {:refs [:g] :born -10}
   :n1 {:born -5} :C1 {:refs [:n1] :parents {:G :ancestry} :born -5}
   :n {:born 0} :C {:refs [:n] :parents {:C1 :ancestry} :born 0}})

;; C is a commit whose parent A owns page a; n is C's own page.
(def ^:private pinned-history
  {:n0 [] :c0 [:n0] :a [] :A [:a] :n [] :C {:refs [:n] :parents {:A :ancestry}}})

(def scenarios
  [{:name "fork a pinned snapshot, then release the pin (round 1 #1)"
    :world {:objs {:n0 [] :c0 [:n0] :n1 [] :c1 [:n1]}
            :heads {:main :c0} :pins {:p :c1}
            :actors {:fork {:type :forker :source [:root :p] :dest :b}
                     :rel {:type :releaser :root :p}
                     :gc {:type :collector}}}
    :must-publish #{:fork}
    ;; The intent alone prevents it; the reread alone does not.
    :weaken {:root-ops false}
    :alone [{:capture :single}]}

   {:name "handoff chain returns roots to equal values (round 2 #1, ABA)"
    :world {:objs {:n0 [] :c0 [:n0] :n1 [] :c1 [:n1]}
            :heads {:main :c0} :pins {:p :c1}
            :actors {:fork {:type :forker :source [:root :p] :dest :b}
                     :rel {:type :releaser :root :p}
                     :pin2 {:type :rooter :source [:branch :b] :mode :snapshot :dest :q}
                     :del {:type :deleter :branch :b}
                     :gc {:type :collector}}}
    :must-publish #{:fork :pin2}
    :weaken {:root-ops false :capture :values}
    :alone [{:root-ops false} {:capture :values}]}

   {:name "merge names a deleted branch's commit as parent (round 4 #1)"
    :world {:objs {:n0 [] :c0 [:n0] :nx [] :cx [:nx]}
            :heads {:main :c0 :x :cx}
            :actors {:del {:type :deleter :branch :x}
                     :merge {:type :writer :branch :main :extra [:cx]}
                     :gc {:type :collector}}}
    :must-publish #{:merge}
    :weaken {:root-ops false}}

   {:name "writer pauses between first write and head CAS (#960)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:w {:type :writer :branch :main}
                     :gc {:type :collector}}
            :params {:max-clock 7}}
    :must-publish #{:w}
    :weaken {:window false}}

   {:name "sweep cutoff taken after the capture instead of before (round 1 #2)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:w {:type :writer :branch :main}
                     :gc {:type :collector}}}
    :must-publish #{:w}
    :weaken {:frozen-cutoff false}}

   {:name "ordinary commits during capture (no root operation)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:w1 {:type :writer :branch :main}
                     :w2 {:type :writer :branch :main}
                     :gc {:type :collector}}}
    :must-publish #{:w1 :w2}
    :weaken {:floor false}}

   ;; v6: the edge-introduction rule.
   {:name "merge names a pinned commit by bare id (round 5 #1)"
    :world {:objs pinned-history
            :heads {:main :c0} :pins {:p :C}
            :actors {:merge {:type :writer :branch :main :extra [:C]}
                     :gc {:type :collector}}}
    :must-publish #{}
    :weaken {:same-mode false}}

   {:name "merge from a branch forked from a pin (round 5 #1)"
    :world {:objs pinned-history
            :heads {:main :c0 :b [:C :snapshot]}
            :actors {:merge {:type :writer :branch :main :merge-from :b}
                     :gc {:type :collector}}}
    :must-publish #{:merge}
    :weaken {:typed-parents false}}

   {:name "ref with ancestry created from a snapshot pin (round 5 #1)"
    :world {:objs pinned-history
            :heads {:main :c0} :pins {:p :C}
            :actors {:ref {:type :rooter :source [:root :p] :mode :ancestry :dest :r}
                     :gc {:type :collector}}}
    :must-publish #{:ref}
    :weaken {:mode-monotone false}}

   {:name "checkpoint lists an old unreachable page (round 5 #2)"
    :world {:objs {:n0 [] :c0 [:n0] :orphan []}
            :heads {:main :c0}
            :actors {:ck {:type :rooter :source [:keys [:orphan]] :fresh 1 :dest :ck}
                     :gc {:type :collector}}}
    :must-publish #{}
    :weaken {:key-proof false}}

   {:name "lease renewed after expiry (round 5 #3)"
    :world {:objs {:n0 [] :c0 [:n0] :n1 [] :c1 [:n1]}
            :heads {:main :c0}
            :roots {:p {:targets #{:c1} :mode :snapshot :expires 1}}
            :actors {:renew {:type :renewer :root :p :until 10}
                     :gc {:type :collector}}}
    :must-publish #{:renew}
    :weaken {:lease-by-presence false}}

   {:name "external generation sealed before the capture (round 5 #4)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:ew {:type :ext-writer :branch :main}
                     :gc {:type :collector}
                     :owner {:type :owner}}}
    :must-publish #{:ew}
    :weaken {:ext-hold false}}

   ;; v7
   {:name "an older report overwrites the one that released a hold (round 6 P1)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:ew {:type :ext-writer :branch :main}
                     :gc1 {:type :collector}
                     :gc2 {:type :collector}
                     :owner {:type :owner}}
            ;; Two collectors, an external writer and the owner exceed 90
            ;; minutes at the default bound. The schedule is about report
            ;; epochs, not ages, and the weakened rule fails at bound 3.
            :params {:max-clock 3}}
    :must-publish #{:ew}
    :weaken {:report-epoch false}}

   {:name "merge reads a stale head under a withdrawn name (round 6 P1)"
    :world {:objs {:n0 [] :c0 [:n0] :n [] :X [:n]}
            :heads {:main :c0 :b :X} :stale #{:b}
            :actors {:gc {:type :collector}
                     :merge {:type :writer :branch :main :merge-from :b}
                     :fork {:type :forker :source [:branch :main] :dest :b}}}
    :must-publish #{:merge :fork}
    :weaken {:coherent-source false}}

   {:name "root operation publishes after its intent expired (round 6 model)"
    :world {:objs {:n0 [] :c0 [:n0] :n [] :C [:n]}
            :heads {:main :c0 :b :C}
            :actors {:merge {:type :writer :branch :main :merge-from :b}
                     :del {:type :deleter :branch :b}
                     :gc {:type :collector}}}
    :must-publish #{:merge}
    :weaken {:window-from-intent false}}

   {:name "merge of a branch whose head is already in the destination's history (round 6 P2)"
    :world {:objs pinned-history
            :heads {:main :C :b [:C :snapshot]}
            :actors {:merge {:type :writer :branch :main :merge-from :b}}}
    :must-publish #{:merge}
    :weaken {:parent-join false}}

   ;; v8
   {:name "bare-id fork validated under the old retention cutoff (round 7 P1)"
    :world {:objs {:p {:born -5} :C {:refs [:p] :born -5}
                   :n1 {:born -3} :c1 {:refs [:n1] :parents {:C :ancestry} :born -3}
                   :n2 {:born 0} :c2 {:refs [:n2] :parents {:c1 :ancestry} :born 0}}
            :heads {:main :c2}
            :actors {:fork {:type :forker :source [:commit :C] :dest :b}
                     :gc {:type :collector}}
            :params {:retention 2}}
    :must-publish #{:fork}
    :weaken {:hwm-before-capture false}}

   {:name "checkpoint lists a covered page (positive)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:ck {:type :rooter :source [:keys [:n0]] :fresh 1 :dest :ck}
                     :gc {:type :collector}}}
    :must-publish #{:ck}
    :weaken nil}

   ;; v10: arm takeover, the control record in the capture, clock skew
   {:name "collector pauses past its arm's expiry; a fork takes the arm over (v10)"
    :world {:objs {:n0 [] :c0 [:n0] :n1 [] :c1 [:n1]}
            :heads {:main :c0} :pins {:p :c1}
            :actors {:fork {:type :forker :source [:root :p] :dest :b}
                     :rel {:type :releaser :root :p}
                     :gc {:type :collector}}}
    :must-publish #{:fork}
    :weaken {:capture-control false}}

   {:name "a root operation takes over a crashed collector's arm (v10, progress)"
    :world {:objs {:n0 [] :c0 [:n0] :n1 [] :c1 [:n1]}
            :heads {:main :c0} :pins {:p :c1}
            :control {:armed :crashed :armed-at 0}
            ;; no live collector: only the fork's own takeover can unblock it
            :actors {:fork {:type :forker :source [:root :p] :dest :b}}}
    :must-publish #{:fork}
    :weaken nil
    ;; a progress property, not safety: without takeover nothing publishes
    :blocked-without {:arm-takeover false}}

   {:name "a writer's clock runs S behind the collector's (v10)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:w {:type :writer :branch :main :off :behind}
                     :gc {:type :collector}}
            :params {:S 1 :F 4}}
    :must-publish #{:w}
    ;; W + D + S < F is the boundary: with F = 3 = W + D + S the writer's
    ;; staged node looks old enough to the collector before its head lands
    ;; (F = 3 is safe at S = 0, scenario 4)
    :weaken-params {:F 3}}

   {:name "a root operation's clock runs S behind the collector's (v10)"
    :world {:objs {:n0 [] :c0 [:n0] :n [] :C [:n]}
            :heads {:main :c0 :b :C}
            :actors {:merge {:type :writer :branch :main :merge-from :b :off :behind}
                     :del {:type :deleter :branch :b}
                     :gc {:type :collector}}
            :params {:S 2 :F 5}}
    :must-publish #{:merge}
    :weaken {:skew-margin false}}

   ;; v11: per-branch windows
   {:name "fork a short-window branch into a :forever audit branch (round 8 P1)"
    :world {:objs {:n0 [] :c0 [:n0]
                   :g {:born -10} :G {:refs [:g] :born -10}
                   :n1 {:born -5} :C1 {:refs [:n1] :parents {:G :ancestry} :born -5}
                   :n {:born 0} :C {:refs [:n] :parents {:C1 :ancestry} :born 0}}
            :heads {:main :c0 :b :C}
            :marks {:b -2}
            :actors {:fork {:type :forker :source [:branch :b] :dest :audit}
                     :gc {:type :collector}}
            :params {:windows {:b 2 :audit :forever}}}
    :must-publish #{:fork}
    :weaken {:edge-floor false}}

   {:name "merge a short-window branch into a :forever audit branch (round 8 P1)"
    :world {:objs {:n0 [] :c0 [:n0]
                   :g {:born -10} :G {:refs [:g] :born -10}
                   :n1 {:born -5} :C1 {:refs [:n1] :parents {:G :ancestry} :born -5}
                   :n {:born 0} :C {:refs [:n] :parents {:C1 :ancestry} :born 0}}
            :heads {:audit :c0 :b :C}
            :marks {:b -2}
            :actors {:merge {:type :writer :branch :audit :merge-from :b}
                     :gc {:type :collector}}
            :params {:windows {:b 2 :audit :forever}}}
    :must-publish #{:merge}
    :weaken {:edge-floor false}}

   ;; round 9: an audit head that already carries a floor of -2 at C
   {:name "merge binds the floor read after its source head moved (round 9 P1)"
    :world {:objs (assoc audit-history :c0 [:n0] :n0 [])
            :heads {:audit [:C :ancestry -2] :x :c0}
            :actors {:merge {:type :writer :branch :x :merge-from :audit}
                     :w {:type :writer :branch :audit}
                     :gc {:type :collector}}
            :params {:windows {:audit :forever :x :forever}}}
    :must-publish #{:merge :w}
    :weaken {:bound-floor false}}

   {:name "an external generation commit drops its head's floor (round 9 P1)"
    :world {:objs audit-history
            :heads {:audit [:C :ancestry -2]}
            :actors {:ew {:type :ext-writer :branch :audit}
                     :gc {:type :collector}}
            :params {:windows {:audit :forever}}}
    :must-publish #{:ew}
    :weaken {:floor-on-base false}}

   {:name "bare-id fork of a commit reached through a floored edge (round 9 P1)"
    :world {:objs (assoc audit-history :nN [] :N {:refs [:nN] :parents {:C [:ancestry -2]}})
            :heads {:audit :N}
            :actors {:fork {:type :forker :source [:commit :C] :dest :y}
                     :gc {:type :collector}}
            :params {:windows {:audit :forever :y :forever}}}
    :must-publish #{:fork}
    :weaken {:target-cutoff false}}

   {:name "fork a :forever branch that inherited a floor (round 10 P1)"
    :world {:objs audit-history
            :heads {:audit [:C :ancestry -2]}
            :actors {:fork {:type :forker :source [:branch :audit] :dest :audit2}
                     :gc {:type :collector}}
            :params {:windows {:audit :forever :audit2 :forever}}}
    :must-publish #{:fork}
    :weaken {:edge-floor false}}])

;; ---------------------------------------------------------------------------
;; 0.9 commit layout (design note 7.1-7.9 on design/0.9-format). Worlds are
;; built by `m/world09`; `:goal` is a weak liveness check (some interleaving
;; reaches it).

(def ^:private M {:schema :s :writer :wr})

;; Checkpoint K (root r over leaf l), then delta commits A1, A2, A3 on one
;; line: Ai names K's root, the gap since K, and the node ni its delta wrote.
(def ^:private line09
  {:l [] :r [:l] :s [] :wr []
   :K {:roots #{:r} :meta M :cp true :gap [] :delta #{}}
   :n1 [] :A1 {:roots #{:r} :meta M :gap [] :delta #{:n1} :parents {:K :ancestry}}
   :n2 [] :A2 {:roots #{:r} :meta M :gap [:A1] :delta #{:n2} :parents {:A1 :ancestry}}
   :n3 [] :A3 {:roots #{:r} :meta M :gap [:A1 :A2] :delta #{:n3} :parents {:A2 :ancestry}}})

(defn- gone? [& ids] (fn [w] (not-any? #(contains? (:objs w) %) ids)))

(def scenarios09
  [{:name "0.9: a commit's gap names its parent's record, which only the head's copy carries"
    :world {:objs (select-keys line09 [:l :r :s :wr :K :n1 :A1])
            :heads {:main :A1}
            :actors {:w {:type :writer09 :branch :main}
                     :gc {:type :collector}}}
    :must-publish #{:w}
    :weaken {:head-names-record false}}

   {:name "0.9 (d): delete a branch that another forked from at a delta commit"
    :world {:objs line09
            :heads {:x :A3 :y :A2}
            :actors {:del {:type :deleter :branch :x}
                     :w {:type :writer09 :branch :y}
                     :gc {:type :collector}}}
    :must-publish #{:w}
    :goal (gone? :A3 :n3)
    :weaken {:head-names-record false}}

   {:name "0.9 (d): ... and the fork's first commit is a checkpoint (7.9)"
    :world {:objs line09
            :heads {:x :A3 :y :A2}
            :actors {:del {:type :deleter :branch :x}
                     :w {:type :writer09 :branch :y :checkpoint true}
                     :gc {:type :collector}}}
    :must-publish #{:w}
    :goal (gone? :A3 :n3)
    :weaken {:head-names-record false}}

   {:name "0.9 (e): a commit inside the window names expired commits in its gap"
    :world {:objs (-> line09
                      (assoc-in [:K :born] -10) (assoc-in [:A1 :born] -9) (assoc-in [:A2 :born] -8)
                      (assoc-in [:A3 :born] 0) (assoc :n3 {:born 0}))
            :heads {:main :A3}
            :actors {:w {:type :writer09 :branch :main}
                     :gc {:type :collector}}
            :params {:retention 2}}
    :must-publish #{:w}
    ;; K is outside the window and in no gap: expiry collects its record
    :goal (gone? :K)
    :weaken {:gap-replay false}}

   {:name "0.9 (b): a reader of a records-off head that a checkpoint replaced"
    :world {:objs {:l [] :r [:l] :s [] :wr [] :n1 []}
            :heads {:main {:off true :roots #{:r} :meta M :delta #{:n1}}}
            :actors {:rd {:type :reader :branch :main}
                     :w {:type :writer09 :branch :main :checkpoint true}
                     :gc {:type :collector}}}
    :must-publish #{:w}
    :goal (gone? :r :n1)
    :weaken {:retired-list false}}

   {:name "0.9 (b): the reader guarantee RW - (W + D + S) is tight"
    :world {:objs {:l [] :r [:l] :s [] :wr [] :n1 []}
            :heads {:main {:off true :roots #{:r} :meta M :delta #{:n1}}}
            :actors {:rd {:type :reader :branch :main}
                     :w {:type :writer09 :branch :main :checkpoint true}
                     :gc {:type :collector}}}
    :must-publish #{:w}
    ;; the retirement stamp is taken at the attempt's first write, so the
    ;; head lands up to W + D later: one more tick of guarantee fails
    :weaken-params {:G 2}}

   {:name "0.9 (c): a writer resends its record's bytes after a pause"
    :world {:objs (select-keys line09 [:l :r :s :wr :K :n1 :A1])
            :heads {:main :A1}
            :actors {:w {:type :writer09 :branch :main :resend true}
                     :gc {:type :collector}}}
    :must-publish #{:w}
    :weaken {:resend-window-check false}}

   {:name "0.9: ambiguous head acknowledgement, fence and retry (7.6)"
    :world {:objs (select-keys line09 [:l :r :s :wr :K :n1 :A1])
            :heads {:main :A1}
            :actors {:w {:type :writer09 :branch :main :ambiguous true}
                     :gc {:type :collector}}
            :params {:W 2 :F 4 :max-clock 5}}
    :must-publish #{:w}
    :weaken {:retry-window-from-first-write false}}

   {:name "0.9 (a): a pinned delta commit outside the window, after its branch checkpointed"
    :world {:objs (-> line09
                      (assoc-in [:K :born] -10) (assoc-in [:A1 :born] -9) (assoc-in [:A2 :born] -8)
                      (assoc-in [:A3 :born] -7))
            :heads {:main :A3} :pins {:p :A2}
            :actors {:w {:type :writer09 :branch :main :checkpoint true}
                     :gc {:type :collector}}
            :params {:retention 2}}
    :must-publish #{:w}
    ;; A3 leaves the window and the retired list; the pin keeps A2's replay
    ;; closure, which includes the gap record A1
    :goal (gone? :A3 :n3 :K)
    :weaken {:gap-replay false}}

   {:name "0.9 (b): a reader of a records-on head at window zero that a checkpoint replaced"
    :world {:objs (select-keys line09 [:l :r :s :wr :K :n1 :A1 :n2 :A2])
            :heads {:main :A2}
            :actors {:rd {:type :reader :branch :main}
                     :w {:type :writer09 :branch :main :checkpoint true}
                     :gc {:type :collector}}
            :params {:retention 0}}
    :must-publish #{:w}
    :goal (gone? :r :A1 :A2 :n1 :n2)
    :weaken {:retired-list false}}

   {:name "0.9 (b): a checkpoint replaces the commit-graph index root (7.9)"
    :world {:objs {:l [] :r [:l] :il [] :ix [:il] :s [] :wr []
                   :K {:roots #{:r :ix} :meta M :cp true :gap [] :delta #{}}
                   :n1 [] :B1 {:roots #{:r :ix} :meta M :gap [] :delta #{:n1} :parents {:K :ancestry}}}
            :heads {:main :B1}
            :actors {:rd {:type :reader :branch :main}
                     :w {:type :writer09 :branch :main :checkpoint true}
                     :gc {:type :collector}}
            :params {:retention 0}}
    :must-publish #{:w}
    ;; the old roots go once retired long enough; the leaves they share with
    ;; the new roots stay (property (a))
    :goal (gone? :r :ix)
    :weaken {:retired-list false}}

   {:name "0.9 (d): fork by commit id from a branch being deleted, then commit on the fork"
    :world {:objs line09
            :heads {:x :A3}
            :actors {:fork {:type :forker :source [:commit :A2] :dest :y}
                     :del {:type :deleter :branch :x}
                     :w {:type :writer09 :branch :y}
                     :gc {:type :collector}}
            :params {:max-clock 3}}
    :must-publish #{:fork :w}
    :weaken {:head-names-record false}}
   {:name "0.9 (b): writers on different clocks; the later one drops a retired entry (8.2)"
    :world {:objs {:l [] :r [:l] :s [] :wr [] :n1 []}
            :heads {:main {:off true :roots #{:r} :meta M :delta #{:n1}}}
            :actors {:rd {:type :reader :branch :main}
                     :a {:type :writer09 :branch :main :checkpoint true :off :behind}
                     :b {:type :writer09 :branch :main :off :ahead}
                     :gc {:type :collector}}
            ;; W + D + S = 3 < F; G = RW - (W + D + S) = 1
            :params {:S 1 :F 4 :RW 4 :max-clock 4}}
    :must-publish #{:a :b}
    :weaken {:retired-drop-margin false}}])

(defn- summarize [r]
  (if (:violation r)
    (str "VIOLATION " (pr-str (:violation r)) " after " (count (:trace r)) " steps")
    (str "safe, " (:states r) " states, published " (pr-str (sort (:published r)))
         (when (contains? r :goal) (str ", goal " (if (:goal r) "reached" "NOT reached"))))))

(defn- run
  ([world rules] (run world rules nil))
  ([world rules params] (run world rules params nil))
  ([world rules params {:keys [v09 goal]}]
   (let [w0 ((if v09 m/world09 m/world)
             (-> world (update :rules merge rules) (update :params merge params)))
         r (m/explore w0 {:goal goal})]
     ;; 0.9 scenarios report a shrunk counterexample
     (cond-> r (and v09 (:trace r)) (update :trace #(m/shrink w0 %))))))

(def all-scenarios (into scenarios (map #(assoc % :v09 true)) scenarios09))

(defn -main
  "Runs all scenarios, or those whose 1-based indices are given."
  [& idx]
  (let [ok (atom true)
        pick (if (seq idx)
               (map #(nth all-scenarios (dec (parse-long %))) idx)
               all-scenarios)]
    (doseq [{:keys [name world weaken weaken-params must-publish alone blocked-without goal] :as sc} pick]
      (let [opts (select-keys sc [:v09])
            full (run world {} nil (assoc opts :goal goal))]
        (println name)
        (println "  full rules:      " (summarize full))
        (when (:violation full)
          (reset! ok false)
          (println "  TRACE:" (pr-str (:trace full))))
        (when-let [missing (and (not (:violation full))
                                (seq (remove (:published full) must-publish)))]
          (reset! ok false)
          (println "  expected to publish:" (pr-str missing)))
        (when (and goal (not (:violation full)) (not (:goal full)))
          (reset! ok false)
          (println "  expected the goal to be reachable"))
        (when (or weaken weaken-params)
          (let [weak (run world weaken weaken-params opts)]
            (println "  without" (pr-str (or weaken weaken-params)) ":" (summarize weak))
            (when-not (:violation weak)
              (reset! ok false)
              (println "  expected a counterexample with the rule off"))))
        (when blocked-without
          (let [r (run world blocked-without nil opts)]
            (println "  without" (pr-str blocked-without) ":" (summarize r))
            (when (or (:violation r) (seq (filter (:published r) must-publish)))
              (reset! ok false)
              (println "  expected no violation and no publication with the rule off"))))
        (doseq [r alone]
          (println "  only" (pr-str r) ":" (summarize (run world r nil opts))))))
    (shutdown-agents)
    (System/exit (if @ok 0 1))))
