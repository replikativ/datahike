(ns gcmodel.run
  "Scenarios from the contract reviews. Each runs with the full rules (must be
  safe) and with the rule it motivates switched off (must find a violation)."
  (:require [gcmodel.core :as m]))

(def scenarios
  [{:name "fork a pinned snapshot, then release the pin (round 1 #1)"
    :world {:objs {:n0 [] :c0 [:n0] :n1 [] :c1 [:n1]}
            :heads {:main :c0} :pins {:p :c1}
            :actors {:fork {:type :forker :source [:root :p] :dest :b}
                     :rel {:type :releaser :root :p}
                     :gc {:type :collector}}}
    :weaken {:root-ops false :capture :single}}

   {:name "handoff chain returns roots to equal values (round 2 #1, ABA)"
    :world {:objs {:n0 [] :c0 [:n0] :n1 [] :c1 [:n1]}
            :heads {:main :c0} :pins {:p :c1}
            :actors {:fork {:type :forker :source [:root :p] :dest :b}
                     :rel {:type :releaser :root :p}
                     :pin2 {:type :rooter :source [:branch :b] :mode :snapshot :dest :q}
                     :del {:type :deleter :branch :b}
                     :gc {:type :collector}}}
    :weaken {:root-ops false :capture :values}}

   {:name "merge names a deleted branch's commit as parent (round 4 #1)"
    :world {:objs {:n0 [] :c0 [:n0] :nx [] :cx [:nx]}
            :heads {:main :c0 :x :cx}
            :actors {:del {:type :deleter :branch :x}
                     :merge {:type :writer :branch :main :extra [:cx]}
                     :gc {:type :collector}}}
    :weaken {:root-ops false}}

   {:name "writer pauses between first write and head CAS (#960)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:w {:type :writer :branch :main}
                     :gc {:type :collector}}
            :params {:max-clock 7}}
    :weaken {:window false}}

   {:name "sweep cutoff taken after the capture instead of before (round 1 #2)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:w {:type :writer :branch :main}
                     :gc {:type :collector}}}
    :weaken {:frozen-cutoff false}}

   {:name "ordinary commits during capture (no root operation)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:w1 {:type :writer :branch :main}
                     :w2 {:type :writer :branch :main}
                     :gc {:type :collector}}}
    :weaken {:floor false}}

   ;; v6: the edge-introduction rule. C is pinned snapshot-only; its parent A
   ;; and A's page are unretained.
   {:name "merge names a pinned commit by bare id (round 5 #1)"
    :world {:objs {:n0 [] :c0 [:n0] :a [] :A [:a] :n [] :C {:refs [:n] :parents {:A :ancestry}}}
            :heads {:main :c0} :pins {:p :C}
            :actors {:merge {:type :writer :branch :main :extra [:C]}
                     :gc {:type :collector}}}
    :weaken {:same-mode false}}

   {:name "merge from a branch forked from a pin (round 5 #1)"
    :world {:objs {:n0 [] :c0 [:n0] :a [] :A [:a] :n [] :C {:refs [:n] :parents {:A :ancestry}}}
            :heads {:main :c0 :b [:C :snapshot]}
            :actors {:merge {:type :writer :branch :main :merge-from :b}
                     :gc {:type :collector}}}
    :weaken {:typed-parents false}}

   {:name "ref with ancestry created from a snapshot pin (round 5 #1)"
    :world {:objs {:n0 [] :c0 [:n0] :a [] :A [:a] :n [] :C {:refs [:n] :parents {:A :ancestry}}}
            :heads {:main :c0} :pins {:p :C}
            :actors {:ref {:type :rooter :source [:root :p] :mode :ancestry :dest :r}
                     :gc {:type :collector}}}
    :weaken {:mode-monotone false}}

   {:name "checkpoint lists an old unreachable page (round 5 #2)"
    :world {:objs {:n0 [] :c0 [:n0] :orphan []}
            :heads {:main :c0}
            :actors {:ck {:type :rooter :source [:keys [:orphan]] :fresh 1 :dest :ck}
                     :gc {:type :collector}}}
    :weaken {:key-proof false}}

   {:name "lease renewed after expiry (round 5 #3)"
    :world {:objs {:n0 [] :c0 [:n0] :n1 [] :c1 [:n1]}
            :heads {:main :c0}
            :roots {:p {:targets #{:c1} :mode :snapshot :expires 1}}
            :actors {:renew {:type :renewer :root :p :until 10}
                     :gc {:type :collector}}}
    :weaken {:lease-by-presence false}}

   {:name "external generation sealed before the capture (round 5 #4)"
    :world {:objs {:n0 [] :c0 [:n0]}
            :heads {:main :c0}
            :actors {:ew {:type :ext-writer :branch :main}
                     :gc {:type :collector}
                     :owner {:type :owner}}}
    :weaken {:ext-hold false}}])

(defn- summarize [r]
  (if (:violation r)
    (str "VIOLATION (" (:violation r) " deleted while reachable) after "
         (count (:trace r)) " steps")
    (str "safe, " (:states r) " states")))

(defn -main
  "Runs all scenarios, or those whose 1-based indices are given."
  [& idx]
  (let [ok (atom true)
        pick (if (seq idx)
               (map #(nth scenarios (dec (parse-long %))) idx)
               scenarios)]
    (doseq [{:keys [name world weaken]} pick]
      (let [full (m/explore (m/world world))
            weak (m/explore (m/world (update world :rules merge weaken)))]
        (println name)
        (println "  full rules:      " (summarize full))
        (println "  without" (pr-str weaken) ":" (summarize weak))
        (when (:violation full)
          (reset! ok false)
          (println "  TRACE:" (pr-str (:trace full))))
        (when-not (:violation weak)
          (reset! ok false)
          (println "  expected a counterexample with the rule off"))))
    (shutdown-agents)
    (System/exit (if @ok 0 1))))
