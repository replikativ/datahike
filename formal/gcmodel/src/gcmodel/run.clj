(ns gcmodel.run
  "Scenarios from the contract reviews. Each runs with the full rules (must be
  safe) and with the rule it motivates switched off (must find a violation)."
  (:require [gcmodel.core :as m]))

(def scenarios
  [{:name "fork a pinned snapshot, then release the pin (round 1 #1)"
    :world {:objs {:n0 [] :c0 [:n0] :n1 [] :c1 [:n1]}
            :heads {:main :c0} :pins {:p :c1}
            :actors {:fork {:type :forker :source [:pin :p] :dest :b}
                     :rel {:type :releaser :pin :p}
                     :gc {:type :collector}}}
    :weaken {:root-ops false :capture :single}}

   {:name "handoff chain returns roots to equal values (round 2 #1, ABA)"
    :world {:objs {:n0 [] :c0 [:n0] :n1 [] :c1 [:n1]}
            :heads {:main :c0} :pins {:p :c1}
            :actors {:fork {:type :forker :source [:pin :p] :dest :b}
                     :rel {:type :releaser :pin :p}
                     :pin2 {:type :pinner :branch :b :pin :q}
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
    :weaken {:floor false}}])

(defn- summarize [r]
  (if (:violation r)
    (str "VIOLATION (" (:violation r) " deleted while reachable) after "
         (count (:trace r)) " steps")
    (str "safe, " (:states r) " states")))

(defn -main [& _]
  (let [ok (atom true)]
    (doseq [{:keys [name world weaken]} scenarios]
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
