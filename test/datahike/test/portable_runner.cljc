(ns datahike.test.portable-runner
  (:require #?(:clj [clojure.test :as t]
               :cljs [cljs.test :as t :include-macros true])
            [datahike.test.datom-test]
            [datahike.test.dependency-tracking-test]
            [datahike.test.filter-test]
            [datahike.test.index-test]
            [datahike.test.query-resource-additional-test]))

(defn- successful-run? [summary]
  (and (pos? (:test summary)) (t/successful? summary)))

#?(:cljs
   (defmethod t/report [::t/default :end-run-tests] [summary]
     (when-not (successful-run? summary)
       (set! js/process.exitCode 1))))

(defn -main [& _]
  (let [summary (t/run-tests 'datahike.test.datom-test
                             'datahike.test.dependency-tracking-test
                             'datahike.test.filter-test
                             'datahike.test.index-test
                             'datahike.test.query-resource-additional-test)]
    #?(:clj (do (shutdown-agents)
                (when-not (successful-run? summary)
                  (System/exit 1))))))
