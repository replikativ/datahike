(ns ^:no-doc datahike.db.transaction-macros)

(defmacro write-index
  "Thread an index mutation through a database value. The CLJS operation
   can suspend, so keep it outside any update callback."
  [db index op opts & args]
  (if (:ns &env)
    `(let [db# ~db]
       (assoc db# ~index
              (is.simm.partial-cps.async/await (~op (~index db#) ~@args ~opts))))
    `(let [db# ~db]
       (assoc db# ~index (~op (~index db#) ~@args)))))
