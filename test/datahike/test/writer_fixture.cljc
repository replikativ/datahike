(ns datahike.test.writer-fixture
  "Run the same connection tests through the public writer on both hosts.
   Keep blocking JVM operations on the test thread. On CLJS await the
   default writer and rethrow channel errors for thrown? assertions."
  #?(:cljs (:require [datahike.api]
                     [datahike.test.utils]
                     [datahike.test.async]))
  #?(:cljs (:require-macros [datahike.test.writer-fixture])))

(defmacro deftest [name & body]
  (if (:ns &env)
    `(datahike.test.async/deftest-async ~name ~@body)
    `(clojure.test/deftest ~name ~@body)))

#?(:cljs
   (defn checked [result]
     (when (instance? js/Error result) (throw result))
     (when (nil? result) (throw (js/Error. "Writer test received a closed channel")))
     result))

(defmacro connect [& [cfg]]
  (if (:ns &env)
    `(checked (clojure.core.async/<! (datahike.test.utils/setup-db-async (merge (datahike.test.utils/cfg-template) ~cfg))))
    `(datahike.test.utils/setup-db ~(or cfg {}))))

(defmacro transact [conn data]
  (if (:ns &env)
    `(checked (clojure.core.async/<! (datahike.api/transact! ~conn ~data)))
    `(datahike.api/transact ~conn ~data)))
