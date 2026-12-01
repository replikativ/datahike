(ns dump-cases
  "Dumps across runtimes. `export` writes a database with every numeric value
  type through `export-db`; `import` reads a dump written by either runtime
  through `import-db` and checks that values keep their class, bits and scale."
  (:require [datahike.api :as d]
            [datahike.migrate :as m]))

(def schema
  [{:db/ident :x/name :db/valueType :db.type/string :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :x/double :db/valueType :db.type/double :db/cardinality :db.cardinality/one}
   {:db/ident :x/float :db/valueType :db.type/float :db/cardinality :db.cardinality/one}
   {:db/ident :x/bigdec :db/valueType :db.type/bigdec :db/cardinality :db.cardinality/one}
   {:db/ident :x/bigint :db/valueType :db.type/bigint :db/cardinality :db.cardinality/one}
   {:db/ident :x/inst :db/valueType :db.type/instant :db/cardinality :db.cardinality/one}
   {:db/ident :x/ref :db/valueType :db.type/ref :db/cardinality :db.cardinality/many}])

(def data
  [{:x/name "a" :x/double 1.5 :x/float (float 0.25) :x/bigdec 19.990M
    :x/bigint 123456789012345678901234567890N :x/inst #inst "2026-11-30T00:00:00.000-00:00"}
   ;; Jolt holds a bigint in the long range as a Long, so 5N is not checked.
   {:x/name "b" :x/double -0.0 :x/float (float -2.5) :x/bigdec -1E+400M :x/bigint 5N
    :x/ref [[:x/name "a"]]}])

(defn- config [] {:store {:backend :memory :id (random-uuid)} :schema-flexibility :write :keep-history? true})

(defn- double-bits [x] (Double/doubleToRawLongBits x))

(defn -main [mode dir]
  (case mode
    "export"
    (let [conn (d/connect (d/create-database (config)))]
      (d/transact conn schema)
      (d/transact conn data)
      (m/export-db @conn dir {:compression :none})
      (println "Exported" (count (d/datoms @conn :eavt)) "datoms to" dir))

    "import"
    (let [conn (d/connect (d/create-database (config)))]
      (m/import-db conn dir)
      (let [pull #(d/pull @conn '[:x/name :x/double :x/float :x/bigdec :x/bigint :x/inst {:x/ref [:x/name]}]
                          [:x/name %])
            a (pull "a")
            b (pull "b")]
        (assert (= (double-bits 1.5) (double-bits (:x/double a))) (str "double " a))
        (assert (= (double-bits -0.0) (double-bits (:x/double b))) (str "negative zero " b))
        (assert (and (instance? Float (:x/float a)) (= (float 0.25) (:x/float a))) (str "float " a))
        (assert (and (instance? Float (:x/float b)) (= (float -2.5) (:x/float b))) (str "float " b))
        (assert (and (= 19.990M (:x/bigdec a)) (= 3 (.scale ^BigDecimal (:x/bigdec a)))) (str "bigdec scale " a))
        (assert (= -1E+400M (:x/bigdec b)) (str "bigdec exponent " b))
        (assert (= 123456789012345678901234567890N (:x/bigint a)) (str "bigint " a))
        (assert (= #inst "2026-11-30T00:00:00.000-00:00" (:x/inst a)) (str "instant " a))
        (assert (= [{:x/name "a"}] (:x/ref b)) (str "ref " b))
        (println "Imported" dir)))))
