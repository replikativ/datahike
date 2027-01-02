(ns datahike.test.cbor-values-test
  "The bytes of values that have their own form, the same on every runtime."
  (:require [boring.core :as boring]
            [boring.data :as bdata]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [datahike.cbor.elements :as elements]
            [datahike.cbor.nodes :as nodes]
            [datahike.datom :as dd]
            [datahike.time :as time]
            #?(:cljs [fress.impl.bigdec :as fbd])))

(def ^:private opts
  {:registry (elements/install-value-handlers (boring/tag-registry)) :stringref false})

(defn- hex [bs]
  (str/join (map (fn [b]
                   (let [s #?(:clj (Integer/toHexString (bit-and b 0xff)) :cljs (.toString b 16))]
                     (if (= 1 (count s)) (str "0" s) s)))
                 (seq bs))))

(defn- date [ms] #?(:clj (java.util.Date. (long ms)) :cljs (js/Date. ms)))

(defn- decimal [unscaled scale]
  #?(:clj  (BigDecimal. (BigInteger. ^String unscaled) (int scale))
     :cljs (fbd/bigdec (js/BigInt unscaled) scale)))

(deftest values-have-one-form
  (doseq [[value bytes] [[(date 0)              "d903e9a201002200"]
                         [(date 1766700000123)  "d903e9a2011a694db3e022187b"]
                         [(date -1)             "d903e9a20120221903e7"]
                         ;; the last date of JavaScript, far after the year 9999
                         [(date 8640000000000000) "d903e9a2011b000007dba82180002200"]
                         [(time/of-epoch 1766700000 123456789) "d903e9a2011a694db3e0281a075bcd15"]
                         ;; the fraction is there even if it is zero: it says the type
                         [(time/of-epoch -1 0)  "d903e9a201202800"]
                         [(time/parse-date "2026-12-26") "d86419514d"]
                         [(time/parse-date "1969-12-31") "d86420"]
                         [(decimal "12345" 2)   "c48221193039"]
                         [(decimal "-5" 0)      "c4820024"]
                         [(decimal "7" -3)      "c4820307"]
                         [(decimal "123456789012345678901234567890" 5)
                          "c48224c24d018ee90ff6c373e0ee4e3f0ad2"]]
          :let [encoded (boring/encode value opts)]]
    (is (= bytes (hex encoded)) (str value))
    (is (= value (boring/decode encoded opts)) (str value))))

(deftest datoms-are-columns-of-differences
  (let [e0 17592186044500, t0 13194139533315
        fields (juxt :e :a :v :tx :added)
        datoms [(dd/datom e0 2048 "Ada" t0 true)
                (dd/datom e0 2049 1.5 (+ t0 2) true)
                (dd/datom (+ e0 1) 2048 "Bob" (+ t0 1) false)
                (dd/datom (+ e0 1) 2049 2.0 (+ t0 1) true)
                (dd/datom 3 2050 [1.0 1] t0 true)]
        floats #?(:clj nil :cljs (atom {2049 true 2050 #{0}}))
        columns (nodes/datoms->columns datoms (elements/stored-value floats))]
    (is (= [[e0 0 1 0 (- 3 e0 1)] [2048 1 -1 1 1] [(* 2 t0) 4 -1 -1 -2]]
           (mapv columns [0 1 3])))
    (is (= "8563416461fb3ff800000000000063426f62fb400000000000000082fb3ff000000000000001"
           (hex (boring/encode (columns 2) opts)))
        "a double is written as one, also if it is integral")
    (is (= (map fields datoms)
           (map fields (nodes/columns->datoms (boring/decode (boring/encode columns opts) opts)))))))

(defn- refusal [form]
  (try (boring/decode (boring/encode form {:stringref false}) opts)
       (catch #?(:clj Throwable :cljs :default) e (:type (ex-data e)))))

(deftest other-forms-of-a-date-or-decimal-are-refused
  (doseq [form [{1 0} {1 0 -9 -1} {1 0 -9 1000000000} {1 0 -9 0 -3 0} {1 0 -3 1000} {1 0 -3 -1} {1 0.5 -3 0} {1 0 -3 0 2 0} [0 0] "2026"
                #?(:clj {1 9223372036854775 -3 808})]]
    (is (= :datahike.cbor/invalid-value (refusal (bdata/tagged-value 1001 form))) (pr-str form)))
  (is (= :datahike.cbor/invalid-value (refusal (bdata/tagged-value 100 "2026-12-27"))))
  (doseq [parts [[0 123 456] [0 "123"] [0.5 123] [0]]]
    (is (#{:datahike.cbor/invalid-value :boring/bad-tag-content} (refusal (bdata/tagged-value 4 parts)))
        (pr-str parts))))

(deftest damaged-nodes-are-refused
  (let [opts   {:registry (nodes/install (boring/tag-registry) {:default-bf 8})}
        datom  [1 2048 "Ada" 26388279066626]
        columns (fn [& datoms] (apply mapv vector datoms))
        leaf   {:branching-factor 8 :datoms (columns datom)}
        branch (assoc leaf :level 1 :subtree-count 1 :addresses [(random-uuid)])
        read   (fn [frame-name blob]
                 (try (boring/decode (boring/encode (bdata/tagged-value 27 [frame-name blob])) opts)
                      (catch #?(:clj Throwable :cljs :default) e (:type (ex-data e)))))]
    (doseq [[frame-name blob] [[nodes/leaf-name leaf] [nodes/branch-name branch]]
            :let [refused #(is (= :datahike.cbor/invalid-node (read frame-name %)) (pr-str %))]]
      (is (not (keyword? (read frame-name blob))) "as written")
      (refused (dissoc blob :datoms))
      (doseq [bad [[] [[] [] [] []] {} (pop (columns datom)) (conj (columns datom) [true])
                   (update (columns datom) 1 pop) (assoc (columns datom) 2 "A")
                   (columns (assoc datom 0 "1")) (columns (assoc datom 1 nil)) (columns (assoc datom 1 :name))
                   (columns (assoc datom 2 nil)) (columns (assoc datom 3 nil))
                   (columns (assoc datom 0 -1)) (columns datom (assoc datom 1 -2049)) (columns (assoc datom 3 -3))]]
        (refused (assoc blob :datoms bad))))
    (doseq [bad [(dissoc branch :addresses) (assoc branch :addresses []) (assoc branch :addresses [nil])
                 (dissoc branch :level)]]
      (is (= :datahike.cbor/invalid-node (read nodes/branch-name bad)) (pr-str bad)))))
