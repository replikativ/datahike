(ns datahike.test.cbor-values-test
  "The bytes of values that have their own form, the same on every runtime."
  (:require [boring.core :as boring]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [datahike.cbor.elements :as elements]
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
  (doseq [[value bytes] [[(date 0)              "d903e9a201002800"]
                         [(date 1766700000123)  "d903e9a2011a694db3e0281a0754d4c0"]
                         [(date -1)             "d903e9a20120281a3b8b87c0"]
                         ;; the last date of JavaScript, far after the year 9999
                         [(date 8640000000000000) "d903e9a2011b000007dba82180002800"]
                         [(decimal "12345" 2)   "c48221193039"]
                         [(decimal "-5" 0)      "c4820024"]
                         [(decimal "7" -3)      "c4820307"]
                         [(decimal "123456789012345678901234567890" 5)
                          "c48224c24d018ee90ff6c373e0ee4e3f0ad2"]]
          :let [encoded (boring/encode value opts)]]
    (is (= bytes (hex encoded)) (str value))
    (is (= value (boring/decode encoded opts)) (str value))))
