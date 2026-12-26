(ns datahike.cbor.elements
  "The Datom on the wire: the one CBOR handler both codecs share, kept apart
   from `datahike.cbor` so that a peer holding no store (the thin HTTP
   client) can read and write datoms without loading the index code."
  (:require [boring.core :as boring]
            [datahike.datom :as dd]
            [datahike.time :as time]
            #?@(:cljs [[boring.data :as bdata]
                       [fress.impl.bigdec :as fbd]]))
  #?(:clj (:import [datahike.datom Datom]
                   [java.util Date])))

(def ^:const datom-name "datahike.datom/Datom")

(defn install-element-handlers
  "Datom write + read. Returns a NEW registry.

  `register-tag 27` supplies the WRITE side (a Datom is a deftype, so boring
  does not emit it natively the way it does a defrecord); `register-record`
  supplies the READ side, keyed by the same name. The `nil` read-fn on
  `register-tag` is deliberate — passing one would replace boring's built-in
  tag-27 dispatch wholesale, and that dispatch is what looks the name up."
  [reg]
  (-> reg
      (boring/register-tag 27 #?(:clj Datom :cljs dd/Datom)
                           (fn [d] [datom-name (vec (seq d))])
                           nil)
      (boring/register-record datom-name dd/datom-from-reader)))

(defn instant->time
  "Extended time (RFC 9581, tag 1001): 1 is the seconds since 1970, -3 the
   milliseconds of that second. Text, boring's own form, ends with the year 9999."
  [d]
  #?(:clj  (let [ms (.getTime ^Date d)]
             {1 (Math/floorDiv ms 1000) -3 (Math/floorMod ms 1000)})
     :cljs (let [ms (.getTime ^js/Date d)
                 s  (js/Math.floor (/ ms 1000))]
             (when (js/isNaN ms)
               (throw (ex-info "An invalid date cannot be stored." {:type :datahike.cbor/invalid-date})))
             {1 s -3 (- ms (* 1000 s))})))

(defn timestamp->time
  "Extended time with the nanoseconds of the second (-9), which tells a timestamp
   from an instant."
  [t]
  {1 (time/epoch-seconds t) -9 (time/epoch-nanos t)})

(defn time->moment [t]
  (let [s (get t 1)]
    (if-let [ns (get t -9)]
      (time/of-epoch s ns)
      ;; unchecked: the seconds of the earliest date times 1000 leave the range
      ;; of a long, and the milliseconds bring the sum back
      (let [ms (get t -3 0)]
        #?(:clj  (Date. (unchecked-add (unchecked-multiply (long s) 1000) (long ms)))
           :cljs (let [d (js/Date. (+ (* 1000 s) ms))]
                   (when (js/isNaN (.getTime d))
                     (throw (ex-info "JavaScript has no date this far from 1970."
                                     {:type :datahike.cbor/date-out-of-range :seconds s})))
                   d))))))

(defn install-value-handlers
  "Values whose form in a store and between peers is not boring's own. Returns a
   NEW registry."
  [reg]
  (-> reg
      (boring/register-tag 1001 time/timestamp-type timestamp->time nil)
      (boring/register-tag 1001 #?(:clj Date :cljs js/Date) instant->time time->moment)
      ;; days since 1970-01-01 (RFC 8943)
      (boring/register-tag 100 time/date-type time/epoch-day time/of-epoch-day)
      ;; A decimal is fress's `Bigdec` in ClojureScript, as `:db.type/bigdec` asks.
      #?(:cljs (boring/register-tag 4 fbd/Bigdec
                                    (fn [d]
                                      (let [scale (fbd/->scale d)]
                                        [(- 0 scale)
                                         (:mantissa (bdata/decimal-from-unscaled (fbd/->unscaled d) scale))]))
                                    (fn [[exponent mantissa]]
                                      (fbd/bigdec (js/BigInt mantissa) (- 0 exponent)))))))
