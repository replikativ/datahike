(ns datahike.time
  "The values of `:db.type/timestamp` and `:db.type/date`.

   A timestamp is a moment with nanoseconds, a calendar date a day without a time
   zone. On the JVM they are `java.time.Instant` and `java.time.LocalDate`.

   JavaScript has `Temporal.Instant` and `Temporal.PlainDate`, but not in every
   runtime yet, and `=` and `hash` do not work on them. So ClojureScript reads
   the two types of this namespace everywhere. Both print as ISO 8601, which
   `Temporal.Instant.from` and `Temporal.PlainDate.from` accept, and Temporal's
   own objects can be transacted."
  #?(:clj (:import [java.time Instant LocalDate]
                   [java.util Date])))

#?(:cljs
   (defn- pad [n width] (.padStart (str n) width "0")))

#?(:cljs
   (defn- day->iso
     "The date `days` after 1970-01-01. A year outside 0-9999 has a sign and six
      digits, as in ISO 8601 and Temporal."
     [days]
     (let [d (js/Date. (* days 86400000))
           y (.getUTCFullYear d)]
       (str (if (<= 0 y 9999) (pad y 4) (str (if (neg? y) "-" "+") (pad (js/Math.abs y) 6)))
            "-" (pad (inc (.getUTCMonth d)) 2) "-" (pad (.getUTCDate d) 2)))))

#?(:cljs
   (deftype Timestamp [seconds nanos]
     Object
     (toString [_]
       (let [day  (js/Math.floor (/ seconds 86400))
             rest (- seconds (* day 86400))]
         (str (day->iso day) "T"
              (pad (js/Math.floor (/ rest 3600)) 2) ":"
              (pad (mod (js/Math.floor (/ rest 60)) 60) 2) ":"
              (pad (mod rest 60) 2)
              (when-not (zero? nanos)
                (str "." (.replace (pad nanos 9) (js/RegExp. "0+$") "")))
              "Z")))
     (toJSON [this] (.toString this))
     IEquiv
     (-equiv [_ other]
       (and (instance? Timestamp other)
            (== seconds (.-seconds ^Timestamp other))
            (== nanos (.-nanos ^Timestamp other))))
     IHash
     (-hash [_] (hash [seconds nanos]))
     IComparable
     (-compare [_ other]
       (if (instance? Timestamp other)
         (let [c (compare seconds (.-seconds ^Timestamp other))]
           (if (zero? c) (compare nanos (.-nanos ^Timestamp other)) c))
         (throw (js/Error. "Cannot compare a timestamp with another type"))))
     Inst
     (inst-ms* [_] (+ (* 1000 seconds) (js/Math.floor (/ nanos 1000000))))
     IPrintWithWriter
     (-pr-writer [this writer _]
       (-write writer (str "#datahike/timestamp \"" (.toString this) "\"")))))

#?(:cljs
   (deftype CalendarDate [epoch-day]
     Object
     (toString [_] (day->iso epoch-day))
     (toJSON [this] (.toString this))
     IEquiv
     (-equiv [_ other]
       (and (instance? CalendarDate other) (== epoch-day (.-epoch-day ^CalendarDate other))))
     IHash
     (-hash [_] (hash [:date epoch-day]))
     IComparable
     (-compare [_ other]
       (if (instance? CalendarDate other)
         (compare epoch-day (.-epoch-day ^CalendarDate other))
         (throw (js/Error. "Cannot compare a calendar date with another type"))))
     IPrintWithWriter
     (-pr-writer [this writer _]
       (-write writer (str "#datahike/date \"" (.toString this) "\"")))))

(def timestamp-type #?(:clj Instant :cljs Timestamp))
(def date-type #?(:clj LocalDate :cljs CalendarDate))

(defn timestamp? [v] (instance? #?(:clj Instant :cljs Timestamp) v))
(defn date?      [v] (instance? #?(:clj LocalDate :cljs CalendarDate) v))

(defn- plain-date?
  "Is `v` a `Date`? A subclass such as `java.sql.Timestamp` is not: it can hold
   more than milliseconds, and `java.sql.Date` less."
  [v]
  #?(:clj  (and (some? v) (identical? Date (class v)))
     :cljs (instance? js/Date v)))

(defn- out-of-range [what data]
  (throw (ex-info (str "No " what " has these fields.") (assoc data :type :datahike.time/out-of-range))))

;; JavaScript's `Date` and Temporal end 100,000,000 days from 1970.
#?(:cljs (def ^:private max-day 100000000))

(defn of-epoch
  "The timestamp `seconds` and `nanos` (0 to 999,999,999) after 1970."
  [seconds nanos]
  (when-not (and (int? seconds) (int? nanos) (<= 0 nanos 999999999)
                 #?(:cljs (<= (* -86400 max-day) seconds (- (* 86400 max-day) (if (zero? nanos) 0 1)))))
    (out-of-range "timestamp" {:seconds seconds :nanos nanos}))
  #?(:clj  (Instant/ofEpochSecond (long seconds) (long nanos))
     :cljs (Timestamp. seconds nanos)))

(defn epoch-seconds [t]
  #?(:clj (.getEpochSecond ^Instant t) :cljs (.-seconds ^Timestamp t)))

(defn epoch-nanos
  "The nanoseconds of the second `t` is in."
  [t]
  #?(:clj (.getNano ^Instant t) :cljs (.-nanos ^Timestamp t)))

(defn of-epoch-day [days]
  (when-not (and (int? days) #?(:cljs (<= (- max-day) days max-day)))
    (out-of-range "calendar date" {:days days}))
  #?(:clj (LocalDate/ofEpochDay (long days)) :cljs (CalendarDate. days)))

(defn epoch-day [d]
  #?(:clj (.toEpochDay ^LocalDate d) :cljs (.-epoch-day ^CalendarDate d)))

#?(:cljs
   (defn- temporal? [v class-name]
     (when (exists? js/Temporal)
       (instance? (unchecked-get js/Temporal class-name) v))))

(defn- date->timestamp [d]
  #?(:clj  (Instant/ofEpochMilli (.getTime ^Date d))
     :cljs (let [ms (.getTime ^js/Date d)
                 s  (js/Math.floor (/ ms 1000))]
             (when-not (js/isNaN ms)
               (Timestamp. s (* 1000000 (- ms (* 1000 s))))))))

(defn ->timestamp
  "The moment `v`, a `Date` or this platform's moment classes, as a timestamp.
   nil for anything else."
  [v]
  (cond
    (timestamp? v)  v
    (plain-date? v) (date->timestamp v)
    #?@(:clj  [(instance? java.sql.Timestamp v) (.toInstant ^java.sql.Timestamp v)]
        :cljs [(temporal? v "Instant")
               (let [ns     (.-epochNanoseconds ^js v)
                     second (js/BigInt 1000000000)
                     nanos  (js/Number (js/BigInt.asIntN 64 (js* "((~{} % ~{}) + ~{}) % ~{}" ns second second second)))]
                 (Timestamp. (js/Number (js* "(~{} - ~{}) / ~{}" ns (js/BigInt nanos) second)) nanos))])))

(defn ->instant
  "The moment `v` as a `Date`, or nil if `v` is no moment or not one in whole
   milliseconds."
  [v]
  (if (plain-date? v)
    #?(:clj v :cljs (when-not (js/isNaN (.getTime ^js/Date v)) v))
    (when-let [t (->timestamp v)]
      (when (zero? (rem (long (epoch-nanos t)) 1000000))
        #?(:clj  (try (Date/from ^Instant t) (catch IllegalArgumentException _ nil))
           :cljs (let [d (js/Date. (inst-ms t))]
                   (when-not (js/isNaN (.getTime d)) d)))))))

(defn ->date
  "The calendar date `v`, or nil. A moment is none: its day depends on the time
   zone."
  [v]
  (cond
    (date? v) v
    #?@(:cljs [(temporal? v "PlainDate")
               ;; Its fields are those of its own calendar. `Date.UTC` would take
               ;; the years 0 to 99 for 1900 to 1999.
               (let [iso (.withCalendar ^js v "iso8601")
                     ms  (.setUTCFullYear (js/Date. 0) (.-year ^js iso) (dec (.-month ^js iso)) (.-day ^js iso))]
                 (when-not (js/isNaN ms)
                   (CalendarDate. (/ ms 86400000))))])))

(defn compare-times
  "Order two moments by time alone, whatever their classes. nil if one of them is
   no moment."
  [a b]
  (when-let [ta (->timestamp a)]
    (when-let [tb (->timestamp b)]
      (compare ta tb))))

(defn parse-timestamp
  "Read ISO 8601 with up to nine digits of a second, in UTC."
  [s]
  #?(:clj  (Instant/parse s)
     :cljs (let [[_ whole fraction] (re-matches #"(.+T\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z" s)
                 ms (when whole (.getTime (js/Date. (str whole "Z"))))]
             ;; Date moves February 30 to March
             (when-not (and ms (not (js/isNaN ms))
                            (= (str whole "Z") (.toString (Timestamp. (/ ms 1000) 0))))
               (throw (ex-info (str "Not a timestamp: " s) {:type :datahike.time/parse :value s})))
             (of-epoch (/ ms 1000) (js/parseInt (.padEnd (or fraction "") 9 "0") 10)))))

(defn parse-date
  "Read an ISO 8601 calendar date."
  [s]
  #?(:clj  (LocalDate/parse s)
     :cljs (let [ms (when (re-matches #"(\d{4}|[+-]\d{6})-\d\d-\d\d" s) (.getTime (js/Date. s)))
                 d  (when (and ms (not (js/isNaN ms))) (CalendarDate. (/ ms 86400000)))]
             ;; Date moves February 30 to March
             (when-not (and d (= s (.toString d)))
               (throw (ex-info (str "Not a calendar date: " s) {:type :datahike.time/parse :value s})))
             d)))
