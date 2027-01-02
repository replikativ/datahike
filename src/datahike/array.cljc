(ns ^:no-doc datahike.array
  (:refer-clojure :exclude [bytes?])
  #?(:clj (:import [java.util Arrays])))

#?(:clj
   (defn bytes? [x]
     (clojure.core/bytes? x))
   :cljs
   (defn bytes? [x]
     ;; A byte array is a 1-byte-per-element typed array (Uint8Array/Int8Array).
     ;; The BYTES_PER_ELEMENT guard is essential: without it every typed array —
     ;; incl. Float32Array/Float64Array — has an ArrayBuffer buffer + numeric
     ;; byteLength and would be misread as bytes, so a float array would be
     ;; capped/compared/wrapped as bytes.
     ;;
     ;; `some?` first: `(.-buffer nil)` is a TypeError, not nil, so every caller
     ;; that may see a nil value would throw rather than answer.
     (and (some? x)
          (instance? js/ArrayBuffer (.-buffer x))
          (number? (.-byteLength x))
          (= 1 (.-BYTES_PER_ELEMENT x)))))

(defn plain-bytes
  "The byte array `x` as it is stored and read back: a `byte[]`, in JavaScript a
   `Uint8Array` over the same bytes. Any other value is returned unchanged."
  [x]
  #?(:clj  x
     :cljs (if (and (bytes? x) (not (instance? js/Uint8Array x)))
             (js/Uint8Array. (.-buffer x) (.-byteOffset x) (.-byteLength x))
             x)))

#?(:clj (def ^:private byte-array-class (Class/forName "[B")))
#?(:clj (def ^:private float-array-class (Class/forName "[F")))
#?(:clj (def ^:private double-array-class (Class/forName "[D")))

(defn float-array?
  "Is `x` a primitive float array (`:db.type/float-array`)? JVM `float[]` /
  JS `Float32Array`."
  [x]
  #?(:clj (instance? float-array-class x)
     :cljs (instance? js/Float32Array x)))

(defn double-array?
  "Is `x` a primitive double array (`:db.type/double-array`)? JVM `double[]` /
  JS `Float64Array`."
  [x]
  #?(:clj (instance? double-array-class x)
     :cljs (instance? js/Float64Array x)))

(defn value-array?
  "Any primitive array datahike treats as a scalar value — byte[], float[] or
  double[]. These need element-wise comparison/equality because the JVM gives
  them identity semantics. On the JVM this is one getClass + a few identical?
  pointer compares (these array classes are final), cheap for the common non-array case."
  [x]
  #?(:clj (when (some? x)
            (let [c (class x)]
              (or (identical? c byte-array-class)
                  (identical? c float-array-class)
                  (identical? c double-array-class))))
     :cljs (or (bytes? x) (float-array? x) (double-array? x))))

(defn byte-count
  "Number of bytes in a byte-array value (`:db.type/bytes`)."
  [x]
  #?(:clj  (alength ^bytes x)
     :cljs (.-byteLength x)))

(defn value-array-length
  "Element count of a byte/float/double array value — the unit the per-type
  `:max-*-length` value-size caps bound (bytes for byte[], floats for float[],
  doubles for double[]), matching how `:max-string-length` counts chars."
  [x]
  #?(:clj  (cond
             (bytes? x)        (alength ^bytes x)
             (float-array? x)  (alength ^floats x)
             (double-array? x) (alength ^doubles x))
     :cljs (.-length x)))

#?(:clj
   (deftype ArrayKey [kind arr ^int hsh]
     Object
     (hashCode [_] hsh)
     (equals [this o]
       (or (identical? this o)
           (and (instance? ArrayKey o)
                (let [^ArrayKey o o]
                  (and (identical? kind (.-kind o))
                       (case kind
                         :byte   (java.util.Arrays/equals ^bytes (.-arr this) ^bytes (.-arr o))
                         :float  (java.util.Arrays/equals ^floats (.-arr this) ^floats (.-arr o))
                         :double (java.util.Arrays/equals ^doubles (.-arr this) ^doubles (.-arr o))))))))
     (toString [_] (str "#datahike/array-key[" (name kind) "]"))))

;; `kind` keeps float[] and double[] distinct: without it a vec of Floats and a
;; vec of Doubles holding the same numbers would be `=`.
(defrecord WrappedArray [kind vals])

#?(:clj
   (defn array-key?
     "Is `x` a key for an array rather than the array? A key is not the stored value
      and must never be handed to an index seek."
     [x]
     (instance? ArrayKey x)))

#?(:clj
   (defn- kind-of [x]
     (cond (bytes? x) :byte (float-array? x) :float :else :double)))

(defn exact-array-key
  "A key for the array `x`, `=` to that of another one if they are of one kind and
   have the same elements, with the signs of their zeros."
  [x]
  #?(:clj  (case (kind-of x)
             :byte   (let [c (Arrays/copyOf ^bytes x (alength ^bytes x))] (ArrayKey. :byte c (Arrays/hashCode c)))
             :float  (let [c (Arrays/copyOf ^floats x (alength ^floats x))] (ArrayKey. :float c (Arrays/hashCode c)))
             :double (let [c (Arrays/copyOf ^doubles x (alength ^doubles x))] (ArrayKey. :double c (Arrays/hashCode c))))
     :cljs (let [element (fn [n] (cond (js/isNaN n) ::nan (js/Object.is n -0.0) ::negative-zero :else n))]
             (WrappedArray. (cond (bytes? x) :byte (float-array? x) :float :else :double)
                            (mapv element (array-seq (plain-bytes x)))))))

(defn without-signed-zeros
  "A copy of the array `x` with 0.0 for -0.0 and one NaN for all. For
   bytes `x`, as `plain-bytes`."
  [x]
  #?(:clj  (case (kind-of x)
             :byte   x
             ;; adding 0.0 takes the sign from a zero and changes no other number
             :float  (let [n (alength ^floats x) c (float-array n)]
                       (dotimes [i n]
                         (let [y (aget ^floats x i)] (aset c i (float (if (Float/isNaN y) Float/NaN (+ (float 0.0) y))))))
                       c)
             :double (let [n (alength ^doubles x) c (double-array n)]
                       (dotimes [i n]
                         (let [y (aget ^doubles x i)] (aset c i (double (if (Double/isNaN y) Double/NaN (+ 0.0 y))))))
                       c))
     :cljs (if (bytes? x) (plain-bytes x) (.map x (fn [y] (+ y 0.0))))))

(defn wrap-comparable
  "For an array a key that is `=` to that of any array that is the same value, see
   `datahike.value/same?`: of one kind, with the same numbers. Any other value is
   returned unchanged."
  [x]
  (if-not (value-array? x)
    x
    #?(:clj  (let [c (without-signed-zeros x)]
               (case (kind-of x)
                 :byte   (exact-array-key x)
                 :float  (ArrayKey. :float c (Arrays/hashCode ^floats c))
                 :double (ArrayKey. :double c (Arrays/hashCode ^doubles c))))
       :cljs (update (exact-array-key x) :vals (partial mapv #(if (= ::negative-zero %) 0 %))))))
