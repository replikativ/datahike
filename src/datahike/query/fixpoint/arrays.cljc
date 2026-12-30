(ns ^:no-doc datahike.query.fixpoint.arrays
  "Arrays of ints and classes with mutable fields, written the same way for the
   JVM and for ClojureScript. A word of a bit set has 64 bits on the JVM and 32
   in JavaScript, where bit operations have no more."
  #?(:cljs (:require-macros [datahike.query.fixpoint.arrays])))

#?(:clj (set! *unchecked-math* true))

#?(:clj (defn- cljs? [env] (some? (:ns env))))

#?(:clj
   (defmacro defclass
     "A type whose methods are called as `(.name ^Type x args)`. Hints for longs
      and arrays make methods without boxes on the JVM. `^:mutable` fields can only be
      used by the methods, and not by a function inside of one."
     [name fields & methods]
     (if (cljs? &env)
       `(deftype ~name ~fields ~'Object ~@methods)
       (let [plain '#{long boolean ints longs}
             own (fn [s] (with-meta s (if-let [t (plain (:tag (meta s)))] {:tag t} {})))
             gives (fn [s] (let [t (:tag (meta s)) c (when (and t (not (plain t))) (resolve t))]
                             (if (class? c) (with-meta s {:tag (symbol (.getName ^Class c))}) (own s))))
             iface (symbol (str "I" name))]
         `(do
            (definterface ~iface
              ~@(for [[m [_ & args]] methods] (list (gives m) (mapv own args))))
            (deftype ~name ~(mapv (fn [f] (vary-meta f #(cond-> (dissoc % :mutable) (:mutable %) (assoc :unsynchronized-mutable true)))) fields)
              ~iface
              ~@(for [[m [this & args] & body] methods
                      :let [typed (filter #(let [t (:tag (meta %))] (and t (not (plain t)))) args)]]
                  (list (gives m) (into [this] (map own) args)
                        (if (seq typed) `(let [~@(mapcat (fn [a] [a (with-meta a {})]) typed)] ~@body) `(do ~@body))))))))))

#?(:clj (defmacro ints-of "A new array of `n` ints." [n] (if (cljs? &env) `(js/Int32Array. ~n) `(int-array ~n))))
#?(:clj (defmacro words-of "A new array of `n` words." [n] (if (cljs? &env) `(js/Int32Array. ~n) `(long-array ~n))))
#?(:clj (defmacro iget "`aget` as a long, for a branch of an `if` whose other branch is one." [a i] (if (cljs? &env) `(aget ~a ~i) `(long (aget ~a ~i)))))
#?(:clj (defmacro iset "Put an int into an array." [a i v] (if (cljs? &env) `(aset ~a ~i ~v) `(aset ~a ~i (unchecked-int ~v)))))

#?(:clj (defmacro word-shift "Which word is bit `e` in?" [e] (if (cljs? &env) `(unsigned-bit-shift-right ~e 5) `(unsigned-bit-shift-right ~e 6))))
#?(:clj (defmacro word-start "The first bit of word `i`." [i] (if (cljs? &env) `(bit-shift-left ~i 5) `(bit-shift-left ~i 6))))
#?(:clj (defmacro lowest-bit "The place of the lowest bit in word `x`."
          [x] (if (cljs? &env) `(let [x# ~x] (- 31 (js/Math.clz32 (bit-and x# (- x#))))) `(Long/numberOfTrailingZeros ~x))))
#?(:clj (defmacro bits-in "How many bits does word `x` have?"
          [x] (if (cljs? &env)
                `(let [x# ~x
                       x# (- x# (bit-and (unsigned-bit-shift-right x# 1) 0x55555555))
                       x# (+ (bit-and x# 0x33333333) (bit-and (unsigned-bit-shift-right x# 2) 0x33333333))
                       x# (bit-and (+ x# (unsigned-bit-shift-right x# 4)) 0x0F0F0F0F)]
                   (unsigned-bit-shift-right (js/Math.imul x# 0x01010101) 24))
                `(Long/bitCount ~x))))

#?(:clj (defmacro mix "One more int for the hash `h`."
          [h x] (if (cljs? &env)
                  `(let [y# (js/Math.imul (bit-xor ~h ~x) 0x9E3779B9)] (bit-or (bit-shift-left y# 15) (unsigned-bit-shift-right y# 17)))
                  `(long (Integer/rotateLeft (unchecked-multiply-int (unchecked-int (bit-xor ~h ~x)) (unchecked-int 0x9E3779B9)) 15)))))
#?(:clj (defmacro spread "The hash `h` with all of its bits mixed into the low ones, not negative."
          [h] (if (cljs? &env)
                `(let [h# ~h h# (js/Math.imul (bit-xor h# (unsigned-bit-shift-right h# 16)) 0x85EBCA6B)] (bit-and 0x7FFFFFFF (bit-xor h# (unsigned-bit-shift-right h# 13))))
                `(let [h# (bit-and ~h 0xFFFFFFFF)
                       h# (bit-and (unchecked-multiply (bit-xor h# (unsigned-bit-shift-right h# 16)) 0x85EBCA6B) 0xFFFFFFFF)]
                   (bit-and 0x7FFFFFFF (bit-xor h# (unsigned-bit-shift-right h# 13)))))))

(defn copy-ints ^ints [^ints a ^long size]
  #?(:clj (java.util.Arrays/copyOf a size) :cljs (let [b (js/Int32Array. size)] (.set b a) b)))
(defn copy-words ^longs [^longs a ^long size]
  #?(:clj (java.util.Arrays/copyOf a size) :cljs (let [b (js/Int32Array. size)] (.set b a) b)))
(defn copy-objects ^objects [^objects a ^long size]
  #?(:clj (java.util.Arrays/copyOf a size) :cljs (let [b (object-array size)] (dotimes [i (alength a)] (aset b i (aget a i))) b)))
(defn fill-ints [^ints a ^long v ^long from ^long to]
  #?(:clj (java.util.Arrays/fill a (int from) (int to) (int v)) :cljs (.fill a v from to)))
(defn sort-ints [^ints a ^long from ^long to]
  #?(:clj (java.util.Arrays/sort a (int from) (int to)) :cljs (.sort (.subarray a from to))))

#?(:clj
   (defmacro do-bits
     "Run `body` with `e` as every element of the bit set in the local `b`, see
      `Bits` in `kernel`."
     [[e b] & body]
     `(let [ix# (.places ~b) w# (.words ~b) n# (.size ~b)]
        (loop [j# 0]
          (when (< j# n#)
            (let [from# (word-start (if (nil? ix#) j# (iget ix# j#)))]
              (loop [x# (aget w# j#)]
                (when-not (zero? x#)
                  (let [~e (+ from# (lowest-bit x#))] ~@body)
                  (recur (bit-and x# (dec x#))))))
            (recur (inc j#)))))))
