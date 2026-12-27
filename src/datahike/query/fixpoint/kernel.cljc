(ns ^:no-doc datahike.query.fixpoint.kernel
  "Rows and joins for `datahike.query.fixpoint`.

   Every value has a small int as its number, see `dict`. A relation is a table
   of ints, or one bit set per key if it is large and a rule only passes one
   column on. New rows wait until `advance!`, and are the delta of the next round.
   Until then no index has them. Only the check for one row may already find them,
   which does no harm, since a rule that finds a row early finds nothing wrong.

   Facts are read from the database by key until that has cost about as much as
   reading all of them, and then all are read. If the database can only be read
   asynchronously, they note the keys that were missing, `fetch!` reads them, and
   the caller runs the rule again."
  (:refer-clojure :exclude [run!])
  (:require [datahike.query.fixpoint.arrays :refer [bits-in copy-ints copy-objects copy-words defclass do-bits fill-ints iget ints-of iset
                                                    mix sort-ints spread word-shift word-start words-of]]
            #?(:cljs [is.simm.partial-cps.async :refer [await] :refer-macros [async]]))
  #?(:clj (:import [java.util HashMap]
                   [java.util.concurrent Callable CancellationException ExecutionException ExecutorService Executors Future ThreadFactory]
                   [java.util.concurrent.atomic AtomicLong AtomicReference])))

#?(:clj (set! *warn-on-reflection* true))
#?(:clj (set! *unchecked-math* true))

;; ------------------------------------------------------------------- values

#?(:clj
   ;; Threads read values without the lock of `id`, so a new array has to be volatile.
   (defclass Dict [^longs ^:mutable keys ^ints ^:mutable numbers ^long ^:mutable used ^HashMap others ^objects ^:volatile-mutable objects ^long ^:mutable n]
     (^long size [_] n)
     (value [_ ^long i] (aget objects i))
     (^long fresh [_ v]
                  (when (== n (alength objects)) (set! objects (copy-objects objects (* 2 n))))
                  (aset objects n v)
                  (set! n (inc n))
                  (dec n))
     (grow [_]
           (let [size (* 2 (alength keys)) m (dec size) ks (long-array size) ns (int-array size)]
             (dotimes [j (alength keys)]
               (let [x (aget numbers j) key (aget keys j)]
                 (when-not (zero? x)
                   (loop [i (bit-and (spread (mix (unsigned-bit-shift-right key 32) key)) m)]
                     (if (zero? (aget ns i)) (do (aset ks i key) (iset ns i x)) (recur (bit-and (inc i) m)))))))
             (set! keys ks)
             (set! numbers ns)))
     (^long number [this ^long key v]
                   (let [m (dec (alength keys))]
                     (loop [i (bit-and (spread (mix (unsigned-bit-shift-right key 32) key)) m)]
                       (let [x (long (aget numbers i))]
                         (cond (zero? x) (let [x (.fresh this v)]
                                           (aset keys i key)
                                           (iset numbers i x)
                                           (set! used (inc used))
                                           (when (< (alength keys) (* 2 used)) (.grow this))
                                           x)
                               (== key (aget keys i)) x
                               :else (recur (bit-and (inc i) m)))))))
     (^long other [this key v]
                  (let [x (.get others key)]
                    (if (nil? x) (let [x (.fresh this v)] (.put others key x) x) (long x)))))
   :cljs
   (deftype Dict [plain by-name ^:mutable others values]))

(defn dict []
  #?(:clj (Dict. (long-array 1024) (int-array 1024) 0 (HashMap.) (object-array 1024) 1)
     :cljs (Dict. (js/Map.) (js/Map.) {} #js [nil])))

(defn id
  "The number of value `v`; values with equal `key` share it."
  #?(:clj ^long [^Dict d key v] :cljs [^Dict d key v])
  #?(:clj (locking d (if (instance? Long key) (.number d (long key) v) (.other d key v)))
     :cljs (let [m (cond (or (number? key) (string? key) (boolean? key)) (.-plain d)
                         (keyword? key) (.-by-name d))
                 k (if (keyword? key) (.-fqn key) key)
                 known (if m (.get m k) (get (.-others d) key))]
             (if (some? known)
               known
               (let [values (.-values d) n (.-length values)]
                 (.push values v)
                 (if m (.set m k n) (set! (.-others d) (assoc (.-others d) key n)))
                 n)))))

(defn value [^Dict d ^long i] #?(:clj (.value d i) :cljs (aget (.-values d) i)))
(defn dict-size ^long [^Dict d] #?(:clj (.size d) :cljs (.-length (.-values d))))
(defn int-row ^ints [xs] #?(:clj (int-array xs) :cljs (js/Int32Array.from (into-array xs))))

;; ------------------------------------------------------------------- bit sets

(defclass Ints [^ints ^:mutable xs ^long ^:mutable n]
  (^long size [_] n)
  (^ints items [_] xs)
  (push [_ ^long x]
        (when (== n (alength xs)) (set! xs (copy-ints xs (* 2 n))))
        (iset xs n x)
        (set! n (inc n))))
(defn- int-list [] (Ints. (ints-of 16) 0))

(defn- find-word
  "Where word `i` is, or where it belongs as -1 minus the place."
  ^long [^ints ix ^long from ^long n ^long i]
  (loop [lo from hi (dec n)]
    (if (< hi lo)
      (- -1 lo)
      (let [m (unsigned-bit-shift-right (+ lo hi) 1) x (aget ix m)]
        (cond (< x i) (recur (inc m) hi) (< i x) (recur lo (dec m)) :else m)))))

(defn- new-words
  "How many of the places `tx` does `ix` not have?"
  ^long [^ints ix ^long n ^ints tx ^long m]
  (loop [i 0 j 0 more 0]
    (cond (== j m) more
          (and (< i n) (< (aget ix i) (aget tx j))) (recur (inc i) j more)
          (and (< i n) (== (aget ix i) (aget tx j))) (recur i (inc j) more)
          :else (recur i (inc j) (inc more)))))

(defn- count-bits ^long [^longs w ^long n]
  (loop [j 0 c 0] (if (< j n) (recur (inc j) (+ c (bits-in (aget w j)))) c)))

(defn- add-words [^longs w ^longs tw ^long m]
  (dotimes [i m] (aset w i (bit-or (aget w i) (aget tw i)))))
(defn- add-words-at [^longs w ^ints tx ^longs tw ^long m]
  (dotimes [j m] (let [i (aget tx j)] (aset w i (bit-or (aget w i) (aget tw j))))))
;; Sparse: `ix[i]` says where word `w[i]` belongs, for the first `n`.
;; Flat once that is smaller: `ix` is nil.
(defclass Bits [^ints ^:mutable ix ^longs ^:mutable w ^long ^:mutable n]
  (^ints places [_] ix)
  (^longs words [_] w)
  (^long size [_] n)
  (^long bits [_] (count-bits w n))
  ;; no element is as large
  (^long limit [_] (if (zero? n) 0 (word-start (inc (if (nil? ix) (dec n) (aget ix (dec n)))))))
  (clear [_] (set! n 0))
  (^boolean has [_ ^long e]
                (let [i (word-shift e) j (if (nil? ix) (if (< i n) i -1) (find-word ix 0 n i))]
                  (if (neg? j) false (not (zero? (bit-and (aget w j) (bit-shift-left 1 e)))))))
  (widen [_ ^long size]
         (when (< (alength w) size) (set! w (copy-words w (+ size (bit-shift-right size 2)))))
         (when (< n size) (set! n size)))
  (flat [_ ^long size]
        (let [f (words-of (+ size (bit-shift-right size 3)))]
          (dotimes [j n] (aset f (aget ix j) (aget w j)))
          (set! ix nil)
          (set! w f)
          (set! n size)))
  (flatten [this]
           (let [size (inc (aget ix (dec n)))]
             (when (and (<= 4 n) (< size (* 2 n))) (.flat this size))))
  (room [_ ^long size]
        (when (< (alength w) size)
          (let [size (max size (* 2 (alength w)))] (set! ix (copy-ints ix size)) (set! w (copy-words w size)))))
  (add [this ^long e]
       (let [i (word-shift e) x (bit-shift-left 1 e)]
         (if (nil? ix)
           (do (when (<= n i) (.widen this (inc i)))
               (aset w i (bit-or (aget w i) x)))
           (let [j (find-word ix 0 n i)]
             (if (<= 0 j)
               (aset w j (bit-or (aget w j) x))
               (let [j (- -1 j)]
                 (.room this (inc n))
              ;; mostly a few words, too few to call a function that copies
                 (loop [o n] (when (< j o) (iset ix o (aget ix (dec o))) (aset w o (aget w (dec o))) (recur (dec o))))
                 (iset ix j i)
                 (aset w j x)
                 (set! n (inc n))
                 (.flatten this)))))
         nil))
  ;; add the first `m` words of `tw`, which belong to the places `tx`
  (mergeWords [this ^ints tx ^longs tw ^long m]
              (cond
                (zero? m) nil
                (nil? ix) (do (.widen this (inc (aget tx (dec m))))
                              (add-words-at w tx tw m))
                :else
                (let [more (new-words ix n tx m) size (+ n more)]
                  (.room this size)
        ;; from the end, so nothing is overwritten that is still needed
                  (let [ix ix w w]
                    (loop [i (dec n) j (dec m) o (dec size)]
                      (when (<= 0 j)
                        (let [y (aget tx j) x (if (<= 0 i) (iget ix i) -1)]
                          (cond (< y x) (do (iset ix o x) (aset w o (aget w i)) (recur (dec i) j (dec o)))
                                (== y x) (do (iset ix o x) (aset w o (bit-or (aget w i) (aget tw j))) (recur (dec i) (dec j) (dec o)))
                                :else (do (iset ix o y) (aset w o (aget tw j)) (recur i (dec j) (dec o))))))))
                  (set! n size)
                  (when (pos? more) (.flatten this)))))
  (merge [this ^Bits o]
         (if-not (nil? (.places o))
           (.mergeWords this (.places o) (.words o) (.size o))
           (let [ow (.words o) m (.size o)]
             (when-not (nil? ix) (.flat this (if (zero? n) 0 (inc (aget ix (dec n))))))
             (.widen this m)
             (add-words w ow m)))))
(defn- bits ^Bits [] (Bits. (ints-of 2) (words-of 2) 0))

(defn- nothing-new?
  "Has `c` all bits of the first `n` words of `s`? Mostly so, and quick to see."
  [^longs s ^longs c ^long n]
  (loop [i 0 any 0] (if (< i n) (recur (inc i) (bit-or any (bit-and (aget s i) (bit-not (aget c i))))) (zero? any))))

(defn- lacking
  "Copy the words of `s` that `c` lacks to `ow`, and their places to `ox`.
   Answers how many there are."
  ^long [^Bits s ^Bits c ^ints ox ^longs ow]
  (let [n (.size s) sx (.places s) sw (.words s)
        cx (when c (.places c)) cw (when c (.words c)) cn (if c (.size c) 0)]
    (cond
      (and (nil? cx) (nil? sx) (<= n cn) (nothing-new? sw cw n)) 0
      (nil? cx) (loop [j 0 m 0]
                  (if (< j n)
                    (let [i (if (nil? sx) j (iget sx j)) x (aget sw j) x (if (< i cn) (bit-and x (bit-not (aget cw i))) x)]
                      (if (zero? x) (recur (inc j) m) (do (iset ox m i) (aset ow m x) (recur (inc j) (inc m)))))
                    m))
      :else (let [far? (< (* 16 n) cn)]
              (loop [j 0 p 0 m 0]
                (cond (== j n) m
                      (zero? (aget sw j)) (recur (inc j) p m)
                      :else
                      (let [i (if (nil? sx) j (iget sx j)) x (aget sw j)]
                        (if (and (< p cn) (< (aget cx p) i))
                          (recur j (if far? (let [q (find-word cx p cn i)] (if (neg? q) (- -1 q) q)) (inc p)) m)
                          (let [x (if (and (< p cn) (== i (aget cx p))) (bit-and x (bit-not (aget cw p))) x)]
                            (if (zero? x) (recur (inc j) p m) (do (iset ox m i) (aset ow m x) (recur (inc j) p (inc m)))))))))))))

;; What a rule needs while it runs. `hand` is the set that a step hands on whole;
;; a rule has one such step at most. `out` takes the new rows.
(defclass Context [stop out ^long ^:mutable work ^Bits ^:mutable hand ^ints ^:mutable ix ^longs ^:mutable w]
  (output [_] out)
  ;; A step is about to go through `n` rows or words. Asks now and then whether to go on.
  (tick [_ ^long n]
        (set! work (+ work 1 n))
        (when (< 65536 work) (set! work 0) (stop)))
  (hold [_ ^Bits b] (set! hand b))
  (held [_] hand)
  ;; add to `(target)` what `c` lacks of `s`
  (addNew [_ ^Bits s ^Bits c target]
          (when (< (alength w) (.size s)) (set! ix (ints-of (* 2 (.size s)))) (set! w (words-of (* 2 (.size s)))))
          (let [m (lacking s c ix w)]
            (when (pos? m) (let [^Bits b (target)] (.mergeWords b ix w m))))))

;; ------------------------------------------------------------------- indexes

;; Key to a run of ints in `pool`. Runs that grow hold 2, 4, 8 … entries, so a
;; full one is one whose length is a power of two.
(defclass Runs [^ints ^:mutable off ^ints ^:mutable len ^ints ^:mutable pool ^long ^:mutable top ^long ^:mutable ks ^long ^:mutable entries sorted]
  (^long distinct [_] ks)
  (^long total [_] entries)
  (^long keys [_] (alength len))
  (^ints items [_] pool)
  (^long from [_ ^long k] (aget off k))
  (^long length [_ ^long k] (if (< k (alength len)) (iget len k) 0))
  (room [_ ^long size]
        (when (< (alength len) size)
          (let [size (max size (* 2 (alength len)))] (set! off (copy-ints off size)) (set! len (copy-ints len size)))))
  (space [_ ^long size]
         (when (< (alength pool) (+ top size)) (set! pool (copy-ints pool (max (+ top size) (* 2 (alength pool)))))))
  (add [this ^long k ^long v]
       (.room this (inc k))
       (let [l (aget len k) o (aget off k)]
         (when (zero? l) (set! ks (inc ks)))
         (if (or (zero? l) (and (< 1 l) (zero? (bit-and l (dec l)))))
           (let [size (if (zero? l) 2 (* 2 l)) t top]
             (.space this size)
             (dotimes [i l] (iset pool (+ t i) (aget pool (+ o i))))
             (iset off k t)
             (iset pool (+ t l) v)
             (set! top (+ t size)))
           (iset pool (+ o l) v))
         (iset len k (inc l))
         (set! entries (inc entries))
         nil))
  ;; room for runs that will have the lengths `ns`, so that none is moved
  (reserve [_ ^ints ns]
           (set! off (ints-of (alength ns)))
           (set! len (ints-of (alength ns)))
           (dotimes [k (alength ns)]
             (iset off k top)
             (when (pos? (aget ns k)) (set! top (+ top (long (loop [size 2] (if (< size (aget ns k)) (recur (* 2 size)) size)))))))
           (set! pool (ints-of (max 64 top))))
  ;; an entry of a run that has room for it
  (fill [_ ^long k ^long v]
        (let [l (aget len k)]
          (when (zero? l) (set! ks (inc ks)))
          (iset pool (+ l (aget off k)) v)
          (iset len k (inc l))
          (set! entries (inc entries))))
  ;; the whole run of a key
  (put [this ^long k ^ints vs ^long n]
       (.room this (inc k))
       (.space this n)
       (dotimes [i n] (iset pool (+ top i) (aget vs i)))
       (iset off k top)
       (iset len k n)
       (set! top (+ top n))
       (when (pos? n) (set! ks (inc ks)))
       (set! entries (+ entries n)))
  (^boolean has [_ ^long k ^long v]
                (if (<= (alength len) k)
                  false
                  (let [from (aget off k) to (+ from (aget len k))]
                    (if (and sorted (< 8 (- to from)))
                      (<= 0 (find-word pool from to v))
                      (loop [i from] (cond (== i to) false (== v (aget pool i)) true :else (recur (inc i)))))))))
(defn- runs ^Runs [^long size] (Runs. (ints-of size) (ints-of size) (ints-of 64) 0 0 0 false))

(defn- runs-of
  "The first `n` entries from `ks` to `vs`, each run in one piece and sorted."
  [^ints ks ^ints vs ^long n]
  (let [size (long (loop [i 0 m 0] (if (< i n) (recur (inc i) (max m (inc (aget ks i)))) m)))
        off (ints-of size) len (ints-of size) pool (ints-of (max 1 n))]
    (dotimes [i n] (let [k (aget ks i)] (iset len k (inc (aget len k)))))
    (let [distinct (long (loop [k 0 at 0 c 0]
                           (if (< k size) (do (iset off k at) (recur (inc k) (+ at (aget len k)) (if (zero? (aget len k)) c (inc c)))) c)))
          ^ints at (copy-ints off size)]
      (dotimes [i n] (let [k (aget ks i) p (aget at k)] (iset pool p (aget vs i)) (iset at k (inc p))))
      (dotimes [k size] (when (< 8 (aget len k)) (sort-ints pool (aget off k) (+ (aget off k) (aget len k)))))
      (Runs. off len pool n distinct n true))))

;; --------------------------------------------------------------------- rows

(defn- hash-at ^long [^ints d ^long o ^ints cols]
  (let [n (alength cols)] (loop [i 0 h 7] (if (< i n) (recur (inc i) (mix h (aget d (+ o (aget cols i))))) (spread h)))))
(defn- hash-of ^long [^ints row ^ints regs]
  (let [n (alength regs)] (loop [i 0 h 7] (if (< i n) (recur (inc i) (mix h (aget row (aget regs i)))) (spread h)))))
(defn- same-row? [^ints d ^long o ^ints row ^ints regs]
  (let [n (alength regs)] (loop [i 0] (if (== i n) true (if (== (aget d (+ o i)) (aget row (aget regs i))) (recur (inc i)) false)))))

;; Rows by some of their columns. By one column, its number is the key and there
;; are no others in a run. By several, a hash of `bits` bits is, and the rows
;; have to be compared. A run holds the numbers of rows, or for `pairs` the ids
;; in the other column.
(defclass Index [^ints cols ^Runs ^:mutable runs ^long ^:mutable bits]
  (^ints columns [_] cols)
  (^Runs found [_] runs)
  (reset [_ ^Runs r ^long b] (set! runs r) (set! bits b))
  (^long capacity [_] (if (zero? bits) -1 (bit-shift-left 2 bits)))
  (^long keyAt [_ ^ints d ^long o] (if (zero? bits) (iget d (+ o (aget cols 0))) (bit-and (hash-at d o cols) (dec (bit-shift-left 1 bits)))))
  (^long keyOf [_ ^ints row ^ints regs] (if (zero? bits) (iget row (aget regs 0)) (bit-and (hash-of row regs) (dec (bit-shift-left 1 bits))))))

(defn- grown-table [^ints d ^long k ^long n ^long size]
  (let [t (ints-of size) m (dec size) all (int-row (range k))]
    (dotimes [r n]
      (loop [i (bit-and (hash-at d (* r k) all) m)]
        (if (zero? (aget t i)) (iset t i (inc r)) (recur (bit-and (inc i) m)))))
    t))

(defn- pair-hash ^long [^long a ^long b] (spread (mix (mix 7 a) b)))
(defn- pair-place
  "Where a pair belongs in a table of pairs, or -1 if it is there. `h` is its hash."
  ^long [^ints t ^long h ^long a ^long b]
  (let [m (dec (alength t))]
    (loop [i (bit-and (* 2 h) m)]
      (let [x (aget t i)]
        (cond (zero? x) i
              (and (== x a) (== (aget t (inc i)) b)) -1
              :else (recur (bit-and (+ i 2) m)))))))
(defn- grown-pairs
  "A larger table. Taken from the old one in its order, pairs go next to each other."
  [^ints old ^long size]
  (let [t (ints-of size)]
    (dotimes [r (unsigned-bit-shift-right (alength old) 1)]
      (let [a (aget old (* 2 r)) b (aget old (inc (* 2 r)))]
        (when-not (zero? a) (let [i (pair-place t (pair-hash a b) a b)] (iset t i a) (iset t (inc i) b)))))
    t))

(defn- touch
  "Read the places that the hashes `hs` stand for. One read does not wait for the
   other here, so they come from memory at the same time."
  ^long [^ints t ^ints hs ^long n]
  (let [m (dec (alength t))]
    (loop [i 0 x 0] (if (< i n) (recur (inc i) (bit-xor x (aget t (bit-and (* 2 (aget hs i)) m)))) x))))

;; `k` ints per row in `d`, and a hash table of row numbers plus one. For `pairs`
;; the table has the pairs themselves, which saves a cache miss, and no numbers.
;; `waiting` are pairs still to be put there, many at once.
;; Rows [0,hi) are visible to rules, [lo,hi) are the last round's, [hi,n) this
;; round's. A thread that adds rows to `base` collects them in rows of its own.
(defclass Rows [^long k dicts pairs base ^ints ^:mutable d ^ints ^:mutable table ^ints waiting ^ints hashes ^long ^:mutable nw ^long ^:mutable seen
                ^long ^:mutable n ^long ^:mutable lo ^long ^:mutable hi ^:mutable indexes]
  (^long width [_] k)
  (^ints data [_] d)
  (^long size [_] n)
  (^long low [_] lo)
  (^long high [_] hi)
  (numbering [_] dicts)
  (^long find [_ ^ints row ^ints regs]
              (if pairs
                (let [a (aget row (aget regs 0)) b (aget row (aget regs 1))] (if (neg? (pair-place table (pair-hash a b) a b)) 0 -1))
                (let [m (dec (alength table))]
                  (loop [i (bit-and (hash-of row regs) m)]
                    (let [x (aget table i)]
                      (cond (zero? x) -1
                            (same-row? d (* (dec x) k) row regs) (dec x)
                            :else (recur (bit-and (inc i) m))))))))
  (^long append [_ ^long at ^ints row ^ints regs]
                (let [o (* n k)]
                  (when (< (alength d) (+ o k)) (set! d (copy-ints d (* 2 (alength d)))))
                  (dotimes [j k] (iset d (+ o j) (aget row (aget regs j))))
                  (set! n (inc n))
                  (iset table at n)
                  (when (< (alength table) (* 2 n)) (set! table (grown-table d k n (* 2 (alength table)))))
                  (dec n)))
  (^boolean knows [_ ^long h ^long a ^long b] (neg? (pair-place table h a b)))
  (flush [_]
         (when (pos? nw)
           (let [m nw]
             (set! nw 0)
             (while (< (alength d) (* 2 (+ n m))) (set! d (copy-ints d (* 2 (alength d)))))
             (while (< (alength table) (* 4 (+ n m))) (set! table (grown-pairs table (* 2 (alength table)))))
        ;; kept, or a compiler leaves the reading out
             (set! seen (touch table hashes m))
             (let [t table d d]
               (dotimes [i m]
                 (let [a (aget waiting (* 2 i)) b (aget waiting (inc (* 2 i))) h (aget hashes i) at (pair-place t h a b)]
                   (when-not (or (neg? at) (and (not (nil? base)) (.knows ^Rows base h a b)))
                     (iset t at a)
                     (iset t (inc at) b)
                     (iset d (* 2 n) a)
                     (iset d (inc (* 2 n)) b)
                     (set! n (inc n)))))))))
  ;; pairs of `x` with each of the `m` ids in `items`
  (putRun [this ^ints items ^long from ^long m ^long x first?]
          (loop [i 0]
            (when (< i m)
              (let [at nw size (min (- m i) (- (alength hashes) at)) ws waiting hs hashes]
                (if first?
                  (dotimes [j size]
                    (let [v (aget items (+ from i j)) o (+ at j)]
                      (iset hs o (pair-hash v x)) (iset ws (* 2 o) v) (iset ws (inc (* 2 o)) x)))
                  (dotimes [j size]
                    (let [v (aget items (+ from i j)) o (+ at j)]
                      (iset hs o (pair-hash x v)) (iset ws (* 2 o) x) (iset ws (inc (* 2 o)) v))))
                (set! nw (+ at size))
                (when (== nw (alength hashes)) (.flush this))
                (recur (+ i size))))))
  ;; adds the row unless it is there, and answers its number unless it is a pair
  (^long put [this ^ints row ^ints regs]
             (if pairs
               (let [a (aget row (aget regs 0)) b (aget row (aget regs 1))]
                 (iset hashes nw (pair-hash a b))
                 (iset waiting (* 2 nw) a)
                 (iset waiting (inc (* 2 nw)) b)
                 (set! nw (inc nw))
                 (when (== nw (alength hashes)) (.flush this))
                 0)
               (let [m (dec (alength table))]
                 (loop [i (bit-and (hash-of row regs) m)]
                   (let [x (aget table i)]
                     (cond (zero? x) (if (or (nil? base) (neg? (.find ^Rows base row regs))) (.append this i row regs) -1)
                           (same-row? d (* (dec x) k) row regs) (dec x)
                           :else (recur (bit-and (inc i) m))))))))
  (enter [_ ^Index x ^long from]
         (let [^Runs r (.found x) col (aget (.columns x) 0)]
           (loop [i from]
             (when (< i hi)
               (let [o (* i k)] (.add r (.keyAt x d o) (if pairs (iget d (+ o (- 1 col))) i)))
               (recur (inc i))))))
  (build [this ^Index x]
         (.reset x (runs 64) (if (== 1 (alength (.columns x))) 0 (loop [b 10] (if (< (bit-shift-left 1 b) n) (recur (inc b)) b))))
         (.enter this x 0))
  (knownIndex [_ cols] (some (fn [^Index x] (when (= (seq (.columns x)) (seq cols)) x)) indexes))
  (index [this cols]
         (or (.knownIndex this cols)
             (let [x (Index. (int-row cols) nil 0)]
               (.build this x)
               (set! indexes (conj indexes x))
               x)))
  (advance [this]
           (.flush this)
           (set! lo hi)
           (set! hi n)
           (doseq [^Index x indexes]
             (if (< -1 (.capacity x) hi) (.build this x) (.enter this x lo)))))

(defn- rows [dicts pairs base]
  (let [k (count dicts)] (Rows. k (vec dicts) pairs base (ints-of (* 16 k)) (ints-of 64) (ints-of (if pairs 1024 0)) (ints-of (if pairs 512 0)) 0 0 0 0 0 [])))
(defn relation [dicts] (rows dicts (= 2 (count dicts)) nil))

;; ---------------------------------------------------------------------- sets

(defn- key-place
  "The place of column `c` in the key of a relation with a set for column `ec`."
  ^long [^long c ^long ec]
  (if (< c ec) c (dec c)))

;; Column `ec` as a set per key, the key being the other columns `kcols`. A rule
;; that only passes that column on works on whole sets, a word of rows at a time.
;; One key column is its own number, several are numbered by the relation `ks`.
;; `cur` are the sets that rules see, `delta` what the last round added for the
;; keys `dk`, `later` what this round adds for the keys `touched`. `every` lists the
;; keys that have a set. A thread that adds to `base` collects in sets of its own.
(defclass Sets [^long k dicts ^long ec ^ints kcols ^Rows ks base ^objects ^:mutable cur ^objects ^:mutable delta ^objects ^:mutable later
                ^Ints ^:mutable dk ^Ints ^:mutable touched ^long ^:mutable n ^long ^:mutable dn ^Ints every ^Runs ^:mutable rev spare]
  (^long width [_] k)
  (^long column [_] ec)
  (^ints keyColumns [_] kcols)
  (^Rows keyRows [_] ks)
  (numbering [_] dicts)
  (^long size [_] n)
  (^long fresh [_] dn)
  (^long distinct [_] (.size every))
  (^Ints allKeys [_] every)
  (sets [_] cur)
  (freshSets [_] delta)
  (^Ints freshKeys [_] dk)
  (^Ints newKeys [_] touched)
  (^long keyOf [_ ^ints row ^ints regs] (if (nil? ks) (iget row (aget regs 0)) (.put ks row regs)))
  (^long findKey [_ ^ints row ^ints regs] (if (nil? ks) (iget row (aget regs 0)) (.find ks row regs)))
  (^long keyColumn [_ ^long key ^long i] (if (nil? ks) key (iget (.data ks) (+ i (* key (.width ks))))))
  (known [_ ^long key] (if (and (<= 0 key) (< key (alength cur))) (aget cur key) nil))
  (target [_ ^long key]
          (when (<= (alength later) key)
            (let [size (* 2 (inc key))]
              (set! cur (copy-objects cur size)) (set! delta (copy-objects delta size)) (set! later (copy-objects later size))))
          (or (aget later key)
              (let [b (or #?(:cljs (.pop spare)) (bits))]
                (aset later key b)
                (.push touched key)
                b)))
  ;; what rules see for the key in a row
  (before [this ^long key ^ints row ^ints regs]
          (if (nil? base) (.known this key) (let [^Sets b base] (.known b (.findKey b row regs)))))
  (putBit [this ^ints row ^ints regs ^long e]
          (let [key (.keyOf this row regs) ^Bits c (.before this key row regs)]
            (when (or (nil? c) (not (.has c e))) (let [^Bits t (.target this key)] (.add t e)))))
  (putBits [this ^ints row ^ints regs ^Context cx]
           (let [key (.keyOf this row regs)]
             (.addNew cx (.held cx) (.before this key row regs) (fn [] (.target this key)))))
  (^boolean has [this ^ints row ^ints regs ^long e]
                (let [^Bits b (.known this (.findKey this row regs))] (if (nil? b) false (.has b e))))
  (back [_ ^long key ^Bits b] (let [r rev] (do-bits [e b] (.add r e key))))
  ;; from an id in a set to the keys
  (^Runs reverse [this]
                 (when (nil? rev)
                   ;; counted first: these can be many more entries than words in the sets
                   (let [size (long (loop [key 0 m 0] (if (< key (alength cur)) (let [^Bits b (aget cur key)] (recur (inc key) (if (nil? b) m (max m (.limit b))))) m)))
                         ns (ints-of size) x (runs 64)]
                     (dotimes [key (alength cur)] (let [^Bits b (aget cur key)] (when-not (nil? b) (do-bits [e b] (iset ns e (inc (aget ns e)))))))
                     (.reserve ^Runs x ns)
                     (dotimes [key (alength cur)] (let [^Bits b (aget cur key)] (when-not (nil? b) (do-bits [e b] (.fill ^Runs x e key)))))
                     (set! rev x)))
                 rev)
  (advance [this]
           (when ks (.advance ks))
           (dotimes [j (.size dk)]
             (let [key (aget (.items dk) j)]
        ;; typed arrays are expensive to make in JavaScript
               #?(:cljs (let [^Bits d (aget delta key)] (when-not (nil? (.places d)) (.clear d) (.push spare d))))
               (aset delta key nil)))
           (set! dk touched)
           (set! touched (int-list))
           (set! dn 0)
           (dotimes [j (.size dk)]
             (let [key (aget (.items dk) j) ^Bits d (aget later key)]
               (aset later key nil)
               (aset delta key d)
               (when (nil? (aget cur key)) (aset cur key (bits)) (.push every key))
               (let [^Bits c (aget cur key)] (.merge c d))
               (set! dn (+ dn (.bits d)))
               (when rev (.back this key d))))
           (set! n (+ n dn))
           nil))

(defn- empty-sets [dicts ^long ec base]
  (let [k (count dicts) kcols (int-row (remove #{ec} (range k)))]
    (Sets. k dicts ec kcols (when (< 2 k) (rows (map #(nth dicts %) kcols) false nil)) base (object-array 64) (object-array 64) (object-array 64)
           (int-list) (int-list) 0 0 (int-list) nil #?(:clj nil :cljs #js []))))

(defn- sets-of
  "The rows of `r` as sets of column `ec`. Its last round stays the delta."
  [^Rows r ^long ec]
  (let [k (.width r) ^Sets s (empty-sets (.numbering r) ec nil) d (.data r) row (ints-of k) kcols (.keyColumns s)
        enter! (fn [^long from ^long to]
                 (loop [i from]
                   (when (< i to)
                     (dotimes [j k] (iset row j (aget d (+ j (* i k)))))
                     (.putBit s row kcols (aget row ec))
                     (recur (inc i))))
                 (.advance s))]
    (enter! 0 (.low r))
    (enter! (.low r) (.high r))
    s))

;; ---------------------------------------------------------------------- best

;; One value per key, the best that was found so far: column `vc`, the key being
;; the other columns `kcols`, which `ks` numbers. `(better a b)` compares ids.
;; `cur` are the values that rules see, by key, 0 for none, and `later` what this
;; round found that is better. `dk` are the keys that the last round improved. The
;; value that it replaced is gone, so a rule must not have made more of it than
;; the new one does, see `program`.
(defclass Best [^long k dicts ^long vc ^ints kcols ^Rows ks base better ^ints ^:mutable cur ^ints ^:mutable later
                ^Ints ^:mutable dk ^Ints ^:mutable touched ^long ^:mutable n]
  (^long width [_] k)
  (^long column [_] vc)
  (order [_] better)
  (^ints keyColumns [_] kcols)
  (^Rows keyRows [_] ks)
  (numbering [_] dicts)
  (^long size [_] n)
  (^Ints freshKeys [_] dk)
  (^Ints newKeys [_] touched)
  ;; the value for a key, 0 for none
  (^long at [_ ^long key] (if (and (<= 0 key) (< key (alength cur))) (iget cur key) 0))
  (^long found [_ ^long key] (iget later key))
  (^long before [this ^long key ^ints row ^ints regs]
                (if (nil? base) (.at this key) (let [^Best b base ^Rows bs (.keyRows b)] (.at b (.find bs row regs)))))
  (offer [this ^ints row ^ints regs ^long v]
         (let [key (.put ks row regs)]
           (when (<= (alength later) key)
             (let [size (* 2 (inc key))] (set! cur (copy-ints cur size)) (set! later (copy-ints later size))))
           (let [l (iget later key)]
             (if (zero? l)
               (let [c (.before this key row regs)]
                 (when (or (zero? c) (better v c)) (iset later key v) (.push touched key)))
               (when (better v l) (iset later key v))))
           nil))
  (advance [_]
           (.advance ks)
           (set! dk touched)
           (set! touched (int-list))
           (dotimes [j (.size dk)]
             (let [key (aget (.items dk) j)]
               (when (zero? (aget cur key)) (set! n (inc n)))
               (iset cur key (aget later key))
               (iset later key 0)))
           nil))

(defn- best-of [dicts ^long vc better base]
  (let [k (count dicts) kcols (int-row (remove #{vc} (range k)))]
    (Best. k (vec dicts) vc kcols (rows (map #(nth dicts %) kcols) false nil) base better (ints-of 64) (ints-of 64) (int-list) (int-list) 0)))

(defn best
  "A relation that keeps one row per key, with the value in column `vc` for which
   `(better? value other)` holds."
  [dicts vc better?]
  (let [d (nth dicts vc)]
    (best-of dicts vc (fn [a b] (and (not= a b) (better? (value d a) (value d b)))) nil)))

;; --------------------------------------------------------------------- facts

(def ^:private ^:const seek-cost "One seek costs as much as scanning this many datoms." 60)

(defn- ids
  "The ids that the functions `fs` make of `datoms`, one list for each."
  [fs datoms stop]
  (let [k (count fs) fs (object-array fs) lists (object-array (repeatedly k int-list)) n (ints-of 1)]
    (reduce (fn [_ d]
              (dotimes [j k] (let [^Ints l (aget lists j)] (.push l (long ((aget fs j) d)))))
              (iset n 0 (inc (aget n 0)))
              (when (zero? (bit-and (aget n 0) 4095)) (stop))
              nil)
            nil datoms)
    lists))

;; Facts with two columns are kept by both of them, others as rows. `known` holds
;; per column the keys that were read. `asked` are those to fetch, as
;; [column key], or :all. `every` are the keys of the first column once all facts
;; are there: they can be few among many ids.
(defclass Facts [source dicts ^long k ^Rows rows ^Runs ^:mutable fwd ^Runs ^:mutable rev ^Ints every ^objects known
                 ^long ^:mutable n ^long ^:mutable spent ^:mutable full ^:mutable asked]
  (^long width [_] k)
  (^long size [_] n)
  (complete [_] full)
  (numbering [_] dicts)
  (^Rows table [_] rows)
  (^Runs side [_ ^long col] (if (zero? col) fwd rev))
  (wanted [_] asked)
  (reader [_] (:read source))
  (^Ints allKeys [_] every)
  (^long held [_] (cond (not (nil? rows)) (.size rows) full n :else (+ (.total fwd) (.total rev))))
  ;; Can the facts be looked up by one of the columns? By which, or -1.
  (^long path [_ cols] (or (some (:paths source) cols) -1))
  (^boolean cheap [_] (<= (+ spent (* seek-cost (count asked))) n))
  ;; `datoms` are all facts if `col` is -1, else those with `key` there
  (take [_ ^long col ^long key datoms]
        (let [{:keys [columns only stop]} source all? (neg? col)
              ok? (when-not all? (only col key)) datoms (if ok? (filterv ok? datoms) datoms)
              one? (and (nil? rows) (not all?))
              ^objects lists (ids (if one? [(nth columns (- 1 col))] columns) datoms stop) ^Ints a (aget lists 0) m (.size a)]
          (cond
            one? (.put (if (zero? col) fwd rev) key (.items a) m)
            (nil? rows) (let [^Ints b (aget lists 1)]
                          (set! fwd (runs-of (.items a) (.items b) m))
                          (set! rev (runs-of (.items b) (.items a) m))
                          (dotimes [key (.keys fwd)] (when (pos? (.length fwd key)) (.push every key))))
            :else (let [row (ints-of k) regs (int-row (range k))]
                    (dotimes [i m]
                      (dotimes [j k] (let [^Ints l (aget lists j)] (iset row j (aget (.items l) i))))
                      (.put rows row regs))
                    (.advance rows)))
          (if all?
            (do (set! full true) (set! n (if (nil? rows) m (.size rows))))
            (do (set! spent (+ spent seek-cost m)) (let [^Bits b (aget known col)] (.add b key))))
          nil))
  ;; How many to expect for a key before any was read
  (^double unread [_ ^long col] (double (min n (if (and (zero? col) (:single? source)) 1 4))))
  ;; How many facts have `key` in column `col`? Counted if they were read, else estimated.
  (expected [_ ^long col ^long key]
            (if (and (nil? rows) (or full (let [^Bits b (aget known col)] (.has b key))))
              (let [^Runs side (if (zero? col) fwd rev)] (.length side key))
              (when-let [f (:estimate-of source)] (f col key))))
  ;; read what was asked for, or make sure that this key was read
  (load [this ^long col ^long key] (.take this col key ((:read source) (when-not (neg? col) col) key nil)))
  (fetched [_] (set! asked nil))
  ;; Are the facts with `key` in column `col` there, or for -1 all of them? If
  ;; they cannot be read now, remember to fetch them.
  (^boolean ready [this ^long col ^long key]
                  (cond full true
                        (and (<= 0 col) (let [^Bits b (aget known col)] (.has b key))) true
                        (:later? source) (do (cond (= :all asked) nil
                                                   (and (<= 0 col) (.cheap this)) (set! asked (conj (or asked #{}) [col key]))
                                                   :else (set! asked :all))
                                             false)
                        (and (<= 0 col) (.cheap this)) (do (.load this col key) true)
                        :else (do (.load this -1 0) true))))

(defn facts
  "Facts read from the database as they are needed. `estimate` answers how many
   there are, `(estimate-of i key)` how many have `key` in column `i` or nil, and
   `(read i key opts)` those that have `key` in column `i`, one of
   `paths`, or all of them for nil. Of those it takes the ones that `(only i key)`
   accepts, if that is a function. `columns` make ids of them. With `later?` they
   can only be read by `fetch!`. With `single?` a key of the first column has one
   fact at most."
  [dicts {:keys [estimate] :as source}]
  (let [k (count dicts)]
    (Facts. source (vec dicts) k (when (not= 2 k) (relation dicts)) (runs 64) (runs 64) (int-list) (object-array (repeatedly k bits)) (long (estimate)) 0 false nil)))

(defn wants "Keys that a rule could not read yet." [^Facts f] (.wanted f))

#?(:cljs
   (defn fetch! "Read what was asked for, with `opts`." [^Facts f opts]
     (let [asked (.wanted f) read (.reader f)]
       (async
        (loop [todo (if (= :all asked) [[-1 0]] (seq asked))]
          (when-let [[col key] (first todo)]
            (let [ds (read (when-not (neg? col) col) key opts)]
              (.take f col key (if (vector? ds) ds (await ds))))
            (recur (next todo))))
        (.fetched f)
        nil))))

;; ----------------------------------------------------------------- relations

(defn expected "How many facts have `key` in column `col`, if there is a way to tell." [^Facts r col key] (.expected r (long col) (long key)))
(defn- facts? [r] (instance? Facts r))
(defn- sets? [r] (instance? Sets r))
(defn best? [r] (instance? Best r))

(defn arity ^long [r] (cond (facts? r) (.width ^Facts r) (sets? r) (.width ^Sets r) (best? r) (.width ^Best r) :else (.width ^Rows r)))
(defn dicts [r] (cond (facts? r) (.numbering ^Facts r) (sets? r) (.numbering ^Sets r) (best? r) (.numbering ^Best r) :else (.numbering ^Rows r)))
(defn dict-at [r i] (nth (dicts r) i))
(defn size ^long [r] (cond (facts? r) (.size ^Facts r) (sets? r) (.size ^Sets r) (best? r) (.size ^Best r) :else (.size ^Rows r)))
(defn held "Rows in memory." ^long [r] (if (facts? r) (.held ^Facts r) (size r)))
(defn delta ^long [r] (cond (facts? r) 0 (sets? r) (.fresh ^Sets r) (best? r) (let [^Ints ks (.freshKeys ^Best r)] (.size ks)) :else (- (.high ^Rows r) (.low ^Rows r))))
(defn advance! [r] (cond (sets? r) (.advance ^Sets r) (best? r) (.advance ^Best r) :else (.advance ^Rows r)))
(defn full? [^Facts r] (.complete r))
(defn form [r] (cond (facts? r) "Facts" (sets? r) "Sets" (best? r) "Best" :else "Rows"))

(defn- key-places
  "Of the columns `cols` those that are key columns, by their place in the key."
  [^Sets r cols]
  (into [] (comp (remove #{(.column r)}) (map #(key-place % (.column r)))) cols))

(defn- per-key [^Runs x] (if (zero? (.distinct x)) 0.0 (/ (double (.total x)) (.distinct x))))

(defn- counted-per-key
  "How many rows of `r` have the same ids in `cols`, by a look at up to 100,000 of
   them: each marks a bit for its key, and few bits stay for few keys."
  ^double [^Rows r cols]
  (let [d (.data r) k (.width r) n (long (min 100000 (.size r))) cols (int-row cols)
        words (long (loop [w 64] (if (< (* 32 w) (* 8 n)) (recur (* 2 w)) w))) m (dec (* 32 words)) marks (ints-of words)
        free (long (loop [i 0 free (* 32 words)]
                     (if (< i n)
                       (let [h (bit-and (hash-at d (* i k) cols) m) w (unsigned-bit-shift-right h 5) b (bit-shift-left 1 (bit-and h 31)) x (aget marks w)]
                         (if (zero? (bit-and x b)) (do (iset marks w (bit-or x b)) (recur (inc i) (dec free))) (recur (inc i) free)))
                       free)))
        bits (* 32.0 words)
        ;; keys that share a bit are taken into account
        keys (* -1.0 bits (#?(:clj Math/log :cljs js/Math.log) (/ (double (max 1 free)) bits)))]
    (/ (double n) (max 1.0 keys))))

(defn fanout
  "How many rows to expect when the columns `cols` are known."
  [r cols]
  (cond
    (= (count cols) (arity r)) 0.5
    (best? r) (let [^Best r r vc (.column r) places (into [] (comp (remove #{vc}) (map #(key-place % vc))) cols)]
                (cond (empty? places) (double (.size r))
                      (= (count places) (alength (.keyColumns r))) 0.9
                      :else (fanout (.keyRows r) places)))
    (sets? r) (let [^Sets r r n (double (.size r)) ec (.column r) places (key-places r cols)
                    per (/ n (max 1 (.distinct r))) e? (boolean (some #{ec} cols))]
                (cond (empty? places) (max 0.1 (/ n (max 1 (dict-size (dict-at r ec)))))
                      (nil? (.keyRows r)) per
                      :else (max 0.1 (* (if (= (count places) (alength (.keyColumns r))) 1.0 (double (fanout (.keyRows r) places))) (if e? 0.5 per)))))
    (and (facts? r) (= 2 (arity r))) (let [^Runs x (.side ^Facts r (long (first cols)))] (if (zero? (.distinct x)) (.unread ^Facts r (long (first cols))) (per-key x)))
    :else (let [^Rows rows (if (facts? r) (.table ^Facts r) r) ^Index x (.knownIndex rows cols)]
            (cond (and x (< 0.0 (per-key (.found x)))) (per-key (.found x))
                  (facts? r) (min (size r) 4)
                  (zero? (.size rows)) 1.0
                  :else (counted-per-key rows cols)))))

(defn seen-per-key
  "How many rows the keys of facts had so far, for each of two columns."
  [r]
  (when (and (facts? r) (= 2 (arity r)))
    [(per-key (.side ^Facts r 0)) (per-key (.side ^Facts r 1))]))

(defn set-column [r] (when (sets? r) (.column ^Sets r)))
(defn sets
  "The same rows as one set of column `ec` per key, or `r` itself if keys have
   too few rows to make that worthwhile."
  [r ec]
  (let [^Sets s (sets-of r ec)] (if (<= (* 2 (.distinct s)) (.size s)) s r)))
(defn keys-with
  "Expected keys when `cols` are known, for a rule that takes their sets whole."
  [^Sets r cols]
  (if (empty? cols) (.distinct r) (/ (double (fanout r cols)) (max 1.0 (/ (double (.size r)) (max 1 (.distinct r)))))))

(defn columns
  "All rows, one array per column."
  [r]
  (let [k (arity r) n (size r) out (object-array (repeatedly k #(ints-of n)))]
    (if (sets? r)
      (let [^Sets r r kcols (.keyColumns r) ^ints es (aget out (.column r)) ^objects cur (.sets r)]
        (loop [key 0 at 0]
          (when (< key (alength cur))
            (let [^Bits b (aget cur key) to (if (nil? b) at (+ at (.bits b)))]
              (when-not (nil? b)
                (let [i (ints-of 1)]
                  (do-bits [e b] (iset es (+ at (aget i 0)) e) (iset i 0 (inc (aget i 0)))))
                (dotimes [z (alength kcols)] (fill-ints (aget out (aget kcols z)) (.keyColumn r key z) at to)))
              (recur (inc key) to)))))
      (let [d (.data ^Rows r)]
        (dotimes [j k] (let [^ints c (aget out j)] (dotimes [i n] (iset c i (aget d (+ j (* i k)))))))))
    (vec out)))

(defn add! [^Rows r ^ints row ^ints regs] (.put r row regs))

(defn settled
  "The rows of `r`, a relation of best values, once no better one can follow."
  [^Best r]
  (let [k (.width r) vc (.column r) kcols (.keyColumns r) n (alength kcols) ^Rows ks (.keyRows r) d (.data ks)
        out (relation (.numbering r)) row (ints-of k) regs (int-row (range k))]
    (dotimes [key (.high ks)]
      (let [v (.at r key)]
        (when-not (zero? v)
          (iset row vc v)
          (dotimes [i n] (iset row (aget kcols i) (aget d (+ i (* n key)))))
          (add! out row regs))))
    (advance! out)
    out))

(defn fold!
  "Add to `to` a row for each group of the rows of `r`: `(f ids)` gives the id of
   its value from an array of the ids in column `vc`."
  [r to vc f stop]
  (let [k (arity r) cols (object-array (columns r)) n (alength ^ints (aget cols 0)) vc (long vc)
        kcols (int-row (remove #{vc} (range k))) nk (alength kcols) regs (int-row (range nk)) key (ints-of nk)
        ^Rows ks (rows (map #(dict-at r %) kcols) false nil) numbers (ints-of n)]
    (dotimes [i n]
      (dotimes [j nk] (let [^ints c (aget cols (aget kcols j))] (iset key j (aget c i))))
      (.put ks key regs)
      (iset numbers i (.find ks key regs)))
    (let [^Runs groups (runs-of numbers (aget cols vc) n) row (ints-of k) all (int-row (range k)) ^ints items (.items groups) d (.data ks)]
      (dotimes [g (.size ks)]
        (when (zero? (bit-and g 1023)) (stop))
        (let [m (.length groups g) ids (ints-of m) from (.from groups g)]
          (dotimes [i m] (iset ids i (aget items (+ from i))))
          (iset row vc (f ids))
          (dotimes [j nk] (iset row (aget kcols j) (aget d (+ j (* g nk)))))
          (add! to row all))))))

;; -------------------------------------------------------------------- steps
;;
;; A step is a function of the registers and the context of the run. It calls
;; the next step per match.

(defn- plan-of
  "Per column the register to put it into and the one to compare it with, or -1."
  ^ints [bind check]
  (int-row (interleave bind check)))

(defn- take-row
  "Bind and compare the columns of the row at `o`. False if one differs."
  [^ints d ^long o ^ints plan ^ints rs]
  (let [n (alength plan)]
    (loop [j 0 o o]
      (if (== j n)
        true
        (let [v (aget d o) b (aget plan j) c (aget plan (inc j))]
          (when (<= 0 b) (iset rs b v))
          (if (or (neg? c) (== v (aget rs c))) (recur (+ j 2) (inc o)) false))))))

(defn- take-key
  "The same for the key columns of a set."
  [^Sets r ^long key ^ints plan ^ints rs]
  (let [kcols (.keyColumns r) n (alength kcols)]
    (loop [i 0]
      (if (== i n)
        true
        (let [j (* 2 (aget kcols i)) v (.keyColumn r key i) b (aget plan j) c (aget plan (inc j))]
          (when (<= 0 b) (iset rs b v))
          (if (or (neg? c) (== v (aget rs c))) (recur (inc i)) false))))))

(defn- take-best
  "The same for a key and its value."
  [^Best r ^long key ^ints plan ^ints rs]
  (let [v (.at r key) j (* 2 (.column r)) kcols (.keyColumns r) n (alength kcols) ^Rows ks (.keyRows r) d (.data ks) o (* n key)]
    (if (zero? v)
      false
      (let [b (aget plan j) c (aget plan (inc j))]
        (when (<= 0 b) (iset rs b v))
        (if (not (or (neg? c) (== v (aget rs c))))
          false
          (loop [i 0]
            (if (== i n)
              true
              (let [j (* 2 (aget kcols i)) v (aget d (+ o i)) b (aget plan j) c (aget plan (inc j))]
                (when (<= 0 b) (iset rs b v))
                (if (or (neg? c) (== v (aget rs c))) (recur (inc i)) false)))))))))

(defn- elements
  "Go on with every id of a set, with the one that is known, or with the whole set."
  [^long ec ^ints plan whole? then]
  (let [b (aget plan (* 2 ec)) c (aget plan (inc (* 2 ec)))]
    (cond whole? (fn [rs ^Context cx ^Bits s] (.hold cx s) (then rs cx))
          (<= 0 c) (fn [^ints rs cx ^Bits s] (when (.has s (aget rs c)) (then rs cx)))
          (neg? b) (fn [rs cx _] (then rs cx))
          :else (fn [^ints rs ^Context cx ^Bits s]
                  (.tick cx (.size s))
                  (do-bits [e s] (iset rs b e) (then rs cx))))))

(defn emit [to regs]
  (let [regs (int-row regs)]
    (cond
      (best? to)
      (let [^Best to to v (aget regs (.column to)) kregs (int-row (map #(aget regs %) (.keyColumns to)))]
        (fn [^ints rs ^Context cx] (.offer ^Best (.output cx) rs kregs (aget rs v))))

      (sets? to)
      (let [^Sets to to e (aget regs (.column to)) kregs (int-row (map #(aget regs %) (.keyColumns to)))]
        (fn [^ints rs ^Context cx] (.putBit ^Sets (.output cx) rs kregs (aget rs e))))

      :else (fn [^ints rs ^Context cx] (.put ^Rows (.output cx) rs regs) nil))))

(defn union
  "The set in hand joins the set of a key."
  [regs]
  (let [regs (int-row regs)] (fn [^ints rs ^Context cx] (let [^Bits b (.held cx)] (.tick cx (.size b))) (.putBits ^Sets (.output cx) rs regs cx))))

(defn same [^long a ^long b not? then]
  (if not?
    (fn [^ints rs cx] (when-not (== (aget rs a) (aget rs b)) (then rs cx)))
    (fn [^ints rs cx] (when (== (aget rs a) (aget rs b)) (then rs cx)))))
(defn where [pred then] (fn [rs ^Context cx] (.tick cx 0) (when (pred rs) (then rs cx))))
(defn each
  "Bind and compare the rows of ids that `f` computes from the registers."
  [f bind check then]
  (let [plan (plan-of bind check)]
    (fn [rs ^Context cx] (doseq [row (f rs)] (.tick cx 0) (when (take-row row 0 plan rs) (then rs cx))))))
(defn bind
  "Put the id that `f` computes from the registers into `out`; 0 is no answer."
  [f ^long out check? then]
  (fn [^ints rs ^Context cx]
    (.tick cx 0)
    (let [v (long (f rs))]
      (cond (zero? v) nil
            (not check?) (do (iset rs out v) (then rs cx))
            (== v (aget rs out)) (then rs cx)))))

;; Column `col` of a relation of two columns. `at` answers the runs that hold the
;; ids in the other column for a key, or nil if they have to be fetched.
(defclass Side [^Facts facts ^Index index ^Runs all ^long col ^long path]
  (^Runs at [_ ^long key]
            (cond (not (nil? index)) (.found index)
                  (nil? facts) all
                  (.ready facts path key) (.side facts col)
                  :else nil)))
(defn- side-of ^Side [r ^long col]
  (cond (facts? r) (Side. r nil nil col (.path ^Facts r [col]))
        (sets? r) (Side. nil nil (.reverse ^Sets r) col 0)
        :else (Side. nil (.index ^Rows r [col]) nil col 0)))

(defn has [r regs not? then]
  (let [want (not not?) ks (int-row regs)
        there? (cond
                 (sets? r) (let [^Sets r r e (aget ks (.column r)) kregs (int-row (map #(aget ks %) (.keyColumns r)))]
                             (fn [^ints rs] (.has r rs kregs (aget rs e))))
                 (best? r) (let [^Best r r v (aget ks (.column r)) kregs (int-row (map #(aget ks %) (.keyColumns r))) ^Rows keys (.keyRows r)]
                             (fn [^ints rs] (== (aget rs v) (.at r (.find keys rs kregs)))))
                 (not (facts? r)) (fn [^ints rs] (<= 0 (.find ^Rows r rs ks)))
                 :else (let [^Facts r r path (.path r (range (.width r))) reg (iget ks (max 0 path)) ^Rows rows (.table r) other (if (nil? rows) (iget ks (- 1 (max 0 path))) 0)]
                         (fn [^ints rs]
                           (if (.ready r path (aget rs reg))
                             (if (nil? rows) (let [^Runs x (.side r (max 0 path))] (.has x (aget rs reg) (aget rs other))) (<= 0 (.find rows rs ks)))
                             :unknown))))]
    (fn [rs ^Context cx] (.tick cx 0) (when (= want (there? rs)) (then rs cx)))))

(defn- any
  "Go on if there is a row with this key, or for `want` false if there is none."
  [r col key want then]
  (if (and (sets? r) (not= col (.column ^Sets r)))
    (let [key (long key)] (fn [^ints rs ^Context cx] (.tick cx 0) (when (= want (some? (.known ^Sets r (aget rs key)))) (then rs cx))))
    (let [^Side side (side-of r col) key (long key)]
      (fn [^ints rs ^Context cx]
        (.tick cx 0)
        (let [k (aget rs key) ^Runs x (.at side k)]
          (when (and x (= want (pos? (.length x k)))) (then rs cx)))))))
(defn none [r col key then] (any r col key false then))

(defn- through-sets
  "`cols` are the known columns, `regs` their registers."
  [^Sets r cols regs ^ints plan whole? then]
  (let [ec (.column r) places (key-places r cols) more (elements ec plan whole? then)
        kregs (int-row (keep (fn [[c reg]] (when (not= c ec) reg)) (map vector cols regs)))]
    (cond
      (= (count places) (alength (.keyColumns r)))
      (fn [^ints rs ^Context cx]
        (.tick cx 0)
        (let [b (.known r (.findKey r rs kregs))] (when-not (nil? b) (more rs cx b))))

      (empty? places)
      (let [^Runs x (.reverse r) e (long (first regs))]
        (fn [^ints rs ^Context cx]
          (let [e (aget rs e) n (.length x e)]
            (.tick cx n)
            (when (pos? n)
              (let [keys (.items x) from (.from x e)]
                (dotimes [i n] (when (take-key r (aget keys (+ from i)) plan rs) (then rs cx))))))))

      :else
      (let [^Rows ks (.keyRows r) ^Index x (.index ks places)]
        (fn [^ints rs ^Context cx]
          (let [b (.keyOf x rs kregs) ^Runs runs (.found x) n (.length runs b)]
            (.tick cx n)
            (when (pos? n)
              (let [keys (.items runs) from (.from runs b)]
                (dotimes [i n]
                  (let [key (aget keys (+ from i))]
                    (when (take-key r key plan rs)
                      (let [s (.known r key)] (when-not (nil? s) (more rs cx s))))))))))))))

(defn- through-best [^Best r cols regs ^ints plan then]
  (let [vc (.column r) ^Rows ks (.keyRows r)
        known (into [] (comp (remove (fn [[c _]] (= c vc))) (map (fn [[c reg]] [(key-place c vc) reg]))) (map vector cols regs))
        places (mapv first known) kregs (int-row (map second known))]
    (cond
      (= (count places) (alength (.keyColumns r)))
      (let [kregs (int-row (map second (sort-by first known)))]
        (fn [^ints rs ^Context cx]
          (.tick cx 0)
          (let [key (.find ks rs kregs)] (when (and (<= 0 key) (take-best r key plan rs)) (then rs cx)))))

      (empty? places)
      (fn [^ints rs ^Context cx]
        (dotimes [key (.high ks)] (.tick cx 0) (when (take-best r key plan rs) (then rs cx))))

      :else
      (let [^Index x (.index ks places)]
        (fn [^ints rs ^Context cx]
          (let [b (.keyOf x rs kregs) ^Runs runs (.found x) n (.length runs b)]
            (.tick cx n)
            (when (pos? n)
              (let [keys (.items runs) from (.from runs b)]
                (dotimes [i n] (when (take-best r (aget keys (+ from i)) plan rs) (then rs cx)))))))))))

(defn probe-rows [r cols regs bind check whole? then]
  (let [plan (plan-of bind check)]
    (cond
      (best? r) (through-best r cols regs plan then)
      (sets? r) (through-sets r cols regs plan whole? then)
      :else
      (let [^Facts f (when (facts? r) r) ^Rows rows (if f (.table f) r) ^Index x (.index rows cols) kregs (int-row regs) k (.width rows)
            path (if f (.path f cols) -1) reg (if (neg? path) 0 (long (some (fn [[c reg]] (when (= c path) reg)) (map vector cols regs))))]
        (fn [^ints rs ^Context cx]
          (when (or (nil? f) (.ready f path (aget rs reg)))
            (let [b (.keyOf x rs kregs) ^Runs runs (.found x) n (.length runs b)]
              (.tick cx n)
              (when (pos? n)
                (let [found (.items runs) from (.from runs b) d (.data rows)]
                  (dotimes [i n] (when (take-row d (* k (aget found (+ from i))) plan rs) (then rs cx))))))))))))

(defn probe
  "Relations of two columns: column `col` is known, the other one goes to the
   register `out`, or -1 if only its existence matters."
  [r col key out whole? then]
  (cond
    (best? r)
    (let [plan (int-row [-1 -1 -1 -1])]
      (iset plan (* 2 (- 1 (long col))) (long out))
      (iset plan (inc (* 2 (long col))) (long key))
      (through-best r [col] [key] plan then))
    (and (neg? (long out)) (not whole?)) (any r col key true then)
    (and (sets? r) (not= col (.column ^Sets r)))
    (let [plan (int-row [-1 -1 -1 -1])]
      (iset plan (* 2 (- 1 (long col))) (long out))
      (through-sets r [col] [key] plan whole? then))
    :else
    (let [^Side side (side-of r col) key (long key) out (long out)]
      (fn [^ints rs ^Context cx]
        (let [k (aget rs key) ^Runs x (.at side k)]
          (when x
            (let [n (.length x k)]
              (.tick cx n)
              (when (pos? n)
                (let [found (.items x) from (.from x k)]
                  (dotimes [i n] (iset rs out (aget found (+ from i))) (then rs cx)))))))))))

(defn probe-emit
  "`probe` and `emit` in one, for a relation of pairs: the ids found and the one
   in register `other`. For sets, `col` is their column."
  [r col key first? other]
  (let [^Side side (side-of r col) key (long key) other (long other)]
    (fn [^ints rs ^Context cx]
      (let [k (aget rs key) ^Runs x (.at side k)]
        (when x
          (let [n (.length x k)]
            (.tick cx n)
            (when (pos? n) (.putRun ^Rows (.output cx) (.items x) (.from x k) n (aget rs other) first?))))))))

;; ---------------------------------------------------------------- execution

(defn- feeder
  "How many pieces the rows of `r` are in, all of them or the last round's, and a
   function that runs `then` for those of some pieces."
  [r all? whole? bind check then]
  (let [plan (plan-of bind check)]
    (cond
      (best? r)
      (let [^Best r r ^Rows ks (.keyRows r)]
        [(fn [] (if all? (.high ks) (delta r)))
         (fn [^ints rs ^Context cx ^long from ^long to]
           (let [^Ints fresh (.freshKeys r) keys (.items fresh)]
             (loop [j from]
               (when (< j to)
                 (.tick cx 0)
                 (when (take-best r (if all? j (iget keys j)) plan rs) (then rs cx))
                 (recur (inc j))))))])

      (sets? r)
      (let [^Sets r r more (elements (.column r) plan whole? then)]
        [(fn [] (let [^Ints ks (if all? (.allKeys r) (.freshKeys r))] (.size ks)))
         (fn [^ints rs ^Context cx ^long from ^long to]
           (let [^objects sets (if all? (.sets r) (.freshSets r)) ^Ints ks (if all? (.allKeys r) (.freshKeys r)) keys (.items ks)]
             (loop [j from]
               (when (< j to)
                 (.tick cx 0)
                 (let [key (iget keys j) s (aget sets key)]
                   (when (and (some? s) (take-key r key plan rs)) (more rs cx s)))
                 (recur (inc j))))))])

      (and (facts? r) (= 2 (arity r)))
      (let [^Facts r r]
        [(fn [] (if (.ready r -1 0) (let [^Ints ks (.allKeys r)] (.size ks)) 0))
         (fn [^ints rs ^Context cx ^long from ^long to]
           (let [^Runs x (.side r 0) items (.items x) pair (ints-of 2) ^Ints ks (.allKeys r) keys (.items ks)]
             (loop [j from]
               (when (< j to)
                 (let [key (iget keys j) n (.length x key) at (.from x key)]
                   (.tick cx n)
                   (iset pair 0 key)
                   (dotimes [i n]
                     (iset pair 1 (aget items (+ at i)))
                     (when (take-row pair 0 plan rs) (then rs cx))))
                 (recur (inc j))))))])

      :else
      (let [^Facts f (when (facts? r) r) ^Rows rows (if f (.table f) r) k (.width rows) start (fn ^long [] (if (or f all?) 0 (.low rows)))]
        [(fn [] (if (or (nil? f) (.ready f -1 0)) (- (.high rows) (long (start))) 0))
         (fn [^ints rs ^Context cx ^long from ^long to]
           (let [d (.data rows) start (long (start)) to (+ start to)]
             (loop [i (+ start from)]
               (when (< i to)
                 (.tick cx 0)
                 (when (take-row d (* i k) plan rs) (then rs cx))
                 (recur (inc i))))))]))))

(defn scan "Every row, where nothing that it shares is known yet." [r whole? bind check then]
  (let [[pieces feed] (feeder r true whole? bind check then)] (fn [rs cx] (feed rs cx 0 (pieces)))))

(defn rule
  "Rows of `driver`, all of them or the last round's, then the steps. `reads` are
   the relations of the body."
  [{:keys [driver all? whole? bind check then] :as r}]
  (cond-> r driver (assoc :feeder (feeder driver all? whole? bind check then))))

(defn- context [stop out] (Context. stop out 0 nil (ints-of 64) (words-of 64)))

#?(:clj
   (defn- fork
     "An empty relation in which a thread collects what is new to `r`."
     [r]
     (cond
       (sets? r) (empty-sets (dicts r) (.column ^Sets r) r)
       (best? r) (let [^Best r r] (best-of (dicts r) (.column r) (.order r) r))
       :else (rows (dicts r) (= 2 (arity r)) r))))

#?(:clj
   (defn- absorb [r fork]
     (cond
       (best? r)
       (let [^Best r r ^Best fork fork ^Ints keys (.newKeys fork) n (alength (.keyColumns r)) regs (int-row (range n)) row (ints-of n) ^Rows ks (.keyRows fork) d (.data ks)]
         (dotimes [i (.size keys)]
           (let [key (aget (.items keys) i)]
             (dotimes [j n] (iset row j (aget d (+ j (* n key)))))
             (.offer r row regs (.found fork key)))))

       (sets? r)
       (let [^Sets r r ^Sets fork fork keys (.newKeys fork) kregs (int-row (range (dec (.width r)))) row (ints-of (.width r))]
         (dotimes [i (.size keys)]
           (let [key (aget (.items keys) i)]
             (dotimes [j (alength kregs)] (iset row j (.keyColumn fork key j)))
             (.merge ^Bits (.target r (.keyOf r row kregs)) (.target fork key)))))

       :else
       (let [^Rows r r ^Rows fork (doto ^Rows fork (.flush)) k (.width r) d (.data fork) row (ints-of k) regs (int-row (range k))]
         (dotimes [i (.size fork)]
           (dotimes [j k] (iset row j (aget d (+ j (* i k)))))
           (.put r row regs))))))

#?(:clj
   (defn- run-parallel [{:keys [reads out init feeder driver]} {:keys [^long threads ^ExecutorService workers]} stop]
     ;; threads only read, so what is loaded by key is loaded before
     (doseq [r reads :when (facts? r)] (.ready ^Facts r -1 0))
     (let [[pieces feed] feeder n (long (pieces)) step (if (sets? driver) 32 1024) at (AtomicLong.)
           ;; the slots that all threads fill, and what made one of them fail, which ends the others
           collected (AtomicLong.) failure (AtomicReference.) slots (inc (arity out))
           work (fn []
                  (let [to (fork out) mine (long-array 1)
                        stop (fn []
                               (when (.get failure) (throw (CancellationException.)))
                               (let [now (* slots (size to))]
                                 (stop (.addAndGet collected (- now (aget mine 0))))
                                 (aset mine 0 now)))
                        cx (context stop to) rs (int-row init)]
                    (try
                      (loop []
                        (let [from (.getAndAdd at step)]
                          (when (< from n)
                            (stop)
                            (feed rs cx from (min n (+ from step)))
                            (recur))))
                      to
                      (catch Throwable e (.compareAndSet failure nil e) (throw e)))))
           ;; rules may call functions that read dynamic vars
           running (mapv (fn [_] (.submit workers ^Callable (bound-fn* work))) (range (min threads (quot (+ n step -1) step))))]
       (doseq [to (try (mapv (fn [^Future f] (.get f)) running)
                       (catch ExecutionException _ (throw ^Throwable (.get failure)))
                       (catch InterruptedException e (.compareAndSet failure nil e) (throw e)))]
         (absorb out to)))))

(defn run!
  "Run a rule. `stop` is called often. Threads tell it how many slots they have
   filled with rows that the relations do not have yet."
  [{:keys [feeder then init out driver] :as r} pool stop]
  (stop)
  (if (nil? driver)
    (then (int-row init) (context stop out))
    (let [[pieces feed] feeder n (long (pieces))]
      (if (and pool (< (if (sets? driver) 64 2048) n))
        #?(:clj (run-parallel r pool stop) :cljs nil)
        (feed (int-row init) (context stop out) 0 n))))
  nil)

(def ^:private workers
  #?(:clj (delay (Executors/newCachedThreadPool
                  (reify ThreadFactory (newThread [_ r] (doto (Thread. r "datahike-rules") (.setDaemon true))))))
     :cljs nil))

(defn pool [threads] #?(:clj (when (< 1 (long threads)) {:threads threads :workers @workers}) :cljs nil))

(defn now [] #?(:clj (System/nanoTime) :cljs (* 1e6 (.getTime (js/Date.)))))
