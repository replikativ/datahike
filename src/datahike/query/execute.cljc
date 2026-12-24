(ns datahike.query.execute
  "Execution engine for query plans.
   Supports fused scan+merge for entity groups, hash-probe value joins,
   anti-merge NOT, and direct-to-HashSet output."
  (:require
   [clojure.set :as set]
   [is.simm.partial-cps.async :as pa #?@(:cljs [:refer [await] :refer-macros [async async+sync]]
                                         :clj [:refer [async+sync]])]
   [datahike.constants :refer [e0 tx0 emax txmax]]
   [datahike.array :as da]
   [datahike.datom :as datom :refer [datom]]
   [datahike.db.interface :as dbi]
   [datahike.db.utils :as dbu]
   [datahike.index.interface :as di]
   [datahike.query.analyze :as analyze]
   [datahike.query.plan :as plan]
   [datahike.query.logical :as logical]
   [datahike.query.relation :as rel]
   [datahike.query.resource :as resource]
   [datahike.query.resolve :as qr]
   [datahike.tools :refer [date->epoch-ms]]
   #?(:clj [datahike.index.secondary :as sec])
   #?(:clj [datahike.index.entity-set :as es])
   #?(:clj [datahike.query :as legacy])
   #?(:cljs [org.replikativ.persistent-sorted-set.btset :refer [BTSet]])
   [datahike.db :as db #?@(:cljs [:refer [AsOfDB SinceDB HistoricalDB FilteredDB]])]
   [replikativ.logging :as log])
  #?(:cljs (:require-macros [datahike.query.execute :refer [datom-slot scan-filter scan-filter-temporal emit-tuple check-cancel!]]))
  #?(:clj (:import [datahike.datom Datom]
                   [datahike.db AsOfDB SinceDB HistoricalDB FilteredDB]
                   [org.replikativ.persistent_sorted_set
                    PersistentSortedSet
                    PersistentSortedSet$ForwardCursor])))

#?(:clj (set! *warn-on-reflection* true))

#?(:clj (def ^:private ^Class object-array-class (Class/forName "[Ljava.lang.Object;")))

#?(:clj (import 'datahike.query.relation.Relation))

(declare execute-plan)

;; ---------------------------------------------------------------------------
;; Mid-query cancellation.
;;
;; `cancel` is an optional IDeref (typically a Volatile) threaded through the
;; query context. When its stored value is truthy, the next `check-cancel!`
;; throws. A timeout descriptor becomes :datahike/query-timeout; an explicit
;; protocol cancellation remains :datahike/canceled.
;;
;; Explicit cancellation remains protocol-agnostic and carries
;; :datahike/canceled only. Adapter layers (pgwire, client drivers) map that
;; to their own error codes at the boundary.
;;
;; Cost model: when `cancel` is nil (non-pgwire callers), the nil guard
;; short-circuits before any deref — a single ifnull + predicted-not-taken
;; branch per check, far below measurement noise.

(defmacro check-cancel!
  "Throw the typed timeout or :datahike/canceled represented by `cancel` (a
   Volatile, Atom, composite IDeref, or nil). No-op on nil. Hot-path safe: callers should bind the value
   from `(:cancel ctx)` to a local *outside* any tight loop, then pass the
   local to this macro inside the loop.

   On the JVM, expands to a direct `.deref` via IDeref (monomorphic when the
   local is always a Volatile). On CLJS, uses `deref` (protocol dispatch);
   cancel in CLJS is not currently exercised in the hot path."
  [cancel]
  (if (:ns &env)
    ;; CLJS expansion
    `(when-let [c# ~cancel]
       (when-let [v# (cljs.core/deref c#)]
         (if (= :datahike/query-timeout (:type v#))
           (throw (ex-info "query timed out" v#))
           (throw (ex-info "query canceled" {:datahike/canceled true})))))
    ;; CLJ expansion — direct .deref via IDeref hint
    `(when-let [^clojure.lang.IDeref c# ~cancel]
       (when-let [v# (.deref c#)]
         (if (= :datahike/query-timeout (:type v#))
           (throw (ex-info "query timed out" v#))
           (throw (ex-info "query canceled" {:datahike/canceled true})))))))

;; ---------------------------------------------------------------------------
;; Cross-platform helpers

(defn- pss-instance?
  "Check if x is a PersistentSortedSet (CLJ) or BTSet (CLJS)."
  [x]
  #?(:clj  (instance? PersistentSortedSet x)
     :cljs (instance? BTSet x)))

(defn- pss-lookup-ge
  "Cross-platform lookupGE: first element >= key."
  [pss key]
  #?(:clj  (.lookupGE ^PersistentSortedSet pss key)
     :cljs (di/-lookup-ge pss key)))

(defn- make-result-list
  "Create a mutable list for collecting results."
  [capacity]
  #?(:clj  (java.util.ArrayList. (int capacity))
     :cljs #js []))

(defn- result-list-add [list x]
  #?(:clj  (.add ^java.util.ArrayList list x)
     :cljs (.push list x)))

(defn- result-list-size [list]
  #?(:clj  (.size ^java.util.ArrayList list)
     :cljs (.-length list)))

(defn- result-list-get [list i]
  #?(:clj  (.get ^java.util.ArrayList list (int i))
     :cljs (aget list i)))

(defn- result-list-set [list i v]
  #?(:clj  (.set ^java.util.ArrayList list (int i) v)
     :cljs (aset list i v)))

(defn- result-list-trim
  "Remove all entries from index `from` to end."
  [list from]
  #?(:clj  (loop [i (dec (result-list-size list))]
             (when (>= i from)
               (.remove ^java.util.ArrayList list (int i))
               (recur (dec i))))
     :cljs (.splice list from)))

;; A probe set plays TWO roles, and they want opposite representations.
;; Membership (`contains?`) needs a content KEY, so two equal-content arrays
;; collide as they should. Index seeks need the RAW value: an ArrayKey is not
;; the stored value and is not Comparable, and handing one to a seek returned
;; nothing for one probe value and threw a ClassCastException for two.
;;
;; Carrying both in one type, built by one constructor, is what makes that
;; unrepresentable: there is no accessor that hands `members` to a seek, and no
;; way to obtain one half without the other. Before this the invariant lived in
;; two unrelated guards in two files, and it was already incomplete — a RAW set
;; from `pattern-probe-set` was handed to `scan-filter`, which wraps its
;; argument, so the hazard ran in both directions and only one had a guard.
(deftype ProbeSet [members seekvals account])

(defn- bounded-probe-capacity
  "Clamp an advisory initial capacity to affordable logical entries.
   This does not account for native collection load factors or allocator bytes."
  [capacity slots-per-entry]
  (if-some [limit resource/*max-intermediate-slots*]
    (min capacity (quot limit slots-per-entry))
    capacity))

(defn- make-probe-set
  "A mutable probe set for hash-probe joins: content keys for membership, raw
   values for seeks."
  [capacity]
  (let [account (resource/account :probe-set)
        capacity (bounded-probe-capacity capacity 2)]
    #?(:clj (ProbeSet. (java.util.HashSet. (int capacity))
                       (java.util.ArrayList. (int capacity)) account)
       :cljs (ProbeSet. (volatile! (transient #{})) (array) account))))

;; JVM containers compare scalar values with equals/hashCode; ClojureScript's
;; local transient containers use Clojure value equality too. Native JS Map/Set
;; would distinguish separately allocated equal keywords, symbols and vectors,
;; so a value self-join could silently return only its diagonal. Array values
;; still need the content wrapper appropriate to each container. Canonicalizing
;; an array key may copy its payload; scalar payload allocation is outside this
;; structural reference policy, which is not a general heap-size bound.
(def ^:private probe-key #?(:clj da/native-key :cljs da/value-key))

(defn- probe-set-add
  "Add `x` — its content key for membership, and the raw value for seeks.

   The raw value is appended ONLY when the key was new. A HashSet dedupes by
   definition and a parallel list does not, and the temporal seek branch builds
   one slice PER value in that list and concatenates: a duplicate would
   duplicate its whole slice and silently duplicate rows. It also keeps
   `probe-set-size` — which is the K in the cost threshold — equal to the
   number of seeks the decision is actually buying."
  [^ProbeSet s x]
  (let [k (probe-key x)
        account (.-account s)]
    #?(:clj (let [^java.util.HashSet members (.-members s)]
              (if account
                (when-not (.contains members k)
                  ;; Membership and raw seek entries are admitted together,
                  ;; before either container mutates. Duplicates retain neither.
                  (resource/reserve! account 2)
                  (.add members k)
                  (.add ^java.util.ArrayList (.-seekvals s) x))
                (when (.add members k)
                  (.add ^java.util.ArrayList (.-seekvals s) x))))
       :cljs (let [members (.-members s)]
               (when-not (contains? @members k)
                 (resource/reserve! account 2)
                 (vswap! members conj! k)
                 (.push (.-seekvals s) x))))))

(defn- probe-set-contains? [^ProbeSet s x]
  (let [k (probe-key x)]
    #?(:clj  (.contains ^java.util.HashSet (.-members s) k)
       :cljs (contains? @(.-members s) k))))

(defn- probe-set-size [^ProbeSet s]
  #?(:clj  (.size ^java.util.HashSet (.-members s))
     :cljs (count @(.-members s))))

(defn- probe-set-seek-vals
  "The RAW values, for index seeks only. Call sites: the two seek paths, and
   nowhere else — this is per-scan work, not per-datom."
  [^ProbeSet s]
  (.-seekvals s))

#?(:clj
   (defn- probe-set-sorted-seek-array
     "Raw probe values as an array in INDEX order — `compare-value` is what the
      *-quick datom comparators use, so a ForwardCursor seeking these never
      moves backwards. Never the members: an ArrayKey is not the stored value
      and is not Comparable. For a seek by entity only the values that can be an
      entity id: `(long v)` threw for a string and took 1.5 for entity 1."
     (^objects [s] (probe-set-sorted-seek-array s false))
     (^objects [^ProbeSet s by-entity?]
      ;; Every copy below holds exactly N raw references: vec, sort's array and
      ;; the returned array. Admit their known size before constructing any one.
      (let [n (probe-set-size s)
            _ (resource/check-size! :probe-seek-copy n)
            vs (vec (probe-set-seek-vals s))
            vs (if by-entity?
                 (filterv #(and (integer? %) (<= Long/MIN_VALUE % Long/MAX_VALUE)) vs)
                 vs)
            vs (sort datom/compare-value vs)]
        (assert (not-any? da/array-key? vs)
                "a wrapped key reached an index seek")
        (object-array vs)))))

;; Probe-map: HashMap<probe-value → ArrayList<Object[]>> for producer find-var propagation.
;; Each key is a probe-value (join-var), each value is a list of producer find-var tuples.

(deftype ProbeMap [buckets account])

(defn- make-probe-map
  "Own one value-propagating join index and its account across every bucket."
  [capacity]
  (let [account (resource/account :probe-map)
        capacity (bounded-probe-capacity capacity 4)]
    (ProbeMap. #?(:clj (java.util.HashMap. (int capacity))
                  :cljs (volatile! (transient {})))
               account)))

(defn- probe-map-add
  "Retain a producer tuple reference. A new scalar key costs one key cell,
   two key/bucket entries and the tuple reference (four slots); another tuple
   in an existing bucket costs one slot. Values inside keys are not weighed."
  [^ProbeMap m k v]
  (let [k (probe-key k)
        buckets (.-buckets m)
        account (.-account m)]
    #?(:clj (let [^java.util.HashMap buckets buckets
                  ^java.util.ArrayList existing (.get buckets k)]
              (when account (resource/reserve! account (if existing 1 4)))
              (if existing
                (.add existing v)
                (.put buckets k (doto (java.util.ArrayList.
                                       (int (bounded-probe-capacity 4 1)))
                                  (.add v)))))
       :cljs (let [existing (get @buckets k)]
               (when account (resource/reserve! account (if existing 1 4)))
               (if existing
                 (.push existing v)
                 (vswap! buckets assoc! k #js [v]))))))

(defn- probe-map-get
  "Return a producer bucket, keeping the index's owner representation private."
  [^ProbeMap m k]
  (let [k (probe-key k)
        buckets (.-buckets m)]
    #?(:clj (.get ^java.util.HashMap buckets k)
       :cljs (get @buckets k))))

(defn- probe-map-entry-size [entry]
  #?(:clj  (.size ^java.util.ArrayList entry)
     :cljs (.-length entry)))

(defn- probe-map-entry-get [entry i]
  #?(:clj  (.get ^java.util.ArrayList entry (int i))
     :cljs (aget entry i)))

(def ^:private ^:const probe-driven-threshold
  "Use probe-driven AVET seeks when probe-set-size * threshold < scan-size.
   Empirically determined: AVET seek overhead ~50μs, scan+filter ~20ns/datom,
   so break-even at K ≈ N/2500. Using 2500 as threshold."
  2500)

#?(:clj
   (defn- probe-driven-iterable
     "Build an Iterable that seeks an index for each probe-set value using a
      single ForwardCursor. Sorted probe values ensure forward-only cursor
      movement. The iterator yields all datoms matching any probe value.

      probe-field: 0 = entity position (seeks EAVT), 2 = value position (seeks AVET).
      Caller should pass nil for probe-set since filtering is baked into the seeks."
     ^Iterable [^PersistentSortedSet pss resolved-a ^ProbeSet probe-set probe-field]
     (let [by-entity? (== (int probe-field) 0)
           ^objects val-arr (probe-set-sorted-seek-array probe-set by-entity?)
           n-vals (alength val-arr)]
       (reify Iterable
         (iterator [_]
           (let [cursor (.forwardCursor pss)
                 vi (volatile! (int 0))
                 current (volatile! nil)
                 done (volatile! false)
                 seek-fn (fn [v]
                           (.seekGE ^PersistentSortedSet$ForwardCursor cursor
                                    (if by-entity?
                                      (datom (long v) resolved-a nil tx0)
                                      (datom e0 resolved-a v tx0))))
                 match-fn (fn [^Datom d v]
                            (if by-entity?
                              (and (== (.-e d) (long v)) (= (.-a d) resolved-a))
                              ;; `da/a=` (what `val-eq?` below delegates to, and
                              ;; defined before this point): a value match is the
                              ;; engine's value equality, not `=`, which is
                              ;; identity for arrays
                              (and (= (.-a d) resolved-a) (da/a= (.-v d) v))))]
             ;; Seek to first value
             (when (pos? n-vals)
               (vreset! current (seek-fn (aget val-arr 0))))
             (reify java.util.Iterator
               (hasNext [_]
                 (if @done
                   false
                   (loop []
                     (let [^Datom d @current
                           vi-val (int @vi)]
                       (cond
                         (nil? d)
                         (let [next-vi (inc vi-val)]
                           (if (>= next-vi n-vals)
                             (do (vreset! done true) false)
                             (do (vreset! vi next-vi)
                                 (vreset! current (seek-fn (aget val-arr next-vi)))
                                 (recur))))

                         (not (match-fn d (aget val-arr vi-val)))
                         (let [next-vi (inc vi-val)]
                           (if (>= next-vi n-vals)
                             (do (vreset! done true) false)
                             (do (vreset! vi next-vi)
                                 (vreset! current (seek-fn (aget val-arr next-vi)))
                                 (recur))))

                         :else true)))))
               (next [_]
                 (let [d @current]
                   (vreset! current (.next ^PersistentSortedSet$ForwardCursor cursor))
                   d)))))))))

(defn- adopt-vector
  "Create a PersistentVector from an object array.

   `clojure.lang.PersistentVector/adopt` is fast (zero-copy) but only
   correct when `arr.length <= 32`. It constructs the vector with
   `root = EMPTY_NODE` and the data in the tail, which is the
   PersistentVector internal layout for short vectors. For arrays
   longer than 32 the result is silently corrupt: `cnt > 32` but
   `tailoff() = cnt-32 > 0`, and any `arrayFor(i)` for i < tailoff
   walks `EMPTY_NODE.array` and NPEs on the first level.

   Real-world repro: SELECT against a 33+-column table from pgwire
   (Odoo's res_partner has 34 columns). The corrupt row crashes at
   the first `seq`/`nth`/`take` with `Cannot read field \"array\"
   because \"node\" is null`.

   `LazilyPersistentVector/createOwning` does the right dispatch:
   the cheap adopt for length ≤ 32, and `PersistentVector/create`
   (transient-build, valid tree) for longer arrays. Still no copy
   in the short path."
  [^objects arr]
  #?(:clj  (clojure.lang.LazilyPersistentVector/createOwning arr)
     :cljs (vec arr)))

;; ---------------------------------------------------------------------------
;; Fast Java comparators (avoid Clojure Var indirection in hot path)

#?(:clj
   (def ^:private ^java.util.Comparator fast-cmp-ea
     "EA-only comparator as a direct Java Comparator.
   Avoids Clojure Var.getRawRoot overhead that cmp-datoms-ea incurs
   (~1.6x faster per seekGE call in profiling)."
     (reify java.util.Comparator
       (compare [_ d1 d2]
         (let [^Datom d1 d1 ^Datom d2 d2
               c (Long/compare (.-e d1) (.-e d2))]
           (if (zero? c)
             (.compareTo ^Comparable (.-a d1) (.-a d2))
             (int c)))))))

;; ---------------------------------------------------------------------------
;; Helpers

(defn- resolve-attr [db a]
  (if (and (:attribute-refs? (dbi/-config db)) (keyword? a))
    ;; :no-match — an undeclared attribute matches nothing, as it always has without :attribute-refs?
    (dbi/ref-for db a :no-match)
    a))

(defn- val-eq?
  "Value equality for datahike VALUES.

   `da/a=` rather than `=`: byte, float and double arrays are values here, and
   Clojure's `=` compares them by identity. This used to test byte arrays only,
   and only on the JVM, so an equality obligation between two equal-content
   float arrays failed and the row was silently dropped — on cljs, every array
   comparison was identity. `a=` tests `value-array?` on both sides before
   anything else, so a scalar pays two class checks and then plain `=`."
  [a b]
  (da/a= a b))

;; ---------------------------------------------------------------------------
;; Equality obligations for fused merge positions
;;
;; A fused entity-group is `scan-clause` + N `merge-ops`, all on the same entity
;; var. When a free variable occurs in MORE THAN ONE value/tx position of that
;; group, every occurrence after the first is not a new binding — it is an
;; equality CONSTRAINT against the first one. Historically only one such
;; obligation was representable ("my v equals the scan's v", the boolean
;; merge-check-scan-v), so two merges sharing a value var — e.g. the group
;; scan [?a :f ?c] + merges [?a :f ?b] [?a :e ?b] — were never compared with
;; each other and each merge projected its own value (wrong answers on every
;; fused path). The boolean is therefore generalised into an int naming the
;; BINDING SLOT the position must equal:
;;
;;   eq-none  (-1)  no obligation — this occurrence is the binding
;;   eq-self-v(-2)  this merge datom's own v (intra-clause `[?e :a ?x ?x]`)
;;   0..3           the scan datom's e / a / v / tx
;;   4 + 2j         merge j's value      (j < the referring merge)
;;   5 + 2j         merge j's tx         (j < the referring merge)
;;
;; Slots are assigned by a single left-to-right pass over
;; scan-e, scan-a, scan-v, scan-tx, merge0-v, merge0-tx, merge1-v, … so a
;; referenced merge slot is always already written into `merge-datoms` by the
;; time the referring merge is evaluated — true for every path that walks
;; merges in declaration order. `execute-sorted-merge` walks them in
;; ATTRIBUTE order instead, so `execute-group-direct` routes a group with a
;; cross-merge obligation to `:per-cursor-merge` (see `cross-merge-eq?`).
;;
;; Anti (NOT-folded) merges never BIND — they are skipped when assigning
;; slots, so nothing can reference them — but they do carry obligations.
(def ^:private ^:const eq-none -1)
(def ^:private ^:const eq-self-v -2)
(def ^:private ^:const eq-scan-e 0)
(def ^:private ^:const eq-scan-a 1)
(def ^:private ^:const eq-scan-v 2)
(def ^:private ^:const eq-scan-tx 3)
(def ^:private ^:const eq-merge-base 4)

#?(:clj
   (defmacro ^:private eq-ok?
     "Does `x` (a field of merge datom `d`) satisfy equality obligation `code`?
      Allocation-free: the overwhelmingly common `eq-none` short-circuits before
      any slot is resolved."
     [code x d scan-d merge-datoms]
     (let [dd (with-meta d {:tag 'datahike.datom.Datom})
           sd (with-meta scan-d {:tag 'datahike.datom.Datom})
           merge-datoms (if (symbol? merge-datoms)
                          (with-meta merge-datoms {:tag 'objects})
                          merge-datoms)
           mj (with-meta (gensym "mj") {:tag 'datahike.datom.Datom})]
       `(let [c# (int ~code)]
          (or (== c# -1)
              (val-eq? ~x
                       (cond
                         (== c# 0) (.-e ~sd)
                         (== c# 1) (.-a ~sd)
                         (== c# 2) (.-v ~sd)
                         (== c# 3) (datom/datom-tx ~sd)
                         (== c# -2) (.-v ~dd)
                         :else (let [~mj (aget ~merge-datoms (bit-shift-right (- c# 4) 1))]
                                 (if (even? c#) (.-v ~mj) (datom/datom-tx ~mj))))))))))

#?(:cljs
   (defn- eq-ok?
     "Does `x` (a field of merge datom `d`) satisfy equality obligation `code`?"
     [code x ^Datom d ^Datom scan-d merge-datoms]
     (let [c (int code)]
       (or (== c -1)
           (val-eq? x
                    (cond
                      (== c 0) (.-e scan-d)
                      (== c 1) (.-a scan-d)
                      (== c 2) (.-v scan-d)
                      (== c 3) (datom/datom-tx scan-d)
                      (== c -2) (.-v d)
                      :else (let [^Datom mj (aget merge-datoms (bit-shift-right (- c 4) 1))]
                              (if (even? c) (.-v mj) (datom/datom-tx mj)))))))))

#?(:clj
   (defmacro ^:private merge-datom-match?
     "Inline predicate: does merge datom d match entity+attr+value+shared-var constraints?
      Expands in place for zero-overhead in hot loops. Type-hints d and scan-d internally."
     [d eid ra vg? vgv eq-v eq-tx scan-d merge-datoms]
     (let [d# (with-meta d {:tag 'datahike.datom.Datom})]
       `(and (== (.-e ~d#) ~eid) (= (.-a ~d#) ~ra)
             (or (not ~vg?) (val-eq? (.-v ~d#) ~vgv))
             (eq-ok? ~eq-v (.-v ~d#) ~d# ~scan-d ~merge-datoms)
             (eq-ok? ~eq-tx (datom/datom-tx ~d#) ~d# ~scan-d ~merge-datoms)))))

#?(:cljs
   (defn- merge-datom-match?
     "Predicate: does merge datom d match entity+attr+value+shared-var constraints?"
     [^Datom d eid ra vg? vgv eq-v eq-tx ^Datom scan-d merge-datoms]
     (and (== (.-e d) eid) (= (.-a d) ra)
          (or (not vg?) (val-eq? (.-v d) vgv))
          (eq-ok? eq-v (.-v d) d scan-d merge-datoms)
          (eq-ok? eq-tx (datom/datom-tx d) d scan-d merge-datoms))))

#?(:clj
   (defmacro ^:private temporal-merge-datom-present?
     "Does merge datom `d` show the attribute PRESENT for this entity at this
      point in time — entity, attribute and the temporal filters — WITHOUT
      testing the equality obligations (v-ground, eq-v, eq-tx)?

      For an OPTIONAL merge those are different questions. `get-else` is total
      over ENTITIES: absent means plant the default, but present-and-failing-an-
      obligation means EXCLUDE the row. Folding both into one `found?` made a
      failed obligation look like a miss, so the default was planted and the
      planner asserted values the database never held — on every temporal view.
      v-ground counts as an obligation here because the planner substitutes a
      bound output variable into it."
     [d eid ra scan-d temporal-tx-filter added-filter]
     (let [d# (with-meta d {:tag 'datahike.datom.Datom})]
       `(and (== (.-e ~d#) ~eid) (= (.-a ~d#) ~ra)
             (or (nil? ~temporal-tx-filter) (~temporal-tx-filter ~d#))
             (or (nil? ~added-filter) (= (datom/datom-added ~d#) ~added-filter))))))

#?(:cljs
   (defn- temporal-merge-datom-present?
     "See the :clj macro of the same name."
     [^Datom d eid ra ^Datom _scan-d temporal-tx-filter added-filter]
     (and (== (.-e d) eid) (= (.-a d) ra)
          (or (nil? temporal-tx-filter) (temporal-tx-filter d))
          (or (nil? added-filter) (= (datom/datom-added d) added-filter)))))

#?(:clj
   (defmacro ^:private temporal-merge-datom-match?
     "Like merge-datom-match? but also checks temporal-tx-filter and added-filter.
      Type-hints d and scan-d internally."
     [d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms]
     (let [d# (with-meta d {:tag 'datahike.datom.Datom})]
       `(and (== (.-e ~d#) ~eid) (= (.-a ~d#) ~ra)
             (or (not ~vg?) (val-eq? (.-v ~d#) ~vgv))
             (or (nil? ~temporal-tx-filter) (~temporal-tx-filter ~d#))
             (or (nil? ~added-filter) (= (datom/datom-added ~d#) ~added-filter))
             (eq-ok? ~eq-v (.-v ~d#) ~d# ~scan-d ~merge-datoms)
             (eq-ok? ~eq-tx (datom/datom-tx ~d#) ~d# ~scan-d ~merge-datoms)))))

#?(:cljs
   (defn- temporal-merge-datom-match?
     "Like merge-datom-match? but also checks temporal-tx-filter and added-filter."
     [^Datom d eid ra vg? vgv eq-v eq-tx ^Datom scan-d temporal-tx-filter added-filter merge-datoms]
     (and (== (.-e d) eid) (= (.-a d) ra)
          (or (not vg?) (val-eq? (.-v d) vgv))
          (or (nil? temporal-tx-filter) (temporal-tx-filter d))
          (or (nil? added-filter) (= (datom/datom-added d) added-filter))
          (eq-ok? eq-v (.-v d) d scan-d merge-datoms)
          (eq-ok? eq-tx (datom/datom-tx d) d scan-d merge-datoms))))

(defn- build-ground-filter
  "Build a filter for ground components not covered by the index bounds."
  [clause index]
  (let [[e a v tx added] clause
        filters
        (cond-> []
          (and (not (nil? v)) (not (symbol? v)) (not= :avet index))
          (conj (fn [^Datom d] (val-eq? (.-v d) v)))
          (and (not (nil? e)) (not (symbol? e)) (number? e) (not= :eavt index))
          (conj (let [le #?(:clj (long e) :cljs e)] (fn [^Datom d] (= (.-e d) le))))
          ;; Ground tx: filter datoms by specific transaction (important for temporal queries)
          (and (not (nil? tx)) (not (symbol? tx)) (number? tx))
          (conj (let [ltx #?(:clj (long tx) :cljs tx)] (fn [^Datom d] (= (datom/datom-tx d) ltx))))
          ;; Ground added: filter by assertion/retraction (important for temporal queries)
          (and (some? added) (not (symbol? added)) (boolean? added))
          (conj (fn [^Datom d] (= (datom/datom-added d) added))))]
    (when (seq filters)
      (fn [^Datom d] (every? #(% d) filters)))))

(defn- build-strict-filter
  "Build a post-filter for strict inequalities (> <) on a datom field."
  [strict-preds datom-field-idx]
  (when (seq strict-preds)
    (fn [^Datom d]
      (let [dv (case (int datom-field-idx) 0 (.-e d) 1 (.-a d) 2 (.-v d) 3 (datom/datom-tx d))]
        (every? (fn [{:keys [op const-val] :as pred}]
                  (if (nil? const-val)
                    ;; Preserve the ordinary predicate's nil behavior. Numeric
                    ;; comparisons throw; Clojure equality is false and not=
                    ;; true for every stored (non-nil) datom value.
                    (case op
                      > (> dv const-val)
                      >= (>= dv const-val)
                      < (< dv const-val)
                      <= (<= dv const-val)
                      = (= dv const-val)
                      == (== dv const-val)
                      not= (not= dv const-val))
                    (case op
                      > (> (compare dv const-val) 0)
                      >= (not (neg? (compare dv const-val)))
                      < (< (compare dv const-val) 0)
                      <= (not (pos? (compare dv const-val)))
                      = (zero? (compare dv const-val))
                      == (zero? (compare dv const-val))
                      not= (not= dv const-val)
                      (throw (ex-info "Unhandled op in build-strict-filter — every op pushdown-to-bounds writes into :strict-preds must have a case arm here"
                                      {:op op :pred pred})))))
                strict-preds)))))

(defn- build-pushdown-filter
  "A post-filter for EVERY pushed-down predicate of a scan, inclusive ones too.

   An index slice enforces `>=`, `<=` and `=` by its bounds, so a slice scan
   post-filters only the strict predicates. A scan driven by per-key SEEKS
   (`probe-driven-iterable`, the variable-attribute AVET seeks, the temporal
   per-key sub-slices) never applies those bounds: it returns whatever the bound
   entities or values lead to. Such a scan must check all of them here, or
   `[?e :score ?s] [(<= ?s 10)]` with `?e` bound returns scores above 10."
  [pushdown-preds]
  (build-strict-filter pushdown-preds 2))

(defn- scan-pushdown-bounds
  "`plan/pushdown-to-bounds` for the scan of `clause`. The predicates are on the
   variable of its value slot. A call can put an input's value there, and that
   value is then the bound: a predicate has nothing to narrow and is checked on
   the rows. Taking its bound instead of the value answered
   `:in $ ?x … [?a :i ?x] [(>= ?x 1)]` with every value from 1 to `?x`."
  [clause pushdown-preds]
  (when (seq pushdown-preds)
    (let [v (nth clause 2 nil)]
      (if (or (nil? v) (symbol? v))
        (let [{:keys [from-v to-v] :as bounds} (plan/pushdown-to-bounds pushdown-preds)]
          (if (and (some? from-v) (some? to-v) (pos? (datom/compare-value from-v to-v)))
            ;; No value is in the range, and an index refuses such a slice. Read
            ;; one point of it; the predicates reject what is there.
            {:from-v from-v :to-v from-v :strict-preds (vec pushdown-preds)}
            bounds))
        {:from-v nil :to-v nil :strict-preds (vec pushdown-preds)}))))

(defn- compute-slice-bounds
  "Compute [from-datom to-datom] for an index slice given clause, index, and pushdown."
  [clause index pushdown-bounds resolved-a resolved-e]
  (case index
    :eavt [(datom (or resolved-e e0) resolved-a nil tx0)
           (datom (or resolved-e emax) resolved-a nil txmax)]
    :aevt [(datom e0 resolved-a nil tx0)
           (datom emax resolved-a nil txmax)]
    :avet (let [v (get clause 2)
                literal (when-not (symbol? v) v)
                ;; A pushed (= ?v false) has two real endpoints.
                from-v (if-some [x (:from-v pushdown-bounds)] x literal)
                to-v (if-some [x (:to-v pushdown-bounds)] x literal)]
            [(datom e0 resolved-a from-v tx0)
             (datom emax resolved-a to-v txmax)])))

;; ---------------------------------------------------------------------------
;; Pattern scan → Relation (for legacy-compatible path)

#?(:clj
   (defn- pattern-probe-set
     "Build a probe HashSet from `rels` for a scan clause's bound entity- or
      value-var, when restricting the scan by it would help (the bound set is
      smaller than the scan slice `scan-n`). Returns
      {:field 0|2 :values HashSet :seekable? bool} or nil — :field 0 = entity
      (EAVT-seekable), 2 = value (AVET-seekable only if the attr is indexed)."
     [db index-db clause resolved-a rels scan-n]
     (when (seq rels)
       (let [scan-n (long scan-n)
             [e _ v] clause
             extract (fn [rel var entity?]
                       (let [read-key (binding [rel/*implicit-source* db
                                                rel/*pattern-slots* (when entity? {var :entity})]
                                        (rel/getter-fn (:attrs rel) var))
                             tuples (:tuples rel)
                             n (if (instance? java.util.Collection tuples)
                                 (.size ^java.util.Collection tuples)
                                 (count tuples))]
                         (when (pos? n)
                           ;; Gate on the DISTINCT value count, not the raw tuple
                           ;; count: a large intermediate rel from a deep join can
                           ;; have many rows but few distinct values for this var
                           ;; (e.g. ?b across a 219k-row hop result). Build the set
                           ;; with an early-exit once it reaches scan-n — at that
                           ;; point it isn't selective, so fall back to a full scan.
                           ;; Bounds build cost to O(min(n, until scan-n distinct)).
                           ;; A `ProbeSet` carries the content keys for membership
                           ;; AND the raw values for seeks, so an array value no
                           ;; longer has to decline the whole optimisation to keep
                           ;; the seek keys raw.
                           (let [ps (make-probe-set 16)]
                             (reduce (fn [_ t]
                                       (let [val (read-key t)]
                                         (when (and (some? val)
                                                    (or (not entity?)
                                                        (and (integer? val) (<= 0 val emax))))
                                           (probe-set-add ps val)))
                                       (if (>= (probe-set-size ps) scan-n) (reduced nil) nil))
                                     nil tuples)
                             (when (and (pos? (probe-set-size ps))
                                        (< (probe-set-size ps) scan-n))
                               ps)))))
             e-probe (when (and (symbol? e) (analyze/free-var? e))
                       (some (fn [rel]
                               (when (contains? (:attrs rel) e)
                                 (when-let [hs (extract rel e true)]
                                   {:field 0 :values hs :seekable? true})))
                             rels))
             v-probe (when (and (not e-probe) resolved-a
                                (symbol? v) (analyze/free-var? v))
                       (some (fn [rel]
                               (when (contains? (:attrs rel) v)
                                 (when-let [hs (extract rel v (rel/ref-slot? db resolved-a))]
                                   {:field 2 :values hs
                                    :seekable? (boolean (and (:avet index-db) (dbu/indexing? db resolved-a)))})))
                             rels))]
         (or e-probe v-probe)))))

;; A variable-attribute scan with bound (attr, value) pairs materializes
;; the whole slice for the join. Its alternative is one AVET slice per pair.
;; On a 40k-datom in-memory store those paths approached parity at 4k seeks.
;; Allow one seek per 16 estimated scan rows, with headroom for backend costs.
(def ^:private ^:const pair-seek-scan-rows 16)

#?(:clj
   (defn- ordered-pair-value?
     "A value-bound slice needs a total order over the stored domain and probe.
      Mixed numeric classes can compare non-transitively, and even homogeneous
      floating-point columns can contain NaN. Leave those to the scan and join."
     [type value]
     (case type
       (:db.type/long :db.type/ref) (instance? Long value)
       :db.type/keyword (keyword? value)
       :db.type/string (string? value)
       :db.type/boolean (boolean? value)
       :db.type/uuid (uuid? value)
       :db.type/bytes (bytes? value)
       false)))

#?(:clj
   (defn- var-attr-probe-groups
     "Group selective bound pairs by indexed attribute. Each group maps the
      downstream join key to a raw value for a possible point seek."
     [db clause rels scan-n]
     (let [[_ a v] clause
           max-pairs (quot (dec (long scan-n)) pair-seek-scan-rows)]
       (when (pos? max-pairs)
         (some (fn [{:keys [attrs tuples]}]
                 (when (and (contains? attrs a) (contains? attrs v))
                   (let [value (rel/attribute-value-getter db attrs a v)
                         ai (get attrs a)
                         account (resource/account :avet-probe-pairs)]
                     (loop [ts (seq tuples) groups {} n 0]
                       (if-let [t (first ts)]
                         (let [pa (rel/attribute-slot-value db (rel/tget t ai) nil)
                               pv (value t)
                               probes (get groups pa)
                               k (rel/join-key pv)]
                           (cond
                             (or (nil? pa) (nil? pv) (contains? probes k))
                             (recur (next ts) groups n)

                             (or (>= n max-pairs) (and (nil? probes) (not (dbu/indexing? db pa))))
                             nil

                             :else
                             (do
                               ;; Two refs per key/value entry in each map.
                               (when account (resource/reserve! account (if probes 2 4)))
                               (recur (next ts) (assoc groups pa (assoc probes k pv)) (inc n)))))
                         (when (pos? n) groups))))))
               rels)))))

#?(:clj
   (defn- scan-probe-group [db [attr probes]]
     (let [type (when (= :write (:schema-flexibility (dbi/-config db)))
                  (:db/valueType (dbu/attr-schema db attr)))]
       (if (and type (every? #(ordered-pair-value? type %) (vals probes)))
         (mapcat (fn [v]
                   (di/-slice (:avet db) (datom e0 attr v tx0) (datom emax attr v txmax) :avet))
                 (vals probes))
         ;; Scan by attribute when values lack a consistent index order.
         (filter #(contains? probes (rel/join-key (.-v ^Datom %)))
                 (di/-slice (:aevt db) (datom e0 attr nil tx0) (datom emax attr nil txmax) :aevt))))))

(defn- scan-datoms
  "Datoms for a scan clause, driven by the currently-bound `rels` (sideways
   information passing) when beneficial — the single retrieval seam shared by
   every scan site. Three regimes, chosen from K=#bound-values vs N=scan slice
   size (`scan-n`, the pattern's estimated attribute cardinality):

     seek   index point-seeks per bound value   (K*threshold < N, and seekable)
     filter full slice, drop non-matching datoms (K < N)            [semi-join]
     scan   full index slice                     (no useful probe)

   Result-preserving: seek/filter only restrict the scan to the bound
   entity/value set, which the downstream join enforces anyway — so this never
   changes results, only how many datoms (and downstream merge lookups) are
   touched."
  [db clause index pushdown-preds rels scan-n #?@(:cljs [read-opts])]
  (let [[e a v] clause
        resolved-a (when (and (some? a) (not (symbol? a))) (resolve-attr db a))
        resolved-e (when (and (some? e) (not (symbol? e)) (number? e)) #?(:clj (long e) :cljs e))
        pushdown-bounds (scan-pushdown-bounds clause pushdown-preds)
        [from to] (compute-slice-bounds clause index pushdown-bounds resolved-a resolved-e)
        #?@(:clj [db-index (get db index)
                  scan-n (long (or scan-n (di/estimated-count (:index (dbi/-config db)) db-index)))
                  full (fn [] (di/-slice db-index from to index))
        ;; seeks bypass the slice bounds `from`/`to`; see `build-pushdown-filter`
        ;; ... and what the PLANNED index would have enforced by position: a
        ;; ground value under AVET, a ground entity under EAVT. A seek goes through
        ;; whichever index its bound key needs, so `build-ground-filter` is asked
        ;; for no index at all and checks both.
                  bounded (fn [datoms]
                            (let [pf (build-pushdown-filter pushdown-preds)
                                  gf (build-ground-filter clause nil)]
                              (cond->> datoms
                                gf (filter gf)
                                pf (filter pf))))])]
    #?(:clj
       (if-let [groups (when (and (:avet db)
                                  (nil? resolved-a)
                                  (symbol? a) (analyze/free-var? a)
                                  (symbol? v) (analyze/free-var? v))
                         (var-attr-probe-groups db clause rels scan-n))]
         (bounded (mapcat #(scan-probe-group db %) groups))
         (if-let [probe (pattern-probe-set db db clause resolved-a rels scan-n)]
           (let [k     (probe-set-size (:values probe))
                 field (int (:field probe))
                 seek-index (if (== field 2) (:avet db) (:eavt db))]
           ;; Seeks build (entity attr nil)/(e0 attr value) probe datoms and use
           ;; a PersistentSortedSet ForwardCursor, so they need (a) a PSS index
           ;; and (b) a RESOLVED, non-nil attribute — a variable-attribute
           ;; pattern [?e ?a ?v] has resolved-a=nil, which would feed nil into
           ;; the no-nil-check attr comparator (cmp-attr-quick → NPE). In both
           ;; cases the index-agnostic filter regime below is correct instead.
             (if (and (:seekable? probe)
                      (some? resolved-a)
                      (pss-instance? seek-index)
                      (< (* (long k) (long probe-driven-threshold)) scan-n))
               (bounded (probe-driven-iterable seek-index resolved-a (:values probe) field))
               ;; `probe-set-contains?`, not a raw `.contains`: this bypassed
               ;; the key function entirely, which was correct only while arrays
               ;; were declined above. With the decline gone it would filter by
               ;; identity and silently drop every array-valued row.
               (let [ps (:values probe)]
                 (filter (fn [^Datom d]
                           (probe-set-contains? ps (if (== field 0) (.-e d) (.-v d))))
                         (full)))))
           (full)))
       :cljs (if (:sync? read-opts)
               (di/-slice (get db index) from to index read-opts)
               (dbi/scan db index from to (:xf read-opts) (dissoc read-opts :xf))))))

(defn- scan-datom-tuple
  "Copy one physical datom after its owning scan has admitted the six slots."
  [^Datom d]
  #?(:clj [(.-e d) (.-a d) (.-v d) (.-tx d) (datom/datom-added d)]
     :cljs (let [t (make-array 5)]
             (aset t 0 (.-e d))
             (aset t 1 (.-a d))
             (aset t 2 (.-v d))
             (aset t 3 (datom/datom-tx d))
             (aset t 4 (datom/datom-added d))
             t)))

(defn- scan-xf [{:keys [clause index pushdown-preds] :as op} cancel]
  (let [ground (build-ground-filter clause index)
        strict (build-strict-filter (:strict-preds (scan-pushdown-bounds clause pushdown-preds)) 2)
        account (or #?(:cljs (::rule-account op)) (resource/account :pattern-scan-output))]
    (comp (if ground (filter ground) identity)
          (if strict (filter strict) identity)
          (map (fn [^Datom d]
                 (check-cancel! cancel)
                 ;; Five physical cells and the retained row, before allocation.
                 (when account (resource/reserve! account 6))
                 (scan-datom-tuple d))))))

#?(:cljs
   (def ^:private max-probe-rows 64))

#?(:cljs
   (defn- entity-probes
     "Seek only actual numeric bindings. Preserve logical columns for the
      join. Never spend an index read estimating whether to do an index read.

      The cold read benchmark favors up to 64 adjacent IDs. Scattered IDs
      can each cost a leaf, so allow one per 512 allocated IDs, capped at
      eight. The high water mark is a cost hint only, not an extent."
     [db rels clause]
     (let [e (first clause)
           valid? #(and (integer? %) (<= 1 % emax))]
       (cond
         (valid? e) [e]
         (analyze/free-var? e)
         (some (fn [{:keys [attrs tuples]}]
                 (when-let [i (get attrs e)]
                   (let [n (bounded-count (inc max-probe-rows) tuples)]
                     (cond
                       (= 1 n) (let [id (rel/tget (first tuples) i)]
                                 (when (valid? id) [id]))
                       (and (<= 2 n max-probe-rows)
                            (<= n (or resource/*max-intermediate-slots* max-probe-rows)))
                       (let [ids (mapv #(rel/tget % i) tuples)]
                         ;; A lookup ref alongside an integer may supply a
                         ;; second match. Decline the whole probe in that case.
                         (when (every? valid? ids)
                           (let [ks (vec (dedupe (sort ids)))]
                             (when (or (< (- (peek ks) (first ks)) max-probe-rows)
                                       (<= (count ks) (min 8 (quot (dbi/-max-eid db) 512))))
                               ks))))))))
               rels)))))

#?(:cljs
   (defn- scan-probes [db op rels demand]
     ;; Never restart a take or bypass pushed value bounds. For a single
     ;; entity, scan-xf checks the ground value even when switching off AVET.
     (when (and (nil? demand) (empty? (:pushdown-preds op)))
       (let [ids (entity-probes db rels (:clause op))]
         (when (or (not= :avet (:index op)) (= 1 (count ids))) ids)))))

#?(:cljs
   (defn- cljs-pattern-scan [db {:keys [clause pushdown-preds estimated-card] :as op} cancel probes demand read-opts]
     (let [sync? (nil? read-opts)
           index (if probes :eavt (:index op))
           attrs (rel/var-mapping clause (range))
           xf (cond-> (scan-xf (assoc op :index index) (when sync? cancel))
                demand (comp (take demand)))
           account (when (and (not sync?) resource/*max-intermediate-slots*
                              (dbi/context-temporal? (dbi/-search-context db)))
                     (resource/account :temporal-scan))
           opts (if sync?
                  {:sync? true}
                  (cond-> (assoc read-opts :xf xf)
                    account (assoc :retain! #(resource/reserve! account 1))))]
       ;; Share one scan account across the batch, including after suspension.
       ;; Sorted distinct IDs preserve AEVT order for a fixed attribute.
       (async+sync sync?
                   (loop [ids (seq probes) acc nil]
                     (check-cancel! cancel)
                     (let [seek (if ids (assoc (vec clause) 0 (first ids)) clause)
                           datoms (await (scan-datoms db seek index pushdown-preds nil estimated-card opts))
                           tuples (if sync? (into [] xf datoms) datoms)
                           rows (if acc (into acc tuples) tuples)]
                       (check-cancel! cancel)
                       (if (next ids)
                         (recur (next ids) rows)
                         (rel/->Relation attrs rows))))))))

(defn- execute-pattern-scan [db op cancel rels]
  #?(:clj
     (let [{:keys [clause index pushdown-preds estimated-card]} op
           datoms (scan-datoms db clause index pushdown-preds rels estimated-card)
           var-map (rel/var-mapping clause (range))]
       (rel/->Relation var-map (into [] (scan-xf op cancel) datoms)))
     :cljs (cljs-pattern-scan db op cancel (scan-probes db op rels nil) nil nil)))

#?(:cljs
   (defn- bound-scan [ctx db op demand]
     (cljs-pattern-scan db op (:cancel ctx) (scan-probes db op (:rels ctx) demand) demand
                        (:read-opts (:datahike.query/scope ctx)))))

;; ---------------------------------------------------------------------------
;; Fused scan+merge execution (single entity group, direct to output)
;;
;; This is the hot path for Q1-Q4 style queries.
;; For each scan datom: lookupGE per merge op, short-circuit on miss.
;;
;; Branch-once-then-loop: the top-level cond selects the loop variant once,
;; then each branch has its own complete iteration with filter/merge/emit
;; inlined. This gives the JIT a stable monomorphic loop body per branch
;; while keeping everything in one defn- (so closures stay inlineable).

;; Named constants for find-source projection slots.
;; Negative values = scan datom fields, -10 = const from :in binding.
;; Non-negative: merge-v at index, +1000 = merge-e, +2000 = merge-a, etc.
(def ^:private ^:const find-src-scan-e -1)
(def ^:private ^:const find-src-scan-a -2)
(def ^:private ^:const find-src-scan-v -3)
(def ^:private ^:const find-src-scan-tx -4)
(def ^:private ^:const find-src-scan-added -5)
(def ^:private ^:const find-src-const -10)
(def ^:private ^:const find-src-merge-v-base 0)
(def ^:private ^:const find-src-merge-e-base 1000)
(def ^:private ^:const find-src-merge-a-base 2000)
(def ^:private ^:const find-src-merge-tx-base 3000)
(def ^:private ^:const find-src-merge-added-base 4000)

;; Macros for filter/emit to avoid duplication across loop branches.
;; These expand inline, so the JIT sees them as part of the same method.

;; They read a join value through `datom-slot` alone. A slot number is a position
;; in the pattern, and every position can carry the shared variable of two
;; groups, so a reader that knows only some of them joins on the wrong field.

(defmacro ^:private datom-slot
  "The field of datom `d` for pattern position `slot`: 0 e, 1 a, 2 v, 3 tx,
   4 added. Any other position throws."
  [d slot]
  (let [d (with-meta d {:tag 'datahike.datom.Datom})]
    `(case (int ~slot)
       0 (.-e ~d)
       1 (.-a ~d)
       2 (.-v ~d)
       3 (datom/datom-tx ~d)
       4 (datom/datom-added ~d))))

(defmacro ^:private scan-filter
  "Expand inline filter checks for a scan datom. Yields true if the datom
   passes all filters (ground, strict, probe). All filter vars must be in
   scope at expansion site."
  [scan-d ground-filter strict-filter probe-set probe-datom-field]
  (let [d (with-meta scan-d {:tag 'datahike.datom.Datom})]
    `(and (or (nil? ~ground-filter) (~ground-filter ~d))
          (or (nil? ~strict-filter) (~strict-filter ~d))
          (or (nil? ~probe-set)
              (probe-set-contains? ~probe-set (datom-slot ~scan-d ~probe-datom-field))))))

(defmacro ^:private scan-filter-temporal
  "Like scan-filter but with additional temporal-tx-filter check."
  [scan-d ground-filter strict-filter probe-set probe-datom-field temporal-tx-filter]
  (let [d (with-meta scan-d {:tag 'datahike.datom.Datom})]
    `(and (or (nil? ~temporal-tx-filter) (~temporal-tx-filter ~d))
          (or (nil? ~ground-filter) (~ground-filter ~d))
          (or (nil? ~strict-filter) (~strict-filter ~d))
          (or (nil? ~probe-set)
              (probe-set-contains? ~probe-set (datom-slot ~scan-d ~probe-datom-field))))))

(defmacro ^:private emit-tuple
  "Expand inline result emission for a scan datom. All projection vars
   (find-source, const-vals, merge-datoms, etc.) must be in scope."
  [scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
   n-find find-source const-vals result-list]
  (let [d (with-meta scan-d {:tag 'datahike.datom.Datom})
        md (with-meta (gensym "md") {:tag 'datahike.datom.Datom})]
    `(do
       (when ~collect-set
         (let [val# (if (neg? ~collect-merge-idx)
                      (datom-slot ~scan-d ~collect-datom-field)
                      (let [~md (aget ~merge-datoms ~collect-merge-idx)]
                        (datom-slot ~md ~collect-datom-field)))]
           (probe-set-add ~collect-set val#)))
       (when (pos? ~n-find)
         (let [out# #?(:clj (object-array ~n-find) :cljs (make-array ~n-find))]
           (dotimes [fi# ~n-find]
             (let [src# (aget ~find-source fi#)]
               (aset out# fi#
                     (cond
                       (== src# find-src-const) (aget ~const-vals fi#)
                       (== src# find-src-scan-e) (.-e ~d)
                       (== src# find-src-scan-a) (.-a ~d)
                       (== src# find-src-scan-v) (.-v ~d)
                       (== src# find-src-scan-tx) (datom/datom-tx ~d)
                       (== src# find-src-scan-added) (datom/datom-added ~d)
                       (< src# find-src-merge-e-base) (let [~md (aget ~merge-datoms src#)] (.-v ~md))
                       (< src# find-src-merge-a-base) (let [~md (aget ~merge-datoms (- src# find-src-merge-e-base))] (.-e ~md))
                       (< src# find-src-merge-tx-base) (let [~md (aget ~merge-datoms (- src# find-src-merge-a-base))] (.-a ~md))
                       (< src# find-src-merge-added-base) (let [~md (aget ~merge-datoms (- src# find-src-merge-tx-base))] (datom/datom-tx ~md))
                       :else (let [~md (aget ~merge-datoms (- src# find-src-merge-added-base))] (datom/datom-added ~md))))))
           (result-list-add ~result-list out#))))))

;; ---------------------------------------------------------------------------
;; Temporal query support helpers

(def ^:private date-cutoffs (atom {}))

(defn- date-prefix
  "AEVT orders txInstants by transaction id. A date can use the numeric
   fast path exactly when the matching transactions form a prefix. Return
   false for holes, imported out-of-order matches or revised timestamps."
  [origin cutoff]
  (let [attr (dbu/attr-ref-or-ident origin :db/txInstant)
        rows (seq (dbi/-datoms origin :aevt [attr] dbu/temporal-context))
        ;; Attribute-ref databases include the system schema transaction
        ;; at tx0. Other databases start their txInstant log at tx0 + 1.
        start (if (= tx0 (:e (first rows))) (dec tx0) tx0)]
    (loop [xs rows last-id (long start) bound (long start)]
      (if-let [^Datom d (first xs)]
        (let [id (long (.-e d))
              included? (<= (date->epoch-ms (.-v d)) cutoff)]
          (if (or (not= id (inc last-id)) (not= id (datom/datom-tx d))
                  (and included? (not= bound last-id)))
            false
            (recur (next xs) id (if included? id bound))))
        (if (= last-id (:max-tx origin)) bound false)))))

(defn- date-cutoff [origin cutoff]
  ;; Forks can share store, branch and max-tx while assigning different
  ;; timestamps. Only finished snapshots have a stable cache identity.
  (if-let [snapshot (db/snapshot-id origin)]
    (let [k [snapshot cutoff]]
      (if-some [hit (get @date-cutoffs k)]
        hit
        (let [result (date-prefix origin cutoff)]
          (swap! date-cutoffs #(assoc (if (>= (count %) 2048) {} %) k result))
          result)))
    (date-prefix origin cutoff)))

(defn- temporal-info
  "Extract temporal metadata from a DB wrapper.
   A date selects a set of transactions, not necessarily a prefix of tx ids.
   Returns nil for regular DBs.

   Recurses through `FilteredDB` so a composition like
   `(d/valid-at (d/as-of db t) inst)` — FilteredDB wrapping AsOfDB —
   still reports `:as-of` to the planner. The FilteredDB's predicate
   stays on the outer `db`'s search-context and fires via
   `post-process-datoms` alongside the AsOf timepred."
  [db]
  (cond
    (instance? FilteredDB db)
    (temporal-info (.-unfiltered-db ^FilteredDB db))

    (instance? HistoricalDB db)
    {:type :historical :origin-db (dbi/-origin db)}

    (or (instance? AsOfDB db) (instance? SinceDB db))
    (let [origin (dbi/-origin db)
          tp (dbi/-time-point db)]
      {:type (if (instance? AsOfDB db) :as-of :since)
       :origin-db origin
       :time-point (if (number? tp) tp (date-cutoff origin (date->epoch-ms tp)))})

    :else nil))

(defn- build-temporal-tx-filter
  "Only numeric cutoffs permit direct current-index probes. Explicit
   txInstants can be backdated, so non-prefix views need the assembled slice
   even for a cardinality-one merge or an optional get-else."
  [{:keys [type time-point]}]
  (when (number? time-point)
    (let [tp (long time-point)]
      (case type
        :since (fn [^Datom d] (> (datom/datom-tx d) tp))
        :as-of (fn [^Datom d] (<= (datom/datom-tx d) tp))))))

#?(:clj
   (defn- fast-merge-scan
     "Eagerly merge two PSS slices (current + temporal) into an ArrayList.
      Handles nil slices (di/-slice returns nil when no datoms match).
      For card-one history attrs with scan-attr, skips current index entirely."
     ^java.util.ArrayList [^PersistentSortedSet pss-a from to
                           ^PersistentSortedSet pss-b
                           index-type db scan-attr]
     (let [keep-history? (dbi/-keep-history? db)
           scan-attr-current-ok? (if scan-attr
                                   (or (not keep-history?)
                                       (dbu/no-history? db scan-attr)
                                       (dbu/multival? db scan-attr))
                                   true)]
       (if (and scan-attr (not scan-attr-current-ok?))
         ;; Fast path: card-one history attr — skip current entirely
         (let [slice-b (di/-slice pss-b from to index-type)]
           (if slice-b
             (let [^java.util.Iterator iter-b (.iterator ^Iterable slice-b)
                   result (java.util.ArrayList. 4096)]
               (while (.hasNext iter-b) (.add result (.next iter-b)))
               result)
             (java.util.ArrayList. 0)))
         ;; General path: merge both iterators
         (let [slice-a (di/-slice pss-a from to index-type)
               slice-b (di/-slice pss-b from to index-type)]
           (cond
             (and (nil? slice-a) (nil? slice-b))
             (java.util.ArrayList. 0)

             (nil? slice-b)
             (let [^java.util.Iterator iter-a (.iterator ^Iterable slice-a)
                   result (java.util.ArrayList. 4096)]
               (while (.hasNext iter-a)
                 (let [^Datom d (.next iter-a)]
                   (when (or (not keep-history?)
                             scan-attr
                             (dbu/no-history? db (.-a d))
                             (dbu/multival? db (.-a d)))
                     (.add result d))))
               result)

             (nil? slice-a)
             (let [^java.util.Iterator iter-b (.iterator ^Iterable slice-b)
                   result (java.util.ArrayList. 4096)]
               (while (.hasNext iter-b) (.add result (.next iter-b)))
               result)

             :else
             (let [cmp (.comparator pss-a)
                   ^java.util.Iterator iter-a (.iterator ^Iterable slice-a)
                   ^java.util.Iterator iter-b (.iterator ^Iterable slice-b)
                   result (java.util.ArrayList. 4096)]
               (letfn [(current-ok? [^Datom d]
                         (or scan-attr
                             (not keep-history?)
                             (dbu/no-history? db (.-a d))
                             (dbu/multival? db (.-a d))))
                       (next-ok-a []
                         (loop [d (when (.hasNext iter-a) (.next iter-a))]
                           (cond (nil? d) nil
                                 (current-ok? d) d
                                 (.hasNext iter-a) (recur (.next iter-a))
                                 :else nil)))]
                 (loop [a (next-ok-a)
                        b (when (.hasNext iter-b) (.next iter-b))]
                   (cond
                     (and (nil? a) (nil? b)) result
                     (nil? a) (do (.add result b)
                                  (while (.hasNext iter-b) (.add result (.next iter-b)))
                                  result)
                     (nil? b) (do (.add result a)
                                  (while (.hasNext iter-a)
                                    (let [d (.next iter-a)]
                                      (when (current-ok? d) (.add result d))))
                                  result)
                     :else
                     (let [c (.compare ^java.util.Comparator cmp a b)]
                       (cond
                         (< c 0) (do (.add result a) (recur (next-ok-a) b))
                         (> c 0) (do (.add result b)
                                     (recur a (when (.hasNext iter-b) (.next iter-b))))
                         :else   (do (.add result a) ;; dedup: keep first
                                     (recur (next-ok-a)
                                            (when (.hasNext iter-b) (.next iter-b))))))))))))))))

(defn- maybe-post-process
  "Pipe `slice` through `post-process-datoms` iff the wrapper `db`'s
   search-context carries an xform-after (set by FilteredDB or any
   future wrapper) or a timepred (legacy temporal path). When neither
   is set the slice is returned unchanged — `post-process-datoms`'s
   `:else` branch short-circuits, so this guard avoids the
   `(into [] xform datoms)` realization cost on plain dbs.

   This is what lifts FilteredDB's predicate into the planner's hot
   scan: without this hook the planner short-circuited filtered dbs
   into raw slices, silently dropping the predicate. `d/valid-at`
   rides on the same hook via a `(d/filter db vt-pred)` wrap."
  [slice db origin-db]
  (let [ctx (dbi/-search-context db)]
    (if (or (dbi/context-xform ctx) (dbi/context-time-pred ctx))
      (db/post-process-datoms slice origin-db ctx)
      slice)))

(defn- temporal-merge-slice
  "Get merged datoms for [eid attr] from current+temporal indexes.
   For historical: merge via distinct-datoms (all versions).
   For as-of/since: merge + post-process-datoms (time filter + assemble).
   For regular DB: pass through `maybe-post-process` so FilteredDB
   (and `d/valid-at`, which is `(d/filter db vt-pred)` underneath)
   actually fires."
  [origin-db from-d to-d temporal-type temporal-tx-filter db]
  (let [current-slice (di/-slice (:eavt origin-db) from-d to-d :eavt)]
    (case temporal-type
      :historical
      (let [temporal-index (:temporal-eavt origin-db)
            merged (dbu/distinct-datoms origin-db :eavt
                                        current-slice
                                        (di/-slice temporal-index from-d to-d :eavt))]
        ;; Same xform-after lift as the as-of/since branch — keeps
        ;; FilteredDB-around-HistoricalDB working.
        (maybe-post-process merged db origin-db))

      (:as-of :since)
      (let [temporal-index (:temporal-eavt origin-db)
            merged (dbu/distinct-datoms origin-db :eavt
                                        current-slice
                                        (di/-slice temporal-index from-d to-d :eavt))
            ctx (dbi/-search-context db)]
        (db/post-process-datoms merged origin-db ctx))

      ;; regular DB
      (maybe-post-process current-slice db origin-db))))

(defn- visible-eavt-datom
  "Find the visible temporal EAVT datom for one card-one merge key.
   `temporal-merge-slice` already assembles the [eid ra] history down to the
   single visible version (or none) for as-of, so we just return the datom that
   also satisfies the scan-relative merge constraints (self-join value/tx checks)."
  [origin-db db temporal-type temporal-eavt
   eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms]
  (when temporal-eavt
    (let [from-d (datom eid ra (when vg? vgv) tx0)
          to-d (datom eid ra (when vg? vgv) txmax)
          slice (temporal-merge-slice origin-db from-d to-d temporal-type temporal-tx-filter db)]
      (some (fn [^Datom td]
              (when (temporal-merge-datom-match? td eid ra vg? vgv eq-v eq-tx scan-d
                                                 temporal-tx-filter added-filter merge-datoms)
                td))
            slice))))

(defn- build-scan-slice
  "Build the scan slice for execute-group-direct / execute-fused-scan-rel.
   For temporal DBs, merges current + temporal indexes.
   db is the temporal wrapper (needed for search-context), origin-db is the unwrapped DB."
  [db db-index from-datom to-datom index temporal origin-db resolved-a]
  (if-not temporal
    ;; Regular DB hot path: still let FilteredDB / d/valid-at fire via
    ;; the wrapper's xform-after on the search-context. No-op when
    ;; neither xform nor timepred is set (vast majority of queries).
    (maybe-post-process (di/-slice db-index from-datom to-datom index) db origin-db)
    (let [temporal-type (:type temporal)
          as-of-at-max-tx? (and (= temporal-type :as-of)
                                (= (:time-point temporal) (:max-tx origin-db)))
          temporal-index-key (keyword (str "temporal-" (name index)))]
      (case temporal-type
        :historical
        (let [temporal-index (get origin-db temporal-index-key)
              raw #?(:clj (fast-merge-scan db-index from-datom to-datom
                                           temporal-index index origin-db resolved-a)
                     :cljs (dbu/distinct-datoms origin-db index
                                                (di/-slice db-index from-datom to-datom index)
                                                (di/-slice temporal-index from-datom to-datom index)))]
          ;; Wrapper (e.g. FilteredDB-around-HistoricalDB for valid-at on history)
          ;; still gets its xform-after applied.
          (maybe-post-process raw db origin-db))

        (:as-of :since)
        (if as-of-at-max-tx?
          (maybe-post-process (di/-slice db-index from-datom to-datom index) db origin-db)
          (let [temporal-index (get origin-db temporal-index-key)
                merged (dbu/distinct-datoms origin-db index
                                            (di/-slice db-index from-datom to-datom index)
                                            (di/-slice temporal-index from-datom to-datom index))
                ctx (dbi/-search-context db)]
            (db/post-process-datoms merged origin-db ctx)))

        ;; default: regular slice — still apply xform-after if set
        (maybe-post-process (di/-slice db-index from-datom to-datom index) db origin-db)))))

;; ---------------------------------------------------------------------------
;; Path functions — each small enough for JIT C2/Graal compilation.
;; The macros scan-filter and emit-tuple expand inline within each path.

(defn- execute-scan-only
  "Path 1: Scan without merges (e.g. Q1). Smallest possible loop.
   `cancel` is an IDeref (typically Volatile) or nil; checked per iteration
   via the nil-guarded `check-cancel!` macro."
  [slice ground-filter strict-filter
   probe-set probe-datom-field
   collect-set collect-datom-field collect-merge-idx
   merge-datoms n-find find-source const-vals
   result-list max-n cancel]
  (let [^objects merge-datoms merge-datoms
        ^ints find-source find-source
        ^objects const-vals const-vals]
    #?(:clj
       (when-let [iter (some-> ^Iterable slice .iterator)]
         (while (and (.hasNext iter)
                     (or (neg? max-n) (< (result-list-size result-list) max-n)))
           (check-cancel! cancel)
           (let [^Datom scan-d (.next iter)]
             (when (scan-filter scan-d ground-filter strict-filter probe-set probe-datom-field)
               (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                           n-find find-source const-vals result-list)))))
       :cljs
       (doseq [scan-d slice
               :while (or (neg? max-n) (< (result-list-size result-list) max-n))]
         (check-cancel! cancel)
         (when (scan-filter scan-d ground-filter strict-filter probe-set probe-datom-field)
           (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                       n-find find-source const-vals result-list))))))

(defn- execute-card-many-merge
  "Path 2: Card-many recursive cross-product merge.
   merge-ctx is [merge-attrs merge-v-ground merge-v-vals merge-anti
                 merge-card-many merge-eq-v merge-eq-tx merge-cursors
                 merge-optional merge-defaults].
   Optional (get-else) merges are always card-one (single-valued) and emit a
   synthetic default-valued datom on miss — a group mixing card-many merges
   with an optional merge is routed HERE (see plan/build-pipeline), because
   per-cursor-merge's single lookupGE would truncate the card-many attribute
   to its first value."
  [db eavt-pss slice ground-filter strict-filter
   probe-set probe-datom-field
   collect-set collect-datom-field collect-merge-idx
   merge-datoms n-find find-source const-vals
   result-list max-n n-merges merge-ctx cancel]
  (let [^objects merge-attrs (aget ^objects merge-ctx 0)
        ^objects merge-v-ground (aget ^objects merge-ctx 1)
        ^objects merge-v-vals (aget ^objects merge-ctx 2)
        ^objects merge-anti (aget ^objects merge-ctx 3)
        ^objects merge-card-many (aget ^objects merge-ctx 4)
        ^ints merge-eq-v (aget ^objects merge-ctx 5)
        ^ints merge-eq-tx (aget ^objects merge-ctx 6)
        ^objects merge-cursors (aget ^objects merge-ctx 7)
        ^objects merge-optional (when (> (alength ^objects merge-ctx) 8) (aget ^objects merge-ctx 8))
        ^objects merge-defaults (when (> (alength ^objects merge-ctx) 9) (aget ^objects merge-ctx 9))
        ^objects merge-datoms merge-datoms
        ^ints find-source find-source
        ^objects const-vals const-vals]
    #?(:clj
       (when-let [iter (some-> ^Iterable slice .iterator)]
         (while (and (.hasNext iter)
                     (or (neg? max-n) (< (result-list-size result-list) max-n)))
           (check-cancel! cancel)
           (let [^Datom scan-d (.next iter)]
             (when (scan-filter scan-d ground-filter strict-filter probe-set probe-datom-field)
               (let [eid (.-e scan-d)]
                 (letfn [(process-merges [mi]
                           (if (>= mi n-merges)
                             (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                                         n-find find-source const-vals result-list)
                             (let [anti? (aget merge-anti mi)
                                   ra (aget merge-attrs mi)
                                   vg? (aget merge-v-ground mi)
                                   vgv (aget merge-v-vals mi)
                                   card-many? (aget merge-card-many mi)
                                   eq-v (aget merge-eq-v mi)
                                   eq-tx (aget merge-eq-tx mi)]
                               (if card-many?
                                 (let [from-d (datom eid ra (when vg? vgv) tx0)
                                       to-d (datom eid ra (when vg? vgv) txmax)
                                       mslice (di/-slice (:eavt db) from-d to-d :eavt)]
                                   (if anti?
                                     (when (not-any? (fn [^Datom d] (merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d merge-datoms)) mslice)
                                       (process-merges (inc mi)))
                                     (doseq [^Datom d mslice]
                                       (when (merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d merge-datoms)
                                         (aset merge-datoms mi d)
                                         (process-merges (inc mi))))))
                                 (let [optional? (and merge-optional (aget merge-optional mi))
                                       ;; An optional merge is SINGLE-VALUED: `get-else` returns the
                                       ;; entity's FIRST datom for the attribute, whatever the attribute's
                                       ;; cardinality or the temporal view — the plan forces card-one for
                                       ;; `:optional?` for exactly that reason. So BOTH questions — is the
                                       ;; attribute present, and does its value satisfy the obligations —
                                       ;; have to be answered about THAT datom. Seeking at `vgv` instead
                                       ;; asks "does SOME datom equal vgv", which admits a second card-many
                                       ;; value (or a later history version) the entity holds but `get-else`
                                       ;; would never return; and a real value sorting BEFORE vgv is skipped
                                       ;; entirely, so the attribute reads as absent and the default is
                                       ;; planted over it. One seek at the entity's first datom answers
                                       ;; both. v-ground is an OBLIGATION here rather than presence: the
                                       ;; planner substitutes a bound output variable into it.
                                       ;;
                                       ;; An anti merge is a negation, not a `get-else`, so it keeps the
                                       ;; value-seeded seek.
                                       single? (and optional? (not anti?))
                                       probe (datom eid ra (when-not single? vgv) tx0)
                                       ;; The cursor is safe here because `use-cursors?` is
                                       ;; already false for a scan that is not monotonic in `e`
                                       ;; (see the note there). Gating on the MERGE as well was
                                       ;; belt-and-braces that cost a root lookup per entity on
                                       ;; every `get-else` — and it protected optional merges from
                                       ;; a hazard that non-optional merges faced unprotected,
                                       ;; which is how it was the wrong mechanism.
                                       ^Datom d (if merge-cursors
                                                  (.seekGE ^PersistentSortedSet$ForwardCursor
                                                   (aget merge-cursors mi) probe)
                                                  (.lookupGE ^PersistentSortedSet eavt-pss probe))
                                       found? (and d (merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d merge-datoms))
                                       present? (and single? d
                                                     (== (.-e d) eid)
                                                     (= (.-a d) ra))]
                                   (if anti?
                                     (when (not found?)
                                       (process-merges (inc mi)))
                                     (cond
                                       found?
                                       (do (aset merge-datoms mi d)
                                           (process-merges (inc mi)))

                                       ;; present, but fails an obligation → drop
                                       present?
                                       nil

                                       ;; absent: the default must satisfy the
                                       ;; same obligations a real value would
                                       optional?
                                       (let [dv (aget merge-defaults mi)
                                             dd (datom eid ra dv tx0)]
                                         (when (and (or (not vg?) (val-eq? dv vgv))
                                                    (eq-ok? eq-v dv dd scan-d merge-datoms)
                                                    (eq-ok? eq-tx (datom/datom-tx dd) dd scan-d merge-datoms))
                                           (aset merge-datoms mi dd)
                                           (process-merges (inc mi)))))))))))]
                   (process-merges 0)))))))
       :cljs
       (doseq [scan-d slice
               :while (or (neg? max-n) (< (result-list-size result-list) max-n))]
         (check-cancel! cancel)
         (when (scan-filter scan-d ground-filter strict-filter probe-set probe-datom-field)
           (let [eid (.-e ^Datom scan-d)]
             (letfn [(process-merges [mi]
                       (if (>= mi n-merges)
                         (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                                     n-find find-source const-vals result-list)
                         (let [anti? (aget merge-anti mi)
                               ra (aget merge-attrs mi)
                               vg? (aget merge-v-ground mi)
                               vgv (aget merge-v-vals mi)
                               card-many? (aget merge-card-many mi)
                               eq-v (aget merge-eq-v mi)
                               eq-tx (aget merge-eq-tx mi)]
                           (if card-many?
                             (let [from-d (datom eid ra (when vg? vgv) tx0)
                                   to-d (datom eid ra (when vg? vgv) txmax)
                                   mslice (di/-slice (:eavt db) from-d to-d :eavt)]
                               (if anti?
                                 (when (not-any? (fn [^Datom d] (merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d merge-datoms)) mslice)
                                   (process-merges (inc mi)))
                                 (doseq [^Datom d mslice]
                                   (when (merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d merge-datoms)
                                     (aset merge-datoms mi d)
                                     (process-merges (inc mi))))))
                             (let [optional? (and merge-optional (aget merge-optional mi))
                                   ;; CLJS twin of the JVM branch above — see the note there.
                                   single? (and optional? (not anti?))
                                   probe (datom eid ra (when-not single? vgv) tx0)
                                   ^Datom d (pss-lookup-ge eavt-pss probe)
                                   found? (and d (merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d merge-datoms))
                                   present? (and single? d
                                                 (== (.-e d) eid)
                                                 (= (.-a d) ra))]
                               (if anti?
                                 (when (not found?)
                                   (process-merges (inc mi)))
                                 (cond
                                   found?
                                   (do (aset merge-datoms mi d)
                                       (process-merges (inc mi)))

                                   ;; present, but its value fails an obligation → drop
                                   present? nil

                                   ;; absent: the default must satisfy the same obligations
                                   optional?
                                   (let [dv (aget merge-defaults mi)
                                         dd (datom eid ra dv tx0)]
                                     (when (and (or (not vg?) (val-eq? dv vgv))
                                                (eq-ok? eq-v dv dd scan-d merge-datoms)
                                                (eq-ok? eq-tx (datom/datom-tx dd) dd scan-d merge-datoms))
                                       (aset merge-datoms mi dd)
                                       (process-merges (inc mi)))))))))))]
               (process-merges 0))))))))

#?(:clj
   (defmacro ^:private sorted-merge-inner-loop
     "Inner sorted-merge loop body parameterized by attr type.
      Expects these symbols bound in enclosing scope: sorted-cursor, sorted-order,
      merge-v-ground, merge-v-vals, merge-eq-v, merge-eq-tx,
      merge-datoms, collect-set, collect-datom-field, collect-merge-idx,
      n-find, find-source, const-vals, result-list, n-merges, scan-d, eid.
      Only the differing attr-comparison forms are passed as parameters."
     [get-first-attr-expr make-probe-expr
      get-cur-a-expr get-target-a-expr
      match-cond less-cond]
     `(let [~'first-attr ~get-first-attr-expr
            ~'probe ~make-probe-expr
            ~(with-meta 'd {:tag 'datahike.datom.Datom})
            (.seekGE ~(with-meta 'sorted-cursor {:tag 'org.replikativ.persistent_sorted_set.PersistentSortedSet$ForwardCursor}) ~'probe)]
        (when (and ~'d (== (.-e ~'d) ~'eid))
          (let [~'ok? (loop [~'si (int 0)
                             ~(with-meta 'cur-d {:tag 'datahike.datom.Datom}) ~'d]
                        (if (>= ~'si ~'n-merges)
                          true
                          (if (or (nil? ~'cur-d) (not (== (.-e ~'cur-d) ~'eid)))
                            false
                            (let [~'cur-a ~get-cur-a-expr
                                  ~'target-a ~get-target-a-expr]
                              (cond
                                ~match-cond
                                (let [~'orig-mi (aget ~(with-meta 'sorted-order {:tag 'ints}) ~'si)
                                      ~'vg? (aget ~'merge-v-ground ~'orig-mi)
                                      ~'vgv (aget ~'merge-v-vals ~'orig-mi)]
                                  (if (and (or (not ~'vg?) (val-eq? (.-v ~'cur-d) ~'vgv))
                                           ;; Obligations here can only reference SCAN slots: a group with a
                                           ;; cross-merge obligation is routed away from :sorted-merge (whose
                                           ;; walk is attribute-ordered, so an earlier merge's datom may not
                                           ;; be written yet) by execute-group-direct.
                                           (eq-ok? (aget ~'merge-eq-v ~'orig-mi) (.-v ~'cur-d) ~'cur-d ~'scan-d ~'merge-datoms)
                                           (eq-ok? (aget ~'merge-eq-tx ~'orig-mi) (datom/datom-tx ~'cur-d) ~'cur-d ~'scan-d ~'merge-datoms))
                                    (do (aset ~'merge-datoms ~'orig-mi ~'cur-d)
                                        (recur (unchecked-inc-int ~'si)
                                               (.next ~(with-meta 'sorted-cursor {:tag 'org.replikativ.persistent_sorted_set.PersistentSortedSet$ForwardCursor}))))
                                    (recur ~'si (.next ~(with-meta 'sorted-cursor {:tag 'org.replikativ.persistent_sorted_set.PersistentSortedSet$ForwardCursor})))))

                                ~less-cond
                                (recur ~'si (.next ~(with-meta 'sorted-cursor {:tag 'org.replikativ.persistent_sorted_set.PersistentSortedSet$ForwardCursor})))

                                :else false)))))]
            (when ~'ok?
              (emit-tuple ~'scan-d ~'collect-set ~'collect-datom-field ~'collect-merge-idx ~'merge-datoms
                          ~'n-find ~'find-source ~'const-vals ~'result-list)))))))

#?(:clj
   (defn- execute-sorted-merge
     "Path 3: Sorted single-cursor merge (CLJ only, the hot path for Q2-Q4).
      Uses one ForwardCursor with EA comparator, seekGE per entity to first attr,
      then next() through sorted merge attrs.
      sorted-ctx is [sorted-cursor sorted-order sorted-attrs-long sorted-attrs-obj
                     merge-v-ground merge-v-vals merge-eq-v merge-eq-tx]."
     [slice ground-filter strict-filter
      probe-set probe-datom-field
      collect-set collect-datom-field collect-merge-idx
      merge-datoms n-find find-source const-vals
      result-list max-n n-merges attr-refs? sorted-ctx cancel]
     (let [sorted-cursor (aget ^objects sorted-ctx 0)
           ^ints sorted-order (aget ^objects sorted-ctx 1)
           ^longs sorted-attrs-long (aget ^objects sorted-ctx 2)
           ^objects sorted-attrs-obj (aget ^objects sorted-ctx 3)
           ^objects merge-v-ground (aget ^objects sorted-ctx 4)
           ^objects merge-v-vals (aget ^objects sorted-ctx 5)
           ^ints merge-eq-v (aget ^objects sorted-ctx 6)
           ^ints merge-eq-tx (aget ^objects sorted-ctx 7)
           ^objects merge-datoms merge-datoms
           ^ints find-source find-source
           ^objects const-vals const-vals]
       (when-let [iter (some-> ^Iterable slice .iterator)]
         (if attr-refs?
         ;; Attribute-refs path: long comparison
           (while (and (.hasNext iter)
                       (or (neg? max-n) (< (result-list-size result-list) max-n)))
             (check-cancel! cancel)
             (let [^Datom scan-d (.next iter)]
               (when (scan-filter scan-d ground-filter strict-filter probe-set probe-datom-field)
                 (let [eid (.-e scan-d)]
                   (sorted-merge-inner-loop
                    (aget ^longs sorted-attrs-long 0)
                    (Datom. eid first-attr nil tx0 0)
                    (long (.-a ^Datom cur-d))
                    (aget ^longs sorted-attrs-long si)
                    (== cur-a target-a)
                    (< cur-a target-a))))))
         ;; Keyword attrs path: compare-based comparison
           (while (and (.hasNext iter)
                       (or (neg? max-n) (< (result-list-size result-list) max-n)))
             (check-cancel! cancel)
             (let [^Datom scan-d (.next iter)]
               (when (scan-filter scan-d ground-filter strict-filter probe-set probe-datom-field)
                 (let [eid (.-e scan-d)]
                   (sorted-merge-inner-loop
                    (aget sorted-attrs-obj 0)
                    (datom eid first-attr nil tx0)
                    (.-a ^Datom cur-d)
                    (aget sorted-attrs-obj si)
                    (zero? (compare cur-a target-a))
                    (neg? (compare cur-a target-a))))))))))))

(defn- execute-per-cursor-merge
  "Path 4: Per-cursor or lookupGE merge (fallback for anti-merges, non-sorted).
   merge-ctx is [merge-attrs merge-v-ground merge-v-vals merge-anti merge-cursors
                 merge-eq-v merge-eq-tx merge-optional merge-defaults]."
  [eavt-pss slice ground-filter strict-filter
   probe-set probe-datom-field
   collect-set collect-datom-field collect-merge-idx
   merge-datoms n-find find-source const-vals
   result-list max-n n-merges merge-ctx cancel]
  (let [^objects merge-attrs (aget ^objects merge-ctx 0)
        ^objects merge-v-ground (aget ^objects merge-ctx 1)
        ^objects merge-v-vals (aget ^objects merge-ctx 2)
        ^objects merge-anti (aget ^objects merge-ctx 3)
        ^objects merge-cursors (aget ^objects merge-ctx 4)
        ^ints merge-eq-v (aget ^objects merge-ctx 5)
        ^ints merge-eq-tx (aget ^objects merge-ctx 6)
        ^objects merge-optional (when (> (alength ^objects merge-ctx) 7) (aget ^objects merge-ctx 7))
        ^objects merge-defaults (when (> (alength ^objects merge-ctx) 8) (aget ^objects merge-ctx 8))
        ^objects merge-datoms merge-datoms
        ^ints find-source find-source
        ^objects const-vals const-vals]
    #?(:clj
       (when-let [iter (some-> ^Iterable slice .iterator)]
         (while (and (.hasNext iter)
                     (or (neg? max-n) (< (result-list-size result-list) max-n)))
           (check-cancel! cancel)
           (let [^Datom scan-d (.next iter)]
             (when (scan-filter scan-d ground-filter strict-filter probe-set probe-datom-field)
               (let [eid (.-e scan-d)
                     ok? (loop [mi (int 0) ok? true]
                           (if (or (not ok?) (>= mi n-merges))
                             ok?
                             (let [anti? (aget merge-anti mi)
                                   ra (aget merge-attrs mi)
                                   vg? (aget merge-v-ground mi)
                                   vgv (aget merge-v-vals mi)
                                   optional? (and merge-optional (aget merge-optional mi))
                                   ;; An optional merge is SINGLE-VALUED: `get-else` returns the
                                   ;; entity's FIRST datom for the attribute, whatever the attribute's
                                   ;; cardinality or the temporal view — the plan forces card-one for
                                   ;; `:optional?` for exactly that reason. So BOTH questions — is the
                                   ;; attribute present, and does its value satisfy the obligations —
                                   ;; have to be answered about THAT datom. Seeking at `vgv` instead
                                   ;; asks "does SOME datom equal vgv", which admits a second card-many
                                   ;; value (or a later history version) the entity holds but `get-else`
                                   ;; would never return; and a real value sorting BEFORE vgv is skipped
                                   ;; entirely, so the attribute reads as absent and the default is
                                   ;; planted over it. One seek at the entity's first datom answers
                                   ;; both. v-ground is an OBLIGATION here rather than presence: the
                                   ;; planner substitutes a bound output variable into it.
                                   ;;
                                   ;; An anti merge is a negation, not a `get-else`, so it keeps the
                                   ;; value-seeded seek.
                                   single? (and optional? (not anti?))
                                   probe (datom eid ra (when-not single? vgv) tx0)
                                   ;; See execute-card-many-merge: the SCAN gate is what makes
                                   ;; the cursor safe, so an optional merge uses it too.
                                   ^Datom d (if merge-cursors
                                              (.seekGE ^PersistentSortedSet$ForwardCursor
                                               (aget merge-cursors mi) probe)
                                              (.lookupGE ^PersistentSortedSet eavt-pss probe))
                                   found? (and d
                                               (== (.-e d) eid)
                                               (= (.-a d) ra)
                                               (or (not vg?) (val-eq? (.-v d) vgv))
                                               (eq-ok? (aget merge-eq-v mi) (.-v d) d scan-d merge-datoms)
                                               (eq-ok? (aget merge-eq-tx mi) (datom/datom-tx d) d scan-d merge-datoms))
                                   present? (and single? d
                                                 (== (.-e d) eid)
                                                 (= (.-a d) ra))]
                               (if anti?
                                 (recur (unchecked-inc-int mi) (not found?))
                                 (cond
                                   found?
                                   (do (aset merge-datoms mi d)
                                       (recur (unchecked-inc-int mi) true))

                                   ;; Present, but its value fails an obligation:
                                   ;; the row is excluded. Defaulting here would
                                   ;; answer with a value the entity does not have.
                                   present?
                                   (recur (unchecked-inc-int mi) false)

                                   ;; Absent: the default stands in, and must
                                   ;; itself satisfy what a real value would.
                                   optional?
                                   (let [dv (aget merge-defaults mi)
                                         dd (datom eid ra dv tx0)]
                                     (if (and (or (not vg?) (val-eq? dv vgv))
                                              (eq-ok? (aget merge-eq-v mi) dv dd scan-d merge-datoms)
                                              (eq-ok? (aget merge-eq-tx mi) (datom/datom-tx dd) dd scan-d merge-datoms))
                                       (do (aset merge-datoms mi dd)
                                           (recur (unchecked-inc-int mi) true))
                                       (recur (unchecked-inc-int mi) false)))

                                   ;; Regular: short-circuit (skip entity)
                                   :else
                                   (recur (unchecked-inc-int mi) false))))))]
                 (when ok?
                   (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                               n-find find-source const-vals result-list)))))))
       :cljs
       (doseq [scan-d slice
               :while (or (neg? max-n) (< (result-list-size result-list) max-n))]
         (check-cancel! cancel)
         (when (scan-filter scan-d ground-filter strict-filter probe-set probe-datom-field)
           (let [eid (.-e ^Datom scan-d)
                 ok? (loop [mi (int 0) ok? true]
                       (if (or (not ok?) (>= mi n-merges))
                         ok?
                         (let [anti? (aget merge-anti mi)
                               ra (aget merge-attrs mi)
                               vg? (aget merge-v-ground mi)
                               vgv (aget merge-v-vals mi)
                               optional? (and merge-optional (aget merge-optional mi))
                               ;; CLJS twin of the JVM branch above — see the note there.
                               single? (and optional? (not anti?))
                               probe (datom eid ra (when-not single? vgv) tx0)
                               ^Datom d (pss-lookup-ge eavt-pss probe)
                               found? (and d
                                           (== (.-e d) eid)
                                           (= (.-a d) ra)
                                           (or (not vg?) (val-eq? (.-v d) vgv))
                                           (eq-ok? (aget merge-eq-v mi) (.-v d) d scan-d merge-datoms)
                                           (eq-ok? (aget merge-eq-tx mi) (datom/datom-tx d) d scan-d merge-datoms))
                               present? (and single? d
                                             (== (.-e d) eid)
                                             (= (.-a d) ra))]
                           (if anti?
                             (recur (inc mi) (not found?))
                             (cond
                               found?
                               (do (aset merge-datoms mi d)
                                   (recur (inc mi) true))

                               ;; present, but its value fails an obligation
                               present?
                               (recur (inc mi) false)

                               ;; absent: the default must satisfy the same
                               ;; obligations a real value would
                               optional?
                               (let [dv (aget merge-defaults mi)
                                     dd (datom eid ra dv tx0)]
                                 (if (and (or (not vg?) (val-eq? dv vgv))
                                          (eq-ok? (aget merge-eq-v mi) dv dd scan-d merge-datoms)
                                          (eq-ok? (aget merge-eq-tx mi) (datom/datom-tx dd) dd scan-d merge-datoms))
                                   (do (aset merge-datoms mi dd)
                                       (recur (inc mi) true))
                                   (recur (inc mi) false)))

                               :else
                               (recur (inc mi) false))))))]
             (when ok?
               (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                           n-find find-source const-vals result-list))))))))

;; ---------------------------------------------------------------------------
;; Shared dispatcher helpers (cold path — called once per query group).

(defn- build-merge-attrs
  "Build merge-attrs array: resolved attribute for each merge op."
  [resolve-db merge-ops]
  (to-array (mapv (fn [op]
                    (let [ma (second (:clause op))]
                      (when (and (some? ma) (not (symbol? ma)))
                        (resolve-attr resolve-db ma))))
                  merge-ops)))

(defn- merge-eq-slots
  "Assign the equality obligations of an entity group (see the `eq-none` block).

   Walks the binding slots left to right — scan e/a/v/tx, then merge0 v/tx,
   merge1 v/tx, … — recording the FIRST slot at which each free variable is
   bound. Every later occurrence of that variable becomes an obligation to
   equal the recorded slot. Anti merges are pure filters and never write into
   `merge-datoms`, so they are never recorded as a binding slot (they can still
   carry obligations against earlier ones).

   Returns [merge-eq-v merge-eq-tx], two primitive int arrays of codes."
  [merge-ops scan-clause]
  (let [n (count merge-ops)]
    (loop [i 0
           vs (transient [])
           txs (transient [])
           bound (reduce (fn [m [pos code]]
                           (let [s (get scan-clause pos)]
                             (if (and (analyze/free-var? s) (not (contains? m s)))
                               (assoc m s code)
                               m)))
                         {}
                         [[0 eq-scan-e] [1 eq-scan-a] [2 eq-scan-v] [3 eq-scan-tx]])]
      (if (>= i n)
        ;; PRIMITIVE int[]: `eq-ok?` does `(int code)` on every merge for every
        ;; scanned datom, and on an Object[] that is an RT.intCast unbox in the
        ;; hottest loop in the engine. A history scan sees every version of every
        ;; datom, so the cost is multiplied there — it showed up as
        ;; `History: name+age join` taking 19.1ms against 8.4ms before.
        [(int-array (persistent! vs)) (int-array (persistent! txs))]
        (let [op (nth merge-ops i)
              c (:clause op)
              mv (get c 2)
              mtx (get c 3)
              binds? (not (:anti? op))
              ;; value position
              [bound v-code]
              (if (analyze/free-var? mv)
                (if-let [s (get bound mv)]
                  [bound s]
                  [(if binds? (assoc bound mv (+ eq-merge-base (* 2 i))) bound) eq-none])
                [bound eq-none])
              ;; tx position — a tx var repeating this clause's OWN v var can't
              ;; read merge-datoms[i] (not written yet), so it compares against
              ;; the candidate datom's own v.
              [bound tx-code]
              (if (analyze/free-var? mtx)
                (if-let [s (get bound mtx)]
                  [bound (if (== (int s) (+ eq-merge-base (* 2 i))) eq-self-v s)]
                  [(if binds? (assoc bound mtx (+ eq-merge-base 1 (* 2 i))) bound) eq-none])
                [bound eq-none])]
          (recur (inc i) (conj! vs (int v-code)) (conj! txs (int tx-code)) bound))))))

(defn- cross-merge-eq?
  "True when some obligation references a MERGE slot rather than a scan slot.
   Such a group must be evaluated in merge declaration order, which rules out
   `execute-sorted-merge` (attribute-ordered walk)."
  [^ints eq-v ^ints eq-tx]
  (let [n (alength eq-v)]
    (loop [i 0]
      (and (< i n)
           (or (>= (int (aget eq-v i)) eq-merge-base)
               (>= (int (aget eq-tx i)) eq-merge-base)
               (recur (inc i)))))))

(defn- repeated-merge-attr?
  "True when the group scans the SAME attribute more than once — either two
   merges on it, or a merge repeating the driving scan's attribute.

   `execute-sorted-merge` walks the merges in ATTRIBUTE order, advancing one
   cursor per attribute, so a repeated attribute collapses two distinct clauses
   onto one cursor and the group yields NOTHING:
   `[?a :p ?x] [?a :p ?y] [?a :qq ?x]` over card-one `:p` returned `#{}` where
   the answer is non-empty. Such a group takes the declaration-order
   `:per-cursor-merge` path instead, which gives each clause its own cursor."
  [^objects merge-attrs scan-a]
  (let [n (alength merge-attrs)]
    (loop [i 0 seen (if (some? scan-a) #{scan-a} #{})]
      (if (>= i n)
        false
        (let [a (aget merge-attrs i)]
          (if (contains? seen a)
            true
            (recur (inc i) (conj seen a))))))))

(defn- build-common-merge-arrays
  "Build merge arrays shared between temporal and non-temporal dispatchers.
   Returns [merge-v-ground merge-v-vals merge-anti merge-eq-v merge-eq-tx]."
  [merge-ops scan-clause]
  (let [[eq-v eq-tx] (merge-eq-slots merge-ops scan-clause)]
    [(to-array (mapv (fn [op]
                       (let [mv (get (:clause op) 2)]
                         (boolean (and (some? mv) (not (symbol? mv))))))
                     merge-ops))
     (to-array (mapv (fn [op]
                       (let [mv (get (:clause op) 2)]
                         (when (and (some? mv) (not (symbol? mv))) mv)))
                     merge-ops))
     (to-array (mapv #(boolean (:anti? %)) merge-ops))
     eq-v
     eq-tx]))

(defn- build-find-source-array
  "Build find-source projection array mapping find-vars to datom field positions.
   Mutates const-vals to store constant values."
  [find-vars consts clause merge-clauses n-find ^objects const-vals]
  (#?(:clj int-array :cljs to-array)
   (map-indexed
    (fn [fi fvar]
      (if (and consts (contains? consts fvar))
        (do (aset const-vals fi (get consts fvar))
            find-src-const)
        (or
         (some (fn [[i x]]
                 (when (= x fvar)
                   (case (int i)
                     0 find-src-scan-e 1 find-src-scan-a
                     2 find-src-scan-v 3 find-src-scan-tx
                     4 find-src-scan-added nil)))
               (map-indexed vector clause))
         (some (fn [[mi mc]]
                 (some (fn [[i x]]
                         (when (= x fvar)
                           (case (int i)
                             0 (+ mi find-src-merge-e-base) 1 (+ mi find-src-merge-a-base)
                             2 (+ mi find-src-merge-v-base) 3 (+ mi find-src-merge-tx-base)
                             4 (+ mi find-src-merge-added-base) nil)))
                       (map-indexed vector mc)))
               (map-indexed vector merge-clauses))
         0)))
    find-vars)))

(defn- execute-temporal-scan-only
  "Temporal path 1: scan without merges."
  [slice ground-filter strict-filter
   probe-set probe-datom-field
   collect-set collect-datom-field collect-merge-idx
   merge-datoms n-find find-source const-vals
   result-list max-n temporal-tx-filter scan-added-val cancel]
  (let [^objects merge-datoms merge-datoms
        ^ints find-source find-source
        ^objects const-vals const-vals]
    #?(:clj
       (when-let [iter (some-> ^Iterable slice .iterator)]
         (while (and (.hasNext iter)
                     (or (neg? max-n) (< (result-list-size result-list) max-n)))
           (check-cancel! cancel)
           (let [^Datom scan-d (.next iter)]
             (when (and (scan-filter-temporal scan-d ground-filter strict-filter probe-set probe-datom-field temporal-tx-filter)
                        (or (nil? scan-added-val) (= (datom/datom-added scan-d) scan-added-val)))
               (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                           n-find find-source const-vals result-list)))))
       :cljs
       (doseq [scan-d slice
               :while (or (neg? max-n) (< (result-list-size result-list) max-n))]
         (check-cancel! cancel)
         (when (and (scan-filter-temporal scan-d ground-filter strict-filter probe-set probe-datom-field temporal-tx-filter)
                    (or (nil? scan-added-val) (= (datom/datom-added scan-d) scan-added-val)))
           (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                       n-find find-source const-vals result-list))))))

(defn- fast-eligible?
  "True iff a temporal merge is the exact shape the cursor fast path handles:
   a single, probe-less (fully unbound), card-many, temporal-only, NON-anti,
   NON-optional merge with a pre-built ForwardCursor. Everything else (probe-bound
   as-of, multi-merge, anti, get-else/optional, no cursor) delegates to the slow
   path unchanged."
  [n-merges temporal-ctx probe-set]
  (and (== (int n-merges) 1)
       (nil? probe-set)
       (let [^objects tc temporal-ctx
             ^objects merge-anti (aget tc 3)
             ^objects merge-card-many (aget tc 4)
             ^objects merge-temporal-only (aget tc 8)
             ^objects temporal-cursors (aget tc 11)
             ^objects merge-optional (when (> (alength tc) 16) (aget tc 16))]
         (and (aget merge-card-many 0)
              (aget merge-temporal-only 0)
              (not (aget merge-anti 0))
              (or (nil? merge-optional) (not (aget merge-optional 0)))
              (some? temporal-cursors)
              (some? (aget temporal-cursors 0))))))

#?(:clj
   (defn- execute-temporal-merge-fast
     "Fast path for a single card-many temporal-only non-anti non-optional merge
      with a forward cursor (already created by execute-group-direct). Replaces the
      ~N root-anchored per-entity -slice calls (one per scanned datom) with ONE
      monotonically advancing ForwardCursor: the scan emits entities in ascending
      `e` and temporal-eavt is EAVT-sorted, so seekGE never re-seeks from root.

      Peek-ahead handles the history cartesian: a singleton entity (next scan datom
      is a different eid) emits directly while walking the cursor (single touch); a
      repeated entity (next scan datom is the same eid — multiple name × age
      versions) materializes the datoms into a small replay buffer once, then
      replays it for each repeat without moving the cursor.

      The buffer is shared by every scan datom of the entity, so WHAT it may hold
      depends on whether the merge's equality obligations read the scan datom.
      With no such obligation (`eq-none`, or `eq-self-v`, which reads only the
      merge datom) the match set is a function of the entity alone and the buffer
      can be pre-filtered once. An obligation naming a scan slot (`eq-scan-v`,
      `eq-scan-tx`, …) makes the match set vary per scan datom — over history one
      entity has MANY scan datoms — so the buffer then holds the entity's raw
      version list and the predicate is re-applied on every replay. Pre-filtering
      it would freeze the first scan datom's matches and replay them for the rest:
      `[?e :p ?x ?t] [?e :p ?y ?t]` lost every ?y from a later version, and
      `[?e :p ?x ?t] [?e :p ?x ?u]` invented rows pairing ?x with the first
      version's transactions."
     [eavt-pss slice ground-filter strict-filter
      probe-set probe-datom-field
      collect-set collect-datom-field collect-merge-idx
      merge-datoms n-find find-source const-vals
      result-list max-n temporal-ctx cancel]
     (let [^objects merge-attrs (aget ^objects temporal-ctx 0)
           ^objects merge-v-ground (aget ^objects temporal-ctx 1)
           ^objects merge-v-vals (aget ^objects temporal-ctx 2)
           ^objects merge-added-filter (aget ^objects temporal-ctx 5)
           ^ints merge-eq-v (aget ^objects temporal-ctx 6)
           ^ints merge-eq-tx (aget ^objects temporal-ctx 7)
           ^objects temporal-cursors (aget ^objects temporal-ctx 11)
           temporal-tx-filter (aget ^objects temporal-ctx 13)
           scan-added-val (aget ^objects temporal-ctx 14)
           ^objects merge-datoms merge-datoms
           ^ints find-source find-source
           ^objects const-vals const-vals
           ra (aget merge-attrs 0)
           vg? (aget merge-v-ground 0)
           vgv (aget merge-v-vals 0)
           eq-v (aget merge-eq-v 0)
           eq-tx (aget merge-eq-tx 0)
           added-filter (aget merge-added-filter 0)
           ^PersistentSortedSet$ForwardCursor cur (aget temporal-cursors 0)
           ;; Does either obligation read a field of the SCAN datom? Codes >= 0
           ;; name scan-e/a/v/tx (4+ names an earlier merge, unreachable at
           ;; n-merges=1); eq-none (-1) and eq-self-v (-2) do not.
           scan-dep? (or (>= (int eq-v) 0) (>= (int eq-tx) 0))
           buf (java.util.ArrayList.)]
       (when-let [^java.util.Iterator it (some-> ^Iterable slice .iterator)]
         (loop [^Datom cur-d (when (.hasNext it) (.next it))
                buffer-eid -1]
           (when (and cur-d (or (neg? max-n) (< (result-list-size result-list) max-n)))
             (check-cancel! cancel)
             (let [^Datom nxt-d (when (.hasNext it) (.next it))
                   next-eid (if nxt-d (.-e nxt-d) -1)]
               (if (and (scan-filter-temporal cur-d ground-filter strict-filter probe-set probe-datom-field temporal-tx-filter)
                        (or (nil? scan-added-val) (= (datom/datom-added cur-d) scan-added-val)))
                 (let [eid (.-e cur-d)
                       scan-d cur-d]
                   (if (== eid buffer-eid)
                     ;; replay buffer (same entity, cursor already consumed)
                     (do (dotimes [bi (.size buf)]
                           (let [^Datom md (.get buf bi)]
                             (when (or (not scan-dep?)
                                       (temporal-merge-datom-match? md eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms))
                               (aset merge-datoms 0 md)
                               (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                                           n-find find-source const-vals result-list))))
                         (recur nxt-d buffer-eid))
                     ;; advance cursor to this entity
                     (let [probe (datom eid ra (when vg? vgv) tx0)
                           ^Datom d0 (.seekGE cur probe)]
                       (if (== next-eid eid)
                         ;; repeats follow -> materialize buffer, emit
                         (do (.clear buf)
                             (loop [^Datom md d0]
                               (when (and md (== (.-e md) eid) (= (.-a md) ra))
                                 ;; scan-dep? → keep the raw version list; the
                                 ;; predicate is re-applied per scan datom below.
                                 (when (or scan-dep?
                                           (temporal-merge-datom-match? md eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms))
                                   (.add buf md))
                                 (recur (.next cur))))
                             (dotimes [bi (.size buf)]
                               (let [^Datom md (.get buf bi)]
                                 (when (or (not scan-dep?)
                                           (temporal-merge-datom-match? md eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms))
                                   (aset merge-datoms 0 md)
                                   (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                                               n-find find-source const-vals result-list))))
                             (recur nxt-d eid))
                         ;; singleton -> direct emit (single touch)
                         (do (loop [^Datom md d0]
                               (when (and md (== (.-e md) eid) (= (.-a md) ra))
                                 (when (temporal-merge-datom-match? md eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms)
                                   (aset merge-datoms 0 md)
                                   (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                                               n-find find-source const-vals result-list))
                                 (recur (.next cur))))
                             (recur nxt-d -1))))))
                 ;; scan datom filtered out
                 (recur nxt-d buffer-eid)))))))))

(declare execute-temporal-merge-slow)

(defn- execute-temporal-merge
  "Temporal path 2 dispatcher: route the probe-less single card-many temporal-only
   merge (the fully-unbound history/as-of entity-group, e.g. [?e :name ?n][?e :age ?a])
   through the one-pass ForwardCursor fast path; every other shape runs the slow
   path unchanged."
  [db eavt-pss slice ground-filter strict-filter
   probe-set probe-datom-field
   collect-set collect-datom-field collect-merge-idx
   merge-datoms n-find find-source const-vals
   result-list max-n n-merges temporal-ctx cancel]
  (if #?(:clj (fast-eligible? n-merges temporal-ctx probe-set) :cljs false)
    #?(:clj (execute-temporal-merge-fast eavt-pss slice ground-filter strict-filter
                                         probe-set probe-datom-field
                                         collect-set collect-datom-field collect-merge-idx
                                         merge-datoms n-find find-source const-vals
                                         result-list max-n temporal-ctx cancel)
       :cljs nil)
    (execute-temporal-merge-slow db eavt-pss slice ground-filter strict-filter
                                 probe-set probe-datom-field
                                 collect-set collect-datom-field collect-merge-idx
                                 merge-datoms n-find find-source const-vals
                                 result-list max-n n-merges temporal-ctx cancel)))

(defn- execute-temporal-merge-slow
  "Temporal path 2: merge with card-many/card-one, anti-merge, cursor cache.
   temporal-ctx packs temporal-specific arrays to stay under 20-param limit."
  [db eavt-pss slice ground-filter strict-filter
   probe-set probe-datom-field
   collect-set collect-datom-field collect-merge-idx
   merge-datoms n-find find-source const-vals
   result-list max-n n-merges temporal-ctx cancel]
  (let [^objects merge-attrs (aget ^objects temporal-ctx 0)
        ^objects merge-v-ground (aget ^objects temporal-ctx 1)
        ^objects merge-v-vals (aget ^objects temporal-ctx 2)
        ^objects merge-anti (aget ^objects temporal-ctx 3)
        ^objects merge-card-many (aget ^objects temporal-ctx 4)
        ^objects merge-added-filter (aget ^objects temporal-ctx 5)
        ^ints merge-eq-v (aget ^objects temporal-ctx 6)
        ^ints merge-eq-tx (aget ^objects temporal-ctx 7)
        ^objects merge-temporal-only (aget ^objects temporal-ctx 8)
        ^objects merge-cursor-cache (aget ^objects temporal-ctx 9)
        temporal-eavt-pss (aget ^objects temporal-ctx 10)
        ^objects temporal-cursors (aget ^objects temporal-ctx 11)
        temporal-type (aget ^objects temporal-ctx 12)
        temporal-tx-filter (aget ^objects temporal-ctx 13)
        scan-added-val (aget ^objects temporal-ctx 14)
        origin-db (aget ^objects temporal-ctx 15)
        ;; Optional merge arrays (added for get-else on temporal DBs).
        ;; Nil-safe so callers built before this slot was added still work.
        ^objects merge-optional (when (> (alength ^objects temporal-ctx) 16)
                                  (aget ^objects temporal-ctx 16))
        ^objects merge-defaults (when (> (alength ^objects temporal-ctx) 17)
                                  (aget ^objects temporal-ctx 17))
        ^objects merge-datoms merge-datoms
        ^ints find-source find-source
        ^objects const-vals const-vals]
    #?(:clj
       (when-let [iter (some-> ^Iterable slice .iterator)]
         (while (and (.hasNext iter)
                     (or (neg? max-n) (< (result-list-size result-list) max-n)))
           (check-cancel! cancel)
           (let [^Datom scan-d (.next iter)]
             (when (and (scan-filter-temporal scan-d ground-filter strict-filter probe-set probe-datom-field temporal-tx-filter)
                        (or (nil? scan-added-val) (= (datom/datom-added scan-d) scan-added-val)))
               (let [eid (.-e scan-d)]
                 (letfn [(process-merges [mi]
                           (if (>= mi n-merges)
                             (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                                         n-find find-source const-vals result-list)
                             (let [anti? (aget merge-anti mi)
                                   ra (aget merge-attrs mi)
                                   vg? (aget merge-v-ground mi)
                                   vgv (aget merge-v-vals mi)
                                   card-many? (aget merge-card-many mi)
                                   added-filter (aget merge-added-filter mi)]
                               (if card-many?
                                 (let [temporal-only? (aget merge-temporal-only mi)]
                                   (if (and temporal-only? temporal-cursors (aget temporal-cursors mi)
                                            anti?)
                                   ;; Fast path: ForwardCursor on temporal index (anti-merge only).
                                     (let [^longs cache-eid-arr (aget merge-cursor-cache mi)
                                           cached-eid (aget cache-eid-arr 0)]
                                       (if (== cached-eid (long eid))
                                         (let [cached (aget merge-datoms mi)]
                                           (when (nil? cached) (process-merges (inc mi))))
                                         (let [probe (datom eid ra (when vg? vgv) tx0)
                                               ^PersistentSortedSet$ForwardCursor cur (aget temporal-cursors mi)
                                               ^Datom d (.seekGE cur probe)
                                               found (volatile! nil)]
                                           (do (aset cache-eid-arr 0 (long eid))
                                               (let [eq-v (aget merge-eq-v mi)
                                                     eq-tx (aget merge-eq-tx mi)
                                                     match (loop [^Datom md d]
                                                             (cond
                                                               (or (nil? md) (not (== (.-e md) eid)) (not (= (.-a md) ra)))
                                                               nil
                                                               (and (or (not vg?) (val-eq? (.-v md) vgv))
                                                                    (or (nil? added-filter) (= (datom/datom-added md) added-filter))
                                                                    (eq-ok? eq-v (.-v md) md scan-d merge-datoms)
                                                                    (eq-ok? eq-tx (datom/datom-tx md) md scan-d merge-datoms))
                                                               md
                                                               :else (recur (.next cur))))]
                                                 (if match
                                                   (aset merge-datoms mi match)
                                                   (do (aset merge-datoms mi nil)
                                                       (process-merges (inc mi)))))))))
                                   ;; General path: slice-based merge
                                     (let [from-d (datom eid ra (when vg? vgv) tx0)
                                           to-d (datom eid ra (when vg? vgv) txmax)
                                           mslice (if (aget merge-temporal-only mi)
                                                    (di/-slice temporal-eavt-pss from-d to-d :eavt)
                                                    (temporal-merge-slice origin-db from-d to-d temporal-type temporal-tx-filter db))
                                           ;; PRESENCE slice. `mslice`'s bounds carry `vgv`, so
                                           ;; asking it whether the attribute exists can only ever
                                           ;; answer about that ONE value — judging presence from
                                           ;; it is a no-op. An optional merge with a v-ground
                                           ;; needs the unrestricted range.
                                           optional? (and merge-optional (aget merge-optional mi))
                                           pslice (if (and vg? optional?)
                                                    (let [pf (datom eid ra nil tx0)
                                                          pt (datom eid ra nil txmax)]
                                                      (if (aget merge-temporal-only mi)
                                                        (di/-slice temporal-eavt-pss pf pt :eavt)
                                                        (temporal-merge-slice origin-db pf pt temporal-type temporal-tx-filter db)))
                                                    mslice)
                                           eq-v (aget merge-eq-v mi)
                                           eq-tx (aget merge-eq-tx mi)]
                                       (if anti?
                                         (when (not-any? (fn [^Datom d] (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms)) mslice)
                                           (process-merges (inc mi)))
                                         (if optional?
                                           ;; An optional merge is SINGLE-VALUED on every view: `get-else` returns
                                           ;; the FIRST version this view holds for the attribute, so the obligations
                                           ;; are about THAT version. Judging them against every version instead
                                           ;; answers "does SOME version equal the obligated value" — which on
                                           ;; `history` admits a row this query's own `get-else` would never produce.
                                           ;; `pslice` is the unrestricted range: the only one that can name the
                                           ;; first version when the obligated value bounds `mslice`.
                                           (let [od (first (filter (fn [d] (temporal-merge-datom-present?
                                                                            d eid ra scan-d temporal-tx-filter added-filter))
                                                                   pslice))]
                                             (cond
                                               (and od (temporal-merge-datom-match? od eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms))
                                               (do (aset merge-datoms mi od) (process-merges (inc mi)))

                                               ;; present, but its value fails an obligation → drop the row
                                               od nil

                                               ;; genuinely absent: the default must satisfy the obligations a real
                                               ;; value would have had to satisfy
                                               :else
                                               (let [dv (aget merge-defaults mi)
                                                     dd (datom eid ra dv tx0)]
                                                 (when (and (or (not vg?) (val-eq? dv vgv))
                                                            (eq-ok? eq-v dv dd scan-d merge-datoms)
                                                            (eq-ok? eq-tx (datom/datom-tx dd) dd scan-d merge-datoms))
                                                   (aset merge-datoms mi dd)
                                                   (process-merges (inc mi))))))
                                           (doseq [^Datom d mslice]
                                             (when (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms)
                                               (aset merge-datoms mi d)
                                               (process-merges (inc mi)))))))))
                               ;; Card-one merge
                                 (if (nil? temporal-type)
                                   (let [probe (datom eid ra vgv tx0)
                                         ^Datom d (.lookupGE ^PersistentSortedSet eavt-pss probe)
                                         eq-v (aget merge-eq-v mi)
                                         eq-tx (aget merge-eq-tx mi)
                                         found? (and d (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms))]
                                     (if anti?
                                       (when (not found?) (process-merges (inc mi)))
                                       (cond
                                         found?
                                         (do (aset merge-datoms mi d)
                                             (process-merges (inc mi)))
                                         ;; Optional merge (get-else). Presence is re-sought at
                                         ;; the entity's FIRST datom for the attribute, because
                                         ;; the probe above seeks at `vgv` and a real value
                                         ;; sorting before it would look absent. Present-but-
                                         ;; failing-an-obligation excludes the row; only genuine
                                         ;; absence licenses the default, which must itself
                                         ;; satisfy the obligations.
                                         (and merge-optional (aget merge-optional mi))
                                         (let [^Datom od (if vg?
                                                           (.lookupGE ^PersistentSortedSet eavt-pss (datom eid ra nil tx0))
                                                           d)
                                               present? (and od (temporal-merge-datom-present?
                                                                 od eid ra scan-d temporal-tx-filter added-filter))
                                               dv (aget merge-defaults mi)
                                               dd (datom eid ra dv tx0)]
                                           (when (and (not present?)
                                                      (or (not vg?) (val-eq? dv vgv))
                                                      (eq-ok? eq-v dv dd scan-d merge-datoms)
                                                      (eq-ok? eq-tx (datom/datom-tx dd) dd scan-d merge-datoms))
                                             (aset merge-datoms mi dd)
                                             (process-merges (inc mi)))))))
                                 ;; Temporal card-one: for as-of/since, try direct lookupGE
                                 ;; on current EAVT (avoids lazy-seq merge overhead per entity).
                                   (if (and (not= temporal-type :historical) temporal-tx-filter)
                                   ;; Fast path: lookupGE on current EAVT, check tx filter
                                     (let [probe (datom eid ra vgv tx0)
                                           ^Datom d (.lookupGE ^PersistentSortedSet eavt-pss probe)
                                           eq-v (aget merge-eq-v mi)
                                           eq-tx (aget merge-eq-tx mi)
                                           found? (and d (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms))]
                                       (if found?
                                         (if anti?
                                           nil ;; anti + found → skip
                                           (do (aset merge-datoms mi d)
                                               (process-merges (inc mi))))
                                       ;; Not in current or tx too new — check temporal index
                                         (if-let [found-t (when (= temporal-type :as-of)
                                                            (visible-eavt-datom origin-db db temporal-type (:temporal-eavt origin-db)
                                                                                eid ra vg? vgv eq-v eq-tx scan-d
                                                                                temporal-tx-filter added-filter merge-datoms))]
                                           (if anti? nil
                                               (do (aset merge-datoms mi found-t)
                                                   (process-merges (inc mi))))
                                           (cond
                                             anti? (process-merges (inc mi))
                                             ;; Optional merge. Neither the current-EAVT probe nor
                                             ;; visible-eavt-datom produced a match, but BOTH were
                                             ;; asked with the obligations folded in, so this is
                                             ;; not yet evidence of absence. Ask again for presence
                                             ;; alone (entity + attribute + temporal filters); if
                                             ;; the attribute IS there, the row is excluded rather
                                             ;; than defaulted.
                                             (and merge-optional (aget merge-optional mi))
                                             (let [^Datom od (.lookupGE ^PersistentSortedSet eavt-pss
                                                                        (datom eid ra nil tx0))
                                                   present-now? (and od (temporal-merge-datom-present?
                                                                         od eid ra scan-d temporal-tx-filter added-filter))
                                                   present-t? (and (not present-now?)
                                                                   (= temporal-type :as-of)
                                                                   (some? (visible-eavt-datom
                                                                           origin-db db temporal-type (:temporal-eavt origin-db)
                                                                           eid ra false nil -1 -1 scan-d
                                                                           temporal-tx-filter added-filter
                                                                           merge-datoms)))
                                                   dv (aget merge-defaults mi)
                                                   dd (datom eid ra dv tx0)]
                                               (when (and (not present-now?) (not present-t?)
                                                          (or (not vg?) (val-eq? dv vgv))
                                                          (eq-ok? eq-v dv dd scan-d merge-datoms)
                                                          (eq-ok? eq-tx (datom/datom-tx dd) dd scan-d merge-datoms))
                                                 (aset merge-datoms mi dd)
                                                 (process-merges (inc mi))))))))
                                   ;; History and date cutoffs need the full temporal slice.
                                     (let [from-d (datom eid ra (when vg? vgv) tx0)
                                           to-d (datom eid ra (when vg? vgv) txmax)
                                           mslice (temporal-merge-slice origin-db from-d to-d temporal-type temporal-tx-filter db)
                                           ;; See the note on `pslice` above: mslice is bounded by
                                           ;; vgv, so presence must be asked of the unrestricted
                                           ;; range or it can only answer about that one value.
                                           optional? (and merge-optional (aget merge-optional mi))
                                           pslice (if (and vg? optional?)
                                                    (temporal-merge-slice origin-db (datom eid ra nil tx0)
                                                                          (datom eid ra nil txmax)
                                                                          temporal-type temporal-tx-filter db)
                                                    mslice)
                                           eq-v (aget merge-eq-v mi)
                                           eq-tx (aget merge-eq-tx mi)]
                                       (if anti?
                                         (when (not-any? (fn [^Datom d] (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms)) mslice)
                                           (process-merges (inc mi)))
                                         (if optional?
                                           ;; An optional merge is SINGLE-VALUED on every view: `get-else` returns
                                           ;; the FIRST version this view holds for the attribute, so the obligations
                                           ;; are about THAT version. Judging them against every version instead
                                           ;; answers "does SOME version equal the obligated value" — which on
                                           ;; `history` admits a row this query's own `get-else` would never produce.
                                           ;; `pslice` is the unrestricted range: the only one that can name the
                                           ;; first version when the obligated value bounds `mslice`.
                                           (let [od (first (filter (fn [d] (temporal-merge-datom-present?
                                                                            d eid ra scan-d temporal-tx-filter added-filter))
                                                                   pslice))]
                                             (cond
                                               (and od (temporal-merge-datom-match? od eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms))
                                               (do (aset merge-datoms mi od) (process-merges (inc mi)))

                                               ;; present, but its value fails an obligation → drop the row
                                               od nil

                                               ;; genuinely absent: the default must satisfy the obligations a real
                                               ;; value would have had to satisfy
                                               :else
                                               (let [dv (aget merge-defaults mi)
                                                     dd (datom eid ra dv tx0)]
                                                 (when (and (or (not vg?) (val-eq? dv vgv))
                                                            (eq-ok? eq-v dv dd scan-d merge-datoms)
                                                            (eq-ok? eq-tx (datom/datom-tx dd) dd scan-d merge-datoms))
                                                   (aset merge-datoms mi dd)
                                                   (process-merges (inc mi))))))
                                           (when-let [^Datom d (some (fn [^Datom d]
                                                                       (when (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms) d))
                                                                     mslice)]
                                             (aset merge-datoms mi d)
                                             (process-merges (inc mi))))))))))))]
                   (process-merges 0)))))))
       :cljs
       (doseq [scan-d slice
               :while (or (neg? max-n) (< (result-list-size result-list) max-n))]
         (check-cancel! cancel)
         (when (and (scan-filter-temporal scan-d ground-filter strict-filter probe-set probe-datom-field temporal-tx-filter)
                    (or (nil? scan-added-val) (= (datom/datom-added scan-d) scan-added-val)))
           (let [eid (.-e ^Datom scan-d)]
             (letfn [(process-merges [mi]
                       (if (>= mi n-merges)
                         (emit-tuple scan-d collect-set collect-datom-field collect-merge-idx merge-datoms
                                     n-find find-source const-vals result-list)
                         (let [anti? (aget merge-anti mi)
                               ra (aget merge-attrs mi)
                               vg? (aget merge-v-ground mi)
                               vgv (aget merge-v-vals mi)
                               card-many? (aget merge-card-many mi)
                               added-filter (aget merge-added-filter mi)]
                           (if card-many?
                             (let [from-d (datom eid ra (when vg? vgv) tx0)
                                   to-d (datom eid ra (when vg? vgv) txmax)
                                   temporal-only? (aget merge-temporal-only mi)
                                   mslice (if temporal-only?
                                            (di/-slice temporal-eavt-pss from-d to-d :eavt)
                                            (temporal-merge-slice origin-db from-d to-d temporal-type temporal-tx-filter db))
                                   ;; mslice's bounds carry vgv, so it can only answer about that
                                   ;; ONE value — presence needs the unrestricted range.
                                   optional? (and merge-optional (aget merge-optional mi))
                                   pslice (if (and vg? optional?)
                                            (let [pf (datom eid ra nil tx0)
                                                  pt (datom eid ra nil txmax)]
                                              (if temporal-only?
                                                (di/-slice temporal-eavt-pss pf pt :eavt)
                                                (temporal-merge-slice origin-db pf pt temporal-type temporal-tx-filter db)))
                                            mslice)
                                   eq-v (aget merge-eq-v mi)
                                   eq-tx (aget merge-eq-tx mi)]
                               (if anti?
                                 (when (not-any? (fn [^Datom d] (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms)) mslice)
                                   (process-merges (inc mi)))
                                 (if optional?
                                   ;; An optional merge is SINGLE-VALUED on every view: `get-else` returns
                                   ;; the FIRST version this view holds for the attribute, so the obligations
                                   ;; are about THAT version. Judging them against every version instead
                                   ;; answers "does SOME version equal the obligated value" — which on
                                   ;; `history` admits a row this query's own `get-else` would never produce.
                                   ;; `pslice` is the unrestricted range: the only one that can name the
                                   ;; first version when the obligated value bounds `mslice`.
                                   (let [od (first (filter (fn [d] (temporal-merge-datom-present?
                                                                    d eid ra scan-d temporal-tx-filter added-filter))
                                                           pslice))]
                                     (cond
                                       (and od (temporal-merge-datom-match? od eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms))
                                       (do (aset merge-datoms mi od) (process-merges (inc mi)))

                                       ;; present, but its value fails an obligation → drop the row
                                       od nil

                                       ;; genuinely absent: the default must satisfy the obligations a real
                                       ;; value would have had to satisfy
                                       :else
                                       (let [dv (aget merge-defaults mi)
                                             dd (datom eid ra dv tx0)]
                                         (when (and (or (not vg?) (val-eq? dv vgv))
                                                    (eq-ok? eq-v dv dd scan-d merge-datoms)
                                                    (eq-ok? eq-tx (datom/datom-tx dd) dd scan-d merge-datoms))
                                           (aset merge-datoms mi dd)
                                           (process-merges (inc mi))))))
                                   (doseq [^Datom d mslice]
                                     (when (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms)
                                       (aset merge-datoms mi d)
                                       (process-merges (inc mi)))))))
                             (if (nil? temporal-tx-filter)
                               ;; Same as the JVM full-slice branch. An optional merge
                               ;; reads the first visible version, as get-else does.
                               (let [optional? (and merge-optional (aget merge-optional mi))
                                     eq-v (aget merge-eq-v mi)
                                     eq-tx (aget merge-eq-tx mi)
                                     mslice (temporal-merge-slice origin-db
                                                                  (datom eid ra (when vg? vgv) tx0)
                                                                  (datom eid ra (when vg? vgv) txmax)
                                                                  temporal-type temporal-tx-filter db)
                                     pslice (if (and vg? optional?)
                                              (temporal-merge-slice origin-db (datom eid ra nil tx0)
                                                                    (datom eid ra nil txmax)
                                                                    temporal-type temporal-tx-filter db)
                                              mslice)]
                                 (if anti?
                                   (when (not-any? (fn [d] (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms)) mslice)
                                     (process-merges (inc mi)))
                                   (if optional?
                                     (let [od (first (filter (fn [d] (temporal-merge-datom-present?
                                                                      d eid ra scan-d temporal-tx-filter added-filter))
                                                             pslice))]
                                       (cond
                                         (and od (temporal-merge-datom-match? od eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms))
                                         (do (aset merge-datoms mi od) (process-merges (inc mi)))

                                         od nil

                                         :else
                                         (let [dv (aget merge-defaults mi)
                                               dd (datom eid ra dv tx0)]
                                           (when (and (or (not vg?) (val-eq? dv vgv))
                                                      (eq-ok? eq-v dv dd scan-d merge-datoms)
                                                      (eq-ok? eq-tx (datom/datom-tx dd) dd scan-d merge-datoms))
                                             (aset merge-datoms mi dd)
                                             (process-merges (inc mi))))))
                                     ;; `some`, matching the JVM arm: ONE version, not a
                                     ;; row per matching version. Both arms are dead
                                     ;; today — `merge-card-many` forces card-many for
                                     ;; every non-optional merge under :historical, so
                                     ;; only `:optional?` reaches here — but two dead
                                     ;; arms behaving differently is the #917 shape
                                     ;; exactly, so they are kept identical rather than
                                     ;; left for whoever revives the branch.
                                     (when-let [d (some (fn [d]
                                                          (when (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms) d))
                                                        mslice)]
                                       (aset merge-datoms mi d)
                                       (process-merges (inc mi))))))
                               (let [probe (datom eid ra vgv tx0)
                                     ^Datom d (pss-lookup-ge eavt-pss probe)
                                     eq-v (aget merge-eq-v mi)
                                     eq-tx (aget merge-eq-tx mi)
                                     found-d (or (when (and d (temporal-merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d temporal-tx-filter added-filter merge-datoms))
                                                   d)
                                                 (when (= temporal-type :as-of)
                                                   (visible-eavt-datom origin-db db temporal-type (:temporal-eavt origin-db)
                                                                       eid ra vg? vgv eq-v eq-tx scan-d
                                                                       temporal-tx-filter added-filter merge-datoms)))]
                                 (if anti?
                                   (when (not found-d) (process-merges (inc mi)))
                                   (cond
                                     found-d
                                     (do (aset merge-datoms mi found-d) (process-merges (inc mi)))
                                   ;; Optional merge: a miss here was asked with the obligations
                                   ;; folded in, so it is not yet evidence of absence. Ask again
                                   ;; for presence alone; if the attribute IS there, the row is
                                   ;; excluded rather than defaulted.
                                     (and merge-optional (aget merge-optional mi))
                                     (let [^Datom od (pss-lookup-ge eavt-pss (datom eid ra nil tx0))
                                           present-now? (and od (temporal-merge-datom-present?
                                                                 od eid ra scan-d temporal-tx-filter added-filter))
                                           present-t? (and (not present-now?)
                                                           (= temporal-type :as-of)
                                                           (some? (visible-eavt-datom
                                                                   origin-db db temporal-type (:temporal-eavt origin-db)
                                                                   eid ra false nil -1 -1 scan-d
                                                                   temporal-tx-filter added-filter
                                                                   merge-datoms)))
                                           dv (aget merge-defaults mi)
                                           dd (datom eid ra dv tx0)]
                                       (when (and (not present-now?) (not present-t?)
                                                  (or (not vg?) (val-eq? dv vgv))
                                                  (eq-ok? eq-v dv dd scan-d merge-datoms)
                                                  (eq-ok? eq-tx (datom/datom-tx dd) dd scan-d merge-datoms))
                                         (aset merge-datoms mi dd)
                                         (process-merges (inc mi))))))))))))]
               (process-merges 0))))))))

;; ---------------------------------------------------------------------------
;; Dispatcher — setup + dispatch to the appropriate path function.

(def ^:private never-value
  "A merge value no stored value equals."
  #?(:clj (Object.) :cljs (js-obj)))

(defn- current-db-added
  "What a fixed `added` slot means for an entity group on a CURRENT database,
   which holds assertions only. The temporal executors compare the slot per
   datom; the plain merge loops do not look at it, so a merged
   `[?e :a ?v _ false]` matched as if the slot were absent.

   - `false` on a required merge: no entity can satisfy the group. The scan is
     given `false` in its own added slot, which its ground filter compares, so
     it yields nothing and every downstream array keeps its shape.
   - `false` on an anti-merge: it never matches, so it excludes nothing. Its
     value becomes one nothing equals.
   - `true`: every datom here is an assertion; nothing to do.

   Returns [scan-op merge-ops]."
  [scan-op merge-ops]
  (if-not (some #(false? (nth (:clause %) 4 nil)) merge-ops)
    [scan-op merge-ops]
    (let [retracted? #(false? (nth (:clause %) 4 nil))
          impossible? (some #(and (retracted? %) (not (:anti? %))) merge-ops)
          [e a v tx] (:clause scan-op)]
      [(if impossible?
         (assoc scan-op :clause [e a v tx false])
         scan-op)
       (mapv (fn [op]
               (if (and (retracted? op) (:anti? op))
                 (assoc op :clause (assoc (vec (:clause op)) 2 never-value))
                 op))
             merge-ops)])))

#?(:clj
   (defn- in-entity-order
     "The datoms of `slice`, ordered by entity. Those of one entity keep the
      order they had."
     [^Iterable slice]
     (when slice
       (let [out (java.util.ArrayList.)
             iter (.iterator slice)]
         (while (.hasNext iter)
           (.add out (.next iter)))
         (.sort out (reify java.util.Comparator
                      (compare [_ a b]
                        (Long/compare (.-e ^Datom a) (.-e ^Datom b)))))
         out))))

(defn- execute-group-direct
  "Execute an entity-group (or single pattern-scan) fused, writing results
   directly into a result list. Computes shared setup, then dispatches to
   a path-specific function (each small enough for JIT C2/Graal compilation).
   When temporal is non-nil, uses temporal-aware scan slicing and loop functions.
   `:cancel` (optional) is an IDeref/Volatile checked per iteration in the
   path function's inner loop — nil when caller doesn't need cancellation."
  [db scan-op merge-ops find-vars consts
   result-list
   probe-set probe-datom-field
   collect-set collect-datom-field collect-merge-idx
   max-results
   & {:keys [scan-estimate pipeline temporal cancel]}]
  (let [[scan-op merge-ops] (if temporal
                              [scan-op merge-ops]
                              (current-db-added scan-op merge-ops))
        {:keys [clause index pushdown-preds]} scan-op
        [e a v tx] clause
        ;; For temporal queries, resolve against the unwrapped origin-db
        origin-db (when temporal (:origin-db temporal))
        index-db (or origin-db db)
        resolved-a (when (and (some? a) (not (symbol? a))) (resolve-attr index-db a))
        resolved-e (when (and (some? e) (not (symbol? e)) (number? e)) #?(:clj (long e) :cljs e))
        pushdown-bounds (scan-pushdown-bounds clause pushdown-preds)
        [from-datom to-datom] (compute-slice-bounds clause index pushdown-bounds resolved-a resolved-e)
        db-index (get index-db index)
        ground-filter (build-ground-filter clause index)
        strict-filter (build-strict-filter (:strict-preds pushdown-bounds) 2)

        ;; Temporal-specific setup
        temporal-type (when temporal (:type temporal))
        temporal-tx-filter (when temporal (build-temporal-tx-filter temporal))
        scan-added-val (when temporal
                         (let [added (get clause 4)]
                           (when (and (some? added) (not (symbol? added)) (boolean? added))
                             added)))

        eavt-pss (:eavt index-db)
        n-merges (count merge-ops)

        ;; Pre-extract merge info into arrays for fast inner loop
        ^objects merge-attrs (build-merge-attrs index-db merge-ops)
        [merge-v-ground* merge-v-vals* merge-anti*
         merge-eq-v* merge-eq-tx*] (build-common-merge-arrays merge-ops clause)
        ^objects merge-v-ground merge-v-ground*
        ^objects merge-v-vals merge-v-vals*
        ^objects merge-anti merge-anti*
        ^ints merge-eq-v merge-eq-v*
        ^ints merge-eq-tx merge-eq-tx*
        merge-card-many (to-array (mapv (fn [op]
                                          ;; History normally forces every merge card-many so all
                                          ;; versions surface. `get-else` (`:optional?`) is a
                                          ;; single-valued function, though — like the legacy
                                          ;; `-get-else` (`(first (search …))`) it yields exactly one
                                          ;; value (or the default) per entity, regardless of
                                          ;; attribute cardinality or temporal type — so it never
                                          ;; takes the card-many path.
                                          (and (not (:optional? op))
                                               (or (= temporal-type :historical)
                                                   (not (get-in op [:schema-info :card-one?] true)))))
                                        merge-ops))
        ;; Optional merge arrays (for get-else optimization)
        ^objects merge-optional (to-array (mapv #(boolean (:optional? %)) merge-ops))
        ^objects merge-defaults (to-array (mapv :default-value merge-ops))

        ;; Temporal-only merge arrays (nil when non-temporal)
        merge-added-filter (when temporal
                             (to-array (mapv (fn [op]
                                               (let [added (get (:clause op) 4)]
                                                 (when (and (some? added) (not (symbol? added)) (boolean? added))
                                                   added)))
                                             merge-ops)))
        temporal-eavt-pss (when (= temporal-type :historical) (:temporal-eavt index-db))
        merge-temporal-only (when temporal
                              (to-array (mapv (fn [op]
                                                (and (= temporal-type :historical)
                                                     (some? temporal-eavt-pss)
                                                     (get-in op [:schema-info :card-one?] true)
                                                     (not (dbu/no-history? index-db
                                                                           (let [ma (second (:clause op))]
                                                                             (when (and (some? ma) (not (symbol? ma)))
                                                                               (resolve-attr index-db ma)))))))
                                              merge-ops)))
        temporal-cursors
        #?(:clj (when (and temporal-eavt-pss merge-temporal-only (some true? (seq merge-temporal-only)))
                  (let [cursors (object-array n-merges)]
                    (dotimes [i n-merges]
                      (when (aget merge-temporal-only i)
                        (aset cursors i
                              (.forwardCursor ^PersistentSortedSet temporal-eavt-pss
                                              ^java.util.Comparator fast-cmp-ea))))
                    cursors))
           :cljs nil)
        merge-cursor-cache (when temporal
                             #?(:clj (let [cache (object-array n-merges)]
                                       (dotimes [i n-merges] (aset cache i (long-array 1 -1)))
                                       cache)
                                :cljs nil))

        ;; Pipeline annotation
        _ (when-not temporal (assert pipeline "Plans must have :pipeline annotation"))
        use-cursors? (when pipeline (:use-cursors? pipeline))
        attr-refs? (when pipeline (:attr-refs? pipeline))
        fused-path (when pipeline (:fused-path pipeline))
        ;; `execute-sorted-merge` walks the merges in ATTRIBUTE order, so a
        ;; merge's obligation against an EARLIER merge's slot could read a
        ;; merge-datoms cell that has not been written yet. Groups carrying a
        ;; cross-merge obligation therefore fall back to the declaration-order
        ;; :per-cursor-merge path (the same path build-pipeline picks for every
        ;; non-sorted card-one group, and only reachable here for the card-one,
        ;; non-anti, non-optional shape sorted-merge itself requires).
        fused-path (if (and (= fused-path :sorted-merge)
                            (or (cross-merge-eq? merge-eq-v merge-eq-tx)
                                ;; …and the same walk cannot separate two clauses
                                ;; that share an attribute — see
                                ;; `repeated-merge-attr?`.
                                (repeated-merge-attr? merge-attrs resolved-a)))
                     :per-cursor-merge
                     fused-path)

        ;; Build find-source projection
        merge-clauses (mapv :clause merge-ops)
        n-find (count find-vars)
        const-vals #?(:clj (object-array n-find) :cljs (make-array n-find))
        find-source (build-find-source-array find-vars consts clause merge-clauses n-find const-vals)

        merge-datoms #?(:clj (object-array n-merges) :cljs (make-array n-merges))
        ;; Probe-driven AVET optimization: when the probe-set is small relative
        ;; to the scan size and the probed field is the value position, use targeted
        ;; AVET seeks instead of scanning all datoms and filtering.
        use-probe-driven? #?(:clj (let [probe-field (int probe-datom-field)]
                                    (and probe-set
                                         resolved-a
                                         (or (= probe-field 0) (= probe-field 2)) ;; entity or value position
                                         ;; No array guard here any more: a ProbeSet hands the
                                         ;; seek its RAW values and the filter its content keys,
                                         ;; so both roles are served without either declining.

                                         ;; Value-position seeks read the AVET index, which only
                                         ;; contains :db/index / :db/unique attributes. For a
                                         ;; non-indexed attr the AVET slice is empty, so gate on
                                         ;; indexing? (matching scan-datoms' :seekable?) — otherwise
                                         ;; fall through to the db-index scan + probe-set filter.
                                         (if (= probe-field 2)
                                           (and (some? (:avet index-db)) (dbu/indexing? index-db resolved-a))
                                           true) ;; entity position always has EAVT
                                         ;; For a TEMPORAL scan the non-probe path materializes the
                                         ;; whole current+temporal history of the attribute — far
                                         ;; costlier than per-value seeks — so prefer probe-driven
                                         ;; whenever the probe set is smaller than the attribute, not
                                         ;; just below the seek break-even for cheap current-DB slices.
                                         (let [est (long (or scan-estimate (di/estimated-count (:index (dbi/-config index-db)) db-index)))]
                                           (and (pos? est)
                                                (if temporal
                                                  (< (long (probe-set-size probe-set)) est)
                                                  (< (* (long (probe-set-size probe-set)) (long probe-driven-threshold))
                                                     est))))))
                             :cljs false)
        ;; A forward merge cursor is only usable when the scan visits entities in
        ;; INCREASING `e`. A value-position probe-driven scan does not: it turns
        ;; the scan into a series of AVET seeks ordered by VALUE, so entities
        ;; arrive in value order — measured, an inverted fixture yielded 19900
        ;; before 19800 — and a forward cursor cannot seek back, so the merge
        ;; found nothing and the row was silently dropped. This is about the
        ;; SCAN, not about the merge: it hits ordinary non-optional merges too,
        ;; which is what an earlier fix here got wrong by gating on the merge.
        ;; THE INVARIANT EVERY MERGE CURSOR DEPENDS ON, named rather than
        ;; implied. A forward cursor can only ever move forward, so a merge may
        ;; use one exactly when the scan hands it entities in increasing `e`.
        ;; Cursor-enabled scans normally do — EAVT, fixed-attribute AEVT,
        ;; fixed-value AVET are all ordered by entity within their attribute —
        ;; but a VALUE-position probe turns the scan into a series of AVET seeks
        ;; ordered by VALUE, and then entities arrive in value order. Measured:
        ;; an inverted fixture yielded 19900 before 19800 and the merge silently
        ;; dropped the second row.
        ;;
        ;; It cannot be decided at plan time, which is why it lives here: the
        ;; probe-driven decision reads the RUNTIME size of the probe set against
        ;; the scan estimate.
        e-monotonic-scan? (not (and use-probe-driven?
                                    (== 2 (int probe-datom-field))))
        use-cursors? (and use-cursors? e-monotonic-scan?)
        ;; `execute-sorted-merge` is cursor-driven throughout and has no
        ;; lookup fallback, so when the scan is not monotonic it takes the
        ;; path build-pipeline already uses for every non-sorted card-one
        ;; group (and for groups carrying a cross-merge obligation).
        fused-path (if (and (= fused-path :sorted-merge) (not use-cursors?))
                     :per-cursor-merge
                     fused-path)
        slice (if use-probe-driven?
                (if temporal
                  ;; Temporal probe-driven: build concatenated temporal slices per probe value
                  #?(:clj
                     (let [pf (int probe-datom-field)
                           ;; index order — see probe-set-sorted-seek-array
                           sorted-vals (seq (probe-set-sorted-seek-array probe-set (== pf 0)))
                           result (java.util.ArrayList.)]
                       (doseq [v sorted-vals]
                         (let [[from to] (if (== pf 0)
                                           [(datom (long v) resolved-a nil tx0)
                                            (datom (long v) resolved-a nil txmax)]
                                           [(datom e0 resolved-a v tx0)
                                            (datom emax resolved-a v txmax)])
                               sub-slice (build-scan-slice db
                                                           ;; the index of the seek, not the planned one:
                                                           ;; under AVET an entity is no prefix, and each
                                                           ;; seek returned the whole attribute
                                                           (if (== pf 2) (:avet index-db) (:eavt index-db))
                                                           from to
                                                           (if (== pf 2) :avet :eavt)
                                                           temporal index-db resolved-a)]
                           (when sub-slice
                             (let [iter (.iterator ^Iterable sub-slice)]
                               (while (.hasNext iter)
                                 (.add result (.next iter)))))))
                       result)
                     :cljs nil)
                  ;; Non-temporal probe-driven. JVM-only fast path (ForwardCursor);
                  ;; never taken on cljs (use-probe-driven? is :cljs false above), so
                  ;; :cljs nil just keeps the dead branch compilable (no undeclared-var).
                  #?(:clj
                     (let [pf (int probe-datom-field)]
                       (probe-driven-iterable
                        (if (= pf 2) (:avet index-db) (:eavt index-db))
                        resolved-a probe-set pf))
                     :cljs nil))
                (if temporal
                  (build-scan-slice db db-index from-datom to-datom index
                                    temporal index-db resolved-a)
                  (di/-slice db-index from-datom to-datom index)))
        ;; The history merge walks the temporal tree with the same kind of cursor
        ;; and has no use for the scan's own order, so bring a scan in value
        ;; order into entity order instead of giving up the cursor.
        slice #?(:clj (if (and temporal-cursors (not use-cursors?))
                        (in-entity-order slice)
                        slice)
                 :cljs slice)
        ;; When probe-driven, filtering is baked into the seeks — nil out probe-set
        probe-set (if use-probe-driven? nil probe-set)
        ;; ... but the slice bounds are not: the seeks never see `from-datom` /
        ;; `to-datom`, so the inclusive pushed-down predicates those bounds would
        ;; have enforced are checked per datom; see `build-pushdown-filter`.
        strict-filter (if use-probe-driven?
                        (build-pushdown-filter pushdown-preds)
                        strict-filter)
        ;; Likewise the ground value or entity that the planned index would have
        ;; enforced by position: the seeks go through EAVT or AVET by the probed
        ;; field, whatever `index` is.
        ground-filter (if use-probe-driven?
                        (build-ground-filter clause nil)
                        ground-filter)
        max-n (int (or max-results -1))]

    (if temporal
      ;; Temporal dispatch: scan-only or general temporal merge
      (if (zero? n-merges)
        (execute-temporal-scan-only slice ground-filter strict-filter
                                    probe-set probe-datom-field
                                    collect-set collect-datom-field collect-merge-idx
                                    merge-datoms n-find find-source const-vals
                                    result-list max-n temporal-tx-filter scan-added-val cancel)
        (execute-temporal-merge db eavt-pss slice ground-filter strict-filter
                                probe-set probe-datom-field
                                collect-set collect-datom-field collect-merge-idx
                                merge-datoms n-find find-source const-vals
                                result-list max-n n-merges
                                (object-array [merge-attrs merge-v-ground merge-v-vals merge-anti
                                               merge-card-many merge-added-filter
                                               merge-eq-v merge-eq-tx
                                               merge-temporal-only merge-cursor-cache
                                               temporal-eavt-pss temporal-cursors
                                               temporal-type temporal-tx-filter
                                               scan-added-val origin-db
                                               merge-optional merge-defaults])
                                cancel))

      ;; Non-temporal dispatch via fused-path keyword
      (case fused-path
        :scan-only
        (execute-scan-only slice ground-filter strict-filter
                           probe-set probe-datom-field
                           collect-set collect-datom-field collect-merge-idx
                           merge-datoms n-find find-source const-vals
                           result-list max-n cancel)

        :card-many-merge
        (let [merge-cursors #?(:clj (when use-cursors?
                                      ;; no assert here: `use-cursors?` is already
                                      ;; `(and … e-monotonic-scan?)`, so one would be
                                      ;; unreachable. The invariant is enforced at
                                      ;; the binding, which is the only place that
                                      ;; can decide it.
                                      (let [cursors (object-array n-merges)]
                                        (dotimes [i n-merges]
                                          (aset cursors i
                                                (if (aget merge-v-ground i)
                                                  (.forwardCursor ^PersistentSortedSet eavt-pss)
                                                  (.forwardCursor ^PersistentSortedSet eavt-pss ^java.util.Comparator fast-cmp-ea))))
                                        cursors))
                               :cljs nil)
              merge-ctx (object-array [merge-attrs merge-v-ground merge-v-vals merge-anti
                                       merge-card-many merge-eq-v merge-eq-tx merge-cursors
                                       merge-optional merge-defaults])]
          (execute-card-many-merge db eavt-pss slice ground-filter strict-filter
                                   probe-set probe-datom-field
                                   collect-set collect-datom-field collect-merge-idx
                                   merge-datoms n-find find-source const-vals
                                   result-list max-n n-merges merge-ctx cancel))

        :sorted-merge
        #?(:clj
           (let [sorted-order (let [indexed (mapv (fn [i] [(aget merge-attrs i) i]) (range n-merges))
                                    sorted (sort-by first compare indexed)]
                                (int-array (mapv second sorted)))
                 sorted-attrs-long (when attr-refs?
                                     (let [arr (long-array n-merges)]
                                       (dotimes [si n-merges]
                                         (aset arr si (long (aget merge-attrs (aget sorted-order si)))))
                                       arr))
                 sorted-attrs-obj (when (not attr-refs?)
                                    (let [arr (object-array n-merges)]
                                      (dotimes [si n-merges]
                                        (aset arr si (aget merge-attrs (aget sorted-order si))))
                                      arr))
                 sorted-cursor (.forwardCursor ^PersistentSortedSet eavt-pss ^java.util.Comparator fast-cmp-ea)]
             (execute-sorted-merge slice ground-filter strict-filter
                                   probe-set probe-datom-field
                                   collect-set collect-datom-field collect-merge-idx
                                   merge-datoms n-find find-source const-vals
                                   result-list max-n n-merges attr-refs?
                                   (object-array [sorted-cursor sorted-order
                                                  sorted-attrs-long sorted-attrs-obj
                                                  merge-v-ground merge-v-vals
                                                  merge-eq-v merge-eq-tx])
                                   cancel))
           :cljs nil)

        :per-cursor-merge
        (let [merge-cursors #?(:clj (when use-cursors?
                                      ;; no assert here: `use-cursors?` is already
                                      ;; `(and … e-monotonic-scan?)`, so one would be
                                      ;; unreachable. The invariant is enforced at
                                      ;; the binding, which is the only place that
                                      ;; can decide it.
                                      (let [cursors (object-array n-merges)]
                                        (dotimes [i n-merges]
                                          (aset cursors i
                                                (if (aget merge-v-ground i)
                                                  (.forwardCursor ^PersistentSortedSet eavt-pss)
                                                  (.forwardCursor ^PersistentSortedSet eavt-pss ^java.util.Comparator fast-cmp-ea))))
                                        cursors))
                               :cljs nil)]
          (execute-per-cursor-merge eavt-pss slice ground-filter strict-filter
                                    probe-set probe-datom-field
                                    collect-set collect-datom-field collect-merge-idx
                                    merge-datoms n-find find-source const-vals
                                    result-list max-n n-merges
                                    (object-array [merge-attrs merge-v-ground merge-v-vals merge-anti merge-cursors
                                                   merge-eq-v merge-eq-tx
                                                   merge-optional merge-defaults])
                                    cancel))))

    result-list))

;; Direct-to-output execution (main fast path)

(defn- entity-group-scan-op
  "Extract the scan-op from a plan op (entity-group or plain pattern-scan)."
  [op]
  (if (= :entity-group (:op op))
    (:scan-op op)
    op))

(defn- entity-group-merge-ops
  "Extract merge-ops from a plan op (entity-group or plain pattern-scan)."
  [op]
  (if (= :entity-group (:op op))
    (:merge-ops op)
    []))

(defn- find-probe-info
  "For a consumer entity-group, determine which datom field of its scan-op
   corresponds to the shared probe variable, and which merge-op index (if any)
   in the producer group produces it."
  [consumer-op producer-op probe-vars]
  (when (seq probe-vars)
    (let [probe-var (first probe-vars) ;; For now: single probe var
          ;; Where is probe-var in consumer's scan clause?
          consumer-clause (:clause (entity-group-scan-op consumer-op))
          consumer-scan-field (some (fn [[i x]]
                                      (when (= x probe-var) i))
                                    (map-indexed vector consumer-clause))
          ;; Where is probe-var produced in the producer?
          ;; Check producer's scan clause first, then merge clauses
          producer-scan-clause (:clause (entity-group-scan-op producer-op))
          producer-merge-clauses (mapv :clause (entity-group-merge-ops producer-op))
          producer-source
          (or (some (fn [[i x]]
                      (when (= x probe-var)
                        {:merge-idx -1 :datom-field i}))
                    (map-indexed vector producer-scan-clause))
              (some (fn [[mi mc]]
                      (some (fn [[i x]]
                              (when (= x probe-var)
                                {:merge-idx mi :datom-field i}))
                            (map-indexed vector mc)))
                    (map-indexed vector producer-merge-clauses)))]
      (when (and consumer-scan-field producer-source)
        {:probe-var probe-var
         :consumer-scan-field consumer-scan-field
         :producer-merge-idx (:merge-idx producer-source)
         :producer-datom-field (:datom-field producer-source)}))))

(defn- group-provides-var?
  "Check if a group's scan+merge clauses contain the given variable."
  [group-op var-sym]
  (let [scan-clause (:clause (entity-group-scan-op group-op))
        merge-clauses (mapv :clause (entity-group-merge-ops group-op))]
    (or (some #{var-sym} scan-clause)
        (some (fn [mc] (some #{var-sym} mc)) merge-clauses))))

(declare sub-plan-bound-vars)

(defn- op-bound-vars
  "Vars one sub-plan op binds. A disjunction binds only what EVERY branch
   binds — a var only some branch produces is not guaranteed at all.
   Deliberately conservative: an op shape not listed contributes nothing, so
   the plan falls back to the Relation engine rather than anti-joining on a var
   the sub-plan may never produce. `:not`/`:not-join` bind nothing by
   definition; the rule ops are opaque to the fused probe."
  [op]
  (case (:op op)
    (:entity-group :pattern-scan)
    ;; An OPTIONAL scan (a fused `get-else`) does not BIND its entity var — it
    ;; needs one bound to look up, and emits the default on a miss. Counting it
    ;; as bound let a negation whose body is a `get-else` over the join var take
    ;; the fused path, where the sub-plan has no relations and the entity is
    ;; unbound: "Cannot resolve any more clauses".
    (if (or (:optional? op) (some :optional? (:merge-ops op)))
      (remove #{(first (:clause op))} (:vars op))
      (:vars op))
    (:function :external-engine) (filter analyze/free-var?
                                         (analyze/extract-vars (:binding op)))
    (:or :or-join) (let [branch-vars (map sub-plan-bound-vars (:branches op))]
                     (if (seq branch-vars)
                       (reduce clojure.set/intersection branch-vars)
                       #{}))
    nil))

(defn- sub-plan-bound-vars
  "Vars a NOT-JOIN's sub-plan binds on its own. Omitting the disjunction ops
   here cost a measured ~3x on negated disjunctions and negated rules (a rule
   lowers to an `:or`), because those plans lost the fused path entirely."
  [sub-plan]
  (into #{} (mapcat op-bound-vars) (:ops sub-plan)))

(defn- sub-plan-runs-unseeded?
  "Can `sub-plan` execute in its PLANNED ORDER with no outer relations?

   A negation's sub-plan is planned believing the outer join vars are bound —
   true on the Relation path, where `negation-input` seeds it with them — so
   a cheap op reading one may be ordered first. The fused path runs the same
   ops unseeded, and there that op finds its input unbound: `(not-join [?e]
   (r ?e ?f) [(identity ?e) ?f])` raised \"Cannot resolve any more clauses\"
   where the identity was ordered ahead of the rule call that binds `?e`.
   Join-var COVERAGE (checked by the caller) is not enough; the ORDER has to
   bind each input before it is read.

   Readiness follows `plan/op-cost`, except for a recursive rule, whose
   required vars are an ordering hint only — it computes its own relation and
   is correct as a pure producer."
  [sub-plan consts]
  (loop [ops (seq (:ops sub-plan))
         bound (into #{} (keys consts))]
    (if-let [op (first ops)]
      (let [[required policy] (plan/op-required-vars op)
            ready? (or (and (= :recursive-rule (:op op)) (empty? (:required-rule-vars op)))
                       (case policy
                         :none true
                         :all  (every? #(contains? bound %) required)
                         :any  (some #(contains? bound %) required)
                         false))]
        (when ready?
          (recur (next ops) (into bound (plan/branch-produced-vars {:ops [op]})))))
      true)))

(defn direct-index?
  "The fused executor uses native PSS point lookups and forward cursors."
  [index-db]
  (pss-instance? (:eavt index-db)))

(defn can-direct-fuse?
  "Check if a plan can use the direct-to-HashSet execution path.
   Public: query/explain mirrors the execution dispatch with it.
   Delegates structural checks (op types, post-op eligibility, source exclusion)
   to plan/structurally-fusable?, then adds runtime-specific checks:
   - ALL find-vars resolvable from groups, function outputs, or consts
   - Multi-group: probe vars in consumer scan, find-vars from consumer group"
  [plan find-vars consts]
  (let [ops (:ops plan)
        groups (filterv #(#{:entity-group :pattern-scan} (:op %)) ops)]
    (and ;; Structural eligibility (shared with plan-time pre-check)
     (plan/structurally-fusable? ops)
         ;; EVERY group must produce a column. A fully ground group — every
         ;; position a constant, typically after the :in fold — is a pure
         ;; existence test, and the fused scan emits one tuple per emitted var,
         ;; so with no vars it emits nothing whether or not the datoms exist.
         ;; That reads as "no solution" and silently empties the result. Testing
         ;; the UNION over all groups was not enough: one ground group beside a
         ;; column-producing one still annihilated the answer. The Relation
         ;; engine models the satisfied case as one empty tuple; leave these to it.
     (every? #(seq (:vars %)) groups)
         ;; Find-var coverage: groups + function outputs + consts
     (let [group-vars (into #{} (mapcat :vars) groups)
           fn-ops (filterv #(= :function (:op %)) ops)
           ;; Output vars come from the binding form ONLY. (:vars op) minus
           ;; input args would also count vars merely MENTIONED in an arg —
           ;; e.g. the lexically-scoped ?p inside a nested subquery literal
           ;; [(q [:find ?p …] $) ?v] — wrongly satisfying find-var coverage
           ;; for a var this plan never binds.
           fn-output-vars (into #{} (mapcat (fn [op]
                                              (filter analyze/free-var?
                                                      (analyze/extract-vars (:binding op)))))
                                fn-ops)
           all-available-vars (into group-vars fn-output-vars)]
       (every? #(or (and consts (contains? consts %))
                    (contains? all-available-vars %))
               find-vars))
         ;; NOT-JOIN join-var coverage, both sides of the anti-join (#901).
         ;; OUTER: post-filter-not-joins probes each join var out of the wide
         ;; tuple (group vars) or the const map; a var bound anywhere else —
         ;; a function output, applied only AFTER the anti-join — has no slot.
         ;; INNER: the sub-plan runs with NO outer bindings ({:rels [] …}), so
         ;; it must bind every join var itself. One it merely READS (a body
         ;; predicate over an outer var) comes back unbound, the negation
         ;; relation ends up empty, and the anti-join silently excludes
         ;; nothing. A const join var satisfies both sides: its value is
         ;; folded into the sub-plan's clauses, which is why it legitimately
         ;; drops out of the exclusion key.
     (let [group-vars (into #{} (mapcat :vars) groups)]
       (every? (fn [op]
                 (or (not= :not-join (:op op))
                     (let [inner (sub-plan-bound-vars (:sub-plan op))]
                       (and (every? #(or (and consts (contains? consts %))
                                         (and (contains? group-vars %)
                                              (contains? inner %)))
                                    (:join-vars op))
                            (sub-plan-runs-unseeded? (:sub-plan op) consts)))))
               ops))
         ;; A group that is BOTH a consumer and a producer is not executable on
         ;; this path. The multi-group loop below is a two-way `cond`: a group
         ;; with join-info runs the consumer branch, which writes its tuples and
         ;; recurs WITHOUT publishing probe-sets/probe-maps for its own
         ;; downstream consumers -- only the producer (`:else`) branch does that.
         ;; The downstream consumer then finds no probe-set, `(when (and pinfo
         ;; probe-set) ...)` skips its scan entirely, and the middle group's
         ;; unfiltered tuples stand as the answer. Concretely
         ;;   [?ea :n ?a] [?eb :n ?b] [?d :m ?ea] [?d :m ?eb]
         ;; plans as SCAN[?ea] -> GROUP(?d){scan ?ea, merge ?eb} -> SCAN[?eb]
         ;; (dp-order-groups only extends via CONNECTED groups, and the two
         ;; 1-row name scans share no var, so one must follow the group) and
         ;; returned the fan-out of ?ea instead of the intersection. The
         ;; Relation engine joins the trailing scan correctly; leave chains to it.
     (let [producer-idxs (into #{} (map :producer-idx) (vals (:group-joins plan)))]
       (not-any? #(contains? producer-idxs %) (keys (:group-joins plan))))
         ;; Multi-group: probe vars resolvable; find-vars from any group or consts
     (every? (fn [[gi {:keys [producer-idx probe-vars]}]]
               (let [consumer-g (nth groups gi)
                     producer-g (nth groups producer-idx)]
                 (and (some? (find-probe-info consumer-g producer-g probe-vars))
                      ;; Find-vars must be resolvable from consumer, producer, or consts
                      (every? #(or (and consts (contains? consts %))
                                   (group-provides-var? consumer-g %)
                                   (group-provides-var? producer-g %))
                              find-vars))))
             (:group-joins plan))
         ;; EVERY implied cross-group equality must actually be enforced.
     (plan/all-group-equalities-enforced? groups (:group-joins plan)))))

;; ---------------------------------------------------------------------------
;; Post-processing on fused result tuples
;;
;; When the plan has predicates or functions whose vars are all provided by
;; groups, we emit wide tuples (all group vars), post-process in-place on the
;; ArrayList, then project down to find-vars. This avoids the Relation engine.

;; CLJS can't use requiring-resolve due to circular deps with datahike.query.
;; Instead, datahike.query registers its built-ins here at load time.
#?(:cljs (defonce ^:private registered-built-ins (atom nil)))
#?(:cljs (defonce ^:private registered-clj-core-built-ins (atom nil)))

#?(:cljs
   (defn register-built-ins!
     "Called by datahike.query at load time to register built-in predicates/functions."
     [bi cci]
     (reset! registered-built-ins bi)
     (reset! registered-clj-core-built-ins cci)))

(defn- resolve-pred-fn
  "Resolve a predicate or function symbol to a callable.
   Handles the query built-ins and whatever `datahike.query.resolve/*symbol-resolver*`
   knows: any loaded var when embedded, the curated safe functions only
   under the server."
  [f]
  (or (get #?(:clj @(requiring-resolve 'datahike.query/built-ins)
              :cljs @registered-built-ins) f)
      (qr/*symbol-resolver* f)))

(defn- resolve-pred-fns
  "Resolve all predicate/function symbols up front, failing fast for unknowns.
   Returns a vector of resolved callables parallel to the input ops."
  [ops]
  (mapv (fn [op]
          (let [f (resolve-pred-fn (:fn-sym op))]
            (when-not f
              ;; An AGGREGATE here is a SQL habit, not a typo, and
              ;; "Unknown predicate/function 'sum" sends the reader
              ;; looking for a missing require. :where binds values row
              ;; by row; an aggregate has no value until the rows are
              ;; grouped, so it belongs in :find.
              (let [sym (:fn-sym op)
                    ;; `qr/aggregate-names`, not the aggregate MAP: in
                    ;; ClojureScript `datahike.query` requires this
                    ;; namespace, so reaching back for the map would be
                    ;; circular and the message would be JVM-only.
                    agg? (contains? qr/aggregate-names sym)]
                (throw (ex-info (if agg?
                                  (str "'" sym "' is an aggregate: aggregates go "
                                       "in :find, not :where -- e.g. "
                                       "[:find (" sym " ?x) :with ?e :where ...]")
                                  (str "Unknown predicate/function '" sym
                                       " in " (:clause op)))
                                (cond-> {:error :query/where
                                         :form (:clause op)
                                         :var sym}
                                  agg? (assoc :aggregate sym))))))
            f))
        ops))

(defn- optional-lookup-clause [op source]
  (let [[e attr v] (:clause op)
        default (:default-value op)
        ;; Logical planning unwraps quoted defaults. The function evaluator
        ;; expects list literals in their original quoted form.
        arg (if (seq? default) (list 'quote default) default)]
    [(list 'get-else (or source '$) e attr arg) v]))

(defn- bind-by-fn-strict
  "Delegate a function clause to the legacy engine's bind-by-fn, raising when
   it returns nil.

   nil is bind-by-fn's retry-later signal: the legacy interpreter's main loop
   (tools/resolve-clauses) re-queues the clause and raises \"Cannot resolve
   any more clauses\" once no clause can make progress. The planner executes
   its plan in a single linear pass with no retry queue, so a nil here means
   the clause's input vars are unbound and can never become bound — the query
   is unresolvable. Continuing instead of raising has produced two distinct
   silent-wrong-results bugs: #814's `(or next-ctx ctx)` guard silently
   DROPPED the clause, and #815's removal of that guard (on the false premise
   that ordering guarantees runnability — order-plan-ops' fallback branches
   emit unrunnable ops by design) let nil WIPE the whole context. Raising the
   same error as the base engine keeps the two engines in agreement on
   unresolvable queries and turns any future ordering bug into a loud error
   instead of wrong data."
  [ctx clause]
  (or (#?(:clj legacy/bind-by-fn :cljs (rel/get-legacy-fn :bind-by-fn)) ctx clause)
      (log/raise "Cannot resolve any more clauses"
                 {:error :query/where :clauses [clause]})))

(defn- post-filter-preds
  "Filter result-list in-place by evaluating predicate ops.
   var-index maps var-sym → position in the wide tuple Object[].
   Removes tuples that don't satisfy all predicates.
   Exception handling matches the Relation engine (filter-by-pred):
   only ClassCastException and IllegalArgumentException are caught."
  [result-list pred-ops var-index context]
  (let [calls (mapv #(rel/tuple-call context var-index %1 (:args %2)) (resolve-pred-fns pred-ops) pred-ops)
        n (result-list-size result-list)]
    (loop [read-i (int 0)
           write-i (int 0)]
      (if (< read-i n)
        (let [^objects tuple (result-list-get result-list read-i)
              pass? (loop [pi 0]
                      (if (>= pi (count pred-ops))
                        true
                        (let [call (nth calls pi)]
                          (if (try (call tuple)
                                   #?(:clj (catch ClassCastException _ false))
                                   #?(:clj (catch IllegalArgumentException _ false)
                                      :cljs (catch :default e
                                              (rel/predicate-failure (:fn-sym (nth pred-ops pi)) e))))
                            (recur (inc pi))
                            false))))]
          (if pass?
            (do (when (not= read-i write-i)
                  (result-list-set result-list write-i tuple))
                (recur (unchecked-inc-int read-i) (unchecked-inc-int write-i)))
            (recur (unchecked-inc-int read-i) write-i)))
        ;; Trim removed entries
        (when (< write-i n)
          (result-list-trim result-list write-i))))))

(defn- post-filter-not-joins
  "Apply NOT-JOIN anti-probe filtering on result-list.
   For each NOT-JOIN op, executes its sub-plan to get exclusion values,
   builds a HashSet of join-var tuples, and removes matching result tuples.

   A join var supplied as a scalar :in binding needs no handling here: the fold
   plants its VALUE in the sub-plan's body clauses, so the var is absent from
   the negation relation and drops out of the exclusion key below — the key
   degenerates to the remaining join vars, which is exactly right.

   `outer-ctx` carries the query's non-relational context. The sub-plan runs
   with no relations, but MUST keep the source bindings and the cancel flag: a
   `$2`-prefixed pattern in the negation resolved against the default db
   instead (logging :datahike/source-not-found) and silently excluded the wrong
   rows, a `get-else` over a foreign source raised outright, and a long
   negation scan ignored cancellation."
  [result-list not-join-ops var-index db outer-ctx]
  (doseq [nj-op not-join-ops]
    (let [join-vars (:join-vars nj-op)
          sub-plan (:sub-plan nj-op)
          ;; Execute the NOT-JOIN's sub-plan via the Relation engine
          neg-ctx (execute-plan sub-plan (rel/sub-context outer-ctx []) db)
          neg-rel (when (and neg-ctx (seq (:rels neg-ctx)))
                    (reduce rel/hash-join (:rels neg-ctx)))]
      (when (and neg-rel (pos? (count (:tuples neg-rel))))
        ;; Build exclusion set from the negation result
        (let [neg-attrs (:attrs neg-rel)
              ;; Only join vars the negation actually binds constrain the
              ;; anti-join. One the sub-plan never binds is vacuously agreed
              ;; on; keying on it would read nil out of every negation tuple
              ;; and match nothing.
              jv-vec (filterv #(contains? neg-attrs %) join-vars)
              n-jv (count jv-vec)
              ;; `probe-key` per component, for the same reason every other join
              ;; key needs it: an array value hashes by IDENTITY, so a negated
              ;; relation holding an equal-content array excluded nothing and
              ;; `(not-join [?v] …)` kept the row the base engine drops.
              neg-key (fn [tuple]
                        (if (= 1 n-jv)
                          (probe-key (get tuple (get neg-attrs (first jv-vec))))
                          (mapv #(probe-key (get tuple (get neg-attrs %))) jv-vec)))
              ;; Exclusion set. JVM keeps the fast java.util.HashSet (value equality
              ;; via .equals/.hashCode, incl. vector keys); cljs uses a Clojure set —
              ;; js/Set would key vectors by REFERENCE and never match (and HashSet is
              ;; undeclared there). Correct on both; cljs is the acceptable slower side.
              excl-set #?(:clj (let [^java.util.HashSet hs (java.util.HashSet.)]
                                 (doseq [tuple (:tuples neg-rel)] (.add hs (neg-key tuple)))
                                 hs)
                          :cljs (persistent!
                                 (reduce (fn [s tuple] (conj! s (neg-key tuple)))
                                         (transient #{}) (:tuples neg-rel))))]
          ;; Filter result-list: remove tuples whose join-var values are in the exclusion set
          (let [jv-getters (mapv (fn [v]
                                   ;; Every surviving join var HAS a column: a const
                                   ;; one was folded into the sub-plan's body, so it
                                   ;; is absent from neg-attrs and `jv-vec` already
                                   ;; dropped it above. Raise rather than invent a
                                   ;; value — a silent fallback here is how #901
                                   ;; produced a wrong answer in the first place.
                                   (let [idx (int (or (get var-index v)
                                                      (log/raise
                                                       "NOT-JOIN join variable has no column: " v
                                                       {:error :query/where
                                                        :var v
                                                        :clause (:clause nj-op)})))]
                                     (fn [^objects tuple] (aget tuple idx))))
                                 jv-vec)
                n (result-list-size result-list)]
            (loop [read-i (int 0) write-i (int 0)]
              (if (< read-i n)
                (let [^objects tuple (result-list-get result-list read-i)
                      ;; keyed exactly as `neg-key` keys the exclusion set
                      probe (if (= 1 n-jv)
                              (probe-key ((first jv-getters) tuple))
                              (mapv #(probe-key (% tuple)) jv-getters))
                      excluded? #?(:clj (.contains ^java.util.HashSet excl-set probe)
                                   :cljs (contains? excl-set probe))]
                  (if excluded?
                    (recur (unchecked-inc-int read-i) write-i)
                    (do (when (not= read-i write-i)
                          (result-list-set result-list write-i tuple))
                        (recur (unchecked-inc-int read-i) (unchecked-inc-int write-i)))))
                (when (< write-i n)
                  (result-list-trim result-list write-i))))))))))

(defn- post-apply-fns
  "Extend tuples in result-list by evaluating function ops.
   For new vars: adds columns to each tuple.
   For already-bound vars: acts as a filter (keeps tuple only when function result = existing value).
   Returns updated var-index with new var positions.
   `consts` matters as much as `var-index`: a variable bound by a scalar `:in`
   has NO tuple column, so without it an output written into such a variable
   was never checked and the clause silently bound instead of constraining —
   `[?e :name ?n] [(upper-case ?n) ?n]` with `?n` supplied as \"alice\" answered
   with the row instead of excluding it.

   No exception catching — matches the Relation engine (bind-by-fn) which lets
   exceptions propagate and only treats nil return as tuple filter."
  [result-list fn-ops var-index consts context]
  (let [resolved (resolve-pred-fns fn-ops)]
    (reduce
     (fn [vi [fn-op f]]
       (let [call (rel/tuple-call context vi f (:args fn-op))
             ;; post-op-direct-eligible? admits only scalar function outputs.
             ;; Resolve the column and any :in obligation once per operation.
             out (:binding fn-op)
             variable? (analyze/free-var? out)
             existing (when variable? (get vi out))
             constrained? (and variable? (contains? consts out))
             expected (when constrained? (get consts out))
             append? (and variable? (nil? existing))
             column (count vi)
             new-vi (if append? (assoc vi out column) vi)
             new-len (count new-vi)
             n (result-list-size result-list)]
         (loop [read-i (int 0)
                write-i (int 0)]
           (if (< read-i n)
             (let [^objects tuple (result-list-get result-list read-i)
                   val (call tuple)]
               (if (some? val)
                 ;; Match with the same array-aware equality as a merge.
                 (if (and (or (nil? existing) (val-eq? val (aget tuple (int existing))))
                          (or (not constrained?) (val-eq? val expected)))
                   (let [old-len (alength tuple)
                         ^objects new-tuple
                         (if (> new-len old-len)
                           (let [t #?(:clj (object-array new-len) :cljs (make-array new-len))]
                             #?(:clj  (System/arraycopy tuple 0 t 0 old-len)
                                :cljs (dotimes [j old-len] (aset t j (aget tuple j))))
                             t)
                           tuple)]
                     (when append? (aset new-tuple column val))
                     (result-list-set result-list write-i new-tuple)
                     (recur (unchecked-inc-int read-i) (unchecked-inc-int write-i)))
                   ;; Already-bound var mismatch — filter out tuple
                   (recur (unchecked-inc-int read-i) write-i))
                 ;; Function returned nil — skip tuple
                 (recur (unchecked-inc-int read-i) write-i)))
             ;; Trim removed entries
             (when (< write-i n)
               (result-list-trim result-list write-i))))
         new-vi))
     var-index (map vector fn-ops resolved))))

(defn- project-tuples
  "Project wide tuples down to find-vars only.
   Modifies result-list in-place, replacing each tuple with a narrower one."
  [result-list find-vars var-index consts]
  (let [n-find (count find-vars)
        ;; Build projection: for each find-var, its index in the wide tuple (or nil if const)
        proj (mapv (fn [fv] (if (and consts (contains? consts fv))
                              [:const (get consts fv)]
                              [:var (get var-index fv)]))
                   find-vars)
        n (result-list-size result-list)]
    (dotimes [i n]
      (let [^objects wide (result-list-get result-list i)
            ^objects narrow #?(:clj (object-array n-find) :cljs (make-array n-find))]
        (dotimes [fi n-find]
          (let [[kind v] (nth proj fi)]
            (aset narrow fi (if (= kind :const) v (aget wide (int v))))))
        (result-list-set result-list i narrow)))))

;; ---------------------------------------------------------------------------
;; Single-pass EAVT scan (prototype for max throughput)
;;
;; Instead of scan+seekGE merges, iterate ALL datoms in EAVT once.
;; Entity datoms are contiguous in EAVT. For each entity, collect values
;; for target attributes. If all required attributes present, emit tuple.
;; Zero comparator dispatch — just raw field access + long comparison.

(defn- apply-attached-preds
  "Apply a group's attached predicates in-place on the result-list.
   The group emitted wide tuples (all group-vars). This filters by the predicates,
   then projects down to target-vars."
  [result-list attached-preds group-vars target-vars consts context]
  (let [var-index (into {} (map-indexed (fn [i v] [v i])) group-vars)]
    (post-filter-preds result-list attached-preds var-index context)
    (when (not= group-vars target-vars)
      (project-tuples result-list target-vars var-index consts))))

(defn- group-emit-vars
  "Determine what vars a group should emit. If the group has attached-preds,
   emit all group vars (wide tuples) so predicates can reference any var.
   Otherwise emit the caller's target vars."
  [group target-vars]
  (if (seq (:attached-preds group))
    (vec (or (:output-vars group) (:vars group)))
    target-vars))

;; ---------------------------------------------------------------------------
;; Prepared-plan rebinding: plans are cached value-free (scalar :in vars stay
;; symbols in the clauses so one plan serves every parameter value). The fused
;; executors, however, derive all grounding from the clause literals
;; (compute-slice-bounds, build-common-merge-arrays, merge-eq-slots). These
;; helpers substitute the per-call constants into a copy of the plan's op
;; clauses so the cached plan can take the direct path.

(defn- subst-slot [consts x]
  (if (and (symbol? x) (analyze/free-var? x) (contains? consts x))
    (get consts x)
    x))

(defn- subst-clause
  "Substitute consts into a clause vector. The first element of a fn/pred
   clause is a seq (the call form) — substitute inside it, preserving seq-ness."
  [consts clause]
  (mapv (fn [el]
          (if (seq? el)
            (apply list (map #(subst-slot consts %) el))
            (subst-slot consts el)))
        clause))

(defn- upgrade-scan-index
  "After substitution a scan whose value slot became ground on an AVET-covered
   attr should point-seek AVET instead of walking the whole attr on AEVT —
   the index the planner would have chosen had the value been inline."
  [op]
  (let [{:keys [clause index]} op
        [e _ v] clause]
    (if (and (= index :aevt)
             (symbol? e) (analyze/free-var? e)
             (some? v) (not (symbol? v))
             (:indexed? (:schema-info op)))
      (assoc op :index :avet)
      op)))

(defn- bind-pattern-op
  "`patterns?` false leaves the pattern clause alone and binds only the pushdown
   bounds — see `bind-plan-consts`."
  [consts op scan? patterns?]
  (let [bind-pushdown
        (fn [pred]
          (cond-> (update pred :const-val #(subst-slot consts %))
            (:pred-clause pred)
            (update :pred-clause #(subst-clause consts %))))
        op (cond-> op
             (and patterns? (:clause op))
             (assoc :clause (subst-clause consts (:clause op)))

             (seq (:pushdown-preds op))
             (update :pushdown-preds
                     #(mapv bind-pushdown %)))]
    (if (and scan? patterns?) (upgrade-scan-index op) op)))

(defn bind-plan-consts
  "Rebind a cached value-free plan with per-call constants: substitute `consts`
   into every op clause (scan, merges, predicates, functions, pipeline steps),
   upgrading scans whose value slot became ground to AVET where covered.
   Returns the rebound plan, or nil when the plan contains ops the rebinding
   cannot reach soundly (not-join sub-plans, a function whose output var is
   itself a const, a const landing in an e/tx slot as a non-number) — callers
   fall back to the relation path.

   `{:patterns? false}` is for a caller that KEEPS the input relations in its
   context (the relation fallback): there the pattern clauses stay in variable
   form and only what cannot read a relation is bound — pushdown bounds, which
   reach an index comparator, and predicate/function arguments.

   A variable in a pattern is not a loss there, it is the information the
   executor runs on. `execute-fused-scan-rel` finds a bound value through the
   VARIABLE in the clause (`pattern-probe-set`) and from it both seeks the index
   and prices the pattern when it re-chooses the group's driver
   (`parameterize-entity-group`). Substituting the value turned the pattern into
   a literal the scorer cannot see, so it fell back to the cached plan's
   value-free estimate — the whole attribute — and any pattern that still had a
   variable looked cheaper. Measured on 300k entities, `:in $ ?name ?group
   [?kind ...]`: the name scan (15 rows) was substituted, priced at 300,000 and
   displaced by the two-kind probe (100,000 rows): 63 ms a query in prepared
   mode against 0.2 ms with the variables kept."
  ([plan consts] (bind-plan-consts plan consts nil))
  ([plan consts {:keys [patterns?] :or {patterns? true}}]
   (let [sound? (volatile! true)
         ;; With the patterns left alone the caller's context still holds every
         ;; input relation, so nothing here can be out of reach: an op this
         ;; function cannot rewrite (a not-join sub-plan, a function writing
         ;; into an input var) simply reads the relation, as it always did. The
         ;; rebinding is then TOTAL — it must be, because the pushdown bounds it
         ;; fills in have no other source: a plan handed back unbound keeps the
         ;; input's SYMBOL as an index bound and answers nothing
         ;; (`[?e :age ?v] [(< ?v ?in)] (not-join [?e] …)` returned #{}).
         total? (not patterns?)
         unsound! (fn [] (when-not total? (vreset! sound? false)))
         pattern-ok? (fn [clause]
                      ;; e and tx slots must stay symbols or entity ids —
                      ;; idents / lookup-refs are resolved on the relation path
                      ;; only. An entity id is an integer: the seek coerces any
                      ;; number to a long, so `1.0` or `1.50M` found entity 1
                      ;; where the relation path (and Datomic) match nothing.
                       (let [e (get clause 0) tx (get clause 3)
                             eid? (fn [x]
                                    (and (integer? x)
                                         ;; a BigInt past a long overflowed in the seek
                                         #?(:clj (<= Long/MIN_VALUE x Long/MAX_VALUE)
                                            :cljs true)))]
                         (and (or (symbol? e) (nil? e) (eid? e))
                              (or (symbol? tx) (nil? tx) (eid? tx)))))
         ;; A cached plan chose its scan for the attribute it saw. A variable
         ;; attribute is planned as a scan over every attribute, and writing a
         ;; value into the clause afterwards does not re-plan it: `[?e ?a ?v]`
         ;; with `?a` bound by a one-row `[?a ...]` returned every attribute
         ;; of ?e. A scalar attribute input is folded before planning (see
         ;; resolve-ins); any other leaves this binding to the relation path.
         attr-bound? (fn [op]
                       (let [a (get (:clause op) 1)]
                         (and (symbol? a) (contains? consts a))))
         ;; A merge checks the transaction of the datom it finds only while
         ;; the tx slot is a variable; written in as a value, it was dropped:
         ;; `[?e :uid "u0"] [?e :nick ?v ?t]` with ?t from :in returned the
         ;; nick whatever ?t was.
         tx-bound? (fn [op]
                     (let [tx (get (:clause op) 3)]
                       (and (symbol? tx) (contains? consts tx))))
         bind-attached
         (fn [preds]
           (mapv #(assoc % :clause (subst-clause consts (:clause %))
                         :args (map (fn [a] (subst-slot consts a)) (:args %)))
                 preds))
         bind-op
         (fn bind-op [op]
           (case (:op op)
             :entity-group
             (let [_ (when (or (attr-bound? (:scan-op op))
                               (some attr-bound? (:merge-ops op))
                               (some tx-bound? (:merge-ops op)))
                       (unsound!))
                   scan-op' (bind-pattern-op consts (:scan-op op) true patterns?)
                   merge-ops' (mapv #(bind-pattern-op consts % false patterns?) (:merge-ops op))
                   preds' (bind-attached (:attached-preds op))
                   pipeline (:pipeline op)
                   steps' (when pipeline
                            (mapv (fn [step]
                                    (cond-> (bind-pattern-op consts step false patterns?)
                                      (:index step)
                                      (assoc :index (:index scan-op'))))
                                  (:steps pipeline)))]
               (when-not (and (pattern-ok? (:clause scan-op'))
                              (every? #(pattern-ok? (:clause %)) merge-ops'))
                 (unsound!))
               (cond-> (assoc op :scan-op scan-op' :merge-ops merge-ops' :attached-preds preds')
                 pipeline (assoc :pipeline (assoc pipeline :steps steps'))))

             :pattern-scan
             (let [op' (bind-pattern-op consts op true patterns?)]
               (when (or (attr-bound? op) (not (pattern-ok? (:clause op')))) (unsound!))
               ;; a standalone scan carries attached predicates too
               (cond-> op'
                 (seq (:attached-preds op))
                 (assoc :attached-preds (bind-attached (:attached-preds op)))))

             :predicate
             (assoc op :clause (subst-clause consts (:clause op))
                    :args (map #(subst-slot consts %) (:args op)))

             :function
             (let [binding-vars (filter analyze/free-var? (analyze/extract-vars (:binding op)))]
               (if (some #(contains? consts %) binding-vars)
                 ;; the output unifies with an input: only the relation can do that
                 (do (unsound!) op)
                 (assoc op :clause (subst-clause consts (:clause op))
                        :args (map #(subst-slot consts %) (:args op)))))

             :not-join
             (do (unsound!) op)

             ;; A recursive rule decides at EXECUTION whether it can run demand-
             ;; driven: it needs a ground call argument to seed the magic set
             ;; (`compute-magic-info`). An input left as a variable there made
             ;; `(reaches ?start ?b)` compute the whole closure and filter it
             ;; afterwards — quadratic, and out of memory on a 4000-node graph.
             :recursive-rule
             (assoc op :call-args (mapv #(subst-slot consts %) (:call-args op)))

             op))
         ops' (mapv bind-op (:ops plan))]
     (when @sound?
       (assoc plan :ops ops')))))

(defn single-tuple-rel-consts
  "When every rel binds exactly one tuple (scalar/tuple :in bindings kept as
   rels to keep plan-cache keys value-free), return their bindings as a
   var→value const map; nil when any rel is not single-tuple or binds nil
   (nil can't round-trip through contains?-based const checks soundly for
   clause grounding)."
  [rels]
  (reduce
   (fn [m rel]
     (let [tuples (:tuples rel)
           n #?(:clj (if (instance? java.util.Collection tuples)
                       (.size ^java.util.Collection tuples)
                       (count tuples))
                :cljs (count tuples))]
       (if (not= 1 n)
         (reduced nil)
         (let [t #?(:clj (if (instance? java.util.List tuples)
                           (.get ^java.util.List tuples 0)
                           (first tuples))
                    :cljs (first tuples))
               cell (fn [i]
                      #?(:clj (cond (instance? clojure.lang.Indexed t) (.nth ^clojure.lang.Indexed t (int i))
                                    (.isArray (class t)) (aget ^objects t (int i))
                                    (sequential? t) (nth t i)
                                    :else (get t i))
                         :cljs (cond (array? t) (aget t i)
                                     (sequential? t) (nth t i)
                                     :else (get t i))))
               entries (map (fn [[var idx]] [var (cell idx)]) (:attrs rel))]
           (if (some (fn [[_ v]] (nil? v)) entries)
             (reduced nil)
             (into m entries))))))
   {}
   rels))

(defn singleton-rel-consts
  "Return bindings supplied by singleton input relations, independently of
   any collection/relation inputs that contain multiple tuples.

   Unlike `single-tuple-rel-consts`, this is not an eligibility test for
   absorbing *all* input relations into the direct executor. It exists for
   prepared relation fallback: scalar/tuple parameters still have to rebind
   value-free scan bounds when a separate candidate collection remains in the
   context. Nil is retained here: dynamic pushdowns represent it as an
   unbounded slice plus a nil-aware strict predicate."
  [rels]
  (reduce
   (fn [m rel]
     (let [tuples (:tuples rel)
           n #?(:clj (if (instance? java.util.Collection tuples)
                       (.size ^java.util.Collection tuples)
                       (count tuples))
                :cljs (count tuples))]
       (if (not= 1 n)
         m
         (let [t #?(:clj (if (instance? java.util.List tuples)
                           (.get ^java.util.List tuples 0)
                           (first tuples))
                    :cljs (first tuples))
               entries
               (map (fn [[var idx]]
                      [var #?(:clj (cond
                                     (instance? clojure.lang.Indexed t)
                                     (.nth ^clojure.lang.Indexed t (int idx))

                                     (.isArray (class t))
                                     (aget ^objects t (int idx))

                                     (sequential? t) (nth t idx)
                                     :else (get t idx))
                              :cljs (cond
                                      (array? t) (aget t idx)
                                      (sequential? t) (nth t idx)
                                      :else (get t idx)))])
                    (:attrs rel))]
           (into m entries)))))
   {}
   rels))

(defn- finalize-direct-result
  "Convert a filled result-list into the final query result under the given
   dedup strategy (:hash, :adjacent, or nil for the no-duplicates fast path)."
  [result-list dedup-strategy]
  #?(:clj
     (case dedup-strategy
       :hash
       (let [n (result-list-size result-list)]
         (persistent!
          (loop [i (int 0) s (transient #{})]
            (if (< i n)
              (recur (unchecked-inc-int i)
                     (conj! s (adopt-vector (result-list-get result-list i))))
              s))))

       :adjacent
       ;; Adjacent dedup: history card-one duplicates are adjacent in scan order.
       ;; Returns PHS for consistent set behavior and iteration order.
       (let [n (result-list-size result-list)]
         (persistent!
          (loop [i (int 0)
                 ^objects prev nil
                 s (transient #{})]
            (if (< i n)
              (let [^objects cur (result-list-get result-list i)]
                (if (or (nil? prev)
                        (not (java.util.Arrays/equals prev cur)))
                  (recur (unchecked-inc-int i) cur
                         (conj! s (adopt-vector cur)))
                  (recur (unchecked-inc-int i) cur s)))
              s))))

       ;; nil — Fast path: no duplicates, use QueryResult
       (let [n (result-list-size result-list)
             out (object-array n)]
         (loop [i (int 0)]
           (when (< i n)
             (aset out i (adopt-vector (result-list-get result-list i)))
             (recur (unchecked-inc-int i))))
         (datahike.java.QueryResult. out n)))
     :cljs
     (let [n (result-list-size result-list)]
       (persistent!
        (loop [i 0 s (transient #{})]
          (if (< i n)
            (recur (inc i) (conj! s (adopt-vector (result-list-get result-list i))))
            s))))))

(defn- direct-group-output-may-duplicate?
  "Whether one entity group can emit the same projected find tuple more than
   once.  Shared by the finalizer's dedup choice and demand pushdown so those
   two correctness decisions cannot drift apart."
  [g find-vars]
  (let [scan-op (entity-group-scan-op g)
        merge-ops (entity-group-merge-ops g)
        e-var (first (:clause scan-op))
        a-slot (second (:clause scan-op))
        v-var (nth (:clause scan-op) 2 nil)]
    ;; A card-many merge can multiply one driving row; omitting the entity can
    ;; collapse different entities; omitting a card-many driver's value can
    ;; collapse that entity's several driving rows.
    (or (some #(not (get-in % [:schema-info :card-one?] true)) merge-ops)
        (not (some #{e-var} find-vars))
        ;; Two attributes of one entity can carry the same value, even
        ;; when that value is ground or projected.
        (and (or (nil? a-slot) (symbol? a-slot))
             (not (some #{a-slot} find-vars)))
        ;; ... unless the value is a literal (one row per entity) or is
        ;; projected. `_`, `_x` and a missing value slot collapse rows exactly
        ;; like an unprojected ?var; testing for a ?var alone let
        ;; `[:find ?e :where [?e :tags _]]` return an entity once per tag.
        ;; An attribute that is not a keyword (`[?e _ _]`, `[?e]`) has no
        ;; cardinality to rely on and yields a row per datom.
        (and (or (not (keyword? a-slot))
                 (not (get-in scan-op [:schema-info :card-one?] true)))
             (not (and (some? v-var) (not (symbol? v-var))))
             (not (some #{v-var} find-vars))))))

(defn- direct-group-output-unique?
  "Whether one entity group's emitted find tuples are already distinct.

   Keeping this explicit matters for demand pushdown: the scan loops count
   emitted candidates, so stopping at OFFSET + LIMIT is only sound when no
   later deduplication can shrink that prefix."
  [g find-vars temporal]
  (and (not= :historical (when temporal (:type temporal)))
       (not (direct-group-output-may-duplicate? g find-vars))))

(defn- safe-direct-demand
  "Accept a caller's result demand only when scan emission is the final,
   distinct result stream.  Predicates/functions/NOT-JOINs and attached
   predicates run after scan collection; multiple groups materialize and
   combine intermediate relations.  Both must remain unbounded for now."
  [requested groups ops find-vars temporal]
  (let [g (first groups)]
    (when (and requested
               (= 1 (count groups))
               (every? #(#{:entity-group :pattern-scan} (:op %)) ops)
               (empty? (:attached-preds g))
               (direct-group-output-unique? g find-vars temporal))
      requested)))

(defn- ground-value?
  "Is the value slot of a pattern a ground value to compare with? The rule the
   planner and the generic executor use everywhere: present and not a symbol.
   A `?var` binds; any other symbol (`_`, `_x`) and a missing slot (`[?e :a]`)
   match every value and bind nothing. They are NOT values - comparing stored
   values with the symbol `_` matches nothing."
  [x]
  (and (some? x) (not (symbol? x))))

(defn- try-point-group
  "Point-shape fast path: a single entity group whose (rebound) scan is an
   AVET ground-value seek and whose merges are all card-one same-entity EAVT
   point lookups. Fills `result-list` with tuples in `emit-vars` order and
   returns true; returns false to fall back to the generic fused executor.
   The generic path compiles per-call merge/eq/find arrays — for a unique
   point lookup that compilation dwarfs the index work itself."
  [db g emit-vars consts result-list max-results cancel]
  (let [scan-op (entity-group-scan-op g)
        merge-ops (entity-group-merge-ops g)
        [se sa sv stx sadded] (:clause scan-op)
        avet (:avet db)
        eavt (:eavt db)
        merge-vars (into #{} (comp (map #(get (:clause %) 2))
                                   (filter #(and (symbol? %) (analyze/free-var? %))))
                         merge-ops)]
    (if-not (and (= :avet (:index scan-op))
                 (every? #(or (= % se)
                              (contains? merge-vars %)
                              (and consts (contains? consts %)))
                         emit-vars)
                 (keyword? sa)
                 (symbol? se) (analyze/free-var? se)
                 ;; an entity the caller bound is a constraint, not an output:
                 ;; this path takes the entity from every index hit
                 (not (and consts (contains? consts se)))
                 (some? sv) (not (symbol? sv))
                 ;; no tx and no added slot: neither is checked here
                 (nil? stx) (nil? sadded)
                 avet eavt
                 (pss-instance? avet) (pss-instance? eavt)
                 #?(:clj (not (:attribute-refs? (dbi/-config db))) :cljs true)
                 (seq emit-vars)
                 (empty? (get scan-op :pushdown-preds))
                 (every? (fn [op]
                           (let [[me ma mv mtx madded] (:clause op)]
                             (and (= me se) (keyword? ma) (nil? mtx) (nil? madded)
                                  (not (:anti? op))
                                  (get-in op [:schema-info :card-one?] false)
                                  (empty? (get op :pushdown-preds))
                                  ;; optional (get-else) merges must bind a var
                                  (or (not (:optional? op))
                                      (and (symbol? mv) (analyze/free-var? mv))))))
                         merge-ops))
      false
      (let [from (datom e0 sa sv tx0)
            to (datom emax sa sv txmax)
            n-merges (count merge-ops)]
        (loop [ds (seq (di/-slice avet from to :avet))
               emitted 0]
          (if (or (nil? ds)
                  (and max-results (>= emitted (long max-results))))
            true
            (let [_ (check-cancel! cancel)
                  ^Datom d (first ds)
                  e (.-e d)
                  ;; resolve merges: var bindings accumulate; ground values check
                  binds (loop [i 0 binds {se e}]
                          (if (>= i n-merges)
                            binds
                            (let [op (nth merge-ops i)
                                  [_ ma mv] (:clause op)
                                  md (first (di/-slice eavt (datom e ma nil tx0)
                                                       (datom e ma nil txmax) :eavt))
                                  var? (and (symbol? mv) (analyze/free-var? mv))]
                              (cond
                                ;; ground value: existence + equality check
                                (ground-value? mv)
                                (when (and md (val-eq? (.-v ^Datom md) mv))
                                  (recur (inc i) binds))

                                ;; no value to compare and nothing to bind
                                ;; (`_`, or a pattern without a value slot):
                                ;; the attribute only has to be present
                                (not var?)
                                (when md (recur (inc i) binds))

                                ;; missing, non-optional → entity fails
                                (and (nil? md) (not (:optional? op)))
                                nil

                                :else
                                (let [v (if md (.-v ^Datom md) (:default-value op))]
                                  (if (contains? binds mv)
                                    (when (val-eq? (get binds mv) v)
                                      (recur (inc i) binds))
                                    (recur (inc i) (assoc binds mv v))))))))]
              (if (nil? binds)
                (recur (next ds) emitted)
                (let [n (count emit-vars)
                      ^objects out #?(:clj (object-array n) :cljs (make-array n))]
                  (dotimes [vi n]
                    (let [var (nth emit-vars vi)]
                      (if (contains? binds var)
                        (aset out vi (get binds var))
                        (aset out vi (get consts var)))))
                  (result-list-add result-list out)
                  (recur (next ds) (inc emitted)))))))))))

(defn execute-plan-direct
  "Execute a fully-fusable plan directly to a PersistentHashSet.
   Supports single-group and multi-group (value join via hash-probe) plans.
   max-results: when non-nil, stop after collecting this many results (for offset+limit).
   consts: map of var-sym → constant value for scalar :in bindings.
   cancel: optional IDeref/Volatile; when its value is truthy the query
     raises :datahike/canceled at the next check point.
   outer-ctx: the query context, so a NOT-JOIN's sub-plan keeps its sources and
     cancel flag (see post-filter-not-joins).
   Returns the HashSet, or nil if the plan can't be executed directly."
  [plan db find-vars max-results consts cancel outer-ctx]
  (let [ops (:ops plan)
        temporal (temporal-info db)]
    ;; Fused mutable sinks are outside the internal guard. Decline through the
    ;; normal relation fallback instead of executing an unguarded join.
    (when (and (nil? resource/*max-intermediate-slots*)
               (not (:has-passthrough? plan))
               ;; Fast structural pre-check from IR pipeline (when available)
               (if (contains? plan :structurally-fusable?)
                 (:structurally-fusable? plan)
                 true)
               (direct-index? (or (:origin-db temporal) db))
               (can-direct-fuse? plan find-vars consts))
      (let [group-joins (:group-joins plan)
            groups (filterv #(#{:entity-group :pattern-scan} (:op %)) ops)
            pred-ops (filterv #(= :predicate (:op %)) ops)
            fn-ops (filterv #(= :function (:op %)) ops)
            not-join-ops (filterv #(= :not-join (:op %)) ops)
            has-post-ops? (or (seq pred-ops) (seq fn-ops) (seq not-join-ops))
            ;; When post-ops exist, emit ALL group vars (wide tuples) so
            ;; predicates/functions can reference any var. Project afterwards.
            all-group-vars (when has-post-ops?
                             (vec (distinct (mapcat :vars groups))))
            emit-vars (if has-post-ops? all-group-vars find-vars)
            n-groups (count groups)
            ;; Callers pass OFFSET + LIMIT as a demand hint.  Most direct plans
            ;; cannot use it yet because their loops collect candidates before
            ;; post-filtering/deduplication.  Narrow it to the proven-safe
            ;; single-group subset rather than silently under-filling results.
            max-results (safe-direct-demand max-results groups ops find-vars temporal)
            ;; ArrayList grows amortized-O(1), so a small initial capacity
            ;; avoids a 4000-slot backing array per point query.
            result-list (make-result-list 64)]

        (if (= 1 n-groups)
          ;; Single group — fused scan+merge
          (let [g (first groups)
                scan-op (entity-group-scan-op g)
                merge-ops (entity-group-merge-ops g)
                g-attached (:attached-preds g)
                g-emit (if (seq g-attached)
                         (group-emit-vars g emit-vars)
                         emit-vars)]
            (when-not (and (nil? temporal)
                           (try-point-group db g g-emit consts result-list max-results cancel))
              (execute-group-direct db scan-op merge-ops g-emit consts
                                    result-list nil 0 nil 0 -1
                                    max-results
                                    :temporal temporal :pipeline (:pipeline g)
                                    :cancel cancel))
            (when (seq g-attached)
              (apply-attached-preds result-list g-attached
                                    (vec (or (:output-vars g) (:vars g)))
                                    emit-vars consts outer-ctx)))

          ;; Multi-group — hash-probe value join
          ;; Execute groups in order, build probe-sets between them.
          ;; When producer has find-vars, use probe-map to propagate values.
          ;;
          ;; Probe collections are keyed by [producer-idx probe-var] (not by
          ;; producer-idx alone): a single producer can have multiple
          ;; downstream consumers that probe on DIFFERENT variables, and
          ;; each needs its own probe-map. The pre-fix code keyed by
          ;; producer-idx, so the second consumer's lookup found the
          ;; first consumer's map and silently produced wrong joins
          ;; whenever the two probe-vars ranged over the same value
          ;; domain. See planner-bugs/cross-product-test.cljc Bug B.
          (let [producer-idxs (into #{} (map :producer-idx) (vals group-joins))
                extra-preds (into [] (comp (keep-indexed
                                            (fn [i g] (when (contains? producer-idxs i)
                                                        (:attached-preds g))))
                                           cat)
                                  groups)
                pred-ops (into pred-ops extra-preds)
                has-post-ops? (or (seq pred-ops) (seq fn-ops))
                all-group-vars (when has-post-ops?
                                 (vec (distinct (mapcat :vars groups))))
                emit-vars (if has-post-ops? all-group-vars find-vars)
                ;; The layout of the tuples that actually reach result-list.
                ;; It is NOT always `emit-vars`: a consumer group emits its own
                ;; wide var vector whenever it carries attached-preds or feeds a
                ;; probe-map, and the probe-map combine re-lays the tuples out
                ;; again. Post-processing must index the tuples it really has,
                ;; so the emitting site records the layout here. Written once
                ;; per group, never per tuple.
                emit-layout (volatile! emit-vars)]
            (loop [gi 0
                   probe-sets    {} ;; {[producer-idx probe-var] → HashSet of join-var values}
                   probe-maps    {} ;; {[producer-idx probe-var] → {:map HashMap :p-all-vars [...]}}
                   ;; Consumer-group indices already materialized by the
                   ;; multi-consumer producer step. Each entry's own loop
                   ;; iteration becomes a no-op (the producer step
                   ;; produced the joined result-list inline).
                   consumed-cgi #{}]
              (if (>= gi n-groups)
                nil ;; done
                (let [g (nth groups gi)
                      join-info (get group-joins gi)
                      scan-op (entity-group-scan-op g)
                      merge-ops (entity-group-merge-ops g)]

                  (cond
                    ;; Multi-consumer producer's downstream — already handled
                    ;; inline at the producer step; nothing to do here.
                    (contains? consumed-cgi gi)
                    (recur (inc gi) probe-sets probe-maps consumed-cgi)

                    join-info
                    ;; Consumer group: use probe-set/map from producer keyed
                    ;; on this consumer's own probe-var.
                    (let [{:keys [producer-idx probe-vars]} join-info
                          producer-g (nth groups producer-idx)
                          pinfo (find-probe-info g producer-g probe-vars)
                          probe-var (:probe-var pinfo)
                          probe-key [producer-idx probe-var]
                          probe-set (get probe-sets probe-key)
                          pmap (get probe-maps probe-key)
                          c-attached (when-not (contains? producer-idxs gi)
                                       (:attached-preds g))
                          ;; Consumer emits all its vars (wide) so we can extract probe-var for map lookup
                          c-all-vars (vec (or (:output-vars g) (:vars g)))
                          c-emit (if (or pmap (seq c-attached) has-post-ops?)
                                   c-all-vars
                                   emit-vars)]
                      (when (and pinfo probe-set)
                        (vreset! emit-layout c-emit)
                        (execute-group-direct db scan-op merge-ops c-emit consts
                                              result-list probe-set
                                              (int (:consumer-scan-field pinfo))
                                              nil 0 -1
                                              max-results
                                              :temporal temporal
                                              :scan-estimate (:estimated-card g)
                                              :pipeline (:pipeline g)
                                              :cancel cancel)
                        ;; Apply consumer attached-preds (if any)
                        (when (seq c-attached)
                          (apply-attached-preds result-list c-attached c-all-vars c-all-vars consts outer-ctx))
                        ;; Combine consumer tuples with producer values from probe-map
                        (when pmap
                          (let [probe-var (:probe-var pinfo)
                                c-var-index (into {} (map-indexed (fn [i v] [v i])) c-all-vars)
                                c-probe-idx (int (get c-var-index probe-var))
                                the-map (:map pmap)
                                p-all-vars (:p-all-vars pmap)
                                target-vars (if has-post-ops?
                                              ;; Wide: must match all-group-vars layout for post-processing
                                              all-group-vars
                                              find-vars)
                                p-var-index (into {} (map-indexed (fn [i v] [v i])) p-all-vars)
                                n-target (count target-vars)
                                ;; Build combination plan: for each target var, [source index]
                                combo-plan (mapv (fn [tv]
                                                   (cond
                                                     (and consts (contains? consts tv)) [:const (get consts tv)]
                                                     (contains? c-var-index tv) [:consumer (get c-var-index tv)]
                                                     (contains? p-var-index tv) [:producer (get p-var-index tv)]
                                                     :else [:const nil]))
                                                 target-vars)
                                n-consumer (result-list-size result-list)
                                combined (make-result-list (* 2 n-consumer))
                                _ (vreset! emit-layout target-vars)]
                            (dotimes [ci n-consumer]
                              (let [^objects c-tuple (result-list-get result-list ci)
                                    probe-val (aget c-tuple c-probe-idx)
                                    p-entries (probe-map-get the-map probe-val)]
                                (when p-entries
                                  (dotimes [pi (probe-map-entry-size p-entries)]
                                    (let [^objects p-tuple (probe-map-entry-get p-entries pi)
                                          ^objects out #?(:clj (object-array n-target) :cljs (make-array n-target))]
                                      (dotimes [ti n-target]
                                        (let [[src idx] (nth combo-plan ti)]
                                          (case src
                                            :consumer (aset out ti (aget c-tuple (int idx)))
                                            :producer (aset out ti (aget p-tuple (int idx)))
                                            :const    (aset out ti idx))))
                                      (result-list-add combined out))))))
                            ;; Replace result-list contents with combined results
                            #?(:clj  (do (.clear ^java.util.ArrayList result-list)
                                         (.addAll ^java.util.ArrayList result-list ^java.util.ArrayList combined))
                               :cljs (do (.splice result-list 0)
                                         (dotimes [i (.-length combined)]
                                           (.push result-list (aget combined i))))))))
                      (recur (inc gi) probe-sets probe-maps consumed-cgi))

                    :else
                  ;; Producer group: collect join-var values for downstream consumers.
                  ;;
                  ;; A producer may have MULTIPLE downstream consumers probing
                  ;; on different vars (e.g. an edge entity-group with both src
                  ;; and tgt refs feeding two vertex consumers, one keyed on
                  ;; ?v1 = :src, the other on ?v2 = :tgt), or several on
                  ;; the same var. A single consumer instead gets a probe
                  ;; collection, keyed by [producer-idx probe-var] in the
                  ;; threaded state.
                    (let [downstream-consumers
                          (vec
                           (keep (fn [[consumer-gi info]]
                                   (when (= (:producer-idx info) gi)
                                     (let [consumer-g (nth groups consumer-gi)
                                           pinfo (find-probe-info consumer-g g (:probe-vars info))]
                                       (when pinfo
                                         {:consumer-gi consumer-gi
                                          :probe-vars  (:probe-vars info)
                                          :pinfo       pinfo
                                          :consumer-g  consumer-g}))))
                                 group-joins))
                          ;; producer-has-find-vars? if ANY downstream consumer
                          ;; is missing a find-var the producer supplies — we
                          ;; need to keep the producer's tuples to combine
                          ;; them in.
                          producer-has-find-vars?
                          (and (seq downstream-consumers)
                               (some (fn [{c-g :consumer-g}]
                                       (some (fn [fv]
                                               (and (not (and consts (contains? consts fv)))
                                                    (group-provides-var? g fv)
                                                    (not (group-provides-var? c-g fv))))
                                             find-vars))
                                     downstream-consumers))
                          ;; A producer must also materialize when post-ops are
                          ;; in play: its attached preds were hoisted into
                          ;; pred-ops (extra-preds above), and post-filtering /
                          ;; projection index tuples by all-group-vars — which
                          ;; only the probe-map combination produces. The
                          ;; collect-only path contributes no producer columns,
                          ;; so a hoisted predicate would read a foreign slot
                          ;; out of the consumer-shaped tuples (e.g. a string
                          ;; var resolving to the join entity id).
                          use-new-path?
                          (or producer-has-find-vars?
                              (and has-post-ops? (seq downstream-consumers)))]

                      (cond
                        ;; MULTI-CONSUMER PATH: two or more consumers probe this
                        ;; producer, on the same variable or on different ones.
                        ;; Each is a constraint of its own, so the consumers must
                        ;; not append their tuples to result-list one after the
                        ;; other: that is their union, not the join. The find-vars
                        ;; all come from the producer or a const here, since
                        ;; can-direct-fuse? wants each of them from EVERY consumer
                        ;; or the producer, and what two consumers share is only
                        ;; the producer's variable.
                        ;; We materialize the producer's wide tuples once,
                        ;; compute each consumer's accepted probe-value set, then
                        ;; filter the producer tuples by ALL constraints
                        ;; simultaneously. Marking the consumer-gis as consumed
                        ;; makes their main-loop iterations no-ops.
                        (> (count downstream-consumers) 1)
                        (let [p-all-vars (vec (or (:output-vars g) (:vars g)))
                              p-attached (:attached-preds g)
                              ;; 1. Producer wide tuples.
                              _ (execute-group-direct db scan-op merge-ops p-all-vars consts
                                                      result-list nil 0 nil 0 -1 nil
                                                      :temporal temporal :pipeline (:pipeline g)
                                                      :cancel cancel)
                              p-var-index (into {} (map-indexed (fn [i v] [v i])) p-all-vars)
                              _ (when (seq p-attached)
                                  (post-filter-preds result-list (vec p-attached) p-var-index outer-ctx))
                              n-producer (result-list-size result-list)
                              ;; 2. For each consumer: run the consumer scan
                              ;; against the producer's probe-set to get accepted
                              ;; values. We do this by reusing the producer's
                              ;; probe-set as the filter for the consumer scan.
                              ;; The accepted set is the set of values the
                              ;; consumer's scan emits for the probe-var.
                              probe-checks
                              (mapv
                               (fn [{:keys [pinfo consumer-g consumer-gi]}]
                                 (let [probe-var (:probe-var pinfo)
                                       probe-idx (int (get p-var-index probe-var))
                                       producer-set (let [s (make-probe-set 64)]
                                                      (dotimes [i n-producer]
                                                        (let [^objects t (result-list-get result-list i)]
                                                          (probe-set-add s (aget t probe-idx))))
                                                      s)
                                       c-scan-op (entity-group-scan-op consumer-g)
                                       c-merge-ops (entity-group-merge-ops consumer-g)
                                       c-attached (when-not (contains? producer-idxs consumer-gi)
                                                    (:attached-preds consumer-g))
                                       c-all-vars (vec (or (:output-vars consumer-g) (:vars consumer-g)))
                                       ;; Scratch list for consumer scan results.
                                       c-list (make-result-list 256)]
                                   (execute-group-direct db c-scan-op c-merge-ops c-all-vars consts
                                                         c-list producer-set
                                                         (int (:consumer-scan-field pinfo))
                                                         nil 0 -1 nil
                                                         :temporal temporal
                                                         :scan-estimate (:estimated-card consumer-g)
                                                         :pipeline (:pipeline consumer-g)
                                                         :cancel cancel)
                                   (when (seq c-attached)
                                     (apply-attached-preds c-list c-attached c-all-vars c-all-vars consts outer-ctx))
                                   ;; Extract the probe-var values that the
                                   ;; consumer scan accepted.
                                   (let [c-var-index (into {} (map-indexed (fn [i v] [v i])) c-all-vars)
                                         c-probe-idx (int (get c-var-index probe-var))
                                         accepted (make-probe-set (result-list-size c-list))]
                                     (dotimes [i (result-list-size c-list)]
                                       (let [^objects ct (result-list-get c-list i)]
                                         (probe-set-add accepted (aget ct c-probe-idx))))
                                     {:probe-idx probe-idx
                                      :accepted  accepted})))
                               downstream-consumers)
                              ;; 3. Filter producer tuples: keep only those whose
                              ;; values at each probe-var are in every consumer's
                              ;; accepted set. Then project to emit-vars.
                              filtered (make-result-list n-producer)
                              target-vars  (if has-post-ops? all-group-vars find-vars)
                              n-target     (count target-vars)
                              combo-plan   (mapv (fn [tv]
                                                   (cond
                                                     (and consts (contains? consts tv)) [:const (get consts tv)]
                                                     (contains? p-var-index tv) [:producer (get p-var-index tv)]
                                                     :else [:const nil]))
                                                 target-vars)
                              _ (dotimes [i n-producer]
                                  (let [^objects t (result-list-get result-list i)
                                        ok? (every? (fn [{:keys [probe-idx accepted]}]
                                                      (probe-set-contains? accepted (aget t (int probe-idx))))
                                                    probe-checks)]
                                    (when ok?
                                      (let [^objects out #?(:clj (object-array n-target) :cljs (make-array n-target))]
                                        (dotimes [ti n-target]
                                          (let [[src idx] (nth combo-plan ti)]
                                            (case src
                                              :producer (aset out ti (aget t (int idx)))
                                              :const    (aset out ti idx))))
                                        (result-list-add filtered out)))))]
                          ;; Replace result-list with the filtered+projected tuples.
                          #?(:clj  (do (.clear ^java.util.ArrayList result-list)
                                       (.addAll ^java.util.ArrayList result-list ^java.util.ArrayList filtered))
                             :cljs (do (.splice result-list 0)
                                       (dotimes [i (.-length filtered)]
                                         (.push result-list (aget filtered i)))))
                          ;; Mark all downstream consumers as consumed so the main
                          ;; loop skips them.
                          (recur (inc gi)
                                 probe-sets probe-maps
                                 (into consumed-cgi (map :consumer-gi) downstream-consumers)))

                        ;; SINGLE-CONSUMER NEW PATH: producer has find-vars not
                        ;; in the (single) consumer, or post-ops need the
                        ;; producer's columns — keep producer tuples by
                        ;; building a probe-map for value propagation.
                        use-new-path?
                        (let [p-all-vars (vec (or (:output-vars g) (:vars g)))
                              p-attached (:attached-preds g)]
                          (execute-group-direct db scan-op merge-ops p-all-vars consts
                                                result-list nil 0 nil 0 -1 nil
                                                :temporal temporal :pipeline (:pipeline g)
                                                :cancel cancel)
                          (when (seq p-attached)
                            (let [var-idx (into {} (map-indexed (fn [i v] [v i])) p-all-vars)]
                              (post-filter-preds result-list (vec p-attached) var-idx outer-ctx)))
                          (let [p-var-index (into {} (map-indexed (fn [i v] [v i])) p-all-vars)
                                {:keys [pinfo]} (first downstream-consumers)
                                probe-var (:probe-var pinfo)
                                probe-idx (int (get p-var-index probe-var))
                                n-producer (result-list-size result-list)
                                pmap (make-probe-map n-producer)
                                ;; built here rather than derived from `pmap`: a
                                ;; probe-map's keys are already content KEYS, so it
                                ;; has no raw value to give a seek
                                pset (make-probe-set n-producer)]
                            (dotimes [i n-producer]
                              (let [^objects tuple (result-list-get result-list i)
                                    probe-val (aget tuple probe-idx)]
                                (probe-map-add pmap probe-val tuple)
                                (probe-set-add pset probe-val)))
                            #?(:clj  (.clear ^java.util.ArrayList result-list)
                               :cljs (.splice result-list 0))
                            (recur (inc gi)
                                   (assoc probe-sets [gi probe-var] pset)
                                   (assoc probe-maps [gi probe-var]
                                          {:map pmap :p-all-vars p-all-vars})
                                   consumed-cgi)))

                        ;; SINGLE-CONSUMER EXISTING PATH: collect-only scan;
                        ;; producer's vars not needed in output.
                        :else
                        (let [{:keys [pinfo] :as one} (first downstream-consumers)
                              probe-var (:probe-var pinfo)
                              collect-set (when one (make-probe-set 4000))]
                          (execute-group-direct db scan-op merge-ops [] consts
                                                result-list nil 0
                                                collect-set
                                                (int (or (:producer-datom-field pinfo) 0))
                                                (int (or (:producer-merge-idx pinfo) -1))
                                                nil
                                                :temporal temporal :pipeline (:pipeline g)
                                                :cancel cancel)
                          (recur (inc gi)
                                 (if collect-set
                                   (assoc probe-sets [gi probe-var] collect-set)
                                   probe-sets)
                                 probe-maps
                                 consumed-cgi))))))))
            ;; Post-processing for multi-group. There are TWO independent reasons
            ;; the tuples sitting in result-list are not the answer yet:
            ;;
            ;;   * post-ops (predicates hoisted off producer groups, functions)
            ;;     still have to be evaluated, and
            ;;   * the consumer emitted WIDE. It does that whenever it carries
            ;;     attached-preds or feeds a probe-map — conditions independent
            ;;     of has-post-ops?, since `extra-preds` harvests attached-preds
            ;;     from PRODUCER groups only. So the tuples can carry the
            ;;     consumer's own var order (a `vec` of its :output-vars SET)
            ;;     while :find asks for something else.
            ;;
            ;; Gating the projection on has-post-ops? alone therefore returned
            ;; the raw wide tuple: `[:find ?e ?en]` came back as [?en ?e], and
            ;; with a get-else in the consumer group as a 3-tuple from a 2-var
            ;; :find. Both silent. Project whenever the layout is not already
            ;; the find layout, and index by the layout the tuples REALLY have.
            (let [layout @emit-layout
                  var-index (into {} (map-indexed (fn [i v] [v i])) layout)]
              (when (and has-post-ops? (seq pred-ops))
                (post-filter-preds result-list pred-ops var-index outer-ctx))
              (let [var-index (if (and has-post-ops? (seq fn-ops))
                                (post-apply-fns result-list fn-ops var-index consts outer-ctx)
                                var-index)]
                (when (or has-post-ops? (not= layout find-vars))
                  (project-tuples result-list find-vars var-index consts))))))
        ;; Post-processing: apply predicates, functions, NOT-JOINs, then project
        ;; (single-group standalone post-ops only — multi-group handled above)
        (when (and (= 1 n-groups) has-post-ops?)
          (let [var-index (into {} (map-indexed (fn [i v] [v i])) all-group-vars)]
            (when (seq pred-ops)
              (post-filter-preds result-list pred-ops var-index outer-ctx))
            (when (seq not-join-ops)
              (post-filter-not-joins result-list not-join-ops var-index db outer-ctx))
            (let [var-index (if (seq fn-ops)
                              (post-apply-fns result-list fn-ops var-index consts outer-ctx)
                              var-index)]
              (project-tuples result-list find-vars var-index consts))))
        ;; Convert result-list → final result with appropriate dedup strategy
        (let [has-output-dupes?
              (some #(direct-group-output-may-duplicate? % find-vars) groups)
              is-historical? (= :historical (when temporal (:type temporal)))
              dedup-strategy (cond
                               has-output-dupes? :hash
                               is-historical? :adjacent
                               :else nil)]
          (finalize-direct-result result-list dedup-strategy))))))

;; ---------------------------------------------------------------------------
;; Compiled direct programs — the prepared-query execution record.
;;
;; A cached plan is value-free; everything the direct executor derives from it
;; per call (fuse verdict, shape analysis, merge specs, emit resolution) is a
;; pure function of (plan, find-vars, const KEYSET) and is compiled once into
;; a program stored on the plan's :datahike.query.execute/program-cache atom.
;; Per call only the constant VALUES differ: the point program seeks AVET with
;; (get consts var) directly — no plan rebinding, no per-call eligibility work.

(defn- compile-point-program
  "Compile a value-free single-entity-group plan into a point-execution
   program for `find-vars` under the given const keyset. Returns nil when the
   shape doesn't qualify (caller falls back to the generic direct executor)."
  [plan find-vars consts-keys]
  (let [ops (:ops plan)]
    (when (and (:structurally-fusable? plan)
               (not (:has-passthrough? plan))
               (empty? (:group-joins plan))
               (= 1 (count ops))
               (= :entity-group (:op (first ops))))
      (let [g (first ops)
            scan-op (entity-group-scan-op g)
            merge-ops (entity-group-merge-ops g)
            [se sa sv stx sadded] (:clause scan-op)
            ck (set consts-keys)
            free? #(and (symbol? %) (analyze/free-var? %))
            sv-src (cond
                     (free? sv) (when (contains? ck sv) [:const sv])
                     (ground-value? sv) [:lit sv]
                     :else nil)]
        (when (and (keyword? sa) (free? se) (nil? stx) (nil? sadded) sv-src
                   ;; An entity the caller bound is a constraint. The program
                   ;; takes the entity from every index hit and never compared
                   ;; it: `:in $ ?e ?i  [?e :i ?i] [?e :s ?v]` answered with
                   ;; whichever entities had that ?i.
                   (not (contains? ck se))
                   (:indexed? (:schema-info scan-op))
                   (empty? (get scan-op :pushdown-preds)))
          (let [merges
                (reduce
                 (fn [acc op]
                   (let [[me ma mv mtx madded] (:clause op)
                         spec (when (and (= me se) (keyword? ma) (nil? mtx) (nil? madded)
                                         (not (:anti? op))
                                         (get-in op [:schema-info :card-one?] false)
                                         (empty? (get op :pushdown-preds)))
                                (cond
                                  (and (free? mv) (:optional? op))
                                  (when-not (contains? ck mv)
                                    {:attr ma :mode :optional :var mv
                                     :default (:default-value op)})
                                  (and (free? mv) (contains? ck mv))
                                  {:attr ma :mode :cval :var mv}
                                  (free? mv) {:attr ma :mode :bind :var mv}
                                  (ground-value? mv) {:attr ma :mode :lit :val mv}
                                  ;; `_` or no value slot: presence only.
                                  ;; (An optional merge that binds nothing is
                                  ;; left to the generic executor.)
                                  (not (:optional? op)) {:attr ma :mode :present}
                                  :else nil))]
                     (if spec (conj acc spec) (reduced nil))))
                 [] merge-ops)]
            (when merges
              (let [find-vars (vec find-vars)
                    bind-vars (into #{} (keep #(when (#{:bind :optional} (:mode %)) (:var %))) merges)
                    g-attached (not-empty (:attached-preds g))
                    group-vars (vec (or (:output-vars g) (:vars g)))
                    emit-vars (if g-attached group-vars find-vars)
                    resolvable? (every? #(or (= % se)
                                             (contains? bind-vars %)
                                             (contains? ck %))
                                        emit-vars)]
                (when (and resolvable?
                           (can-direct-fuse? plan find-vars
                                             (zipmap consts-keys (repeat true))))
                  {:se se :sa sa :sv-src sv-src :merges merges
                   :attached g-attached :group-vars group-vars
                   :emit-vars emit-vars :find-vars find-vars
                   :dedup (if (some #{se} find-vars) nil :hash)})))))))))

(defn- run-point-program
  "Execute a compiled point program with per-call consts: one AVET ground-value
   seek plus card-one same-entity EAVT lookups, straight into the final result."
  [prog db consts max-results cancel outer-ctx]
  (let [{:keys [se sa sv-src merges attached group-vars emit-vars find-vars dedup]} prog
        [src x] sv-src
        sv (if (= :lit src) x (get consts x))
        result-list (make-result-list 8)]
    (when (some? sv)
      (let [avet (:avet db)
            eavt (:eavt db)
            n-merges (count merges)
            from (datom e0 sa sv tx0)
            to (datom emax sa sv txmax)]
        (loop [ds (seq (di/-slice avet from to :avet))
               emitted 0]
          (when-not (or (nil? ds)
                        (and max-results (>= emitted (long max-results))))
            (let [_ (check-cancel! cancel)
                  ^Datom d (first ds)
                  e (.-e d)
                  binds
                  (loop [i 0 binds {se e}]
                    (if (>= i n-merges)
                      binds
                      (let [{:keys [attr mode var val default]} (nth merges i)
                            md (first (di/-slice eavt (datom e attr nil tx0)
                                                 (datom e attr nil txmax) :eavt))]
                        (case mode
                          :present (when md (recur (inc i) binds))
                          :lit (when (and md (val-eq? (.-v ^Datom md) val))
                                 (recur (inc i) binds))
                          :cval (let [cv (get consts var)]
                                  (when (and md (some? cv)
                                             (val-eq? (.-v ^Datom md) cv))
                                    (recur (inc i) binds)))
                          :bind (when md
                                  (let [v (.-v ^Datom md)]
                                    (if (contains? binds var)
                                      (when (val-eq? (get binds var) v)
                                        (recur (inc i) binds))
                                      (recur (inc i) (assoc binds var v)))))
                          :optional (let [v (if md (.-v ^Datom md) default)]
                                      (if (contains? binds var)
                                        (when (val-eq? (get binds var) v)
                                          (recur (inc i) binds))
                                        (recur (inc i) (assoc binds var v))))))))]
              (when binds
                (let [n (count emit-vars)
                      ^objects out #?(:clj (object-array n) :cljs (make-array n))]
                  (dotimes [vi n]
                    (let [vv (nth emit-vars vi)]
                      (if (contains? binds vv)
                        (aset out vi (get binds vv))
                        (aset out vi (get consts vv)))))
                  (result-list-add result-list out)))
              (recur (next ds) (if binds (inc emitted) emitted)))))))
    (when attached
      (apply-attached-preds result-list attached group-vars find-vars consts outer-ctx))
    (finalize-direct-result result-list dedup)))

(defn- direct-program
  "Look up (or compile and cache) the plan's point program for
   [find-vars consts-keys]. Returns the program, or ::none."
  [plan find-vars consts-keys]
  (let [cache (::program-cache (meta plan))
        k [find-vars consts-keys]]
    (if cache
      (or (get @cache k)
          (let [p (or (compile-point-program plan find-vars consts-keys) ::none)]
            (when (< (count @cache) 8)
              (swap! cache assoc k p))
            p))
      (or (compile-point-program plan find-vars consts-keys) ::none))))

(defn execute-plan-prepared
  "Prepared-execution entry for raw-q*: absorb single-tuple rels (scalar/tuple
   :in bindings kept value-free for the plan cache) as per-call consts, run the
   plan's compiled point program when it applies, else rebind the plan and run
   the generic direct executor. Returns the result, or nil when this binding
   shape must fall back to the relation engine."
  [plan db find-vars rels base-consts max-results cancel outer-ctx]
  (let [rel-consts (when (seq rels) (single-tuple-rel-consts rels))]
    (when (and (nil? resource/*max-intermediate-slots*)
               (or (empty? rels) (seq rel-consts)))
      (let [consts (if (seq rel-consts) (merge base-consts rel-consts) base-consts)
            ckeys (into #{} (keys consts))
            prog (direct-program plan find-vars ckeys)]
        (if (and (not= ::none prog)
                 (pss-instance? (:avet db))
                 (pss-instance? (:eavt db))
                 ;; The compiled point program is JVM-only: it was written for and
                 ;; only ever run by the JVM wire server, and on ClojureScript it
                 ;; answered #{} for a single-pattern query once prepared execution
                 ;; became the default. ClojureScript rebinds the plan and runs the
                 ;; generic direct executor below.
                 #?(:clj (not (:attribute-refs? (dbi/-config db))) :cljs false))
          (do (check-cancel! cancel)
              ;; A compiled point program applies attached predicates and hash
              ;; dedup only after its scan.  Bound only the already-distinct,
              ;; filter-free variant.
              (run-point-program prog db consts
                                 (when (and (nil? (:dedup prog))
                                            (empty? (:attached prog)))
                                   max-results)
                                 cancel (assoc outer-ctx :consts consts)))
          (let [plan' (if (seq rel-consts) (bind-plan-consts plan rel-consts) plan)]
            (when plan'
              (execute-plan-direct plan' db find-vars max-results consts
                                   cancel outer-ctx))))))))

(defn execute-plan-direct-rel
  "Execute a fusable plan using the fast direct path, but return a Relation
   instead of a HashSet. This bridges the gap: queries that need aggregates,
   pull, :with, or other post-processing still get the fused scan speed
   instead of the slow per-clause Relation pipeline.
   cancel: optional IDeref; see execute-plan-direct.
   Returns nil when the plan or index is ineligible. Once scanning starts,
   errors propagate to the caller so predicates are evaluated only once per attempt."
  [plan db cancel & [context]]
  (let [ops (:ops plan)
        groups (filterv #(#{:entity-group :pattern-scan} (:op %)) ops)]
    (when (and (nil? resource/*max-intermediate-slots*)
               (not (:has-passthrough? plan))
               ;; direct-rel only handles pure group plans — no predicates/functions
               ;; (unlike execute-plan-direct which has post-filter machinery)
               (seq ops)
               (every? #(#{:entity-group :pattern-scan} (:op %)) ops)
               (not-any? :source ops)
               ;; single-group only (multi-group needs more work)
               (= 1 (count groups))
               ;; A group with no free var (every position ground, typically
               ;; because :in consts were folded in) is a pure existence test.
               ;; The fused scan emits one tuple PER EMITTED VAR, so with none
               ;; it emits nothing whether or not the datom exists — a
               ;; zero-tuple relation, which reads as "no solution" and
               ;; annihilates the result. Hand those to execute-plan, which
               ;; represents the satisfied case as one empty tuple.
               (every? #(seq (:vars %)) groups))
      (let [ti (temporal-info db)]
        (when (direct-index? (or (:origin-db ti) db))
          (let [all-vars (vec (distinct (mapcat :vars groups)))
                g (first groups)
                scan-op (entity-group-scan-op g)
                merge-ops (entity-group-merge-ops g)
                result-list (make-result-list 4000)]
            (execute-group-direct db scan-op merge-ops all-vars nil
                                  result-list nil 0 nil 0 -1 nil
                                  :temporal ti :pipeline (:pipeline g)
                                  :cancel cancel)
            ;; Apply attached predicates (group-level filters from Step 4c)
            (when-let [attached (seq (:attached-preds g))]
              (let [var-index (into {} (map-indexed (fn [i v] [v i])) all-vars)]
                (post-filter-preds result-list (vec attached) var-index context)))
            ;; Convert to Relation: attrs = {var-sym → column-index}, tuples = vec of Object[]
            (let [attrs (into {} (map-indexed (fn [i v] [v i]) all-vars))
                  tuples #?(:clj (vec (.toArray ^java.util.ArrayList result-list))
                            :cljs (vec result-list))]
              (rel/->Relation attrs tuples))))))))

(defn- entity-slots-for-clauses
  "Entity comparisons performed by a compiled relation join."
  [db clause merge-ops]
  (let [add-clause-vars
        (fn [s [e a v tx]]
          (cond-> s
            (and (symbol? e) (analyze/free-var? e)) (assoc e :entity)
            (and (some? tx) (symbol? tx) (analyze/free-var? tx)) (assoc tx :entity)
            (and (symbol? v) (analyze/free-var? v)
                 (dbu/db? db)
                 (rel/ref-slot? db a)) (assoc v :entity)))]
    (reduce (fn [s mop] (add-clause-vars s (:clause mop)))
            (let [[_ a v] clause]
              (cond-> (add-clause-vars {} clause)
                (and (dbu/db? db) (empty? merge-ops) (analyze/free-var? a))
                (assoc a :attribute)
                (and (dbu/db? db) (empty? merge-ops) (analyze/free-var? a)
                     (analyze/free-var? v) (not= a v))
                (assoc v a)))
            merge-ops)))

;; ---------------------------------------------------------------------------
;; Relation-based execution (fallback path for predicates, functions, etc.)

#?(:clj
   (defn- probe-value-rows
     "How many datoms `k` value-position probe keys select on `resolved-a`, or nil when
      that cannot be told cheaply.

      A probe KEY is not a ROW. An entity key selects about one datom of an attribute; a
      value key selects every entity that has that value, which is anything from one to
      the whole attribute. `parameterize-entity-group` compares this score with the current
      scan's row estimate, so the two must be in the same unit. They were not: measured on
      300k entities, `[?e :item/name \"n7\"]` (15 rows) lost the scan slot to
      `[?e :item/kind ?kind]` probed by TWO kinds, because 2 < 15 — and the two kinds
      select 100k entities. 40 ms a query instead of well under one (#1107).

      Counted exactly on AVET, which is O(log n) per value with subtree counts: up to
      `sample` values, scaled to `k`. Without counts there is no cheap answer and the
      rotation is declined — the planned driver stays."
     [db resolved-a probe-values k]
     (let [avet (:avet db)]
       (when (and avet (di/-has-subtree-counts? avet))
         (let [^objects vs (probe-set-sorted-seek-array probe-values)
               n (alength vs)
               sample (min n 8)
               ;; spread over the value range rather than the first few, which are neighbours
               step (max 1 (quot n sample))
               total (loop [i 0 taken 0 acc 0]
                       (if (or (>= i n) (>= taken sample))
                         acc
                         (recur (+ i step) (inc taken)
                                (+ acc (long (di/-count-slice avet
                                                              (datom e0 resolved-a (aget vs i) tx0)
                                                              (datom emax resolved-a (aget vs i) txmax)
                                                              datom/cmp-datoms-av-only))))))]
           (long (Math/ceil (* (double total) (/ (double (long k)) (double sample))))))))))

(defn- bound-probe-score
  "Return the number of ROWS `op` would produce when driven as an index seek from the
   distinct upstream keys bound to it, or nil when executing it as a scan would still
   walk/filter its full extent (or the row count cannot be told; see `probe-value-rows`).

   This deliberately uses the same eligibility and cost threshold as
   `scan-datoms`: choosing a different entity-group driver must not turn a
   selective merge into thousands of point seeks that are dearer than the
   existing sequential scan."
  [db op rels]
  #?(:clj
     (let [[_ a _] (:clause op)
           resolved-a (when (and (some? a) (not (symbol? a))) (resolve-attr db a))
           scan-n (long (or (:estimated-card op) 0))]
       (when (and (pos? scan-n) (some? resolved-a))
         (when-let [probe (pattern-probe-set db db (:clause op) resolved-a rels scan-n)]
           (let [k (long (probe-set-size (:values probe)))
                 field (int (:field probe))
                 seek-index (if (== field 2) (:avet db) (:eavt db))]
             (when (and (:seekable? probe)
                        (pss-instance? seek-index)
                        (< (* k (long probe-driven-threshold)) scan-n))
               (if (== field 0)
                 k
                 (probe-value-rows db resolved-a (:values probe) k)))))))
     ;; Probe sets and persistent-set forward cursors are JVM-only. CLJS keeps
     ;; the existing scan driver, matching scan-datoms' full-scan fallback.
     :cljs nil))

(defn- parameterize-entity-group
  "Choose an entity-group's driving pattern again from ACTUAL upstream
   bindings.

   Group assembly chooses a driver before an earlier group has produced its
   join values.  Consequently a broad existence pattern can become the scan
   while an indexed `[?child :parent/id ?parent-id]` is frozen as a per-entity
   merge.  Once `?parent-id` is bound, that shape is structurally backwards:
   it scans every child and only then checks the parent id.

   When one of the ordinary merge patterns can perform a selective EAVT/AVET
   point seek from the live relation, rotate it into the scan slot.  The old
   scan remains an ordinary same-entity merge, so cardinality, repeated-value
   equality, and duplicate/fan-out semantics are still handled by the existing
   fused relation + `collapse-rels` machinery.  We intentionally decline:

   * optional and anti merges (they cannot drive without changing semantics),
   * a scan whose predicate pushdown would be lost after rotation, and
   * a variable-attribute old scan (not executable as an EAVT merge).

   LIMIT demand is likewise unaffected: multi-group relation execution remains
   materialized and the final distinct/order/offset/limit stage owns demand."
  [db scan-op merge-ops rels]
  (if (or (empty? rels)
          (seq (:pushdown-preds scan-op))
          (not (plan/can-be-merge? scan-op)))
    [scan-op merge-ops]
    (let [current-score (long (or (bound-probe-score db scan-op rels)
                                  (:estimated-card scan-op)
                                  #?(:clj Long/MAX_VALUE :cljs js/Number.MAX_SAFE_INTEGER)))
          candidates
          (keep-indexed
           (fn [i op]
             (when (and (not (:optional? op))
                        (not (:anti? op))
                        (plan/can-be-merge? op))
               (when-let [score (bound-probe-score db op rels)]
                 (when (< (long score) current-score)
                   [score i op]))))
           merge-ops)]
      (if-let [[_ i new-scan] (when (seq candidates)
                                (apply min-key first candidates))]
        [(assoc new-scan :join-method :scan)
         (assoc merge-ops i (assoc scan-op :join-method :lookup))]
        [scan-op merge-ops]))))

(defn- execute-fused-scan-rel
  "Execute an entity-group as a fused scan, returning a Relation."
  [db scan-op merge-ops context]
  (let [[scan-op merge-ops] (parameterize-entity-group db scan-op merge-ops (:rels context))
        ;; only ever called on a plain DB (the caller tests for PSS indexes)
        [scan-op merge-ops] (current-db-added scan-op merge-ops)
        cancel (:cancel context)
        {:keys [clause index pushdown-preds]} scan-op
        [e a v tx] clause
        resolved-a (when (and (some? a) (not (symbol? a))) (resolve-attr db a))
        resolved-e (when (and (some? e) (not (symbol? e)) (number? e)) #?(:clj (long e) :cljs e))
        pushdown-bounds (scan-pushdown-bounds clause pushdown-preds)
        [from-datom to-datom] (compute-slice-bounds clause index pushdown-bounds resolved-a resolved-e)
        db-index (get db index)
        ground-filter (build-ground-filter clause index)
        scan-var-map (rel/var-mapping clause (range))
        strict-filter (build-strict-filter (:strict-preds pushdown-bounds) 2)
        eavt-pss (:eavt db)
        n-merges (count merge-ops)
        merge-attrs (to-array (mapv (fn [op] (let [ma (second (:clause op))]
                                               (when (and (some? ma) (not (symbol? ma)))
                                                 (resolve-attr db ma))))
                                    merge-ops))
        merge-v-ground (to-array (mapv (fn [op] (let [mv (get (:clause op) 2)]
                                                  (boolean (and (some? mv) (not (symbol? mv))))))
                                       merge-ops))
        merge-v-vals (to-array (mapv (fn [op] (let [mv (get (:clause op) 2)]
                                                (when (and (some? mv) (not (symbol? mv))) mv)))
                                     merge-ops))
        merge-anti (to-array (mapv #(boolean (:anti? %)) merge-ops))
        ;; Shared-variable equality obligations (see the `eq-none` block).
        [^ints merge-eq-v ^ints merge-eq-tx] (merge-eq-slots merge-ops clause)
        ;; Merge datoms of the CURRENT partial row, so an obligation can name an
        ;; earlier merge's slot. `process-merges` descends depth-first writing
        ;; slot mi before recursing, so slots < mi are always current.
        ^objects merge-datoms #?(:clj (object-array n-merges) :cljs (make-array n-merges))

        e-var (first clause)
        base-attrs (reduce-kv (fn [m k v]
                                (if (and (symbol? k) (analyze/free-var? k))
                                  (assoc m k v) m))
                              {} scan-var-map)
        ;; Output columns + which merge positions actually APPEND one. A merge
        ;; position that repeats an already-bound variable is a constraint, not
        ;; a new column (it is now enforced by the obligation above), and an
        ;; anti merge binds nothing at all. Appending for those while out-attrs
        ;; skipped them shifted every later column by one.
        [out-attrs ^objects merge-emit-v ^objects merge-emit-tx]
        (let []
          (loop [i 0 attrs base-attrs idx 4 ev (transient []) et (transient [])]
            (if (>= i n-merges)
              [attrs (to-array (persistent! ev)) (to-array (persistent! et))]
              (let [mop (nth merge-ops i)
                    c (:clause mop)
                    mv (get c 2)
                    mtx (get c 3)
                    binds? (not (:anti? mop))
                    new-v? (boolean (and binds? (symbol? mv) (analyze/free-var? mv)
                                         (not (contains? attrs mv))))
                    attrs (cond-> attrs new-v? (assoc mv (inc idx)))
                    idx (cond-> idx new-v? inc)
                    new-tx? (boolean (and binds? (some? mtx) (symbol? mtx) (analyze/free-var? mtx)
                                          (not (contains? attrs mtx))))
                    attrs (cond-> attrs new-tx? (assoc mtx (inc idx)))
                    idx (cond-> idx new-tx? inc)
                    ;; This executor runs on a current database, where every
                    ;; datom is an assertion: a merge's `added` variable reads
                    ;; the scan's flag (tuple slot 4), which is always true.
                    madded (get c 4)
                    attrs (cond-> attrs
                            (and binds? (symbol? madded) (analyze/free-var? madded)
                                 (not (contains? attrs madded)))
                            (assoc madded 4))]
                (recur (inc i) attrs idx (conj! ev new-v?) (conj! et new-tx?))))))

        ;; Check for entity-filter from upstream secondary index searches
        entity-filter (get (:entity-filters context) e-var)

        ;; Short-circuit: empty entity-filter means no results possible
        empty-filter? (and entity-filter
                           #?(:clj (zero? (es/entity-bitset-cardinality entity-filter))
                              :cljs false))]
    (if empty-filter?
      (let [out-rel (rel/->Relation out-attrs [])
            merged (rel/collapse-rels (:rels context) out-rel)]
        [(-> context (assoc :rels merged) (assoc :unique-results? true))
         (inc (count merge-ops))])
      (let [;; SIP retrieval: drive the scan from the currently-bound context
            ;; relations (index seek / semi-join filter / full scan) via the
            ;; shared `scan-datoms` seam. The merge below runs once per emitted
            ;; scan datom, so restricting the scan to the bound entities/values
            ;; is what keeps an :in-bound join O(bound) rather than O(attribute).
            filtered-datoms (cond->> (scan-datoms db clause index pushdown-preds
                                                  (:rels context) (:estimated-card scan-op)
                                                  #?@(:cljs [{:sync? true}]))
                              ground-filter (filter ground-filter)
                              strict-filter (filter strict-filter))

            ;; `get-else` (`:optional?`) is single-valued (see execute-group-direct)
            ;; — never card-many, regardless of the attribute's cardinality.
            merge-card-many (to-array (mapv (fn [op]
                                              (and (not (:optional? op))
                                                   (not (get-in op [:schema-info :card-one?] true))))
                                            merge-ops))
            acc (make-result-list 2000)
            _ (letfn [(process-merges [scan-d eid mi tuple]
                        (if (>= mi n-merges)
                          (result-list-add acc tuple)
                          (let [anti? (aget merge-anti mi)
                                ra (aget merge-attrs mi)
                                vg? (aget merge-v-ground mi)
                                vgv (aget merge-v-vals mi)
                                card-many? (aget merge-card-many mi)
                                has-v-var? (aget merge-emit-v mi)
                                has-tx-var? (aget merge-emit-tx mi)]
                            (if card-many?
                          ;; Card-many: iterate ALL matching datoms
                              (let [from-d (datom eid ra (when vg? vgv) tx0)
                                    to-d (datom eid ra (when vg? vgv) txmax)
                                    slice (di/-slice (:eavt db) from-d to-d :eavt)]
                                (if anti?
                                  (let [eq-v (aget merge-eq-v mi)
                                        eq-tx (aget merge-eq-tx mi)]
                                    (when (not-any? (fn [^Datom d] (merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d merge-datoms)) slice)
                                      (process-merges scan-d eid (inc mi) tuple)))
                                  (let [eq-v (aget merge-eq-v mi)
                                        eq-tx (aget merge-eq-tx mi)]
                                    (doseq [^Datom d slice]
                                      (when (merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d merge-datoms)
                                        (aset merge-datoms mi d)
                                        (process-merges scan-d eid (inc mi)
                                                        (cond-> tuple
                                                          has-v-var? (conj (.-v d))
                                                          has-tx-var? (conj (.-tx d)))))))))
                          ;; Card-one: single lookupGE
                              (let [merge-op (nth merge-ops mi)
                                    optional? (:optional? merge-op)
                                    ;; An optional merge is SINGLE-VALUED: `get-else` returns the
                                    ;; entity's FIRST datom for the attribute, whatever the attribute's
                                    ;; cardinality or the temporal view — the plan forces card-one for
                                    ;; `:optional?` for exactly that reason. So BOTH questions — is the
                                    ;; attribute present, and does its value satisfy the obligations —
                                    ;; have to be answered about THAT datom. Seeking at `vgv` instead
                                    ;; asks "does SOME datom equal vgv", which admits a second card-many
                                    ;; value (or a later history version) the entity holds but `get-else`
                                    ;; would never return; and a real value sorting BEFORE vgv is skipped
                                    ;; entirely, so the attribute reads as absent and the default is
                                    ;; planted over it. One seek at the entity's first datom answers
                                    ;; both. v-ground is an OBLIGATION here rather than presence: the
                                    ;; planner substitutes a bound output variable into it.
                                    ;;
                                    ;; An anti merge is a negation, not a `get-else`, so it keeps the
                                    ;; value-seeded seek.
                                    single? (and optional? (not anti?))
                                    ^Datom d (pss-lookup-ge eavt-pss (datom eid ra (when-not single? vgv) tx0))
                                    eq-v (aget merge-eq-v mi)
                                    eq-tx (aget merge-eq-tx mi)
                                    found? (and d (merge-datom-match? d eid ra vg? vgv eq-v eq-tx scan-d merge-datoms))
                                    present? (and single? d
                                                  (== (.-e d) eid)
                                                  (= (.-a d) ra))]
                                (cond
                                  anti?
                                  (when (not found?)
                                    (process-merges scan-d eid (inc mi) tuple))

                                  found?
                                  (do (aset merge-datoms mi d)
                                      (process-merges scan-d eid (inc mi)
                                                      (cond-> tuple
                                                        has-v-var? (conj (.-v d))
                                                        has-tx-var? (conj (.-tx d)))))

                                  ;; present, but its value fails an obligation
                                  present? nil

                                  ;; Optional merge (get-else): absent, so the
                                  ;; default stands in — and must itself satisfy
                                  ;; the obligations a real value would.
                                  optional?
                                  (let [dv (:default-value merge-op)
                                        dd (datom eid ra dv tx0)]
                                    (when (and (or (not vg?) (val-eq? dv vgv))
                                               (eq-ok? eq-v dv dd scan-d merge-datoms)
                                               (eq-ok? eq-tx (datom/datom-tx dd) dd scan-d merge-datoms))
                                      (aset merge-datoms mi dd)
                                      (process-merges scan-d eid (inc mi)
                                                      (cond-> tuple
                                                        has-v-var? (conj dv)
                                                        has-tx-var? (conj 0)))))))))))]
                (run! (fn [^Datom scan-d]
                        (check-cancel! cancel)
                        #?(:clj
                           (when (or (nil? entity-filter)
                                     (es/entity-bitset-contains? entity-filter (.-e scan-d)))
                             (process-merges scan-d (.-e scan-d) (int 0)
                                             [(.-e scan-d) (.-a scan-d) (.-v scan-d) (.-tx scan-d) (datom/datom-added scan-d)]))
                           :cljs
                           (process-merges scan-d (.-e scan-d) (int 0)
                                           [(.-e scan-d) (.-a scan-d) (.-v scan-d) (.-tx scan-d) (datom/datom-added scan-d)])))
                      filtered-datoms))]
        (let [out-rel (rel/->Relation out-attrs #?(:clj (vec (.toArray ^java.util.ArrayList acc))
                                                   :cljs (vec acc)))
              ;; Bind the source and comparison slots so that hash-join inside
              ;; collapse-rels can resolve lookup refs in input relations against
              ;; the correct source db (critical for multi-source queries).
              merged (binding [rel/*implicit-source* db
                               rel/*pattern-slots* (entity-slots-for-clauses db clause merge-ops)]
                       (rel/collapse-rels (:rels context) out-rel))]
          [(-> context
               (assoc :rels merged)
               (assoc :unique-results? true))
           (inc (count merge-ops))])))))

(defn- execute-temporal-group-rel
  "Temporal entity-group / pattern-scan kept on the FUSED fast path. Runs the
   temporal-aware `execute-group-direct` (current+temporal merge, inline tx /
   added / retraction resolution, per-value temporal probe seeks) driven by a
   SIP probe-set from the bound context rels, returning [ctx' consumed] like
   `execute-fused-scan-rel`. Avoids the legacy per-clause `lookup-batch-search`
   fallback that materializes the whole intermediate join then runs one
   temporal-search over it (the cross-product blowup). `temporal` is a non-nil
   `(temporal-info db)`; its :origin-db carries the PersistentSortedSet indexes.

   Cross-platform: its callees (execute-group-direct, the temporal merge path) are
   cljc; only the result-list drain differs (JVM ArrayList .toArray vs the cljs
   #js [] dual, as elsewhere in this ns)."
  [db op context temporal]
  (let [scan-op     (entity-group-scan-op op)
        merge-ops   (entity-group-merge-ops op)
        scan-clause (:clause scan-op)
        index-db    (or (:origin-db temporal) db)
        a           (second scan-clause)
        resolved-a  (when (and (some? a) (not (symbol? a))) (resolve-attr index-db a))
        scan-n      (or (:estimated-card scan-op)
                        (di/estimated-count (:index (dbi/-config index-db)) (get index-db (:index scan-op))))
        ;; SIP probe-set is a JVM-only fast-path optimization (HashSet + ForwardCursor
        ;; seeks). On cljs fall back to a full temporal scan — slower but identical
        ;; results, since the probe only restricts the scan to already-bound values.
        probe       #?(:clj  (pattern-probe-set db index-db scan-clause resolved-a (:rels context) scan-n)
                       :cljs nil)
        ;; Project to ALL free vars across the scan + merge clauses (mirroring
        ;; execute-fused-scan-rel's out-attrs), NOT (:vars op). (:vars op) is the
        ;; group's declared interface and can omit the entity var (e.g. ?c when it
        ;; is not in :find), but downstream ops — get-else / predicates / further
        ;; joins — reference those clause vars, so the fused tuples must carry them.
        find-vars   (vec (distinct (filter #(and (symbol? %) (analyze/free-var? %))
                                           (concat scan-clause
                                                   ;; an anti-merge binds nothing:
                                                   ;; its variables are local to
                                                   ;; the negation and it leaves
                                                   ;; no datom to read them from
                                                   (mapcat :clause (remove :anti? merge-ops))))))
        ;; A group with no free var at all — every position ground, typically
        ;; after the :in fold — is a pure EXISTENCE test. The fused scan emits
        ;; one tuple per emitted var, so with none it emitted nothing whether
        ;; or not the datoms were there, and the group read as unsatisfied:
        ;; `(not [100 :tag :red])` failed to exclude under as-of/history where
        ;; it excludes correctly on the current db. The collect-set fires once
        ;; per full match, BEFORE the var-gated emit, so it answers the only
        ;; question a column-less group has: did anything match?
        ground-only? (empty? find-vars)
        exists-set  (when ground-only? (make-probe-set 4))
        result-list (make-result-list 4000)]
    (execute-group-direct db scan-op merge-ops find-vars nil
                          result-list
                          (when probe (:values probe)) (if probe (int (:field probe)) (int 0))
                          exists-set 0 -1 nil
                          :temporal temporal :pipeline (:pipeline op)
                          :cancel (:cancel context))
    (let [attrs   (into {} (map-indexed (fn [i v] [v i]) find-vars))
          out-rel (if ground-only?
                    ;; unit relation when satisfied, empty when not
                    (if (pos? (probe-set-size exists-set)) (rel/unit-rel) (rel/empty-rel))
                    (rel/->Relation attrs #?(:clj  (vec (.toArray ^java.util.ArrayList result-list))
                                             :cljs (vec result-list))))
          merged  (binding [rel/*implicit-source* db
                            rel/*pattern-slots* (entity-slots-for-clauses db scan-clause merge-ops)]
                    (rel/collapse-rels (:rels context) out-rel))]
      [(-> context (assoc :rels merged) (assoc :unique-results? true))
       (inc (count merge-ops))])))

;; ---------------------------------------------------------------------------
;; OR / NOT execution (Relation-based fallback)

(def ^:private branch-true
  "A branch that constrains none of the OR's visible vars but HAS a solution:
   it holds for every outer row, so the whole disjunction does."
  ::branch-true)

(def ^:private branch-false
  "A branch that constrains none of the OR's visible vars and has NO solution:
   it contributes nothing, and if every branch is like this the disjunction
   is false for every outer row."
  ::branch-false)

(defn- or-branch-rel
  "Reduce one completed or/or-join branch to a relation over `vars`, or to
   branch-true / branch-false when it has no column among them.

   The boolean cases are the ones the const fold creates: `(or-join [?E] [?E
   :tag :green])` with ?E supplied through :in becomes the fully-ground
   `[101 :tag :green]`, whose relation has no columns. rel/limit-rel maps
   BOTH outcomes to nil, and nil read as \"no such branch\" — so an
   unsatisfied branch silently made the disjunction TRUE."
  [branch-ctx vars]
  (let [rels (:rels branch-ctx)]
    (if (empty? rels)
      ;; Nothing bound and nothing failed — vacuously satisfied. (Also keeps
      ;; `reduce rel/hash-join` off an empty seq, which throws on arity 0.)
      branch-true
      (let [joined (reduce rel/hash-join rels)]
        (or (rel/limit-rel joined vars)
            (if (pos? (count (:tuples joined)))
              branch-true
              branch-false))))))

(defn- combine-or-branches
  "Fold branch outcomes back into ctx. Any satisfied column-less branch makes
   the disjunction hold everywhere; otherwise the column-bearing branches
   union as before; failing that, an all-false disjunction annihilates the
   context via a zero-tuple relation — the same shape the base engine builds
   for an unsatisfied ground clause."
  [ctx op branch-rels]
  ;; A Relation is a record, so `map?` separates it from the two keywords
  ;; without needing the type imported on both platforms.
  (let [valid (filterv map? branch-rels)]
    ;; A column-less branch beside a column-bearing one means some branch fails
    ;; to bind a declared var — an ill-formed disjunction. The base engine says
    ;; so ("Can't sum relations with different attrs"); short-circuiting on the
    ;; column-less one instead would fabricate nils for the declared var.
    (when (and (seq valid) (some #{branch-true branch-false} branch-rels))
      (log/raise "Can't sum relations with different attrs in " (:clause op)
                 {:error :query/where :form (:clause op)}))
    (cond
      (some #(= branch-true %) branch-rels) ctx
      ;; The branches saw projected copies of the caller's bindings. Multiple
      ;; outer rows may have the same visible key, and several branches can
      ;; produce the same binding. Joining those copies back to the caller
      ;; would multiply each outer row again at every disjunction.
      (seq valid) (update ctx :rels rel/collapse-rels (rel/distinct-rel (reduce rel/sum-rel valid)))
      (some #(= branch-false %) branch-rels)
      (update ctx :rels rel/collapse-rels (rel/empty-rel))
      :else ctx)))

(defn- execute-or [db op ctx]
  ;; Project to OR's visible vars — critical for rules where branches
  ;; introduce auto-generated temp vars.
  ;;
  ;; Use `limit-context` for both or and or-join. Without it
  ;; every branch was handed the FULL relation set, including relations sharing
  ;; no variable with the branch — and `hash-join` on an empty common-attribute
  ;; set degenerates to a Cartesian product (`tuple-key-fn` over zero getters
  ;; returns one constant key, so every left tuple matches every right tuple).
  ;; `limit-rel` then reprojects the columns WITHOUT touching `:tuples`, so the
  ;; duplicate copies survive into the enclosing scope and the next nested OR
  ;; multiplies them again. Three nested OR levels therefore cost |in|^3.
  ;; The previous `(assoc ctx :rels (:rels ctx))` was a no-op.
  (let [vars (if (= :or-join (:op op)) (:join-vars op) (:vars op))
        limited-ctx (rel/limit-context ctx vars)]
    (combine-or-branches
     ctx op
     (mapv #(or-branch-rel (execute-plan % limited-ctx db) vars) (:branches op)))))

(defn- negation-input [ctx op]
  ;; Even an all-constant query starts with one empty row to constrain.
  (let [outer (if (seq (:rels ctx)) (reduce rel/hash-join (:rels ctx)) (rel/unit-rel))
        seed (assoc ctx :rels [outer])]
    [outer (if (= :not-join (:op op)) (rel/limit-context seed (:join-vars op)) seed)]))

(defn- finish-negation [ctx op join-rel neg-ctx]
  (if (= :not (:op op))
    (let [matches (when (seq (:rels neg-ctx)) (reduce rel/hash-join (:rels neg-ctx)))]
      (assoc ctx :rels [(if matches (rel/subtract-rel join-rel matches) join-rel)]))
    (let [join-vars (:join-vars op)
          neg-rels (:rels neg-ctx)
          ;; Satisfiability is decided on the FULL negation, before projecting
          ;; to the join vars: `limit-context` drops every relation with no
          ;; join-var column -- including the EMPTY one that is the whole
          ;; reason the body has no solution. Dropping it left the body looking
          ;; satisfiable, so `(not-join [?e] [?e :a/flag true] [?o :b/x "gone"])`
          ;; excluded every ?e even though no ?o exists. A negation whose body
          ;; has no solution excludes nothing.
          unsatisfiable? (and neg-ctx (some #(zero? (count (:tuples %))) neg-rels))
          neg-limited (when (and neg-ctx (not unsatisfiable?))
                        (rel/limit-context neg-ctx join-vars))
          neg-join (when (and neg-limited (seq (:rels neg-limited)))
                     (reduce rel/hash-join (:rels neg-limited)))]
      (cond
        ;; Normal case: the join-var columns say WHICH rows to exclude.
        neg-join
        (assoc ctx :rels [(rel/subtract-rel join-rel neg-join)])

        ;; No join-var column survived — `(not-join [?e] [?e :nick _])` with ?e
        ;; supplied through :in folds to the fully-ground `[100 :nick _]`, whose
        ;; relation has no columns at all. Then the negation is a BOOLEAN over
        ;; every row, and limiting to the join vars dropped it: the clause
        ;; silently stopped constraining anything. Satisfied (every relation
        ;; non-empty, so the product has a tuple) excludes every row.
        (and (seq neg-rels) (every? #(pos? (count (:tuples %))) neg-rels))
        (assoc ctx :rels [(rel/->Relation (:attrs join-rel) [])])

        :else (assoc ctx :rels [join-rel])))))

(defn- execute-not [db op ctx]
  (let [[outer seed] (negation-input ctx op)]
    (finish-negation ctx op outer (execute-plan (:sub-plan op) seed db))))

;; ---------------------------------------------------------------------------
;; Recursive rule execution (semi-naive fixpoint with clause versions)

#?(:clj
   (deftype ArrayWrapper [^objects a ^int h]
     Object
     (hashCode [_] h)
     (equals [_ that]
       (and (instance? ArrayWrapper that)
            (java.util.Arrays/equals a ^objects (.-a ^ArrayWrapper that))))))

(defn- tuple-nth
  "Read position `i` of a relation tuple, whichever shape it has.

   Tuples are arrays on most paths but VECTORS out of the fused scan+merge
   path (the scan datom's fields, extended by `conj` per merge). On the JVM
   reading the wrong shape throws; on JS `aget` of a PersistentVector is
   `undefined`, so it silently yields nil — which is how #917 turned a
   recursive rule into a row of nils. Dispatch, always."
  [tuple i]
  #?(:clj (if (instance? object-array-class tuple)
            (aget ^objects tuple (int i))
            (nth tuple i))
     :cljs (if (array? tuple)
             (aget tuple i)
             (nth tuple i))))

(defn- ctx-demand-tuples
  "Distinct value tuples that `ctx` currently binds for `demand-vars`, or nil
   when it does not bind all of them.

   This is the demand a `:rule-lookup` is about to place on the accumulator:
   by the time the op runs, the ops before it in the branch have bound its
   call arguments, so the tuple it is ASKING FOR is already in the context.
   That is the whole trick — the magic-set supplementary rule
   `magic(inputs') :- magic(inputs), body-prefix` is already being evaluated
   as part of the branch, so its result can simply be read off rather than
   derived a second time."
  [rels demand-vars]
  (let [needed (set demand-vars)
        carrying (filterv (fn [r] (some needed (keys (:attrs r)))) rels)]
    (when (seq carrying)
      (let [joined (reduce rel/hash-join carrying)
            attrs (:attrs joined)]
        (when (every? #(contains? attrs %) demand-vars)
          (let [idxs (mapv #(get attrs %) demand-vars)]
            (into #{}
                  (map (fn [t] (mapv (fn [i] (tuple-nth t i)) idxs)))
                  (:tuples joined))))))))

#?(:cljs
   (defn- new-rule-row? [seen row]
     ;; Printed keys depend on print-length and collapse distinct values.
     ;; Use the same typed equality as a relational join.
     (let [key (mapv da/value-key row)]
       (when-not (contains? @seen key)
         (vswap! seen conj key)
         true))))

(defn- rel-dedup-into!
  "Add tuples from rel (projected to head-vars) into seen-set.
   Returns a new Relation containing only the NEW tuples (not already in seen).
   Mutates seen-set."
  [rel head-vars ^java.util.HashSet seen-set]
  (let [attrs (:attrs rel)
        indices #?(:clj (int-array (mapv #(get attrs %) head-vars))
                   :cljs (mapv #(get attrs %) head-vars))
        n-vars #?(:clj (alength indices) :cljs (count indices))
        tuples (:tuples rel)
        delta #?(:clj (java.util.ArrayList.) :cljs #js [])]
    (doseq [tuple tuples]
      (let [projected #?(:clj (let [arr (object-array n-vars)]
                                (dotimes [j n-vars]
                                  (let [idx (aget indices j)]
                                    (aset arr j (if (instance? object-array-class tuple)
                                                  (aget ^objects tuple idx)
                                                  (nth tuple idx)))))
                                arr)
                         ;; Dispatch on the tuple's shape as the JVM branch
                         ;; does: a fused scan+merge branch body emits VECTOR
                         ;; tuples, and `aget` of a PersistentVector on JS is
                         ;; `undefined` rather than an error, so the whole
                         ;; accumulator would fill with nils.
                         :cljs (let [arr (make-array n-vars)
                                     arr? (array? tuple)]
                                 (dotimes [j n-vars]
                                   (let [idx (nth indices j)]
                                     (aset arr j (if arr? (aget tuple idx) (nth tuple idx)))))
                                 arr))
            wrapper #?(:clj (ArrayWrapper. projected (java.util.Arrays/hashCode projected))
                       :cljs projected)]
        (when #?(:clj (.add seen-set wrapper)
                 :cljs (new-rule-row? seen-set projected))
          #?(:clj (.add delta projected)
             :cljs (.push delta projected)))))
    (let [new-attrs (zipmap head-vars (range))
          new-tuples #?(:clj (vec delta) :cljs (vec delta))]
      (rel/->Relation new-attrs new-tuples))))

(defn- rel-from-tuples
  "Create a Relation from raw projected tuples (object arrays) with given var names."
  [vars tuples]
  (rel/->Relation (zipmap vars (range)) tuples))

(defn- execute-branch-plans
  "Execute a list of branch plans (sub-plans), union results, project to output-vars.
   Returns a Relation.

   `pass-through-rels` maps a head var to a one-column Relation holding the
   caller's value(s) for it. A branch whose body never binds that head var (the
   planner marks it in the plan's :pass-through-vars) gets the relation injected
   before execution, so the value is available to the body's own predicates and
   functions and shows up as a column in the branch result."
  ([db plans ctx output-vars]
   (execute-branch-plans db plans ctx output-vars nil))
  ([db plans ctx output-vars pass-through-rels]
   (let [;; A rule body communicates with its caller ONLY through the head vars.
         ;; Every other relation in the caller's context belongs to the caller's
         ;; SCOPE, and a recursive rule's head vars are not renamed — so an outer
         ;; relation over a var that merely SHARES a name with a head var used to
         ;; be hash-joined into the branch as if it were the same variable.
         ;; `[:find ?e ?r :in $ % :where (reach ?e ?r) [?e :nick ?a]]` against
         ;; `[(reach ?a ?b) …]` joined the caller's ?a (nick strings) with the
         ;; rule's ?a (entity ids) and returned nothing at all.
         ;;
         ;; This filter caught only HALF of that fault: a caller relation over a
         ;; non-head var was dropped, but one whose vars are ALL head vars still
         ;; got in — the same capture, and the cause of #911. It is NOT the
         ;; rule's "declared interface": on the recursive path the head-var
         ;; names are INTERNAL (branches are renamed to the rule's own declared
         ;; head vars, `lower.cljc` :463-486, and mapped onto the call args only
         ;; after the fixpoint), so a caller relation sharing those names is
         ;; never the caller's to contribute. The recursive path therefore hands
         ;; in a ctx with no rels at all, and what survives here is only what
         ;; that path injects deliberately: the magic-set demand relation and
         ;; the pass-through relations for head vars no branch body binds.
         head-var? (set output-vars)
         ctx (rel/sub-context ctx (filterv #(every? head-var? (keys (:attrs %)))
                                           (:rels ctx)))
         branch-rels
         (into []
               (keep (fn [plan]
                       (let [ctx' (reduce (fn [c v]
                                            (if-let [r (get pass-through-rels v)]
                                              (update c :rels rel/collapse-rels r)
                                              c))
                                          ctx
                                          (:pass-through-vars plan))
                             result-ctx (execute-plan plan ctx' db)]
                         (when (and result-ctx (seq (:rels result-ctx)))
                           (let [joined (reduce rel/hash-join (:rels result-ctx))]
                             (rel/limit-rel joined output-vars))))))
               plans)]
     (if (seq branch-rels)
       (reduce rel/sum-rel branch-rels)
       (rel/->Relation (zipmap output-vars (range)) [])))))

(defn- compute-magic-info
  "Detect ground call-args for a recursive rule and compute magic set parameters.
   Returns nil if magic sets are not applicable (no ground args, mutual recursion,
   or non-binary rule). When applicable, returns:
   {:ground-positions {pos value}, :head-vars [...], :propagation-pos int}"
  [call-args head-vars scc-rule-names demand-sound?]
  ;; Magic-set optimization is JVM-only — the magic-base-scan / demand-set machinery
  ;; (java.util.HashSet, ArrayList) has :cljs nil bodies, so activating it on cljs
  ;; collapses recursive rules to an EMPTY rel (silently incomplete results). Return
  ;; nil on cljs so they take the correct (slower) full base-branch fixpoint instead.
  #?(:cljs nil
     :clj
     ;; Only apply magic sets to single-rule SCCs with binary head vars, and
     ;; only when demand may soundly be read back out of the derived head tuples
     ;; (`lower/demand-covered-by-base?`). Where it may not, the demand set stops
     ;; growing at values the recursion never navigates to and the fixpoint
     ;; terminates early — answers missing, no error. The plain semi-naive
     ;; fixpoint below assumes nothing about the rule's shape.
     (when (and demand-sound?
                (= 1 (count scc-rule-names))
                (= 2 (count head-vars)))
       (let [ground-positions (into {}
                                    (keep-indexed (fn [i arg]
                                                    (when-not (analyze/free-var? arg)
                                                      [i arg])))
                                    call-args)]
         (when (= 1 (count ground-positions))
           (let [ground-pos (ffirst ground-positions)
                 prop-pos (if (= ground-pos 0) 1 0)]
             {:ground-positions ground-positions
              :propagation-pos prop-pos}))))))

(defn- values-rel
  "One-column Relation binding `head-var` to each of `values` — the shape the
   base engine gives a scalar `:in` binding (query/in->rel, BindScalar)."
  [head-var values]
  (rel/->Relation {head-var 0}
                  (mapv (fn [v]
                          (doto #?(:clj (object-array 1) :cljs (make-array 1))
                            (aset 0 v)))
                        values)))

(defn- tuples-rel
  "Relation binding `vars` positionally to each tuple in `tuples`.

   The n-column sibling of `values-rel`: array tuples, because that is what the
   join path expects. Used to inject a DEMAND relation over a rule's input head
   vars, so a branch body evaluates once per demanded input tuple instead of
   once for the caller's single binding."
  [vars tuples]
  (rel/->Relation (zipmap vars (range))
                  (mapv (fn [t]
                          (let [n (count t)
                                a #?(:clj (object-array n) :cljs (make-array n))]
                            (dotimes [i n] (aset a i (nth t i)))
                            a))
                        tuples)))

(defn- call-arg-rel
  "The caller's binding for a rule head var, as a one-column Relation named by
   the head var. `call-arg` is the argument the rule was called with at that
   head var's position: a constant, a var the query already pinned to a constant
   (:consts), or a var bound by an outer relation — at most one, since
   `collapse-rels` keeps every var in a single rel. Returns nil when the caller
   has no binding either — the head var is then unconstrained on both sides and
   only the relational engine can evaluate the rule."
  [ctx head-var call-arg]
  (cond
    (not (analyze/free-var? call-arg))
    (values-rel head-var [call-arg])

    (contains? (:consts ctx) call-arg)
    (values-rel head-var [(get (:consts ctx) call-arg)])

    :else
    (when-let [rel (first (filter #(contains? (:attrs %) call-arg) (:rels ctx)))]
      (let [idx (get (:attrs rel) call-arg)]
        (values-rel head-var (distinct (map #(get % idx) (:tuples rel))))))))

(defn- resolve-pass-through-rels
  "Resolve every pass-through head var of the called rule's branch plans (see
   `plan-rule-op`) against the call site. Returns {head-var Relation}, or
   :unresolvable when some pass-through var has no caller binding to take —
   including any pass-through var in a *mutually* recursive SCC partner, which
   is not the rule being called and so has no call args at all. The caller then
   falls back to the relational engine, which handles these rules directly.
   Returns nil when no branch has pass-through vars (the common case)."
  [ctx scc-rule-plans rule-name call-args head-vars]
  (let [needed (fn [rn]
                 (let [{:keys [base-plans rec-clause-versions]} (get scc-rule-plans rn)]
                   (into #{} (mapcat :pass-through-vars) (concat base-plans rec-clause-versions))))
        others (into #{} (mapcat needed) (remove #{rule-name} (keys scc-rule-plans)))
        mine (needed rule-name)
        hv->call-arg (zipmap head-vars call-args)]
    (cond
      (seq others) :unresolvable
      (empty? mine) nil
      :else (reduce (fn [acc hv]
                      (if-let [r (and (contains? hv->call-arg hv)
                                      (call-arg-rel ctx hv (get hv->call-arg hv)))]
                        (assoc acc hv r)
                        (reduced :unresolvable)))
                    {} mine))))

(defn- inject-magic-relation
  "Add a magic demand relation to the context that constrains head-var at
   ground-pos to only values in the demand set."
  [ctx head-vars ground-pos ^java.util.HashSet demand-set]
  (let [demand-var (nth head-vars ground-pos)
        demand-tuples #?(:clj (let [result (java.util.ArrayList. (.size demand-set))
                                    iter (.iterator demand-set)]
                                (while (.hasNext iter)
                                  (let [arr (object-array 1)]
                                    (aset arr 0 (.next iter))
                                    (.add result arr)))
                                (vec result))
                         :cljs (let [result #js []]
                                 (.forEach demand-set
                                           (fn [v]
                                             (let [arr (make-array 1)]
                                               (aset arr 0 v)
                                               (.push result arr))))
                                 (vec result)))
        demand-rel (rel/->Relation {demand-var 0} demand-tuples)]
    (update ctx :rels rel/collapse-rels demand-rel)))

(defn- delta-driven-expand
  "For the recursive clause [?x :attr ?t] (follows-DELTA ?t ?y):
   Instead of scanning all edges and hash-joining with delta,
   iterate delta tuples and do reverse index lookups.
   For each (?t_val, ?y_val) in delta, find all ?x where [?x :attr ?t_val]
   using AVET index, producing (?x, ?y_val) output tuples.

   head-vars: [?x ?y] — the rule head variables
   attr: the :follows attribute keyword/id
   delta-rel: Relation with delta tuples from previous iteration
   join-pos: position in delta tuples that joins with the index (the ?t position)
   output-pos: position in delta tuples that propagates to output (the ?y position)"
  [db head-vars attr delta-rel join-pos output-pos]
  #?(:clj
     (when (and attr (seq (:tuples delta-rel)))
       ;; Resolve AVET through any temporal wrapper (see magic-base-scan): on a
       ;; temporal DB the :avet lives on the origin-db and the slice needs the
       ;; current+temporal merge + time-point post-process via build-scan-slice.
       (let [ti (temporal-info db)
             index-db (if ti (:origin-db ti) db)
             avet-pss (:avet index-db)
             result (java.util.ArrayList.)
             tuples (:tuples delta-rel)]
         (doseq [tuple tuples]
           (let [t-val (if (instance? object-array-class tuple)
                         (aget ^objects tuple (int join-pos))
                         (nth tuple join-pos))
                 y-val (if (instance? object-array-class tuple)
                         (aget ^objects tuple (int output-pos))
                         (nth tuple output-pos))
                 ;; Reverse lookup: find all entities where :attr = t-val
                 from-datom (datom e0 attr t-val tx0)
                 to-datom (datom emax attr t-val txmax)
                 slice (build-scan-slice db avet-pss from-datom to-datom :avet ti index-db attr)]
             (doseq [^Datom sd slice]
               (when (and (= (.-a sd) attr) (= (.-v sd) t-val))
                 (let [arr (object-array 2)
                       eid (.-e sd)]
                   (aset arr 0 (Long/valueOf eid))   ;; ?x = entity that follows t-val
                   (aset arr 1 y-val)      ;; ?y = propagated from delta
                   (.add result arr))))))
         (when (pos? (.size result))
           (rel/->Relation (zipmap head-vars (range)) (vec result)))))
     :cljs nil))

(defn- magic-base-scan
  "Directly scan edges for the newly demanded entities using EAVT point lookups
   — the demand relation's delta step. `batch` holds only first-time demand
   values (admission into the demand index is the dedup), so each entity is
   scanned exactly once and total base work stays O(|demand|) across the whole
   fixpoint. Much faster than re-executing the full base branch plan.
   Only works for simple binary base patterns like [?x :attr ?y]."
  [db head-vars attr ^java.util.ArrayList batch]
  #?(:clj
     (when (and attr (pos? (.size batch)))
       ;; Resolve the EAVT index through any temporal wrapper: AsOfDB/SinceDB/
       ;; HistoricalDB carry no :eavt of their own (it lives on the origin-db),
       ;; and the slice must merge current+temporal history and post-process by
       ;; the time-point. build-scan-slice is the one seam that does this; it is a
       ;; plain passthrough slice for a regular DB (ti = nil).
       (let [ti (temporal-info db)
             index-db (if ti (:origin-db ti) db)
             eavt-pss (:eavt index-db)
             result (java.util.ArrayList.)
             iter (.iterator batch)]
         (while (.hasNext iter)
           (let [e (.next iter)
                 from-datom (datom (if (number? e) (long e) e) attr nil tx0)
                 to-datom (datom (if (number? e) (long e) e) attr nil txmax)
                 slice (build-scan-slice db eavt-pss from-datom to-datom :eavt ti index-db attr)]
             (doseq [^Datom sd slice]
               (when (and (= (.-e sd) e) (= (.-a sd) attr))
                 (let [arr (object-array 2)
                       eid (.-e sd)]
                   (aset arr 0 (Long/valueOf eid))
                   (aset arr 1 (.-v sd))
                   (.add result arr))))))
         (when (pos? (.size result))
           (rel/->Relation (zipmap head-vars (range)) (vec result)))))
     :cljs nil))

(defn- magic-base-scan-general
  "Demand-restricted base evaluation for the magic-set fixpoint, correct for ANY
   base shape — value-join (`[?a :id ?x][?c :id ?x]`), multi-branch, or non-ref
   edge — unlike the single-ref-edge `magic-base-scan` point-lookup (which feeds a
   demand entity into the EAVT entity slot and maps [entity value] onto the head
   vars, breaking whenever the propagated head var is not the scanned attr's value).

   Runs ALL base branch plans with the ground head var constrained to the batch
   of newly demanded entities via `inject-magic-relation`. Range-restricted
   datalog guarantees every base branch binds both head vars, so the injected
   demand relation always shares the ground var and hash-joins (never a
   Cartesian product). `batch` holds only first-time demand values, so each is
   base-evaluated exactly once and the base stays O(demand) across the whole
   fixpoint. Returns a Relation or nil when there is nothing new."
  [db base-plans head-vars ground-pos ^java.util.ArrayList batch ctx pass-rels]
  #?(:clj
     (when (pos? (.size batch))
       (let [demand' (java.util.HashSet. batch)
             ctx' (inject-magic-relation ctx head-vars ground-pos demand')]
         (execute-branch-plans db base-plans ctx' head-vars pass-rels)))
     :cljs nil))

(defn- extract-demand-values
  "Derive the demand relation's next delta: values at the propagation position
   of new tuples enter the demand index, and FIRST-TIME values are also pushed
   onto `new-batch` — the batch the next iteration's base scan consumes. This
   is the magic rule `magic(?m) :- magic(?c), edge(?c,?m)` evaluated
   incrementally: O(1) per value, never re-walking the accumulated demand."
  [delta-rel prop-pos ^java.util.HashSet demand-set ^java.util.ArrayList new-batch]
  (let [tuples (:tuples delta-rel)]
    (doseq [tuple tuples]
      (let [v #?(:clj (if (instance? object-array-class tuple)
                        (aget ^objects tuple (int prop-pos))
                        (nth tuple prop-pos))
                 :cljs (aget tuple prop-pos))]
        (when (.add demand-set v)
          (.add new-batch v))))))

(defn- rule-call-tuples
  "Match literals before renaming or dropping accumulator columns."
  [tuples checks]
  (if (seq checks)
    (filterv (fn [row]
               (every? (fn [[i value]] (= (rel/tget row i) value))
                       checks)) tuples)
    tuples))

(defn- ground-closure-position [op pass-rels]
  (let [domain (get-in op [:scc-rule-plans (:rule-name op) :closure-domain])
        args (:call-args op)]
    (when (and domain (nil? pass-rels) (nil? resource/*max-intermediate-slots*)
               (= 1 (count (filter analyze/free-var? args))))
      (let [pos (if (analyze/free-var? (first args)) 1 0)]
        (when (or (= :value domain) (integer? (nth args pos))) pos)))))

(defn- execute-ground-closure
  "Evaluate E+ from one endpoint. Each round uses the planned edge relation to
   extend the previous round's new endpoints. Only nonempty paths produce answers."
  [db ctx plan head-vars call-args ground-pos #?@(:cljs [load-edges])]
  (let [output-pos (- 1 ground-pos)
        input (nth head-vars ground-pos)
        output (nth head-vars output-pos)
        body-ctx (assoc ctx :rels [] :consts {})
        cancel (:cancel ctx)
        seen #?(:clj (java.util.HashSet.) :cljs (volatile! #{}))]
    (async+sync #?(:clj true :cljs (nil? load-edges))
                (loop [frontier (values-rel input [(nth call-args ground-pos)])
                       answers []]
                  (check-cancel! cancel)
                  (let [edge-ctx (assoc body-ctx :rels [frontier])
                        edges #?(:clj (execute-branch-plans db [plan] edge-ctx head-vars)
                                 :cljs (if load-edges
                                         (pa/await (load-edges edge-ctx))
                                         (execute-branch-plans db [plan] edge-ctx head-vars)))
                        fresh (:tuples (rel-dedup-into! edges [output] seen))]
                    (if (seq fresh)
                      (recur (rel-from-tuples [input] fresh) (into answers fresh))
                      (update ctx :rels rel/collapse-rels
                              (rel-from-tuples [(nth call-args output-pos)] answers))))))))

(defn- execute-recursive-rule
  "Execute a recursive rule via semi-naive fixpoint with clause versions.
   Uses Soufflé-style delta iteration:
   1. Execute base branches for ALL SCC rules → initial 'recent' tuples
   2. Loop: execute clause versions with delta/main accumulators for ALL rules
   3. Terminate when no new tuples produced across any rule (fixpoint).
   4. Post-filter: apply constant call-args to restrict final result.

   Magic set (demand) restriction: when the called rule has a ground argument,
   the demand set — the values the ground position can usefully take, i.e. the
   entities reachable from the ground value — is maintained as a first-class
   incremental relation alongside the rule accumulators. `magic-demand` is its
   membership index; the per-iteration batch is its delta (only first-time
   values, consumed once by the base scan); `demand-tuples` is the same set as a
   one-column relation, grown by append. Each round that relation is injected to
   PRUNE the recursive scan's ground var before expansion (a push-down, not a
   post-filter). The restriction stays ON for the entire fixpoint: admission is
   O(1) per value and the demand relation grows by append (never rebuilt from
   the index), so there is no blow-up to guard against — and no threshold past
   which results could silently truncate.

   For mutual recursion (multi-rule SCC), all rules share the fixpoint loop.
   Each rule has its own accumulator."
  [db op ctx]
  (let [{:keys [scc-rule-plans scc-rule-names call-args head-vars rule-name
                base-scan-attr magic-demand-sound? delta-driven-sound?]} op
        ;; Bound OUTSIDE the fixpoint loop (see `check-cancel!`): the loop then
        ;; costs one deref per round.
        ;;
        ;; The fixpoint had no cancellation check at all, so a rule whose
        ;; recursion is unbounded could not be interrupted by anything —
        ;; `d/q`'s `:cancel` reaches every other scan in this namespace but not
        ;; this loop. That matters most for rules the engine accepts but
        ;; Datalog would not: a head var no body binds (#897) makes the rule
        ;; UNSAFE (its relation is infinite in that argument), and a body that
        ;; CONSTRUCTS the value it recurses on — `[(dec ?budget) ?b2]` — can
        ;; derive new values forever. Termination is then undecidable in
        ;; general, so the honest guarantee is not "we always finish" but
        ;; "you can always stop us".
        cancel (:cancel ctx)
        ;; Head vars no branch body binds take their value from the call site
        ;; (#897). When one has no caller binding either, the fixpoint cannot
        ;; produce a well-formed tuple for it — hand the whole rule to the
        ;; relational engine, which evaluates it by renaming head vars to the
        ;; call args.
        pass-rels (when scc-rule-plans
                    (resolve-pass-through-rels ctx scc-rule-plans rule-name
                                               call-args head-vars))
        ;; #918. A pass-through head var is bound from the call site, so the
        ;; accumulator's column for it holds exactly the value the caller
        ;; supplied. When a self-call passes a DIFFERENT value at that position
        ;; — `(reachable ?head ?prev ?b2)` where `?b2` is `(dec ?budget)` — the
        ;; lookup asks the accumulator for a value it was never filled with, so
        ;; it matches nothing and the recursion stops. Measured: at most ONE
        ;; level unrolls, whatever the data.
        ;;
        ;; The rule is unsafe Datalog (a head var in no body atom), so its
        ;; relation is infinite in that argument and a bottom-up evaluator can
        ;; only compute a DEMAND-driven slice of it. So for these rules the
        ;; pass-through vars stop being a fixed binding and become demand: the
        ;; call site supplies the FIRST demand tuple, each lookup contributes
        ;; the next, and the base branches are re-seeded per demand tuple.
        demand-lookup (when scc-rule-plans
                        (some (fn [rn]
                                (some (fn [plan]
                                        (some (fn [op]
                                                (when (:demand-transformed? op) op))
                                              (:ops plan)))
                                      (:rec-clause-versions (get scc-rule-plans rn))))
                              scc-rule-names))
        ground-pos (ground-closure-position op pass-rels)
        demand-head-vars (:demand-head-vars demand-lookup)
        demand-driven? (boolean (seq demand-head-vars))
        ;; A self-call that transforms an input var with NOTHING bounding it has
        ;; no terminating bottom-up evaluation: demand grows forever, long after
        ;; the facts stop. The relational engine is goal-directed, so its proof
        ;; tree is bounded by the DATA (every step needs a real edge) and it
        ;; answers such a rule correctly. Decline instead of returning a subset.
        demand-unbounded? (boolean
                           (when scc-rule-plans
                             (some (fn [rn]
                                     (some (fn [plan]
                                             (some :demand-unbounded? (:ops plan)))
                                           (:rec-clause-versions (get scc-rule-plans rn))))
                                   scc-rule-names)))]
    (cond
      (some? ground-pos)
      (execute-ground-closure db ctx (first (:base-plans op)) head-vars call-args ground-pos #?@(:cljs [nil]))

      (or (nil? scc-rule-plans) (= :unresolvable pass-rels) demand-unbounded?)
      ;; A suspendable request cannot fall back to synchronous storage.
      (let [clause (:clause op)]
        #?(:cljs (when (::rule-inputs ctx)
                   (throw (ex-info "Unsupported recursive fallback" {:error :query/unsupported-async}))))
        (binding [rel/*implicit-source* db]
          (or (#?(:clj legacy/solve-rule :cljs (rel/get-legacy-fn :solve-rule)) ctx clause)
              (throw (ex-info "Cannot resolve any more clauses — insufficient rule bindings"
                              {:error :query/where :form clause})))))
      :else
      ;; Semi-naive fixpoint over ALL SCC rules
      ;; Uses mutable HashSet for deduplication (avoids PersistentVector allocation)
      (let [;; The fixpoint computes the rule's relation INDEPENDENTLY of the call
            ;; site (constant call-args are applied as a post-filter, and the
            ;; caller joins on the output vars afterwards). So none of the
            ;; caller's relations may reach a branch body — not even one over a
            ;; var that happens to be spelled like a head var.
            ;;
            ;; On this path `rename-branch-vars` renames every branch to the
            ;; rule's OWN declared head vars — not to the call args, which may be
            ;; constants (`lower.cljc` :463-486) — so those names are INTERNAL,
            ;; and any caller relation spelled with them collides. The call site
            ;; need not even mention the variable: `[?x :sym "a"] (r ?p ?q)`
            ;; against `[(r ?x ?y) …]` collides on the DECLARATION's ?x.
            ;; `execute-branch-plans` used to keep every caller relation all of
            ;; whose vars are head vars, which is exactly such a relation, and it
            ;; was hash-joined into the BASE branch — restricting the ACCUMULATOR,
            ;; not merely the search. Three wrong answers came out of that one
            ;; mechanism (#911): a right-recursive body's second hop read an
            ;; accumulator holding only pairs starting at `a` and the fixpoint
            ;; stopped after one hop (a strict SUBSET, no error); a caller
            ;; relation over TWO head-var names joined the rule's whole relation
            ;; against unrelated values and it returned NOTHING; and at a second
            ;; call site the first call's result — whose attrs are head-var names
            ;; — restricted the next rule's accumulator, so `(r ?x ?y) (s ?x ?b)`
            ;; degenerated `s` into `r ⋈ s`. Restricting the accumulator is sound
            ;; only with magic-set demand propagation, which is built explicitly
            ;; below and derives its demand from the rule, not the caller.
            ;;
            ;; Head vars a branch body cannot bind are still supplied from the
            ;; call site — via `pass-rels`, resolved above against the caller's
            ;; ctx (#897) — so the rule's declared interface is unaffected.
            body-ctx (assoc ctx :rels [])
            ;; Magic set detection — only for single-rule SCCs with binary head vars
            ;; and at least one ground call-arg
            magic-info (compute-magic-info call-args head-vars scc-rule-names
                                           magic-demand-sound?)
            magic-ground-pos (when magic-info (ffirst (:ground-positions magic-info)))
            magic-prop-pos (when magic-info (:propagation-pos magic-info))
            ;; The demand relation: membership index + seed delta (the ground value)
            magic-demand (when magic-info
                           (let [hs #?(:clj (java.util.HashSet. 64) :cljs (js/Set.))]
                             (.add hs (get (:ground-positions magic-info) magic-ground-pos))
                             hs))
            seed-batch (when magic-info
                         #?(:clj (let [al (java.util.ArrayList. 16)]
                                   (.add al (get (:ground-positions magic-info) magic-ground-pos))
                                   al)
                            :cljs nil))
            ;; Create per-rule seen-sets for deduplication across iterations
            seen-sets (into {} (map (fn [rn]
                                      [rn #?(:clj (java.util.HashSet. 256)
                                             :cljs (volatile! #{}))]))
                            scc-rule-names)
            ;; The demand delta produced while seeding, consumed by iteration 1
            init-batch (when magic-demand
                         #?(:clj (java.util.ArrayList. 16) :cljs nil))
            ;; #918 demand seeding. The caller's binding for the transformed
            ;; input vars is the FIRST demand tuple; every later one is harvested
            ;; at a `:rule-lookup` (see `ctx-demand-tuples`).
            demand-seen (when demand-driven?
                          (volatile!
                           (or (some-> (ctx-demand-tuples
                                        (into [] (keep #(get pass-rels %)) demand-head-vars)
                                        demand-head-vars))
                               #{})))
            demand-sink (when demand-driven? (volatile! #{}))
            ;; Pass-through no longer supplies the demand vars: it would join the
            ;; branch back down to the caller's single value and undo the whole
            ;; mechanism. The demand relation supplies them instead.
            eff-pass-rels (if demand-driven?
                            (apply dissoc pass-rels demand-head-vars)
                            pass-rels)
            demand-ctx (fn [c tuples]
                         (if (and demand-driven? (seq tuples))
                           (-> c
                               ;; The caller's CONSTS must not reach a demand var.
                               ;; #915 cleared the caller's :rels from a branch body
                               ;; but left :consts, and a rule's head vars are its
                               ;; own — so a caller that happens to name an :in var
                               ;; `?budget`, like the rule's head var, had 8 folded
                               ;; in as a constant everywhere inside the body. The
                               ;; demand relation was then joined against a constant
                               ;; and collapsed straight back to the call-site value:
                               ;; the recursion advanced one level and stopped, which
                               ;; looks exactly like the bug being fixed. Rename the
                               ;; caller's var and it worked — the tell of a name
                               ;; collision, not a demand failure.
                               (update :consts #(apply dissoc % demand-head-vars))
                               (update :rels rel/collapse-rels (tuples-rel demand-head-vars tuples))
                               (assoc :rule-demand-sink demand-sink))
                           (cond-> c demand-driven? (assoc :rule-demand-sink demand-sink))))
            ;; Execute base branches for each SCC rule
            ;; With magic sets: use demand-driven base scan (point lookups only)
            rule-states
            (into {}
                  (map (fn [rn]
                         (let [{:keys [head-vars base-plans]} (get scc-rule-plans rn)
                               base-rel (cond
                                  ;; Magic, single ref-edge base: EAVT point lookups for the seed.
                                  ;; ONLY when the ground arg is the rule's INPUT (position 0):
                                  ;; magic-base-scan feeds the demand value into the EAVT ENTITY
                                  ;; slot and maps [entity value] onto the head vars, so with the
                                  ;; ground arg on the OUTPUT side it walks edges the wrong way —
                                  ;; `(reach ?a 104)` looked up 104's OUTGOING edges and, finding
                                  ;; none, seeded an empty relation and the fixpoint died at
                                  ;; iteration 0. The general path handles either direction; its
                                  ;; own docstring already named this hazard.
                                          (and magic-demand base-scan-attr (= rn rule-name)
                                               (zero? (long magic-ground-pos)))
                                          (or (magic-base-scan db head-vars base-scan-attr seed-batch)
                                              (rel/->Relation (zipmap head-vars (range)) []))
                                  ;; Magic, any other base shape: demand-restricted base branches
                                          (and magic-demand (= rn rule-name))
                                          (or (magic-base-scan-general db base-plans head-vars magic-ground-pos
                                                                       seed-batch body-ctx pass-rels)
                                              (rel/->Relation (zipmap head-vars (range)) []))
                                  ;; No magic: full base branch plan execution.
                                  ;; Demand-driven (#918): the base runs once per
                                  ;; demanded input tuple, so it is evaluated with
                                  ;; the demand relation injected rather than with
                                  ;; the caller's single pass-through binding.
                                          :else
                                          (execute-branch-plans db base-plans
                                                                (demand-ctx body-ctx (when demand-seen @demand-seen))
                                                                head-vars eff-pass-rels))
                               delta-rel (rel-dedup-into! base-rel head-vars (get seen-sets rn))]
                  ;; Propagate magic demand from base results
                           (when (and magic-demand (= rn rule-name))
                             (extract-demand-values delta-rel magic-prop-pos magic-demand init-batch))
                           [rn {:main delta-rel :delta delta-rel}])))
                  scc-rule-names)
            ;; The demand as a one-column relation, grown incrementally: a
            ;; single-element tuple per demanded value, mirroring the demand
            ;; index. Wrapping it each round is O(1); it is injected to PRUNE the
            ;; ground var during the recursive scan (a push-down), never rebuilt
            ;; from the index. Seeded from the demand admitted by the base step.
            init-demand-tuples
            (when magic-demand
              #?(:clj (mapv (fn [v] (let [a (object-array 1)] (aset a 0 v) a))
                            (iterator-seq (.iterator ^java.util.HashSet magic-demand)))
                 :cljs nil))
            ;; Main fixpoint loop — Relations throughout, no vector conversion.
            ;; With magic sets each iteration base-scans ONLY the entities
            ;; demanded last round (`batch`, the demand delta) and injects the
            ;; accumulated demand to constrain the recursive scan's ground var.
            ;; Demand restriction is always on — admission is O(1) and the demand
            ;; relation grows by append, so there is no cost cliff to escape and
            ;; no explosion guard / fallback that could truncate results.
            final-states
            (loop [states rule-states
                   batch init-batch
                   demand-tuples init-demand-tuples]
              (let [_ (check-cancel! cancel)
                    ;; Demand harvested during the previous round that is new.
                    ;; A round with no fact delta may still have produced demand
                    ;; whose base facts are not derived yet, so the fixpoint has
                    ;; to iterate on demand growth too — stopping on `any-delta?`
                    ;; alone would truncate exactly the answers #918 loses.
                    fresh-demand (when demand-driven?
                                   (let [drained @demand-sink
                                         new (into #{} (remove @demand-seen) drained)]
                                     (vreset! demand-sink #{})
                                     (when (seq new)
                                       (vswap! demand-seen into new)
                                       new)))
                    any-delta? (some (fn [[_ s]] (seq (:tuples (:delta s)))) states)
                    ;; Base facts for the newly demanded input tuples. Without
                    ;; these the next round's lookup has nothing to match.
                    states (if (seq fresh-demand)
                             (into {}
                                   (map (fn [[rn st]]
                                          (let [{:keys [head-vars base-plans]} (get scc-rule-plans rn)
                                                seeded (execute-branch-plans
                                                        db base-plans
                                                        (demand-ctx body-ctx fresh-demand)
                                                        head-vars eff-pass-rels)
                                                d (rel-dedup-into! seeded head-vars (get seen-sets rn))]
                                            [rn (if (seq (:tuples d))
                                                  (-> st
                                                      (update :main rel/sum-rel d)
                                                      (update :delta rel/sum-rel d))
                                                  st)])))
                                   states)
                             states)
                    any-delta? (or any-delta?
                                   (some (fn [[_ s]] (seq (:tuples (:delta s)))) states))]
                (if (not any-delta?)
                  states
                  (let [;; The demand delta produced this round, consumed next round
                        next-batch (when magic-demand
                                     #?(:clj (java.util.ArrayList. 16) :cljs nil))
                        ;; Every branch reads the same immutable previous round.
                        base-aug-ctx (-> body-ctx
                                         (assoc :rule-accumulators states)
                                         (demand-ctx (when demand-seen @demand-seen)))
                        ;; Push the accumulated demand into the recursive scan so
                        ;; the ground var is pruned BEFORE expansion (not filtered
                        ;; after). O(1) to wrap the incrementally grown tuples.
                        aug-ctx (if magic-demand
                                  (update base-aug-ctx :rels rel/collapse-rels
                                          (rel/->Relation
                                           {(nth head-vars magic-ground-pos) 0}
                                           demand-tuples))
                                  base-aug-ctx)
                        ;; Execute rec clause versions, dedup via seen-set
                        new-states
                        (into {}
                              (map (fn [rn]
                                     (let [{:keys [head-vars rec-clause-versions base-plans]} (get scc-rule-plans rn)
                                  ;; Demand delta step: base facts for entities
                                  ;; demanded last round (each scanned exactly once).
                                           magic-base-rel
                                           (cond
                                  ;; Single ref-edge fast path — same restriction as
                                  ;; the seed above: magic-base-scan feeds the demand
                                  ;; value into the EAVT entity slot, so it is only
                                  ;; the right direction when the ground argument is
                                  ;; the rule's INPUT.
                                             (and magic-demand base-scan-attr (= rn rule-name)
                                                  (zero? (long magic-ground-pos)))
                                             (magic-base-scan db head-vars base-scan-attr batch)
                                  ;; General demand-restricted base for newly demanded entities
                                             (and magic-demand (= rn rule-name))
                                             (magic-base-scan-general db base-plans head-vars magic-ground-pos
                                                                      batch body-ctx pass-rels))
                                  ;; Execute recursive clause versions
                                  ;; Optimization: delta-driven expansion for simple binary rules
                                  ;; Instead of full index scan + hash-join, iterate delta tuples
                                  ;; and do reverse AVET lookups — O(delta) instead of O(all-edges)
                                           delta-state (get states rn)
                                           delta-size (count (:tuples (:delta delta-state)))
                                  ;; Use delta-driven when delta is small enough that
                                  ;; point lookups beat full scan + hash-join.
                                  ;; Heuristic: delta-driven wins when delta is very small.
                                  ;; Each AVET lookup costs ~20µs vs scan-all at ~0.3µs/edge.
                                  ;; For 1K edges, break-even is ~15 lookups. Use threshold 16.
                                  ;; Only delta-driven when ALL rec clause versions have
                                  ;; a DB pattern (entity-group/pattern-scan). Pure rule-lookup
                                  ;; clauses (e.g., symmetric rule (follow ?e2 ?e1)) don't
                                  ;; have DB patterns — delta-driven would skip them entirely.
                                           rec-has-db-pattern?
                                           (every? (fn [cv-plan]
                                                     (some #(#{:entity-group :pattern-scan} (:op %))
                                                           (:ops cv-plan)))
                                                   rec-clause-versions)
                                  ;; delta-driven-expand emits `[entity-id,
                                  ;; propagated-y]` per AVET hit. That's correct
                                  ;; only for simple transitive closure shapes
                                  ;; — `(rule ?x ?y) [?x :attr ?prev-y]
                                  ;; (rule ?prev-y ?z)` and the like, where the
                                  ;; recursive body is exhausted by the
                                  ;; reverse-index step. Any `:function` (e.g.
                                  ;; arithmetic on a counter, get-else
                                  ;; column-extraction), `:predicate`
                                  ;; (filtering on a get-else output), or
                                  ;; `:attached-preds` on the entity-group is
                                  ;; SILENTLY SKIPPED by the shortcut, producing
                                  ;; wrong tuples (eg `[entity-id, 0]` instead
                                  ;; of `[node-id, depth+1]` for a tree-walk
                                  ;; CTE). Only fire the optimization when every
                                  ;; recursive-clause version is reducible to
                                  ;; `:rule-lookup` + one `:entity-group` /
                                  ;; `:pattern-scan` with no attached predicates.
                                           rec-shape-simple?
                                           (every? (fn [cv-plan]
                                                     (every? (fn [op]
                                                               (case (:op op)
                                                                 (:rule-lookup :pattern-scan)
                                                                 true
                                                                 :entity-group
                                                                 (empty? (:attached-preds op))
                                                                 false))
                                                             (:ops cv-plan)))
                                                   rec-clause-versions)
                                           ;; Delta-driven expansion is JVM-only
                                           ;; (delta-driven-expand has a :cljs nil
                                           ;; body); false on cljs → the correct
                                           ;; non-delta recursive scan below.
                                  ;; …and only when the recursive body actually
                                  ;; traverses `base-scan-attr`. The shortcut
                                  ;; reverse-scans THAT attribute, so a rule
                                  ;; whose recursion walks a different edge than
                                  ;; its base case —
                                  ;;   [(p ?a ?b) [?a :follows ?b]]
                                  ;;   [(p ?a ?b) [?a :knows ?x] (p ?x ?b)]
                                  ;; — had its :knows step silently replaced by a
                                  ;; :follows lookup, losing every answer that
                                  ;; needed the recursion. This shortcut REPLACES
                                  ;; the step, so it needs the step to BE the base
                                  ;; relation, not merely be contained in it as
                                  ;; the magic-set use requires — hence the
                                  ;; stricter `delta-driven-sound?`. Unlike the
                                  ;; magic-set use, this one bites with NO ground
                                  ;; argument.
                                           use-delta-driven? (and (nil? resource/*max-intermediate-slots*)
                                                                  #?(:cljs false :clj base-scan-attr)
                                                                  delta-driven-sound?
                                                                  rec-has-db-pattern?
                                                                  rec-shape-simple?
                                                                  (= rn rule-name)
                                                                  (= 1 (count scc-rule-names))
                                                                  (= 2 (count head-vars))
                                                                  (pos? delta-size)
                                                                  (< delta-size 16)
                                                         ;; AVET reverse lookup requires indexed attr
                                                                  (dbu/indexing? db base-scan-attr))
                                           rec-rel (if use-delta-driven?
                                            ;; Delta-driven: for each delta(?t,?y), AVET lookup ?x
                                                     (or (delta-driven-expand db head-vars base-scan-attr
                                                                              (:delta delta-state)
                                                                              0 1)
                                                         (rel/->Relation (zipmap head-vars (range)) []))
                                            ;; Normal: full branch plan execution
                                            ;; (ground var already pruned by the
                                            ;; injected demand in aug-ctx).
                                                     ;; `eff-pass-rels`, not `pass-rels`: for a
                                                     ;; demand var the caller's binding is a SINGLE
                                                     ;; value, so joining it in here would collapse
                                                     ;; the injected demand back to that value and
                                                     ;; the recursion would advance exactly one
                                                     ;; level — the #918 symptom, half-fixed.
                                                     (execute-branch-plans db rec-clause-versions aug-ctx head-vars
                                                                           eff-pass-rels))
                                  ;; Union base and rec results
                                           new-rel (if (and magic-base-rel (seq (:tuples magic-base-rel)))
                                                     (rel/sum-rel magic-base-rel rec-rel)
                                                     rec-rel)
                                  ;; Fused dedup: only new tuples not in seen-set
                                           delta-rel (rel-dedup-into! new-rel head-vars (get seen-sets rn))
                                  ;; Propagate magic demand from new results
                                           _ (when (and magic-demand (= rn rule-name))
                                               (extract-demand-values delta-rel magic-prop-pos magic-demand next-batch))
                                  ;; Accumulate main by summing with delta
                                           old-main (:main (get states rn))
                                           new-main (if (seq (:tuples delta-rel))
                                                      (rel/sum-rel old-main delta-rel)
                                                      old-main)]
                                       [rn {:main new-main :delta delta-rel}])))
                              scc-rule-names)]
                    (recur new-states next-batch
                           (if magic-demand
                             (into demand-tuples
                                   (map (fn [v] (let [a (object-array 1)] (aset a 0 v) a)))
                                   #?(:clj (seq next-batch) :cljs next-batch))
                             demand-tuples))))))
            ;; Extract result for the called rule
            called-state (get final-states rule-name)
            main-rel (:main called-state)
            filtered-tuples (rule-call-tuples (:tuples main-rel) (plan/rule-call-checks call-args))
            ;; Project to only the output vars (free vars from call-args)
            output-vars (vec (filter analyze/free-var? call-args))
            output-indices #?(:clj (int-array (mapv (fn [ov]
                                                      (.indexOf ^java.util.List (vec call-args) ov))
                                                    output-vars))
                              :cljs (mapv (fn [ov]
                                            (.indexOf (to-array call-args) ov))
                                          output-vars))
            ;; Project and dedup final output
            output-seen #?(:clj (java.util.HashSet. (count filtered-tuples))
                           :cljs (volatile! #{}))
            projected-tuples
            (let [n-out #?(:clj (alength output-indices) :cljs (count output-indices))
                  result #?(:clj (java.util.ArrayList.) :cljs #js [])]
              (doseq [tuple filtered-tuples]
                (let [arr #?(:clj (let [a (object-array n-out)
                                        oa? (instance? object-array-class tuple)]
                                    (dotimes [j n-out]
                                      (let [idx (aget output-indices j)]
                                        (aset a j (if oa? (aget ^objects tuple idx) (nth tuple idx)))))
                                    a)
                             ;; Tuples reach here in BOTH shapes, so the read has
                             ;; to dispatch on the shape exactly as the JVM branch
                             ;; does. A single-clause branch body emits array
                             ;; tuples, but the fused scan+merge path builds a
                             ;; VECTOR (`[(.-e scan-d) …]` extended by `conj` per
                             ;; merge), and on JS `aget` of a PersistentVector is
                             ;; `undefined`, not an error — so a recursive rule
                             ;; whose branch body had more than one clause
                             ;; projected every head var to nil and answered
                             ;; `[[nil nil]]` instead of its relation.
                             :cljs (let [a (make-array n-out)
                                         arr? (array? tuple)]
                                     (dotimes [j n-out]
                                       (let [idx (nth output-indices j)]
                                         (aset a j (if arr? (aget tuple idx) (nth tuple idx)))))
                                     a))
                      wrapper #?(:clj (ArrayWrapper. arr (java.util.Arrays/hashCode arr))
                                 :cljs arr)]
                  (when #?(:clj (.add output-seen wrapper)
                           :cljs (new-rule-row? output-seen wrapper))
                    #?(:clj (.add result arr)
                       :cljs (.push result arr)))))
              #?(:clj (vec result) :cljs (vec result)))
            final-rel (rel/->Relation (zipmap output-vars (range)) projected-tuples)]
        (update ctx :rels rel/collapse-rels final-rel)))))

;; ---------------------------------------------------------------------------
;; ---------------------------------------------------------------------------
;; External engine execution

#?(:clj
   (defn- solver-result-keys
     "Build a mapping from binding vars to result map keys based on query-spec structure.
      Handles aggregate (:group + :agg), window (:window with :as), and generic specs."
     [query-spec binding-vars]
     (cond
       ;; Aggregate: result keys = group cols + agg function names
       (and (map? query-spec) (or (:group query-spec) (:agg query-spec)))
       (let [group-keys (vec (or (:group query-spec) []))
             agg-keys (mapv (fn [agg-spec]
                              (if (sequential? agg-spec)
                                (first agg-spec) ;; :avg, :sum, :count, :min, :max, etc.
                                agg-spec))
                            (or (:agg query-spec) []))
             result-key-order (into group-keys agg-keys)]
         (into {} (map vector binding-vars result-key-order)))

       ;; Window: input cols pass through, window output has :as key
       (and (map? query-spec) (:window query-spec))
       (let [window-specs (:window query-spec)
             ;; Window output keys from :as fields
             window-as-keys (set (keep :as window-specs))
             ;; Binding vars that match a window :as are output cols
             ;; All others are pass-through input cols (name-based)
             ]
         (into {} (map (fn [v] [v (keyword (subs (name v) 1))]) binding-vars)))

       ;; Fallback: keyword from var name
       :else
       (into {} (map (fn [v] [v (keyword (subs (name v) 1))]) binding-vars)))))

#?(:clj
   (defn- external-query-spec
     "Build the query-spec passed to a secondary index's `-search` /
      `-slice-ordered` from an external-engine call's (index-ident-stripped)
      args.

      The `ISecondaryIndex` protocol treats query-spec as index-type-specific
      (opaque). An engine may declare a `:query-spec-fn` in its
      `:datahike/external-engine` metadata to construct an arbitrary, arity-free
      spec from `query-args`; absent that, we default to the text-search-shaped
      `{:query <arg0> :field <arg1>}` for backward compatibility (so existing
      engines are unaffected)."
     [engine-meta query-args]
     (if-let [f (:query-spec-fn engine-meta)]
       (f (vec query-args))
       {:query (first query-args)
        :field (second query-args)})))

#?(:clj
   (defn- relation-cell
     "Read one relation tuple column across the tuple representations used by
      the fused and relation executors."
     [tuple column]
     (cond
       (instance? clojure.lang.Indexed tuple)
       (.nth ^clojure.lang.Indexed tuple (int column))
       (.isArray (class tuple)) (aget ^objects tuple (int column))
       (sequential? tuple) (nth tuple column)
       :else (get tuple column))))

#?(:clj
   (defn- scalar-context-binding
     "Return [true value] when `var` has one distinct value across every
      context relation that binds it, otherwise [false nil]. Other relations
      may contain arbitrarily many tuples; only the queried variable matters."
     [ctx var]
     (let [missing (Object.)
           multiple (Object.)
           found
           (reduce
            (fn [current relation]
              (if-let [column (get (:attrs relation) var)]
                (reduce
                 (fn [value tuple]
                   (let [candidate (relation-cell tuple column)]
                     (cond
                       (identical? value missing) candidate
                       (= value candidate) value
                       :else (reduced multiple))))
                 current (:tuples relation))
                current))
            missing (:rels ctx))]
       (if (or (identical? found missing) (identical? found multiple))
         [false nil]
         [true found]))))

#?(:clj
   (defn- context-entity-filter
     "Project every current relation that binds `entity-var` to an
      EntityBitSet and intersect those projections.  Returns nil when the
      variable is not yet represented in the context; an empty relation
      deliberately returns an empty bitset."
     [ctx entity-var]
     (let [relation-filters
           (keep (fn [relation]
                   (when-let [column (get (:attrs relation) entity-var)]
                     (es/entity-bitset-from-longs
                      (map (fn [tuple]
                             (let [entity-id (relation-cell tuple column)]
                               (when-not (number? entity-id)
                                 (throw
                                  (ex-info
                                   "An external-engine entity filter must contain numeric entity ids."
                                   {:type :query/external-engine-invalid-entity-filter
                                    :entity-var entity-var
                                    :value entity-id})))
                               (long entity-id)))
                           (:tuples relation)))))
                 (:rels ctx))
           filters (cond-> (vec relation-filters)
                     (get (:entity-filters ctx) entity-var)
                     (conj (get (:entity-filters ctx) entity-var)))]
       (when (seq filters)
         (reduce es/entity-bitset-and filters)))))

#?(:clj
   (defn- external-context-filter
     "Resolve the optional upstream entity filter declared by an external op.
      A required filter is a correctness contract and therefore fails closed
      if planner/executor drift ever runs the op without its producer."
     [ctx op index-ident entity-var]
     (let [entity-filter (when (:accepts-entity-filter? op)
                           (context-entity-filter ctx entity-var))]
       (when (and (:requires-entity-filter? op)
                  (nil? entity-filter))
         (throw
          (ex-info
           "External engine requires a bound entity filter."
           {:type :query/external-engine-missing-entity-filter
            :index-ident index-ident
            :entity-var entity-var})))
       entity-filter)))

#?(:clj
   (defn- filter-context-by-entity-set
     "Apply an external engine's entity bitmap directly to the one relation
      that already binds `entity-var`.

      Returning nil means either the variable is absent or its relation still
      overlaps another context relation; the caller must then introduce the
      unary bitmap relation and use `collapse-rels` to enforce those joins
      transitively.  The fast path is safe for one disconnected relation and
      avoids materialising boxed `[eid]` tuples only in that proven shape."
     [ctx entity-var entity-set]
     (let [relations (vec (:rels ctx))
           entity-relations
           (into [] (filter #(contains? (:attrs %) entity-var)) relations)
           entity-attrs (some-> entity-relations first :attrs keys set)
           safe?
           (and (= 1 (count entity-relations))
                (every? (fn [relation]
                          (or (identical? relation (first entity-relations))
                              (empty? (set/intersection
                                       entity-attrs (set (keys (:attrs relation)))))))
                        relations))]
       (when safe?
         (let [rels
               (mapv
                (fn [relation]
                  (if-let [column (get (:attrs relation) entity-var)]
                    (assoc relation :tuples
                           (into []
                                 (filter
                                  (fn [tuple]
                                    (let [entity-id (relation-cell tuple column)]
                                      (and (number? entity-id)
                                           (es/entity-bitset-contains?
                                            entity-set (long entity-id))))))
                                 (:tuples relation)))
                    relation))
                relations)]
           (assoc ctx :rels rels))))))

#?(:clj
   (defn- resolve-external-query-args
     "Resolve value-free plan arguments from scalar input relations.

      Prepared query execution deliberately keeps scalar :in values out of the
      cached plan. External-engine ops therefore see symbols in `:args`; passing
      those symbols to an adapter makes the plan cache value-independent but
      produces an invalid backend query. Resolve only unambiguous single-tuple
      bindings here. A relation-valued argument needs per-row/union semantics
      and must be represented by a solver engine rather than silently choosing
      one value."
     [args ctx]
     (mapv (fn [arg]
             (if (analyze/free-var? arg)
               (let [[bound? value] (scalar-context-binding ctx arg)]
                 (if bound?
                   value
                   (throw
                    (ex-info
                     "External-engine query arguments must be scalar-bound before execution."
                     {:type :query/external-engine-argument-not-scalar
                      :argument arg}))))
               arg))
           args)))

#?(:clj
   (defn- execute-external-engine
     "Execute an external engine op and merge results into context.
      Dispatches on :mode — :filter, :retrieval, or :solver."
     [db op ctx]
     (let [mode (:mode op)
           idx-ident (:idx-ident op)
           idx (when idx-ident (sec/secondary-index db idx-ident))
           fn-sym (:fn-sym op)
           args (:args op)
           resolved-args (resolve-external-query-args args ctx)
           binding-form (:binding op)
           binding-vars (analyze/external-binding-vars binding-form)
           engine-meta (:engine-meta op)
           build-query-spec (fn [query-args] (external-query-spec engine-meta query-args))]
       ;; External-engine marker functions return query specifications, not an
       ;; equivalent primary-index relation. Falling through to ordinary
       ;; function execution for a partial/disabled declared index is therefore
       ;; not a correctness-preserving fallback.
       (when idx-ident
         (sec/require-query-eligible! db idx-ident))
       (case mode
         ;; Filter: produce EntityBitSet, create single-column relation of entity IDs.
         ;; Also stores the bitmap in :entity-filters for downstream entity-group optimization.
         :filter
         (if idx
           (let [;; Build query-spec from args (skip the index ident arg)
                 query-args (vec (drop 1 resolved-args))
                 entity-var (first binding-vars)
                 entity-filter (external-context-filter ctx op idx-ident entity-var)
                 ;; For now, call the resolved function with args to get query-spec
                 resolved-fn (when (and (symbol? fn-sym) (namespace fn-sym))
                               (qr/*symbol-resolver* fn-sym))
                 result-bs (if resolved-fn
                             ;; `search-with-vt` reads the db's `:datahike/valid-at`
                             ;; marker (set by `d/valid-at`) and routes through
                             ;; `-search-at-vt` for vt-aware indices.
                             (sec/search-with-vt db idx
                                                 (build-query-spec query-args)
                                                 entity-filter)
                             (es/entity-bitset))
                 filtered-ctx
                 (filter-context-by-entity-set ctx entity-var result-bs)
                 result-ctx
                 (or filtered-ctx
                     (let [;; Introduce a relation only when the entity var is
                           ;; genuinely new. EntityBitSet IDs are Longs on JVM;
                           ;; keep the explicit coercion for CLJS and third-party
                           ;; implementations of the portable abstraction.
                           tuples (mapv (fn [eid] [(long eid)])
                                        (es/entity-bitset-seq result-bs))
                           rel (rel/->Relation {entity-var 0} (set tuples))]
                       (update ctx :rels rel/collapse-rels rel)))]
             (-> result-ctx
                 ;; Store EntityBitSet for downstream entity-group scan optimization
                 (update :entity-filters (fnil assoc {}) entity-var result-bs)))
           ;; No index found — fall back to regular function execution
           (bind-by-fn-strict ctx (:clause op)))

         ;; Retrieval: EntityBitSet + extra columns (score, distance)
         :retrieval
         (if idx
           (let [query-args (vec (drop 1 resolved-args))
                 entity-var (first binding-vars)
                 entity-filter (external-context-filter ctx op idx-ident entity-var)
                 results (sec/slice-ordered-with-vt db idx
                                                    (build-query-spec query-args)
                                                    entity-filter nil nil nil)
                 ;; Map binding vars to column indices
                 attrs (into {} (map-indexed (fn [i v] [v i]) binding-vars))
                 ;; The engine declares which result key each binding position
                 ;; carries via :binding-columns (e.g. [:entity-id :distance]).
                 ;; Map positionally by that — NOT by (keyword (name var)), which
                 ;; would keep the leading `?` (?distance -> :?distance) and miss
                 ;; the result key. Fall back to a `?`-stripped name if a column
                 ;; isn't declared.
                 binding-cols (:binding-columns (:engine-meta op))
                 tuples (set (mapv (fn [r]
                                     (vec (map-indexed
                                           (fn [i v]
                                             (let [col (nth binding-cols i nil)]
                                               (cond
                                                 ;; entity id -> Long (Roaring yields Int; join needs Long)
                                                 (= col :entity-id) (long (:entity-id r))
                                                 (some? col) (get r col)
                                                 :else (get r (keyword (subs (name v) 1))))))
                                           binding-vars)))
                                   results))
                 rel (rel/->Relation attrs tuples)]
             (update ctx :rels rel/collapse-rels rel))
           (bind-by-fn-strict ctx (:clause op)))

         ;; Solver: extract input, call function, merge output
         :solver
         (let [resolved-fn (when (and (symbol? fn-sym) (namespace fn-sym))
                             (qr/*symbol-resolver* fn-sym))
               query-spec (first (remove analyze/free-var? args))]
           (if resolved-fn
             ;; Derive input vars: all context vars referenced by the query-spec
             (let [all-ctx-vars (into #{} (mapcat (comp keys :attrs)) (:rels ctx))
                   ;; Extract all column keywords referenced in the query-spec
                   spec-cols (when (map? query-spec)
                               (into (set (concat (:group query-spec)
                                                  (keep (fn [agg-spec]
                                                          (when (and (sequential? agg-spec)
                                                                     (> (count agg-spec) 1))
                                                            (last agg-spec)))
                                                        (:agg query-spec))
                                                  (mapcat (fn [w]
                                                            (concat (:partition-by w)
                                                                    (map first (:order w))))
                                                          (:window query-spec))
                                                  (map first (:order query-spec))))
                                     ;; Also include :select if present
                                     (when (:select query-spec) (:select query-spec))))
                   ;; Map spec cols to var symbols: :dept → ?dept
                   spec-vars (set (map #(symbol (str "?" (name %))) spec-cols))
                   ;; Input vars = all context vars needed by query-spec OR binding vars
                   input-vars (filterv #(contains? all-ctx-vars %)
                                       (distinct (concat (sort spec-vars)
                                                         binding-vars)))
                   ;; Convention: ?dept → :dept column name
                   var->col-name (into {} (map (fn [v] [v (keyword (subs (name v) 1))]) input-vars))
                   ;; Find the relation containing these vars
                   input-rels (filter (fn [rel]
                                        (some #(contains? (:attrs rel) %) input-vars))
                                      (:rels ctx))
                   input-rel (first input-rels)
                   ;; Project input vars in stable order
                   ordered-input-vars (sort-by #(get (:attrs input-rel) %) input-vars)
                   col-names (mapv #(get var->col-name %) ordered-input-vars)
                   var-indices (mapv #(get (:attrs input-rel) %) ordered-input-vars)
                   projected-tuples (mapv (fn [tuple]
                                            (mapv (fn [idx]
                                                    (if (sequential? tuple)
                                                      (nth tuple idx)
                                                      (get tuple idx)))
                                                  var-indices))
                                          (vec (:tuples input-rel)))
                   ;; Call the solver function
                   results (resolved-fn query-spec projected-tuples col-names)
                   ;; Build result key mapping from query-spec structure
                   result-keys (solver-result-keys query-spec binding-vars)
                   result-attrs (into {} (map-indexed (fn [i v] [v i]) binding-vars))
                   result-tuples (set (mapv (fn [r]
                                              (mapv (fn [v]
                                                      (get r (get result-keys v)))
                                                    binding-vars))
                                            results))
                   rel (rel/->Relation result-attrs result-tuples)]
               (update ctx :rels rel/collapse-rels rel))
             ;; Can't resolve — error, don't silently fall back
             (throw (ex-info (str "Cannot resolve external engine function: " fn-sym)
                             {:fn-sym fn-sym :clause (:clause op)}))))))))

;; ---------------------------------------------------------------------------
;; Adaptive execution loop (Relation-based)

(def ^:private ^:const replan-threshold 10.0)

(defn- ctx-total-tuples
  "Estimate current total tuple count across all relations in context."
  [ctx]
  (reduce (fn [acc rel] (max acc (count (:tuples rel)))) 0 (:rels ctx)))

(defn- should-replan?
  "Check if we should replan based on actual vs estimated cardinality.
   Returns true if the ratio exceeds the threshold."
  [actual-card estimated-card]
  (when (and actual-card estimated-card
             (pos? estimated-card) (pos? actual-card))
    (let [ratio (/ (double actual-card) (double estimated-card))]
      (or (> ratio replan-threshold)
          (< ratio (/ 1.0 replan-threshold))))))

(defn- ctx-var-cards
  "{var → distinct-value count} over the materialized relations in `ctx`. Seeds
   the probe-triggered re-order so a function's input-row estimate reflects the
   ACTUAL bound cardinalities (not the card-1 default), and so every already-
   bound var is in the re-order's runnability seed."
  [ctx]
  (persistent!
   (reduce (fn [m rel]
             (let [tuples (:tuples rel)]
               (reduce-kv (fn [m v idx]
                            (assoc! m v (count (into #{} (map #(nth % idx)) tuples))))
                          m (:attrs rel))))
           (transient {}) (:rels ctx))))

(defn- probe-card
  "MEASURE the relation cardinality running `op` would produce against the
   already-materialized `ctx` — exact, not estimated. For an index-backed
   pattern-scan this is a single SIP read (restricted to the bound probe-set),
   so a row-reducing join returns its small true size and a row-expanding join
   its true blow-up. Pure read over immutable indexes; the result is discarded.
   Returns nil for op types we don't probe."
  [op-db op ctx]
  (case (:op op)
    :pattern-scan (count (:tuples (execute-pattern-scan op-db op (:cancel ctx) (:rels ctx))))
    ;; A cost probe materializes the same fused join as execution. Do not
    ;; bypass the guard merely to measure a candidate before dispatch.
    :entity-group (when (nil? resource/*max-intermediate-slots*)
                    (ctx-total-tuples (first (execute-fused-scan-rel op-db (:scan-op op) (:merge-ops op) ctx))))
    nil))

(defn- probe-candidate?
  "Can `op` be run early to (potentially) change a function's input? It must be
   an index-backed producer sharing a free var with `in-vars`, on the default
   source, whose own required vars are already bound."
  [op in-vars bound]
  (and (#{:pattern-scan :entity-group} (:op op))
       (not (:source op))
       (some in-vars (:vars op))
       (let [[req pol] (plan/op-required-vars op)]
         (case pol
           :none true
           :all  (every? bound req)
           :any  (boolean (some bound req))
           true))))

(defn- ctx-rows-over
  "Rows the function would iterate over `in-vars` = the size of the production it
   runs against = the product of the (disjoint) ctx relations that hold any of
   those vars. Using the product (not the first/any rel) is essential: a graph
   arg like ?g sits in its own 1-tuple rel, so picking that rel alone would make
   every reducing join look like an expander and wrongly hoist the function."
  [ctx in-vars]
  (max 1 (long (->> (:rels ctx)
                    (filter (fn [rel] (some in-vars (keys (:attrs rel)))))
                    (map (fn [rel] (count (:tuples rel))))
                    (reduce * 1)))))

(defn- hoist-expensive-fn
  "The runtime HALF of the single cost model: static `op-cost` correctly defers an
   expensive function behind row-reducing joins and cheaper functions, but it also
   over-defers it behind an input-EXPANDING join (which static stats can't tell
   from a reducing one). Before running group `op` at `idx`, if a pending
   downstream expensive function is ready and `op` would EXPAND its input
   (measured rows > the function's current input rows), pull that function ahead
   of `op` so it runs on the smaller pre-expansion relation. Row-reducing groups
   are left ahead of the function — the beneficial order. Returns a reordered plan
   or nil. Gated on :exec-cost-fn + a direct shared input var, so MUTUAL-style
   deferral behind a cheaper function's OUTPUT filter is untouched."
  [plan idx ctx db op]
  (when (and (#{:pattern-scan :entity-group} (:op op)) (pss-instance? (:eavt db)))
    (let [ops (:ops plan)
          rest-ops (subvec ops idx)
          bound (into #{} (mapcat (comp keys :attrs)) (:rels ctx))
          ready-expensive-fn?
          (fn [o] (and (= :function (:op o)) (:exec-cost-fn o) (not (:probed? o)) (nil? (:source o))
                       (let [[req pol] (plan/op-required-vars o)]
                         (case pol :none true :all (every? bound req)
                               :any (boolean (some bound req)) true))))
          cand-fns (filter (fn [o]
                             (and (ready-expensive-fn? o)
                                  (some (set (plan/args-free-vars (:args o))) (:vars op))))
                           (rest rest-ops))]
      (when (seq cand-fns)
        (when-let [op-rows (probe-card db op ctx)]
          (let [hoistable (filter (fn [f]
                                    (> (long op-rows)
                                       (long (ctx-rows-over ctx (set (plan/args-free-vars (:args f)))))))
                                  cand-fns)]
            (when (seq hoistable)
              (let [vc (ctx-var-cards ctx)
                    f (apply min-key #(plan/op-cost % bound vc) hoistable)
                    rest' (into [(assoc f :probed? true)]
                                (filterv #(not (identical? % f)) rest-ops))]
                (assoc plan :ops (into (subvec ops 0 idx) rest'))))))))))

(defn- attach-scan [ctx db slots relation #?@(:cljs [ids])]
  (binding [rel/*implicit-source* db
            #?@(:cljs [rel/*join-ids* ids])
            rel/*pattern-slots* slots]
    (update ctx :rels rel/collapse-rels relation)))

#?(:cljs
   (defn call-kind
     "Classify a CLJS call without invoking it. Only the standard resolver
      gives qualified API names their embedded read semantics."
     [f]
     (when (symbol? f)
       (let [safe? (identical? qr/*symbol-resolver* qr/safe-symbol-resolver)]
         (case f
           (get-else get-some) :db-function
           missing? :db-predicate
           (q datahike.query/q) :query
           datahike.api/q (when safe? :query)
           datahike.api/pull (when safe? :pull)
           datahike.api/pull-many (when safe? :pull-many)
           (when (or (contains? @registered-built-ins f)
                     (and safe?
                          (or (contains? qr/safe-fns f)
                              (when-let [registered (get (qr/registered) f)]
                                (identical? registered (qr/safe-symbol-resolver f))))))
             :local))))))

#?(:cljs
   (defn predicate-binding [clause]
     ;; A database predicate binds true or drops the row on nil.
     (conj (vec clause) '_)))

#?(:cljs
   (defn- prepare-rule [op reject!]
     ;; A recursive round can reuse immutable scan results. Compile each
     ;; static scan to an input of the ordinary fixpoint executor. Reject
     ;; branches that could perform more reads inside a round.
     (let [inputs (volatile! {})
           step (fn [s]
                  (when (or (:source s) (:optional? s) (:anti? s) (:demand-unbounded? s)) (reject!))
                  (case (:op s)
                    :rule-lookup s
                    (:predicate :function) (if (= :local (call-kind (:fn-sym s))) s (reject!))
                    :pattern-scan
                    (let [key (select-keys s [:index :clause :pushdown-preds])]
                      (vswap! inputs assoc key s)
                      (assoc s :op ::rule-input ::key key))
                    (reject!)))
           branch (fn [plan]
                    (when (or (:has-passthrough? plan) (seq (:pass-through-vars plan)) (seq (:caller-inputs plan))) (reject!))
                    (assoc plan :ops (mapv step (plan/relation-ops (:ops plan) false))))
           prepare #(mapv branch %)
           plans (into {} (map (fn [[k p]]
                                 [k (-> p
                                        (update :base-plans prepare)
                                        (update :rec-clause-versions prepare))]))
                       (:scc-rule-plans op))
           root (get plans (:rule-name op))]
       (when-not root (reject!))
       (assoc op :scc-rule-plans plans :base-plans (:base-plans root)
              :rec-clause-versions (:rec-clause-versions root) ::inputs @inputs))))

#?(:cljs
   (defn- join-slots [ctx db op]
     (rel/input-slots (entity-slots-for-clauses db (:clause op) nil) (::lookup-vars ctx))))

#?(:cljs
   (defn- join-rows [ctx db slots rows]
     (async
      (let [{:keys [within read-opts]} (:datahike.query/scope ctx)
            ids (await (within rel/prepare-join-ids db (:rels ctx) slots read-opts))]
        (within attach-scan ctx db slots rows ids)))))

#?(:cljs
   (defn reverse-match
     "Match the direct entity lookup for missing?. An unindexed attribute
      needs a value filter before demand, even if the first row is visible."
     [db attr eid opts]
     (if (dbu/indexing? db attr)
       (dbi/datoms db :avet [attr eid] (assoc opts :limit 1))
       (let [[from to] (compute-slice-bounds nil :aevt nil attr nil)]
         (dbi/scan db :aevt from to (comp (filter #(= eid (:v %))) (take 1)) opts)))))

#?(:cljs
   (defn read-pattern
     "One scan and join for the relational resolver. Its clause order and
      bindings are already fixed, so it needs only physical index selection."
     [ctx db pattern slots stable]
     (let [within (:within (:datahike.query/scope ctx))
           [e a v] pattern
           index (plan/select-index {:e e :a a :v v}
                                    {:indexed? (and (not (symbol? a)) (dbu/indexing? db a))}
                                    true false)
           op {:clause pattern :index index}]
       (async
        (let [rows (await (within bound-scan ctx db op nil))
              rows (if stable (within update rows :tuples #(mapv stable %)) rows)]
          (await (join-rows ctx db slots rows)))))))

#?(:cljs
   (defn- frontier-reader [db op within]
     ;; Lowering proves both that the recursive step is exactly E+ and
     ;; that E is a single forward reference. prepare-rule excludes caller
     ;; inputs and pass-throughs. Neither proof in isolation is sufficient.
     (when (and (:base-scan-attr op)
                (= :entity (get-in op [:scc-rule-plans (:rule-name op) :closure-domain]))
                (= 0 (ground-closure-position op nil)))
       (let [plan (first (:base-plans op))
             key (::key (first (:ops plan)))
             scan (get (::inputs op) key)
             remaining (volatile! max-probe-rows)
             full (volatile! nil)]
         (fn [ctx]
           (async
            (let [ids (when (and (nil? @full) (pos? @remaining))
                        (within scan-probes db scan (:rels ctx) nil))
                  probes (when (<= (count ids) @remaining) ids)
                  rows (or @full (await (within cljs-pattern-scan db scan (:cancel ctx) probes nil (:read-opts (:datahike.query/scope ctx)))))]
              ;; On a wide frontier or a long path, retain the complete
              ;; input once and continue with the same frontier and seen set.
              (if probes
                (vswap! remaining - (count probes))
                (vreset! full rows))
              (within execute-branch-plans db [plan] (assoc ctx ::rule-inputs {key rows}) (:head-vars op)))))))))

#?(:cljs
   (defn- run-rule [op ctx db]
     (let [within (:within (:datahike.query/scope ctx))
           account (resource/account :rule-inputs)
           load-edges (frontier-reader db op within)
           seed (assoc ctx :rels [] ::lookup-vars #{})
           slots (rel/input-slots ((:datahike.query/rule-slots ctx) db (:clause op)) (::lookup-vars ctx))]
       (async
        (let [result (if load-edges
                       (await (within execute-ground-closure db seed (first (:base-plans op))
                                      (:head-vars op) (:call-args op) 0 load-edges))
                       (loop [xs (seq (::inputs op)) inputs {}]
                         (if-let [[key scan] (first xs)]
                           (let [r (await (within cljs-pattern-scan db (assoc scan ::rule-account account)
                                                  (:cancel ctx) nil nil (:read-opts (:datahike.query/scope ctx))))]
                             (recur (next xs) (assoc inputs key r)))
                           (within execute-recursive-rule db op (assoc seed ::rule-inputs inputs)))))]
          (await (join-rows ctx db slots (first (:rels result)))))))))

#?(:cljs
   (defn- async-steps
     "Validate the entire tree before executing a branch. Expand fused
      entity groups into their constituent scans in planner order."
     [plan sources]
     (let [ops (plan/relation-ops (:ops plan) false)
           reject! #(throw (ex-info "Unsupported asynchronous plan"
                                    {:error :query/unsupported-async :ops (mapv :op ops)}))]
       (when (or (empty? ops) (:has-passthrough? plan)) (reject!))
       (mapv (fn [op]
               (when (or (:optional? op) (:anti? op)
                         (and (:source op) (not (contains? sources (:source op)))))
                 (reject!))
               (case (:op op)
                 :pattern-scan op
                 :recursive-rule (prepare-rule op reject!)
                 (:function :predicate)
                 (case (call-kind (:fn-sym op))
                   :local op
                   :db-function (assoc op :op ::read-binding)
                   :db-predicate (assoc op :op ::read-binding :clause (predicate-binding (:clause op)))
                   (reject!))
                 (:or :or-join) (update op :branches #(mapv (fn [p] (async-steps p sources)) %))
                 (:not :not-join) (update op :sub-plan async-steps sources)
                 (reject!)))
             ops))))

#?(:cljs
   (defn- run-steps [steps context db demand]
     (let [within (:within (:datahike.query/scope context))]
       (async
        (loop [ctx context remaining (seq steps)]
          (if-let [op (first remaining)]
            (let [source (if-let [src (:source op)] (get (:sources ctx) src) db)
                  _ (when (seq (:required-rule-vars op))
                      (within rel/check-all-bound ctx (:required-rule-vars op) (:clause op)))
                  next-ctx
                  (case (:op op)
                    :recursive-rule
                    (await (within run-rule op ctx source))

                    (:or :or-join)
                    (let [vars (if (= :or-join (:op op)) (:join-vars op) (:vars op))
                          seed (within rel/limit-context ctx vars)
                          outcomes (loop [xs (seq (:branches op)) acc []]
                                     (if xs
                                       (let [branch (await (run-steps (first xs) seed source nil))]
                                         (recur (next xs) (conj acc (within or-branch-rel branch vars))))
                                       acc))]
                      (within combine-or-branches ctx op outcomes))

                    (:not :not-join)
                    (let [[outer seed] (within negation-input ctx op)
                          result (await (run-steps (:sub-plan op) seed source nil))]
                      (within finish-negation ctx op outer result))

                    :function (within bind-by-fn-strict ctx (:clause op))
                    ::read-binding (await (within bind-by-fn-strict ctx (:clause op)))
                    :predicate (within (rel/get-legacy-fn :filter-by-pred) ctx (:clause op))

                    :pattern-scan
                    (let [rows (await (within bound-scan ctx source op demand))
                          slots (join-slots ctx source op)]
                      (await (join-rows ctx source slots rows))))]
              (recur (cond-> next-ctx
                       (and (:binding op) (#{:function ::read-binding} (:op op)))
                       (update ::lookup-vars into (analyze/extract-vars (:binding op))))
                     (next remaining)))
            ctx))))))

#?(:cljs
   (defn prepare-async [plan sources]
     (try (async-steps plan sources)
          (catch :default e
            (when-not (= :query/unsupported-async (:error (ex-data e))) (throw e))))))

#?(:cljs
   (defn execute-plan-async [steps context db find-vars requested]
     (let [demand (when (and requested (= 1 (count steps)))
                    (let [source (get (:sources context) (:source (first steps)) db)
                          historical? (dbi/context-historical? (dbi/-search-context source))]
                      (when-not historical?
                        (safe-direct-demand requested steps steps find-vars nil))))]
       (run-steps steps (assoc context ::lookup-vars (rel/context-bound-vars context)) db demand))))

(defn execute-plan
  "Execute a query plan with adaptive replanning.
   After each op, compares actual cardinality to estimate. If the ratio
   exceeds replan-threshold (10x), re-orders remaining ops.

   Expensive functions (those carrying :datahike/cost via :exec-cost-fn) are
   additionally PROBE-SUNK: before running one, the deferred index-backed joins
   on its input are measured against the live relation; a join that REDUCES the
   input is re-ordered ahead of the function (so it runs on fewer rows), while
   one that EXPANDS it stays behind. This resolves the row-reducing-vs-expanding
   join ambiguity that no static cost model can (correlation/skew is invisible
   to per-attribute stats) — see plan/op-required-vars and the cost oracle.
   Takes and returns a query context."
  [plan context db]
  (cond
    (:has-passthrough? plan)
    (throw (ex-info "Unsupported plan reached execution"
                    {:error :query/unsupported-plan :op (:unsupported-op plan)}))

    (:ordered-stages plan)
    (reduce (fn [ctx stage] (execute-plan stage ctx db)) context (:ordered-stages plan))

    :else
    (let [replan-fn (if (or (next (:sources context)) (not (contains? (:sources context) '$)))
                      (fn [plan idx actual _]
                        (binding [logical/*source-plans* (logical/planning-sources (:sources context))]
                          (plan/replan plan idx actual (logical/planning-db db))))
                      plan/replan)
          ops (plan/relation-ops (:ops plan) true)
          plan (if (identical? ops (:ops plan)) plan (assoc plan :ops ops))]
      (loop [ctx context
             plan plan
             idx 0]
        (if (>= idx (count (:ops plan)))
          ctx
          (let [_ (check-cancel! (:cancel ctx))
                op (nth (:ops plan) idx)
                _ (when (seq (:required-rule-vars op))
                    (rel/check-all-bound ctx (:required-rule-vars op) (:clause op)))
                estimated-card (:estimated-card op)
                ;; Resolve the db for this op — may differ from default $ for multi-source queries
                op-db (if-let [src (:source op)]
                        (or (get (:sources ctx) src)
                            (do (log/warn :datahike/source-not-found "Source not found in query context, using default db"
                                          {:source src :available (set (keys (:sources ctx)))})
                                db))
                        db)]
            ;; Runtime corrector for the one thing static cost can't know: pull an
            ;; expensive function ahead of a group that would EXPAND its input.
            (if-let [plan' (hoist-expensive-fn plan idx ctx op-db op)]
              (recur ctx plan' idx)
              (case (:op op)
              ;; Entity group — fused scan+merges (only works with concrete DB sources
              ;; that have PersistentSortedSet indexes — temporal DBs like SinceDB/AsOfDB
              ;; filter via context, not index structure, so fused scan would bypass filters)
                :entity-group
                (let [ti (temporal-info op-db)]
                  ;; Under the internal size policy, keep planner ordering but
                  ;; let per-pattern lookup reach the guarded relation joins.
                  (cond
                ;; Single temporal wrapper over a PSS-backed origin — stay on the
                ;; FUSED path (temporal-aware execute-group-direct + SIP probe)
                ;; rather than the per-clause legacy lookup-batch-search fallback.
                    (and (nil? resource/*max-intermediate-slots*)
                         (some? ti) (pss-instance? (:eavt (:origin-db ti))))
                    (let [[ctx' _] (execute-temporal-group-rel op-db op ctx ti)
                          actual-card (ctx-total-tuples ctx')
                      ;; Re-plan cardinality estimation reads index subtree counts
                      ;; (estimate-pattern → -has-subtree-counts?), which live on the
                      ;; origin's PSS indexes — the temporal wrapper has none. Estimate
                      ;; against the origin (filtering only changes counts, not the
                      ;; relative ordering the re-plan decides); execution still uses op-db.
                          plan' (if (and (> (- (count (:ops plan)) idx) 2)
                                         (should-replan? actual-card estimated-card))
                                  (replan-fn plan idx actual-card (:origin-db ti))
                                  plan)]
                      (recur ctx' plan' (inc idx)))

                    (and (nil? resource/*max-intermediate-slots*)
                         (pss-instance? (:eavt op-db)))
                    (let [[ctx' consumed] (execute-fused-scan-rel op-db (:scan-op op) (:merge-ops op) ctx)
                          actual-card (ctx-total-tuples ctx')
                          plan' (if (and (> (- (count (:ops plan)) idx) 2)
                                         (should-replan? actual-card estimated-card))
                                  (replan-fn plan idx actual-card op-db)
                                  plan)]
                      (recur ctx' plan' (inc idx)))
                ;; Temporal/non-standard DB — fall back to per-clause legacy lookup.
                ;; lookup-batch-search takes [source context orig-pattern resolved-pattern];
                ;; passing clause twice is intentional (no resolution needed in fallback).
                ;;
                ;; Optional merges (LOptionalScan from get-else) require left-outer
                ;; semantics with a default-on-miss. lookup-batch-search is inner-join,
                ;; so we route optional merges through bind-by-fn (which evaluates
                ;; -get-else per row, mirroring the legacy engine).
                    :else
                    (let [scan-clause (:clause (:scan-op op))
                          scan-evar (first scan-clause)
                          all-merge-ops (:merge-ops op)
                          regular-merge-clauses (mapv :clause
                                                      (filter (fn [m] (not (or (:anti? m) (:optional? m))))
                                                              all-merge-ops))
                          optional-merge-ops (filterv :optional? all-merge-ops)
                          anti-clauses (mapv :clause (filter :anti? all-merge-ops))
                      ;; Run scan with full ctx so upstream constants/constraints
                      ;; (e.g. const-bound safe-vars, lookup-refs in v) feed into
                      ;; the scan's substitution.
                          ctx-after-scan (binding [rel/*implicit-source* op-db]
                                           (#?(:clj legacy/lookup-batch-search :cljs (rel/get-legacy-fn :lookup-batch-search))
                                            op-db ctx scan-clause scan-clause))
                      ;; For each merge clause, trim ctx to rels connected to the
                      ;; scan entity-var. Independent upstream rels (no shared var
                      ;; with scan-derived rels) would otherwise cause
                      ;; lookup-batch-search to substitute the cartesian of all
                      ;; bound rels — a blowup when upstream and scan-rel are
                      ;; both large but disjoint. After lookup we re-add the
                      ;; aside rels; collapse-rels hash-joins on shared vars
                      ;; (e.g. the merge-introduced v-var) — semantically
                      ;; equivalent to cartesian-then-filter, but avoids the
                      ;; quadratic substitution.
                          contains-scan-evar? (fn [r] (contains? (set (keys (:attrs r))) scan-evar))
                          ctx' (binding [rel/*implicit-source* op-db]
                                 (reduce (fn [c clause]
                                           (let [{scan-rels true other-rels false}
                                                 (group-by contains-scan-evar? (:rels c))
                                                 trimmed-ctx (assoc c :rels (vec scan-rels))
                                                 after-merge (#?(:clj legacy/lookup-batch-search :cljs (rel/get-legacy-fn :lookup-batch-search))
                                                              op-db trimmed-ctx clause clause)
                                                 final-rels (reduce rel/collapse-rels
                                                                    (:rels after-merge)
                                                                    (or other-rels []))]
                                             (assoc c :rels final-rels)))
                                         ctx-after-scan regular-merge-clauses))
                      ;; Optional merges via per-row bind-by-fn(get-else). Synthetic
                      ;; clause is [e-var attr bind-var] (attr already resolved to eid
                      ;; in :attribute-refs? mode by logical.cljc).
                          ctx' (binding [rel/*implicit-source* op-db]
                                 (reduce (fn [c opt-merge]
                                           (bind-by-fn-strict c (optional-lookup-clause opt-merge (:source op))))
                                         ctx' optional-merge-ops))
                      ;; Apply anti-merges: look up each anti clause and subtract its matches
                          ctx' (binding [rel/*implicit-source* op-db]
                                 (reduce (fn [c anti-clause]
                                           (let [join-rel (reduce rel/hash-join (:rels c))
                                                 neg-ctx (#?(:clj legacy/lookup-batch-search :cljs (rel/get-legacy-fn :lookup-batch-search))
                                                          op-db (assoc c :rels [join-rel]) anti-clause anti-clause)
                                                 neg-join (when (and neg-ctx (seq (:rels neg-ctx)))
                                                            (reduce rel/hash-join (:rels neg-ctx)))
                                                 result (if neg-join (rel/subtract-rel join-rel neg-join) join-rel)]
                                             (assoc c :rels [result])))
                                         ctx' anti-clauses))
                      ;; Apply pushed-down predicates as post-filters. The
                      ;; planner records each push-down predicate's original
                      ;; clause in the scan-op's :pushdown-preds list and adds
                      ;; the clause to the plan's :consumed-preds set, so the
                      ;; clause-level predicate isn't emitted as its own
                      ;; :predicate op. The fused PSS scan path applies these
                      ;; via slice bounds + strict-filter inside
                      ;; execute-fused-scan-rel; the temporal fallback uses
                      ;; lookup-batch-search which doesn't honor :pushdown-preds,
                      ;; so without a post-filter the predicate is silently
                      ;; dropped — surfaced in jobtech daynotes tests as rows
                      ;; matching ?inst < ?from-version that should have been
                      ;; filtered out.
                          pushdown-pred-clauses
                          (concat (mapv :pred-clause (:pushdown-preds (:scan-op op)))
                                  (mapcat #(mapv :pred-clause (:pushdown-preds %)) all-merge-ops))
                          ctx' (binding [rel/*implicit-source* op-db]
                                 (reduce (fn [c pred-clause]
                                           (#?(:clj legacy/filter-by-pred :cljs (rel/get-legacy-fn :filter-by-pred))
                                            c pred-clause))
                                         ctx' (filter some? pushdown-pred-clauses)))]
                      (recur ctx' plan (inc idx)))))

              ;; Single pattern scan
                :pattern-scan
                (if (:optional? op)
                ;; Standalone optional scan (get-else whose e-var isn't shared
                ;; with a groupable scan — e.g. e bound by an :in binding, or a
                ;; NAMED-source query where source mismatch prevents fusing).
                ;; The plain scan path is an inner join: it would emit only
                ;; entities HAVING the attribute and silently drop the ones
                ;; the default is FOR (issue #884). Route through bind-by-fn
                ;; for left-outer-with-default, naming the op's actual source —
                ;; a named source ($data) resolves via :sources; the previous
                ;; '$-hardcoded reconstruction did not.
                  (let [fn-clause (optional-lookup-clause op (:source op))
                        ctx' (binding [rel/*implicit-source* op-db]
                               (bind-by-fn-strict ctx fn-clause))
                        ;; lookup via bind-by-fn doesn't honor :pushdown-preds;
                        ;; re-apply them as post-filters (cf. the temporal
                        ;; fallback below).
                        ctx' (binding [rel/*implicit-source* op-db]
                               (reduce (fn [c pred-clause]
                                         (#?(:clj legacy/filter-by-pred :cljs (rel/get-legacy-fn :filter-by-pred))
                                          c pred-clause))
                                       ctx' (filter some? (mapv :pred-clause (:pushdown-preds op)))))]
                    (recur ctx' plan (inc idx)))
                  (if (and op-db (not (dbu/db? op-db)))
                ;; Non-db source (e.g. collection $b) — use legacy lookup
                ;; lookup-pattern-coll takes [source orig-pattern resolved-pattern];
                ;; passing clause twice — no resolution needed in fallback.
                    (let [new-rel (#?(:clj legacy/lookup-pattern-coll :cljs (rel/get-legacy-fn :lookup-pattern-coll)) op-db (:clause op) (:clause op))
                          ctx' (binding [rel/*implicit-source* op-db
                                         rel/*pattern-slots* (entity-slots-for-clauses op-db (:clause op) nil)]
                                 (update ctx :rels rel/collapse-rels new-rel))]
                      (recur ctx' plan (inc idx)))
                    (if (not (pss-instance? (:eavt op-db)))
                      (let [ti (temporal-info op-db)
                            scan-attr (second (:clause op))]
                        (if (and (nil? resource/*max-intermediate-slots*)
                                 (some? ti)
                                 (pss-instance? (:eavt (:origin-db ti)))
                                 (not (:optional? op))
                                 (some? scan-attr) (not (symbol? scan-attr)))
                    ;; Temporal DB with a PSS-backed origin and a concrete-attr,
                    ;; non-optional pattern: stay on the FUSED seek path (per bound
                    ;; entity/value temporal index seeks via execute-group-direct +
                    ;; build-scan-slice) instead of the per-clause legacy
                    ;; lookup-batch-search, which cannot seek on a temporal wrapper
                    ;; and full-scans the attribute every call (catastrophic inside
                    ;; a recursive-rule fixpoint). Optional (get-else) and
                    ;; variable-attribute patterns stay on legacy below.
                          (let [[ctx' _] (execute-temporal-group-rel op-db op ctx ti)]
                            (recur ctx' plan (inc idx)))
                  ;; Temporal/non-standard DB — use legacy lookup with search context.
                  ;; lookup-batch-search takes [source context orig-pattern resolved-pattern];
                  ;; passing clause twice — no resolution needed in fallback.
                  ;; (Standalone optional scans never reach here — they are
                  ;; routed through bind-by-fn at the top of the :pattern-scan
                  ;; case, which also names the op's actual source.)
                          (let [ctx' (binding [rel/*implicit-source* op-db]
                                       (#?(:clj legacy/lookup-batch-search :cljs (rel/get-legacy-fn :lookup-batch-search)) op-db ctx (:clause op) (:clause op)))
                        ;; Re-apply pushed-down predicates as a post-filter.
                        ;; lookup-batch-search doesn't honor :pushdown-preds and
                        ;; the planner has already consumed the clause-level
                        ;; predicate (:consumed-preds), so without this filter
                        ;; the predicate is silently dropped. Symmetric with
                        ;; the entity-group branch above.
                                ctx' (binding [rel/*implicit-source* op-db]
                                       (reduce (fn [c pred-clause]
                                                 (#?(:clj legacy/filter-by-pred :cljs (rel/get-legacy-fn :filter-by-pred))
                                                  c pred-clause))
                                               ctx' (filter some? (mapv :pred-clause (:pushdown-preds op)))))]
                            (recur ctx' plan (inc idx)))))
                ;; DB source — use fused scan or single pattern scan
                      (let [;; Check if next ops form an ad-hoc fusable group
                            all-ops (:ops plan)
                            e-var (first (:clause op))
                            op-source (:source op)
                            fusable (when (and (nil? resource/*max-intermediate-slots*)
                                               (= :scan (:join-method op)) (empty? (:rels ctx)))
                                      (loop [j (inc idx) fused []]
                                        (if (>= j (count all-ops))
                                          fused
                                          (let [next-op (nth all-ops j)]
                                            (if (and (= :pattern-scan (:op next-op))
                                                     (= :lookup (:join-method next-op))
                                                     ;; a merge seeks by attribute
                                                     (plan/can-be-merge? next-op)
                                                     (= e-var (first (:clause next-op)))
                                               ;; Only fuse ops on the same source
                                                     (= op-source (:source next-op)))
                                              (recur (inc j) (conj fused next-op))
                                              fused)))))]
                        (if (seq fusable)
                          (let [[ctx' consumed] (execute-fused-scan-rel op-db op fusable ctx)
                                actual-card (ctx-total-tuples ctx')
                                plan' (if (and (> (- (count (:ops plan)) (+ idx consumed)) 1)
                                               (should-replan? actual-card estimated-card))
                                        (replan-fn plan (+ idx (dec consumed)) actual-card op-db)
                                        plan)]
                            (recur ctx' plan' (long (+ idx consumed))))
                          (let [new-rel (execute-pattern-scan op-db op (:cancel ctx) (:rels ctx))
                                ctx' (attach-scan ctx op-db (entity-slots-for-clauses op-db (:clause op) nil) new-rel #?@(:cljs [nil]))
                                actual-card (count (:tuples new-rel))
                                plan' (if (and (> (- (count (:ops plan)) idx) 2)
                                               (should-replan? actual-card estimated-card))
                                        (replan-fn plan idx actual-card op-db)
                                        plan)]
                            (recur ctx' plan' (inc idx))))))))

                :predicate
                (recur (#?(:clj legacy/filter-by-pred
                           :cljs (rel/get-legacy-fn :filter-by-pred))
                        ctx (:clause op))
                       plan (inc idx))

                :function
                (let [run-fn (fn [c o] (bind-by-fn-strict c (:clause o)))
                      in-vars (set (plan/args-free-vars (:args op)))
                      rest-ops (subvec (:ops plan) (inc idx))
                    ;; Only probe when it can pay off: the function is expensive
                    ;; (:exec-cost-fn), not already probed, on a PSS default
                    ;; source, AND some deferred index-backed op shares its input.
                      probe? (and (:exec-cost-fn op)
                                  (not (:probed? op))
                                  (nil? (:source op))
                                  (pss-instance? (:eavt op-db))
                                  (some #(and (#{:pattern-scan :entity-group} (:op %))
                                              (some in-vars (:vars %)))
                                        rest-ops))]
                  (if-not probe?
                    (recur (run-fn ctx op) plan (inc idx))
                    (let [cur-cards (ctx-var-cards ctx)
                          bound (set (keys cur-cards))
                        ;; Measure each candidate's true join size and inject it
                        ;; as the ordering cost (group-effective-card reads
                        ;; :scan-card first, then :estimated-card; op-output-cards
                        ;; reads :output-var-cards).
                          rest' (mapv (fn [o]
                                        (if (probe-candidate? o in-vars bound)
                                          (if-let [c (probe-card op-db o ctx)]
                                            (assoc o :scan-card c :estimated-card c
                                                   :output-var-cards (zipmap (:vars o) (repeat c)))
                                            o)
                                          o))
                                      rest-ops)
                        ;; Re-order the function together with the remaining ops,
                        ;; seeded with the live per-var cardinalities (MAP seed so
                        ;; the function's input-rows estimate is real; db=nil so
                        ;; the injected measured cards aren't re-derived away).
                          to-order (into [(assoc op :probed? true)] rest')
                          reordered (plan/order-plan-ops to-order cur-cards nil)
                          moved? (not= :function (:op (first reordered)))]
                      (if moved?
                      ;; A reducing join sank ahead of the function — splice the
                      ;; new order in and re-run from the function's slot.
                        (recur ctx
                               (assoc plan :ops (into (subvec (:ops plan) 0 idx) reordered))
                               idx)
                      ;; Nothing reduces the input (or only expansions remain) —
                      ;; run the function now; mark probed so we don't re-probe.
                        (recur (run-fn ctx op) plan (inc idx))))))

                (:or :or-join) (recur (execute-or op-db op ctx) plan (inc idx))
                (:not :not-join) (recur (execute-not op-db op ctx) plan (inc idx))

                :rule-lookup
                (let [;; Harvest the demand this lookup places on the accumulator
                      ;; (see `ctx-demand-tuples`). The sink is installed by
                      ;; `execute-recursive-rule` only when some input position is
                      ;; transformed, so an unaffected rule pays one map lookup.
                      _ (when-let [sink (:rule-demand-sink ctx)]
                          (when-let [dvars (:demand-vars op)]
                            (when-let [ts (ctx-demand-tuples (:rels ctx) dvars)]
                              (vswap! sink into ts))))
                      state (get (:rule-accumulators ctx) (:rule-name op))
                      acc-rel (get state (:mode op))
                      mapped-rel (when acc-rel
                                   (rel/->Relation (:call-attrs op)
                                                   (rule-call-tuples (:tuples acc-rel) (:checks op))))]
                  (recur (if mapped-rel
                           (update ctx :rels rel/collapse-rels mapped-rel)
                           ctx)
                         plan (inc idx)))

                #?@(:cljs
                    [::rule-input
                     (let [r (get (::rule-inputs ctx) (::key op))]
                       (when-not r (throw (ex-info "Missing recursive input" {:error :query/unsupported-async})))
                       (recur (attach-scan ctx op-db (join-slots ctx op-db op) r {}) plan (inc idx)))])
                :recursive-rule
                (recur (execute-recursive-rule op-db op ctx) plan (inc idx))

                :external-engine
                (recur (#?(:clj execute-external-engine
                           :cljs (fn [_ _ c] c)) op-db op ctx) plan (inc idx))

              ;; Unknown op — a plan/IR bug. Raise instead of skipping: silently
              ;; advancing past an op drops that clause's constraint from the
              ;; result (same silent-degradation class as the #814/#815 guard
              ;; history — see bind-by-fn-strict).
                (log/raise "Unknown plan operation"
                           {:error :query/plan :op (:op op) :clause (:clause op)})))))))))

;; ---------------------------------------------------------------------------
;; Columnar aggregate execution (JVM only)
;;
;; Instead of materializing tuples (Object[] → PersistentVector → HashSet),
;; writes scan+merge results directly into typed column arrays and delegates
;; aggregation to an external columnar engine (e.g. stratum).
;;
;; For a query like [:find ?d (avg ?s) (count ?e) :where [?e :dept ?d] [?e :salary ?s]]
;; this produces {":dept" String[], ":salary" long[]} and calls the engine's
;; group-by + aggregate, returning result tuples directly.

#?(:clj
   (defn execute-columnar-aggregate
     "Execute a single-group fusable plan, writing results directly into typed
   column arrays. Returns a vector of result tuples (vectors), or nil if
   the plan can't be executed this way.

   aggregate-fn: (fn [column-map group-cols agg-specs]) → seq of result tuples
     column-map: {col-keyword typed-array}
     group-cols: [keyword ...] — columns to group by
     agg-specs:  [[agg-op col-keyword] ...] — e.g. [[:avg :salary] [:count]]

   find-elements: parsed find elements (Variable, Aggregate)
   cancel: optional IDeref; see execute-plan-direct.
   plan, db: as usual"
     [plan db find-elements aggregate-fn cancel & [context]]
     (let [ops (:ops plan)]
       (when (and (nil? resource/*max-intermediate-slots*)
                  (not (:has-passthrough? plan))
                  (seq ops)
                  (every? #(#{:entity-group :pattern-scan} (:op %)) ops)
                  (not-any? :source ops)
                  (= 1 (count (filterv #(#{:entity-group :pattern-scan} (:op %)) ops))))
         (let [groups (filterv #(#{:entity-group :pattern-scan} (:op %)) ops)
               g (first groups)
               scan-op (entity-group-scan-op g)
               merge-ops (entity-group-merge-ops g)
            ;; Collect all vars from the plan
               all-vars (into [] (:vars g))

            ;; First pass: execute the fused scan to get Object[] tuples
            ;; (reuses the proven execute-group-direct infrastructure)
               result-list (make-result-list 4000)]
           (execute-group-direct db scan-op merge-ops all-vars nil
                                 result-list nil 0 nil 0 -1 nil
                                 :pipeline (:pipeline g)
                                 :cancel cancel)
           ;; Apply attached predicates (post-scan filters from pushdown)
           ;; These are predicates that were attached to the group during planning
           ;; but not pushed into index bounds — they filter result tuples.
           (when-let [attached (seq (:attached-preds g))]
             (apply-attached-preds result-list attached
                                   (vec (or (:output-vars g) (:vars g)))
                                   all-vars nil context))
           (let [n (.size ^java.util.ArrayList result-list)]
             (when (pos? n)
               (let [attrs (into {} (map-indexed (fn [i v] [v i]) all-vars))

                  ;; Map find-elements to column info
                  ;; Group-by columns: Variable elements → column keyword + index in tuple
                  ;; Aggregate columns: Aggregate elements → agg-op + column keyword + index
                     group-cols (vec (keep-indexed
                                      (fn [_fi fe]
                                        (when-not (instance? datalog.parser.type.Aggregate fe)
                                          (let [var-sym (.-symbol ^datalog.parser.type.Variable fe)
                                                col-idx (get attrs var-sym)]
                                            (when col-idx
                                              {:var var-sym
                                               :col-key (keyword (name var-sym))
                                               :col-idx col-idx}))))
                                      find-elements))
                     agg-cols (vec (keep-indexed
                                    (fn [_fi fe]
                                      (when (instance? datalog.parser.type.Aggregate fe)
                                        (let [agg-sym (.-symbol ^datalog.parser.type.PlainSymbol (.-fn ^datalog.parser.type.Aggregate fe))
                                              agg-args (.-args ^datalog.parser.type.Aggregate fe)
                                            ;; The last arg is the variable being aggregated
                                            ;; (count has no explicit var — counts rows)
                                              agg-var (when (and (seq agg-args)
                                                                 (instance? datalog.parser.type.Variable (last agg-args)))
                                                        (.-symbol ^datalog.parser.type.Variable (last agg-args)))
                                              col-idx (when agg-var (get attrs agg-var))]
                                          {:agg-op (keyword (name agg-sym))
                                           :var agg-var
                                           :col-key (when agg-var (keyword (name agg-var)))
                                           :col-idx col-idx
                                           :find-idx _fi
                                           ;; `(min N ?x)` / `(max N ?x)` return the
                                           ;; N smallest/largest as a COLLECTION —
                                           ;; a different contract from scalar
                                           ;; min/max. Only the last arg is read
                                           ;; here, so a leading count was silently
                                           ;; dropped and the query answered `10`
                                           ;; where it should answer `[10]`. Record
                                           ;; the arity so this path can decline.
                                           :extra-args? (> (count agg-args) 1)})))
                                    find-elements))

                  ;; Datalog aggregation operates on the DEDUPLICATED projection
                  ;; of the find tuple space (no :with here — the columnar path
                  ;; is gated on its absence). The wide tuples from the fused
                  ;; scan carry every group var — a card-many value var or the
                  ;; entity var projected away multiplies rows that are
                  ;; identical once projected to [group-vars ∪ agg-vars], so
                  ;; aggregating the wide rows over-counted ((count ?e)
                  ;; returned the row count) and skewed sums/averages.
                  ;;
                  ;; PERF: dedup costs a projection + hash per row, so the
                  ;; common benchmark shapes (entity var and all card-many
                  ;; value vars inside the projection → duplicates impossible)
                  ;; keep the original straight array→typed-array extraction.
                     needed-idxs (vec (distinct (concat (map :col-idx group-cols)
                                                        (keep :col-idx agg-cols))))
                     projected-vars (into #{} (concat (map :var group-cols)
                                                      (keep :var agg-cols)))
                     scan-clause (:clause scan-op)
                  ;; Whether the entity and the projected vars fix the one datom
                  ;; that `op` matched. A slot the projection cannot see may hold
                  ;; several: the blank value of a card-many attribute, or an
                  ;; attribute variable. An anti-merge only excludes rows.
                     one-datom? (fn [op]
                                  (let [[_ a v] (:clause op)
                                        fixed? (fn [slot]
                                                 (and (some? slot)
                                                      (or (not (symbol? slot))
                                                          (contains? projected-vars slot))))]
                                    (or (:anti? op)
                                        (if (symbol? a)
                                          (and (fixed? a) (fixed? v))
                                          (or (get-in op [:schema-info :card-one?] true)
                                              (fixed? v))))))
                     dupes-impossible? (and (contains? projected-vars (first scan-clause))
                                            (every? one-datom? (cons scan-op merge-ops)))
                     ;; Slow path only: projected row arrays, deduped by content
                     ;; (Arrays/asList views hash/compare by content, no copy).
                     ^java.util.ArrayList rows
                     (when-not dupes-impossible?
                       (let [seen (java.util.HashSet.)
                             acc (java.util.ArrayList.)
                             k (count needed-idxs)]
                         (dotimes [i n]
                           (let [^objects wide (.get ^java.util.ArrayList result-list i)
                                 proj (object-array k)]
                             (dotimes [j k]
                               (aset proj j (aget wide (int (nth needed-idxs j)))))
                             (when (.add seen (java.util.Arrays/asList proj))
                               (.add acc proj))))
                         acc))
                     n' (if dupes-impossible? n (.size rows))
                     idx->pos (if dupes-impossible?
                                (into {} (map (fn [idx] [idx idx])) needed-idxs)
                                (into {} (map-indexed (fn [pos idx] [idx pos]) needed-idxs)))
                     row-at (if dupes-impossible?
                              (fn ^objects [i] (.get ^java.util.ArrayList result-list i))
                              (fn ^objects [i] (.get rows i)))

                  ;; Extract typed columns from the (possibly deduplicated)
                  ;; rows. The column's type is decided by EVERY value in it, not
                  ;; by a sample of row 0: a column holding 10 then 2.5 is not a
                  ;; long column, and typing it from the first value truncated
                  ;; every Double into a long[] — `(sum ?x)` over 10, 2.5
                  ;; answered 12 instead of 12.5, and swapping the two rows made
                  ;; the same query correct. Undeclared attributes and
                  ;; `:schema-flexibility :read` make a mixed column easy to
                  ;; produce, and this path needs no secondary index to run, so
                  ;; the truncation reached ordinary queries.
                  ;;
                  ;; A column qualifies for a primitive array only when EVERY
                  ;; value has the same type; anything mixed falls to Object[],
                  ;; which `type-safe?` below already refuses for a value
                  ;; aggregate, so the query takes the relation path and is
                  ;; right. Note it must not merely WIDEN a mixed Long/Double
                  ;; column to double[]: the same extraction feeds GROUP keys,
                  ;; and widening turned the group `10` into `10.0` in the
                  ;; result. The scan is O(rows) over a column this code is
                  ;; about to materialize anyway.
                     column-kind
                     (fn [pos]
                       (loop [i 0, k nil]
                         (if (>= i n')
                           (or k :object)
                           (let [v (aget ^objects (row-at i) pos)
                                 vk (cond
                                      (instance? Long v) :long
                                      (instance? Double v) :double
                                      (instance? String v) :string
                                      :else :object)]
                             (cond
                               (= :object vk) :object
                               (nil? k) (recur (inc i) vk)
                               (= k vk) (recur (inc i) k)
                               :else :object)))))

                     extract-column
                     (fn [col-idx]
                       (let [pos (int (get idx->pos col-idx))
                             kind (if (zero? n') :object (column-kind pos))]
                         (cond
                           (= :long kind)
                           (let [arr (long-array n')]
                             (dotimes [i n']
                               (aset arr i (long (aget ^objects (row-at i) pos))))
                             arr)

                           (= :double kind)
                           (let [arr (double-array n')]
                             (dotimes [i n']
                               (aset arr i (double (aget ^objects (row-at i) pos))))
                             arr)

                           (= :string kind)
                           (let [arr ^"[Ljava.lang.String;" (make-array String n')]
                             (dotimes [i n']
                               (aset arr i ^String (aget ^objects (row-at i) pos)))
                             arr)

                           :else
                        ;; Generic object array for other types (keywords, etc.)
                           (let [arr (object-array n')]
                             (dotimes [i n']
                               (aset arr i (aget ^objects (row-at i) pos)))
                             arr))))

                  ;; Build column map for the aggregate engine
                     column-map (into {}
                                      (concat
                                       (map (fn [{:keys [col-key col-idx]}]
                                              [col-key (extract-column col-idx)])
                                            group-cols)
                                       (keep (fn [{:keys [col-key col-idx]}]
                                               (when col-idx
                                                 [col-key (extract-column col-idx)]))
                                             agg-cols)))

                     group-keys (mapv :col-key group-cols)
                     agg-specs (mapv (fn [{:keys [agg-op col-key]}]
                                       (if col-key
                                         [agg-op col-key]
                                         [agg-op])) ;; e.g. [:count] with no column
                                     agg-cols)
                  ;; VALUE aggregates (min/max/sum/avg/…) are only handed to the
                  ;; columnar engine over NUMERIC columns: over an object/string
                  ;; column it returns argmin-style ROW INDICES, which the old
                  ;; code passed through as values ([:find ?e (min ?n)] returned
                  ;; 0,1,2… instead of names). Everything else falls through
                  ;; (return nil) to the relation path, which is correct for
                  ;; any comparable type. :count/:count-distinct are type-safe.
                     numeric-array? (fn [col]
                                      (let [c (.getName (class col))]
                                        (or (= c "[J") (= c "[D"))))
                     type-safe? (every? (fn [{:keys [agg-op col-key]}]
                                          (or (nil? col-key)
                                              (#{:count :count-distinct} agg-op)
                                              (numeric-array? (get column-map col-key))))
                                        agg-cols)
                  ;; An aggregate with a count argument is a different function
                  ;; than its scalar namesake; this path computes only the
                  ;; scalar. Fall through to the relation path, which
                  ;; implements both.
                     arity-safe? (not-any? :extra-args? agg-cols)]

              ;; Call the external aggregate engine
                 (when (and type-safe? arity-safe?)
                   (aggregate-fn column-map group-keys agg-specs))))))))))
