(ns ^:no-doc datahike.query.fixpoint
  "Recursive rules, bottom-up, driven by what the call asks for.

   `program/rewrite` turns the rules and the call into a program that derives
   only what the call needs. The program is split into strata, so a relation is
   complete before a negation reads it, and each stratum runs to a fixpoint.
   `kernel` holds the rows, as dense ints, and runs the joins.

   Evaluation is a list of small tasks. Where a database can only be read
   asynchronously, a task notes the keys it could not read, they are fetched
   together, and the task runs again: adding rows twice changes nothing."
  (:require [datahike.db #?@(:cljs [:refer [DB FilteredDB]])]
            [datahike.datom :as datom]
            [datahike.db.interface :as dbi]
            [datahike.db.utils :as dbu]
            [datahike.query.aggregate-functions :as aggregate]
            [datahike.query.estimate :as estimate]
            [datahike.query.fixpoint.kernel :as k]
            [datahike.query.fixpoint.program :as program :refer [constant? decline variable? vars-of]]
            [datahike.query.relation :as rel]
            [datahike.query.resource :as resource]
            [is.simm.partial-cps.async :as pa #?@(:cljs [:refer [await] :refer-macros [async]])])
  #?(:clj (:import [datahike.query.fixpoint.program Source]
                   [datahike.datom Datom]
                   [datahike.db DB FilteredDB])))

#?(:clj (set! *warn-on-reflection* true))

;; ------------------------------------------------------------------- values

#?(:clj (deftype Collection [value]
          Object
          (equals [_ other] (and (instance? Collection other) (= value (.-value ^Collection other))))
          (hashCode [_] (hash value))))

(defn- not-a-number? [v] #?(:clj (and (float? v) (Double/isNaN (double v))) :cljs (and (number? v) (js/isNaN v))))

(defn- equality-key
  "Values that are `=` get the same key. NaN differs even from itself, and arrays
   are compared by content, which only the relational engine does."
  [v]
  #?(:clj (cond (or (instance? Long v) (string? v) (keyword? v)) v
                (nil? v) ::nil
                (number? v) (cond (or (instance? Integer v) (instance? Short v) (instance? Byte v)) (long v)
                                  (not-a-number? v) (decline "NaN")
                                  (float? v) (if (zero? (double v)) 0.0 (double v))
                                  (integer? v) (if (<= Long/MIN_VALUE v Long/MAX_VALUE) (long v) (biginteger v))
                                  (decimal? v) (.stripTrailingZeros ^BigDecimal v)
                                  :else v)
                (coll? v) (if (some not-a-number? (tree-seq coll? seq v)) (decline "NaN") (Collection. v))
                (.isArray (class v)) (decline "array value")
                :else v)
     :cljs (cond (nil? v) ::nil
                 (or (not-a-number? v) (and (coll? v) (some not-a-number? (tree-seq coll? seq v)))) (decline "NaN")
                 (.isView js/ArrayBuffer v) (decline "array value")
                 :else v)))

(defn- id
  "The number of value `v`. An answer shows one value per number, so where a
   column holds 1.0M and 1.00M, which are equal, this evaluation cannot tell
   them apart. Integers of different classes count as the same."
  #?(:clj ^long [d v] :cljs [d v])
  (let [key (equality-key v)
        i (k/id d key v)]
    #?(:clj (when-not (or (identical? key v) (nil? v))
              (let [known (k/value d i)]
                (when-not (or (identical? known v) (.equals ^Object known v)
                              (and (instance? Long key) (not (instance? clojure.lang.BigInt v)) (not (instance? BigInteger v))))
                  (decline "equal values that differ" v)))))
    i))

(defn- same-form? [x y]
  #?(:clj (or (identical? x y)
              (and (= x y)
                   (cond (map? x) (and (every? true? (map same-form? (keys x) (keys y))) (every? true? (map same-form? (vals x) (vals y))))
                         (coll? x) (and (= (vector? x) (vector? y)) (every? true? (map same-form? x y)))
                         (decimal? x) (= (.scale ^BigDecimal x) (.scale ^BigDecimal y))
                         :else (= (class x) (class y)))))
     :cljs true))

(defn- stored
  "The database under a view. A view of the past counts as many datoms."
  [db]
  (cond (instance? DB db) db
        (instance? FilteredDB db) (recur (.-unfiltered-db ^FilteredDB db))
        :else (recur (dbi/-origin db))))

(defn- same-value
  "Which of the datoms that an index finds for `x` hold that very value? An index
   compares, so it finds 7 for 7.0 and 1.00M for 1.0M."
  [x]
  (when-not (or (string? x) (keyword? x))
    (fn [^Datom d] (= x (.-v d)))))

(defn- ordered?
  "Does an index have the values of `a` in the order that `<` has? With values of
   several types it need not: it compares a number and a string by their classes."
  [db a]
  (and (= :write (:schema-flexibility (dbi/-config db)))
       (contains? #{:db.type/long :db.type/double :db.type/float :db.type/bigint :db.type/bigdec :db.type/string}
                  (:db/valueType (dbu/attr-schema db a)))))

(defn- read-datoms
  "The facts that a pattern can match in a database. Of an indexed attribute, those
   outside of `range` can be left out."
  [db a n range]
  (let [ref (when (some? a) (if (number? a) a (dbu/read-attribute db a)))
        refs? (:attribute-refs? (dbi/-config db))
        entity (fn [^Datom d] (.-e d))
        ;; the index takes no other numbers, and no fact has them
        entity-id? (fn [x] (and (integer? x) (pos? x)))
        attribute? (fn [x] (if refs? (entity-id? x) (or (keyword? x) (string? x))))
        base (stored db)
        {:keys [from to]} (when (and range (some? ref) (dbu/indexing? db a) (ordered? base a)) range)
        range? (or (some? from) (some? to))
        estimate (fn [] (binding #?(:clj [] :cljs [estimate/*metadata-only?* true])
                          (let [n (estimate/estimate-pattern base {:e '?e :a (if (some? a) a '?a) :v '?v} {})]
                            (if range? (estimate/estimate-range base ref from to n) n))))]
    (when (or (nil? a) (some? ref))
      {:parts (take n (concat [entity] (when (nil? a) [(fn [^Datom d] (.-a d))])
                              [(fn [^Datom d] (.-v d)) datom/datom-tx datom/datom-added]))
       ;; how to look up a value of a column
       :paths (if (some? a)
                (cond-> {0 (fn [x] (when (entity-id? x) [:eavt [x ref]]))}
                  ;; the index would take an ident for the entity it names
                  (dbu/indexing? db a) (assoc 1 (fn [x] (when (and (some? x) (or (not (rel/ref-slot? db a)) (entity-id? x))) [:avet [ref x]]))))
                {0 (fn [x] (when (entity-id? x) [:eavt [x]]))
                 1 (fn [x] (when (attribute? x) [:aevt [x]]))})
       :everything (if (some? a) [:aevt [ref]] [:eavt []])
       :only (fn [i x] (when (and (some? a) (= 1 i)) (same-value x)))
       :single? (and (some? a) (not (dbu/multival? base a)))
       :estimate estimate
       :estimate-of (fn [i x] (when (and (some? a) (= 1 i) (some? x) (not (symbol? x)) (not range?))
                                (binding #?(:clj [] :cljs [estimate/*metadata-only?* true])
                                  (estimate/estimate-pattern base {:e '?e :a a :v x} {:indexed? (and (contains? base :avet) (dbu/indexing? db a))}))))
       :read (fn [[index components :as where] opts]
               (cond (and range? (nil? opts) (= where [:aevt [ref]]))
                     ;; an index refuses a slice that ends before it starts
                     (if (and (some? from) (some? to) (pos? (datom/compare-value from to))) [] (dbi/index-range db a from to))
                     #?@(:cljs [opts (dbi/datoms db index components opts)])
                     :else (dbi/datoms db index components)))})))

(defn- read-rows
  "The same for a source that is a collection of tuples."
  [rows a n]
  (let [rows (if (some? a) (filterv #(= a (nth % 1 nil)) rows) (vec rows))]
    {:parts (map (fn [i] (fn [row] (nth row i nil))) (take n (if (some? a) (cons 0 (drop 2 (range))) (range))))
     :estimate (fn [] (count rows))
     :read (fn [_ _] rows)}))

(defn- read-facts
  "The facts that a pattern can match, one column per argument. See `program`
   for what `attr` may be. With `later?` they are read by `k/fetch!`."
  [db sources attr dicts later? stop]
  (let [[a n src range] (if (vector? attr) attr [attr 2])
        db (if src (get sources src) db)
        {:keys [parts paths everything only estimate estimate-of single? read]}
        (cond (dbu/db? db) (or (read-datoms db a n (when-not later? range)) (read-rows [] nil n))
              (or (coll? db) #?(:clj (or (instance? java.util.Collection db) (some-> ^Object db .getClass .isArray)) :cljs (array? db))) (read-rows db a n)
              :else (decline "source" src))]
    (k/facts
     dicts
     {:paths (set (keys paths))
      :single? single?
      :columns (mapv (fn [part dict] (fn [d] (id dict (part d)))) parts dicts)
      :estimate (fn [] (or (estimate) 0))
      :estimate-of (memoize (fn [i key] (when estimate-of (estimate-of i (k/value (nth dicts i) key)))))
      :later? later?
      :stop stop
      :read (fn [i key opts]
              (if (nil? i)
                (read everything opts)
                (if-let [where ((paths i) (k/value (nth dicts i) key))] (read where opts) [])))
      :only (fn [i key] (when (and i only) (only i (k/value (nth dicts i) key))))})))

(defn- numberings
  "One numbering per family of columns. Columns are in one family when some
   rule joins or compares them, so ids agree wherever they meet, and a family
   that holds few values keeps its bitmaps short."
  [{:keys [rules goal splits]}]
  (let [parent (volatile! (transient {}))
        find (fn [x]
               (let [root (loop [x x] (if-some [p (get @parent x)] (recur p) x))]
                 ;; shorten the path for the next time
                 (loop [x x] (when-some [p (get @parent x)] (when-not (identical? p root) (vswap! parent assoc! x root)) (recur p)))
                 root))
        join (fn [x y] (let [a (find x) b (find y)] (when (not= a b) (vswap! parent assoc! a b))))
        dicts (volatile! {})
        column (fn [a i] (if (= :db (:op a)) [:db (:attr a) i] [:rule (:name a) i]))
        repeated (vals (group-by (:args goal) (range (count (:args goal)))))]
    (doseq [is repeated :when (variable? (nth (:args goal) (first is))), i (rest is)]
      (join (column goal (first is)) (column goal i)))
    (doseq [[p n {:keys [head body]}] (concat (for [[p bs] rules, [n b] (map-indexed vector bs)] [p n b])
                                              (for [[[p n] {:keys [body parts]}] splits
                                                    x (cons [p n {:body body}] (for [[q [b]] parts] [q 0 b]))] x))
            :let [t (fn [x] [p n x])
                  columns! (fn [a] (dorun (map-indexed (fn [i x] (when (variable? x) (join (column a i) (t x)))) (:args a))))]]
      (dorun (map-indexed (fn [i x] (join [:rule p i] (t x))) head))
      (doseq [a body]
        (case (:op a)
          (:db :rule :seed) (columns! a)
          :not (columns! (:atom a))
          :test (when ('#{= not=} (:f a)) (let [vs (filter variable? (:args a))] (doseq [v (rest vs)] (join (t (first vs)) (t v)))))
          nil)))
    (fn [& x]
      (let [f (find (vec x))]
        (or (get @dicts f) (let [d (k/dict)] (vswap! dicts assoc f d) d))))))

;; --------------------------------------------------------- rule to pipeline

(def ^:private comparisons
  #?(:clj {'< (fn [^long a ^long b] (< a b)) '> (fn [^long a ^long b] (> a b))
           '<= (fn [^long a ^long b] (<= a b)) '>= (fn [^long a ^long b] (>= a b))}
     :cljs {}))

;; Why a program is evaluated again: see `program/guarded?`.
(defn- failed [e] (ex-info "A function failed" {::failed true} e))
(defn- failed? [e] (::failed (ex-data e)))

(defn- noting
  "`f`, a function of a rule. Where it fails, the exception says so."
  [f]
  (let [note (fn [e] (throw (if (or (failed? e) (program/declined e) #?(:clj (or (instance? InterruptedException e) (instance? OutOfMemoryError e)))) e (failed e))))]
    (fn ([x] (try (f x) (catch #?(:clj Throwable :cljs :default) e (note e))))
      ([x y] (try (f x y) (catch #?(:clj Throwable :cljs :default) e (note e)))))))

(defn- noting-rows
  "`rows` that are computed as they are read."
  [rows]
  (lazy-seq (when-let [s ((noting seq) rows)] (cons (first s) (noting-rows (rest s))))))

(defn- holds
  "A predicate that does not apply to a value does not hold for it."
  [sym test]
  (fn [rs]
    (try (test rs)
         #?@(:clj [(catch ClassCastException _ false) (catch IllegalArgumentException _ false)]
             :cljs [(catch :default e (rel/predicate-failure sym e))]))))

(def ^:private ordered-exactly "Up to so many atoms that read, all orders of a body are weighed." 7)

(defn- join-order
  "Whatever is ready to filter or compute comes first, then the atom that leaves the
   least work in all: a step that matches few rows is no good if each of them
   leads to many. `cost` tells how many rows an atom matches for one row, given
   what is bound and which atoms are left, and answers nil for an atom that
   cannot run yet. Long bodies are ordered by the next step alone."
  [atoms bound cost]
  (let [exact? (<= (count (remove (comp #{:test :fn :not} :op) atoms)) ordered-exactly)
        least (fn [f xs] (reduce (fn [[bc :as best] x]
                                   (let [c (f x)] (if (and c (or (nil? best) (< (double c) (double bc)))) [c x] best)))
                                 nil xs))
        atoms (vec atoms)
        vars (mapv vars-of atoms)
        seen (volatile! {})
        ;; [work for one row, order] of the atoms whose numbers are in `todo`. What is bound follows from them.
        plan (fn plan [todo bound]
               (if (empty? todo)
                 [0.0 nil]
                 (or (@seen todo)
                     (let [left (map atoms todo)
                           costs (into {} (map (fn [i] [i (cost (atoms i) bound left)])) todo)
                           after (fn [i] (plan (filterv #(not= i %) todo) (into bound (vars i))))
                           then (fn [i c] (when-let [[w order] (after i)] [(+ 1.0 (* (double c) (+ 1.0 (double w)))) (cons (atoms i) order)]))
                           [c i] (least costs todo)
                           best (cond
                                  (nil? i) nil
                                  ;; a function is work as well, for each row that gets to it
                                  (not (pos? (double c))) (when-let [[w order] (after i)] [(if (= :fn (:op (atoms i))) (+ 1.0 (double w)) w) (cons (atoms i) order)])
                                  ;; what does not add rows can only save work for the others
                                  (<= (double c) 1.0) (then i c)
                                  exact? (second (least first (keep (fn [i] (when-let [c (costs i)] (then i c))) todo)))
                                  :else (then i c))]
                       (vswap! seen assoc todo best)
                       best))))
        [_ order :as found] (plan (vec (range (count atoms))) bound)]
    (when (nil? found) (decline "unbound argument"))
    (vec order)))

(defn- columns
  "Two rows of registers for columns `args`, visited in `order`: which to bind,
   and which to compare. `wanted?` says if an unbound variable matters."
  [args order compared reg bound wanted?]
  (let [bind (k/int-row (repeat (count args) -1)) check (k/int-row (repeat (count args) -1))]
    (reduce (fn [bound i]
              (let [t (nth args i)]
                (cond (or (not (variable? t)) (bound t)) (do (aset ^ints check i (int (compared i))) bound)
                      (wanted? t) (do (aset ^ints bind i (int (reg t))) (conj bound t))
                      :else bound)))
            bound order)
    [bind check]))

(defn- identity-of [r] #?(:clj (System/identityHashCode r) :cljs (goog/getUid r)))

(defn- compile-rule
  "One branch to a pipeline. `driver` is the index of the atom whose delta feeds
   it, or nil to choose where to begin."
  [{:keys [sources rel-of resolve-fn dict-of as-written?]} [p n {:keys [head body]}] out driver]
  (let [noting (if as-written? identity noting)
        noting-rows (if as-written? identity noting-rows)
        ;; --- registers
        regs (volatile! {}) init (volatile! [])
        ;; a constant is numbered like the column it is compared with
        reg (fn reg ([t] (if (variable? t) (reg t nil) (decline "constant without a column")))
              ([t dict] (let [x (if (variable? t) t [t dict])]
                          (or (get @regs x)
                              (let [i (count @init)]
                                (vswap! init conj (if (variable? t) 0 (id dict (:value t))))
                                (vswap! regs assoc x i) i)))))
        in-column (fn [t r i] (if (variable? t) (reg t) (reg t (k/dict-at r i))))
        areg (fn [a i] (in-column (nth (:args a) i) (rel-of a) i))
        hreg (fn [i] (in-column (nth head i) out i))
        value (fn [t] (if (variable? t)
                        (let [r (int (reg t)) d (dict-of p n t)] (fn [rs] (k/value d (aget ^ints rs r))))
                        (let [v (:value t) v (if (instance? #?(:clj Source :cljs program/Source) v) (get sources (:name v)) v)] (fn [_] v))))
        ;; --- which variables matter where
        in-body (frequencies (mapcat vars-of body))
        in-rule (merge-with + in-body (frequencies (filter variable? head)))
        ;; A result kept as sets takes one head variable a whole set at a time
        ;; if the body has it in one place only. `carrier` is the atom that
        ;; already holds such a set.
        ec (k/set-column out)
        passed (when ec (let [e (nth head ec)] (when (and (variable? e) (= 2 (in-rule e)) (= 1 (in-body e))) e)))
        holds? (fn [a] (and (= :rule (:op a)) (when-let [c (k/set-column (rel-of a))] (= passed (nth (:args a) c)))))
        carrier (when passed (first (filter holds? body)))
        carries? (fn [a] (and carrier (identical? a carrier)))
        done (if carrier
               (k/union (map hreg (remove #{ec} (range (count head)))))
               (k/emit out (map hreg (range (count head)))))
        ;; --- order
        cols-bound (fn [a bound] (vec (keep-indexed (fn [i t] (when (or (not (variable? t)) (bound t)) i)) (:args a))))
        lonely (fn [bound v] (or (bound v) (= 1 (in-rule v))))
        known (volatile! {})
        fanout (fn [r cols] (let [k [(identity-of r) cols]] (or (@known k) (let [n (k/fanout r cols)] (vswap! known assoc k n) n))))
        cost (fn [a bound todo]
               (case (if (and as-written? (program/guarded? a todo bound (constantly false))) :waits (:op a))
                 :waits nil
                 :test (when (every? bound (vars-of a)) -2)
                 :fn (when (every? bound (filter variable? (:args a))) -1)
                 :not (when (every? (partial lonely bound) (vars-of a)) 0)
                 (let [r (rel-of a) cols (cols-bound a bound)]
                   (cond (carries? a) (k/keys-with r cols)
                         ;; a list that only fills a set waits for the others
                         (and (next todo) (not as-written?) passed (nil? carrier) (= 2 (count (:args a))) (= 1 (count cols)) (some #{passed} (:args a)) (not (bound passed))) nil
                         (empty? cols) (max 1.0 (double (k/size r)))
                         ;; there can be many for a constant, whatever is usual
                         :else (or (when (and (= :db (:op a)) (nil? (next cols)))
                                     (let [i (long (cols 0)) t (nth (:args a) i)]
                                       (when-not (variable? t) (k/expected r i (id (k/dict-at r i) (:value t))))))
                                   (fanout r cols))))))
        rest-of (if driver (into (subvec body 0 driver) (subvec body (inc (long driver)))) body)
        order (join-order rest-of (if driver (set (vars-of (nth body driver))) #{}) cost)
        [start order] (cond driver [(nth body driver) order]
                            (and (#{:db :rule :seed} (:op (first order))) (empty? (cols-bound (first order) #{}))) [(first order) (subvec order 1)]
                            :else [nil order])
        needed (fn [later t] (or (some #{t} head) (some #(some #{t} (vars-of %)) later)))
        ;; which columns to bind, and which to compare with a register. Sets
        ;; hand out their key first, so their own column comes last.
        shape (fn [a bound later]
                (let [args (:args a) r (rel-of a) n (count args) e (k/set-column r)]
                  (columns args (if e (concat (remove #{e} (range n)) [e]) (range n)) (partial areg a) reg bound
                           (fn [t] (and (not (and (= t passed) (carries? a)))
                                        (or (needed later t) (< 1 (count (filter #{t} args)))))))))
        called (fn [f what] (case f
                              ::program/apply (fn [f & xs] (when f (apply f xs)))
                              ::program/yes (constantly true)
                              ::program/same identity
                              (or (resolve-fn f) (decline what f))))
        step (fn [a bound later more]
               (case (:op a)
                 :test
                 (let [args (:args a) f (:f a)]
                   (if (and (= 2 (count args)) ('#{= not=} f) (some variable? args))
                     (let [d (dict-of p n (first (filter variable? args)))]
                       (k/same (reg (nth args 0) d) (reg (nth args 1) d) (= 'not= f) (more)))
                     (let [cmp (when (= 2 (count args)) (comparisons f)), f (called f "unknown predicate"), [g h :as gs] (mapv value args)]
                       (k/where (noting (holds (:f a) (if cmp
                                                        (fn [rs] (let [x (g rs) y (h rs)] (if (and (int? x) (int? y)) (cmp x y) (f x y))))
                                                        (fn [rs] (apply f (map #(% rs) gs))))))
                                (more)))))
                 :fn
                 (let [f (called (:f a) "unknown function"), [g :as gs] (mapv value (:args a)), {:keys [outs rows]} a
                       call (noting (if (= 1 (count gs)) (fn [rs] (f (g rs))) (fn [rs] (apply f (map #(% rs) gs)))))]
                   (if (nil? rows)
                     (let [out (first outs) d (dict-of p n out)]
                       (k/bind (fn [rs] (let [v (call rs)] (if (nil? v) 0 (id d v)))) (reg out) (bound out) (more)))
                     (let [ds (mapv #(dict-of p n %) outs)
                           number (fn [t]
                                    (when (< (count t) (count ds))
                                      (throw (ex-info "Not enough elements in a collection to bind a tuple" {:error :query/binding :value t :binding outs})))
                                    (k/int-row (map id ds t)))
                           [b c] (columns outs (range (count outs)) #(reg (nth outs %)) reg bound (constantly true))]
                       (k/each (fn [rs] (noting-rows (lazy-seq (map number (rows (call rs)))))) b c (more)))))
                 (let [not? (= :not (:op a)), x (if not? (:atom a) a), r (rel-of x), args (:args x), n (count args)
                       cols (cols-bound x bound), whole? (carries? a)]
                   (cond
                     (= (count cols) n) (k/has r (map #(areg x %) (range n)) not? (more))
                     not? (if (and (= 2 n) (= 1 (count cols)))
                            (k/none r (cols 0) (areg x (cols 0)) (more))
                            (decline "negation with several unbound arguments"))
                     (empty? cols) (let [[b c] (shape x bound later)] (k/scan r whole? b c (more)))
                     (= 2 n) (let [i (cols 0), o (nth args (- 1 i)), out? (and (not whole?) (needed later o))]
                               (if (and out? (empty? later) (nil? ec) (not (k/best? out)) (not (k/best? r)) (= 2 (count head)) (some #{o} head) (apply not= head)
                                        (not= (- 1 i) (k/set-column r)))
                                 (let [first? (= o (head 0))] (k/probe-emit r i (areg x i) first? (hreg (if first? 1 0))))
                                 (k/probe r i (areg x i) (if out? (reg o) -1) whole? (more))))
                     :else (let [[b c] (shape x bound later)] (k/probe-rows r cols (map #(areg x %) cols) b c whole? (more)))))))
        build (fn build [todo bound]
                (if-let [a (first todo)]
                  (step a bound (rest todo) #(build (rest todo) (into bound (vars-of a))))
                  done))
        [b c] (when start (shape start #{} order))
        first-step (build order (if start (set (vars-of start)) #{}))]
    (k/rule {:driver (when start (rel-of start)) :all? (nil? driver) :whole? (and start (carries? start)) :bind b :check c
             :then first-step :out out :init @init
             :reads (into [] (comp (filter #(#{:db :rule :seed :not} (:op %))) (map rel-of) (distinct)) body)})))

;; --------------------------------------------------------------- evaluation

(def ^:dynamic *threads* "Threads for one call of a recursive rule (JVM)." 1)
(def ^:dynamic *trace* "An atom that is told how the last call went." nil)
(def ^:dynamic *dense-from* "Rows from which a relation may be kept as sets." 2000)

(defn- passed-on
  "How many rule bodies pass column `i` of `p` on untouched?"
  [rules p i]
  (count (for [[_ bs] rules, {:keys [head body]} bs
               a body :when (and (= :rule (:op a)) (= p (:name a)))
               :let [t (nth (:args a) i)]
               :when (and (variable? t) (= 1 (count (filter #{t} head))) (= 1 (count (filter #{t} (mapcat vars-of body)))))] a)))

(defn- magnitude [n]
  #?(:clj (Math/getExponent (double (inc (long n)))) :cljs (js/Math.floor (js/Math.log2 (inc n)))))

(def ^:private read-ops #{:db :rule :seed})

(defn tuples
  "Rows of the goal over its variables, in order of first use."
  [{:keys [rel goal]}]
  (if (nil? rel)
    []
    (let [cols (vec (k/columns rel))
          args (vec (:args goal))
          at (fn [t] (first (keep-indexed (fn [i x] (when (= x t) i)) args)))
          src (mapv at (distinct (filter variable? args)))
          checks (vec (keep-indexed (fn [i t] (cond (constant? t) [i (id (k/dict-at rel i) (:value t)) nil]
                                                    (not= i (at t)) [i nil (at t)])) args))
          ok? (fn [r] (every? (fn [[c v o]] (= (aget ^ints (cols c) r) (or v (aget ^ints (cols o) r)))) checks))
          width (count src)
          outs (mapv (fn [i] [(k/dict-at rel i) (cols i)]) src)
          n (alength ^ints (cols 0))]
      (loop [r 0 out (transient [])]
        (if (< r n)
          (recur (inc r)
                 (if (or (empty? checks) (ok? r))
                   (let [row (object-array width)]
                     (dotimes [j width] (let [[d c] (nth outs j)] (aset row j (k/value d (aget ^ints c r)))))
                     (conj! out row))
                   out))
          (persistent! out))))))

(defn- start
  "A run of the program: `:todo` holds the tasks left, `:attrs` the attributes
   in use, `:result` answers the goal's relation once no task is left."
  [db {:keys [rules goal facts splits open best folds] :as prog} {:keys [resolve-fn sources stop dense? progress read-opts most-slots rival as-written?] :or {stop (fn []) dense? true}}]

  (let [noting (if as-written? identity noting)
        dict-of (numberings prog)
        threads #?(:clj (long *threads*) :cljs 1)
        pool #?(:clj (k/pool threads) :cljs nil)
        parts (into {} (mapcat (comp :parts val)) splits)
        arity (fn [p] (or (some-> (or (rules p) (parts p) (rules (get open p))) first :head count) (some-> (facts p) first count)))
        rels (volatile! (into {} (keep (fn [p] (when-let [n (arity p)]
                                                 (when (zero? n) (decline "rule without arguments"))
                                                 (let [dicts (mapv #(dict-of :rule p %) (range n))]
                                                   [p (if-let [{:keys [at f]} (get best p)]
                                                        (k/best dicts at (noting ({'min #(neg? (compare %1 %2)) 'max #(pos? (compare %1 %2))} f)))
                                                        (k/relation dicts))]))))
                              (distinct (concat (keys rules) (keys parts) (keys facts) (keys open)))))
        attrs (volatile! {})
        attr (fn [a] (or (@attrs a)
                         (let [n (if (vector? a) (second a) 2)
                               r (read-facts db sources a (mapv #(dict-of :db a %) (range n)) (some? read-opts) stop)]
                           (vswap! attrs assoc a r)
                           r)))
        rel-of (fn [a] (case (:op a) :db (attr (:attr a)) (:rule :seed) (@rels (:name a)) :not (recur (:atom a))))
        limit resource/*max-intermediate-slots*
        slots (fn [more] (transduce (map (fn [r] (* (k/held r) (inc (k/arity r))))) + more (concat (vals @rels) (vals @attrs))))
        stop (fn check
               ([] (check 0))
               ([more]
                (stop)
                (when most-slots
                  (let [n (slots more)] (when (or (< (* 4 most-slots) n) (and (< most-slots n) (< (* 2 (rival)) n))) (decline "too many rows"))))
                (when limit
                  ;; an asynchronous run continues outside the caller's bindings
                  (binding [resource/*max-intermediate-slots* limit]
                    (resource/check-size! :recursive-rule (slots more))))))
        env {:sources sources :dict-of dict-of :rel-of rel-of :resolve-fn resolve-fn :as-written? as-written?}
        live? (fn [b] (every? (fn [a] (or (not= :rule (:op a)) (@rels (:name a)))) (:body b)))
        rounds (volatile! 0)
        changed-over (volatile! 0)
        ;; --- keeping large relations as sets
        tried (volatile! {})
        settle (fn [p]
                 (let [r (@rels p) n (k/size r)]
                   (when (and dense? (nil? (k/set-column r)) (not (k/best? r)) (< 1 (k/arity r)) (< (max *dense-from* (* 4 (@tried p 0))) n))
                     (vswap! tried assoc p n)
                     (let [all (merge rules parts)
                           uses (into {} (map (fn [i] [i (passed-on all p i)])) (range (k/arity r)))
                           best (first (sort-by (comp - uses) (keys uses)))]
                       (when (pos? (uses best)) (vswap! rels assoc p (k/sets r best)))))))
        ;; --- tasks
        todo (volatile! ())
        next! (fn [& tasks] (vswap! todo into (reverse tasks)))
        run (fn [what compiled]
              (fn [] (let [t (when progress (k/now))]
                       ;; nothing comes of a rule that joins with an empty relation
                       (when-not (some (fn [a] (and (= :rule (:op a)) (zero? (k/size (rel-of a))))) (:body (peek (first what))))
                         (k/run! (compiled) pool stop))
                       (when progress (progress what (- (k/now) t))))))
        finish (fn [ps] (fn [] (stop) (doseq [p ps] (k/advance! (@rels p))) (run! settle ps)))
        ;; the values of a group, once all its rows are there
        fold (fn [p {:keys [f at rows]}]
               (fn []
                 (let [from (@rels rows) to (@rels p) in (k/dict-at from at) out (k/dict-at to at) f (noting (aggregate/functions f))]
                   (k/fold! from to at (fn [ids] (id out (f (mapv (partial k/value in) ids)))) stop))))
        ;; a value cannot get better any more
        settled (fn [ps] (fn [] (doseq [p ps :when (k/best? (@rels p))] (vswap! rels update p k/settled))))
        stratum
        (fn [scc]
          (let [mine (volatile! (filterv @rels scc))
                in? (fn [a] (and (= :rule (:op a)) (some #{(:name a)} @mine)))
                ;; nothing derives it, so its negation always holds
                clean (fn [b] (update b :body (partial filterv #(not (and (= :not (:op %)) (nil? (rel-of %)))))))
                all (vec (for [p @mine :when (not (contains? folds p)), [n b] (map-indexed vector (rules p)) :when (live? b)] [p n (clean b)]))
                recursive? (fn [[_ _ b]] (some in? (:body b)))
                variants-of (fn [[_ _ b :as r]] (for [i (range (count (:body b))) :when (in? (nth (:body b) i))] [r i]))
                variants (volatile! (into [] (mapcat variants-of) all))
                changes (volatile! [])
                delta (fn [a] (k/delta (rel-of a)))
                ;; a plan holds while the relations it reads keep their form and rough
                ;; size, and facts the number of rows that their keys were seen to have
                plans (volatile! {})
                bucket (fn [[p _ b]] (into [(identity-of (@rels p))]
                                           (mapcat (fn [a] (when (read-ops (:op a))
                                                             (let [r (rel-of a)]
                                                               (into [(identity-of r) (magnitude (k/size r))] (map magnitude) (k/seen-per-key r))))))
                                           (:body b)))
                plan (fn [[[p :as r] i :as v]]
                       (let [now (bucket r) [then x] (@plans v)]
                         (if (= now then) x (let [x (compile-rule env r (@rels p) i)] (vswap! plans assoc v [now x]) x))))
                ;; --- changing over to a split body
                reads (fn [parts] (let [names (into #{} (map first) parts)]
                                    (for [[_ [b]] parts, a (:body b) :when (read-ops (:op a)) :when (or (= :db (:op a)) (not (names (:name a))))] a)))
                waiting (volatile! (into {} (for [[p n :as r] all :let [x (splits [p n])] :when (and x (recursive? r))]
                                              [r (assoc x :read 0 :cost (reduce + (map (comp k/size rel-of) (reads (:parts x)))))])))
                derive-parts
                (fn []
                  ;; The part is derived from what is known now, so the rule still
                  ;; has to read this round's new rows as before, and changes after it.
                  (doseq [[[p n b :as r] {:keys [body parts cost read]}] @waiting
                          :let [read (reduce + read (map delta (filter in? (:body b))))]]
                    (if (<= (* 2 read) cost)
                      (vswap! waiting assoc-in [r :read] read)
                      (do (vswap! waiting dissoc r)
                          (vswap! changed-over inc)
                          (apply next!
                                 (concat
                                  (mapcat (fn [[q [b]]]
                                            [(run [[q 0 b] nil] #(compile-rule env [q 0 (clean b)] (@rels q) nil))
                                             (finish [q q])])
                                          parts)
                                  [(fn []
                                     (doseq [[q b] (filterv (fn [[_ [b]]] (some in? (:body b))) parts) :let [b (first b)]]
                                       (vswap! mine conj q)
                                       (vswap! variants into (variants-of [q 0 (clean b)])))
                                     (vswap! changes conj [r [p n (clean (assoc b :body body))]]))]))))))
                round
                (fn round []
                  (when (some #(pos? (k/delta (@rels %))) @mine)
                    (vswap! rounds inc)
                    (when progress (progress @rounds @rels))
                    (vreset! changes [])
                    (next! (fn [] (apply next! (for [[[_ _ b] i :as v] @variants :when (pos? (delta (nth (:body b) i)))]
                                                 (run v #(plan v)))))
                           (fn [] ((finish @mine))
                             (doseq [[r r'] @changes]
                               (vswap! variants #(into (filterv (fn [[x _]] (not (identical? r x))) %) (variants-of r')))))
                           round)
                    (derive-parts)))]
            (apply next! (concat (for [p @mine :let [x (get folds p)] :when x] (fold p x))
                                 (for [[p :as r] all :when (not (recursive? r))] (run [r nil] #(compile-rule env r (@rels p) nil)))
                                 [(finish @mine)]
                                 (when (seq @variants) [round])
                                 [(settled scc)]))))]
    (doseq [[p rows] facts :let [r (@rels p)] :when r]
      (let [dicts (vec (k/dicts r)) regs (k/int-row (range (count dicts)))
            ;; Answers show the arguments as they came in, so none can stand for another.
            ;; Aggregates group by equality, and only this engine has them.
            given (fn [d v] (let [i (id d v)] (when-not (or best folds (same-form? v (k/value d i))) (decline "equal values that differ" v)) i))]
        (doseq [row rows] (k/add! r (k/int-row (map given dicts row)) regs))
        (when-not (contains? rules p) (k/advance! r))))
    (apply next! (for [scc (program/components rules) :when (some @rels scc)] #(stratum scc)))
    {:todo todo :attrs attrs :slots (fn [] (slots 0))
     ;; how many facts there are to read
     :facts (fn [] (transduce (comp (mapcat val) (mapcat :body) (map #(if (= :not (:op %)) (:atom %) %)) (filter #(= :db (:op %))) (map :attr) (distinct)
                                    (map (comp k/size attr))) + 0 rules))
     :rows (fn [p] (tuples {:rel (@rels p) :goal {:args (mapv #(symbol (str "?" %)) (range (or (arity p) 0)))}}))
     :result (fn []
               (when *trace*
                 (reset! *trace* {:as-written? (boolean as-written?) :rounds @rounds :split @changed-over
                                  :rows (update-vals @rels (fn [r] [(k/form r) (k/size r)]))
                                  :attributes (update-vals @attrs (fn [r] [(k/full? r) (k/size r)]))}))
               {:rel (@rels (:name goal)) :goal goal})}))

(defn- advance-run
  "Do the next task. Answers the attributes that lack keys it asked for; the
   task then stays, to be done again."
  [{:keys [todo attrs]}]
  (let [task (peek @todo)]
    (vswap! todo pop)
    (task)
    (when-let [lacking (seq (filter k/wants (vals @attrs)))]
      (vswap! todo conj task)
      lacking)))

(defn- negated-again
  "Rules that depend on their own negation are evaluated repeatedly. Each run
   takes the negated relations from the run before, so runs find in turn too
   much and too little, and come closer until nothing changes (Van Gelder's
   alternating fixpoint). Answers the program for the next run, or nil."
  [{:keys [open history] :as prog} {:keys [rows result]}]
  (when open
    (let [found (update-vals open (comp set (partial map vec) rows))
          goal (count (tuples (result)))
          [[before before-goal] [earlier]] history]
      (cond (= found before) nil
            (not= found earlier) (-> (assoc prog :history [[found goal] (first history)]) (update :facts merge found))
            (not= goal before-goal) (throw (ex-info "A rule depends on its own negation, and for these facts that has no definite answer"
                                                    {:error :query/unstratified-negation}))))))

(def ^:dynamic *full-after*
  "What a run driven by questions may take before the full run starts as well, in
   nanoseconds: at least, and for each fact there is." [5e7 1e3])

(def ^:private most-slots
  "How many ids a full run may hold that nobody has asked for, if the run beside it
   does not hold half as many. Four times as many are too much in any case."
  #?(:clj (quot (.maxMemory (Runtime/getRuntime)) 40) :cljs 2e7))

(def ^:private paused (ex-info "The time of this run is over" {}))

(defn- racer
  "A run of `prog` that can be stopped after some time. `go!` answers how long it
   ran: until `enough` nanoseconds are over and a task is done, but a task that takes
   more than `most` ends early and is done again the next time. It may add the same
   rows twice."
  [db prog {:keys [stop] :as opts}]
  (let [until (volatile! ##Inf)
        {:keys [todo] :as run} (start db prog (assoc opts :stop (fn [] (when stop (stop)) (when (< (double @until) (double (k/now))) (throw paused)))))]
    (assoc run :go! (fn [enough most]
                      (let [begin (double (k/now)) spent (fn [] (- (double (k/now)) begin))]
                        (vreset! until (+ begin (double most)))
                        (loop []
                          (if (or (empty? @todo) (<= (double enough) (double (spent))))
                            (spent)
                            (let [task (peek @todo)
                                  paused? (try (advance-run run) false
                                               (catch #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) e
                                                 (if (identical? paused e) true (throw e))))]
                              (if paused?
                                (do (vswap! todo conj task) (spent))
                                (recur))))))))))

(defn- race
  "The first one that is done: `run`, or one of the program `full` that asks for
   nothing. Each gets as much time as the other had, and twice that to finish a task.
   Where the full run fails or gets too large, the first one goes on: only it knows
   what a function will be called with."
  [run full racer-of]
  (let [[least per-fact] (map double *full-after*)
        attempt (fn [f] (try (f) #?@(:clj [(catch InterruptedException e (throw e)) (catch Throwable _ nil)]
                                     :cljs [(catch :default _ nil)])))
        done? (fn [run] (empty? @(:todo run)))
        go! (fn [run enough most] (double ((:go! run) enough most)))
        ;; a program that reads all facts takes at least that long
        spent (double (go! run least least))
        other (when-not (done? run) (attempt #(some-> @full racer-of)))
        from (if other (or (attempt #(* per-fact (double ((:facts other))))) ##Inf) ##Inf)
        spent (if (and other (< spent from)) (+ spent (go! run (- from spent) (- from spent))) spent)]
    (loop [spent spent other other other-spent 0.0]
      (cond (done? run) run
            (and other (done? other)) other
            (nil? other) (do (go! run ##Inf ##Inf) run)
            (<= other-spent spent) (if-let [t (attempt #(go! other (- spent other-spent) (- (* 2.0 (max spent 1e6)) other-spent)))]
                                     (recur spent other (+ other-spent (max t 1.0)))
                                     (recur spent nil 0.0))
            :else (recur (+ spent (max 1.0 (go! run (- other-spent spent) (- (* 2.0 (max other-spent 1e6)) spent)))) other other-spent)))))

(defn- broad?
  "Do the rows that a call is given ask for so much that a full run is likely less work?"
  [run {:keys [seeds]}]
  (let [n (reduce max 0 (map (comp count second) seeds))]
    (and (< 1000 n) (< ((:facts run)) (* 10 n)))))

(defn- handicap
  "The same run for a race in which its time counts `k` times."
  [k run]
  (update run :go! (fn [go!] (fn [enough most] (* (double k) (double (go! (/ (double enough) k) (/ (double most) k))))))))

(defn evaluate [db {:keys [full] :as prog} opts]
  (if full
    (let [run (racer db prog opts)
          run (if (broad? run opts) (handicap 8 run) run)]
      ((:result (race run full #(racer db % (assoc opts :most-slots most-slots :rival (:slots run)))))))
    (loop [prog prog]
      (let [run (start db prog opts)]
        (while (seq @(:todo run)) (advance-run run))
        (if-let [again (negated-again prog run)] (recur again) ((:result run)))))))

(defn- program-for [db rules [name & args] {:keys [seeds sources as-written?]}]
  (program/rewrite (if (map? rules) rules (group-by ffirst rules))
                   {:op :rule :name name :args (mapv program/term args)}
                   {:seeds seeds
                    :as-written? as-written?
                    :entity? (fn [src place value]
                               (let [db (if src (get sources src) db)]
                                 (and (dbu/db? db)
                                      (case place
                                        ::program/any false
                                        ::program/attribute (:attribute-refs? (dbi/-config db))
                                        ::program/entity true
                                        (rel/ref-slot? db place))
                                      (or (keyword? value) (and (rel/lookup-ref-shape? value) (dbu/is-attr? db (first value) :db/unique))))))}))

(defn- declining
  "What to answer for error `e`: nil if the rules are not supported here."
  [e {:keys [unsupported!]}]
  (if-let [why (program/declined e)]
    (let [data (:data (ex-data e))]
      (when *trace* (reset! *trace* {:declined why :data data}))
      (when unsupported! (unsupported! why data)))
    (throw e)))

(defn solve
  "Answers of the rule call `(name & args)` as arrays over its variables, or
   nil when the rules use something that is not supported here. Options:
   :seeds       [[vars rows] …], only answers that join with the rows
   :resolve-fn  the function for a symbol in a rule
   :sources     {symbol db}, for clauses that name another source
   :stop        called often, throws to end the run
   :unsupported! called with the reason and its data instead of answering nil"
  [db rules call & [{:keys [seeds] :as opts}]]
  (try
    (if (some (comp empty? second) seeds)
      []
      (let [run (fn [opts] (tuples (evaluate db (program-for db rules call opts) opts)))]
        (try (run opts)
             (catch #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) e
               (if (failed? e) (run (assoc opts :as-written? true)) (throw e))))))
    (catch #?(:clj clojure.lang.ExceptionInfo :cljs ExceptionInfo) e (declining e opts))))

#?(:cljs
   (defn supported?
     "Can `solve-async` answer this call? The query supplies variables `given`,
      and `known-fn?` says which functions the rules may use."
     [db sources rules call given known-fn?]
     (try
       (let [fns (fn fns [a] (if (= :not (:op a)) (fns (:atom a)) (when (#{:test :fn} (:op a)) [(:f a)])))]
         (every? #(or (keyword? %) (known-fn? %))
                 (for [[_ bs] (:rules (program-for db rules call {:sources sources :seeds (when (seq given) [[(vec given) nil]])}))
                       b bs, a (:body b), f (fns a)]
                   f)))
       (catch ExceptionInfo e (if (program/declined e) false (throw e))))))

#?(:cljs
   (defn- solve-once
     "As `solve-async`, but answers ::failed if a function fails."
     [db rules call {:keys [seeds read-opts as-written?] :as opts}]
     (async
      (try
        (if (some (comp empty? second) seeds)
          []
          (loop [prog (program-for db rules call opts)]
            (let [run (start db prog opts)]
              (loop []
                (when (seq @(:todo run))
                  (loop [lacking (seq (advance-run run))]
                    (when lacking
                      (await (k/fetch! (first lacking) read-opts))
                      (recur (next lacking))))
                  (recur)))
              (if-let [again (negated-again prog run)] (recur again) (tuples ((:result run)))))))
        (catch ExceptionInfo e (if (and (failed? e) (not as-written?)) ::failed (declining e opts)))))))

#?(:cljs
   (defn solve-async
     "`solve` on a database that is read asynchronously with `read-opts`."
     [db rules call opts]
     (async
      (let [rows (await (solve-once db rules call opts))]
        (if (= ::failed rows)
          (await (solve-once db rules call (assoc opts :as-written? true)))
          rows)))))
