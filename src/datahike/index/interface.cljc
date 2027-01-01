(ns datahike.index.interface
  "All the functions in this namespace must be implemented for each index type"
  #?(:cljs (:refer-clojure :exclude [-seq -count -persistent! -flush -lookup]))
  (:require
   #?(:clj [clojure.core.cache :as cache]
      :cljs [cljs.cache :as cache])
   ;; Only for `warm-result` below — `async+sync` and `go-try-` are MACROS, so
   ;; ClojureScript needs :refer-macros. Two whole libspecs rather than a reader
   ;; conditional on the option key; see the note in datahike.gc.
   #?(:clj  [konserve.utils :refer [async+sync *default-sync-translation*]]
      :cljs [konserve.utils
             :refer [*default-sync-translation*]
             :refer-macros [async+sync]])
   #?(:clj  [superv.async :refer [go-try-]]
      :cljs [superv.async :refer-macros [go-try-]])
   ;; Required on both runtimes: `go-try-` expands into `clojure.core.async/go`,
   ;; whose state machine names `clojure.core.async` vars. On cljs this also
   ;; loads the `go` macro, through core.async's own :require-macros; naming
   ;; the namespace in :require-macros as well is refused by the ClojureScript
   ;; compiler (only shadow-cljs accepted it).
   [clojure.core.async]))

(def node-cache-key
  "Key under which a connection hands its storage the node cache it reserved.
   Set by `datahike.connector` from `datahike.connections/acquire-node-cache!`;
   read by the index implementation when it builds storage. Absent on the paths
   that have no connection behind them, which then get a private cache."
  ::node-cache)

(defn make-node-cache
  "A fresh, empty node cache bounded by `threshold` entries. Pure: safe to call
   inside a `swap!` that may retry and discard the result."
  [threshold]
  (atom (cache/lru-cache-factory {} :threshold threshold)))

(defprotocol IIndex
  "Index reads and mutations are synchronous by default. In CLJS the options arity
   accepts {:sync? false} to return a partial-cps expression. A slice
   then resolves to a PAsyncSeq or nil. Seeking and advancing the cursor
   may suspend independently. Bounds and comparators are identical in
   both modes. Mutations resolve to the updated index. An index without
   suspendable operations must reject this mode."
  (-all [index] "Returns a sequence of all datoms in the index")
  (-seq [index] "Returns a sequence of all datoms in the index")
  (-count [index] "Returns the number of datoms in the index")
  (-insert [index datom index-type op-count] #?@(:cljs [[index datom index-type op-count opts]])
    "Inserts a datom into the index")
  (-temporal-insert [index datom index-type op-count] #?@(:cljs [[index datom index-type op-count opts]])
    "Inserts a datom in a history index")
  (-upsert [index datom index-type op-count old-datom] #?@(:cljs [[index datom index-type op-count old-datom opts]])
    "Inserts or updates a datom into the index")
  (-temporal-upsert [index datom index-type op-count old-datom] #?@(:cljs [[index datom index-type op-count old-datom opts]])
    "Inserts or updates a datom in a history index")
  (-remove [index datom index-type op-count] #?@(:cljs [[index datom index-type op-count opts]])
    "Removes a datom from the index")
  (-erase [index datom index-type op-count] #?@(:cljs [[index datom index-type op-count opts]])
    "Removes a datom from the index, and from every node of it that the next `-flush` leaves,
     also if the index does not have it any more. After `-remove`, a stored node can still
     have the datom, behind a buffered change that says it is gone.")
  (-slice [index from to index-type] #?@(:cljs [[index from to index-type opts]])
    "Return a forward slice from the lower through the upper bound.")
  (-rslice [index from to index-type] #?@(:cljs [[index from to index-type opts]])
    "Return a lazy reverse slice from the upper bound down to the lower bound,
     including both endpoints. As in persistent-sorted-set, from is the upper bound.")
  (-lookup-prefix [index key index-type] #?@(:cljs [[index key index-type opts]])
    "Return one stored datom matching the first two components in index order, or nil on a miss.
     EAVT uses (entity, attribute), AEVT (attribute, entity), and AVET (attribute, value).
     Callers that need every match use -slice.")
  #?(:cljs (-lookup-ge [index key] [index key opts]
                       "First datom at or above key in the full index order, or nil."))
  (-count-slice [index from to cmp] #?@(:cljs [[index from to cmp opts]])
    "Count elements in [from, to] with the given comparator. O(log n) with subtree counts.")
  (-has-subtree-counts? [index] "Returns true if count-slice is O(log n). False means counts are missing and count-slice would degrade to O(n).")
  (-flush [index backend] [index backend opts]
    "Queue what is not stored yet for writing and return the index. Afterwards everything
     that its root reaches is in the store or in the queue, the root included. This may read
     nodes, unless `:sync? false` is given in ClojureScript, which returns an async
     expression.

     `:root-buffer n` in `opts` lets the root hold up to `n` changes of the nodes below, and
     `:branch-buffer` each branch below the root. Without `:root-buffer` the root holds none,
     also that of an index which did not change.

     `:hold-root?` is for a commit that holds the root itself, as a change to the one before
     (`datahike.commit-delta`): the root is not queued. The index holds it from then on, see
     `-held-root`.

     `:durable-roots` are addresses of roots known to be in the store. A flush without
     `:hold-root?` queues the root of an index that did not change as well, if the index
     holds it and it is not one of them. If that takes new nodes, they are in a new index,
     which is returned: others may be reading this one.")
  (-transient [index] "Returns a transient version of the index")
  (-persistent! [index] "Returns a persistent version of the index")
  (-mark [index] "Return konserve addresses that should be whitelisted for mark and sweep gc.")
  (-root-node [index] "The root node of a flushed index.")
  (-held-root [index]
    "The root node, if the index holds it itself so that it cannot be dropped and read
     again: nothing in the store may have it, as after a flush with `:root-buffer`. Else nil.")
  (-warm! [index opts] "EXPERIMENTAL. Prefetch this index's upper levels into whatever node cache it keeps, breadth-first, so a cold reader does not discover them one blocking round trip at a time. See `datahike.index.persistent-set.warm` for the rationale and the option map, and `datahike.warm` for the db-level entry points.

   An index type that has no node cache, or no way to learn a level's addresses before fetching it, implements this as a NO-OP returning `(zero-warm-report opts)` — the point of the protocol is that such a type stays usable through `datahike.api/warm-db` rather than having to be special-cased there. Clojure protocols have no true defaults, so every implementation must say which it is; a type that omits the method entirely will throw, exactly as it does for `-root-node` and `-has-subtree-counts?`.")
  (-seed-root! [index root-node] "Seeds the in-memory root node after restoring a db-record that does not have it in the store. MUTATES the index — call it only on an OWNED, unpublished copy (e.g. the with-storage copy made at attach), never on a stored record's index: records may be shared through the store's cache by every reader of that key. The exception is an index's own root, which this makes it hold strongly. Returns the index."))

(def default-warm-budget
  "EXPERIMENTAL. Nodes a warm may fetch before it stops. See
   `datahike.index.persistent-set.warm` on sizing: the interior of a B-tree is
   ~2/branching-factor of the whole tree, measured, not 1/branching-factor."
  2000)

(defn zero-warm-report
  "EXPERIMENTAL. The report of a warm that had nothing to do — the shape every
   `-warm!` implementation returns, so a caller never has to branch on whether
   its index type prefetches at all."
  [opts]
  {:fetched 0 :by-level [] :rounds 0 :height 0 :by-index {}
   :budget-left (:budget opts default-warm-budget)
   :budget-exhausted? false :budget-clamped? false :ms 0.0})

(defn warm-result
  "EXPERIMENTAL. `report` in the shape the caller's `:sync?` asked for — the
   value itself when synchronous, a channel carrying it otherwise. `-warm!` is
   written `async+sync` like the rest of datahike's storage-touching API, so an
   implementation that has nothing to await still has to answer in both shapes;
   this is that one line."
  [report opts]
  (async+sync (:sync? opts #?(:clj true :cljs false)) *default-sync-translation*
              (go-try- report)))

(defmulti empty-index
  "Creates an empty index"
  (fn [index-name _store _index-type _index-config]
    index-name))

(defmulti init-index
  "Creates an index with datoms"
  (fn [index-name _store _datoms _index-type _op-count _index-config]
    index-name))

(defmulti init-index-sorted
  "Creates an index from datoms ALREADY SORTED in `index-type` order, streaming
   them into the tree rather than materialising them.

   `init-index` takes any order and sorts in memory (`arrays/asort` over the whole
   array), which makes it O(n) in heap — fine when a database fits in memory,
   which is exactly the case a bulk restore is not. This variant is the import
   path's entry: the caller has already produced the right order with an external
   merge sort, so the index build never needs more than one node per level.

   The caller OWNS the ordering guarantee. Passing a wrongly ordered seq does not
   raise here; it produces a tree whose invariants are quietly false. The
   underlying builder checks, so the failure is loud, but it belongs to the
   caller's contract rather than this one's."
  (fn [index-name _store _sorted-datoms _index-type _op-count _index-config]
    index-name))

(defmulti add-konserve-handlers
  "Adds read and write handlers for the index data types."
  (fn [config _store] (:index config)))

(defmulti konserve-backend
  "Returns a konserve store capable of handling the index. Used for flushing."
  (fn [index-name _store] index-name))

(defmulti default-index-config
  "Returns the default index configuration."
  (fn [index-name] index-name))

(defmulti fixed-index-config
  "The complete create-time index configuration of `index-name` for the
   configured `index-config`: every default the index applies when a key is
   absent made explicit. This is what a store header records, so that an
   absent key and its default are one value everywhere."
  (fn [index-name _index-config] index-name))

(defmethod fixed-index-config :default [index-name index-config]
  (merge (default-index-config index-name) index-config))

(defmulti with-storage
  "Return `index` bound to `storage` as a shallow copy sharing the
   (immutable) node tree. Storage is connection-scoped context, not part
   of the index value: bind an index to the live connection's storage
   when materializing it from a store, and detach it (storage nil) before
   writing it into a store, so a stored value never carries a foreign
   storage handle — even through identity-preserving stores that skip
   serialization (e.g. a tiered memory frontend). Never mutates the
   input; returns the index unchanged for index types without embedded
   storage and for nil."
  (fn [index-name _index _storage] index-name))

(defmethod with-storage :default [_index-name index _storage] index)

(defmulti stored-index
  "The index of `index-type` (`:eavt`, `:aevt` or `:avet`) with `count` elements whose root
   `store` has under `address`. A `count` of -1 is one that is not known. Reads nothing."
  (fn [index-name _store _index-type _address _count] index-name))

(def counts-complete
  "What a database's `:meta` holds under `:datahike/index-counts` once every branch
   of every index is stored with its element count: set when the database is created,
   and by `datahike.index.recount/recount!`. Writes keep every count
   (persistent-sorted-set 0.5.148), and a runtime with an older
   persistent-sorted-set refuses to open the database (`connector/version-check`
   against `:persistent.set/version`, which a recount raises), so the mark stays
   true once it is set. Only persistent-set databases carry it.

   A database without it was created by an earlier version. Its indices may hold
   branches stored without a count -- correct, but a range count that covers one
   reads its children (#1108)."
  :complete)

(defn counts-complete? [db]
  (= counts-complete (get-in db [:meta :datahike/index-counts])))

(defn mark-counts-complete
  "`meta` with the mark, for an index type whose writes keep every count; `meta`
   unchanged for any other, which the mark says nothing about."
  [meta index-name]
  (if (= :datahike.index/persistent-set index-name)
    (assoc meta :datahike/index-counts counts-complete)
    meta))

(defmulti root-count-known?
  "Does `index` carry its element count in its header? Reads NOTHING from the
   store -- unlike `-has-subtree-counts?`, which may fetch the root node -- so it is
   safe on an index root taken straight from a stored database record. True for
   index types that keep no header count."
  (fn [index-name _index] index-name))

(defmethod root-count-known? :default [_index-name _index] true)

(def ^:const unknown-count-estimate
  "What `estimated-count` answers for an index that does not know its count. The
   planner needs a common scale to order joins by, not a true size."
  1000000)

(defn estimated-count
  "The number of elements in `index`, FOR ESTIMATES ONLY: the true count where the
   index knows it, `unknown-count-estimate` where it does not.

   `-count` on an index whose root has no count (#1108) reads every child of every
   branch that has none either -- minutes on a remote store. Nothing that merely
   wants a size to plan with may pay that, or the first query on such a store
   does. Code that needs the true number calls `-count` and says so."
  [index-name index]
  (if (root-count-known? index-name index)
    (-count index)
    unknown-count-estimate))

(defmulti count-census
  "`{:branches n :unknown m}` for `index`: how many branches it has and how many are
   stored without their element count. Reads every branch and no leaf. nil for an
   index type that keeps no counts."
  (fn [index-name _index] index-name))

(defmethod count-census :default [_index-name _index] nil)

(defmulti recount
  "`index` with every branch counted and every branch that had no count marked to be
   written with it, or `index` itself when there is nothing to do. The caller commits
   the result."
  (fn [index-name _index] index-name))

(defmethod recount :default [_index-name index] index)

;; Default handlers for missing index implementations

(defn- unknown-index [index-name multi]
  (ex-info (str "Unknown index type: " index-name)
           {:type :unknown-index-type
            :index index-name
            :available-indexes (disj (set (keys (methods multi))) :default)}))

(defmethod empty-index :default [index-name _ _ _]
  (throw (unknown-index index-name empty-index)))

(defmethod init-index :default [index-name _ _ _ _ _]
  (throw (unknown-index index-name init-index)))

(defmethod add-konserve-handlers :default [config _]
  (throw (unknown-index (:index config) add-konserve-handlers)))

(defmethod konserve-backend :default [index-name _]
  (throw (unknown-index index-name konserve-backend)))

(defmethod default-index-config :default [index-name]
  (throw (unknown-index index-name default-index-config)))
