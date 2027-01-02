(ns datahike.kabel.walker
  "konserve-sync reachability walker for datahike stores — the set of konserve keys
   a subscriber must receive to hold a datahike replica.

   It discovers every BTSet index-node address reachable from a branch's head
   (so sync ships only the reachable index, not ALL keys) AND the blob keys named by
   `:db.type/store-ref` datom VALUES (`datahike.gc/record-store-refs`). The latter is
   the point of this living in datahike: a plain index-tree walk never looks inside a
   datom's value, so a blob named only by a store-ref would never replicate and a
   subscriber would hold a live datom pointing at an object that never arrived — the
   same blind spot `gc-storage!` closes for collection, closed here for sync.

   This walker owns datahike's stored-db record format (index-root keys, changes of roots,
   schema-meta, store-refs), so it lives with datahike and versions with it, rather
   than in konserve-sync where it would chase datahike-internal changes across a repo
   boundary. konserve-sync only sees the walk-fn VALUE, via `register-store!` /
   `perform-walk-sync`.

   Usage:
   - Server: pass `datahike-walk-fn` to `konserve-sync`'s `register-store!` `:walk-fn`.
   - Client: pass it (or `make-tiered-walk-fn`) to `perform-walk-sync`."
  (:require [datahike.commit-delta :as delta]
            [datahike.constants :as c]
            [datahike.gc :as gc]
            [datahike.store-header :as sh]
            [datahike.store-keys :as keys]
            [konserve.core :as k]
            [org.replikativ.persistent-sorted-set.arrays :as arrays]
            #?@(:clj [[superv.async :refer [go-try- <?-]]]
                :cljs [[clojure.core.async :refer [<! go]]
                       [org.replikativ.persistent-sorted-set.branch :refer [Branch]]
                       [org.replikativ.persistent-sorted-set.leaf :refer [Leaf]]
                       [org.replikativ.persistent-sorted-set.btset :refer [BTSet]]]))
  #?(:cljs (:require-macros [superv.async :refer [go-try- <?-]]))
  #?(:clj (:import [org.replikativ.persistent_sorted_set PersistentSortedSet Branch Leaf])))

;; ============================================================================
;; BTSet Address Collection (Recursive)
;; ============================================================================

#?(:clj
   (def ^:private branch->addresses
     "Child-address accessor for the persistent-sorted-set `Branch` on the
      classpath, resolved ONCE. Two incompatible layouts are in the wild:
      newer versions pack node state in `_state` and expose a public
      `.addressArray` method; older versions hold a private `_addresses` field.
      konserve-sync is consumed at both, so we detect which is present and bind
      the right accessor. Resolved eagerly (a `delay`) rather than per node so
      the hot walk path does no reflection, and a genuinely absent accessor
      throws loudly at first use instead of being swallowed as a leaf — the
      silent-`catch` version of this masked a full sync-truncation regression."
     (delay
       (if (some #(= "addressArray" (.getName ^java.lang.reflect.Method %))
                 (.getMethods Branch))
         (fn [node] (.addressArray ^Branch node))
         (let [f (doto (.getDeclaredField Branch "_addresses") (.setAccessible true))]
           (fn [node] (.get f node)))))))

(defn- get-node-addresses
  "Get the child-address array from a BTSet BRANCH node; nil for leaves.
   Branch/leaf is an explicit `instance?` test (no catch); the branch accessor
   is version-resolved by `branch->addresses`. Throws for anything else, such as
   a record of an unknown name: passed over, it would cut off its subtree."
  [node]
  (cond
    (instance? Branch node) #?(:clj (@branch->addresses node) :cljs (.-addresses ^js node))
    (instance? Leaf node)   nil
    :else (throw (ex-info "What is stored as an index node is not one."
                          {:type :datahike.cbor/invalid-node}))))

(defn- walk-node-async
  "Recursively walk a BTSet node and collect child addresses.
   Fetches each node from the store to discover its children's addresses."
  [store node collected]
  (go-try-
   ;; Without the node: a client also walks the part of a store it has so far.
   (when node
      ;; Branch nodes have addresses array pointing to children
     (when-let [addresses (get-node-addresses node)]
       (when (pos? (arrays/alength addresses))
         (loop [i 0]
           (when (< i (arrays/alength addresses))
             (when-let [addr (arrays/aget addresses i)]
               ;; Trees share nodes, and one that is collected has been walked.
               (when-not (contains? @collected addr)
                 (swap! collected conj addr)
                 ;; Recursively walk child node
                 (let [child (<?- (k/get store addr))]
                   (<?- (walk-node-async store child collected)))))
             (recur (inc i)))))))))

(defn- get-btset-address
  "The address of the root node of an index in a head, nil in a database kept in
   memory, which writes no nodes."
  [btset]
  (when-not (instance? #?(:clj PersistentSortedSet :cljs BTSet) btset)
    (throw (ex-info "What a branch head holds as an index is not one."
                    {:type :datahike.cbor/invalid-node})))
  #?(:clj  (.-_address ^PersistentSortedSet btset)
     :cljs (.-address btset)))

(defn- collect-btset-addresses-async
  "Collect all addresses from a BTSet in the atom `collected` by walking the tree.
   Fetches nodes from the store to discover all nested addresses.

   `root` is the index's root node if the record holds the change of it only
   (`datahike.commit-delta`). It has no object in the store then: read by its
   address it would be nil, and the walk would end there without any of the
   subtree. Its children are ordinary objects, so the rest of the tree is
   discovered as usual, and its address is not emitted."
  [store btset root collected]
  (go-try-
   (let [root-addr (get-btset-address btset)]
     (cond
       root       (<?- (walk-node-async store root collected))

       (and root-addr (not (contains? @collected root-addr)))
       (do (swap! collected conj root-addr)
           (let [root-node (<?- (k/get store root-addr))]
             (<?- (walk-node-async store root-node collected))))))))

;; ============================================================================
;; Main Walker Function
;; ============================================================================

(defn- walk-stored-db-async
  "Collect all BTSet node addresses reachable from a single stored-db value in the atom
   `nodes`, and what else it needs in the atom `others`. The roots of its checkpoint are among
   the others: they are sent, but not walked, so another record that has them as its own roots
   must not find them in `nodes`. Used by `datahike-walk-fn` to traverse one branch at a time.
   Yields the commits the record builds on."
  [store stored-db nodes others]
  (go-try-
   (let [stored-db (<?- (delta/resolve-roots store stored-db {:sync? false}))]
     (doseq [[idx-key root-key] delta/index->root]
       (when-let [btset (get stored-db idx-key)]
         (<?- (collect-btset-addresses-async store btset (get stored-db root-key) nodes))))
     ;; What the peer needs to work the roots out itself.
     (swap! others into (delta/dependencies stored-db))
     ;; Schema meta
     (when-let [schema-key (get stored-db :schema-meta-key)]
       (swap! others conj (keys/schema schema-key)))
     ;; Blob keys named by :db.type/store-ref VALUES. NOT discoverable by walking
     ;; the index trees above — the walk sees node addresses, never a datom's
     ;; value — so a blob would silently never replicate. These are content-
     ;; addressed immutable objects, so they belong in the NODE portion (unioned
     ;; here), ahead of the mutable pointer cells `datahike-walk-fn` appends last.
     (swap! others into (<?- (gc/record-store-refs store stored-db)))
     (:gap (:delta stored-db)))))

(defn replicate-key?
  "The `:filter-fn` for `register-store!`: whether a write is sent on to the
   subscribers. Leaves out the vector and graph chunks of a Proximum index.
   `datahike-walk-fn` sends no objects of secondary indexes, so a replica could
   not use the chunks, and a transaction with a vector writes some megabytes of
   them. The small nodes of an index have plain UUIDs as keys and are still sent."
  [key _value]
  (not (and (vector? key)
            (= :chunk (second key))
            (contains? #{:vectors :edges} (first key)))))

(defn datahike-walk-fn
  "Walker function for konserve-sync that discovers the keys reachable from a
   Datahike store's branches.

   Arguments:
   - store: The konserve store containing Datahike data
   - opts:  Options map. `:branches` selects which branches to walk NODES for:
       • absent / `:all` (default) — every branch of the store (forks included). Heavier initial sync, but a subscriber can
         `branch-as-db` any branch locally — instant branch-switch. This is
         what fork-centric peers (dvergr distributed context) want.
       • `:trunk` — only the main branch. Lean sync of the trunk replica.
       • a branch keyword (e.g. `:foo`) or a coll of them — only those
         (intersected with the store's actual branches). A lean replica of the
         active branch; switching to an un-synced branch needs a fetch.

   Returns:
   - Channel yielding an ORDERED, deduped vector of reachable keys:
     the index NODES first, then the MUTABLE pointer cells LAST
     (`[:branches]`, then each in-scope branch HEAD).

   That order is the whole contract. Nodes are content-addressed and UNREACHABLE
   until a head points at them, so their order among themselves is irrelevant —
   but a head applied BEFORE its nodes would leave a subscriber that PERSISTS the
   sync (IndexedDB, LMDB) holding a pointer into values that never arrived, if the
   handshake were interrupted. Emitting the pointers last makes that impossible by
   construction, and konserve-sync preserves walk order — so nothing downstream has
   to infer the order back from the SHAPE of a key (the old `:key-sort-fn`
   \"keywords are roots, sort them last\" heuristic, which is silently wrong for any
   store whose keys don't fit the guess).

   The returned vector always includes:
   - the store header `[:header]`, when the store has one, ahead of the pointer
     cells;
   - `[:branches]` (the set of branch names) — so a subscriber knows every branch
     EXISTS via `(d/branches conn)` even when it didn't sync that branch's nodes.
   And for each IN-SCOPE branch:
   - the key of the branch HEAD (`[:branch :main]` …), and the same record under its
     commit id, which the commits after it refer to,
   - all BTSet node addresses reachable from its eavt/aevt/avet indices
     (live + temporal), its `:schema-meta-key`, and the blob keys named by any
     `:db.type/store-ref` datom values (so referenced objects replicate too),
   - the commits it builds on (`datahike.commit-delta`), each with all of that.

   Note on scoping: walking ALL branches was added so `(d/branch-as-db conn
   :foo)` resolves locally on a subscriber. Scoping narrows that back to the
   chosen branches on purpose — an out-of-scope branch's HEAD/nodes are not
   shipped, so `branch-as-db` on it returns nil until fetched. Use `:all` to
   keep every fork local; scope it when the subscriber only views one branch.

   Usage with register-store!:
     (sync/register-store! ctx store config {:walk-fn datahike-walk-fn})
     ;; scoped — wrap to inject opts:
     {:walk-fn (fn [store opts] (datahike-walk-fn store (assoc opts :branches :trunk)))}

   Usage with perform-walk-sync (client):
     (tiered/perform-walk-sync frontend backend [:main]
       (fn [store root-values opts]
         (datahike-walk-fn store opts))
       opts)"
  [store opts]
  (go-try-
   (let [;; The store header is read and checked BEFORE any head is read: a
         ;; walker that does not know the store's format must not walk it.
         ;; A store without one is walked only if it holds nothing yet.
         header (<?- (sh/read-header store {:sync? false}))
         _ (if header
             (sh/check-header! header)
             (<?- (sh/check-empty! store {:sync? false})))
         main c/main-branch
         ;; Read the branch set, falling back to the main branch if absent so a
         ;; fresh store still walks trunk before the set has ever
         ;; been initialized.
         all-branches (or (<?- (k/get store keys/branches))
                          #{main})
         scope (:branches opts)
         branches (cond
                    (or (nil? scope) (= :all scope)) all-branches
                    (= :trunk scope)                 #{main}
                    (keyword? scope)                 (filter (set all-branches) #{scope})
                    (coll? scope)                    (filter (set all-branches) scope)
                    :else                            all-branches)
         ;; NODES only here — the mutable pointer cells are appended LAST, below.
         nodes (atom #{})
         others (atom #{})]
     (loop [bs (seq branches)]
       (when bs
         (let [branch-key (keys/branch (first bs))]
           (when-let [stored-db (<?- (k/get store branch-key))]
             ;; The next commit builds on this one, and names it by its id.
             ;; Without a commit graph no commit has a record.
             (when (get-in header [:settings :commit-graph?])
               (some->> (get-in stored-db [:meta :datahike/commit-id]) keys/commit (swap! others conj)))
             ;; The commits a head builds on come with their trees, as a collection keeps
             ;; them. Whoever finds the record of a commit on a replica can read it.
             (loop [cids (seq (<?- (walk-stored-db-async store stored-db nodes others)))]
               (when cids
                 (when-let [record (<?- (k/get store (keys/commit (first cids))))]
                   (<?- (walk-stored-db-async store record nodes others)))
                 (recur (next cids)))))
           (recur (next bs)))))
     ;; The store header travels with the nodes, ahead of every head, so a
     ;; replica is a store a plain `connect` can check (0.9 format).
     ;; Reachable index nodes FIRST, mutable pointer cells LAST: `[:branches]` (the
     ;; branch-name set, so a subscriber learns every branch EXISTS even when it
     ;; didn't sync that branch's nodes) and then each in-scope branch HEAD. A head
     ;; is only ever applied once every node it references has been — see the
     ;; docstring.
     (-> (into (vec @nodes) (remove @nodes) @others)
         (into (when header [sh/header-key]))
         (conj keys/branches)
         (into (map keys/branch) branches)))))

;; ============================================================================
;; Convenience wrapper for tiered store walk-sync
;; ============================================================================

(defn make-tiered-walk-fn
  "Create a walk function suitable for tiered/perform-walk-sync.

   The tiered walk-sync expects: (fn [backend-store root-values opts] -> channel)
   This wrapper adapts datahike-walk-fn to that signature.

   Usage:
     (tiered/perform-walk-sync frontend backend [:main]
       (walkers/make-tiered-walk-fn)
       {:sync? false})"
  []
  (fn [backend-store _root-values opts]
    ;; root-values already has the head, but we re-fetch to ensure we walk
    ;; the BTSet structure stored in backend
    (datahike-walk-fn backend-store opts)))
