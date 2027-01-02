(ns ^:no-doc datahike.db.ids
  "The layout of entity and transaction ids, and their allocation.

   An id is a partition above a counter value `t`, as in Datomic:

     id = partition * 2^42 + t

     0  schema and system entities. Ids below `first-schema-id` are reserved
        (see `constants`); attributes are numbered from there by a counter of
        their own.
     3  transactions
     4  all other entities

   Transactions and entities draw from ONE counter: a transaction takes the
   next `t`, and every entity it creates the ones after it. So the ids of
   entities and transactions never repeat a `t`, and say what came first.

   53 bits in total, which a JavaScript number holds exactly. Its bit
   operations are 32-bit: take an id apart with `partition-of` and `t-of`.

   A database carries its allocator state in `allocator-keys`:

     :max-tx         id of the last transaction
     :max-t          last `t` handed out
     :max-schema-id  last id handed out in partition 0
     :tx-count       number of transactions, the first one of the system schema
                     not counted"
  (:require [datahike.constants :as c]
            [replikativ.logging :as log]))

(def allocator-keys [:max-tx :max-t :max-schema-id :tx-count])

(def empty-allocator
  {:max-tx c/tx0 :max-t 0 :max-schema-id (dec c/first-schema-id) :tx-count 0})

(defn partition-of [id] (quot (long id) c/partition-size))

(defn t-of [id] (rem (long id) c/partition-size))

(defn t->tx [t] (+ c/tx0 (long t)))

(defn tx? [id]
  (and (integer? id) (<= c/tx0 (long id)) (<= (long id) c/txmax)))

(defn next-tx
  "The id of the transaction that comes after database `db`."
  [db]
  (let [tx (t->tx (inc (long (:max-t db))))]
    (when (> (long tx) c/txmax)
      (log/raise "This database has no transaction ids left: an entity id at the end of the range was used."
                 {:error :entity-id/exhausted :max-t (:max-t db)}))
    tx))

(defn next-eid [db] (+ c/user0 (inc (long (:max-t db)))))

(defn next-schema-id [db] (inc (long (:max-schema-id db))))

(defn begin-tx
  "`db` with the `t` of its next transaction taken."
  [db]
  (assoc db :max-t (inc (long (:max-t db)))))

(defn end-tx
  "`db` with `tx` as its last transaction."
  [db tx]
  (assoc db :max-tx tx :tx-count (inc (long (:tx-count db)))))

(defn- unknown-partition! [id]
  (log/raise (str "Entity id " id " is in none of Datahike's partitions. Ids are allocated by the"
                  " database: use a tempid (a negative number or a string), or leave out :db/id.")
             {:error :entity-id/partition :entity-id id}))

(defn advance
  "`db` with the counters moved past `id`, an id that carries a datom. An id
   the caller chose can lie above everything allocated so far."
  [db id]
  (let [id (long id)]
    (cond
      (< id c/partition-size)
      (if (> id (long (:max-schema-id db))) (assoc db :max-schema-id id) db)

      (or (<= c/user0 id c/usermax) (<= c/tx0 id c/txmax))
      (let [t (t-of id)]
        (if (> t (long (:max-t db))) (assoc db :max-t t) db))

      :else (unknown-partition! id))))

(defn advance-ref
  "`advance`, for an id that a value refers to. An entity without datoms of its own
   is one too, and no new entity may get its id. But a transaction to come may be
   named in advance."
  [db id]
  (if (tx? id) db (advance db id)))

(defn passed?
  "Are the counters of `db` past `id`, so that no new entity can get it?"
  [db id]
  (let [id (long id)]
    (cond
      (neg? id)               false
      (< id c/partition-size) (<= id (long (:max-schema-id db)))
      :else                   (and (or (<= c/user0 id c/usermax) (<= c/tx0 id c/txmax))
                                   (<= (long (t-of id)) (long (:max-t db)))))))

;; ## Ids of 0.8
;;
;; One dense counter for entities, and transactions above 2^29. A dump says
;; which layout it has with every record's transaction id.

(def ^:private legacy-tx0 536870912)
(def ^:private legacy-txmax 2147483647)

(defn legacy-tx? [id]
  (and (integer? id) (<= legacy-tx0 (long id) legacy-txmax)))

(defn source-tx?
  "Does `id`, found in a record of transaction `t`, name a transaction?"
  [t id]
  (if (legacy-tx? t) (legacy-tx? id) (tx? id)))

(defn source-tx
  "The transaction id, in this layout, that `id` names, or nil if it names no
   transaction. A transaction of a 0.8 database keeps its place in the log."
  [id]
  (cond
    (legacy-tx? id) (t->tx (- (long id) legacy-tx0))
    (tx? id) id))

(defn source-counters
  "The counters of the database a dump was made of, from the `stats` in its
   manifest and in this layout. Keys that the dump does not tell are left out."
  [{:keys [max-t max-schema-id max-eid max-tx]}]
  (let [t (or max-t
              (when (legacy-tx? max-tx)
                (max (long (or max-eid 0)) (long (t-of (source-tx max-tx))))))]
    (cond-> {}
      t (assoc :max-t t)
      max-schema-id (assoc :max-schema-id max-schema-id))))

(defn schema-id?
  "Is `id` that of an attribute in a database whose last one is `max-schema-id`?
   Nothing is one where that is not known (nil)."
  [max-schema-id id]
  (and (some? max-schema-id) (<= c/first-schema-id (long id) (long max-schema-id))))

(defn source-eid
  "The entity id, in this layout, of `id` in a record of transaction `t`. An
   entity of a 0.8 database keeps its number."
  [t id]
  (if (legacy-tx? t) (+ c/user0 (long id)) id))

(defn move
  "Entity id `id` moved by `delta`, which has one distance for the schema
   partition and one for the others (`:schema`, `:t`)."
  [delta id]
  (+ (long id) (long (if (zero? (partition-of id)) (:schema delta) (:t delta)))))

(defn entity-count
  "How many entities `db` has allocated, for estimates. Ids chosen by the
   caller leave gaps that count."
  [db]
  (max 0 (+ (- (long (:max-t db)) (long (:tx-count db)))
            (- (long (:max-schema-id db)) (dec c/first-schema-id)))))

(defn above
  "`db` with its counters at or above those of `other`, so that it allocates no
   id that `other` has."
  [db other]
  (reduce (fn [db k] (assoc db k (max (long (get db k)) (long (get other k 0)))))
          db [:max-t :max-schema-id]))
