(ns datahike.schema-cache
  "The schema of a commit, which its record names by `:schema-meta-key`.

   It is stored once, under `[:schema key]`, as `{:schema :ident-ref-map}`. The other maps of
   a database follow from these two (`schema-meta`).

   Each time a schema is written it gets a new key. A commit whose schema is that of its
   parent names the record its parent names. So a commit never counts on an object that no
   head has: what the head before it names cannot be collected, and when that head has been
   replaced in the meantime the commit fails.

   READ side (`schema-meta-cache`): what is stored under a key never changes, so one cache
   serves all stores of the process."
  (:require #?(:clj [clojure.core.cache.wrapped :as cw]
               :cljs [cljs.cache.wrapped :as cw])
            [datahike.config :as dc]
            [datahike.constants :as c]
            [datahike.db.utils :as dbu]
            [hasch.core :refer [uuid]]))

;; =============================================================================
;; The maps of a database
;; =============================================================================

(defn schema-meta
  "What a database has of its schema, from what is stored of it."
  [{:keys [schema ident-ref-map] :as stored}]
  (when stored
    {:schema          schema
     :ident-ref-map   ident-ref-map
     ;; `:ident-ref-map` also has the earlier names of an attribute.
     :ref-ident-map   (reduce-kv (fn [m ident id]
                                   (if (or (contains? c/system-entities id) (= ident (get schema id)))
                                     (assoc m id ident)
                                     m))
                                 {} ident-ref-map)
     :rschema         (dbu/rschema schema)
     :system-entities c/system-entities}))

;; Shared schema read cache across all stores
(def schema-meta-cache (cw/lru-cache-factory {} :threshold dc/*schema-meta-cache-size*))

(defn cache-lookup [schema-meta-key]
  (cw/lookup schema-meta-cache schema-meta-key))

(defn cache-miss [schema-meta-key schema-meta]
  (cw/miss schema-meta-cache schema-meta-key schema-meta))

;; =============================================================================
;; The schemas of the heads a connection has seen
;; =============================================================================

(def records-key
  "Where the store of a connection keeps them: an atom with `[commit-id record]` pairs,
   where `record` is `{:key :schema :ident-ref-map}`."
  :datahike/schema-records)

(def ^:private ^:const max-records 32)

(defn new-records [] (atom []))

(defn- same-schema? [a b]
  (and a
       (or (identical? (:schema a) (:schema b)) (= (:schema a) (:schema b)))
       (or (identical? (:ident-ref-map a) (:ident-ref-map b)) (= (:ident-ref-map a) (:ident-ref-map b)))))

(defn remember!
  "Keeps that the commit `cid` names `key` for the schema of `db`."
  [store cid key db]
  (when-let [records (and cid key (get store records-key))]
    (swap! records (fn [kept]
                     (let [record (or (some (fn [[_ {k :key :as record}]] (when (= k key) record)) kept)
                                      (assoc (select-keys db [:schema :ident-ref-map]) :key key))
                           kept   (into [] (remove #(= cid (first %))) kept)]
                       (conj (cond-> kept (<= max-records (count kept)) (subvec 1)) [cid record])))))
  nil)

(defn- records [store]
  (some-> (get store records-key) deref rseq))

(defn key-of-commit
  "The key that the commit `cid` names, if its schema is that of `db`."
  [store cid db]
  (some (fn [[id record]] (when (and (= id cid) (same-schema? record db)) (:key record)))
        (records store)))

(defn key-of-any
  "A key that one of the heads names for the schema of `db`."
  [store db]
  (some (fn [[_ record]] (when (same-schema? record db) (:key record))) (records store)))

(defn new-record
  "`[key record]` for the schema of `db`. With `:crypto-hash?` the key is the hash of the
   record, which has a salt: the key is new also when the schema was stored before."
  [{:keys [config] :as db}]
  (let [stored (select-keys db [:schema :ident-ref-map])]
    (if (:crypto-hash? config)
      (let [stored (assoc stored :salt (random-uuid))]
        [(uuid stored) stored])
      [(random-uuid) stored])))
