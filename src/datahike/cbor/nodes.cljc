(ns ^:no-doc datahike.cbor.nodes
  "Index nodes as CBOR, for a store and for the wire.

   A node is a tag 27 frame around a map, as persistent-sorted-set writes it, but
   its datoms are rows under `:datoms`:

       27([\"datahike.index/Leaf\", {:datoms [[e a v t] …] …}])

   `t` is the transaction id, negated for a retraction. A frame per datom would
   repeat the type name for each: 28 bytes against 35 per datom on a typical leaf,
   and three times the work to encode.

   A node that lacks its datoms, or holds something else among them, is refused:
   read as it is, it would be a smaller index that looks right.

   Nodes of other element types, which a secondary index may keep in the same
   store, use persistent-sorted-set's own names and form."
  (:require [boring.core :as boring]
            [datahike.cbor.elements :as elements]
            [datahike.datom #?@(:cljs [:refer [Datom]])]
            [org.replikativ.persistent-sorted-set.cbor :as pss-cbor]
            [org.replikativ.persistent-sorted-set.impl.nodes :as nodes])
  #?(:clj (:import [datahike.datom Datom])))

(def ^:const leaf-name   "datahike.index/Leaf")
(def ^:const branch-name "datahike.index/Branch")

(defn- datom->row [^Datom d]
  [(.-e d) (.-a d) (.-v d) (.-tx d)])

(defn- invalid [why data]
  (throw (ex-info (str "A stored index node is damaged: " why)
                  (assoc data :type :datahike.cbor/invalid-node))))

(defn- row->datom [row]
  (if (and (vector? row) (== 4 (count row)))
    (let [e (nth row 0) a (nth row 1) v (nth row 2) t (nth row 3)]
      (when-not (and (int? e) (some? a) (some? v) (int? t))
        (invalid "a row is not an entity, an attribute, a value and a transaction." {:row row}))
      (Datom. e a v t 0))
    (invalid "a row does not have four fields." {:row row})))

(defn- ->frame [datahike-name pss-name]
  (fn [node]
    (let [blob (nodes/node->blob node)
          ks   (:keys blob)]
      (if (instance? Datom (first ks))
        [datahike-name (-> blob (dissoc :keys) (assoc :datoms (mapv datom->row ks)))]
        [pss-name blob]))))

(defn- blob-> [read-blob ctx check]
  (fn [{:keys [datoms] :as blob}]
    (when-not (and (vector? datoms) (seq datoms))
      (invalid "it has no datoms." {:fields (when (map? blob) (keys blob))}))
    (check blob)
    (read-blob ctx (-> blob (dissoc :datoms) (assoc :keys (mapv row->datom datoms))))))

(defn- check-branch [{:keys [level datoms addresses]}]
  (when-not (and (int? level) (pos? level)
                 (= (count datoms) (count addresses))
                 (every? some? addresses))
    (invalid "a branch does not name a child for each of its keys."
             {:level level :keys (count datoms) :addresses (count addresses)})))

(defn install
  "Handlers for index nodes, roots, datoms and values. `opts` are those of
   `org.replikativ.persistent-sorted-set.cbor/install`. Returns a NEW registry."
  [reg opts]
  (let [ctx (nodes/reader-context opts)]
    (-> reg
        (pss-cbor/install opts)
        (boring/register-tag 27 nodes/leaf-type (->frame leaf-name nodes/leaf-tag) nil)
        (boring/register-tag 27 nodes/branch-type (->frame branch-name nodes/branch-tag) nil)
        (boring/register-record leaf-name (blob-> nodes/blob->leaf ctx (constantly nil)))
        (boring/register-record branch-name (blob-> nodes/blob->branch ctx check-branch))
        elements/install-element-handlers
        elements/install-value-handlers)))
