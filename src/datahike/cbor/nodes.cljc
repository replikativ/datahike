(ns ^:no-doc datahike.cbor.nodes
  "Index nodes as CBOR, for a store and for the wire.

   A node is a tag 27 frame around a map, as persistent-sorted-set writes it, but
   its datoms are four columns under `:datoms`:

       27([\"datahike.index/Leaf\", {:datoms [[e …] [a …] [v …] [t …]] …}])

   `e`, `a` and `t` hold the difference to the datom before, the first one its
   number itself. `t` is twice the transaction id, and one more for a retraction.
   Neighbours in an index have much in common: against a row per datom this takes
   40 % less, and 10 to 15 % less once compressed, in about the same time.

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

(defn- invalid [why data]
  (throw (ex-info (str "A stored index node is damaged: " why)
                  (assoc data :type :datahike.cbor/invalid-node))))

(defn- differences [n number]
  (loop [i 0, before 0, column (transient [])]
    (if (< i n)
      (let [x (long (number i))]
        (recur (inc i) x (conj! column (- x before))))
      (persistent! column))))

(defn datoms->columns [datoms stored-value]
  (let [datoms (vec datoms)
        n      (count datoms)
        at     (fn ^Datom [i] (nth datoms i))]
    [(differences n #(.-e ^Datom (at %)))
     (differences n #(.-a ^Datom (at %)))
     (mapv (fn [^Datom d] (stored-value (.-a d) (.-v d))) datoms)
     (differences n #(let [tx (long (.-tx ^Datom (at %)))]
                       (if (neg? tx) (inc (* -2 tx)) (* 2 tx))))]))

(defn columns->datoms [columns]
  (when-not (and (vector? columns) (== 4 (count columns)) (every? vector? columns)
                 (apply == (map count columns)))
    (invalid "its datoms are not four columns of one length." {}))
  (let [[es as vs ts] columns
        n (count es)]
    (loop [i 0, e 0, a 0, t 0, datoms (transient [])]
      (if (< i n)
        (let [de (nth es i) da (nth as i) v (nth vs i) dt (nth ts i)]
          (when-not (and (int? de) (int? da) (some? v) (int? dt))
            (invalid "a datom is not an entity, an attribute, a value and a transaction."
                     {:datom [de da v dt]}))
          (let [e (+ e (long de)) a (+ a (long da)) t (+ t (long dt))]
            (when (or (neg? e) (neg? a) (neg? t))
              (invalid "a datom has a negative entity, attribute or transaction." {:datom [e a v t]}))
            (recur (inc i) e a t
                   (conj! datoms (Datom. e a v (if (even? t) (quot t 2) (- (quot t 2))) 0)))))
        (persistent! datoms)))))

(defn- ->frame [datahike-name pss-name stored-value]
  (fn [node]
    (let [blob (nodes/node->blob node)
          ks   (:keys blob)]
      (if (instance? Datom (first ks))
        [datahike-name (-> blob (dissoc :keys) (assoc :datoms (datoms->columns ks stored-value)))]
        [pss-name blob]))))

(defn- blob-> [read-blob ctx check]
  (fn [{:keys [datoms] :as blob}]
    (let [datoms (columns->datoms datoms)]
      (when (empty? datoms)
        (invalid "it has no datoms." {:fields (keys blob)}))
      (let [blob (-> blob (dissoc :datoms) (assoc :keys datoms))]
        (check blob)
        (read-blob ctx blob)))))

(defn- check-branch [{:keys [level keys addresses]}]
  (when-not (and (int? level) (pos? level)
                 (= (count keys) (count addresses))
                 (every? some? addresses))
    (invalid "a branch does not name a child for each of its keys."
             {:level level :keys (count keys) :addresses (count addresses)})))

(defn install
  "Handlers for index nodes, roots, datoms and values. `opts` are those of
   `org.replikativ.persistent-sorted-set.cbor/install`, and `:floats`, the cell of
   `elements/stored-value`. Returns a NEW registry."
  [reg opts]
  (let [ctx (nodes/reader-context opts)
        stored-value (elements/stored-value (:floats opts))]
    (-> reg
        (pss-cbor/install opts)
        (boring/register-tag 27 nodes/leaf-type (->frame leaf-name nodes/leaf-tag stored-value) nil)
        (boring/register-tag 27 nodes/branch-type (->frame branch-name nodes/branch-tag stored-value) nil)
        (boring/register-record leaf-name (blob-> nodes/blob->leaf ctx (constantly nil)))
        (boring/register-record branch-name (blob-> nodes/blob->branch ctx check-branch))
        (elements/install-element-handlers stored-value)
        elements/install-value-handlers)))
