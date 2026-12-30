(ns datahike.index.utils
  (:require [datahike.constants :refer [e0 tx0 emax txmax]]
            [datahike.datom :as dd])
  #?(:clj (:import [datahike.datom Datom])))

(defn datom-to-vec [^Datom datom index-type start?]
  (let [e (fn [^Datom datom] (when-not (or (and start? (= e0 (.-e datom)))
                                           (and (not start?) (= emax (.-e datom))))
                               (.-e datom)))
        tx (fn [^Datom datom] (when-not (or (and start? (= tx0 (dd/datom-tx datom)))
                                            (and (not start?) (= txmax (dd/datom-tx datom))))
                                (dd/datom-tx datom)))
        datom-seq (case index-type
                    :aevt (list (.-a datom) (e datom) (.-v datom) (tx datom))
                    :avet (list (.-a datom) (.-v datom) (e datom) (tx datom))
                    (list (e datom) (.-a datom) (.-v datom) (tx datom)))]
    (->> datom-seq
         (take-while some?)
         vec)))

(defn- slice-datom-compare [cmp]
  (fn [v1 v2] (-> (filter #(not (= % 0)) (map cmp v1 v2))
                  first
                  (or 0))))

(defn prefix-scan [cmp upper]
  (let [compare-prefix (slice-datom-compare cmp)
        prefix (take-while some? upper)]
    (fn [key] (<= (compare-prefix key prefix) 0))))

(defn equals-on-indices?
  "Returns true if 'k1' and 'k2' have the same value at positions indicated by 'indices'"
  [k1, k2, indices]
  (reduce (fn [_ i]
            (if (= (nth k1 i) (nth k2 i))
              true
              (reduced false)))
          true
          indices))
