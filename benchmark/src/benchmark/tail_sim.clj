(ns tailsim
  "Simulate a 'delta tail': per commit, what would be written if the root's
   buffered slots were logged as a delta instead of re-serialized whole."
  (:require [benchmark.commit-anatomy :as m]
            [datahike.api :as d]
            [konserve.core :as k]
            [konserve.impl.defaults :as kd]
            [clojure.java.io :as io])
  (:import [org.replikativ.persistent_sorted_set Branch PersistentSortedSet]
           [java.util Random]))

(defn leaf-diff? [x] (and (map? x) (or (contains? x :present) (contains? x :absent))))

(defn flatten-slots
  "nested slots -> {path {:count :max-key :present #{} :absent #{}}} (leaf paths)
   and {path {:count :max-key}} for interior prefixes."
  [slots]
  (let [acc (volatile! {})]
    ((fn walk [path sl]
       (doseq [[i {:keys [count max-key diff]}] sl]
         (let [p (conj path i)]
           (if (or (nil? diff) (leaf-diff? diff))
             (vswap! acc assoc p {:count count :max-key max-key
                                  :present (set (:present diff)) :absent (set (:absent diff))})
             (do (vswap! acc assoc p {:count count :max-key max-key})
                 (walk p diff))))))
     [] slots)
    @acc))

(defn delta
  "What a commit would log: per changed path, only the new elements + its count/max-key."
  [old new]
  (let [changed (into {}
                      (keep (fn [[p v]]
                              (let [o (get old p)]
                                (when (not= o v)
                                  [p (cond-> {:count (:count v) :max-key (:max-key v)}
                                       (:present v) (assoc :present (vec (remove (set (:present o)) (:present v)))
                                                           :absent (vec (remove (set (:absent o)) (:absent v)))))]))))
                      new)
        gone (vec (remove (set (keys new)) (keys old)))]
    (cond-> changed (seq gone) (assoc :gone gone))))

(defn roots [db]
  (into {} (keep (fn [ik] (when-let [p (get db ik)]
                            (let [r (.root ^PersistentSortedSet p)]
                              (when (instance? Branch r) [ik r])))))
        m/idx-keys))

(defn root-state [db]
  (into {} (for [[ik ^Branch r] (roots db)]
             [ik {:level (.level r)
                  :addresses (vec (.addresses r))
                  :flat (flatten-slots (.slotsForStorage r))}])))

(defn ser-bytes
  "Serialized size of v through the store's own serializer."
  [{:keys [conn path]} v]
  (let [store (:store @conn) kk :tailsim/scratch]
    (k/assoc store kk v {:sync? true})
    (.length (io/file path (kd/key->store-key kk)))))

(defn run
  "n single-`datoms` commits. Per commit: actual bytes/objs written; simulated bytes where
   each written index root is replaced by (slot delta + root base when its children changed)."
  [h n datoms n-entities]
  (let [conn (:conn h) log (atom []) r (Random. 11)
        _ (m/hook! h log)
        empty-ser (ser-bytes h {})
        prev (volatile! (root-state @conn))]
    (vec
     (for [i (range n)]
       (do (reset! log [])
           (d/transact conn (vec (repeatedly datoms #(m/update-datom r n-entities))))
           (let [ws (remove #(= :tailsim/scratch %) @log)
                 cls (m/classify h ws)
                 st (root-state @conn)
                 root-bytes (reduce + 0 (for [c cls :when (and (= :branch (:kind c))
                                                               (= (:level c) (:level (get st (:index c)))))]
                                          (:bytes c)))
                 total (reduce + 0 (map :bytes cls))
                 ;; delta over all indices in one object
                 dl (into {} (for [[ik s] st
                                   :let [o (get @prev ik)
                                         dd (delta (:flat o) (:flat s))
                                         base? (not= (:addresses o) (:addresses s))]
                                   :when (or (seq dd) base?)]
                               [ik (cond-> {:d dd} base? (assoc :addresses (:addresses s)))]))
                 dbytes (- (ser-bytes h dl) empty-ser)
                 entries (reduce + 0 (for [[_ s] st [_ v] (:flat s)] (+ (count (:present v)) (count (:absent v)))))]
             (vreset! prev st)
             {:i i :actual total :objs (count cls) :root-bytes root-bytes
              :nonroot (- total root-bytes) :delta dbytes :sim (+ (- total root-bytes) dbytes)
              :buffered entries}))))))

(defn windows [rs w]
  (for [part (partition-all w rs)]
    (let [n (count part) avg (fn [k] (long (/ (reduce + (map k part)) n)))]
      {:from (:i (first part)) :actual (avg :actual) :objs (double (/ (reduce + (map :objs part)) n))
       :roots (avg :root-bytes) :nonroot (avg :nonroot) :delta (avg :delta) :sim (avg :sim)
       :buffered (:buffered (last part))})))
