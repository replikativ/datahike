(ns benchmark.commit-anatomy
  (:require [datahike.api :as d]
            [datahike.index.persistent-set :as ps]
            [konserve.core :as k]
            [konserve.impl.defaults :as kd]
            [clojure.java.io :as io]
            [clojure.string :as str])
  (:import [java.util Random UUID]
           [java.io File]
           [org.replikativ.persistent_sorted_set Branch Leaf]))

(def root "/home/christian-weilbach/Development/datahike/.claude/worktrees/mem-study/.internal/stores")
(def tags (mapv #(str "tag-" %) (range 16)))
(def schema [{:db/ident :e/id :db/valueType :db.type/long :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
             {:db/ident :e/name :db/valueType :db.type/string :db/cardinality :db.cardinality/one}
             {:db/ident :e/n :db/valueType :db.type/long :db/cardinality :db.cardinality/one}
             {:db/ident :e/score :db/valueType :db.type/double :db/cardinality :db.cardinality/one}
             {:db/ident :e/tag :db/valueType :db.type/string :db/cardinality :db.cardinality/one}])

(defn rand-name ^String [^Random r]
  (let [sb (StringBuilder.)] (dotimes [_ 24] (.append sb (char (+ 97 (.nextInt r 26))))) (.toString sb)))
(defn new-entity [^Random r id]
  {:e/id id :e/name (rand-name r) :e/n (long (.nextInt r 1000000))
   :e/score (.nextDouble r) :e/tag (nth tags (.nextInt r (count tags)))})
(defn update-datom [^Random r n]
  (let [id (.nextInt r (int n))]
    (case (.nextInt r 3)
      0 [:db/add [:e/id id] :e/n (long (.nextInt r 1000000))]
      1 [:db/add [:e/id id] :e/score (.nextDouble r)]
      2 [:db/add [:e/id id] :e/name (rand-name r)])))

(defn del-tree! [^File f]
  (when (.exists f) (doseq [c (reverse (file-seq f))] (.delete ^File c))))

(defn dir-stats [path]
  (let [fs (filter #(.isFile ^File %) (file-seq (io/file path)))]
    {:files (count fs) :bytes (reduce + (map #(.length ^File %) fs))}))

(def idx-keys [:eavt :aevt :avet :temporal-eavt :temporal-aevt :temporal-avet])

(defn index-sets [db]
  (into {} (keep (fn [ik] (when-let [p (get db ik)]
                            (try [ik (ps/mark p)] (catch Throwable _ nil)))))
        idx-keys))

(defn make [label cfg-extra]
  (let [path (str root "/" label)]
    (del-tree! (io/file path))
    (let [cfg (merge {:store {:backend :file :path path :id (UUID/randomUUID)}
                      :schema-flexibility :write
                      :keep-history? true
                      :writer {:backend :self :writer-ownership :exclusive}}
                     cfg-extra)]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (d/transact conn schema)
        {:conn conn :cfg cfg :path path :label label}))))

(defn seed! [{:keys [conn]} n-entities chunk]
  (let [r (Random. 42)]
    (doseq [ids (partition-all chunk (range n-entities))]
      (d/transact conn (mapv #(new-entity r %) ids)))))

(defn hook! [{:keys [conn]} log]
  (let [store (:store @conn)]
    (k/add-write-hook! store ::ms
                       (fn [{:keys [api-op key kvs]}]
                         (case api-op
                           :multi-assoc (swap! log into (if (map? kvs) (keys kvs) (map first kvs)))
                           (:assoc :assoc-in :update-in :update :bassoc) (swap! log conj key)
                           nil)))))

(defn classify
  "For the keys one commit wrote: [{:key :bytes :kind :index :level :n}]"
  [{:keys [conn path]} ks]
  (let [store (:store @conn)
        sets (index-sets @conn)]
    (vec (for [kk (distinct ks)]
           (let [len (.length (io/file path (kd/key->store-key kk)))
                 v (try (k/get store kk nil {:sync? true}) (catch Throwable _ nil))
                 idx (some (fn [[ik s]] (when (contains? s kk) ik)) sets)]
             (cond
               (instance? Leaf v) {:bytes len :kind :leaf :index idx :n (count (.keys ^Leaf v))}
               (instance? Branch v) {:bytes len :kind :branch :index idx :level (.level ^Branch v)
                                     :n (count (.addresses ^Branch v))}
               :else {:bytes len :kind (cond (keyword? kk) kk (uuid? kk) :record :else :other)}))))))

(defn run-commits
  "n commits of `datoms` update datoms each (or inserts when insert? true). Returns per-commit classified writes."
  [{:keys [conn] :as h} n datoms n-entities & [{:keys [insert?]}]]
  (let [log (atom []) r (Random. 7)
        _ (hook! h log)
        next-id (atom n-entities)]
    (vec (for [_ (range n)]
           (do (reset! log [])
               (d/transact conn (if insert?
                                  (mapv #(new-entity r %) (let [s @next-id] (swap! next-id + datoms) (range s (+ s datoms))))
                                  (vec (repeatedly datoms #(update-datom r n-entities)))))
               (classify h @log))))))

(defn summarize [commits]
  (let [n (count commits)
        all (apply concat commits)
        grp (group-by (juxt :kind :index) all)]
    {:commits n
     :objs-per-commit (double (/ (count all) n))
     :kb-per-commit (/ (reduce + (map :bytes all)) 1024.0 n)
     :by (into (sorted-map-by #(compare (str %1) (str %2)))
               (for [[kq xs] grp]
                 [kq {:objs (double (/ (count xs) n))
                      :kb (/ (reduce + (map :bytes xs)) 1024.0 n)
                      :avg-bytes (long (/ (reduce + (map :bytes xs)) (count xs)))
                      :avg-n (when (:n (first xs)) (long (/ (reduce + (keep :n xs)) (count xs))))}]))}))

(defn tree-shape [{:keys [conn path]}]
  (let [store (:store @conn)]
    (into {} (for [[ik s] (index-sets @conn)]
               (let [vs (map (fn [a] [a (k/get store a nil {:sync? true})]) s)
                     leaves (filter #(instance? Leaf (second %)) vs)
                     branches (filter #(instance? Branch (second %)) vs)
                     flen (fn [a] (.length (io/file path (kd/key->store-key a))))]
                 [ik {:nodes (count s) :leaves (count leaves) :branches (count branches)
                      :levels (sort (distinct (map #(.level ^Branch (second %)) branches)))
                      :datoms (reduce + (map #(count (.keys ^Leaf (second %))) leaves))
                      :leaf-bytes (reduce + (map (comp flen first) leaves))
                      :branch-bytes (reduce + (map (comp flen first) branches))}])))))
