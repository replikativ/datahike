(ns datahike.kabel.walker-test
  "The datahike konserve-sync walker (`datahike.kabel.walker`) follows
   `:db.type/store-ref` values, so a blob referenced by a datom replicates with the
   datoms that name it — and lands in the NODE portion of the walk (ahead of the
   mutable pointer cells), so a subscriber never applies a head that points at an
   object it has not yet received.

   Portable (`deftest-async`): the walker runs on JVM and Node cljs — a browser
   subscriber walks the same way — so the test does too. Platform seams
   (create/connect/delete, byte construction) mirror `datahike.test.store-ref-test`."
  #?(:clj  (:require [clojure.test :refer [deftest is testing]]
                     [datahike.api :as d]
                     [datahike.blob :as blob]
                     [datahike.migrate.fs :as fs]
                     [datahike.kabel.walker :as w]
                     [datahike.test.async :refer [deftest-async]]
                     [konserve.core :as k]
                     [clojure.core.async :as a :refer [<! go]])
     :cljs (:require [cljs.test :refer [deftest is testing] :include-macros true]
                     [datahike.api :as d]
                     [datahike.blob :as blob]
                     [datahike.migrate.fs :as fs]
                     [datahike.kabel.walker :as w]
                     [datahike.test.async :refer-macros [deftest-async]]
                     [konserve.node-filestore]        ;; register :file backend on Node
                     [konserve.core :as k]
                     [clojure.core.async :as a :refer [<!] :refer-macros [go]])))

(def ^:private schema
  [{:db/ident :issue/title :db/valueType :db.type/string
    :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :issue/attachment :db/valueType :db.type/store-ref
    :db/cardinality :db.cardinality/one}])

;; --- platform seams (see datahike.test.store-ref-test) ---

(defn- rand-uuid [] #?(:clj (java.util.UUID/randomUUID) :cljs (random-uuid)))

(defn- tmp-path [id] (fs/temp-store-path! (str "dh-walker-" id "-")))

(defn- str->bytes [s]
  #?(:clj (.getBytes ^String s "UTF-8") :cljs (js/Buffer.from s "utf-8")))

(defn- index-of
  "Portable position of `x` in vector `v`, or -1 (cljs vectors have no `.indexOf`)."
  [v x]
  (or (first (keep-indexed (fn [i e] (when (= e x) i)) v)) -1))

(defn- fresh-conn [cfg]
  (go #?(:clj  (do (when (d/database-exists? cfg) (d/delete-database cfg))
                   (d/create-database cfg)
                   (d/connect cfg))
         :cljs (do (when (<! (d/database-exists? cfg)) (<! (d/delete-database cfg)))
                   (<! (d/create-database cfg))
                   (<! (d/connect cfg {:sync? false}))))))

(deftest leaves-out-vector-chunks
  (is (not (w/replicate-key? [:vectors :chunk (rand-uuid)] nil)))
  (is (not (w/replicate-key? [:edges :chunk (rand-uuid)] nil)))
  (doseq [k [[:branch :main] [:branches] [:commit (rand-uuid)] [:schema (rand-uuid)] (rand-uuid) [:vectors :other 1] [:schema :chunk 1] "k"]]
    (is (w/replicate-key? k nil) (pr-str k))))

(deftest-async walk-follows-store-refs
  (let [cfg   {:store {:backend :file :path (tmp-path (rand-uuid)) :id (rand-uuid)}
               :schema-flexibility :write :keep-history? false}
        conn  (<! (fresh-conn cfg))
        store (:store @conn)]
    (<! (d/transact! conn schema))
    (let [bytes (str->bytes "sync payload")
          blob  (blob/blob-id bytes)]
      (<! (k/bassoc store blob bytes {:sync? false}))
      (<! (d/transact! conn [{:issue/title "sync me" :issue/attachment blob}]))
      (let [walked (<! (w/datahike-walk-fn store {}))
            v      (vec walked)]
        (testing "a store-ref'd blob is in the walked set — an index-only walk misses it"
          (is (contains? (set walked) blob)
              "the blob a datom names must be shipped, or the reference dangles on the subscriber"))
        (testing "and it precedes the mutable pointer cells, so it arrives before the head"
          (is (< (index-of v blob) (index-of v [:branches]))
              "content-addressed blobs belong with the nodes, ahead of the branches")
          (is (contains? (set walked) [:branch :main]) "the branch head is walked")))
      (testing "retract the datom and the blob drops out of the walk"
        (let [eid (d/q '[:find ?e . :where [?e :issue/title "sync me"]] @conn)]
          (<! (d/transact! conn [[:db/retractEntity eid]])))
        (is (contains? (set (<! (w/datahike-walk-fn store {}))) blob)
            "as long as the head builds on the commit before, which can be read")
        (<! (d/transact! conn [{:issue/title "the fourth commit builds on the first"}]))
        (is (not (contains? (set (<! (w/datahike-walk-fn store {}))) blob))
            "nothing names it now — no reason to replicate it")))
    (d/release conn)
    #?(:clj (d/delete-database cfg) :cljs (<! (d/delete-database cfg)))))

(defn- stored-keys [store]
  (go (into #{} (map :key) (<! (k/keys store {:sync? false})))))

(deftest-async a-replica-can-follow-from-any-commit
  (let [cfg   {:store {:backend :file :path (tmp-path (rand-uuid)) :id (rand-uuid)} :schema-flexibility :read
               :index-config {:branching-factor 8}}
        conn  (<! (fresh-conn cfg))
        store (:store @conn)]
    (<! (d/transact! conn (mapv (fn [n] {:n n}) (range 100))))
    (loop [n 0]
      (when (< n 9)
        (let [sent   (set (<! (w/datahike-walk-fn store {})))
              before (<! (stored-keys store))
              _      (<! (d/transact! conn [{:n (+ 100 n)}]))
              has    (into sent (remove before) (<! (stored-keys store)))]
          (is (empty? (remove has (<! (w/datahike-walk-fn store {}))))
              "the first sync and the writes after it hold all that the next head needs")
          (recur (inc n)))))
    (d/release conn)
    #?(:clj (d/delete-database cfg) :cljs (<! (d/delete-database cfg)))))

(deftest-async walks-only-what-is-there
  (let [cfg   {:store {:backend :memory :id (rand-uuid)} :commit-graph? false}
        conn  (<! (fresh-conn cfg))
        store (:store @conn)]
    (<! (d/transact! conn schema))
    (let [stored (<! (stored-keys store))]
      (is (empty? (remove stored (<! (w/datahike-walk-fn store {}))))
          "without a commit graph no commit has a record")
      (is (not-any? #(and (vector? %) (= :commit (first %))) stored)))
    (d/release conn)))

#?(:clj
   (deftest what-a-replica-has-of-a-branch
     (let [cfg  {:store {:backend :memory :id (rand-uuid)}}
           conn (a/<!! (fresh-conn cfg))
           heads (fn [branch]
                   (let [walk ((requiring-resolve 'datahike.kabel.connector/branch-walk-fn) branch)]
                     (filter #(and (vector? %) (= :branch (first %))) (a/<!! (walk (:store @conn) {})))))]
       (doseq [branch [:trunk :all]] (d/branch! conn :main branch))
       (is (= [[:branch :trunk]] (heads :trunk)))
       (is (= [[:branch :all]] (heads :all)))
       (testing "a copy that cannot be walked counts as empty"
         (k/assoc (:store @conn) [:header] {:format-version 99} {:sync? true})
         (is (empty? (heads :trunk))))
       (d/release conn))))

(deftest-async does-not-walk-a-head-without-a-store-header
  (let [cfg   {:store {:backend :memory :id (rand-uuid)} :schema-flexibility :read}
        conn  (<! (fresh-conn cfg))
        store (:store @conn)]
    (<! (d/transact! conn [{:name "Ada"}]))
    (<! (k/dissoc store [:header] {:sync? false}))
    (<! (k/dissoc store [:branches] {:sync? false}))
    (is (= :datahike.store/header-missing (:type (ex-data (<! (w/datahike-walk-fn store {})))))
        "the head of the main branch alone shows that the store is not empty")
    (d/release conn)))

(deftest-async does-not-pass-over-what-is-not-an-index-node
  (let [cfg   {:store {:backend :file :path (tmp-path (rand-uuid)) :id (rand-uuid)} :schema-flexibility :read
               :index-config {:branching-factor 8}}
        conn  (<! (fresh-conn cfg))
        store (:store @conn)]
    (<! (d/transact! conn (mapv (fn [n] {:n n}) (range 100))))
    (let [node (first (filter uuid? (<! (w/datahike-walk-fn store {}))))]
      (<! (k/assoc store node {:not "a node"} {:sync? false}))
      (is (= :datahike.cbor/invalid-node (:type (ex-data (<! (w/datahike-walk-fn store {})))))
          "its subtree would be missing without a word"))
    (d/release conn)
    #?(:clj (d/delete-database cfg) :cljs (<! (d/delete-database cfg)))))
