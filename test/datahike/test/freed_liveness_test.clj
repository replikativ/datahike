(ns datahike.test.freed-liveness-test
  "A node the current db still points at must never be on the freed list: online GC
   recycles or deletes what is on it.

   A free is reported when a node is superseded, before the new nodes have addresses. A
   commit that ends with content the db held before must therefore not get an address back
   that was just freed. In 0.8 it did under :crypto-hash?, where an address was a function of
   the content alone; every write has an address of its own now."
  (:require [clojure.set :as cset]
            [clojure.test :refer [deftest testing is]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.index.persistent-set :as dips]))

(defn- config [crypto?]
  {:store {:backend :file
           :path (str (System/getProperty "java.io.tmpdir")
                      "/dh-freed-liveness-" (java.util.UUID/randomUUID))
           :id (java.util.UUID/randomUUID)}
   :schema-flexibility :write
   :keep-history? false
   :crypto-hash? crypto?
   ;; a file store, so the indexes are actually flushed and carry addresses —
   ;; `mark` refuses an unflushed index, and an in-memory db never gets one
   :index-config {:diff-buf-size 0 :branching-factor 8}})

(defn- reachable [conn]
  (into #{} (mapcat #(dips/mark (get @conn %)) [:eavt :aevt :avet])))

(defn- freed [conn] @(:freed-set (-> @conn :store :storage)))

(defn- run [crypto?]
  (let [cfg (config crypto?)]
    (d/delete-database cfg)
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try
        (d/transact conn [{:db/ident :a :db/valueType :db.type/long
                           :db/cardinality :db.cardinality/one}])
        (d/transact conn (vec (for [i (range 60)] {:db/id (+ 17592186050000 i) :a i})))
        (let [seed-overlap (count (cset/intersection (freed conn) (reachable conn)))]
          ;; add a datom and take it away again: the indexes hold what they held before
          (d/transact conn [{:db/id 17592186059999 :a 12345}])
          (d/transact conn [[:db/retractEntity 9999]])
          {:seed-overlap seed-overlap
           :overlap (cset/intersection (freed conn) (reachable conn))
           :reachable (count (reachable conn))
           :datoms (count (d/datoms @conn :eavt))})
        (finally (d/release conn) (d/delete-database cfg))))))

(deftest a-live-node-is-never-left-on-the-freed-list
  (doseq [crypto? [false true]]
    (testing (str ":crypto-hash? " crypto?
                  " — an address the current db still points at must not be freed")
      (let [{:keys [seed-overlap overlap reachable datoms]} (run crypto?)]
        (is (pos? reachable)
            "precondition: the indexes are flushed and reachable addresses exist")
        (is (zero? seed-overlap)
            "precondition: the seed phase is clean, so any overlap below comes
             from the content-returning commit and not from the setup")
        (is (= (+ 64 (count db/ref-datoms)) datoms) "precondition: the retraction really happened")
        (is (empty? overlap)
            (str ":crypto-hash? " crypto? ": " (count overlap) " of " reachable
                 " reachable addresses were marked freed: live nodes queued for online GC."))))))
