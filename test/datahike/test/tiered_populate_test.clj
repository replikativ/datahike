(ns datahike.test.tiered-populate-test
  "`:populate-on-connect? false`: a tiered store that skips the connect-time
   copy and fills its frontend by read-through.

   By default `ready-store :tiered` copies every backend key into the frontend
   on connect. On the JVM every konserve backend can be read synchronously, and
   under `:read-policy :frontend-first` a frontend miss reads through to the
   backend — so the copy is optional there. (It does not bound the frontend:
   what is read stays cached.)"
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.commit-delta :as delta]
            [datahike.store :as ds]
            [datahike.migrate.fs :as fs]
            [konserve.core :as k]
            [konserve.store :as ks]
            [superv.async :refer [<?? S]]))

(defn- cfg [populate?]
  (let [id (java.util.UUID/randomUUID)]
    {:store (cond-> {:backend :tiered
                     :id id
                     :frontend-config {:backend :memory :id id}
                     :backend-config {:backend :file
                                      :path (fs/temp-store-path! "dh-tiered-populate-")
                                      :id id}}
              (not populate?) (assoc :populate-on-connect? false))
     :keep-history? true :schema-flexibility :write
     :index :datahike.index/persistent-set}))

(defn- key-count [store] (count (k/keys store {:sync? true})))

(defn- filled! [c]
  (d/create-database c)
  (let [conn (d/connect c)]
    (d/transact conn [{:db/ident :name :db/valueType :db.type/string
                       :db/cardinality :db.cardinality/one}])
    (doseq [k (range 20)]
      (d/transact conn (vec (for [i (range 50)] {:name (str "n" k "-" i)}))))
    (d/release conn)))

(deftest a-frontend-can-be-a-cache
  (let [c (cfg false)]
    (filled! c)
    ;; a cold frontend, as after a restart or an eviction
    (ks/delete-store (get-in c [:store :frontend-config]))
    (let [conn (d/connect c)
          {:keys [frontend-store backend-store]} (:store @conn)
          after-connect (key-count frontend-store)
          backend (key-count backend-store)]
      (is (< after-connect backend) "connect no longer copies the whole backend")
      (is (= 1000 (count (d/q '[:find ?n :where [_ :name ?n]] @conn)))
          "and every query still answers, reading through the frontend")
      ;; the frontend is filled in the background; give it a moment
      (let [deadline (+ (System/currentTimeMillis) 5000)]
        (while (and (<= (key-count frontend-store) after-connect)
                    (< (System/currentTimeMillis) deadline))
          (Thread/sleep 20)))
      (is (< after-connect (key-count frontend-store)) "what was read is now cached")
      (d/transact conn [{:name "after"}])
      (is (= 1001 (count (d/q '[:find ?n :where [_ :name ?n]] @conn))))
      (d/release conn))
    (d/delete-database c)))

(deftest the-default-still-mirrors
  (let [c (cfg true)]
    (filled! c)
    (ks/delete-store (get-in c [:store :frontend-config]))
    (let [conn (d/connect c)
          {:keys [frontend-store backend-store]} (:store @conn)]
      (is (= (key-count backend-store) (key-count frontend-store)))
      (d/release conn))
    (d/delete-database c)))

(deftest frontend-only-reads-refuse-the-opt-out
  (let [c (assoc-in (cfg false) [:store :read-policy] :frontend-only)]
    (is (= :store/tiered-populate-required
           (try (d/create-database c) (d/connect c) nil
                (catch Exception e (or (:type (ex-data e))
                                       (:type (ex-data (ex-cause e))))))))
    (try (d/delete-database c) (catch Exception _ nil))))

(deftest the-option-must-be-a-boolean
  (is (true? (ds/tiered-populate-on-connect? {})))
  (is (false? (ds/tiered-populate-on-connect? {:populate-on-connect? false})))
  (is (= :store/invalid-populate-on-connect
         (try (ds/tiered-populate-on-connect? {:populate-on-connect? "no"}) nil
              (catch Exception e (:type (ex-data e))))))
  (let [c (assoc-in (cfg false) [:store :populate-on-connect?] "no")]
    (is (= :store/invalid-populate-on-connect
           (try (d/create-database c) (d/connect c) nil
                (catch Exception e (or (:type (ex-data e))
                                       (:type (ex-data (ex-cause e))))))))
    (try (d/delete-database c) (catch Exception _ nil))))

(deftest an-open-connection-does-not-skip-the-check
  (testing "a second connect with an invalid option is refused even though a
            connection to the same store is open and would be reused"
    (let [c (cfg false)]
      (filled! c)
      (let [conn (d/connect c)]
        (try
          (doseq [[label bad] [["not a boolean" (assoc-in c [:store :populate-on-connect?] "no")]
                               ["frontend-only reads" (assoc-in c [:store :read-policy] :frontend-only)]]]
            (is (= :store/tiered-populate-required-or-invalid
                   (try (d/connect bad) :connected
                        (catch Exception e
                          (when (#{:store/invalid-populate-on-connect :store/tiered-populate-required}
                                 (or (:type (ex-data e)) (:type (ex-data (ex-cause e)))))
                            :store/tiered-populate-required-or-invalid))))
                label))
          (finally (d/release conn))))
      (d/delete-database c))))

(deftest gc-on-an-opt-out-store-with-a-cold-branch-head
  (testing "with the opt-out, GC can be the first to read a branch head the
            frontend does not hold. Its nested read of the commit id cached only
            that path as the head on konserve before 0.9.407; a reconnect then
            loaded a stripped database"
    (let [c (cfg false)]
      (filled! c)
      (ks/delete-store (get-in c [:store :frontend-config]))
      (let [conn (d/connect c)
            {:keys [frontend-store backend-store]} (:store @conn)
            ;; its indexes cannot be compared as sets: the record holds changes to their roots
            read-head #(some-> (k/get % [:branch :main] nil {:sync? true})
                               (as-> head (apply dissoc head (keys delta/index->root))))
            head (read-head backend-store)]
        (try
          (k/dissoc frontend-store [:branch :main] {:sync? true})
          (<?? S (d/gc-storage conn (java.util.Date.)))
          (Thread/sleep 200)
          (is (contains? #{nil head} (read-head frontend-store))
              "the frontend holds the whole branch head or nothing")
          (finally (d/release conn))))
      (let [conn (d/connect c)]
        (try
          (is (= 1000 (count (d/q '[:find ?n :where [_ :name ?n]] @conn))))
          (finally (d/release conn)))))))

(deftest only-write-through-allows-the-opt-out
  (testing "under :write-behind and :frontend-only the frontend takes a write
            first, and an update of a key it does not hold starts from nothing:
            after a cold connect a GC pin registry held only the new pin"
    (doseq [policy [:write-behind :frontend-only]]
      (is (= :store/tiered-populate-required
             (try (ds/tiered-populate-on-connect? {:populate-on-connect? false :write-policy policy}) nil
                  (catch Exception e (:type (ex-data e)))))
          (str policy))))
  (testing ":write-around evicts the frontend copy only after the backend
            commit, so a GC can read the old registry in between"
    (is (= :store/tiered-populate-required
           (try (ds/tiered-populate-on-connect? {:populate-on-connect? false :write-policy :write-around}) nil
                (catch Exception e (:type (ex-data e)))))))
  (testing "a nested tier with another policy is refused too: it leaves its own
            tiers stale for the outer one to read"
    (is (= :store/tiered-populate-required
           (try (ds/tiered-populate-on-connect?
                 {:backend :tiered :populate-on-connect? false
                  :frontend-config {:backend :tiered :write-policy :frontend-only
                                    :frontend-config {:backend :memory} :backend-config {:backend :memory}}
                  :backend-config {:backend :memory}})
                nil
                (catch Exception e (:type (ex-data e)))))))
  (testing "write-through everywhere is allowed"
    (doseq [policy [nil :write-through]]
      (is (false? (ds/tiered-populate-on-connect?
                   (cond-> {:backend :tiered :populate-on-connect? false} policy (assoc :write-policy policy))))
          (str policy)))))

(deftest nested-tiers-are-checked
  (testing "the connector checks every tier before opening or reusing anything"
    (let [bad-inner {:backend :tiered :id (random-uuid) :populate-on-connect? "no"
                     :frontend-config {:backend :memory :id (random-uuid)}
                     :backend-config {:backend :memory :id (random-uuid)}}]
      (is (= :store/invalid-populate-on-connect
             (try (ds/validate-tiered-config! {:backend :tiered :frontend-config bad-inner
                                               :backend-config {:backend :memory}})
                  nil
                  (catch Exception e (:type (ex-data e))))))
      (is (nil? (ds/validate-tiered-config! {:backend :memory}))))))

(deftest an-opt-out-needs-every-tier-of-the-tree
  (let [mem (fn [] {:backend :memory :id (random-uuid)})
        tier (fn [m] (merge {:backend :tiered :id (random-uuid)
                             :frontend-config (mem) :backend-config (mem)}
                            m))
        refused (fn [cfg] (try (ds/validate-tiered-config! cfg)
                               nil
                               (catch Exception e (select-keys (ex-data e)
                                                               [:type :read-policy :write-policy]))))]
    (testing "a nested tier that reads :frontend-only"
      (is (= {:type :store/tiered-populate-required :read-policy :frontend-only}
             (refused (tier {:populate-on-connect? false
                             :backend-config (tier {:read-policy :frontend-only})})))))
    (testing "an enclosing tier that writes around an inner opt-out"
      (is (= {:type :store/tiered-populate-required :write-policy :write-around}
             (refused (tier {:write-policy :write-around
                             :backend-config (tier {:populate-on-connect? false})})))))
    (testing "write-through and frontend-first everywhere is accepted"
      (is (nil? (refused (tier {:backend-config (tier {:populate-on-connect? false})})))))))
