(ns datahike.test.commit-record-test
  "What the records of a store hold, and what the header says for all of them
   (`datahike.store-header/stored-form`)."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.migrate.fs :as fs]
            [datahike.store-header :as sh]
            [konserve.core :as k]))

(defn- with-db* [extra f]
  (let [cfg (merge {:store {:backend :file :path (fs/temp-store-path! "dh-commit-record") :id (random-uuid)}
                    :schema-mode :open}
                   extra)]
    (d/create-database cfg)
    (let [conn (d/connect cfg)]
      (try (f conn cfg (:store @conn))
           (finally (d/release conn) (d/delete-database cfg))))))

(defn- stored [store key] (k/get store key nil {:sync? true}))
(defn- commit-id [db] (get-in db [:meta :datahike/commit-id]))

(deftest a-record-holds-what-its-commit-changed
  (doseq [extra [{} {:crypto-hash? true} {:keep-history? false} {:commit-graph? false}]]
    (testing (pr-str extra)
      (with-db* extra
        (fn [conn _ store]
          (d/transact conn [{:name "a"}])
          (let [{:keys [settings database] :as header} (stored store sh/header-key)
                db     @conn
                cid    (commit-id db)
                head   (stored store [:branch :main])
                commit (stored store [:commit cid])]
            (is (= (:commit-graph? extra true) (some? commit)))
            (doseq [record (remove nil? [head commit])]
              (is (= {:branch :main} (:config record)))
              (is (= #{:datahike/commit-id :datahike/parents :datahike/updated-at :datahike/written-by}
                     (disj (set (keys (:meta record))) :datahike/incarnation)))
              (is (uuid? (:schema-meta-key record)))
              (is (not-any? record [:schema :rschema :ident-ref-map :ref-ident-map :system-entities])))
            (is (uuid? (get-in head [:meta :datahike/incarnation])))
            (when commit
              (is (= commit (update head :meta dissoc :datahike/incarnation))
                  "a head is its commit and the incarnation of the branch"))
            (testing "a database has all of it"
              (doseq [read (cond-> [db (d/branch-as-db conn :main)] commit (conj (d/commit-as-db conn cid)))]
                (is (= settings (select-keys (:config read) sh/settings-keys)))
                (is (= (:store header) (select-keys (get-in read [:config :store]) (keys (:store header)))))
                (is (= (:id database) (get-in read [:meta :datahike/id])))
                (is (= (:created-at database) (inst-ms (get-in read [:meta :datahike/created-at]))))
                (is (= (:schema db) (:schema read)))
                (is (= (:rschema db) (:rschema read)))))))))))

(deftest a-commit-says-which-code-wrote-it
  (with-db* {}
    (fn [conn _ store]
      (let [now sh/writer-versions
            later (assoc now :datahike/version "9.9.9")]
        (d/transact conn [{:name "a"}])
        (with-redefs [sh/writer-versions later] (d/transact conn [{:name "b"}]))
        (let [db @conn, before (first (get-in db [:meta :datahike/parents]))]
          (is (= "9.9.9" (first (get-in (stored store [:branch :main]) [:meta :datahike/written-by]))))
          (is (= later (select-keys (:meta (d/commit-as-db conn (commit-id db))) (keys later))))
          (is (= now (select-keys (:meta (d/commit-as-db conn before)) (keys now)))))))))

(deftest the-first-parent-is-the-head-before
  (with-db* {}
    (fn [conn cfg store]
      (d/transact conn [{:name "a"}])
      (doseq [b [:x :y :z]]
        (d/branch! conn :main b)
        (let [c (d/connect (assoc cfg :branch b))]
          (d/transact c [{:name (name b)}])
          (d/release c)))
      (let [before (commit-id @conn)
            heads  (into {} (map (fn [b] [b (commit-id (stored store [:branch b]))])) [:x :y :z])]
        (d/merge-db conn #{:x (:y heads) :z} [{:name "merged"}])
        (let [parents (get-in (stored store [:branch :main]) [:meta :datahike/parents])]
          (is (vector? parents))
          (is (= before (first parents)))
          (is (= (set (vals heads)) (set (rest parents))))
          (is (= 4 (count parents)))
          (is (= (set parents) (d/parent-commit-ids @conn))))))))

(deftest a-branch-keeps-its-incarnation-until-it-is-deleted
  (with-db* {}
    (fn [conn cfg store]
      (let [incarnation #(get-in (stored store [:branch %]) [:meta :datahike/incarnation])
            main (incarnation :main)]
        (d/transact conn [{:name "a"}])
        (d/branch! conn :main :work)
        (let [work (incarnation :work)
              old  (d/connect (assoc cfg :branch :work))]
          (is (not= main work))
          (d/transact old [{:name "b"}])
          (is (= work (incarnation :work)) "a commit")
          (d/fast-forward! conn :work)
          (is (= main (incarnation :main)) "a fast-forward to the head of another branch")
          (d/transact conn [{:name "c"}])
          (is (= main (incarnation :main)) "and the commit after it")
          (d/force-branch! @conn :work #{:main})
          (is (= work (incarnation :work)) "a reset")
          (testing "a branch of the same name is another one"
            (d/release old)
            (let [stale (d/connect (assoc cfg :branch :work))]
              (with-redefs [datahike.connections/*connections* (atom {})]
                (d/delete-branch! conn :work)
                (d/branch! conn :main :work))
              (is (not= work (incarnation :work)))
              (is (= :database-lineage-changed
                     (try (d/transact stale [{:name "lost"}]) nil
                          (catch Exception e (:type (ex-data e))))))
              (d/release stale true))))))))

(deftest a-branch-can-have-the-name-of-a-record
  (with-db* {}
    (fn [conn cfg _]
      (d/transact conn [{:name "a"}])
      (let [names [:branches :header :commit :datahike/gc-roots]]
        (doseq [b names]
          (d/branch! conn :main b)
          (let [c (d/connect (assoc cfg :branch b))]
            (d/transact c [{:name (str b)}])
            (d/release c)))
        (d/gc-storage conn (java.util.Date.))
        (is (= (into #{:main} names) (d/branches conn)))
        (doseq [b names]
          (is (= #{"a" (str b)} (set (d/q '[:find [?n ...] :where [_ :name ?n]] (d/branch-as-db conn b))))))))))
