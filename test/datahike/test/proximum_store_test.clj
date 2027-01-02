(ns datahike.test.proximum-store-test
  "Vectors of a Proximum index in Datahike's own store: the garbage collector
   has to keep every generation a retained commit names, and nothing else."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [datahike.api :as d]
            [datahike.commit-delta :as delta]
            [datahike.db.transaction :as dbtx]
            [datahike.gc :as gc]
            [datahike.gc-guard :as guard]
            [datahike.gc-roots :as roots]
            [datahike.index.secondary :as sec]
            [datahike.query :as q]
            [datahike.store :as ds]
            [datahike.test.scratch :as scratch]
            [datahike.versioning :as dv]
            [datahike.writing :as writing]
            [konserve.core :as k]
            [superv.async :refer [<?? S]])
  (:import [java.nio ByteBuffer ByteOrder]
           [java.nio.file Files]
           [java.util Date]))

(use-fixtures :each scratch/fixture)

(def ^:private proximum-available?
  (try
    (require 'datahike.index.secondary.proximum)
    true
    (catch Throwable _ false)))

(def ^:private dim 4)

(defn- vector-of
  "Every number has its own vector, none of its floats zero."
  ^floats [n]
  (float-array [(+ 1.0 n) (- -1.0 n) (/ 1.0 (inc n)) 7.25]))

(defn- base-config []
  {:store {:backend :file :id (random-uuid)
           :path (str (scratch/path) "/proximum-store-" (random-uuid))}
   ;; the only writer, so that a collection does not spare recent files
   :writer {:backend :self :writer-ownership :exclusive}
   :keep-history? true
   :schema-flexibility :write})

(defn- index-schema [& {:as config}]
  {:db/ident :idx/vectors
   :db.secondary/type :proximum
   :db.secondary/attrs [:doc/vector]
   :db.secondary/config (merge {:dim dim :distance :euclidean :capacity 1000
                                :mmap-dir (str (scratch/path) "/proximum-mmap-" (random-uuid))}
                               config)})

(def ^:private doc-schema
  [{:db/ident :doc/id :db/valueType :db.type/long
    :db/cardinality :db.cardinality/one :db/unique :db.unique/identity}
   {:db/ident :doc/vector :db/valueType :db.type/float-array
    :db/cardinality :db.cardinality/one}])

(defn- docs [ids] (mapv (fn [n] {:doc/id n :doc/vector (vector-of n)}) ids))

(defn- with-database
  ([f] (with-database {} f))
  ([config f]
   (if-not proximum-available?
     (is (not proximum-available?) "SKIP: Proximum requires Java 22+")
     (let [cfg (merge (base-config) (dissoc config ::index))]
       (d/create-database cfg)
       (let [conn (d/connect cfg)]
         (try
           (d/transact conn (conj doc-schema (merge-with merge (index-schema)
                                                         {:db.secondary/config (::index config)})))
           (f conn)
           (finally
             (d/release conn)
             (d/delete-database cfg))))))))

(defn- nearest
  "Which numbers have a vector that the index of `db` finds, at an entity that
   has this vector."
  ([db ids] (nearest db :idx/vectors :doc/vector ids))
  ([db index attr ids]
   (into #{}
         (filter (fn [n]
                   (let [[{:keys [entity-id distance]}]
                         (sec/-slice-ordered (get-in db [:secondary-indices index])
                                             {:vector (vector-of n) :k 1} nil nil :asc 1)]
                     (and entity-id (zero? distance)
                          (= (seq (vector-of n)) (seq (get (d/entity db entity-id) attr)))))))
         ids)))

(defn- vector-chunk? [key] (and (vector? key) (= :vectors (first key))))

(defn- chunk-keys [store]
  (into #{} (comp (map :key) (filter vector-chunk?)) (k/keys store {:sync? true})))

(defn- vectors-in-store
  "Which numbers have their vector in some chunk of the store."
  [store ids]
  (let [stored (into #{}
                     (mapcat (fn [key]
                               (let [buf (.order (ByteBuffer/wrap (k/get store key nil {:sync? true}))
                                                 ByteOrder/LITTLE_ENDIAN)]
                                 (partition dim (repeatedly (quot (.remaining buf) 4) #(.getFloat buf))))))
                     (chunk-keys store))]
    (into #{} (filter #(contains? stored (seq (vector-of %)))) ids)))

(defn- collect! [conn & [opts]]
  (Thread/sleep 20)
  (<?? S (if opts
           (d/gc-storage conn (Date.) opts)
           (d/gc-storage conn (Date.)))))

(deftest vectors-live-in-the-database-store
  (with-database
    (fn [conn]
      (d/transact conn (docs (range 30)))
      (let [db @conn
            key-map (get-in (k/get (:store db) [:branch (get-in db [:config :branch])] nil {:sync? true})
                            [:secondary-index-keys :idx/vectors])]
        (is (= {:type :proximum :format-version 2 :storage-owner :datahike}
               (dissoc key-map :generation-id)))
        (is (= #{} (<?? S (gc/reachable-external-secondary-roots db))))
        (is (= (set (range 30)) (vectors-in-store (:store db) (range 30))))
        (testing "a new connection reads them from there"
          (let [cfg (:config db)]
            (d/release conn)
            (let [again (d/connect cfg)]
              (try
                (is (= (set (range 30)) (nearest @again (range 30))))
                (finally (d/release again))))))))))

(deftest a-collection-keeps-what-commits-name
  (with-database
    (fn [conn]
      (dotimes [i 9]
        (d/transact conn (docs (range (* 3 i) (* 3 (inc i))))))
      ;; The last one is a checkpoint, else a collection keeps the commits it builds on.
      (with-redefs [delta/max-commits 1]
        (d/transact conn (docs (range 27 30))))
      (let [old @conn
            store (:store old)
            all (range 40)]
        (testing "every commit, without a cutoff"
          (<?? S (d/gc-storage conn))
          (is (= 10 (count (chunk-keys store))))
          (is (= (set (range 30)) (nearest @conn all))))
        (testing "only the head, with one"
          (collect! conn)
          (is (= 1 (count (chunk-keys store))))
          (is (= (set (range 30)) (nearest @conn all))))
        (testing "the index goes on from there"
          (d/transact conn (docs (range 30 40)))
          (d/transact conn [[:db/retractEntity [:doc/id 3]]])
          (collect! conn)
          (is (= (disj (set all) 3) (nearest @conn all))))
        (testing "a database value read before still answers"
          (is (= (set (range 30)) (nearest old all))))))))

(deftest a-collection-keeps-the-generations-of-every-branch
  (with-database
    (fn [conn]
      (d/transact conn (docs (range 10)))
      (let [main (get-in @conn [:config :branch])]
        (dv/branch! conn main :side)
        (let [side (d/connect (assoc (:config @conn) :branch :side))]
          (try
            (d/transact conn [[:db/retractEntity [:doc/id 1]]])
            (d/transact conn (docs [20]))
            (d/transact side [[:db/retractEntity [:doc/id 2]]])
            (d/transact side (docs [21]))
            (collect! conn)
            (doseq [[branch expected] {main (conj (disj (set (range 10)) 1) 20)
                                       :side (conj (disj (set (range 10)) 2) 21)}]
              (testing branch
                (is (= expected (nearest (d/branch-as-db (:store @conn) branch) (range 25))))))
            (finally (d/release side))))
        (testing "and drops those of a deleted branch"
          (dv/delete-branch! conn :side)
          (collect! conn)
          (is (= (conj (disj (set (range 10)) 1) 20) (nearest @conn (range 25))))
          (is (= (conj (set (range 10)) 20) (vectors-in-store (:store @conn) (range 25)))
              "a retracted vector stays until a purge"))))))

(deftest a-collection-keeps-what-a-pin-names
  (with-database
    (fn [conn]
      (d/transact conn (docs (range 10)))
      (let [store (:store @conn)
            pin (roots/pin! @conn {:ttl-ms nil} {:sync? true})
            pinned #(nearest (writing/stored->db (k/get store (roots/record-key pin) nil {:sync? true})
                                                 store)
                             (range 20))]
        (d/transact conn [[:db.purge/entity [:doc/id 1]]])
        (d/transact conn (docs (range 10 12)))
        (collect! conn)
        (is (= (set (range 10)) (pinned)))
        (is (= (disj (set (range 12)) 1) (nearest @conn (range 20))))
        (roots/release! @conn pin {:sync? true})
        (collect! conn)
        (is (= (disj (set (range 12)) 1) (vectors-in-store store (range 20))))
        (is (= (disj (set (range 12)) 1) (nearest @conn (range 20))))))))

(deftest a-collection-in-other-kinds-of-stores
  (let [id (random-uuid)]
    (doseq [[what config]
            {"content-addressed objects"
             {::index {:crypto-hash? true}}
             "content-addressed database"
             {:crypto-hash? true}
             "tiered store"
             {:store {:backend :tiered :id id
                      :frontend-config {:backend :memory :id id}
                      :backend-config {:backend :file :id id
                                       :path (str (scratch/path) "/proximum-tiered-" id)}}}}]
      (testing what
        (with-database config
          (fn [conn]
            (dotimes [i 5]
              (d/transact conn (docs (range (* 3 i) (* 3 (inc i))))))
            (d/transact conn [[:db/retractEntity [:doc/id 3]]])
            (d/transact conn [[:db.purge/entity [:doc/id 4]]])
            (let [expected (disj (set (range 15)) 3 4)]
              (<?? S (d/gc-storage conn))
              (is (= expected (nearest @conn (range 20))))
              (collect! conn)
              (is (= expected (nearest @conn (range 20))))
              (is (= expected (vectors-in-store (:store @conn) (range 20))))
              ;; the same vectors again, at the addresses just collected
              (d/transact conn (docs [3 4]))
              (collect! conn)
              (let [cfg (:config @conn)]
                (d/release conn)
                (let [again (d/connect cfg)]
                  (try
                    (is (= (set (range 15)) (nearest @again (range 20))))
                    (finally (d/release again))))))))))))

(deftest a-collection-during-a-transaction-spares-its-chunks
  (with-database
    (fn [conn]
      (d/transact conn (docs (range 5)))
      (let [entered (promise)
            release (promise)
            original writing/commit!
            store-id (ds/canonical-store-id (:store @conn) (get-in @conn [:config :store]))]
        ;; The generation is sealed, and its chunks are written, before commit!.
        (with-redefs [writing/commit! (fn [& args]
                                        (deliver entered true)
                                        @release
                                        (apply original args))]
          (let [transaction (d/transact! conn (docs (range 5 10)))]
            @entered
            (is (guard/in-flight? store-id))
            (is (= (set (range 10)) (vectors-in-store (:store @conn) (range 10))))
            ;; `d/gc-storage` would wait for the writer.
            (Thread/sleep 20)
            (<?? S (gc/gc-storage! @conn (Date.)))
            (deliver release true)
            @transaction))
        (is (= (set (range 10))
               (vectors-in-store (:store @conn) (range 10))
               (nearest @conn (range 10))))
        (collect! conn)
        (is (= (set (range 10)) (nearest @conn (range 10))))))))

(deftest a-collector-elsewhere-spares-recent-chunks
  (with-database
    {:writer {:backend :self :writer-ownership :shared}}
    (fn [conn]
      (d/transact conn (docs (range 5)))
      (let [store (:store @conn)
            ;; What a transaction of another process has written, but not yet
            ;; published: this process has no guard for it.
            unpublished [:vectors :chunk (random-uuid)]]
        (k/assoc store unpublished (byte-array 16) {:sync? true})
        (collect! conn)
        (is (contains? (chunk-keys store) unpublished))
        (collect! conn {:min-age-ms 0})
        (is (not (contains? (chunk-keys store) unpublished)))
        (is (= (set (range 5)) (nearest @conn (range 5))))))))

(deftest a-collection-during-a-build-waits
  (with-database
    (fn [conn]
      (let [entered (promise)
            release (promise)
            original dbtx/meta-for-tx-id]
        (d/transact conn [{:db/ident :other/vector :db/valueType :db.type/float-array
                           :db/cardinality :db.cardinality/one}])
        (d/transact conn (mapv (fn [n] {:doc/id n :other/vector (vector-of n)}) (range 20)))
        ;; The build calls this for every datom it reads.
        (with-redefs [dbtx/meta-for-tx-id (fn [db ^long tx-id]
                                            (deliver entered true)
                                            @release
                                            (original db tx-id))]
          (d/transact conn [(assoc (index-schema)
                                   :db/ident :idx/other
                                   :db.secondary/attrs [:other/vector])])
          (is (true? (deref entered 10000 nil)))
          (is (= #{} (collect! conn)))
          ;; Entity 7 gets another vector, then the first one is purged.
          (d/transact conn [{:doc/id 7 :other/vector (vector-of 50)}])
          (d/transact conn [[:db/purge [:doc/id 7] :other/vector (vector-of 7)]])
          (d/transact conn [[:db.purge/attribute [:doc/id 8] :other/vector]])
          (deliver release true)
          (loop [n 0]
            (when (and (< n 200)
                       (not= :ready (get-in @conn [:schema :idx/other :db.secondary/status])))
              (Thread/sleep 50)
              (recur (inc n)))))
        (is (= :ready (get-in @conn [:schema :idx/other :db.secondary/status])))
        (let [expected (conj (disj (set (range 20)) 7 8) 50)]
          (is (= expected (nearest @conn :idx/other :other/vector (range 60)))
              "a purge of the old vector leaves the current one")
          (collect! conn)
          (is (= expected (vectors-in-store (:store @conn) (range 60)))))))))

(deftest a-purge-erases-the-vector
  (testing "a current one"
    (with-database
      (fn [conn]
        (d/transact conn (docs (range 20)))
        (d/transact conn [[:db.purge/entity [:doc/id 7]]])
        (is (contains? (vectors-in-store (:store @conn) [7]) 7) "earlier commits have it")
        (collect! conn)
        (is (= (disj (set (range 20)) 7)
               (vectors-in-store (:store @conn) (range 20))
               (nearest @conn (range 20)))))))
  (testing "one replaced earlier, whose entity has another now"
    (with-database
      (fn [conn]
        (d/transact conn (docs (range 20)))
        (d/transact conn [{:doc/id 7 :doc/vector (vector-of 50)}])
        (collect! conn)
        (is (contains? (vectors-in-store (:store @conn) [7]) 7) "replacing it is not enough")
        (d/transact conn [[:db/purge [:doc/id 7] :doc/vector (vector-of 7)]])
        (collect! conn)
        (is (= (conj (disj (set (range 20)) 7) 50)
               (vectors-in-store (:store @conn) (range 60))))
        ;; only the planner knows `knn` as a clause
        (is (= #{[7]} (binding [q/*disable-planner* false]
                        (d/q '[:find ?n :in $ ?v
                               :where [(datahike.index.secondary.proximum/knn :idx/vectors ?v 1) [?e ...]]
                               [?e :doc/id ?n]]
                             @conn (vector-of 50)))))
        (is (= (conj (disj (set (range 20)) 7) 50) (nearest @conn (range 60)))))))
  (testing "one retracted earlier"
    (with-database
      (fn [conn]
        (d/transact conn (docs (range 20)))
        (d/transact conn [[:db/retract [:doc/id 7] :doc/vector]])
        (d/transact conn [[:db.purge/entity [:doc/id 7]]])
        (collect! conn)
        (is (= (disj (set (range 20)) 7) (vectors-in-store (:store @conn) (range 20)))))))
  (testing "a history cutoff"
    (with-database
      (fn [conn]
        (d/transact conn (docs (range 20)))
        (d/transact conn [{:doc/id 7 :doc/vector (vector-of 50)}])
        (Thread/sleep 20)
        (d/transact conn [[:db.history.purge/before (Date.)]])
        (collect! conn)
        (is (= (conj (disj (set (range 20)) 7) 50)
               (vectors-in-store (:store @conn) (range 60))))))))

(deftest a-store-of-its-own-stays-possible
  (when proximum-available?
    (let [cfg (base-config)
          vector-store {:backend :file :id (random-uuid)
                        :path (str (scratch/path) "/proximum-external-" (random-uuid))}]
      (d/create-database cfg)
      (let [conn (d/connect cfg)]
        (try
          (d/transact conn (conj doc-schema (index-schema :store-config vector-store)))
          (d/transact conn (docs (range 10)))
          (is (= #{} (chunk-keys (:store @conn))))
          (is (= #{(:id vector-store)}
                 (into #{} (map :external-store-id)
                       (<?? S (gc/reachable-external-secondary-roots @conn)))))
          (collect! conn)
          (is (= (set (range 10)) (nearest @conn (range 10))))
          (finally
            (d/release conn)
            (d/delete-database cfg)))))))

(deftest the-owner-of-a-stored-generation-has-to-match
  (when proximum-available?
    (let [store-id (random-uuid)
          store (k/create-store {:backend :memory :id store-id} {:sync? true})
          config {:attrs #{:doc/vector} :dim dim :distance :euclidean
                  ::sec/store store ::sec/store-id store-id}
          own (sec/create-index :proximum config nil)
          external (sec/create-index :proximum
                                     (assoc config :store-config {:backend :memory :id (random-uuid)})
                                     nil)
          failure (fn [index key-map]
                    (:type (ex-data (try (sec/-sec-restore index store key-map) nil
                                         (catch clojure.lang.ExceptionInfo e e)))))
          key-map {:type :proximum :format-version 2 :generation-id (random-uuid)}]
      (is (= :secondary/proximum-storage-owner-mismatch
             (failure own (assoc key-map :storage-owner :external :external-store-id (random-uuid)))
             (failure external (assoc key-map :storage-owner :datahike))))
      (is (= :secondary/proximum-store-required
             (:error (ex-data (try (sec/create-index :proximum (dissoc config ::sec/store) nil)
                                   (catch clojure.lang.ExceptionInfo e e)))))))))
