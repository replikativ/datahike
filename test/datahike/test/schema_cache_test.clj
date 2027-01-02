(ns datahike.test.schema-cache-test
  "When a commit may name a schema record that is already stored.

   The one property that matters: the key a commit takes over is the key its parent names.
   A commit that named any other record could name one that a collection has removed, and
   the database would have no schema after the next start. End to end:
   `datahike.test.schema-meta-durability-test`."
  (:require [clojure.test :refer [deftest is testing]]
            [datahike.api :as d]
            [datahike.db :as db]
            [datahike.schema-cache :as sc]
            [hasch.core :as hasch]))

(defn- store []
  {sc/records-key (sc/new-records)})

(defn- db [& idents]
  (let [ids (zipmap idents (iterate inc 1000))]
    {:schema (into {} (mapcat (fn [[ident id]]
                                [[ident {:db/ident ident :db/valueType :db.type/long :db/cardinality :db.cardinality/one}]
                                 [id ident]]))
                   ids)
     :ident-ref-map ids}))

(deftest a-commit-takes-the-key-of-its-parent-only
  (let [s (store), a (random-uuid), b (random-uuid)]
    (sc/remember! s a :key-1 (db :x))
    (sc/remember! s b :key-2 (db :x :y))
    (is (= :key-1 (sc/key-of-commit s a (db :x))))
    (is (= :key-2 (sc/key-of-commit s b (db :x :y))))
    (testing "another schema than the parent's"
      (is (nil? (sc/key-of-commit s a (db :x :y))))
      (is (nil? (sc/key-of-commit s b (db :x))) "although an earlier commit had it"))
    (testing "an unknown parent"
      (is (nil? (sc/key-of-commit s (random-uuid) (db :x))))
      (is (nil? (sc/key-of-commit s nil (db :x)))))
    (testing "a db that is not committed may name any record that has its schema"
      (is (= :key-1 (sc/key-of-any s (db :x))))
      (is (nil? (sc/key-of-any s (db :z)))))))

(deftest the-same-attributes-with-other-names-are-another-schema
  (let [s (store), a (random-uuid), before (db :x)]
    (sc/remember! s a :key-1 before)
    (is (nil? (sc/key-of-commit s a (assoc-in before [:ident-ref-map :earlier-name] 1000))))))

(deftest two-stores-never-share-a-key
  (let [s (store), a (random-uuid)]
    (sc/remember! s a :key-1 (db :x))
    (is (nil? (sc/key-of-commit (store) a (db :x))))))

(deftest a-store-without-the-cell-names-no-key
  (is (nil? (sc/remember! {} (random-uuid) :key-1 (db :x))))
  (is (nil? (sc/key-of-commit {} (random-uuid) (db :x))))
  (is (nil? (sc/key-of-any {} (db :x)))))

(deftest only-the-last-heads-are-kept
  (let [s (store), cids (vec (repeatedly 100 random-uuid)), x (db :x)]
    (doseq [cid cids] (sc/remember! s cid :key-1 x))
    (is (= :key-1 (sc/key-of-commit s (peek cids) x)))
    (is (nil? (sc/key-of-commit s (first cids) x)))
    (is (= 32 (count @(get s sc/records-key))))
    (is (= 1 (count (into #{} (map (comp #(System/identityHashCode %) second)) @(get s sc/records-key))))
        "one record for all commits that name it")))

(deftest a-written-schema-gets-a-new-key
  (let [plain (assoc (db :x) :config {}), hashed (assoc (db :x) :config {:crypto-hash? true})]
    (doseq [db [plain hashed]
            :let [[k1 r1] (sc/new-record db), [k2 r2] (sc/new-record db)]]
      (is (uuid? k1))
      (is (not= k1 k2))
      (is (= (select-keys db [:schema :ident-ref-map])
             (select-keys r1 [:schema :ident-ref-map])
             (select-keys r2 [:schema :ident-ref-map]))))
    (is (nil? (:salt (second (sc/new-record plain)))))
    (let [[k record] (sc/new-record hashed)]
      (is (= k (hasch/uuid record)) "the key proves the record"))))

(deftest the-other-maps-follow-from-what-is-stored
  (let [one {:db/valueType :db.type/long :db/cardinality :db.cardinality/one}
        db  (-> (db/empty-db {:x one, :y (assoc one :db/unique :db.unique/identity)})
                (d/db-with [[:db/add :x :db/ident :z]]))
        all [:schema :ident-ref-map :ref-ident-map :rschema :system-entities]]
    (is (= (select-keys db all)
           (sc/schema-meta (select-keys db [:schema :ident-ref-map]))))
    (is (= (get-in db [:ident-ref-map :x]) (get-in db [:ident-ref-map :z]))
        "precondition: the earlier name still stands for the attribute")
    (is (nil? (sc/schema-meta nil)))))

(deftest readers-and-writers-at-the-same-time
  (let [s (store), x (db :x), errors (atom [])
        workers (mapv (fn [_]
                        (future
                          (dotimes [_ 5000]
                            (try
                              (let [cid (random-uuid)]
                                (sc/remember! s cid :key-1 x)
                                (sc/key-of-commit s cid x)
                                (sc/key-of-any s x))
                              (catch Throwable t (swap! errors conj t))))))
                      (range 8))]
    (run! deref workers)
    (is (empty? @errors))))
